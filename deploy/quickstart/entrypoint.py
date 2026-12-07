"""SpiderPro quickstart Master entrypoint and supervisor.

Idempotently initializes PostgreSQL 17 migrations (0001..0048), least-privilege
non-superuser database login roles, self-signed TLS/mTLS PKI, strict private
configurations, and supervises all five Master processes:
  1. management_api.py --management-https (127.0.0.1:18445)
  2. management_api.py --worker-artifacts (127.0.0.1:18444)
  3. gateway-daemon                       (127.0.0.1:18441)
  4. edge-router                          (<public-iface-ip>:18443)
  5. public_ui_proxy.py                   (0.0.0.0:18446, HTTPS + 308 redirect)
"""
from __future__ import annotations

from contextlib import contextmanager
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import re
import secrets
import signal
import socket
import ssl
import struct
import subprocess
import sys
import time
from typing import Any
from urllib.parse import quote

APP_ROOT = Path(os.environ.get("SPIDERPRO_APP_ROOT", "/app")).resolve()
if str(APP_ROOT / "src") not in sys.path:
    sys.path.insert(0, str(APP_ROOT / "src"))

INTERNAL_UI_PORT = 18446
INTERNAL_EDGE_PORT = 18443
INTERNAL_MGMT_PORT = 18440
INTERNAL_GATEWAY_PORT = 18441
INTERNAL_ARTIFACTS_PORT = 18444
INTERNAL_MGMT_HTTPS_PORT = 18445

LOGIN_ROLES: tuple[tuple[str, str], ...] = (
    ("crawler_management_login", "crawler_management"),
    ("crawler_gateway_login", "crawler_gateway"),
    ("crawler_relay_login", "crawler_relay"),
)


def _log(msg: str) -> None:
    print(f"[spiderpro-quickstart] {msg}", flush=True)


def _ensure_private_dir(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    if os.name == "posix":
        os.chmod(path, 0o700)
    return path


def _write_private_file(path: Path, content: str, *, mode: int = 0o600) -> Path:
    _ensure_private_dir(path.parent)
    tmp = path.parent / f".{path.name}.tmp.{os.getpid()}.{secrets.token_hex(4)}"
    data = content.encode("utf-8")
    if os.name == "posix":
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, mode)
        try:
            os.write(fd, data)
        finally:
            os.close(fd)
        os.chmod(tmp, mode)
    else:
        tmp.write_bytes(data)
    os.replace(tmp, path)
    if os.name == "posix":
        os.chmod(path, mode)
    return path


def _read_or_create_secret(path: Path, nbytes: int = 32) -> str:
    if path.is_file():
        existing = path.read_text(encoding="utf-8").strip()
        if len(existing) >= 32:
            if os.name == "posix":
                os.chmod(path, 0o600)
            return existing
    val = secrets.token_urlsafe(nbytes)
    _write_private_file(path, val + "\n", mode=0o600)
    return val


def _format_pg_dsn(*, host: str, port: int, dbname: str, user: str, password: str) -> str:
    return (
        f"postgresql://{quote(user, safe='')}:{quote(password, safe='')}"
        f"@{host}:{port}/{quote(dbname, safe='')}?sslmode=disable"
    )


def _ipv4_of_interface_linux(iface: str) -> str | None:
    try:
        import fcntl

        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            packed = fcntl.ioctl(
                s.fileno(),
                0x8915,  # SIOCGIFADDR
                struct.pack("256s", iface.encode("utf-8")[:15]),
            )
            return socket.inet_ntoa(packed[20:24])
        finally:
            s.close()
    except Exception:
        return None


def detect_edge_listen_ip() -> str:
    """Resolve a concrete non-unspecified IPv4 for edge-router.

    edge-router deliberately forbids 0.0.0.0. In multi-network Docker Compose
    (spiderpro_internal + spiderpro_public), the interface holding the default
    route (Destination == 00000000 in /proc/net/route) belongs to
    spiderpro_public, which receives published host port traffic.
    """
    override = os.environ.get("SPIDERPRO_EDGE_LISTEN_IP", "").strip()
    if override:
        addr = ipaddress.ip_address(override)
        if not addr.is_unspecified and not addr.is_multicast:
            return str(addr)
        raise ValueError("SPIDERPRO_EDGE_LISTEN_IP_INVALID")

    route_file = Path("/proc/net/route")
    if route_file.is_file():
        try:
            for line in route_file.read_text(encoding="utf-8").splitlines()[1:]:
                cols = line.split()
                if len(cols) >= 4 and cols[1] == "00000000":
                    ip = _ipv4_of_interface_linux(cols[0])
                    if ip and not ip.startswith("127.") and ip != "0.0.0.0":
                        return ip
        except Exception:
            pass

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.connect(("192.0.2.1", 80))
        ip = sock.getsockname()[0]
        if ip and not ip.startswith("127.") and ip != "0.0.0.0":
            return ip
    except Exception:
        pass
    finally:
        sock.close()

    try:
        for info in socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET):
            ip = info[4][0]
            if ip and not ip.startswith("127.") and ip != "0.0.0.0":
                return ip
    except Exception:
        pass
    return "127.0.0.1"


def _run_openssl(args: list[str]) -> None:
    res = subprocess.run(
        ["openssl", *args],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=60,
    )
    if res.returncode != 0:
        raise RuntimeError(f"OPENSSL_FAILED: {res.stderr.strip()}")


def _san_entry(host: str) -> str | None:
    h = host.strip()
    if not h or h == "0.0.0.0":
        return None
    try:
        ip = ipaddress.ip_address(h)
        return f"IP:{ip}"
    except ValueError:
        if all(c.isalnum() or c in ".-" for c in h) and len(h) <= 253:
            return f"DNS:{h}"
    return None


def ensure_pki(
    pki_dir: Path,
    *,
    trust_domain: str = "crawler.internal",
    public_host: str = "",
    extra_hosts: list[str] | None = None,
) -> dict[str, Path]:
    """Idempotently generate self-signed CA and service TLS certs."""
    _ensure_private_dir(pki_dir)
    ca_key = pki_dir / "ca.key"
    ca_crt = pki_dir / "ca.crt"
    manage_key = pki_dir / "manage.key"
    manage_crt = pki_dir / "manage.crt"
    worker_key = pki_dir / "worker-server.key"
    worker_crt = pki_dir / "worker-server.crt"
    public_key = pki_dir / "public-ui.key"
    public_crt = pki_dir / "public-ui.crt"

    cnf_path = pki_dir / ".openssl.cnf"
    _write_private_file(cnf_path, "[req]\ndistinguished_name = dn\n[dn]\n", mode=0o600)

    try:
        if not (ca_key.is_file() and ca_crt.is_file()):
            _log("Generating self-signed SpiderPro root CA...")
            _run_openssl([
                "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                "-config", str(cnf_path),
                "-keyout", str(ca_key), "-out", str(ca_crt),
                "-days", "3650", "-subj", f"/CN=SpiderPro Quickstart Root CA ({trust_domain})",
                "-addext", "basicConstraints=critical,CA:TRUE",
                "-addext", "keyUsage=critical,keyCertSign,cRLSign",
            ])
            if os.name == "posix":
                os.chmod(ca_key, 0o600)
                os.chmod(ca_crt, 0o644)

        def _issue_leaf(name: str, key_path: Path, crt_path: Path, cn: str, sans: list[str]) -> None:
            sans_path = pki_dir / f".{name}.sans"
            desired_sans_sig = ",".join(sorted(dict.fromkeys(sans)))
            if key_path.is_file() and crt_path.is_file():
                sans_match = True
                if sans_path.is_file():
                    try:
                        sans_match = sans_path.read_text(encoding="utf-8").strip() == desired_sans_sig
                    except OSError:
                        sans_match = False
                elif name == "public-ui":
                    try:
                        ext_proc = subprocess.run(
                            ["openssl", "x509", "-in", str(crt_path), "-noout", "-ext", "subjectAltName"],
                            capture_output=True, text=True, timeout=10,
                        )
                        cert_san_txt = (ext_proc.stdout or "")
                        for item in sans:
                            val = item.split(":", 1)[1] if ":" in item else item
                            if val and val not in cert_san_txt:
                                sans_match = False
                                break
                    except Exception:
                        sans_match = True
                if sans_match:
                    if os.name == "posix":
                        os.chmod(key_path, 0o600)
                    return
                _log(f"Re-issuing TLS certificate for {name} ({cn}) due to updated SANs...")
            else:
                _log(f"Issuing TLS certificate for {name} ({cn})...")
            csr_path = pki_dir / f".{name}.csr"
            ext_path = pki_dir / f".{name}.ext"
            ext_text = (
                "basicConstraints=CA:FALSE\n"
                "keyUsage=critical,digitalSignature,keyEncipherment\n"
                "extendedKeyUsage=serverAuth\n"
                f"subjectAltName={','.join(sans)}\n"
            )
            _write_private_file(ext_path, ext_text, mode=0o600)
            try:
                _run_openssl([
                    "req", "-newkey", "rsa:2048", "-nodes",
                    "-config", str(cnf_path),
                    "-keyout", str(key_path), "-out", str(csr_path),
                    "-subj", f"/CN={cn}",
                ])
                _run_openssl([
                    "x509", "-req", "-in", str(csr_path),
                    "-CA", str(ca_crt), "-CAkey", str(ca_key), "-CAcreateserial",
                    "-out", str(crt_path), "-days", "825", "-sha256",
                    "-extfile", str(ext_path),
                ])
                _write_private_file(sans_path, desired_sans_sig + "\n", mode=0o600)
            finally:
                csr_path.unlink(missing_ok=True)
                ext_path.unlink(missing_ok=True)
            if os.name == "posix":
                os.chmod(key_path, 0o600)
                os.chmod(crt_path, 0o644)

        manage_sni = f"manage.{trust_domain}"
        worker_sni = f"worker.{trust_domain}"
        _issue_leaf("manage", manage_key, manage_crt, manage_sni, [f"DNS:{manage_sni}", "IP:127.0.0.1"])
        _issue_leaf("worker-server", worker_key, worker_crt, worker_sni, [f"DNS:{worker_sni}", "IP:127.0.0.1"])

        pub_sans = ["DNS:localhost", "IP:127.0.0.1"]
        for raw_host in [*(public_host.split(",")), *(extra_hosts or [])]:
            entry = _san_entry(raw_host)
            if entry and entry not in pub_sans:
                pub_sans.append(entry)
        _issue_leaf("public-ui", public_key, public_crt, "spiderpro-ui", pub_sans)
    finally:
        cnf_path.unlink(missing_ok=True)

    return {
        "ca_key": ca_key,
        "ca_crt": ca_crt,
        "manage_key": manage_key,
        "manage_crt": manage_crt,
        "worker_key": worker_key,
        "worker_crt": worker_crt,
        "public_key": public_key,
        "public_crt": public_crt,
    }


def _file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while True:
            chunk = f.read(65536)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def build_service_configs(
    *,
    data_dir: Path,
    pki: dict[str, Path],
    helper_binary: Path,
    pg_host: str,
    pg_port: int,
    pg_db: str,
    role_passwords: dict[str, str],
    redis_address: str,
    redis_password: str,
    edge_listen_ip: str,
    trust_domain: str = "crawler.internal",
) -> dict[str, Path]:
    """Generate validated private config files for management, gateway, and edge."""
    data_dir = data_dir.resolve()
    _ensure_private_dir(data_dir)
    etc_dir = _ensure_private_dir(data_dir / "etc")
    secrets_dir = _ensure_private_dir(data_dir / "secrets")
    pg_secrets_dir = _ensure_private_dir(secrets_dir / "pg")
    projects_root = _ensure_private_dir(data_dir / "projects")
    staging_root = _ensure_private_dir(data_dir / "staging")

    mgmt_dsn_file = _write_private_file(
        pg_secrets_dir / "management.dsn",
        _format_pg_dsn(
            host=pg_host,
            port=pg_port,
            dbname=pg_db,
            user="crawler_management_login",
            password=role_passwords["crawler_management_login"],
        ) + "\n",
    )
    gw_dsn_file = _write_private_file(
        pg_secrets_dir / "gateway.dsn",
        _format_pg_dsn(
            host=pg_host,
            port=pg_port,
            dbname=pg_db,
            user="crawler_gateway_login",
            password=role_passwords["crawler_gateway_login"],
        ) + "\n",
    )
    relay_dsn_file = _write_private_file(
        pg_secrets_dir / "relay.dsn",
        _format_pg_dsn(
            host=pg_host,
            port=pg_port,
            dbname=pg_db,
            user="crawler_relay_login",
            password=role_passwords["crawler_relay_login"],
        ) + "\n",
    )
    redis_pw_file = _write_private_file(secrets_dir / "redis.password", redis_password + "\n")

    operator_token_file = secrets_dir / "operator.token"
    operator_token = _read_or_create_secret(operator_token_file, nbytes=36)
    credentials_file = _write_private_file(
        secrets_dir / "credentials.json",
        json.dumps(
            [
                {
                    "actor_id": "quickstart-operator",
                    "role": "operator",
                    "token_sha256": hashlib.sha256(operator_token.encode("utf-8")).hexdigest(),
                }
            ],
            indent=2,
        ) + "\n",
    )
    templates_file = _write_private_file(
        secrets_dir / "templates.json",
        json.dumps(
            [
                {
                    "template_id": "quickstart-demo-template",
                    "project_version_id": "0" * 64,
                    "worker_ids": ["worker-default"],
                    "task": {
                        "entrypoint": {
                            "mode": "argv",
                            "argv": ["python3", "main.py"],
                            "workdir": ".",
                        },
                        "timeout_sec": 300,
                        "runtime_profile": "linux-default",
                        "env": {},
                    },
                }
            ],
            indent=2,
        ) + "\n",
    )

    runtime_profiles_file = _write_private_file(
        etc_dir / "runtime_profiles.json",
        json.dumps(
            [
                {
                    "profile_id": "linux-default",
                    "os": "linux",
                    "arch": "amd64",
                    "max_concurrency": 4,
                    "browser_profiles": [],
                    "labels": ["linux", "python"],
                }
            ],
            indent=2,
        ) + "\n",
        mode=0o600,
    )
    browser_profiles_file = _write_private_file(etc_dir / "browser_profiles.json", "[]\n", mode=0o600)

    helper_path = helper_binary.resolve()
    manage_sni = f"manage.{trust_domain}"
    worker_sni = f"worker.{trust_domain}"

    management_cfg = {
        "port": INTERNAL_MGMT_PORT,
        "dsn_file": str(mgmt_dsn_file),
        "credentials_file": str(credentials_file),
        "templates_file": str(templates_file),
        "projects": {
            "root": str(projects_root),
            "staging_root": str(staging_root),
            "helper_binary": str(helper_path),
            "helper_sha256": _file_sha256(helper_path),
            "max_versions": 5000,
        },
        "management_https": {
            "host": "127.0.0.1",
            "port": INTERNAL_MGMT_HTTPS_PORT,
            "server_name": manage_sni,
            "server_cert_file": str(pki["manage_crt"].resolve()),
            "server_key_file": str(pki["manage_key"].resolve()),
        },
        "worker_artifacts": {
            "host": "127.0.0.1",
            "port": INTERNAL_ARTIFACTS_PORT,
            "trust_domain": trust_domain,
            "server_cert_file": str(pki["worker_crt"].resolve()),
            "server_key_file": str(pki["worker_key"].resolve()),
            "client_ca_file": str(pki["ca_crt"].resolve()),
        },
    }
    management_cfg_file = _write_private_file(
        etc_dir / "management.json",
        json.dumps(management_cfg, indent=2) + "\n",
    )

    gateway_cfg = {
        "listen_network": "tcp",
        "listen_host": "127.0.0.1",
        "listen_port": INTERNAL_GATEWAY_PORT,
        "trust_domain": trust_domain,
        "server_cert_file": str(pki["worker_crt"].resolve()),
        "server_key_file": str(pki["worker_key"].resolve()),
        "client_ca_file": str(pki["ca_crt"].resolve()),
        "gateway_postgres_dsn_file": str(gw_dsn_file),
        "relay_postgres_dsn_file": str(relay_dsn_file),
        "redis_address": redis_address,
        "redis_db": 0,
        "redis_username": "",
        "redis_password_file": str(redis_pw_file),
        "stream_name": "crawler:dispatch:v1",
        "consumer_group": "crawler-gateway-v1",
        "consumer_name": "gateway-master-1",
        "relay_batch": 16,
        "relay_lease_seconds": 30,
        "source_block_milliseconds": 1000,
        "source_min_idle_milliseconds": 30000,
        "refresh_interval_seconds": 5,
        "refresh_fail_limit": 5,
        "hello_timeout_seconds": 10,
        "idle_timeout_seconds": 60,
        "max_sessions": 64,
        "max_concurrent_offers": 4,
        "runtime_profiles_file": str(runtime_profiles_file),
        "browser_profiles_file": str(browser_profiles_file),
        "connect_timeout_seconds": 5,
        "startup_timeout_seconds": 30,
        "shutdown_timeout_seconds": 10,
        "relay_interval_milliseconds": 500,
        "max_postgres_connections": 8,
    }
    gateway_cfg_file = _write_private_file(
        etc_dir / "gateway.json",
        json.dumps(gateway_cfg, indent=2) + "\n",
    )

    edge_cfg = {
        "listen_address": f"{edge_listen_ip}:{INTERNAL_EDGE_PORT}",
        "worker_server_name": worker_sni,
        "grpc_upstream": f"127.0.0.1:{INTERNAL_GATEWAY_PORT}",
        "artifact_upstream": f"127.0.0.1:{INTERNAL_ARTIFACTS_PORT}",
        "management_server_name": manage_sni,
        "management_upstream": f"127.0.0.1:{INTERNAL_MGMT_HTTPS_PORT}",
        "hello_timeout_seconds": 5,
        "dial_timeout_seconds": 5,
        "max_connections": 128,
    }
    edge_cfg_file = _write_private_file(
        etc_dir / "edge.json",
        json.dumps(edge_cfg, indent=2) + "\n",
    )

    return {
        "management_config": management_cfg_file,
        "gateway_config": gateway_cfg_file,
        "edge_config": edge_cfg_file,
        "operator_token": operator_token_file,
    }


class _PsycopgTx:
    def __init__(self, conn: Any):
        self._conn = conn

    def query(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        with self._conn.cursor() as cur:
            cur.execute(sql, params)
            if cur.description is None:
                return []
            cols = [d.name for d in cur.description]
            return [dict(zip(cols, row)) for row in cur.fetchall()]

    def exec(self, sql: str) -> None:
        self._conn.execute(sql)


class _PsycopgMigrationAdapter:
    def __init__(self, conn: Any):
        self._conn = conn

    @contextmanager
    def transaction(self):
        with self._conn.transaction():
            yield _PsycopgTx(self._conn)


def wait_for_redis(host: str, port: int, password: str, *, timeout_sec: int = 60) -> None:
    deadline = time.monotonic() + timeout_sec
    last_err = "REDIS_UNREACHABLE"
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=3) as s:
                s.settimeout(3)
                if password:
                    cmd = f"*2\r\n$4\r\nAUTH\r\n${len(password.encode('utf-8'))}\r\n{password}\r\n"
                    s.sendall(cmd.encode("utf-8"))
                    resp = s.recv(256)
                    if not resp.startswith(b"+OK"):
                        raise RuntimeError("REDIS_AUTH_FAILED")
                s.sendall(b"*1\r\n$4\r\nPING\r\n")
                pong = s.recv(256)
                if b"PONG" in pong:
                    _log(f"Redis ready at {host}:{port}")
                    return
        except Exception as exc:
            last_err = type(exc).__name__
            time.sleep(1.0)
    raise RuntimeError(f"REDIS_WAIT_TIMEOUT: {last_err}")


def bootstrap_database(
    *,
    pg_host: str,
    pg_port: int,
    pg_db: str,
    pg_user: str,
    pg_password: str,
    role_passwords: dict[str, str],
    timeout_sec: int = 60,
) -> None:
    """Wait for PG17, apply forward-only migrations, and provision least-privilege logins."""
    import psycopg
    from psycopg import sql
    from crawler_storage.migrations import apply_migrations, load_migrations

    admin_dsn = _format_pg_dsn(host=pg_host, port=pg_port, dbname=pg_db, user=pg_user, password=pg_password)
    deadline = time.monotonic() + timeout_sec
    conn = None
    while time.monotonic() < deadline:
        try:
            conn = psycopg.connect(admin_dsn, autocommit=False, connect_timeout=3)
            break
        except Exception:
            time.sleep(1.0)
    if conn is None:
        raise RuntimeError("POSTGRES_WAIT_TIMEOUT")

    try:
        revisions = load_migrations()
        result = apply_migrations(_PsycopgMigrationAdapter(conn), revisions)
        _log(
            f"PostgreSQL migrations ready: current_version={result['current_version']} "
            f"(applied {len(result['applied'])} new revision(s))"
        )

        with conn.transaction():
            for login_role, group_role in LOGIN_ROLES:
                pwd = role_passwords[login_role]
                exists = conn.execute(
                    "SELECT 1 FROM pg_roles WHERE rolname = %s",
                    (login_role,),
                ).fetchone()
                if exists is None:
                    conn.execute(
                        sql.SQL(
                            "CREATE ROLE {} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE "
                            "NOINHERIT NOREPLICATION NOBYPASSRLS PASSWORD {}"
                        ).format(sql.Identifier(login_role), sql.Literal(pwd))
                    )
                else:
                    conn.execute(
                        sql.SQL(
                            "ALTER ROLE {} WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE "
                            "NOINHERIT NOREPLICATION NOBYPASSRLS PASSWORD {}"
                        ).format(sql.Identifier(login_role), sql.Literal(pwd))
                    )
                conn.execute(
                    sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(
                        sql.Identifier(pg_db), sql.Identifier(login_role)
                    )
                )
                conn.execute(
                    sql.SQL("GRANT {} TO {}").format(
                        sql.Identifier(group_role), sql.Identifier(login_role)
                    )
                )
        _log("Provisioned least-privilege PostgreSQL login roles (management, gateway, relay)")
    finally:
        conn.close()


def _wait_tcp(host: str, port: int, timeout_sec: float = 30.0) -> bool:
    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=1.0):
                return True
        except OSError:
            time.sleep(0.25)
    return False


def _preflight_configs(configs: dict[str, Path]) -> None:
    checks = [
        ("management-https", [sys.executable, str(APP_ROOT / "management_api.py"), "--config", str(configs["management_config"]), "--management-https", "--check-config"]),
        ("worker-artifacts", [sys.executable, str(APP_ROOT / "management_api.py"), "--config", str(configs["management_config"]), "--worker-artifacts", "--check-config"]),
        ("gateway-daemon", [str(APP_ROOT / "bin" / "gateway-daemon"), "--config", str(configs["gateway_config"]), "--check-config"]),
        ("edge-router", [str(APP_ROOT / "bin" / "edge-router"), "--config", str(configs["edge_config"]), "--check-config"]),
    ]
    for name, cmd in checks:
        res = subprocess.run(cmd, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=30)
        if res.returncode != 0:
            raise RuntimeError(f"PREFLIGHT_FAILED ({name}): {(res.stderr or res.stdout).strip()}")
        _log(f"Preflight OK: {name}")


def _make_local_worker_idempotency_key(local_worker_id: str) -> str:
    return f"quickstart-local-worker-{local_worker_id[:80]}-{secrets.token_hex(8)}"


def _provision_builtin_local_worker(
    *,
    data_dir: Path,
    pki: dict[str, Path],
    operator_token_file: Path,
    edge_ip: str,
    trust_domain: str,
    local_worker_id: str,
) -> tuple[Path, Path, Path] | None:
    """Provision and validate the built-in local mTLS worker inside Quickstart Master."""
    import base64
    import http.client
    import io
    import platform
    import shutil
    import ssl
    import zipfile

    machine = platform.machine().lower()
    arch = "arm64" if machine in ("aarch64", "arm64") else "amd64"
    agent_bin = APP_ROOT / "worker-bins" / f"worker-agent-linux-{arch}"
    if not agent_bin.is_file():
        _log(f"Built-in local worker skipped: {agent_bin} not found")
        return None

    wdir = _ensure_private_dir(data_dir / "local-worker")
    for sub in ("bin", "etc", "tls", "state", "projects", "runs", "envs", "data", "data/staging", "logs", "sdk"):
        _ensure_private_dir(wdir / sub)

    cfg_path = wdir / "etc" / "worker.json"
    cert_path = wdir / "tls" / "worker.pem"
    key_path = wdir / "tls" / "worker-key.pem"
    ca_path = wdir / "tls" / "ca.pem"
    daemon_path = wdir / "worker_daemon.py"

    if not (cfg_path.is_file() and cert_path.is_file() and key_path.is_file() and daemon_path.is_file()):
        _log(f"Issuing built-in local mTLS worker bundle ({local_worker_id})...")
        op_token = operator_token_file.read_text(encoding="utf-8").strip()
        tls_ctx = ssl.create_default_context(cafile=str(pki["ca_crt"]))
        tls_ctx.minimum_version = ssl.TLSVersion.TLSv1_2
        tls_ctx.set_alpn_protocols(["http/1.1"])
        manage_sni = f"manage.{trust_domain}"
        body_bytes = json.dumps({
            "worker_id": local_worker_id,
            "deploy_mode": "linux_bin",
            "os_family": "linux",
            "host_hint": local_worker_id,
            "description": "Quickstart built-in local mTLS worker",
        }).encode("utf-8")
        bundle_meta: dict[str, Any] | None = None
        last_join_err = "UNKNOWN"
        for _ in range(25):
            conn = http.client.HTTPSConnection("127.0.0.1", INTERNAL_MGMT_HTTPS_PORT, context=tls_ctx, timeout=30)
            try:
                raw_sock = socket.create_connection(("127.0.0.1", INTERNAL_MGMT_HTTPS_PORT), timeout=10)
                conn.sock = tls_ctx.wrap_socket(raw_sock, server_hostname=manage_sni)
                idem_key = _make_local_worker_idempotency_key(local_worker_id)
                conn.request(
                    "POST",
                    "/api/v1/workers/join-tokens",
                    body=body_bytes,
                    headers={
                        "Host": manage_sni,
                        "Authorization": f"Bearer {op_token}",
                        "Content-Type": "application/json",
                        "Idempotency-Key": idem_key,
                    },
                )
                resp = conn.getresponse()
                resp_raw = resp.read()
                if resp.status in (200, 201):
                    cand_meta = json.loads(resp_raw.decode("utf-8"))
                    if cand_meta.get("linux_bundle_base64") or cand_meta.get("docker_bundle_base64"):
                        bundle_meta = cand_meta
                        break
                    if cand_meta.get("replayed"):
                        last_join_err = "HTTP 200 replayed without bundle; retrying with fresh Idempotency-Key"
                    else:
                        bundle_meta = cand_meta
                        break
                else:
                    last_join_err = f"HTTP {resp.status}: {resp_raw.decode('utf-8', 'replace')[:300]}"
            except Exception as exc:
                last_join_err = f"{type(exc).__name__}: {exc}"
            finally:
                try:
                    conn.close()
                except Exception:
                    pass
            time.sleep(0.5)
        if bundle_meta is None:
            raise RuntimeError(f"LOCAL_WORKER_JOIN_TOKEN_FAILED ({last_join_err})")
        b64_zip = bundle_meta.get("linux_bundle_base64") or bundle_meta.get("docker_bundle_base64")
        if not b64_zip:
            raise RuntimeError("LOCAL_WORKER_BUNDLE_EMPTY")
        with zipfile.ZipFile(io.BytesIO(base64.b64decode(b64_zip))) as zf:
            zf.extractall(wdir)
        _ensure_private_dir(wdir)
        for sub in ("bin", "etc", "tls", "state", "projects", "runs", "envs", "data", "data/staging", "logs", "sdk"):
            _ensure_private_dir(wdir / sub)

    # Always refresh bundled helper scripts on container startup/upgrade while
    # preserving persistent credentials/configs (.env, tls/*, etc/worker.json).
    refreshed = _refresh_local_worker_runtime_files(wdir, app_root=APP_ROOT, local_worker_id=local_worker_id)
    if any(refreshed.values()):
        _log(f"Refreshed built-in local worker scripts: {', '.join(k for k, v in refreshed.items() if v)}")

    if os.name == "posix" and key_path.is_file():
        os.chmod(key_path, 0o600)
    if pki["ca_crt"].is_file():
        _write_private_file(wdir / "master_ui_ca.pem", pki["ca_crt"].read_text(encoding="utf-8"), mode=0o644)

    # Rewrite worker.json and .env to current container edge_ip & loopback UI proxy
    cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
    edge_ep = f"{edge_ip}:{INTERNAL_EDGE_PORT}"
    cfg["gateway_address"] = edge_ep
    cfg["journal_file"] = str(wdir / "state" / "journal.json")
    cfg["control_file"] = str(wdir / "state" / "controls.json")
    cfg["ca_cert_file"] = str(ca_path)
    cfg["client_cert_file"] = str(cert_path)
    cfg["client_key_file"] = str(key_path)
    cfg["project_root"] = str(wdir / "projects")
    cfg["project_versions_file"] = str(wdir / "etc" / "versions.json")
    cfg["run_root"] = str(wdir / "runs")
    cfg["managed_runtime_dir"] = str(wdir / "envs")
    cfg["project_sync"]["base_url"] = f"https://{edge_ep}"
    cfg["project_sync"]["staging_root"] = str(wdir / "data" / "staging")
    cfg["project_sync"]["poll_seconds"] = 3
    exes: list[str] = []
    for cand in (sys.executable, "/usr/local/bin/python3", "/usr/bin/python3", "/usr/bin/node", "/usr/local/bin/node"):
        if cand and os.path.isabs(cand) and Path(cand).is_file() and cand not in exes:
            exes.append(cand)
    if exes:
        cfg["runtime_executables"] = exes
    _write_private_file(cfg_path, json.dumps(cfg, indent=2) + "\n", mode=0o600)

    env_path = wdir / ".env"
    if env_path.is_file():
        env_lines = []
        for ln in env_path.read_text(encoding="utf-8").splitlines():
            if ln.startswith("MASTER_URL="):
                env_lines.append(f"MASTER_URL=https://127.0.0.1:{INTERNAL_UI_PORT}")
            elif ln.startswith("MASTER_TLS_ENDPOINT="):
                env_lines.append(f"MASTER_TLS_ENDPOINT={edge_ep}")
            elif ln.startswith("MASTER_CA_CERT="):
                env_lines.append(f"MASTER_CA_CERT={wdir / 'master_ui_ca.pem'}")
            else:
                env_lines.append(ln)
        if not any(ln.startswith("INSTALL_DIR=") for ln in env_lines):
            env_lines.append(f"INSTALL_DIR={wdir}")
        if not any(ln.startswith("MANAGED_ENVS_DIR=") for ln in env_lines):
            env_lines.append(f"MANAGED_ENVS_DIR={wdir / 'envs'}")
        _write_private_file(env_path, "\n".join(env_lines) + "\n", mode=0o600)

    chk = subprocess.run([str(agent_bin), "--config", str(cfg_path), "--check-config"], stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=20)
    if chk.returncode != 0:
        raise RuntimeError(f"LOCAL_WORKER_PREFLIGHT_FAILED: {(chk.stderr or chk.stdout).strip()}")
    _log(f"Preflight OK: built-in local worker ({local_worker_id})")
    return agent_bin, cfg_path, daemon_path


_LOCAL_WORKER_ENV_ALLOWLIST = (
    "PATH",
    "HOME",
    "LANG",
    "LC_ALL",
    "TZ",
    "PYTHONUNBUFFERED",
    "PYTHONDONTWRITEBYTECODE",
    "PIP_INDEX_URL",
    "NPM_CONFIG_REGISTRY",
)


def _parse_dotenv_file(env_path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not env_path.is_file():
        return values
    try:
        for raw_line in env_path.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            k = k.strip()
            v = v.strip().strip('"').strip("'")
            if k:
                values[k] = v
    except OSError:
        pass
    return values


def _extract_local_worker_cert_sha256(wdir: Path) -> str:
    daemon_path = wdir / "worker_daemon.py"
    if daemon_path.is_file():
        try:
            m = re.search(
                r"^CERT_SHA256\s*=\s*['\"]([0-9a-fA-F]{64})['\"]",
                daemon_path.read_text(encoding="utf-8", errors="replace"),
                re.M,
            )
            if m:
                return m.group(1).lower()
        except OSError:
            pass
    cert_path = wdir / "tls" / "worker.pem"
    if cert_path.is_file():
        try:
            der = ssl.PEM_cert_to_DER_cert(cert_path.read_text(encoding="utf-8"))
            return hashlib.sha256(der).hexdigest()
        except Exception:
            pass
    return "0" * 64


def _refresh_local_worker_runtime_files(
    wdir: Path,
    *,
    app_root: Path | None = None,
    local_worker_id: str = "master-local",
) -> dict[str, bool]:
    """Refresh sp_discover.py, sdk/spiderpro_telemetry.py, and worker_daemon.py in wdir.

    Strictly preserves persistent secrets and configuration (.env, tls/*, etc/worker.json).
    """
    root = (app_root or APP_ROOT).resolve()
    if not (root / "src").is_dir():
        fallback_root = Path(__file__).resolve().parents[2]
        if (fallback_root / "src").is_dir():
            root = fallback_root
    src_str = str(root / "src")
    if (root / "src").is_dir() and src_str not in sys.path:
        sys.path.insert(0, src_str)

    updated = {
        "sp_discover.py": False,
        "sdk/spiderpro_telemetry.py": False,
        "worker_daemon.py": False,
    }

    mgmt_service = None
    try:
        from crawler_management import service as mgmt_service  # type: ignore[no-redef]
    except Exception:
        mgmt_service = None

    # 1. sp_discover.py
    discover_text: str | None = None
    if mgmt_service is not None and getattr(mgmt_service, "_NODE_ENV_DISCOVERY_SCRIPT", None):
        discover_text = str(mgmt_service._NODE_ENV_DISCOVERY_SCRIPT)
    else:
        cand = root / "deploy" / "docker-worker" / "sp_discover.py"
        if cand.is_file():
            discover_text = cand.read_text(encoding="utf-8")
    if discover_text is not None:
        _write_private_file(wdir / "sp_discover.py", discover_text, mode=0o700)
        updated["sp_discover.py"] = True

    # 2. sdk/spiderpro_telemetry.py
    sdk_src = root / "sdk" / "spiderpro_telemetry.py"
    if sdk_src.is_file():
        _write_private_file(
            wdir / "sdk" / "spiderpro_telemetry.py",
            sdk_src.read_text(encoding="utf-8"),
            mode=0o644,
        )
        updated["sdk/spiderpro_telemetry.py"] = True

    # 3. worker_daemon.py (rendered from current Master code while retaining existing .env & cert binding)
    if mgmt_service is not None and hasattr(mgmt_service, "ManagementService"):
        env_map = _parse_dotenv_file(wdir / ".env")
        worker_id = env_map.get("WORKER_ID") or local_worker_id
        onboarding_id = env_map.get("ONBOARDING_ID") or "00000000-0000-4000-8000-000000000001"
        master_url = env_map.get("MASTER_URL") or f"https://127.0.0.1:{INTERNAL_UI_PORT}"
        pypi_url = env_map.get("PIP_INDEX_URL") or "https://pypi.tuna.tsinghua.edu.cn/simple/"
        npm_url = env_map.get("NPM_CONFIG_REGISTRY") or "https://registry.npmmirror.com"
        cert_sha = _extract_local_worker_cert_sha256(wdir)
        daemon_src = mgmt_service.ManagementService._render_portable_worker_daemon(
            worker_id, onboarding_id, cert_sha, "", master_url, pypi_url, npm_url
        )
        _write_private_file(wdir / "worker_daemon.py", daemon_src, mode=0o700)
        updated["worker_daemon.py"] = True

    return updated


class LocalWorkerSupervisor:
    """Non-fatal supervisor for built-in local worker processes with exponential backoff."""

    def __init__(
        self,
        *,
        backoff_initial_sec: float = 2.0,
        backoff_max_sec: float = 60.0,
        healthy_reset_sec: float = 60.0,
        popen_fn: Any = subprocess.Popen,
        clock_fn: Any = time.monotonic,
    ) -> None:
        self._backoff_initial = max(0.05, float(backoff_initial_sec))
        self._backoff_max = max(self._backoff_initial, float(backoff_max_sec))
        self._healthy_reset = max(0.0, float(healthy_reset_sec))
        self._popen = popen_fn
        self._clock = clock_fn
        self._entries: list[dict[str, Any]] = []

    def add(self, name: str, cmd: list[str], *, cwd: str | None = None, env: dict[str, str] | None = None) -> None:
        self._entries.append({
            "name": name,
            "cmd": list(cmd),
            "cwd": cwd,
            "env": dict(env) if env is not None else None,
            "proc": None,
            "started_at": 0.0,
            "restart_at": 0.0,
            "backoff": self._backoff_initial,
            "restarts": 0,
        })

    def _spawn(self, entry: dict[str, Any], now: float) -> None:
        kwargs: dict[str, Any] = {"stdin": subprocess.DEVNULL}
        if entry["cwd"] is not None:
            kwargs["cwd"] = entry["cwd"]
        if entry["env"] is not None:
            kwargs["env"] = entry["env"]
        try:
            entry["proc"] = self._popen(entry["cmd"], **kwargs)
            entry["started_at"] = now
            entry["restart_at"] = 0.0
        except Exception as exc:
            delay = entry["backoff"]
            entry["proc"] = None
            entry["restart_at"] = now + delay
            entry["backoff"] = min(self._backoff_max, delay * 2.0)
            _log(f"WARN: failed to start '{entry['name']}' ({exc}); retrying in {delay:.1f}s")

    def start_all(self) -> None:
        now = self._clock()
        for entry in self._entries:
            if entry["proc"] is None:
                _log(f"Starting {entry['name']} (non-fatal supervised)...")
                self._spawn(entry, now)

    def poll_and_restart(self) -> list[str]:
        now = self._clock()
        restarted: list[str] = []
        for entry in self._entries:
            proc = entry["proc"]
            if proc is not None:
                rc = proc.poll()
                if rc is None:
                    continue
                if (now - entry["started_at"]) >= self._healthy_reset:
                    entry["backoff"] = self._backoff_initial
                delay = entry["backoff"]
                entry["proc"] = None
                entry["restart_at"] = now + delay
                entry["backoff"] = min(self._backoff_max, delay * 2.0)
                _log(
                    f"WARN: built-in local worker '{entry['name']}' exited with code {rc}; "
                    f"restarting in {delay:.1f}s (Master services unaffected)"
                )
                continue
            if entry["restart_at"] > 0.0 and now >= entry["restart_at"]:
                entry["restarts"] += 1
                _log(f"Restarting built-in local worker '{entry['name']}' (attempt #{entry['restarts']})...")
                self._spawn(entry, now)
                if entry["proc"] is not None:
                    restarted.append(entry["name"])
        return restarted

    def stop_all(self, timeout_sec: float = 10.0) -> None:
        running = [e for e in self._entries if e["proc"] is not None and e["proc"].poll() is None]
        for entry in reversed(running):
            try:
                entry["proc"].terminate()
            except OSError:
                pass
        deadline = time.monotonic() + max(0.2, float(timeout_sec))
        for entry in reversed(running):
            remaining = max(0.2, deadline - time.monotonic())
            try:
                entry["proc"].wait(timeout=remaining)
            except subprocess.TimeoutExpired:
                try:
                    entry["proc"].kill()
                except OSError:
                    pass
        for entry in self._entries:
            entry["proc"] = None
            entry["restart_at"] = 0.0


def _build_local_worker_env(
    source_env: dict[str, str],
    install_dir: Path,
    app_root: Path | None = None,
) -> dict[str, str]:
    """Build a strict non-secret environment for the built-in local worker processes.

    Never inherits Master secrets such as POSTGRES_PASSWORD, REDIS_PASSWORD,
    SPIDERPRO_DEFAULT_ADMIN_PASSWORD, SPIDERPRO_GITHUB_TOKEN, or SPIDERPRO_WORKER_CA_KEY.
    """
    root = app_root or APP_ROOT
    lw_env: dict[str, str] = {}
    for key in _LOCAL_WORKER_ENV_ALLOWLIST:
        val = source_env.get(key)
        if val is not None and val != "":
            lw_env[key] = val
    lw_env.setdefault("PYTHONUNBUFFERED", "1")
    lw_env.setdefault("PYTHONDONTWRITEBYTECODE", "1")
    lw_env["INSTALL_DIR"] = str(install_dir)
    lw_env["MANAGED_ENVS_DIR"] = str(install_dir / "envs")
    lw_env["PYTHONPATH"] = str(root / "sdk")
    return lw_env


def main() -> int:
    data_dir = Path(os.environ.get("SPIDERPRO_DATA_DIR", "/data")).resolve()
    trust_domain = os.environ.get("SPIDERPRO_TRUST_DOMAIN", "crawler.internal").strip() or "crawler.internal"
    public_host = os.environ.get("SPIDERPRO_PUBLIC_HOST", "").strip()
    ui_port_ext = os.environ.get("SPIDERPRO_UI_PORT", str(INTERNAL_UI_PORT)).strip() or str(INTERNAL_UI_PORT)
    edge_port_ext = os.environ.get("SPIDERPRO_EDGE_PORT", str(INTERNAL_EDGE_PORT)).strip() or str(INTERNAL_EDGE_PORT)
    require_auth = os.environ.get("SPIDERPRO_REQUIRE_AUTH", "1").strip().lower() in ("1", "true", "yes")

    pg_host = os.environ.get("POSTGRES_HOST", "postgres").strip()
    pg_port = int(os.environ.get("POSTGRES_PORT", "5432"))
    pg_db = os.environ.get("POSTGRES_DB", "crawler").strip()
    pg_user = os.environ.get("POSTGRES_USER", "crawler_admin").strip()
    pg_password = os.environ.get("POSTGRES_PASSWORD", "").strip()
    redis_host = os.environ.get("REDIS_HOST", "redis").strip()
    redis_port = int(os.environ.get("REDIS_PORT", "6379"))
    redis_password = os.environ.get("REDIS_PASSWORD", "").strip()

    if not pg_password or not redis_password:
        _log("ERROR: POSTGRES_PASSWORD and REDIS_PASSWORD must be set.")
        return 1

    _ensure_private_dir(data_dir)
    role_pw_dir = _ensure_private_dir(data_dir / "secrets" / "pg_passwords")
    role_passwords = {
        login_role: _read_or_create_secret(role_pw_dir / f"{login_role}.pw", nbytes=24)
        for login_role, _ in LOGIN_ROLES
    }

    bootstrap_database(
        pg_host=pg_host,
        pg_port=pg_port,
        pg_db=pg_db,
        pg_user=pg_user,
        pg_password=pg_password,
        role_passwords=role_passwords,
    )
    wait_for_redis(redis_host, redis_port, redis_password)

    edge_ip = detect_edge_listen_ip()
    _log(f"Resolved edge-router bind address: {edge_ip}:{INTERNAL_EDGE_PORT}")
    pki = ensure_pki(
        data_dir / "secrets" / "pki",
        trust_domain=trust_domain,
        public_host=public_host,
        extra_hosts=[edge_ip],
    )

    configs = build_service_configs(
        data_dir=data_dir,
        pki=pki,
        helper_binary=APP_ROOT / "bin" / "project-cache",
        pg_host=pg_host,
        pg_port=pg_port,
        pg_db=pg_db,
        role_passwords=role_passwords,
        redis_address=f"{redis_host}:{redis_port}",
        redis_password=redis_password,
        edge_listen_ip=edge_ip,
        trust_domain=trust_domain,
    )
    _preflight_configs(configs)

    enable_local_worker = os.environ.get("SPIDERPRO_ENABLE_LOCAL_WORKER", "1").strip().lower() not in ("0", "false", "no")
    local_worker_id = os.environ.get("SPIDERPRO_LOCAL_WORKER_ID", "master-local").strip() or "master-local"
    child_env = dict(os.environ)
    child_env["PYTHONPATH"] = f"{APP_ROOT / 'src'}:{APP_ROOT / 'sdk'}"
    child_env["SPIDERPRO_MASTER_TLS_PORT"] = edge_port_ext
    child_env["SPIDERPRO_UI_PORT"] = ui_port_ext
    child_env["SPIDERPRO_TRUST_DOMAIN"] = trust_domain
    if enable_local_worker:
        child_env.setdefault("SPIDERPRO_LOCAL_WORKER_ID", local_worker_id)
        child_env.setdefault("SPIDERPRO_ENVS_DIR", str(data_dir / "local-worker" / "envs"))
    child_env.setdefault("SPIDERPRO_WORKER_CA_CERT", str(pki["ca_crt"].resolve()))
    child_env.setdefault("SPIDERPRO_WORKER_CA_KEY", str(pki["ca_key"].resolve()))
    child_env.setdefault("SPIDERPRO_PUBLIC_UI_CA_CERT", str(pki["ca_crt"].resolve()))
    worker_bins_dir = APP_ROOT / "worker-bins"
    if worker_bins_dir.is_dir():
        child_env.setdefault("SPIDERPRO_WORKER_BIN_DIR", str(worker_bins_dir.resolve()))
    if public_host:
        first_host = public_host.split(",")[0].strip()
        if first_host:
            child_env.setdefault("SPIDERPRO_MASTER_HOST", first_host)

    procs: list[tuple[str, subprocess.Popen[Any]]] = []
    local_worker_sup = LocalWorkerSupervisor()
    shutting_down = False

    def _shutdown(signum: int = 0, _frame: Any = None) -> None:
        nonlocal shutting_down
        if shutting_down:
            return
        shutting_down = True
        _log(f"Stopping SpiderPro Master services (signal={signum})...")
        local_worker_sup.stop_all(timeout_sec=10.0)
        for name, proc in reversed(procs):
            if proc.poll() is None:
                try:
                    proc.terminate()
                except OSError:
                    pass
        deadline = time.monotonic() + 10.0
        for name, proc in reversed(procs):
            remaining = max(0.2, deadline - time.monotonic())
            try:
                proc.wait(timeout=remaining)
            except subprocess.TimeoutExpired:
                proc.kill()

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    try:
        core_specs = [
            (
                "management-https",
                [sys.executable, str(APP_ROOT / "management_api.py"), "--config", str(configs["management_config"]), "--management-https"],
            ),
            (
                "worker-artifacts",
                [sys.executable, str(APP_ROOT / "management_api.py"), "--config", str(configs["management_config"]), "--worker-artifacts"],
            ),
            (
                "gateway-daemon",
                [str(APP_ROOT / "bin" / "gateway-daemon"), "--config", str(configs["gateway_config"])],
            ),
            (
                "edge-router",
                [str(APP_ROOT / "bin" / "edge-router"), "--config", str(configs["edge_config"])],
            ),
        ]
        for name, cmd in core_specs:
            _log(f"Starting {name}...")
            procs.append((name, subprocess.Popen(cmd, env=child_env, stdin=subprocess.DEVNULL)))

        if not _wait_tcp("127.0.0.1", INTERNAL_MGMT_HTTPS_PORT, timeout_sec=45.0):
            raise RuntimeError("MANAGEMENT_HTTPS_STARTUP_TIMEOUT")

        proxy_cmd = [
            sys.executable,
            str(APP_ROOT / "deploy" / "scripts" / "public_ui_proxy.py"),
            "--ca", str(pki["ca_crt"]),
            "--bind", "0.0.0.0",
            "--port", str(INTERNAL_UI_PORT),
            "--tls-cert", str(pki["public_crt"]),
            "--tls-key", str(pki["public_key"]),
        ]
        proxy_env = dict(child_env)
        proxy_env["SPIDERPRO_UPSTREAM_SNI"] = f"manage.{trust_domain}"
        if require_auth:
            proxy_cmd.append("--require-auth")
            _log("Starting public-ui-proxy (mandatory login mode)...")
            procs.append(("public-ui-proxy", subprocess.Popen(proxy_cmd, env=proxy_env, stdin=subprocess.DEVNULL)))
        else:
            proxy_cmd.append("--token-stdin")
            _log("Starting public-ui-proxy (operator bridge mode)...")
            p = subprocess.Popen(proxy_cmd, env=proxy_env, stdin=subprocess.PIPE)
            assert p.stdin is not None
            token = configs["operator_token"].read_text(encoding="utf-8").strip()
            p.stdin.write((token + "\n").encode("utf-8"))
            p.stdin.flush()
            p.stdin.close()
            procs.append(("public-ui-proxy", p))

        if enable_local_worker:
            try:
                if _wait_tcp("127.0.0.1", INTERNAL_UI_PORT, timeout_sec=30.0):
                    lw_spec = _provision_builtin_local_worker(
                        data_dir=data_dir,
                        pki=pki,
                        operator_token_file=configs["operator_token"],
                        edge_ip=edge_ip,
                        trust_domain=trust_domain,
                        local_worker_id=local_worker_id,
                    )
                    if lw_spec is not None:
                        lw_agent_bin, lw_cfg_path, lw_daemon_path = lw_spec
                        lw_env = _build_local_worker_env(child_env, lw_daemon_path.parent, APP_ROOT)
                        _log(f"Starting built-in local worker-agent ({local_worker_id})...")
                        local_worker_sup.add(
                            "local-worker-agent",
                            [str(lw_agent_bin), "--config", str(lw_cfg_path)],
                            env=lw_env,
                        )
                        local_worker_sup.add(
                            "local-worker-daemon",
                            [sys.executable, "-u", str(lw_daemon_path)],
                            cwd=str(lw_daemon_path.parent),
                            env=lw_env,
                        )
                        local_worker_sup.start_all()
            except Exception as lw_exc:
                _log(f"WARN: built-in local worker skipped: {lw_exc}")

        _log("All SpiderPro Master services running.")
        while not shutting_down:
            for name, proc in procs:
                rc = proc.poll()
                if rc is not None:
                    _log(f"ERROR: child process '{name}' exited unexpectedly with code {rc}")
                    _shutdown()
                    return rc if rc != 0 else 1
            local_worker_sup.poll_and_restart()
            time.sleep(0.5)
        return 0
    except Exception as exc:
        _log(f"FATAL: {exc}")
        _shutdown()
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
