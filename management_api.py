"""Local/Edge-facing management service. No deployment, migrations or defaults.

Only explicit private config files are read. Serve on loopback; an operator-
configured HTTPS Edge is required for remote access. No port 8000 fallback.
"""
from pathlib import Path
import argparse
import os
import re
import stat
import sys

CODE = Path(__file__).resolve().parent
sys.path.insert(0, str(CODE / "src"))
from crawler_contracts.schema import loads_json
from crawler_management.api import Credential, create_app
from crawler_management.service import ManagementError, ManagementService, TaskTemplate
from crawler_management.projects import ProjectStore, SHA256, checked_path
from crawler_storage.migrations import load_migrations


def read_private(path):
    p = checked_path(path)
    s = p.stat()
    if not stat.S_ISREG(s.st_mode) or s.st_size > 65536 or s.st_nlink != 1 or (os.name == "posix" and s.st_mode & 0o077):
        raise ValueError("MANAGEMENT_PRIVATE_FILE_INVALID")
    return p.read_text(encoding="utf-8")


def management_connection_factory(dsn, *, max_idle: int = 16, idle_ttl_sec: float = 60.0):
    """Every connection validates the LOGIN, then assumes the restricted role.

    Healthy idle connections are reused through a bounded in-process LIFO pool
    so concurrent dashboard/API requests avoid per-call TCP + SCRAM + SET ROLE
    handshakes while preserving lazy startup (--check-config never connects).
    """
    import atexit
    import psycopg
    import threading
    import time

    pool_lock = threading.Lock()
    idle_conns: list[tuple[float, object]] = []

    def _is_reusable(raw) -> bool:
        try:
            if getattr(raw, "closed", True) or getattr(raw, "broken", False):
                return False
            if not getattr(raw, "autocommit", False):
                return False
            info = getattr(raw, "info", None)
            tx = getattr(info, "transaction_status", None)
            if tx is not None:
                idle_val = getattr(psycopg.pq.TransactionStatus, "IDLE", 0)
                if tx != idle_val:
                    return False
            return True
        except Exception:
            return False

    def _safe_close(raw) -> None:
        try:
            raw.close()
        except Exception:
            pass

    def _close_all_idle() -> None:
        with pool_lock:
            stale = list(idle_conns)
            idle_conns.clear()
        for _, raw in stale:
            _safe_close(raw)

    atexit.register(_close_all_idle)

    def _open_verified():
        raw = psycopg.connect(dsn, autocommit=True, connect_timeout=3,
                              application_name="crawler-management", options="")
        try:
            login = raw.execute(
                "SELECT r.rolsuper,r.rolcreatedb,r.rolcreaterole,r.rolbypassrls "
                "FROM pg_roles r WHERE r.rolname=session_user"
            ).fetchone()
            if login is None or any(login):
                raise ValueError("MANAGEMENT_DATABASE_ROLE_INVALID")
            raw.execute("SET ROLE crawler_management")
            return raw
        except BaseException:
            _safe_close(raw)
            raise

    def _release(raw, healthy: bool) -> None:
        if not healthy or not _is_reusable(raw):
            _safe_close(raw)
            return
        now = time.monotonic()
        to_close: list[object] = []
        with pool_lock:
            while idle_conns and (now - idle_conns[0][0]) > idle_ttl_sec:
                _, old = idle_conns.pop(0)
                to_close.append(old)
            if len(idle_conns) < max_idle:
                idle_conns.append((now, raw))
            else:
                to_close.append(raw)
        for conn in to_close:
            _safe_close(conn)

    class _PooledConnection:
        __slots__ = ("_raw", "_released")

        def __init__(self, raw):
            self._raw = raw
            self._released = False

        @property
        def autocommit(self):
            return self._raw.autocommit

        def __getattr__(self, name: str):
            return getattr(self._raw, name)

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            self._finish(healthy=(exc_type is None))
            return False

        def close(self) -> None:
            self._finish(healthy=True)

        def _finish(self, *, healthy: bool) -> None:
            if self._released:
                return
            self._released = True
            _release(self._raw, healthy)

    def connect():
        now = time.monotonic()
        raw = None
        to_close: list[object] = []
        with pool_lock:
            while idle_conns:
                ts, item = idle_conns.pop()
                if (now - ts) <= idle_ttl_sec and _is_reusable(item):
                    raw = item
                    break
                to_close.append(item)
        for conn in to_close:
            _safe_close(conn)
        if raw is None:
            raw = _open_verified()
        if not (hasattr(raw, "__enter__") and hasattr(raw, "__exit__")):
            return raw
        return _PooledConnection(raw)

    connect.close_pool = _close_all_idle
    return connect


_SAFE_STARTUP_CODE_RE = re.compile(r"^[A-Z][A-Z0-9_]{2,95}$")


def _format_startup_failure(exc: BaseException) -> str:
    """Return a secret-free diagnostic summary (exception class + safe code only)."""
    exc_name = type(exc).__name__
    safe_code = ""
    raw_code = getattr(exc, "code", None)
    if isinstance(raw_code, str) and _SAFE_STARTUP_CODE_RE.fullmatch(raw_code):
        safe_code = raw_code
    elif isinstance(exc, (ValueError, RuntimeError)) and exc.args:
        first_arg = exc.args[0]
        if isinstance(first_arg, str) and _SAFE_STARTUP_CODE_RE.fullmatch(first_arg):
            safe_code = first_arg
    elif isinstance(exc, OSError) and getattr(exc, "errno", None) is not None:
        safe_code = f"ERRNO_{exc.errno}"
    return f"{exc_name}:{safe_code}" if safe_code else exc_name


def main(argv=None):
    import uvicorn
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--check-config", action="store_true",
                        help="validate files, project helper and selected listener without connecting or binding")
    parser.add_argument("--diag", action="store_true",
                        help="include sanitized exception type and safe error code on startup failure (never secrets/DSN)")
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--worker-artifacts", action="store_true",
                        help="serve only Worker artifact/receipt over explicitly configured mTLS")
    modes.add_argument("--management-https", action="store_true",
                        help="serve only management API over configured loopback HTTPS; no Worker identity")
    args = parser.parse_args(argv)
    try:
        config = loads_json(read_private(args.config))
        required = {"port", "dsn_file", "credentials_file", "templates_file"}
        if (not required <= set(config) or set(config) - required - {"projects", "installed_versions_file", "worker_artifacts", "management_https"}
                or type(config["port"]) is not int or not 1024 <= config["port"] <= 65535 or config["port"] in {8000,5432,6379}):
            raise ValueError("MANAGEMENT_CONFIG_INVALID")
        dsn = read_private(config["dsn_file"]).strip()
        # Parsing is deliberately offline. The restricted LOGIN/schema check
        # below still runs on actual startup, never during --check-config.
        from psycopg.conninfo import conninfo_to_dict
        if not dsn or not conninfo_to_dict(dsn):
            raise ValueError("MANAGEMENT_DSN_INVALID")
        credentials = tuple(Credential(**c) for c in loads_json(read_private(config["credentials_file"])))
        templates = tuple(TaskTemplate(**dict(t, worker_ids=tuple(t["worker_ids"]))) for t in loads_json(read_private(config["templates_file"])))
        connect = management_connection_factory(dsn)
        projects = ProjectStore(**config["projects"]) if "projects" in config else None
        installed = loads_json(read_private(config["installed_versions_file"])) if "installed_versions_file" in config else {}
        if (not isinstance(installed, dict) or any(not isinstance(v, dict) or
                any(not isinstance(digest, str) or not SHA256.fullmatch(digest) for digest in v.values())
                for v in installed.values())):
            raise ValueError("MANAGEMENT_INSTALLED_MAPPING_INVALID")
        service = ManagementService(connect, templates, projects=projects, installed_versions=installed)
        server = None
        if args.worker_artifacts:
            from crawler_management.mtls import worker_from_tls
            from crawler_management.worker_listener import build_worker_server
            options = config.get("worker_artifacts")
            if projects is None or not isinstance(options, dict) or options.get("port") == config["port"]:
                raise ValueError("MANAGEMENT_WORKER_TLS_CONFIG_INVALID")
            server = build_worker_server(create_app(service, credentials, worker_authenticator=worker_from_tls), options)
        elif args.management_https:
            from crawler_management.management_listener import build_management_server
            options = config.get("management_https")
            occupied = {config["port"]}
            if isinstance(config.get("worker_artifacts"), dict):
                occupied.add(config["worker_artifacts"].get("port"))
            if not isinstance(options, dict) or options.get("port") in occupied:
                raise ValueError("MANAGEMENT_HTTPS_CONFIG_INVALID")
            server = build_management_server(
                create_app(service, credentials, enable_background_patrol=not args.check_config),
                options,
            )
        else:
            app = create_app(service, credentials, enable_background_patrol=not args.check_config)
        if args.check_config:
            print("MANAGEMENT_CONFIG_OK")
            return 0
        # Refuse overprivileged production pool / migration mismatch at startup.
        # Even a successful offline check does not bypass this live DB guard.
        expected_schema_version = max(revision.version for revision in load_migrations())
        with connect() as conn:
            row = conn.execute("SELECT r.rolsuper,r.rolcreatedb,r.rolcreaterole,r.rolbypassrls,current_setting('server_version_num')::int,(SELECT max(version) FROM crawler_meta.schema_migrations) FROM pg_roles r WHERE r.rolname=current_user").fetchone()
            if row is None or any(row[:4]) or row[4] // 10000 != 17 or row[5] != expected_schema_version:
                raise ValueError("MANAGEMENT_DATABASE_ROLE_INVALID")
        if server is not None:
            server.run()
        else:
            uvicorn.run(app, host="127.0.0.1", port=config["port"],
                        access_log=False, proxy_headers=False, log_level="warning", limit_concurrency=128, timeout_keep_alive=5)
        return 0
    except Exception as exc:
        diag_enabled = bool(getattr(args, "diag", False)) or (
            os.environ.get("SPIDERPRO_STARTUP_DIAG", "").strip().lower() in {"1", "true", "yes"}
        )
        if diag_enabled:
            print(f"MANAGEMENT_START_FAILED {_format_startup_failure(exc)}", file=sys.stderr)
        else:
            print("MANAGEMENT_START_FAILED", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
