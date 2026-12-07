"""Isolated PostgreSQL 17 disaster-recovery restore drill for SpiderPro.

Verifies the newest (or specified) custom-format `.dump` backup by:
1. Checking `.dump.sha256` sidecar byte integrity (if present) and minimum size.
2. Launching an ephemeral, network-isolated (`--network none`, zero published ports)
   PostgreSQL 17 container mounting the backup directory read-only.
3. Restoring the dump into a fresh scratch database (`crawler_drill`) via `pg_restore`
   without touching production PostgreSQL, Redis, or any live service.
4. Querying schema revision and critical SpiderPro tables (`crawler.workers`,
   `crawler.runs`, `crawler.schedules`, `crawler.alert_rules`,
   `crawler.task_template_catalog`, `crawler.stream_records`, `crawler.platform_entities`)
   to confirm full structural & data readability.
5. Cleaning up the ephemeral container unconditionally in `finally:` and optionally
   registering an immutable `RECOVERY_DRILL` checkpoint in SpiderPro.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import ssl
import subprocess
import sys
import time
import urllib.error
from urllib.parse import urlsplit
import urllib.request

DEFAULT_BACKUP_DIR = Path("/home/crawler-platform-master/backups/pg")
DEFAULT_PG_IMAGE = "postgres:17.11-alpine3.23"
DEFAULT_DB_USER = "crawler_admin"
DEFAULT_DRILL_DB = "crawler_drill"
DEFAULT_TOKEN_FILE = Path("/home/crawler-platform-master/secrets/management/operator.token")
DEFAULT_API_BASE = "https://127.0.0.1:18445"
DEFAULT_API_HOST_HEADER = "manage.crawler.internal"

CRITICAL_TABLES = (
    "crawler.workers",
    "crawler.worker_certificates",
    "crawler.runs",
    "crawler.schedules",
    "crawler.alert_rules",
    "crawler.task_template_catalog",
    "crawler.stream_records",
    "crawler.platform_entity_revisions",
)


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


_DUMP_TS_RE = re.compile(r"_(\d{8}T\d{6}Z)\.dump$")


def select_latest_dump(backup_dir: Path, *, db_name: str = "") -> Path:
    if not backup_dir.is_dir():
        raise FileNotFoundError(f"BACKUP_DIR_NOT_FOUND:{backup_dir}")
    prefix = ""
    if db_name:
        clean = re.sub(r"[^A-Za-z0-9._-]+", "_", db_name.strip()).strip("_")
        if clean:
            prefix = f"{clean}_"
    all_dumps = [
        p for p in backup_dir.iterdir()
        if p.is_file() and p.name.endswith(".dump") and (not prefix or p.name.startswith(prefix))
    ]
    ts_dumps = [p for p in all_dumps if _DUMP_TS_RE.search(p.name)]
    candidates = ts_dumps or all_dumps
    dumps = sorted(
        candidates,
        key=lambda p: ((m.group(1) if (m := _DUMP_TS_RE.search(p.name)) else ""), p.name),
        reverse=True,
    )
    if not dumps:
        raise FileNotFoundError(f"NO_BACKUP_DUMPS_FOUND:{backup_dir}")
    return dumps[0]


def verify_sidecar_sha256(dump_path: Path) -> tuple[str, bool]:
    """Compute SHA-256 of dump_path and verify against `.dump.sha256` if present."""
    actual = sha256_file(dump_path)
    sidecar = dump_path.with_suffix(".dump.sha256")
    if not sidecar.is_file():
        return actual, False
    raw = sidecar.read_text(encoding="utf-8").strip()
    m = re.match(r"^([0-9a-fA-F]{64})\b", raw)
    if not m:
        raise RuntimeError(f"SIDECAR_FORMAT_INVALID:{sidecar.name}")
    expected = m.group(1).lower()
    if actual != expected:
        raise RuntimeError(f"SIDECAR_SHA256_MISMATCH:expected={expected}:actual={actual}")
    return actual, True


def parse_drill_metrics(stdout_text: str) -> dict:
    """Parse `key|value` verification lines emitted by psql inside the drill container."""
    metrics: dict[str, int] = {}
    for line in stdout_text.splitlines():
        line = line.strip()
        if not line or "|" not in line:
            continue
        key, val = line.split("|", 1)
        key = key.strip()
        val = val.strip()
        if re.fullmatch(r"-?[0-9]+", val):
            metrics[key] = int(val)
    return metrics


def register_recovery_drill_checkpoint(
    api_base: str,
    token_file: Path,
    checkpoint_id: str,
    rollback_ref: str,
    retention_days: int = 30,
) -> dict:
    for k in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"):
        os.environ.pop(k, None)
    payload = json.dumps({
        "checkpoint_id": checkpoint_id,
        "checkpoint_kind": "RECOVERY_DRILL",
        "rollback_ref": rollback_ref,
        "retention_days": max(1, min(365, int(retention_days))),
    }).encode("utf-8")
    headers = {
        "Content-Type": "application/json",
        "Idempotency-Key": f"pg-drill-{checkpoint_id}"[:128],
    }
    if token_file.is_file():
        tok = token_file.read_text(encoding="utf-8").strip()
        if tok:
            headers["Authorization"] = f"Bearer {tok}"

    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    ctx.set_alpn_protocols(["http/1.1"])
    opener = urllib.request.build_opener(
        urllib.request.ProxyHandler({}),
        urllib.request.HTTPSHandler(context=ctx),
    )
    base = api_base.rstrip("/")
    candidates = [base]
    try:
        import socket as _sock
        s = _sock.socket(_sock.AF_INET, _sock.SOCK_DGRAM)
        try:
            s.connect(("10.255.255.255", 1))
            primary_ip = s.getsockname()[0]
        finally:
            s.close()
        if primary_ip and not primary_ip.startswith("127."):
            candidates.append(f"https://{primary_ip}:18446")
    except Exception:
        pass

    last_err = ""
    for cand in candidates:
        try:
            parsed = urlsplit(cand)
            if parsed.scheme == "https" and parsed.hostname in ("127.0.0.1", "localhost") and parsed.port == 18445:
                import http.client
                import socket as _sock
                port = parsed.port
                raw_sock = _sock.create_connection((parsed.hostname, port), timeout=15)
                try:
                    tls_sock = ctx.wrap_socket(raw_sock, server_hostname=DEFAULT_API_HOST_HEADER)
                except Exception:
                    raw_sock.close()
                    raise
                conn = http.client.HTTPSConnection(DEFAULT_API_HOST_HEADER, port=port, timeout=20, context=ctx)
                conn.sock = tls_sock
                try:
                    req_hdrs = dict(headers, Host=DEFAULT_API_HOST_HEADER)
                    conn.request("POST", "/api/v1/settings/checkpoints", body=payload, headers=req_hdrs)
                    resp = conn.getresponse()
                    raw_body = resp.read().decode("utf-8", "replace")
                    if 200 <= resp.status < 300:
                        return {"registered": True, "status": resp.status, "body": json.loads(raw_body)}
                    last_err = f"http_{resp.status}"
                    continue
                finally:
                    conn.close()
            req = urllib.request.Request(
                cand + "/api/v1/settings/checkpoints",
                data=payload,
                headers=dict(headers),
                method="POST",
            )
            with opener.open(req, timeout=20) as resp:
                return {"registered": True, "status": resp.status, "body": json.loads(resp.read().decode("utf-8"))}
        except urllib.error.HTTPError as exc:
            last_err = f"http_{exc.code}"
        except Exception as exc:
            last_err = type(exc).__name__
    return {"registered": False, "error": last_err}


def run_restore_drill(
    *,
    dump_path: Path,
    pg_image: str = DEFAULT_PG_IMAGE,
    db_user: str = DEFAULT_DB_USER,
    drill_db: str = DEFAULT_DRILL_DB,
    api_base: str = DEFAULT_API_BASE,
    token_file: Path = DEFAULT_TOKEN_FILE,
    skip_register: bool = False,
    min_schema_version: int = 48,
) -> dict:
    t0 = time.monotonic()
    if not dump_path.is_file():
        raise FileNotFoundError(f"DUMP_NOT_FOUND:{dump_path}")
    size_bytes = dump_path.stat().st_size
    if size_bytes < 1024:
        raise RuntimeError(f"DUMP_TOO_SMALL:{size_bytes}")

    dump_sha, sidecar_verified = verify_sidecar_sha256(dump_path)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
    container_name = f"spiderpro-pg-drill-{stamp}-{os.getpid()}"

    # Launch completely network-isolated ephemeral PG17 container (zero host ports, zero production touch)
    run_cmd = [
        "docker", "run", "-d", "--rm",
        "--name", container_name,
        "--network", "none",
        "-e", f"POSTGRES_USER={db_user}",
        "-e", "POSTGRES_HOST_AUTH_METHOD=trust",
        "-e", f"POSTGRES_DB={drill_db}",
        "-v", f"{dump_path.resolve()}:/backup/target.dump:ro",
        pg_image,
        "-c", "fsync=off",
        "-c", "synchronous_commit=off",
        "-c", "full_page_writes=off",
    ]
    start_res = subprocess.run(run_cmd, capture_output=True, text=True, timeout=60, check=False)
    if start_res.returncode != 0:
        raise RuntimeError(f"DRILL_CONTAINER_START_FAILED:{start_res.returncode}:{start_res.stderr.strip()[:240]}")

    try:
        # 1. Wait until ephemeral PG accepts local socket connections
        ready = False
        deadline = time.monotonic() + 45.0
        while time.monotonic() < deadline:
            chk = subprocess.run(
                ["docker", "exec", container_name, "pg_isready", "-U", db_user, "-d", drill_db],
                capture_output=True, text=True, timeout=10, check=False,
            )
            if chk.returncode == 0:
                ready = True
                break
            time.sleep(0.5)
        if not ready:
            raise RuntimeError("DRILL_PG_NOT_READY_TIMEOUT")

        # 2. Pre-create expected NOLOGIN service roles so any role-referenced functions/views restore cleanly
        init_roles_sql = (
            "DO $$ DECLARE r text; BEGIN "
            "FOREACH r IN ARRAY ARRAY['crawler_migrator','crawler_gateway','crawler_relay','crawler_registry','crawler_management'] LOOP "
            "IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = r) THEN EXECUTE format('CREATE ROLE %I NOLOGIN', r); END IF; "
            "END LOOP; END $$;"
        )
        subprocess.run(
            ["docker", "exec", container_name, "psql", "-U", db_user, "-d", drill_db, "-v", "ON_ERROR_STOP=1", "-c", init_roles_sql],
            capture_output=True, text=True, timeout=30, check=True,
        )

        # 3. Execute real full pg_restore into isolated scratch database
        restore_res = subprocess.run(
            [
                "docker", "exec", container_name,
                "pg_restore", "-U", db_user, "-d", drill_db,
                "--no-owner", "--no-privileges", "--exit-on-error",
                "/backup/target.dump",
            ],
            capture_output=True, text=True, timeout=300, check=False,
        )
        if restore_res.returncode != 0:
            raise RuntimeError(f"PG_RESTORE_FAILED:{restore_res.returncode}:{restore_res.stderr.strip()[:400]}")

        # 4. Run integrity queries across schema_migrations + all critical business tables
        sql_parts = [
            "SELECT 'schema_version|' || COALESCE(max(version)::text, '0') FROM crawler_meta.schema_migrations;",
            "SELECT 'migrations_count|' || count(*)::text FROM crawler_meta.schema_migrations;",
        ]
        for tbl in CRITICAL_TABLES:
            sql_parts.append(f"SELECT '{tbl}|' || count(*)::text FROM {tbl};")
        verify_sql = "\n".join(sql_parts)
        q_res = subprocess.run(
            ["docker", "exec", container_name, "psql", "-U", db_user, "-d", drill_db, "-At", "-v", "ON_ERROR_STOP=1", "-c", verify_sql],
            capture_output=True, text=True, timeout=60, check=False,
        )
        if q_res.returncode != 0:
            raise RuntimeError(f"DRILL_SQL_VERIFY_FAILED:{q_res.returncode}:{q_res.stderr.strip()[:300]}")
        metrics = parse_drill_metrics(q_res.stdout)
        schema_ver = int(metrics.get("schema_version", 0))
        if schema_ver < min_schema_version:
            raise RuntimeError(f"DRILL_SCHEMA_VERSION_TOO_LOW:{schema_ver}<{min_schema_version}")
        for tbl in CRITICAL_TABLES:
            if tbl not in metrics:
                raise RuntimeError(f"DRILL_TABLE_MISSING:{tbl}")
    finally:
        subprocess.run(["docker", "rm", "-f", container_name], capture_output=True, text=True, timeout=30, check=False)

    elapsed_sec = round(time.monotonic() - t0, 2)
    cp_id = f"pg-drill-{datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S')}"
    cp_res = {"registered": False, "skipped": True}
    if not skip_register:
        cp_res = register_recovery_drill_checkpoint(
            api_base, token_file, cp_id, f"{dump_path.name}@{dump_sha[:12]}", retention_days=30,
        )

    return {
        "pass": True,
        "dump_file": str(dump_path),
        "size_bytes": size_bytes,
        "sha256": dump_sha,
        "sidecar_verified": sidecar_verified,
        "pg_image": pg_image,
        "schema_version": metrics.get("schema_version"),
        "migrations_count": metrics.get("migrations_count"),
        "table_counts": {tbl: metrics[tbl] for tbl in CRITICAL_TABLES},
        "elapsed_seconds": elapsed_sec,
        "container_cleaned": True,
        "checkpoint_id": cp_id,
        "checkpoint_registered": bool(cp_res.get("registered")),
        "checkpoint_detail": cp_res.get("error") or ("ok" if cp_res.get("registered") else "skipped"),
        "completed_at": datetime.now(timezone.utc).isoformat(),
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="SpiderPro isolated PG17 disaster-recovery restore drill")
    ap.add_argument("--backup-dir", type=Path, default=DEFAULT_BACKUP_DIR)
    ap.add_argument("--dump-file", type=Path, default=None)
    ap.add_argument("--pg-image", default=DEFAULT_PG_IMAGE)
    ap.add_argument("--db-user", default=DEFAULT_DB_USER)
    ap.add_argument("--drill-db", default=DEFAULT_DRILL_DB)
    ap.add_argument("--api-base", default=DEFAULT_API_BASE)
    ap.add_argument("--token-file", type=Path, default=DEFAULT_TOKEN_FILE)
    ap.add_argument("--min-schema-version", type=int, default=48)
    ap.add_argument("--skip-register", action="store_true")
    args = ap.parse_args(argv)
    try:
        dump_path = args.dump_file if args.dump_file is not None else select_latest_dump(args.backup_dir)
        res = run_restore_drill(
            dump_path=dump_path,
            pg_image=args.pg_image,
            db_user=args.db_user,
            drill_db=args.drill_db,
            api_base=args.api_base,
            token_file=args.token_file,
            skip_register=args.skip_register,
            min_schema_version=args.min_schema_version,
        )
        print(json.dumps(res, ensure_ascii=False))
        return 0
    except Exception as exc:
        print(json.dumps({"pass": False, "error": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
