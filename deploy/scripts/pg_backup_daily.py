"""Daily automated PostgreSQL 17 backup, TOC verification, retention rotation,
and SpiderPro BACKUP_MANIFEST checkpoint registration.

Designed to run standalone via systemd timer on the Master host
without touching or restarting PostgreSQL, Redis, or business containers.
Never writes credentials or tokens to stdout, stderr, or disk.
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
import stat
import subprocess
import sys
import urllib.error
from urllib.parse import urlsplit
import urllib.request

DEFAULT_CONTAINER = "crawler-platform-infra-postgres-1"
DEFAULT_DB_USER = "crawler_admin"
DEFAULT_DB_NAME = "crawler_platform"
DEFAULT_BACKUP_DIR = Path("/home/crawler-platform-master/backups/pg")
DEFAULT_TOKEN_FILE = Path("/home/crawler-platform-master/secrets/management/operator.token")
DEFAULT_API_BASE = "https://127.0.0.1:18445"
DEFAULT_API_HOST_HEADER = "manage.crawler.internal"
DEFAULT_PUBLIC_API_PORT = 18446
REQUIRED_TOC_TABLES = (
    "crawler runs",
    "crawler stream_records",
    "crawler schedules",
    "crawler alert_rules",
)


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def verify_pg_restore_toc(toc_text: str) -> list[str]:
    """Return missing required table entries from `pg_restore --list` output."""
    low = toc_text.lower()
    missing = []
    for marker in REQUIRED_TOC_TABLES:
        schema, tbl = marker.split(" ", 1)
        if not (f"table data {schema} {tbl}" in low or f"table {schema} {tbl}" in low):
            missing.append(f"{schema}.{tbl}")
    return missing


def _safe_db_prefix(db_name: str) -> str:
    clean = re.sub(r"[^A-Za-z0-9._-]+", "_", (db_name or DEFAULT_DB_NAME).strip()).strip("_")
    return clean or DEFAULT_DB_NAME


def rotate_backups(backup_dir: Path, keep_count: int, *, db_name: str = DEFAULT_DB_NAME) -> list[str]:
    """Keep the newest `keep_count` *.dump backups and prune older dump+sha256 pairs."""
    if keep_count < 1 or not backup_dir.is_dir():
        return []
    prefix = f"{_safe_db_prefix(db_name)}_"
    dumps = sorted(
        (p for p in backup_dir.iterdir() if p.is_file() and p.name.startswith(prefix) and p.name.endswith(".dump")),
        key=lambda p: p.name,
        reverse=True,
    )
    removed: list[str] = []
    for stale in dumps[keep_count:]:
        sidecar = stale.with_suffix(".dump.sha256")
        try:
            stale.unlink()
            removed.append(stale.name)
        except OSError:
            pass
        if sidecar.exists():
            try:
                sidecar.unlink()
            except OSError:
                pass
    return removed


def register_checkpoint(
    api_base: str,
    token_file: Path,
    checkpoint_id: str,
    rollback_ref: str,
    retention_days: int,
) -> dict:
    for k in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"):
        os.environ.pop(k, None)
    payload = json.dumps({
        "checkpoint_id": checkpoint_id,
        "checkpoint_kind": "BACKUP_MANIFEST",
        "rollback_ref": rollback_ref,
        "retention_days": retention_days,
    }).encode("utf-8")
    headers = {
        "Content-Type": "application/json",
        "Idempotency-Key": f"pg-backup-{checkpoint_id}"[:128],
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

    candidates = [api_base.rstrip("/")]
    try:
        import socket
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            s.connect(("10.255.255.255", 1))
            primary_ip = s.getsockname()[0]
        finally:
            s.close()
        if primary_ip and not primary_ip.startswith("127."):
            candidates.append(f"https://{primary_ip}:{DEFAULT_PUBLIC_API_PORT}")
            candidates.append(f"http://{primary_ip}:{DEFAULT_PUBLIC_API_PORT}")
    except Exception:
        pass

    last_err = ""
    for base in candidates:
        try:
            parsed = urlsplit(base)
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
            req_hdrs = dict(headers)
            req = urllib.request.Request(
                base + "/api/v1/settings/checkpoints",
                data=payload,
                headers=req_hdrs,
                method="POST",
            )
            with opener.open(req, timeout=20) as resp:
                return {"registered": True, "status": resp.status, "body": json.loads(resp.read().decode("utf-8"))}
        except urllib.error.HTTPError as exc:
            last_err = f"http_{exc.code}"
        except Exception as exc:
            last_err = type(exc).__name__
    return {"registered": False, "error": last_err}


def run_backup(
    *,
    container: str,
    db_user: str,
    db_name: str,
    backup_dir: Path,
    keep_count: int,
    api_base: str,
    token_file: Path,
    skip_register: bool = False,
) -> dict:
    os.umask(0o077)
    backup_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(backup_dir, 0o700)

    now_utc = datetime.now(timezone.utc)
    stamp = now_utc.strftime("%Y%m%dT%H%M%SZ")
    dump_name = f"{_safe_db_prefix(db_name)}_{stamp}.dump"
    dump_path = backup_dir / dump_name
    tmp_path = backup_dir / f".{dump_name}.tmp"

    fd = os.open(tmp_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    try:
        with os.fdopen(fd, "wb") as out_f:
            proc = subprocess.run(
                [
                    "docker", "exec", "-i", container,
                    "pg_dump", "-U", db_user, "-d", db_name,
                    "-Fc", "--no-owner", "--no-privileges",
                ],
                stdout=out_f,
                stderr=subprocess.PIPE,
                timeout=600,
                check=False,
            )
            out_f.flush()
            os.fsync(out_f.fileno())
        if proc.returncode != 0:
            err_msg = (proc.stderr or b"").decode("utf-8", "replace").strip()[:300]
            raise RuntimeError(f"PG_DUMP_FAILED:{proc.returncode}:{err_msg}")
        os.chmod(tmp_path, 0o600)
        os.replace(tmp_path, dump_path)
    except Exception:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass
        raise

    size_bytes = dump_path.stat().st_size
    if size_bytes < 1024:
        raise RuntimeError(f"PG_DUMP_TOO_SMALL:{size_bytes}")

    with dump_path.open("rb") as dump_in:
        verify_proc = subprocess.run(
            ["docker", "exec", "-i", container, "pg_restore", "--list"],
            stdin=dump_in,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=120,
            check=False,
        )
    if verify_proc.returncode != 0:
        err_msg = (verify_proc.stderr or b"").decode("utf-8", "replace").strip()[:300]
        raise RuntimeError(f"PG_RESTORE_LIST_FAILED:{verify_proc.returncode}:{err_msg}")
    toc_text = (verify_proc.stdout or b"").decode("utf-8", "replace")
    missing_tables = verify_pg_restore_toc(toc_text)
    if missing_tables:
        raise RuntimeError("PG_BACKUP_TOC_MISSING:" + ",".join(missing_tables))

    digest_hex = sha256_file(dump_path)
    sidecar = backup_dir / f"{dump_name}.sha256"
    sidecar.write_text(f"{digest_hex}  {dump_name}\n", encoding="utf-8")
    os.chmod(sidecar, 0o600)

    pruned = rotate_backups(backup_dir, keep_count, db_name=db_name)

    cp_id = f"pg-backup-{now_utc.strftime('%Y%m%d-%H%M%S')}"
    cp_res = {"registered": False, "skipped": True}
    if not skip_register:
        cp_res = register_checkpoint(api_base, token_file, cp_id, str(dump_path), keep_count)

    return {
        "pass": True,
        "backup_file": str(dump_path),
        "size_bytes": size_bytes,
        "sha256": digest_hex,
        "toc_lines": len(toc_text.splitlines()),
        "toc_verified": True,
        "rotated_removed": pruned,
        "checkpoint_id": cp_id,
        "checkpoint_registered": bool(cp_res.get("registered")),
        "checkpoint_detail": cp_res.get("error") or ("ok" if cp_res.get("registered") else "skipped"),
        "completed_at": datetime.now(timezone.utc).isoformat(),
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="SpiderPro PG17 automated backup + TOC verification + rotation")
    ap.add_argument("--container", default=DEFAULT_CONTAINER)
    ap.add_argument("--db-user", default=DEFAULT_DB_USER)
    ap.add_argument("--db-name", default=DEFAULT_DB_NAME)
    ap.add_argument("--backup-dir", type=Path, default=DEFAULT_BACKUP_DIR)
    ap.add_argument("--keep-count", type=int, default=14)
    ap.add_argument("--api-base", default=DEFAULT_API_BASE)
    ap.add_argument("--token-file", type=Path, default=DEFAULT_TOKEN_FILE)
    ap.add_argument("--skip-register", action="store_true")
    args = ap.parse_args(argv)
    try:
        res = run_backup(
            container=args.container,
            db_user=args.db_user,
            db_name=args.db_name,
            backup_dir=args.backup_dir,
            keep_count=max(1, min(365, args.keep_count)),
            api_base=args.api_base,
            token_file=args.token_file,
            skip_register=args.skip_register,
        )
        print(json.dumps(res, ensure_ascii=False))
        return 0
    except Exception as exc:
        print(json.dumps({"pass": False, "error": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
