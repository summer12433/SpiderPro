"""PostgreSQL stream_records capacity audit & cold-archive exporter.

Preserves migration 0008 append-only guarantees by default: inspects monthly
growth of `crawler.stream_records` and optionally exports records older than
`--older-than-days` into verified `.jsonl.gz` + `.sha256` cold archives.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import gzip
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

DEFAULT_CONTAINER = "crawler-platform-infra-postgres-1"
DEFAULT_DB_USER = "crawler_admin"
DEFAULT_DB_NAME = "crawler_platform"
DEFAULT_ARCHIVE_DIR = Path("/home/crawler-platform-master/backups/stream-archive")


def _psql_json(container: str, db_user: str, db_name: str, sql: str, timeout: int = 120) -> list[dict]:
    wrapped = f"SELECT coalesce(json_agg(t), '[]'::json) FROM ({sql}) t;"
    proc = subprocess.run(
        ["docker", "exec", "-i", container, "psql", "-U", db_user, "-d", db_name, "-At", "-q"],
        input=wrapped + "\n",
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        timeout=timeout,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"PSQL_FAILED:{proc.returncode}:{(proc.stderr or '').strip()[:240]}")
    raw = (proc.stdout or "").strip() or "[]"
    return json.loads(raw)


def audit_stream_records(container: str, db_user: str, db_name: str) -> dict:
    summary = _psql_json(
        container, db_user, db_name,
        """SELECT
            pg_database_size(current_database())::bigint AS pg_database_bytes,
            pg_total_relation_size('crawler.stream_records')::bigint AS stream_records_bytes,
            (SELECT count(*)::bigint FROM crawler.stream_records) AS total_chunks,
            (SELECT coalesce(sum(octet_length(data)), 0)::bigint FROM crawler.stream_records) AS raw_payload_bytes,
            (SELECT count(*)::bigint FROM crawler.runs) AS total_runs""",
    )
    monthly = _psql_json(
        container, db_user, db_name,
        """SELECT
            to_char(date_trunc('month', r.created_at), 'YYYY-MM') AS month,
            count(*)::bigint AS chunks,
            coalesce(sum(octet_length(s.data)), 0)::bigint AS payload_bytes,
            count(DISTINCT s.run_id)::bigint AS run_count
        FROM crawler.stream_records s
        JOIN crawler.runs r ON r.run_id = s.run_id
        GROUP BY 1
        ORDER BY 1 DESC
        LIMIT 24""",
    )
    return {"summary": summary[0] if summary else {}, "monthly": monthly}


def export_aged_stream_records(
    container: str,
    db_user: str,
    db_name: str,
    older_than_days: int,
    archive_dir: Path,
) -> dict:
    os.umask(0o077)
    archive_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(archive_dir, 0o700)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out_file = archive_dir / f"stream_records_older_{older_than_days}d_{stamp}.jsonl.gz"
    sql = f"""SELECT json_build_object(
            'run_id', s.run_id,
            'attempt_id', s.attempt_id,
            'stream', s.stream,
            'seq', s.seq,
            'record_sha256', encode(s.record_sha256, 'hex'),
            'data_b64', encode(s.data, 'base64'),
            'run_created_at', r.created_at
        )::text
        FROM crawler.stream_records s
        JOIN crawler.runs r ON r.run_id = s.run_id
        WHERE r.created_at < clock_timestamp() - make_interval(days => {int(older_than_days)})
        ORDER BY r.created_at ASC, s.run_id, s.stream, s.seq"""
    with tempfile.TemporaryFile() as stderr_tmp:
        proc = subprocess.Popen(
            ["docker", "exec", container, "psql", "-U", db_user, "-d", db_name, "-At", "-q", "-c", sql],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=stderr_tmp,
        )
        lines_written = 0
        try:
            assert proc.stdout is not None
            with gzip.open(out_file, "wb", compresslevel=6) as gz:
                for raw_line in proc.stdout:
                    if raw_line.strip():
                        gz.write(raw_line)
                        lines_written += 1
            proc.stdout.close()
            rc = proc.wait(timeout=600)
            if rc != 0:
                stderr_tmp.seek(0)
                stderr_bytes = stderr_tmp.read(4096)
                out_file.unlink(missing_ok=True)
                raise RuntimeError(f"EXPORT_FAILED:{rc}:{stderr_bytes.decode('utf-8', 'replace')[:240]}")
        except BaseException:
            try:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=10)
            except Exception:
                pass
            out_file.unlink(missing_ok=True)
            raise
    os.chmod(out_file, 0o600)
    h = hashlib.sha256()
    with out_file.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    digest_hex = h.hexdigest()
    sidecar = archive_dir / f"{out_file.name}.sha256"
    sidecar.write_text(f"{digest_hex}  {out_file.name}\n", encoding="utf-8")
    os.chmod(sidecar, 0o600)
    return {
        "exported": True,
        "archive_file": str(out_file),
        "lines": lines_written,
        "size_bytes": out_file.stat().st_size,
        "sha256": digest_hex,
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Audit and cold-archive SpiderPro crawler.stream_records")
    ap.add_argument("--container", default=DEFAULT_CONTAINER)
    ap.add_argument("--db-user", default=DEFAULT_DB_USER)
    ap.add_argument("--db-name", default=DEFAULT_DB_NAME)
    ap.add_argument("--older-than-days", type=int, default=90)
    ap.add_argument("--archive-dir", type=Path, default=DEFAULT_ARCHIVE_DIR)
    ap.add_argument("--export", action="store_true", help="Write compressed .jsonl.gz cold archive (default: audit only)")
    args = ap.parse_args(argv)
    try:
        out: dict = {"pass": True, "audit": audit_stream_records(args.container, args.db_user, args.db_name)}
        if args.export:
            out["archive"] = export_aged_stream_records(
                args.container, args.db_user, args.db_name, max(1, args.older_than_days), args.archive_dir,
            )
        print(json.dumps(out, ensure_ascii=False))
        return 0
    except Exception as exc:
        print(json.dumps({"pass": False, "error": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
