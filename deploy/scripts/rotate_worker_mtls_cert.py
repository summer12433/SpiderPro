"""Zero-downtime SpiderPro Worker mTLS certificate audit, stale-cert revocation,
and overlap rotation tool.

Designed for the Linux Master host holding the private CA material.
Security guarantees:
- Never prints or logs private key material, tokens, or DSNs.
- Always inserts the new certificate into `crawler.worker_certificates` BEFORE
  touching worker disk so old and new certs overlap with zero downtime.
- Refuses to revoke any certificate currently presented in `crawler.worker_presence`
  or any sole remaining valid certificate of an `ACTIVE` worker.
- Local worker installation verifies `--check-config`, preflight, systemd active
  status, and live `worker_presence` cutover, with automatic rollback on failure.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import time
import uuid

DEFAULT_PG_CONTAINER = "crawler-platform-infra-postgres-1"
DEFAULT_DB_USER = "crawler_admin"
DEFAULT_DB_NAME = "crawler_platform"
DEFAULT_CA_CERT = Path("/root/crawler-pki-r1/ca.pem")
DEFAULT_CA_KEY = Path("/root/crawler-pki-r1/ca.key")
DEFAULT_TRUST_DOMAIN = "crawler.internal"
DEFAULT_STAGE_ROOT = Path("/root/crawler-pki-r1/rotations")
DEFAULT_LOCAL_WORKER_DIR = Path("/home/crawler-platform-worker")
DEFAULT_LOCAL_WORKER_SERVICE = "crawler-platform-worker-worker.service"

WORKER_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,128}$")
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")


def parse_openssl_dates(dates_stdout: str) -> tuple[str, str]:
    """Parse `openssl x509 -noout -dates` output into ISO-8601 UTC strings."""
    nb = na = ""
    for line in dates_stdout.splitlines():
        line = line.strip()
        if line.startswith("notBefore="):
            nb = line.split("=", 1)[1].strip()
        elif line.startswith("notAfter="):
            na = line.split("=", 1)[1].strip()
    if not nb or not na:
        raise RuntimeError("OPENSSL_DATES_PARSE_FAILED")

    def _to_iso(raw: str) -> str:
        cleaned = re.sub(r"\s+", " ", raw).replace(" GMT", "")
        dt = datetime.strptime(cleaned, "%b %d %H:%M:%S %Y").replace(tzinfo=timezone.utc)
        return dt.isoformat()

    return _to_iso(nb), _to_iso(na)


def build_cert_ext_config(worker_id: str, trust_domain: str = DEFAULT_TRUST_DOMAIN) -> str:
    if not WORKER_ID_RE.fullmatch(worker_id):
        raise ValueError(f"INVALID_WORKER_ID:{worker_id}")
    return (
        "[req]\n"
        "distinguished_name = dn\n"
        "req_extensions = v3_req\n"
        "prompt = no\n"
        "[dn]\n"
        f"CN = {worker_id}\n"
        "[v3_req]\n"
        "basicConstraints = critical, CA:FALSE\n"
        "keyUsage = critical, digitalSignature, keyEncipherment\n"
        "extendedKeyUsage = clientAuth\n"
        f"subjectAltName = URI:spiffe://{trust_domain}/workers/{worker_id}\n"
    )


def psql_exec(container: str, db_user: str, db_name: str, sql: str) -> str:
    proc = subprocess.run(
        [
            "docker", "exec", "-i", container,
            "psql", "-U", db_user, "-d", db_name,
            "-At", "-F", "|", "-v", "ON_ERROR_STOP=1",
        ],
        input=sql,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"PSQL_FAILED:{proc.returncode}:{proc.stderr.strip()[:300]}")
    return proc.stdout


def audit_certificates(
    *,
    container: str = DEFAULT_PG_CONTAINER,
    db_user: str = DEFAULT_DB_USER,
    db_name: str = DEFAULT_DB_NAME,
    warn_days: int = 30,
) -> dict:
    sql = (
        "SELECT w.worker_id, w.status, COALESCE(p.state, 'NEVER'), COALESCE(p.certificate_sha256, ''), "
        "       COALESCE(c.certificate_sha256, ''), COALESCE(c.not_before::text, ''), "
        "       COALESCE(c.not_after::text, ''), COALESCE(c.revoked_at::text, '') "
        "FROM crawler.workers w "
        "LEFT JOIN crawler.worker_presence p ON p.worker_id = w.worker_id "
        "LEFT JOIN crawler.worker_certificates c ON c.worker_id = w.worker_id "
        "ORDER BY w.worker_id, c.not_after DESC NULLS LAST;\n"
    )
    raw = psql_exec(container, db_user, db_name, sql)
    now = datetime.now(timezone.utc)
    workers: dict[str, dict] = {}
    expiring_soon: list[dict] = []
    stale_disabled_certs: list[dict] = []

    for line in raw.splitlines():
        if not line.strip():
            continue
        parts = line.split("|")
        if len(parts) < 8:
            continue
        wid, w_status, p_state, p_sha, c_sha, nb, na, rev = parts[:8]
        entry = workers.setdefault(wid, {
            "worker_id": wid,
            "status": w_status,
            "presence_state": p_state,
            "active_presence_cert_sha256": p_sha or None,
            "certificates": [],
        })
        if not c_sha:
            continue
        days_left = None
        is_expired = False
        if na:
            try:
                iso_na = na.replace(" ", "T")
                if re.search(r"[+-]\d{2}$", iso_na):
                    iso_na += ":00"
                elif iso_na.endswith("Z"):
                    iso_na = iso_na[:-1] + "+00:00"
                na_dt = datetime.fromisoformat(iso_na)
                if na_dt.tzinfo is None:
                    na_dt = na_dt.replace(tzinfo=timezone.utc)
                is_expired = na_dt <= now
                days_left = max(0, int((na_dt - now).total_seconds() // 86400))
            except Exception:
                days_left = None
                is_expired = False
        cert_status = "REVOKED" if rev else ("EXPIRED" if is_expired else "VALID")
        cert_item = {
            "certificate_sha256": c_sha,
            "status": cert_status,
            "is_live_presented": bool(p_sha and p_sha == c_sha),
            "not_before": nb,
            "not_after": na,
            "days_remaining": days_left,
            "revoked_at": rev or None,
        }
        entry["certificates"].append(cert_item)
        if w_status == "ACTIVE" and cert_item["is_live_presented"] and days_left is not None and days_left <= warn_days:
            expiring_soon.append({"worker_id": wid, "certificate_sha256": c_sha, "days_remaining": days_left})
        if w_status == "DISABLED" and cert_status == "VALID":
            stale_disabled_certs.append({"worker_id": wid, "certificate_sha256": c_sha, "days_remaining": days_left})

    return {
        "audited_at": now.isoformat(),
        "warn_days": warn_days,
        "workers": list(workers.values()),
        "expiring_active_certs": expiring_soon,
        "stale_disabled_valid_certs": stale_disabled_certs,
    }


def _sql_lit(val: str) -> str:
    return "'" + val.replace("'", "''") + "'"


def revoke_disabled_worker_certs(
    *,
    worker_ids: list[str],
    actor_id: str = "ops-cert-rotation",
    dry_run: bool = True,
    container: str = DEFAULT_PG_CONTAINER,
    db_user: str = DEFAULT_DB_USER,
    db_name: str = DEFAULT_DB_NAME,
) -> dict:
    for wid in worker_ids:
        if not WORKER_ID_RE.fullmatch(wid):
            raise ValueError(f"INVALID_WORKER_ID:{wid}")
    audit = audit_certificates(container=container, db_user=db_user, db_name=db_name)
    by_wid = {w["worker_id"]: w for w in audit["workers"]}
    targets: list[tuple[str, str]] = []
    skipped: list[dict] = []
    for wid in worker_ids:
        w = by_wid.get(wid)
        if not w:
            skipped.append({"worker_id": wid, "reason": "WORKER_NOT_FOUND"})
            continue
        if w["status"] != "DISABLED":
            skipped.append({"worker_id": wid, "reason": f"REFUSED_NON_DISABLED:{w['status']}"})
            continue
        for c in w["certificates"]:
            if c["status"] != "VALID":
                continue
            if c["is_live_presented"] and w["presence_state"] == "ONLINE":
                skipped.append({"worker_id": wid, "certificate_sha256": c["certificate_sha256"], "reason": "REFUSED_ONLINE_CERT"})
                continue
            targets.append((wid, c["certificate_sha256"]))

    if dry_run or not targets:
        return {"dry_run": dry_run, "revoked": [{"worker_id": w, "certificate_sha256": s} for w, s in targets], "skipped": skipped}

    stmts = ["BEGIN;"]
    for wid, sha in targets:
        ev_id = str(uuid.uuid4())
        stmts.append(
            f"UPDATE crawler.worker_certificates SET revoked_at = clock_timestamp() "
            f"WHERE worker_id = {_sql_lit(wid)} AND certificate_sha256 = {_sql_lit(sha)} AND revoked_at IS NULL;"
        )
        stmts.append(
            f"INSERT INTO crawler.audit_events("
            f"event_id, occurred_at, actor_kind, actor_id, action, outcome, worker_id, certificate_sha256"
            f") VALUES ("
            f"{_sql_lit(ev_id)}::uuid, clock_timestamp(), 'operator', {_sql_lit(actor_id)}, "
            f"'worker.registry.certificate_revoked', 'accepted', {_sql_lit(wid)}, {_sql_lit(sha)});"
        )
    stmts.append("COMMIT;")
    psql_exec(container, db_user, db_name, "\n".join(stmts) + "\n")
    return {"dry_run": False, "revoked": [{"worker_id": w, "certificate_sha256": s} for w, s in targets], "skipped": skipped}


def generate_signed_worker_cert(
    *,
    worker_id: str,
    ca_cert: Path,
    ca_key: Path,
    out_dir: Path,
    days: int = 365,
    trust_domain: str = DEFAULT_TRUST_DOMAIN,
) -> dict:
    if not WORKER_ID_RE.fullmatch(worker_id):
        raise ValueError(f"INVALID_WORKER_ID:{worker_id}")
    if not 30 <= days <= 825:
        raise ValueError(f"INVALID_DAYS:{days}")
    if not ca_cert.is_file() or not ca_key.is_file():
        raise FileNotFoundError("CA_MATERIAL_MISSING")

    os.umask(0o077)
    out_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(out_dir, 0o700)
    key_path = out_dir / "worker-key.pem"
    csr_path = out_dir / "worker.csr"
    crt_path = out_dir / "worker.pem"
    ext_path = out_dir / "ext.cnf"
    ext_path.write_text(build_cert_ext_config(worker_id, trust_domain), encoding="utf-8")

    try:
        subprocess.run(
            ["openssl", "ecparam", "-name", "prime256v1", "-genkey", "-noout", "-out", str(key_path)],
            check=True, capture_output=True, text=True, timeout=30,
        )
        os.chmod(key_path, 0o600)
        subprocess.run(
            ["openssl", "req", "-new", "-key", str(key_path), "-config", str(ext_path), "-out", str(csr_path)],
            check=True, capture_output=True, text=True, timeout=30,
        )
        subprocess.run(
            [
                "openssl", "x509", "-req", "-in", str(csr_path),
                "-CA", str(ca_cert), "-CAkey", str(ca_key), "-CAcreateserial",
                "-out", str(crt_path), "-days", str(days), "-sha256",
                "-extfile", str(ext_path), "-extensions", "v3_req",
            ],
            check=True, capture_output=True, text=True, timeout=30,
        )
        os.chmod(crt_path, 0o644)
        der_bytes = subprocess.run(
            ["openssl", "x509", "-in", str(crt_path), "-outform", "DER"],
            check=True, capture_output=True, timeout=15,
        ).stdout
        cert_sha = hashlib.sha256(der_bytes).hexdigest()
        dates_txt = subprocess.run(
            ["openssl", "x509", "-in", str(crt_path), "-noout", "-dates"],
            check=True, capture_output=True, text=True, timeout=15,
        ).stdout
        not_before, not_after = parse_openssl_dates(dates_txt)
        # Verify signed cert chains cleanly to CA
        subprocess.run(
            ["openssl", "verify", "-CAfile", str(ca_cert), str(crt_path)],
            check=True, capture_output=True, text=True, timeout=15,
        )
    finally:
        csr_path.unlink(missing_ok=True)
        ext_path.unlink(missing_ok=True)

    return {
        "worker_id": worker_id,
        "certificate_sha256": cert_sha,
        "not_before": not_before,
        "not_after": not_after,
        "cert_path": str(crt_path),
        "key_path": str(key_path),
    }


def sign_worker_csr(
    *,
    worker_id: str,
    csr_path: Path,
    ca_cert: Path,
    ca_key: Path,
    out_cert_path: Path,
    days: int = 365,
    trust_domain: str = DEFAULT_TRUST_DOMAIN,
) -> dict:
    """Sign a worker-generated CSR on Master CA without any private key ever leaving the worker."""
    if not WORKER_ID_RE.fullmatch(worker_id):
        raise ValueError(f"INVALID_WORKER_ID:{worker_id}")
    if not 30 <= days <= 825:
        raise ValueError(f"INVALID_DAYS:{days}")
    if not csr_path.is_file() or not ca_cert.is_file() or not ca_key.is_file():
        raise FileNotFoundError("CSR_OR_CA_MATERIAL_MISSING")

    os.umask(0o077)
    out_cert_path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile("w", suffix=".cnf", delete=False, encoding="utf-8") as ef:
        ef.write(build_cert_ext_config(worker_id, trust_domain))
        ext_path = Path(ef.name)
    try:
        subprocess.run(
            [
                "openssl", "x509", "-req", "-in", str(csr_path),
                "-CA", str(ca_cert), "-CAkey", str(ca_key), "-CAcreateserial",
                "-out", str(out_cert_path), "-days", str(days), "-sha256",
                "-extfile", str(ext_path), "-extensions", "v3_req",
            ],
            check=True, capture_output=True, text=True, timeout=30,
        )
        os.chmod(out_cert_path, 0o644)
        der_bytes = subprocess.run(
            ["openssl", "x509", "-in", str(out_cert_path), "-outform", "DER"],
            check=True, capture_output=True, timeout=15,
        ).stdout
        cert_sha = hashlib.sha256(der_bytes).hexdigest()
        dates_txt = subprocess.run(
            ["openssl", "x509", "-in", str(out_cert_path), "-noout", "-dates"],
            check=True, capture_output=True, text=True, timeout=15,
        ).stdout
        not_before, not_after = parse_openssl_dates(dates_txt)
        subprocess.run(
            ["openssl", "verify", "-CAfile", str(ca_cert), str(out_cert_path)],
            check=True, capture_output=True, text=True, timeout=15,
        )
    finally:
        ext_path.unlink(missing_ok=True)

    return {
        "worker_id": worker_id,
        "certificate_sha256": cert_sha,
        "not_before": not_before,
        "not_after": not_after,
        "cert_path": str(out_cert_path),
    }


def register_worker_cert_in_pg(
    *,
    worker_id: str,
    cert_sha256: str,
    not_before: str,
    not_after: str,
    actor_id: str = "ops-cert-rotation",
    container: str = DEFAULT_PG_CONTAINER,
    db_user: str = DEFAULT_DB_USER,
    db_name: str = DEFAULT_DB_NAME,
) -> None:
    if not SHA256_RE.fullmatch(cert_sha256):
        raise ValueError("INVALID_CERT_SHA256")
    ev_id = str(uuid.uuid4())
    sql = (
        "BEGIN;\n"
        f"INSERT INTO crawler.worker_certificates(certificate_sha256, worker_id, not_before, not_after, registered_by) "
        f"VALUES ({_sql_lit(cert_sha256)}, {_sql_lit(worker_id)}, {_sql_lit(not_before)}::timestamptz, "
        f"{_sql_lit(not_after)}::timestamptz, {_sql_lit(actor_id)}) ON CONFLICT (certificate_sha256) DO NOTHING;\n"
        f"INSERT INTO crawler.audit_events(event_id, occurred_at, actor_kind, actor_id, action, outcome, worker_id, certificate_sha256) "
        f"VALUES ({_sql_lit(ev_id)}::uuid, clock_timestamp(), 'operator', {_sql_lit(actor_id)}, "
        f"'worker.registry.certificate_added', 'accepted', {_sql_lit(worker_id)}, {_sql_lit(cert_sha256)});\n"
        "COMMIT;\n"
    )
    psql_exec(container, db_user, db_name, sql)


def _resolve_local_worker_run_as(
    worker_dir: Path,
    service_name: str,
    cfg_path: Path,
) -> tuple[int, int] | None:
    """Resolve non-root (uid, gid) to drop privileges for worker-agent --check-config when running as root."""
    geteuid = getattr(os, "geteuid", None)
    if not callable(geteuid) or geteuid() != 0:
        return None
    try:
        res = subprocess.run(
            ["systemctl", "show", service_name, "-p", "User", "--value"],
            capture_output=True, text=True, timeout=10, check=False,
        )
        svc_user = (res.stdout or "").strip() if res.returncode == 0 else ""
    except Exception:
        svc_user = ""
    if svc_user and svc_user not in ("root", "0"):
        uid: int | None = None
        gid: int | None = None
        try:
            import pwd  # type: ignore[import-not-found]
            pw = pwd.getpwnam(svc_user) if not svc_user.isdigit() else pwd.getpwuid(int(svc_user))
            uid, gid = pw.pw_uid, pw.pw_gid
        except Exception:
            if svc_user.isdigit():
                uid = int(svc_user)
        if uid is not None and uid != 0:
            try:
                g_res = subprocess.run(
                    ["systemctl", "show", service_name, "-p", "Group", "--value"],
                    capture_output=True, text=True, timeout=10, check=False,
                )
                svc_group = (g_res.stdout or "").strip() if g_res.returncode == 0 else ""
                if svc_group:
                    import grp  # type: ignore[import-not-found]
                    gid = int(svc_group) if svc_group.isdigit() else grp.getgrnam(svc_group).gr_gid
            except Exception:
                pass
            return uid, (gid if gid is not None else uid)
    for probe in (worker_dir / "state", cfg_path, worker_dir / "tls" / "worker-key.pem", worker_dir):
        try:
            st = os.stat(probe)
            if st.st_uid != 0:
                return st.st_uid, st.st_gid
        except OSError:
            continue
    return None


def install_cert_on_local_worker(
    *,
    worker_id: str,
    new_cert_path: Path,
    new_key_path: Path,
    expected_sha256: str,
    worker_dir: Path = DEFAULT_LOCAL_WORKER_DIR,
    service_name: str = DEFAULT_LOCAL_WORKER_SERVICE,
    container: str = DEFAULT_PG_CONTAINER,
    db_user: str = DEFAULT_DB_USER,
    db_name: str = DEFAULT_DB_NAME,
) -> dict:
    tls_dir = worker_dir / "tls"
    dst_cert = tls_dir / "worker.pem"
    dst_key = tls_dir / "worker-key.pem"
    cfg_path = worker_dir / "etc/worker-agent.json"
    if not cfg_path.is_file() and (worker_dir / "etc/worker.json").is_file():
        cfg_path = worker_dir / "etc/worker.json"
    bin_path = worker_dir / "bin/worker-agent"
    pre_path = worker_dir / "deploy/preflight/crawler-platform-worker-worker.sh"

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    bak_dir = worker_dir / "deploy/backups" / f"cert-rotate-{stamp}"
    bak_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(bak_dir, 0o700)

    cert_st = dst_cert.stat()
    key_st = dst_key.stat()
    shutil.copy2(dst_cert, bak_dir / "worker.pem")
    shutil.copy2(dst_key, bak_dir / "worker-key.pem")

    try:
        shutil.copy2(new_cert_path, dst_cert)
        os.chmod(dst_cert, cert_st.st_mode & 0o777)
        if hasattr(os, "chown"):
            os.chown(dst_cert, cert_st.st_uid, cert_st.st_gid)

        shutil.copy2(new_key_path, dst_key)
        os.chmod(dst_key, key_st.st_mode & 0o777)
        if hasattr(os, "chown"):
            os.chown(dst_key, key_st.st_uid, key_st.st_gid)

        chk_kwargs: dict = {"capture_output": True, "text": True, "timeout": 30}
        run_as = _resolve_local_worker_run_as(worker_dir, service_name, cfg_path)
        if run_as is not None:
            chk_kwargs["user"] = run_as[0]
            chk_kwargs["group"] = run_as[1]
        chk = subprocess.run([str(bin_path), "--config", str(cfg_path), "--check-config"], **chk_kwargs)
        if chk.returncode != 0:
            raise RuntimeError(f"WORKER_CHECK_CONFIG_FAILED:{chk.stderr.strip()[:240]}")
        if pre_path.is_file():
            pr = subprocess.run(["/bin/bash", str(pre_path)], capture_output=True, text=True, timeout=30)
            if pr.returncode != 0:
                raise RuntimeError(f"WORKER_PREFLIGHT_FAILED:{pr.stderr.strip()[:240]}")

        subprocess.run(["systemctl", "restart", service_name], check=True, timeout=60)
        # Poll PG worker_presence up to 20s for live mTLS handshake with new certificate_sha256
        live_sha = ""
        deadline = time.monotonic() + 20.0
        while time.monotonic() < deadline:
            time.sleep(1.0)
            out = psql_exec(
                container, db_user, db_name,
                f"SELECT state || '|' || certificate_sha256 FROM crawler.worker_presence WHERE worker_id = {_sql_lit(worker_id)};\n",
            ).strip()
            if out == f"ONLINE|{expected_sha256}":
                live_sha = expected_sha256
                break
            live_sha = out
        if live_sha != expected_sha256:
            raise RuntimeError(f"PRESENCE_CUTOVER_NOT_CONFIRMED:{live_sha}")
    except Exception:
        # Automatic rollback
        shutil.copy2(bak_dir / "worker.pem", dst_cert)
        os.chmod(dst_cert, cert_st.st_mode & 0o777)
        if hasattr(os, "chown"):
            os.chown(dst_cert, cert_st.st_uid, cert_st.st_gid)
        shutil.copy2(bak_dir / "worker-key.pem", dst_key)
        os.chmod(dst_key, key_st.st_mode & 0o777)
        if hasattr(os, "chown"):
            os.chown(dst_key, key_st.st_uid, key_st.st_gid)
        subprocess.run(["systemctl", "restart", service_name], check=False, timeout=60)
        raise

    return {
        "installed_local": True,
        "backup_dir": str(bak_dir),
        "live_presence_cert_sha256": expected_sha256,
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="SpiderPro zero-downtime Worker mTLS certificate manager")
    ap.add_argument("--mode", choices=("audit", "revoke-stale", "rotate", "sign-csr"), default="audit")
    ap.add_argument("--worker-id", default="")
    ap.add_argument("--worker-ids", default="", help="Comma-separated DISABLED worker IDs for revoke-stale")
    ap.add_argument("--csr-file", type=Path, default=None, help="Public CSR PEM path for --mode sign-csr")
    ap.add_argument("--out-cert", type=Path, default=None, help="Output signed cert PEM path for --mode sign-csr")
    ap.add_argument("--days", type=int, default=365)
    ap.add_argument("--warn-days", type=int, default=30)
    ap.add_argument("--install-local", action="store_true", help="Install & cutover rotated cert on the local co-located worker")
    ap.add_argument("--revoke-old", action="store_true", help="Revoke old cert ONLY after confirmed cutover")
    ap.add_argument("--apply", action="store_true", help="Apply mutations (default is dry-run)")
    ap.add_argument("--container", default=DEFAULT_PG_CONTAINER)
    ap.add_argument("--db-user", default=DEFAULT_DB_USER)
    ap.add_argument("--db-name", default=DEFAULT_DB_NAME)
    ap.add_argument("--ca-cert", type=Path, default=DEFAULT_CA_CERT)
    ap.add_argument("--ca-key", type=Path, default=DEFAULT_CA_KEY)
    ap.add_argument("--stage-root", type=Path, default=DEFAULT_STAGE_ROOT)
    args = ap.parse_args(argv)

    try:
        if args.mode == "audit":
            res = audit_certificates(
                container=args.container, db_user=args.db_user, db_name=args.db_name, warn_days=args.warn_days,
            )
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0
        if args.mode == "revoke-stale":
            wids = [w.strip() for w in args.worker_ids.split(",") if w.strip()]
            if not wids:
                raise ValueError("WORKER_IDS_REQUIRED")
            res = revoke_disabled_worker_certs(
                worker_ids=wids, dry_run=not args.apply,
                container=args.container, db_user=args.db_user, db_name=args.db_name,
            )
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0
        if args.mode == "sign-csr":
            wid = args.worker_id.strip()
            if not WORKER_ID_RE.fullmatch(wid) or args.csr_file is None or args.out_cert is None:
                raise ValueError("SIGN_CSR_ARGS_REQUIRED")
            signed = sign_worker_csr(
                worker_id=wid, csr_path=args.csr_file, ca_cert=args.ca_cert,
                ca_key=args.ca_key, out_cert_path=args.out_cert, days=args.days,
            )
            if args.apply:
                register_worker_cert_in_pg(
                    worker_id=wid, cert_sha256=signed["certificate_sha256"],
                    not_before=signed["not_before"], not_after=signed["not_after"],
                    container=args.container, db_user=args.db_user, db_name=args.db_name,
                )
            signed["pg_registered"] = bool(args.apply)
            print(json.dumps(signed, ensure_ascii=False, indent=2))
            return 0

        # rotate mode
        wid = args.worker_id.strip()
        if not WORKER_ID_RE.fullmatch(wid):
            raise ValueError("INVALID_WORKER_ID")
        before = audit_certificates(container=args.container, db_user=args.db_user, db_name=args.db_name)
        w_row = next((w for w in before["workers"] if w["worker_id"] == wid), None)
        if not w_row:
            raise RuntimeError(f"WORKER_NOT_FOUND:{wid}")
        old_sha = w_row.get("active_presence_cert_sha256")
        if not args.apply:
            print(json.dumps({
                "dry_run": True,
                "worker_id": wid,
                "current_live_cert_sha256": old_sha,
                "planned_days": args.days,
                "install_local": args.install_local,
                "revoke_old_after_cutover": args.revoke_old,
            }, ensure_ascii=False, indent=2))
            return 0

        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        stage_dir = args.stage_root / f"{wid}-{stamp}"
        gen = generate_signed_worker_cert(
            worker_id=wid, ca_cert=args.ca_cert, ca_key=args.ca_key, out_dir=stage_dir, days=args.days,
        )
        register_worker_cert_in_pg(
            worker_id=wid,
            cert_sha256=gen["certificate_sha256"],
            not_before=gen["not_before"],
            not_after=gen["not_after"],
            container=args.container, db_user=args.db_user, db_name=args.db_name,
        )
        out = {
            "dry_run": False,
            "worker_id": wid,
            "old_cert_sha256": old_sha,
            "new_cert_sha256": gen["certificate_sha256"],
            "not_before": gen["not_before"],
            "not_after": gen["not_after"],
            "stage_dir": str(stage_dir),
            "pg_registered": True,
            "installed_local": False,
            "old_revoked": False,
        }
        if args.install_local:
            inst = install_cert_on_local_worker(
                worker_id=wid,
                new_cert_path=Path(gen["cert_path"]),
                new_key_path=Path(gen["key_path"]),
                expected_sha256=gen["certificate_sha256"],
                container=args.container, db_user=args.db_user, db_name=args.db_name,
            )
            out.update(inst)
            if args.revoke_old and old_sha and old_sha != gen["certificate_sha256"]:
                ev_id = str(uuid.uuid4())
                rev_sql = (
                    "BEGIN;\n"
                    f"UPDATE crawler.worker_certificates SET revoked_at = clock_timestamp() "
                    f"WHERE worker_id = {_sql_lit(wid)} AND certificate_sha256 = {_sql_lit(old_sha)} AND revoked_at IS NULL;\n"
                    f"INSERT INTO crawler.audit_events(event_id, occurred_at, actor_kind, actor_id, action, outcome, worker_id, certificate_sha256) "
                    f"VALUES ({_sql_lit(ev_id)}::uuid, clock_timestamp(), 'operator', 'ops-cert-rotation', "
                    f"'worker.registry.certificate_revoked', 'accepted', {_sql_lit(wid)}, {_sql_lit(old_sha)});\n"
                    "COMMIT;\n"
                )
                psql_exec(args.container, args.db_user, args.db_name, rev_sql)
                out["old_revoked"] = True
        print(json.dumps(out, ensure_ascii=False, indent=2))
        return 0
    except Exception as exc:
        print(json.dumps({"pass": False, "error": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
