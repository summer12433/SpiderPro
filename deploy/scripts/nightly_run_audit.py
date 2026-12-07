"""SpiderPro production readiness, nightly batch audit & WeCom morning digest CLI.

Queries SpiderPro HTTPS APIs (bypassing host proxies, supporting both external
`:18446` and local loopback SNI `127.0.0.1:18445` with operator token file) to
produce a concise, zero-secret readiness and post-run health report covering:
- Cluster nodes online status, CPU/Mem/Disk headroom (<85% warn)
- Active worker mTLS certificate remaining days (>30d warn)
- PG Schema revision, DB size, latest BACKUP_MANIFEST & RECOVERY_DRILL checkpoints
- Scheduled Cron tasks (next_run, timeout_sec, backfill_command, last_run health)
- Active alerts / alert_events count
- Optional `--notify-wecom` morning digest (reads WeCom webhook from local PG
  `crawler.platform_bot_configs` at runtime; never prints or logs the secret key).
"""
from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import http.client
import json
import os
from pathlib import Path
import socket
import ssl
import subprocess
import sys
from urllib.parse import urlsplit
import urllib.request

DEFAULT_BASE_URL = "https://127.0.0.1:18446"
DEFAULT_MGMT_PORT = 18445
DEFAULT_SNI_HOST = "manage.crawler.internal"
DEFAULT_PG_CONTAINER = "crawler-platform-infra-postgres-1"
DEFAULT_DB_USER = "crawler_admin"
DEFAULT_DB_NAME = "crawler_platform"


def _build_ssl_context(*, insecure: bool = True, ca_cert: Path | None = None) -> ssl.SSLContext:
    if insecure:
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
    else:
        ctx = ssl.create_default_context(cafile=str(ca_cert) if ca_cert else None)
    ctx.set_alpn_protocols(["http/1.1"])
    return ctx


def build_opener(
    *,
    insecure: bool = True,
    ca_cert: Path | None = None,
    sni_host: str = "",
) -> urllib.request.OpenerDirector:
    for k in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"):
        os.environ.pop(k, None)
    ctx = _build_ssl_context(insecure=insecure, ca_cert=ca_cert)
    opener = urllib.request.build_opener(
        urllib.request.ProxyHandler({}),
        urllib.request.HTTPSHandler(context=ctx),
    )
    opener._spiderpro_ssl_context = ctx  # type: ignore[attr-defined]
    opener._spiderpro_sni_host = (sni_host or "").strip()  # type: ignore[attr-defined]
    return opener


def _resolve_sni_target(base_url: str, sni_host: str = "") -> tuple[str, int, str] | None:
    parsed = urlsplit(base_url.rstrip("/"))
    if parsed.scheme != "https":
        return None
    connect_host = parsed.hostname or "127.0.0.1"
    connect_port = parsed.port or 443
    explicit = (sni_host or "").strip()
    if explicit:
        return connect_host, connect_port, explicit
    if connect_host in ("127.0.0.1", "::1", "localhost") and parsed.port == DEFAULT_MGMT_PORT:
        return connect_host, connect_port, DEFAULT_SNI_HOST
    return None


def _request_json(
    opener: urllib.request.OpenerDirector,
    method: str,
    base_url: str,
    path: str,
    headers: dict[str, str],
    body: bytes | None = None,
    *,
    sni_host: str = "",
) -> dict:
    base = base_url.rstrip("/")
    effective_sni = (sni_host or getattr(opener, "_spiderpro_sni_host", "")).strip()
    sni_target = _resolve_sni_target(base, effective_sni)
    if sni_target is not None:
        connect_host, connect_port, target_sni = sni_target
        ctx = getattr(opener, "_spiderpro_ssl_context", None) or _build_ssl_context(insecure=True)
        raw_sock = socket.create_connection((connect_host, connect_port), timeout=15)
        try:
            tls_sock = ctx.wrap_socket(raw_sock, server_hostname=target_sni)
        except Exception:
            raw_sock.close()
            raise
        conn = http.client.HTTPSConnection(target_sni, port=connect_port, timeout=20, context=ctx)
        conn.sock = tls_sock
        try:
            req_hdrs = dict(headers)
            req_hdrs["Host"] = target_sni
            conn.request(method, path, body=body, headers=req_hdrs)
            resp = conn.getresponse()
            raw = resp.read().decode("utf-8", "replace")
            if resp.status < 200 or resp.status >= 300:
                raise RuntimeError(f"HTTP_{resp.status}:{path}")
            return json.loads(raw)
        finally:
            conn.close()
    req = urllib.request.Request(base + path, data=body, headers=headers, method=method)
    with opener.open(req, timeout=20) as resp:
        return json.loads(resp.read().decode("utf-8"))


def fetch_json(
    opener: urllib.request.OpenerDirector,
    base_url: str,
    path: str,
    token: str = "",
    *,
    sni_host: str = "",
) -> dict:
    headers = {"Accept": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
        if token.startswith("tpsess_"):
            headers["X-SpiderPro-Session"] = token
    return _request_json(opener, "GET", base_url, path, headers, sni_host=sni_host)


def post_json(
    opener: urllib.request.OpenerDirector,
    base_url: str,
    path: str,
    payload: dict,
    token: str = "",
    *,
    sni_host: str = "",
) -> dict:
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    headers = {"Accept": "application/json", "Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
        if token.startswith("tpsess_"):
            headers["X-SpiderPro-Session"] = token
    return _request_json(opener, "POST", base_url, path, headers, body=body, sni_host=sni_host)


def login_session(opener: urllib.request.OpenerDirector, base_url: str, username: str, password: str) -> str:
    res = post_json(opener, base_url, "/api/v1/users/login", {"username": username, "password": password})
    tok = str(res.get("access_token") or "").strip()
    if not tok:
        raise RuntimeError("LOGIN_TOKEN_MISSING")
    return tok


def logout_session(opener: urllib.request.OpenerDirector, base_url: str, token: str) -> None:
    if not token:
        return
    try:
        post_json(opener, base_url, "/api/v1/users/logout", {}, token=token)
    except Exception:
        pass


def evaluate_cluster_readiness(
    *,
    workers_payload: dict,
    tasks_payload: dict,
    settings_payload: dict,
    alerts_payload: dict,
    disk_warn_pct: float = 85.0,
    cert_warn_days: int = 30,
) -> dict:
    issues: list[dict] = []
    workers_out = []
    for w in (workers_payload.get("workers") or []):
        tel = w.get("telemetry") or {}
        disk = float(tel.get("disk_percent") or 0.0)
        online = bool(w.get("online"))
        wid = str(w.get("worker_id") or "")
        workers_out.append({
            "worker_id": wid,
            "online": online,
            "cpu_percent": tel.get("cpu_percent"),
            "mem_percent": tel.get("mem_percent"),
            "disk_percent": disk,
        })
        if not online:
            issues.append({"severity": "CRITICAL", "code": "WORKER_OFFLINE", "target": wid})
        elif disk >= disk_warn_pct:
            issues.append({"severity": "WARNING", "code": "WORKER_DISK_HIGH", "target": wid, "disk_percent": disk})

    active_wids = {w["worker_id"] for w in workers_out}
    certs_out = []
    for c in (settings_payload.get("certificates") or []):
        if c.get("status") != "VALID":
            continue
        wid = str(c.get("worker_id") or "")
        if wid not in active_wids:
            continue
        days_left = c.get("days_remaining")
        certs_out.append({
            "worker_id": wid,
            "certificate_sha256": str(c.get("certificate_sha256") or "")[:12],
            "days_remaining": days_left,
        })
        if isinstance(days_left, int) and days_left <= cert_warn_days:
            issues.append({"severity": "WARNING", "code": "CERT_EXPIRING_SOON", "target": wid, "days_remaining": days_left})

    tasks_out = []
    for t in (tasks_payload.get("tasks") or []):
        lr = t.get("last_run") or {}
        ltel = lr.get("telemetry") or {}
        t_item = {
            "id": t.get("id"),
            "worker_id": t.get("worker_id"),
            "trigger_kind": t.get("trigger_kind"),
            "sched_rule": t.get("sched_rule"),
            "next_run": t.get("next_run") or "",
            "active": bool(t.get("active")),
            "timeout_sec": t.get("timeout_sec"),
            "has_backfill": bool(t.get("backfill_command") and t.get("backfill_template_id")),
            "last_run_id": lr.get("run_id") or "",
            "last_run_state": lr.get("state") or "",
            "last_run_created_at": lr.get("created_at") or "",
            "last_run_health_pct": ltel.get("request_health_rate_pct"),
            "last_run_tech_failures": ltel.get("technical_failures"),
            "last_run_items": ltel.get("items_succeeded"),
        }
        tasks_out.append(t_item)
        if t.get("trigger_kind") in {"CRON", "INTERVAL"} and not t.get("active"):
            issues.append({"severity": "WARNING", "code": "SCHEDULE_PAUSED", "target": t.get("id")})
        lr_state = str(lr.get("state") or "").upper()
        if lr_state in {"TIMED_OUT", "LOST"}:
            issues.append({"severity": "CRITICAL", "code": "LAST_RUN_ABNORMAL", "target": t.get("id"), "state": lr_state})
        elif lr_state == "FAILED" and t.get("active") and t.get("trigger_kind") in {"CRON", "INTERVAL"}:
            hpct = ltel.get("request_health_rate_pct")
            if hpct is None or float(hpct) < 95.0:
                issues.append({
                    "severity": "WARNING" if (hpct is not None and float(hpct) >= 80.0) else "CRITICAL",
                    "code": "LAST_RUN_FAILED",
                    "target": t.get("id"),
                    "state": lr_state,
                    "health_pct": hpct,
                })

    checkpoints = settings_payload.get("checkpoints") or []
    latest_backup = next((c for c in checkpoints if c.get("checkpoint_kind") == "BACKUP_MANIFEST"), None)
    latest_drill = next((c for c in checkpoints if c.get("checkpoint_kind") == "RECOVERY_DRILL"), None)
    if latest_backup is None:
        issues.append({"severity": "WARNING", "code": "NO_BACKUP_CHECKPOINT", "target": "postgres"})

    health = settings_payload.get("health") or {}
    cap = settings_payload.get("capacity") or {}
    firing_rules = [
        r.get("rule_id")
        for r in (alerts_payload.get("rules") or [])
        if r.get("enabled") and str(r.get("last_alert_status") or "").upper() == "FIRING"
    ]
    for rid in firing_rules:
        issues.append({"severity": "WARNING", "code": "ALERT_RULE_FIRING", "target": rid})

    overall = "READY"
    if any(i["severity"] == "CRITICAL" for i in issues):
        overall = "CRITICAL"
    elif issues:
        overall = "WARN"

    return {
        "audited_at": datetime.now(timezone.utc).isoformat(),
        "status": overall,
        "schema_version": health.get("schema_version"),
        "pg_db_bytes": cap.get("pg_database_bytes"),
        "alert_events_count": cap.get("alert_events_count"),
        "workers": workers_out,
        "active_worker_certs": certs_out,
        "tasks": tasks_out,
        "latest_backup_checkpoint": {
            "checkpoint_id": latest_backup.get("checkpoint_id"),
            "created_at": latest_backup.get("created_at"),
        } if latest_backup else None,
        "latest_recovery_drill": {
            "checkpoint_id": latest_drill.get("checkpoint_id"),
            "created_at": latest_drill.get("created_at"),
        } if latest_drill else None,
        "firing_rules": firing_rules,
        "issues": issues,
    }


def format_text_report(rep: dict) -> str:
    lines = [
        f"SpiderPro Readiness & Nightly Audit [{rep['status']}] @ {rep['audited_at']}",
        f"PG Schema v{rep.get('schema_version')} | alert_events={rep.get('alert_events_count')}",
        f"Latest Backup: {(rep.get('latest_backup_checkpoint') or {}).get('checkpoint_id', 'NONE')} | "
        f"Latest Drill: {(rep.get('latest_recovery_drill') or {}).get('checkpoint_id', 'NONE')}",
        "Workers:",
    ]
    for w in rep.get("workers") or []:
        lines.append(
            f"  - {w['worker_id']}: {'ONLINE' if w['online'] else 'OFFLINE'} "
            f"CPU={w.get('cpu_percent')}% MEM={w.get('mem_percent')}% DISK={w.get('disk_percent')}%"
        )
    lines.append("Tasks:")
    for t in rep.get("tasks") or []:
        lines.append(
            f"  - {t['id']} ({t['worker_id']} | {t['sched_rule']} | timeout={t['timeout_sec']}s | "
            f"backfill={'ON' if t['has_backfill'] else 'OFF'} | next={t['next_run'] or '-'}) "
            f"last={t['last_run_state'] or '-'} health={t['last_run_health_pct']}% items={t['last_run_items']}"
        )
    if rep.get("issues"):
        lines.append("Issues:")
        for iss in rep["issues"]:
            lines.append(f"  * [{iss['severity']}] {iss['code']} ({iss.get('target')})")
    else:
        lines.append("Issues: NONE")
    return "\n".join(lines)


def format_wecom_digest(rep: dict) -> str:
    bj_now = (datetime.now(timezone.utc) + timedelta(hours=8)).strftime("%Y-%m-%d %H:%M:%S")
    badge = "✅ 正常" if rep["status"] == "READY" else ("⚠️ 预警" if rep["status"] == "WARN" else "🚨 异常")
    db_mb = round((rep.get("pg_db_bytes") or 0) / (1024 * 1024), 1)
    lines = [
        f"【SpiderPro 每日运维晨报】{badge}",
        f"巡检时间: {bj_now} (CST)",
        f"主库状态: PG17 Schema v{rep.get('schema_version')} · {db_mb} MB",
        f"最近备份: {(rep.get('latest_backup_checkpoint') or {}).get('checkpoint_id', '无')}",
        f"最近演练: {(rep.get('latest_recovery_drill') or {}).get('checkpoint_id', '无')}",
        "节点状态:",
    ]
    cert_by_w = {}
    for c in (rep.get("active_worker_certs") or []):
        d = c.get("days_remaining")
        if isinstance(d, int):
            wid = c["worker_id"]
            if wid not in cert_by_w or d > cert_by_w[wid]:
                cert_by_w[wid] = d
    for w in (rep.get("workers") or []):
        st = "在线" if w["online"] else "离线"
        cd = cert_by_w.get(w["worker_id"], "-")
        lines.append(f"- {w['worker_id']}: {st} | 磁盘 {w.get('disk_percent')}% | 内存 {w.get('mem_percent')}% | 证书剩 {cd} 天")
    lines.append("定时任务最近一轮:")
    for t in (rep.get("tasks") or []):
        if t.get("trigger_kind") not in {"CRON", "INTERVAL"}:
            continue
        lines.append(
            f"- {t['id']} ({t['worker_id']}): {t.get('last_run_state') or '-'} | "
            f"健康 {t.get('last_run_health_pct')}% | 技术异常 {t.get('last_run_tech_failures')} | "
            f"采集条数 {t.get('last_run_items')}"
        )
    if rep.get("issues"):
        lines.append("待关注事项:")
        for iss in rep["issues"][:6]:
            lines.append(f"- [{iss['severity']}] {iss['code']} ({iss.get('target')})")
    else:
        lines.append("待关注事项: 无（全集群健康运行）")
    return "\n".join(lines)


def _load_wecom_webhook_from_pg(container: str, db_user: str, db_name: str) -> str:
    """Read enabled WeCom webhook URL directly from local PG without logging or printing it."""
    sql = (
        "SELECT webhook_url FROM crawler.platform_bot_configs "
        "WHERE platform = 'wecom' AND enabled = true AND length(coalesce(webhook_url, '')) > 20 "
        "ORDER BY updated_at DESC LIMIT 1;\n"
    )
    proc = subprocess.run(
        ["docker", "exec", "-i", container, "psql", "-U", db_user, "-d", db_name, "-At"],
        input=sql, capture_output=True, text=True, timeout=15, check=False,
    )
    if proc.returncode != 0:
        return ""
    return proc.stdout.strip().splitlines()[0].strip() if proc.stdout.strip() else ""


def send_wecom_digest(rep: dict, *, container: str = DEFAULT_PG_CONTAINER, db_user: str = DEFAULT_DB_USER, db_name: str = DEFAULT_DB_NAME) -> dict:
    url = _load_wecom_webhook_from_pg(container, db_user, db_name)
    if not url:
        return {"sent": False, "detail": "no_enabled_wecom_webhook"}
    body = json.dumps({"msgtype": "text", "text": {"content": format_wecom_digest(rep)}}, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=15) as resp:
        res = json.loads(resp.read().decode("utf-8", "replace"))
    return {"sent": res.get("errcode") == 0, "errcode": res.get("errcode"), "errmsg": res.get("errmsg")}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="SpiderPro production readiness & nightly audit CLI")
    ap.add_argument("--base-url", default=os.environ.get("SPIDERPRO_BASE_URL", DEFAULT_BASE_URL))
    ap.add_argument("--token", default=os.environ.get("SPIDERPRO_TOKEN", ""))
    ap.add_argument("--token-file", type=Path, default=None)
    ap.add_argument("--username", default=os.environ.get("SPIDERPRO_AUDIT_USER", ""))
    ap.add_argument("--password", default="")
    ap.add_argument("--password-env", default="SPIDERPRO_AUDIT_PASSWORD")
    ap.add_argument("--format", choices=("json", "text"), default="json")
    ap.add_argument("--strict-tls", action="store_true")
    ap.add_argument("--ca-cert", type=Path, default=None, help="Optional PEM CA certificate path for --strict-tls")
    ap.add_argument("--sni-host", default="", help="Optional TLS SNI/Host override (defaults to manage.crawler.internal only on loopback :18445)")
    ap.add_argument("--notify-wecom", action="store_true")
    ap.add_argument("--only-on-issue", action="store_true", help="With --notify-wecom, only send if status != READY")
    ap.add_argument("--container", default=os.environ.get("SPIDERPRO_PG_CONTAINER", DEFAULT_PG_CONTAINER))
    ap.add_argument("--db-user", default=os.environ.get("SPIDERPRO_PG_USER", DEFAULT_DB_USER))
    ap.add_argument("--db-name", default=os.environ.get("SPIDERPRO_PG_DB", DEFAULT_DB_NAME))
    args = ap.parse_args(argv)
    opener = build_opener(insecure=not args.strict_tls, ca_cert=args.ca_cert, sni_host=args.sni_host)
    ephemeral_tok = ""
    try:
        tok = args.token.strip()
        if not tok and args.token_file is not None and args.token_file.is_file():
            tok = args.token_file.read_text(encoding="utf-8").strip()
        if not tok and args.username.strip():
            pwd = args.password or (os.environ.get(args.password_env, "") if args.password_env else "")
            if not pwd:
                raise RuntimeError("AUDIT_PASSWORD_REQUIRED")
            ephemeral_tok = login_session(opener, args.base_url, args.username.strip(), pwd)
            tok = ephemeral_tok
        workers = fetch_json(opener, args.base_url, "/api/v1/workers/overview", tok)
        tasks = fetch_json(opener, args.base_url, "/api/v1/spiderpro/tasks", tok)
        settings = fetch_json(opener, args.base_url, "/api/v1/settings", tok)
        alerts = fetch_json(opener, args.base_url, "/api/v1/alerts", tok)
        rep = evaluate_cluster_readiness(
            workers_payload=workers,
            tasks_payload=tasks,
            settings_payload=settings,
            alerts_payload=alerts,
        )
        if args.notify_wecom and (not args.only_on_issue or rep["status"] != "READY"):
            rep["wecom_digest"] = send_wecom_digest(
                rep,
                container=args.container,
                db_user=args.db_user,
                db_name=args.db_name,
            )
        if args.format == "text":
            print(format_text_report(rep))
        else:
            print(json.dumps(rep, ensure_ascii=False, indent=2))
        return 0 if rep["status"] != "CRITICAL" else 2
    except Exception as exc:
        print(json.dumps({"status": "ERROR", "error": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return 1
    finally:
        if ephemeral_tok:
            logout_session(opener, args.base_url, ephemeral_tok)


if __name__ == "__main__":
    raise SystemExit(main())
