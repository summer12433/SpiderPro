#!/usr/bin/env python3
"""End-to-end Master CLI tool to onboard a new production mTLS Worker node.

Runs on the Linux Master host (holding the internal CA) to:
1. Sign a real ECDSA P-256 SPIFFE mTLS client cert (URI:spiffe://crawler.internal/workers/<worker_id>).
2. Register the worker and real certificate SHA-256 into PostgreSQL via crawler.onboard_worker_node().
3. Generate a strict-schema etc/worker.json compatible with Go worker-agent (DisallowUnknownFields).
4. Package bin/worker-agent(.exe) (+ interactive-runner.exe on Windows), tls/{ca.pem,worker.pem,worker-key.pem},
   etc/worker.json, and executable Linux systemd / Windows SCM install scripts into one ready-to-deploy ZIP.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
from urllib.parse import urlsplit
import uuid
import zipfile

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import rotate_worker_mtls_cert as cert_ops


def detect_master_host() -> str:
    env_h = os.environ.get("SPIDERPRO_MASTER_HOST", "").strip()
    if env_h:
        parsed = urlsplit(f"//{env_h}") if "://" not in env_h else urlsplit(env_h)
        host = parsed.hostname or env_h.split(":", 1)[0]
        return f"[{host}]" if ":" in host else host
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.connect(("10.255.255.255", 1))
        ip = sock.getsockname()[0]
        if ip and not ip.startswith("127."):
            return ip
    except Exception:
        pass
    finally:
        sock.close()
    return socket.gethostname() or "127.0.0.1"


def build_worker_config(
    *,
    worker_id: str,
    os_name: str,
    install_dir: str,
    gateway_address: str,
    runtime_executables: list[str] | None = None,
    max_concurrent_tasks: int = 4,
    interactive_runner_sid: str = "",
) -> dict:
    base = install_dir.rstrip("/\\")
    sep = "\\" if os_name == "windows" else "/"
    if os_name == "windows":
        base = base.replace("/", "\\")
    else:
        base = base.replace("\\", "/")
    default_exes = (
        ["C:\\ProgramData\\miniconda3\\python.exe", "C:\\Program Files\\nodejs\\node.exe"]
        if os_name == "windows"
        else ["/usr/bin/python3", "/usr/local/bin/python3", "/usr/bin/node", "/usr/local/bin/node"]
    )
    exes = [
        (p.strip().replace("/", "\\") if os_name == "windows" else p.strip())
        for p in (runtime_executables or default_exes)
        if p.strip()
    ] or default_exes
    trust_dom = os.environ.get("SPIDERPRO_TRUST_DOMAIN", "crawler.internal").strip() or "crawler.internal"
    worker_sni = f"worker.{trust_dom}"
    def _jp(*parts: str) -> str:
        return sep.join((base, *parts))
    cfg: dict = {
        "execution_enabled": True,
        "controls_enabled": True,
        "streaming_enabled": True,
        "journal_file": _jp("state", "journal.json"),
        "control_file": _jp("state", "controls.json"),
        "service_name": "CrawlerWorkerAgent" if os_name == "windows" else "crawler-platform-worker-worker",
        "service_stop_seconds": 40,
        "worker_id": worker_id,
        "gateway_address": gateway_address,
        "server_name": worker_sni,
        "ca_cert_file": _jp("tls", "ca.pem"),
        "client_cert_file": _jp("tls", "worker.pem"),
        "client_key_file": _jp("tls", "worker-key.pem"),
        "managed_projects_enabled": True,
        "project_root": _jp("projects"),
        "project_versions_file": _jp("etc", "versions.json"),
        "run_root": _jp("runs"),
        "runtime_executables": exes,
        "managed_runtime_dir": _jp("envs"),
        "project_sync": {
            "base_url": f"https://{gateway_address}",
            "server_name": worker_sni,
            "staging_root": _jp("data", "staging"),
            "poll_seconds": 5,
            "timeout_seconds": 120,
            "max_versions": 100,
        },
        "heartbeat_seconds": 20,
        "backoff_initial_ms": 1000,
        "backoff_max_ms": 60000,
        "dial_seconds": 15,
        "accepted_seconds": 60,
        "max_concurrent_tasks": max(1, min(16, int(max_concurrent_tasks))),
        "max_reconnects": 0,
    }
    if os_name == "windows" and interactive_runner_sid:
        cfg["interactive_pipe"] = r"\\.\pipe\crawler-platform-runner"
        cfg["interactive_runner_sid"] = interactive_runner_sid
    return cfg


def register_worker_in_pg(
    *,
    worker_id: str,
    cert_sha256: str,
    validity_days: int,
    actor_id: str,
    os_name: str = "linux",
    arch: str = "amd64",
    install_dir: str = "",
    container: str,
    db_user: str,
    db_name: str,
) -> None:
    ev1 = str(uuid.uuid4())
    ev2 = str(uuid.uuid4())
    rev_id = str(uuid.uuid4())
    payload = json.dumps(
        {"os": os_name, "arch": arch, "install_dir": install_dir},
        sort_keys=True,
        separators=(",", ":"),
    )
    key_hash = hashlib.sha256(f"onboard-cli:{worker_id}:{ev1}".encode("utf-8")).hexdigest()
    req_hash = hashlib.sha256(f"node:{worker_id}:UPSERT:{payload}".encode("utf-8")).hexdigest()
    sql = (
        "SELECT crawler.onboard_worker_node("
        f"{cert_ops._sql_lit(worker_id)}, "
        f"{cert_ops._sql_lit(cert_sha256)}, "
        f"{int(validity_days)}, "
        f"{cert_ops._sql_lit(actor_id)}, "
        f"{cert_ops._sql_lit(ev1)}::uuid, "
        f"{cert_ops._sql_lit(ev2)}::uuid);\n"
        # Clear any prior DELETE tombstone in platform_entity_revisions so a re-onboarded node is visible in Web UI.
        "DO $$\n"
        "BEGIN\n"
        "  IF to_regclass('crawler.platform_entity_revisions') IS NOT NULL THEN\n"
        "    INSERT INTO crawler.platform_entity_revisions(\n"
        "      revision_id, entity_type, entity_id, action, payload_json,\n"
        "      actor_id, idempotency_key_sha256, request_sha256\n"
        f"    ) VALUES ({cert_ops._sql_lit(rev_id)}::uuid, 'node', {cert_ops._sql_lit(worker_id)}, 'UPSERT', "
        f"{cert_ops._sql_lit(payload)}::jsonb, {cert_ops._sql_lit(actor_id)}, "
        f"{cert_ops._sql_lit(key_hash)}, {cert_ops._sql_lit(req_hash)})\n"
        "    ON CONFLICT (actor_id, idempotency_key_sha256) DO NOTHING;\n"
        "  END IF;\n"
        "END $$;\n"
    )
    cert_ops.psql_exec(container, db_user, db_name, sql)


def _resolve_bin_dir(explicit: Path | None) -> Path | None:
    if explicit is not None:
        return explicit
    env_dir = os.environ.get("SPIDERPRO_WORKER_BIN_DIR", "").strip()
    candidates: list[Path] = []
    if env_dir:
        candidates.append(Path(env_dir))
    candidates.extend([
        Path("/app/worker-bins"),
        SCRIPT_DIR.parents[1] / "worker-bins",
        SCRIPT_DIR.parents[1] / "bin",
        SCRIPT_DIR.parent / "worker-bins",
        Path("/home/crawler-platform-master/worker-bins"),
        Path("/home/crawler-platform-master/bin"),
    ])
    for cand in candidates:
        if cand.is_dir() and any(
            (cand / name).is_file()
            for name in (
                "worker-agent-linux-amd64",
                "worker-agent-linux-arm64",
                "worker-agent",
                "worker-agent-windows-amd64.exe",
                "worker-agent.exe",
            )
        ):
            return cand
    return None


def _render_linux_install_sh(install_dir: str, service_user: str) -> str:
    root = install_dir.rstrip("/")
    return (
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        "SCRIPT_DIR=\"$(cd -- \"$(dirname -- \"$0\")\" && pwd)\"\n"
        f"ROOT=\"{root}\"\n"
        f"SVC_USER=\"{service_user}\"\n"
        "if [ ! -f \"$SCRIPT_DIR/bin/worker-agent\" ]; then\n"
        "  echo \"ERROR: $SCRIPT_DIR/bin/worker-agent is missing from bundle. Re-run onboard_worker_node.py with --bin-dir <dir>.\" >&2\n"
        "  exit 1\n"
        "fi\n"
        "if ! id -u \"$SVC_USER\" >/dev/null 2>&1; then\n"
        "  useradd --system --home-dir \"$ROOT\" --shell /usr/sbin/nologin \"$SVC_USER\"\n"
        "fi\n"
        "mkdir -p \"$ROOT\"/{bin,etc,tls,state,projects,runs,envs,data/staging,logs}\n"
        "install -m 0755 \"$SCRIPT_DIR/bin/worker-agent\" \"$ROOT/bin/worker-agent\"\n"
        "install -m 0600 \"$SCRIPT_DIR/etc/worker.json\" \"$ROOT/etc/worker.json\"\n"
        "install -m 0644 \"$SCRIPT_DIR/tls/ca.pem\" \"$ROOT/tls/ca.pem\"\n"
        "install -m 0644 \"$SCRIPT_DIR/tls/worker.pem\" \"$ROOT/tls/worker.pem\"\n"
        "install -m 0600 \"$SCRIPT_DIR/tls/worker-key.pem\" \"$ROOT/tls/worker-key.pem\"\n"
        "if command -v python3 >/dev/null 2>&1; then\n"
        "  python3 - \"$ROOT/etc/worker.json\" <<'PYEOF'\n"
        "import json, os, shutil, sys\n"
        "cfg_path = sys.argv[1]\n"
        "with open(cfg_path, 'r', encoding='utf-8') as fh:\n"
        "    cfg = json.load(fh)\n"
        "raw = list(cfg.get('runtime_executables') or [])\n"
        "for cand in (sys.executable, shutil.which('python3'), shutil.which('node'), '/usr/bin/python3', '/usr/local/bin/python3', '/usr/bin/node', '/usr/local/bin/node'):\n"
        "    if cand and cand not in raw:\n"
        "        raw.append(cand)\n"
        "filtered = []\n"
        "for p in raw:\n"
        "    if isinstance(p, str) and os.path.isabs(p) and os.path.isfile(p) and p not in filtered:\n"
        "        filtered.append(p)\n"
        "if not filtered:\n"
        "    raise SystemExit('ERROR: no valid Python/Node executable found on this host for runtime_executables')\n"
        "cfg['runtime_executables'] = filtered\n"
        "with open(cfg_path, 'w', encoding='utf-8') as fh:\n"
        "    json.dump(cfg, fh, indent=2, ensure_ascii=False)\n"
        "    fh.write('\\n')\n"
        "PYEOF\n"
        "fi\n"
        "chown -R \"$SVC_USER:$SVC_USER\" \"$ROOT\"\n"
        "chmod 0600 \"$ROOT/etc/worker.json\"\n"
        "chmod 0700 \"$ROOT/state\" \"$ROOT/tls\" \"$ROOT/etc\" \"$ROOT/projects\" \"$ROOT/runs\" \"$ROOT/data\" \"$ROOT/data/staging\"\n"
        "sudo -u \"$SVC_USER\" \"$ROOT/bin/worker-agent\" --config \"$ROOT/etc/worker.json\" --check-config\n"
        "cat > /etc/systemd/system/crawler-platform-worker-worker.service <<EOF\n"
        "[Unit]\n"
        "Description=Crawler Platform Worker Agent\n"
        "After=network-online.target\n"
        "Wants=network-online.target\n\n"
        "[Service]\n"
        "Type=simple\n"
        "User=$SVC_USER\n"
        "Group=$SVC_USER\n"
        "WorkingDirectory=$ROOT\n"
        "ExecStartPre=$ROOT/bin/worker-agent --config $ROOT/etc/worker.json --check-config\n"
        "ExecStart=$ROOT/bin/worker-agent --config $ROOT/etc/worker.json\n"
        "Restart=always\n"
        "RestartSec=3\n"
        "TimeoutStopSec=40s\n\n"
        "[Install]\n"
        "WantedBy=multi-user.target\n"
        "EOF\n"
        "systemctl daemon-reload\n"
        "systemctl enable crawler-platform-worker-worker.service && systemctl restart crawler-platform-worker-worker.service\n"
        "systemctl status --no-pager crawler-platform-worker-worker.service\n"
    )


def _render_windows_install_ps1(install_dir: str) -> str:
    root = install_dir.replace("/", "\\").rstrip("\\")
    return (
        "$ErrorActionPreference = 'Stop'\n"
        "$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path\n"
        f"$Root = '{root}'\n"
        "$Base = $Root.Replace('\\', '/')\n"
        "foreach ($sub in @('bin','etc','tls','state','projects','runs','envs','data','data\\staging','logs')) {\n"
        "  New-Item -ItemType Directory -Force -Path (Join-Path $Root $sub) | Out-Null\n"
        "}\n"
        "# Apply protected NTFS DACLs (SYSTEM + Administrators only) required by worker-agent under LocalSystem\n"
        "$aclTargets = @($Root) + @('etc','tls','state','projects','runs','data','data\\staging','logs' | ForEach-Object { Join-Path $Root $_ })\n"
        "foreach ($d in $aclTargets) {\n"
        "  & icacls $d /inheritance:r /grant:r '*S-1-5-18:(OI)(CI)F' /grant:r '*S-1-5-32-544:(OI)(CI)F' | Out-Null\n"
        "  if ($LASTEXITCODE -ne 0) { throw \"Failed to set private ACL on $d\" }\n"
        "}\n"
        "$svc = Get-Service -Name 'CrawlerWorkerAgent' -ErrorAction SilentlyContinue\n"
        "if ($svc -and $svc.Status -ne 'Stopped') {\n"
        "  Stop-Service -Name 'CrawlerWorkerAgent' -Force\n"
        "  $svc.WaitForStatus('Stopped', [TimeSpan]::FromSeconds(30))\n"
        "}\n"
        "Copy-Item -Force (Join-Path $ScriptDir 'bin\\worker-agent.exe') (Join-Path $Root 'bin\\worker-agent.exe')\n"
        "if (Test-Path (Join-Path $ScriptDir 'bin\\interactive-runner.exe')) {\n"
        "  Copy-Item -Force (Join-Path $ScriptDir 'bin\\interactive-runner.exe') (Join-Path $Root 'bin\\interactive-runner.exe')\n"
        "}\n"
        "Copy-Item -Force (Join-Path $ScriptDir 'tls\\ca.pem') (Join-Path $Root 'tls\\ca.pem')\n"
        "Copy-Item -Force (Join-Path $ScriptDir 'tls\\worker.pem') (Join-Path $Root 'tls\\worker.pem')\n"
        "Copy-Item -Force (Join-Path $ScriptDir 'tls\\worker-key.pem') (Join-Path $Root 'tls\\worker-key.pem')\n"
        "& icacls (Join-Path $Root 'tls\\worker-key.pem') /inheritance:r /grant:r '*S-1-5-18:F' /grant:r '*S-1-5-32-544:F' | Out-Null\n"
        "if ($LASTEXITCODE -ne 0) { throw 'Failed to set private ACL on tls\\worker-key.pem' }\n"
        "# Detect real Python (skip Microsoft Store WindowsApps stub) and write UTF-8 (no BOM) worker.json\n"
        "$py = @(Get-Command python,python3 -ErrorAction SilentlyContinue | ForEach-Object { $_.Source } | Where-Object { $_ -and ($_ -notlike '*WindowsApps*') -and (Test-Path $_) }) | Select-Object -First 1\n"
        "foreach ($cand in @('C:\\ProgramData\\miniconda3\\python.exe','C:\\ProgramData\\Miniconda3\\python.exe','D:\\miniconda3\\python.exe',(Join-Path $env:USERPROFILE 'miniconda3\\python.exe'))) {\n"
        "  if (-not $py -and (Test-Path $cand)) { $py = $cand }\n"
        "}\n"
        "if (-not $py) { throw 'Python not found; install Python 3.9+ or Miniconda first' }\n"
        "$node = @(Get-Command node -ErrorAction SilentlyContinue | ForEach-Object { $_.Source } | Where-Object { $_ -and (Test-Path $_) }) | Select-Object -First 1\n"
        "$Cfg = Join-Path $Root 'etc\\worker.json'\n"
        "$cfgObj = Get-Content (Join-Path $ScriptDir 'etc\\worker.json') -Raw -Encoding UTF8 | ConvertFrom-Json\n"
        "$cfgObj.journal_file = Join-Path $Root 'state\\journal.json'\n"
        "$cfgObj.control_file = Join-Path $Root 'state\\controls.json'\n"
        "$cfgObj.ca_cert_file = Join-Path $Root 'tls\\ca.pem'\n"
        "$cfgObj.client_cert_file = Join-Path $Root 'tls\\worker.pem'\n"
        "$cfgObj.client_key_file = Join-Path $Root 'tls\\worker-key.pem'\n"
        "$cfgObj.project_root = Join-Path $Root 'projects'\n"
        "$cfgObj.project_versions_file = Join-Path $Root 'etc\\versions.json'\n"
        "$cfgObj.run_root = Join-Path $Root 'runs'\n"
        "$cfgObj.managed_runtime_dir = Join-Path $Root 'envs'\n"
        "$cfgObj.project_sync.staging_root = Join-Path $Root 'data\\staging'\n"
        "$exes = New-Object System.Collections.ArrayList\n"
        "[void]$exes.Add($py.Replace('/', '\\'))\n"
        "if ($node) { [void]$exes.Add($node.Replace('/', '\\')) }\n"
        "$cfgObj.runtime_executables = [string[]]$exes.ToArray([string])\n"
        "$utf8NoBom = New-Object System.Text.UTF8Encoding($false)\n"
        "[System.IO.File]::WriteAllText($Cfg, (($cfgObj | ConvertTo-Json -Depth 6) + \"`n\"), $utf8NoBom)\n"
        "$Bin = Join-Path $Root 'bin\\worker-agent.exe'\n"
        "$prevEap = $ErrorActionPreference; $ErrorActionPreference = 'Continue'\n"
        "$chkOut = & $Bin --config $Cfg --check-config 2>&1 | Out-String\n"
        "$chkRc = $LASTEXITCODE; $ErrorActionPreference = $prevEap\n"
        "if ($chkRc -ne 0) { throw \"worker-agent --check-config failed ($chkRc): $chkOut\" }\n"
        "$svc = Get-Service -Name 'CrawlerWorkerAgent' -ErrorAction SilentlyContinue\n"
        "if ($svc) {\n"
        "  if ($svc.Status -ne 'Stopped') {\n"
        "    Stop-Service -Name 'CrawlerWorkerAgent' -Force\n"
        "    $svc.WaitForStatus('Stopped', [TimeSpan]::FromSeconds(30))\n"
        "  }\n"
        "  sc.exe config CrawlerWorkerAgent binPath= \"\\`\"$Bin\\`\" --config \\`\"$Cfg\\`\"\" start= auto | Out-Null\n"
        "  if ($LASTEXITCODE -ne 0) { throw \"sc.exe config CrawlerWorkerAgent failed ($LASTEXITCODE)\" }\n"
        "} else {\n"
        "  sc.exe create CrawlerWorkerAgent binPath= \"\\`\"$Bin\\`\" --config \\`\"$Cfg\\`\"\" start= auto DisplayName= \"Crawler Monitoring Platform Worker Agent\" | Out-Null\n"
        "  if ($LASTEXITCODE -ne 0) { throw \"sc.exe create CrawlerWorkerAgent failed ($LASTEXITCODE)\" }\n"
        "}\n"
        "sc.exe failure CrawlerWorkerAgent reset= 86400 actions= restart/10000/restart/30000/restart/60000 | Out-Null\n"
        "if ($LASTEXITCODE -ne 0) { throw \"sc.exe failure CrawlerWorkerAgent failed ($LASTEXITCODE)\" }\n"
        "Start-Service -Name 'CrawlerWorkerAgent'\n"
        "Start-Sleep -Seconds 2\n"
        "$svc2 = Get-Service -Name 'CrawlerWorkerAgent'\n"
        "if ($svc2.Status -ne 'Running') { throw \"CrawlerWorkerAgent failed to stay running (status=$($svc2.Status))\" }\n"
        "$svc2\n"
    )


def assemble_bundle(
    *,
    worker_id: str,
    os_name: str,
    arch: str,
    install_dir: str,
    gateway_address: str,
    ca_cert: Path,
    ca_key: Path,
    bin_dir: Path | None,
    out_zip: Path,
    validity_days: int = 365,
    max_concurrent_tasks: int = 4,
    runtime_executables: list[str] | None = None,
    interactive_runner_sid: str = "",
    service_user: str = "crawler-platform-worker",
    register_pg: bool = True,
    actor_id: str = "ops-worker-onboard",
    container: str = cert_ops.DEFAULT_PG_CONTAINER,
    db_user: str = cert_ops.DEFAULT_DB_USER,
    db_name: str = cert_ops.DEFAULT_DB_NAME,
) -> dict:
    if not cert_ops.WORKER_ID_RE.fullmatch(worker_id):
        raise ValueError(f"INVALID_WORKER_ID:{worker_id}")
    if os_name not in {"linux", "windows"} or arch not in {"amd64", "arm64"}:
        raise ValueError("INVALID_OS_OR_ARCH")

    with tempfile.TemporaryDirectory(prefix=f"onboard-{worker_id}-") as td:
        tdir = Path(td)
        cert_info = cert_ops.generate_signed_worker_cert(
            worker_id=worker_id,
            ca_cert=ca_cert,
            ca_key=ca_key,
            out_dir=tdir / "tls",
            days=validity_days,
        )
        cfg = build_worker_config(
            worker_id=worker_id,
            os_name=os_name,
            install_dir=install_dir,
            gateway_address=gateway_address,
            runtime_executables=runtime_executables,
            max_concurrent_tasks=max_concurrent_tasks,
            interactive_runner_sid=interactive_runner_sid,
        )
        if register_pg:
            register_worker_in_pg(
                worker_id=worker_id,
                cert_sha256=cert_info["certificate_sha256"],
                validity_days=validity_days,
                actor_id=actor_id,
                os_name=os_name,
                arch=arch,
                install_dir=install_dir,
                container=container,
                db_user=db_user,
                db_name=db_name,
            )

        out_zip.parent.mkdir(parents=True, exist_ok=True)
        resolved_bin_dir = _resolve_bin_dir(bin_dir)
        bundled_bins: list[str] = []
        warnings: list[str] = []
        with zipfile.ZipFile(out_zip, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            def _write(arcname: str, data: bytes, mode: int) -> None:
                zi = zipfile.ZipInfo(arcname, date_time=(2026, 12, 2, 10, 0, 0))
                zi.compress_type = zipfile.ZIP_DEFLATED
                zi.external_attr = mode << 16
                zf.writestr(zi, data)

            _write("etc/worker.json", (json.dumps(cfg, indent=2, ensure_ascii=False) + "\n").encode("utf-8"), 0o644)
            _write("tls/ca.pem", ca_cert.read_bytes(), 0o644)
            _write("tls/worker.pem", Path(cert_info["cert_path"]).read_bytes(), 0o644)
            _write("tls/worker-key.pem", Path(cert_info["key_path"]).read_bytes(), 0o600)
            if os_name == "linux":
                _write("install_worker.sh", _render_linux_install_sh(install_dir, service_user).encode("utf-8"), 0o755)
            else:
                # UTF-8 with BOM ensures Windows PowerShell 5.1 parses scripts cleanly on any system locale
                _write("install_worker.ps1", b"\xef\xbb\xbf" + _render_windows_install_ps1(install_dir).encode("utf-8"), 0o644)
            if resolved_bin_dir and resolved_bin_dir.is_dir():
                if os_name == "linux":
                    for cand in (f"worker-agent-linux-{arch}", "worker-agent"):
                        p = resolved_bin_dir / cand
                        if p.is_file():
                            _write("bin/worker-agent", p.read_bytes(), 0o755)
                            bundled_bins.append("bin/worker-agent")
                            break
                else:
                    for cand in (f"worker-agent-windows-{arch}.exe", "worker-agent.exe"):
                        p = resolved_bin_dir / cand
                        if p.is_file():
                            _write("bin/worker-agent.exe", p.read_bytes(), 0o755)
                            bundled_bins.append("bin/worker-agent.exe")
                            break
                    for cand in (f"interactive-runner-windows-{arch}.exe", "interactive-runner.exe"):
                        p = resolved_bin_dir / cand
                        if p.is_file():
                            _write("bin/interactive-runner.exe", p.read_bytes(), 0o755)
                            bundled_bins.append("bin/interactive-runner.exe")
                            break
        if not bundled_bins:
            warn_msg = (
                f"WARN: worker-agent binary for {os_name}/{arch} was not bundled "
                f"(searched --bin-dir / SPIDERPRO_WORKER_BIN_DIR / worker-bins). "
                f"Pass --bin-dir <dir> or copy bin/worker-agent before running install_worker."
            )
            warnings.append(warn_msg)
            print(warn_msg, file=sys.stderr)

        os.chmod(out_zip, 0o600)
        zip_sha = hashlib.sha256(out_zip.read_bytes()).hexdigest()
        return {
            "worker_id": worker_id,
            "os": os_name,
            "arch": arch,
            "gateway_address": gateway_address,
            "install_dir": install_dir,
            "certificate_sha256": cert_info["certificate_sha256"],
            "not_before": cert_info["not_before"],
            "not_after": cert_info["not_after"],
            "registered_in_pg": register_pg,
            "bin_dir": str(resolved_bin_dir) if resolved_bin_dir else "",
            "bundled_binaries": bundled_bins,
            "warnings": warnings,
            "bundle_path": str(out_zip),
            "bundle_sha256": zip_sha,
            "generated_at": datetime.now(timezone.utc).isoformat(),
        }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--worker-id", required=True)
    parser.add_argument("--os", choices=("linux", "windows"), required=True)
    parser.add_argument("--arch", choices=("amd64", "arm64"), default="amd64")
    parser.add_argument("--install-dir", default="")
    parser.add_argument("--gateway-address", default="")
    parser.add_argument("--ca-cert", type=Path, default=cert_ops.DEFAULT_CA_CERT)
    parser.add_argument("--ca-key", type=Path, default=cert_ops.DEFAULT_CA_KEY)
    parser.add_argument("--bin-dir", type=Path, default=None)
    parser.add_argument("--out-zip", type=Path, required=True)
    parser.add_argument("--days", type=int, default=365)
    parser.add_argument("--max-concurrent-tasks", type=int, default=4)
    parser.add_argument("--runtime", action="append", default=[])
    parser.add_argument("--interactive-runner-sid", default="")
    parser.add_argument("--service-user", default="crawler-platform-worker")
    parser.add_argument("--skip-pg-register", action="store_true")
    parser.add_argument("--actor", default="ops-worker-onboard")
    parser.add_argument("--pg-container", default=cert_ops.DEFAULT_PG_CONTAINER)
    parser.add_argument("--db-user", default=cert_ops.DEFAULT_DB_USER)
    parser.add_argument("--db-name", default=cert_ops.DEFAULT_DB_NAME)
    args = parser.parse_args(argv)

    install_dir = args.install_dir or ("D:/CrawlerWorker" if args.os == "windows" else "/home/crawler-platform-worker")
    gateway_address = args.gateway_address or f"{detect_master_host()}:443"
    res = assemble_bundle(
        worker_id=args.worker_id,
        os_name=args.os,
        arch=args.arch,
        install_dir=install_dir,
        gateway_address=gateway_address,
        ca_cert=args.ca_cert,
        ca_key=args.ca_key,
        bin_dir=args.bin_dir,
        out_zip=args.out_zip,
        validity_days=args.days,
        max_concurrent_tasks=args.max_concurrent_tasks,
        runtime_executables=args.runtime or None,
        interactive_runner_sid=args.interactive_runner_sid,
        service_user=args.service_user,
        register_pg=not args.skip_pg_register,
        actor_id=args.actor,
        container=args.pg_container,
        db_user=args.db_user,
        db_name=args.db_name,
    )
    print(json.dumps(res, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
