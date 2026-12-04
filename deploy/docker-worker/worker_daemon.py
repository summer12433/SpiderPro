#!/usr/bin/env python3
"""TaskPyro Cross-Platform Distributed Worker Container Daemon (Python 3.11 + Node.js 20)."""
import ctypes
import json
import os
import platform
import shutil
import socket
import ssl
import subprocess
import sys
import time
import urllib.parse
import urllib.request
import uuid

_BASE_DIR = os.path.dirname(os.path.abspath(__file__))
if _BASE_DIR not in sys.path:
    sys.path.insert(0, _BASE_DIR)


def _load_local_dotenv() -> None:
    env_file = os.path.join(_BASE_DIR, ".env")
    if not os.path.isfile(env_file):
        return
    try:
        with open(env_file, "r", encoding="utf-8") as fh:
            for raw_line in fh:
                line = raw_line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                k, v = line.split("=", 1)
                k = k.strip()
                v = v.strip().strip('"').strip("'")
                if k and k not in os.environ:
                    os.environ[k] = v
    except Exception:
        pass


_load_local_dotenv()

WORKER_ID = os.environ.get("WORKER_ID", "docker-node-01")
ONBOARDING_ID = os.environ.get("ONBOARDING_ID", "00000000-0000-4000-8000-000000000001")
CERT_SHA256 = os.environ.get("CERT_SHA256", "0" * 64)
JOIN_TOKEN = os.environ.get("JOIN_TOKEN", "")
MASTER_URL = os.environ.get("MASTER_URL", "").strip().rstrip("/")


def resolve_worker_dirs() -> tuple[str, str, str]:
    in_docker = os.path.isfile("/.dockerenv")
    default_install = "/data" if in_docker else _BASE_DIR
    install_dir = (os.environ.get("INSTALL_DIR") or "").strip() or default_install
    envs_dir = (os.environ.get("MANAGED_ENVS_DIR") or "").strip() or os.path.join(install_dir, "envs")
    projects_dir = (os.environ.get("PROJECTS_DIR") or "").strip() or os.path.join(install_dir, "projects")
    runs_dir = (os.environ.get("RUNS_DIR") or "").strip() or os.path.join(install_dir, "runs")
    os.environ.setdefault("MANAGED_ENVS_DIR", envs_dir)
    for d in (envs_dir, projects_dir, runs_dir):
        os.makedirs(d, exist_ok=True)
    return install_dir, envs_dir, projects_dir


def detect_memory_mb() -> tuple[int, int]:
    try:
        if platform.system().lower().startswith("win"):
            class MEMORYSTATUSEX(ctypes.Structure):
                _fields_ = [
                    ("dwLength", ctypes.c_ulong),
                    ("dwMemoryLoad", ctypes.c_ulong),
                    ("ullTotalPhys", ctypes.c_ulonglong),
                    ("ullAvailPhys", ctypes.c_ulonglong),
                    ("ullTotalPageFile", ctypes.c_ulonglong),
                    ("ullAvailPageFile", ctypes.c_ulonglong),
                    ("ullTotalVirtual", ctypes.c_ulonglong),
                    ("ullAvailVirtual", ctypes.c_ulonglong),
                    ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
                ]

            ms = MEMORYSTATUSEX()
            ms.dwLength = ctypes.sizeof(MEMORYSTATUSEX)
            if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(ms)):
                tot = int(ms.ullTotalPhys // (1024 * 1024))
                used = max(0, int((ms.ullTotalPhys - ms.ullAvailPhys) // (1024 * 1024)))
                return used, max(1, tot)
        elif os.path.isfile("/proc/meminfo"):
            info = {}
            with open("/proc/meminfo", "r", encoding="utf-8") as fh:
                for ln in fh:
                    parts = ln.split(":", 1)
                    if len(parts) == 2:
                        info[parts[0].strip()] = int(parts[1].strip().split()[0])
            tot = info.get("MemTotal", 0) // 1024
            avail = info.get("MemAvailable", info.get("MemFree", 0)) // 1024
            if tot > 0:
                return max(0, tot - avail), tot
    except Exception:
        pass
    return 1024, 8192


def detect_cpu_percent() -> float:
    try:
        if os.path.isfile("/proc/stat"):
            def _read_stat():
                with open("/proc/stat", "r", encoding="utf-8") as fh:
                    vals = [int(x) for x in fh.readline().split()[1:9]]
                idle = vals[3] + (vals[4] if len(vals) > 4 else 0)
                return sum(vals), idle
            t1, i1 = _read_stat()
            time.sleep(0.15)
            t2, i2 = _read_stat()
            dt = max(1, t2 - t1)
            return round(max(0.0, min(100.0, (dt - max(0, i2 - i1)) * 100.0 / dt)), 1)
        if os.name == "nt":
            out = subprocess.check_output(
                ["powershell", "-NoProfile", "-Command",
                 "(Get-CimInstance Win32_Processor | Measure-Object -Property LoadPercentage -Average).Average"],
                text=True, timeout=4, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            ).strip()
            if out:
                return round(max(0.0, min(100.0, float(out))), 1)
    except Exception:
        pass
    return 0.0


def detect_node() -> tuple[str, str]:
    np = shutil.which("node") or ""
    if not np:
        return "", ""
    try:
        out = subprocess.check_output(
            [np, "--version"], text=True, timeout=5,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0) if os.name == "nt" else 0,
        ).strip().lstrip("v")
        return out, np
    except Exception:
        return "", ""


def _build_ssl_context(check_hostname: bool = True) -> tuple[ssl.SSLContext, bool]:
    ca_env = (os.environ.get("MASTER_CA_CERT") or "").strip()
    candidates = []
    if ca_env:
        candidates.append(ca_env if os.path.isabs(ca_env) else os.path.join(_BASE_DIR, ca_env))
    candidates.extend([
        os.path.join(_BASE_DIR, "master_ui_ca.pem"),
        os.path.join(_BASE_DIR, "tls", "ca.pem"),
    ])
    pinned_ca = next((c for c in candidates if c and os.path.isfile(c)), "")
    if check_hostname:
        # Retain OS system trust store (for public HTTPS reverse proxies such as Let's Encrypt/DigiCert)
        # while also loading the bundled private Master CA if present.
        ctx = ssl.create_default_context()
        ctx.minimum_version = ssl.TLSVersion.TLSv1_2
        if pinned_ca:
            ctx.verify_flags &= ~getattr(ssl, "VERIFY_X509_STRICT", 0)
            ctx.load_verify_locations(cafile=pinned_ca)
            return ctx, True
        return ctx, False
    if pinned_ca:
        # Fallback for private-CA SAN/IP mismatch only: trust ONLY the pinned private CA with CERT_REQUIRED.
        ctx = ssl.create_default_context(cafile=pinned_ca)
        ctx.minimum_version = ssl.TLSVersion.TLSv1_2
        ctx.verify_flags &= ~getattr(ssl, "VERIFY_X509_STRICT", 0)
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_REQUIRED
        return ctx, True
    ctx = ssl.create_default_context()
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    return ctx, False


def _post_json(path: str, payload: dict, timeout: int = 15) -> dict:
    if not MASTER_URL:
        raise RuntimeError("MASTER_URL is required; set it in .env or the shell environment")
    parsed_master = urllib.parse.urlparse(MASTER_URL)
    if parsed_master.scheme not in {"http", "https"} or not parsed_master.netloc:
        raise RuntimeError("MASTER_URL must be an absolute http(s) URL")
    req = urllib.request.Request(
        f"{MASTER_URL}{path}",
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "Host": parsed_master.netloc,
            "Idempotency-Key": "sp-" + uuid.uuid4().hex,
        },
        method="POST",
    )
    if parsed_master.scheme != "https":
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8") or "{}")
    ssl_ctx, has_pinned_ca = _build_ssl_context(check_hostname=True)
    try:
        with urllib.request.urlopen(req, timeout=timeout, context=ssl_ctx) as resp:
            return json.loads(resp.read().decode("utf-8") or "{}")
    except Exception as exc:
        reason = getattr(exc, "reason", exc)
        if has_pinned_ca and isinstance(reason, ssl.SSLCertVerificationError):
            ssl_ctx2, _ = _build_ssl_context(check_hostname=False)
            with urllib.request.urlopen(req, timeout=timeout, context=ssl_ctx2) as resp:
                return json.loads(resp.read().decode("utf-8") or "{}")
        raise


def join_and_heartbeat() -> None:
    os_name = "windows" if platform.system().lower().startswith("win") else "linux"
    arch_name = "arm64" if any(a in platform.machine().lower() for a in ("arm", "aarch64")) else "amd64"
    install_dir, envs_dir, projects_dir = resolve_worker_dirs()
    du = shutil.disk_usage(envs_dir)
    mem_used_mb, mem_total_mb = detect_memory_mb()
    cpu_pct = detect_cpu_percent()
    nv, np = detect_node()
    payload = {
        "join_token": JOIN_TOKEN,
        "onboarding_id": ONBOARDING_ID,
        "certificate_sha256": CERT_SHA256,
        "os": os_name,
        "arch": arch_name,
        "worker_hostname": socket.gethostname(),
        "python_version": platform.python_version(),
        "python_path": sys.executable,
        "node_version": nv,
        "node_path": np,
        "install_dir": install_dir,
        "envs_dir": envs_dir,
        "projects_dir": projects_dir,
        "cpu_percent": cpu_pct,
        "mem_used_mb": mem_used_mb,
        "mem_total_mb": mem_total_mb,
        "disk_used_gb": round(du.used / (1024**3), 2),
        "disk_total_gb": round(du.total / (1024**3), 2),
    }
    res = _post_json(f"/api/v1/workers/{WORKER_ID}/join", payload, timeout=15)
    print("[SpiderPro Worker] Connected:", json.dumps(res, ensure_ascii=False), flush=True)


def _execute_probe_task(task: dict) -> dict:
    resolve_worker_dirs()
    mode = task.get("mode") or "discover"
    payload = task.get("payload") or {}
    try:
        import sp_discover
    except ImportError:
        if mode == "discover":
            nv, np = detect_node()
            return {
                "os": "windows" if os.name == "nt" else "linux",
                "arch": "arm64" if any(a in platform.machine().lower() for a in ("arm", "aarch64")) else "amd64",
                "hostname": socket.gethostname(),
                "pythons": [{"path": sys.executable, "resolved_path": os.path.realpath(sys.executable),
                             "prefix": sys.prefix, "version": platform.python_version(),
                             "tag": "system", "kind_label": "Python", "packages": [], "all_packages": []}],
                "nodes": ([{"path": np, "resolved_path": os.path.realpath(np), "version": nv, "npm_version": ""}] if np else []),
            }
        return {"error": "SP_DISCOVER_NOT_BUNDLED"}
    if mode == "create_env":
        return sp_discover.create_managed_venv(payload)
    if mode == "shell":
        return sp_discover.run_shell_command(payload)
    if mode == "uninstall":
        return sp_discover.uninstall_isolated_dir(str(payload.get("uninstall_dir") or ""))
    return sp_discover.scan_host()


def poll_once() -> None:
    res = _post_json(f"/api/v1/workers/{WORKER_ID}/poll", {"join_token": JOIN_TOKEN}, timeout=15)
    for task in (res.get("tasks") or []):
        req_id = str(task.get("request_id") or "").strip()
        if not req_id:
            continue
        try:
            out = _execute_probe_task(task)
        except Exception as exc:
            out = {"error": str(exc)}
        _post_json(
            f"/api/v1/workers/{WORKER_ID}/probe-result",
            {"join_token": JOIN_TOKEN, "request_id": req_id, "result": out},
            timeout=20,
        )


if __name__ == "__main__":
    tick = 0
    while True:
        try:
            if tick % 15 == 0:
                join_and_heartbeat()
            if os.environ.get("JOIN_ONCE_EXIT") == "1":
                break
            poll_once()
        except Exception as exc:
            print("[SpiderPro Worker] Retry:", exc, flush=True)
        if os.environ.get("JOIN_ONCE_EXIT") == "1":
            break
        tick += 1
        time.sleep(2)
