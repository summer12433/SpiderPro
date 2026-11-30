"""Replace only linux-211 Agent+binary pin, preserving every execution ledger."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import socket
import stat
import subprocess
import time

ROOT = Path("/home/crawler-platform-worker")
UNIT = "crawler-platform-worker-worker.service"
BINARY = ROOT / "bin/worker-agent"
PIN = ROOT / "deploy/preflight/crawler-platform-worker-worker.sh"


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def plain(path):
    if not path.is_absolute() or path.resolve() != path:
        raise RuntimeError("WORKER_PATH_INVALID")
    for part in (path, *path.parents):
        if part.is_symlink():
            raise RuntimeError("WORKER_LINK_REJECTED")
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_uid != 0:
        raise RuntimeError("WORKER_MEMBER_INVALID")


def command(args):
    result = subprocess.run(args, stdin=subprocess.DEVNULL, capture_output=True, timeout=120)
    if result.returncode:
        raise RuntimeError("WORKER_COMMAND_FAILED")
    return result.stdout


def state():
    raw = command(["systemctl", "show", UNIT, "-p", "MainPID", "-p", "NRestarts", "-p", "ActiveState", "-p", "SubState"])
    return dict(line.split("=", 1) for line in raw.decode().splitlines() if "=" in line)


def healthy(value):
    return value.get("ActiveState") == "active" and value.get("SubState") == "running" and value.get("NRestarts") == "0"


def atomic(path, raw, mode):
    temp = path.with_name(path.name + ".increment-" + str(time.time_ns()))
    fd = os.open(temp, os.O_CREAT | os.O_EXCL | os.O_WRONLY, mode)
    with os.fdopen(fd, "wb") as stream:
        stream.write(raw); stream.flush(); os.fsync(stream.fileno())
    os.chmod(temp, mode)
    os.replace(temp, path)
    fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def preflight():
    raw = command(["/bin/sh", str(PIN)])
    if raw.strip() != b"LINUX_SERVICE_PREFLIGHT_OK":
        raise RuntimeError("WORKER_PREFLIGHT_FAILED")
    return "LINUX_SERVICE_PREFLIGHT_OK"


def deploy(source, expected, old_expected):
    for value in (expected, old_expected):
        if not re.fullmatch("[a-f0-9]{64}", value):
            raise RuntimeError("WORKER_HASH_REQUIRED")
    for path in (source, BINARY, PIN):
        plain(path)
    if sha(source) != expected or sha(BINARY) != old_expected:
        raise RuntimeError("WORKER_BASELINE_HASH_MISMATCH")
    old_pin = PIN.read_bytes()
    old_binding = b'checked_hash "$binary" ' + old_expected.encode()
    if old_pin.count(old_binding) != 1 or b'checked_hash "$config" ' not in old_pin:
        raise RuntimeError("WORKER_PIN_BASELINE_INVALID")
    before = state()
    if not healthy(before):
        raise RuntimeError("WORKER_BASELINE_UNHEALTHY")
    pid = before.get("MainPID", "")
    if not pid.isdigit() or int(pid) <= 1:
        raise RuntimeError("WORKER_PID_INVALID")
    # No active code may be interrupted by this incremental rollout. Parent
    # authority (management API) is checked separately immediately before it.
    children = Path("/proc") / pid / "task" / pid / "children"
    if children.read_text().strip():
        raise RuntimeError("WORKER_CHILDREN_ACTIVE")
    preflight()
    new_pin = old_pin.replace(old_binding, b'checked_hash "$binary" ' + expected.encode())
    backup = ROOT / "deploy" / ("agent-increment-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"))
    backup.mkdir(mode=0o700, exist_ok=False)
    shutil.copy2(BINARY, backup / "worker-agent")
    shutil.copy2(PIN, backup / "worker-preflight.sh")
    modes = {BINARY: stat.S_IMODE(BINARY.stat().st_mode), PIN: stat.S_IMODE(PIN.stat().st_mode)}
    receipt = {"pass": False, "before": before, "old_sha256": old_expected, "new_sha256": expected,
               "backup": str(backup), "state_files_modified": False, "rollback": False}
    stopped = False
    try:
        command(["systemctl", "stop", UNIT]); stopped = True
        atomic(BINARY, source.read_bytes(), modes[BINARY])
        atomic(PIN, new_pin, modes[PIN])
        receipt["preflight"] = preflight()
        command(["systemctl", "start", UNIT])
        time.sleep(5)
        receipt["after"] = state()
        if not healthy(receipt["after"]) or sha(BINARY) != expected or PIN.read_bytes() != new_pin:
            raise RuntimeError("WORKER_POSTCHECK_FAILED")
        receipt["pass"] = True
    except Exception as error:
        receipt["failure_code"] = str(error) if re.fullmatch("[A-Z0-9_]+", str(error)) else type(error).__name__
        if stopped:
            try:
                command(["systemctl", "stop", UNIT])
                atomic(BINARY, (backup / "worker-agent").read_bytes(), modes[BINARY])
                atomic(PIN, old_pin, modes[PIN])
                receipt["rollback_preflight"] = preflight()
                command(["systemctl", "start", UNIT])
                time.sleep(5)
                receipt["rollback"] = True
                receipt["after_rollback"] = state()
            except Exception as rollback_error:
                receipt["rollback_failure"] = type(rollback_error).__name__
    (backup / "receipt.json").write_text(json.dumps(receipt, indent=2) + "\n")
    return receipt


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--sha256", required=True)
    parser.add_argument("--old-sha256", required=True)
    args = parser.parse_args()
    os.umask(0o077)
    report = {"pass": False}
    try:
        if os.geteuid() != 0 or socket.gethostname() != "crawler-worker.example.com":
            raise RuntimeError("WORKER_IDENTITY_MISMATCH")
        report = deploy(args.binary.absolute(), args.sha256, args.old_sha256)
    except Exception as error:
        report["failure_code"] = str(error) if re.fullmatch("[A-Z0-9_]+", str(error)) else type(error).__name__
    output = Path(__file__).resolve().parent / "worker-deploy.json"
    output.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report), flush=True)
    return int(not report["pass"])


if __name__ == "__main__":
    raise SystemExit(main())
