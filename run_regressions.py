"""Standalone SpiderPro regression runner (Python + Go + Node UI + Leak Guard)."""
from __future__ import annotations

import argparse
import hashlib
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys

CODE = Path(__file__).resolve().parent


def source_snapshot() -> dict[str, str]:
    """Revision inventory only; never hash cache, secrets, backups or credentials."""
    files = [p for p in CODE.iterdir() if p.is_file() and p.suffix in {".py", ".mjs", ".json", ".mod", ".sum", ".txt"}]
    for directory in ("src", "tests", "tools", "gen", "migrations", "proto", "schemas", "deploy", "gateway", "worker"):
        base = CODE / directory
        if not base.exists():
            continue
        for path in base.rglob("*"):
            if (path.is_file() and not path.is_symlink() and
                    not any(part in {"__pycache__", "local", "secrets", ".cache"} for part in path.relative_to(CODE).parts) and
                    path.suffix in {".py", ".mjs", ".go", ".proto", ".json", ".sql", ".yaml", ".yml", ".sh", ".ps1", ".service", ".template", ".html", ".js", ".css", ".cjs"}):
                files.append(path)
    return {p.relative_to(CODE).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(files)}


def _run_step(name: str, cmd: list[str], *, env: dict[str, str] | None = None) -> int:
    print(f"==> [{name}] {' '.join(cmd)}", flush=True)
    res = subprocess.run(cmd, cwd=CODE, env=env)
    if res.returncode != 0:
        print(f"FAILED: {name} (rc={res.returncode})", file=sys.stderr)
    return res.returncode


def _run_secret_scan() -> int:
    print("==> [secret-leak-guard] scanning repository files...", flush=True)
    dummy = {b"abcd1234-ef56-7890-aaaa-bbbbcccc9999"}
    patterns = [
        ("WECOM_KEY", re.compile(rb"qyapi\.weixin\.qq\.com/cgi-bin/webhook/send\?key=([0-9a-fA-F-]{20,})")),
        ("PRIVATE_KEY", re.compile(rb"-----BEGIN (?:EC |RSA |OPENSSH )?PRIVATE KEY-----")),
        ("INTERNAL_PROD_IP", re.compile(rb"\b10\.178\.121\.\d+\b")),
        ("INTERNAL_WIN_IP", re.compile(rb"\b10\.178\.128\.\d+\b")),
        ("INTERNAL_BASTION_IP", re.compile(rb"\b10\.(?:177\.9|181\.(?:124|126))\.\d+\b")),
        ("LOCAL_CLUSTER_NODE", re.compile(rb"\b(?:linux-(?:207|211)|windows-(?:102|103|104))\b")),
        ("LOCAL_BUSINESS_NAME", re.compile(rb"\b(?:google[_-]flights?|expedia[_-](?:off|activity|main)|hopegoo|world[_-]flights?)\b", re.I)),
    ]
    bad: list[str] = []
    guard_self = {"run_regressions.py", "tests/test_management_ui.py", ".github/workflows/ci.yml"}
    for p in sorted(CODE.rglob("*")):
        rel_posix = p.relative_to(CODE).as_posix()
        if not p.is_file() or rel_posix in guard_self or any(seg in {".git", "__pycache__", ".venv", ".cache"} for seg in p.relative_to(CODE).parts):
            continue
        raw = p.read_bytes()
        for label, pat in patterns:
            for m in pat.finditer(raw):
                if m.groups() and m.group(1) in dummy:
                    continue
                bad.append(f"{label}:{p.relative_to(CODE).as_posix()}")
    if bad:
        print("SECRET_LEAK_DETECTED:", sorted(set(bad)), file=sys.stderr)
        return 1
    print("SECRET_SCAN_CLEAN", flush=True)
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--skip-go", action="store_true", help="skip Go gateway/worker tests")
    parser.add_argument("--skip-ui", action="store_true", help="skip Node UI DOM behavior tests")
    parser.add_argument("--skip-secret-scan", action="store_true", help="skip secret & leak scan")
    args = parser.parse_args(argv)

    py_env = dict(os.environ)
    py_env["PYTHONPATH"] = str(CODE / "src")
    if _run_step("python-tests", [sys.executable, "-m", "unittest", "discover", "-s", "tests", "-p", "test_*.py"], env=py_env) != 0:
        return 1

    if not args.skip_go:
        go_bin = shutil.which("go")
        if not go_bin:
            print("ERROR: 'go' executable not found on PATH (pass --skip-go to skip)", file=sys.stderr)
            return 1
        if _run_step("go-tests", [go_bin, "test", "./gateway/...", "./worker/..."]) != 0:
            return 1

    if not args.skip_ui:
        node_bin = shutil.which("node")
        if not node_bin:
            print("ERROR: 'node' executable not found on PATH (pass --skip-ui to skip)", file=sys.stderr)
            return 1
        if _run_step("ui-behavior-tests", [node_bin, "--test", "tests/management_ui_behavior.cjs"]) != 0:
            return 1

    if not args.skip_secret_scan:
        if _run_secret_scan() != 0:
            return 1

    print("ALL_REGRESSIONS_PASSED", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
