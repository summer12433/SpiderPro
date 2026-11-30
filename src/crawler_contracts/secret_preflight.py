"""Read-only validation of the S1-B local secret bundle.

This module deliberately does not create, rewrite, chmod, chown, or print
secret material. It validates the small ACL dialect used by this repository,
then returns a report containing only policy facts and booleans.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import os
from pathlib import Path
import re
import shlex
import stat
import sys
from typing import Any

from .schema import ContractError

SECRET_NAMES = ("postgres_password", "redis_acl", "redis_health_password")
MAX_SECRET_BYTES = 64 * 1024
HASH = re.compile(r"^#[0-9a-f]{64}$")
PLACEHOLDER = re.compile(
    r"(?:<[^>\r\n]{1,128}>|\$\{[^}\r\n]{1,128}\}|"
    r"\b(?:CHANGE[_-]?ME|REPLACE[_-]?ME|TODO|NOT[_-]?A[_-]?SECRET|"
    r"EXAMPLE[_-]?ONLY)\b)", re.IGNORECASE,
)
SAFE_NAME = re.compile(r"^[a-z][a-z0-9_]{0,63}$")

GATEWAY_RULES = (
    "reset", "on", "~crawler:*", "+ping", "+xadd", "+xreadgroup", "+xack",
    "+xgroup", "+xpending", "+xautoclaim", "+xrange", "+xlen", "+xtrim", "+xdel",
    "+client|setname",
)
HEALTH_RULES = ("reset", "on", "+ping")


@dataclass(frozen=True)
class PermissionDeclaration:
    """Desired host-file permissions; this is not a measured fact."""

    mode: int = 0o600
    uid: int | None = None
    gid: int | None = None


def _fail(code: str, path: str = "", keyword: str = "") -> None:
    raise ContractError(code, path, keyword)


def _root(root: Path) -> Path:
    if not isinstance(root, Path):
        root = Path(root)
    try:
        if (root.is_symlink() or getattr(root, "is_junction", lambda: False)() or
                not root.is_dir()):
            _fail("SECRET_ROOT_INVALID", "/root")
        resolved = root.resolve(strict=True)
        if not resolved.is_dir():
            _fail("SECRET_ROOT_INVALID", "/root")
        return resolved
    except (OSError, RuntimeError):
        _fail("SECRET_ROOT_INVALID", "/root")


def _secret_path(root: Path, name: str) -> Path:
    candidate = root / name
    try:
        if candidate.is_symlink() or getattr(candidate, "is_junction", lambda: False)():
            _fail("SECRET_PATH_UNSAFE", f"/files/{name}")
        actual = candidate.resolve(strict=True)
        if not actual.is_relative_to(root):
            _fail("SECRET_PATH_UNSAFE", f"/files/{name}")
        if not stat.S_ISREG(actual.stat().st_mode):
            _fail("SECRET_TYPE_INVALID", f"/files/{name}")
        return actual
    except FileNotFoundError:
        _fail("SECRET_MISSING", f"/files/{name}")
    except (OSError, RuntimeError):
        _fail("SECRET_PATH_UNSAFE", f"/files/{name}")


def _read(path: Path, name: str) -> bytes:
    try:
        with path.open("rb") as handle:
            data = handle.read(MAX_SECRET_BYTES + 1)
    except (OSError, PermissionError):
        _fail("SECRET_UNREADABLE", f"/files/{name}")
    if len(data) > MAX_SECRET_BYTES:
        _fail("SECRET_TOO_LARGE", f"/files/{name}")
    return data


def _single_line(data: bytes, name: str) -> str:
    """Return effective text after allowing one conventional final LF."""
    if data.endswith(b"\n"):
        data = data[:-1]
    if not data or b"\n" in data or b"\r" in data or b"\x00" in data:
        _fail("SECRET_SINGLE_LINE_INVALID", f"/files/{name}")
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        _fail("SECRET_ENCODING_INVALID", f"/files/{name}")
    if not text or PLACEHOLDER.search(text):
        _fail("SECRET_PLACEHOLDER_OR_EMPTY", f"/files/{name}")
    return text


def _acl_lines(data: bytes) -> list[tuple[str, list[str]]]:
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        _fail("ACL_ENCODING_INVALID", "/files/redis_acl")
    if not text:
        _fail("ACL_EMPTY", "/files/redis_acl")
    lines: list[tuple[str, list[str]]] = []
    for number, raw in enumerate(text.splitlines(), 1):
        stripped = raw.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if any(ch in raw for ch in "\\\"'") or PLACEHOLDER.search(raw):
            _fail("ACL_LINE_INVALID", f"/files/redis_acl/{number}")
        try:
            tokens = shlex.split(raw, comments=False, posix=True)
        except ValueError:
            _fail("ACL_LINE_INVALID", f"/files/redis_acl/{number}")
        if not tokens or tokens[0] != "user" or len(tokens) < 3:
            _fail("ACL_LINE_INVALID", f"/files/redis_acl/{number}")
        if not SAFE_NAME.fullmatch(tokens[1]):
            _fail("ACL_USER_INVALID", f"/files/redis_acl/{number}")
        lines.append((tokens[1], tokens[2:]))
    if not lines:
        _fail("ACL_EMPTY", "/files/redis_acl")
    return lines


def _check_acl(data: bytes) -> dict[str, Any]:
    lines = _acl_lines(data)
    found: dict[str, list[str]] = {}
    for user, rules in lines:
        if user in found:
            _fail("ACL_DUPLICATE_USER", f"/files/redis_acl/{user}")
        found[user] = rules
    if set(found) != {"default", "gateway", "health"}:
        _fail("ACL_USER_SET_INVALID", "/files/redis_acl")
    if found["default"] != ["off"]:
        _fail("ACL_DEFAULT_POLICY_INVALID", "/files/redis_acl/default")
    gateway = found["gateway"]
    if len(gateway) != len(GATEWAY_RULES) + 1 or gateway[0:2] != list(GATEWAY_RULES[:2]):
        _fail("ACL_GATEWAY_POLICY_INVALID", "/files/redis_acl/gateway")
    if not HASH.fullmatch(gateway[2]):
        _fail("ACL_GATEWAY_HASH_INVALID", "/files/redis_acl/gateway")
    if tuple(gateway[3:]) != GATEWAY_RULES[2:]:
        _fail("ACL_GATEWAY_POLICY_INVALID", "/files/redis_acl/gateway")
    health = found["health"]
    if tuple(health[0:2]) != HEALTH_RULES[:2] or len(health) != 4:
        _fail("ACL_HEALTH_POLICY_INVALID", "/files/redis_acl/health")
    if not HASH.fullmatch(health[2]) or health[3] != HEALTH_RULES[2]:
        _fail("ACL_HEALTH_HASH_INVALID", "/files/redis_acl/health")
    return {
        "users": ["default", "gateway", "health"],
        "default_disabled": True,
        "gateway_policy": "streams-crawler-prefix-ping",
        "health_policy": "ping-only",
        "gateway_hash_present": True,
        "health_hash_present": True,
        "verifier_material_echoed": False,
        "_health_hash": health[2][1:],
    }


def _permissions(root: Path, declaration: PermissionDeclaration) -> dict[str, Any]:
    desired = {"mode_octal": f"{declaration.mode:04o}", "uid": declaration.uid, "gid": declaration.gid}
    if os.name != "posix":
        return {"declaration": desired, "measured": {"platform": sys.platform,
            "mode_verified": False, "owner_verified": False,
            "reason": "TARGET_LINUX_PERMISSIONS_UNVERIFIED"}, "verified": False}
    measured: dict[str, Any] = {"platform": sys.platform, "mode_verified": True, "owner_verified": True}
    for name in SECRET_NAMES:
        try:
            st = (root / name).stat()
        except OSError:
            _fail("SECRET_PERMISSION_UNREADABLE", f"/files/{name}")
        if stat.S_IMODE(st.st_mode) != declaration.mode:
            measured["mode_verified"] = False
        if declaration.uid is None or declaration.gid is None:
            measured["owner_verified"] = False
        else:
            measured["owner_verified"] &= st.st_uid == declaration.uid and st.st_gid == declaration.gid
    measured["reason"] = "DECLARATION_MATCHED" if all(measured.values()) else "DECLARATION_NOT_MATCHED"
    return {"declaration": desired, "measured": measured,
            "verified": bool(measured["mode_verified"] and measured["owner_verified"])}


def verify_secret_bundle(root: Path, *, declaration: PermissionDeclaration | None = None) -> dict[str, Any]:
    """Validate a bundle without changing it; success never means deploy-ready."""
    root = _root(root)
    declaration = declaration or PermissionDeclaration()
    if (type(declaration.mode) is not int or declaration.mode < 0 or declaration.mode > 0o7777 or
            (declaration.uid is not None and (type(declaration.uid) is not int or declaration.uid < 0)) or
            (declaration.gid is not None and (type(declaration.gid) is not int or declaration.gid < 0))):
        _fail("SECRET_PERMISSION_DECLARATION_INVALID", "/permissions")
    paths = {name: _secret_path(root, name) for name in SECRET_NAMES}
    values = {name: _read(paths[name], name) for name in SECRET_NAMES}
    _single_line(values["postgres_password"], "postgres_password")
    health = _single_line(values["redis_health_password"], "redis_health_password")
    acl = _check_acl(values["redis_acl"])
    if hashlib.sha256(health.encode("utf-8")).hexdigest() != acl.pop("_health_hash"):
        _fail("ACL_HEALTH_PASSWORD_MISMATCH", "/files/redis_health_password")
    permission = _permissions(root, declaration)
    return {
        "schema": "crawler.secret-preflight.v1",
        "scope": "local-read-only",
        "files": {name: {"present": True, "single_line": name != "redis_acl",
                          "nonempty": True, "placeholder_rejected": True} for name in SECRET_NAMES},
        "acl": acl,
        "pairing": {"redis_health_password_matches_acl": True},
        "permissions": permission,
        "runtime_auth_verified": False,
        "deployment_ready": False,
        "pass": True,
    }

