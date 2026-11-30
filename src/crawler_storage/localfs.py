"""Pure LocalFS layout admission and opt-in, workspace-confined health checks.

Only freshly reserved sandboxes below code/.cache/localfs-sandboxes are writable.
There is intentionally no apply-to-Master, adopt-directory or recursive-delete API.
The operator must exclude concurrent directory replacement by other processes;
identity/reparse checks detect changes but are not a hostile-writer sandbox.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import stat
import sys
import tempfile
from typing import Any

from crawler_contracts.infrastructure import (
    CODE, DIRECTORY_LAYOUT, LOCALFS_AREAS, _master_root, _validate,
)
from crawler_contracts.schema import ContractError

SANDBOX_BASE = CODE / ".cache/localfs-sandboxes"
HEALTH_BYTES = bytes(range(256)) * 16  # Public synthetic data, never caller input.
REPARSE_POINT = 0x400


class LocalFSError(ContractError):
    """Value-free error with a safe relative attempt locator, when reserved."""

    def __init__(self, code: str, path: str = "", attempt: str | None = None):
        self.attempt = attempt
        super().__init__(code, path)


def plan_localfs(layout: Any) -> dict[str, Any]:
    """Validate existing infrastructure layout output without any target IO."""
    _validate("storage-layout", layout, "STORAGE_LAYOUT_INVALID")
    master = layout["master_root"]
    project = PurePosixPath(master).name
    if len(project) > 63 or not re.fullmatch(r"crawler-platform(?:-[a-z0-9]+(?:-[a-z0-9]+)*)?", project):
        raise ContractError("MASTER_ROOT_INVALID", "/master_root")
    root = _master_root(master, project)
    expected = {str(root / relative): mode for relative, mode in DIRECTORY_LAYOUT}
    actual = {item["path"]: item["mode"] for item in layout["directories"]}
    if len(actual) != len(layout["directories"]) or actual != expected:
        raise ContractError("STORAGE_LAYOUT_POLICY_MISMATCH", "/directories")
    return {
        "schema": "crawler.localfs-plan.v1", "scope": "plan-only",
        "declared_target_root": str(root / "data"),
        "directories": [{"relative_path": "data", "mode": "0750"}, *[
            {"relative_path": "data/" + area, "mode": mode} for area, mode in LOCALFS_AREAS]],
        "ownership": "operator-must-resolve-service-uid-gid",
        "actions_executed": False, "health_verified": False, "deployment_ready": False,
    }


def _directory(path: Path) -> tuple[int, int]:
    st = path.lstat()
    if (not stat.S_ISDIR(st.st_mode) or stat.S_ISLNK(st.st_mode) or
            getattr(st, "st_file_attributes", 0) & REPARSE_POINT):
        raise LocalFSError("LOCALFS_PATH_UNSAFE")
    return st.st_dev, st.st_ino


def _local_absolute(value: str | Path) -> Path:
    raw = str(value)
    if (not raw or raw.startswith(("//", "\\\\")) or "://" in raw or "\x00" in raw or
            re.search(r"[/\\]{2}", raw) or
            any(part in (".", "..") for part in re.split(r"[/\\]", raw))):
        raise LocalFSError("LOCALFS_PATH_UNSAFE")
    path = Path(raw)
    if not path.is_absolute() or path.drive.startswith("\\\\"):
        raise LocalFSError("LOCALFS_PATH_UNSAFE")
    # Reject symlink/junction/reparse ancestors before resolve can hide them.
    for ancestor in reversed((path, *path.parents)):
        _directory(ancestor)
    if path.resolve(strict=True) != path:
        raise LocalFSError("LOCALFS_PATH_UNSAFE")
    return path


def _sandbox_parent(value: str | Path) -> Path:
    try:
        path = _local_absolute(value)
        base = _local_absolute(SANDBOX_BASE)
        if not path.is_relative_to(base):
            raise LocalFSError("LOCALFS_SANDBOX_REQUIRED")
        return path
    except LocalFSError:
        raise
    except (OSError, ValueError, RuntimeError):
        raise LocalFSError("LOCALFS_SANDBOX_UNAVAILABLE") from None


def _identity(path: Path, root: Path, identities: dict[Path, tuple[int, int]]) -> None:
    # All names are fixed/generated, and every ancestor must remain the same.
    if not path.is_relative_to(root):
        raise LocalFSError("LOCALFS_PATH_UNSAFE")
    for directory, expected in identities.items():
        if _directory(directory) != expected:
            raise LocalFSError("LOCALFS_PATH_CHANGED")


def _regular(path: Path) -> tuple[int, int]:
    st = path.lstat()
    if (not stat.S_ISREG(st.st_mode) or st.st_nlink != 1 or
            getattr(st, "st_file_attributes", 0) & REPARSE_POINT):
        raise LocalFSError("LOCALFS_PATH_UNSAFE")
    return st.st_dev, st.st_ino


def _write_new(path: Path, data: bytes) -> tuple[int, int]:
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0) | getattr(os, "O_NOFOLLOW", 0)
    descriptor = os.open(path, flags, 0o600)
    try:
        view = memoryview(data)
        while view:
            written = os.write(descriptor, view)
            if written <= 0:
                raise OSError("zero write")
            view = view[written:]
        os.fsync(descriptor)
        info = os.fstat(descriptor)
        return info.st_dev, info.st_ino
    finally:
        os.close(descriptor)


def _readback(path: Path, expected: tuple[int, int]) -> None:
    if _regular(path) != expected:
        raise LocalFSError("LOCALFS_FILE_CHANGED")
    flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NOFOLLOW", 0)
    descriptor = os.open(path, flags)
    try:
        info = os.fstat(descriptor)
        if (info.st_dev, info.st_ino) != expected:
            raise LocalFSError("LOCALFS_FILE_CHANGED")
        # Bounded read even if a concurrent writer has grown the sentinel.
        data = bytearray()
        while len(data) <= len(HEALTH_BYTES):
            chunk = os.read(descriptor, len(HEALTH_BYTES) + 1 - len(data))
            if not chunk:
                break
            data.extend(chunk)
        if len(data) != len(HEALTH_BYTES) or hashlib.sha256(data).digest() != hashlib.sha256(HEALTH_BYTES).digest():
            raise LocalFSError("LOCALFS_READBACK_MISMATCH")
    finally:
        os.close(descriptor)


def _sync_directory(path: Path) -> bool:
    if os.name != "posix":
        return False
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)
    return True


def prepare_localfs_sandbox(layout: Any, *, parent: str | Path) -> dict[str, Any]:
    """Reserve a NEW sandbox, prepare only LocalFS areas and test real local IO.

    No writes occur until layout and parent checks pass. Failures leave the
    attempt and .incomplete in place, never recursively clean up or adopt it.
    """
    plan = plan_localfs(layout)
    parent = _sandbox_parent(parent)
    root: Path | None = None
    stage = "/reserve"
    report: dict[str, Any] = {
        "schema": "crawler.localfs-health.v1", "scope": "workspace-sandbox-only",
        "pass": False, "deployment_ready": False, "production_root_touched": False,
        "target_linux_permissions_verified": False, "runtime_owner_verified": False,
        "crash_durability_verified": False, "platform": sys.platform,
        "file_fsync_verified": False, "directory_fsync_verified": False,
        "directory_fsync_scope": "probe-and-localfs-directories-only",
        "directory_declarations": plan["directories"],
        "permissions": {"declaration_only": os.name != "posix", "local_mode_match": None},
        "areas": {},
    }
    identities = {parent: _directory(parent)}
    try:
        root = Path(tempfile.mkdtemp(prefix="localfs-", dir=parent))
        identities[root] = _directory(root)
        report["attempt"] = root.relative_to(SANDBOX_BASE).as_posix()
        stage = "/marker"
        _write_new(root / ".incomplete", b"LocalFS sandbox incomplete; inspect, never deploy.\n")
        for item in plan["directories"]:
            relative = item["relative_path"]
            stage = "/prepare/" + relative
            directory = root / relative
            _identity(directory, root, identities)
            directory.mkdir(mode=int(item["mode"], 8))
            identities[directory] = _directory(directory)
        if os.name == "posix":
            report["permissions"]["local_mode_match"] = all(
                stat.S_IMODE((root / item["relative_path"]).lstat().st_mode) == int(item["mode"], 8)
                for item in plan["directories"])
        directory_synced = True
        for area, _mode in LOCALFS_AREAS:
            directory = root / "data" / area
            stage = "/areas/" + area + "/reserve"
            _identity(directory, root, identities)
            probe = directory / ".health"
            probe.mkdir(mode=0o700)  # private fresh namespace; no existing targets
            identities[probe] = _directory(probe)
            pending, ready = probe / "pending", probe / "ready"
            stage = "/areas/" + area + "/write-fsync"
            _identity(pending, root, identities)
            file_identity = _write_new(pending, HEALTH_BYTES)
            stage = "/areas/" + area + "/rename"
            _identity(ready, root, identities)
            if ready.exists() or pending.is_symlink() or _regular(pending) != file_identity:
                raise LocalFSError("LOCALFS_FILE_CHANGED")
            os.rename(pending, ready)
            stage = "/areas/" + area + "/directory-fsync"
            directory_synced = _sync_directory(probe) and directory_synced
            stage = "/areas/" + area + "/readback"
            _identity(ready, root, identities)
            _readback(ready, file_identity)
            stage = "/areas/" + area + "/cleanup"
            _identity(ready, root, identities)
            if _regular(ready) != file_identity:
                raise LocalFSError("LOCALFS_FILE_CHANGED")
            ready.unlink()  # Only the exact sentinel created by this attempt.
            directory_synced = _sync_directory(probe) and directory_synced
            probe.rmdir()  # Not recursive; unexpected content causes failure.
            del identities[probe]
            directory_synced = _sync_directory(directory) and directory_synced
            report["areas"][area] = {"write_fsync_rename_readback_cleanup": True}
        stage = "/finalize"
        _identity(root, root, identities)
        directory_synced = _sync_directory(root / "data") and directory_synced
        report["pass"] = True
        report["file_fsync_verified"] = True
        report["directory_fsync_verified"] = directory_synced
        _write_new(root / "health-report.json", (json.dumps(report, indent=2) + "\n").encode("utf-8"))
        # A report is complete ONLY when .incomplete is absent and no failure
        # report exists. Removal failure can leave a candidate success report,
        # but must not make this attempt valid or return exit zero.
        (root / ".incomplete").unlink()
        return report
    except (OSError, ContractError) as error:
        code = error.code if isinstance(error, ContractError) else "LOCALFS_IO_FAILED"
        failure = dict(report, **{"pass": False, "failure": {"code": code, "path": stage}})
        if root is not None:
            # Report writing can itself fail. The marker/partial directory is
            # retained; the CLI still returns nonzero, never a cached PASS.
            try:
                _identity(root, root, identities)
                _write_new(root / "failure.json", (json.dumps(failure, indent=2) + "\n").encode("utf-8"))
            except (OSError, ContractError):
                pass
        raise LocalFSError(code, stage, report.get("attempt")) from None
