"""Cold/quiesced PG+LocalFS backup bundles. No connections, subprocesses or deletes.

DB dumping/restoring is delegated to a trusted caller. That caller must hold its
maintenance barrier and supply a fresh isolated target; file hashing is not a
cross-resource transaction or publisher authentication. Restore never resumes
dispatch: every restored tree retains a recovery-review marker.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import stat
from typing import Callable
import uuid

from crawler_contracts.schema import ContractError, loads_json

AREAS = ("artifacts", "logs", "projects", "results")
MAX_FILE_BYTES = 256 * 1024**2
MAX_TOTAL_BYTES = 2 * 1024**3
MAX_FILES = 4096
MAX_MANIFEST_BYTES = 2 * 1024**2
SEGMENT = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
SHA = re.compile(r"[0-9a-f]{64}")


def fail(code):
    raise ContractError(code)


def _directory(path):
    st = path.lstat()
    if not stat.S_ISDIR(st.st_mode) or getattr(st, "st_file_attributes", 0) & 0x400:
        fail("BACKUP_PATH_UNSAFE")


def _root(value):
    path = Path(value)
    if not path.is_absolute() or str(path).startswith(("//", "\\\\")) or ".." in path.parts:
        fail("BACKUP_PATH_UNSAFE")
    for parent in reversed((path, *path.parents)):
        _directory(parent)
    return path.resolve(strict=True)


def _key(value):
    if (not isinstance(value, str) or len(value) > 512 or
            not all(SEGMENT.fullmatch(p) and p not in (".", "..") and not p.endswith(".") and
                    p.split(".")[0].upper() not in {"CON", "PRN", "AUX", "NUL", *[f"COM{i}" for i in range(1, 10)],
                                                   *[f"LPT{i}" for i in range(1, 10)]} for p in value.split("/"))):
        fail("BACKUP_KEY_INVALID")
    return value


def _regular(path):
    info = path.lstat()
    if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or
            getattr(info, "st_file_attributes", 0) & 0x400):
        fail("BACKUP_PATH_UNSAFE")
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _hash_copy(source, target=None):
    before = _regular(source)
    digest, count = hashlib.sha256(), 0
    output = None
    try:
        if target is not None:
            output = os.fdopen(os.open(target, os.O_CREAT | os.O_EXCL | os.O_WRONLY | getattr(os, "O_BINARY", 0), 0o600), "wb")
        with source.open("rb") as handle:
            st = os.fstat(handle.fileno())
            if (st.st_dev, st.st_ino, st.st_size) != before[:3]:
                fail("BACKUP_SOURCE_CHANGED")
            while chunk := handle.read(1024 * 1024):
                count += len(chunk)
                if count > MAX_FILE_BYTES:
                    fail("BACKUP_RESOURCE_LIMIT")
                digest.update(chunk)
                if output is not None:
                    output.write(chunk)
            after = os.fstat(handle.fileno())
            if (st.st_size, st.st_mtime_ns, st.st_ctime_ns) != (after.st_size, after.st_mtime_ns, after.st_ctime_ns):
                fail("BACKUP_SOURCE_CHANGED")
        if _regular(source) != before:
            fail("BACKUP_SOURCE_CHANGED")
        if output is not None:
            output.flush()
            os.fsync(output.fileno())
    finally:
        if output is not None:
            output.close()
    return {"size": count, "sha256": digest.hexdigest()}


def _inventory(root):
    result = {}
    seen = set()
    def visit(directory):
        _directory(directory)
        for item in sorted(directory.iterdir()):
            relative = item.relative_to(root).as_posix()
            _key(relative)
            folded = relative.casefold()
            if folded in seen or len(seen) >= MAX_FILES:
                fail("BACKUP_RESOURCE_LIMIT")
            seen.add(folded)
            mode = item.lstat().st_mode
            if stat.S_ISDIR(mode):
                visit(item)
            else:
                _regular(item)
                result[relative] = item
            if len(result) > MAX_FILES:
                fail("BACKUP_RESOURCE_LIMIT")
    visit(root)
    return result


def _area_sources(source):
    """Inventory every durable area. A missing area is a deployment defect:
    silent skips are how data/projects was once lost from backups."""
    sources = {}
    for area in AREAS:
        area_root = source / area
        try:
            _directory(area_root)
        except (ContractError, OSError, ValueError):
            fail("BACKUP_AREA_MISSING")
        sources.update({area + "/" + k: p for k, p in _inventory(area_root).items()})
    return sources


def _new_output(value):
    path = Path(value)
    parent = _root(path.parent)
    if path.name in ("", ".", ".."):
        fail("BACKUP_OUTPUT_INVALID")
    path = parent / path.name
    try:
        path.mkdir(mode=0o700)
    except FileExistsError:
        fail("BACKUP_OUTPUT_EXISTS")
    (path / ".incomplete").write_bytes(b"Incomplete backup/restore attempt. Never activate.\n")
    return path


def _history(value):
    if not isinstance(value, list) or not 1 <= len(value) <= 256:
        fail("BACKUP_HISTORY_INVALID")
    for i, row in enumerate(value, 1):
        if (not isinstance(row, dict) or set(row) != {"version", "name", "sha256"} or
                type(row["version"]) is not int or row["version"] != i or
                not isinstance(row["name"], str) or not re.fullmatch(r"[a-z][a-z0-9_]{0,63}", row["name"]) or
                not isinstance(row["sha256"], str) or not SHA.fullmatch(row["sha256"])):
            fail("BACKUP_HISTORY_INVALID")


def create_backup(localfs_root: Path, output: Path, *, history: list[dict], maintenance_reference: str,
                  dump_writer: Callable[[Path], None]):
    _history(history)
    if not isinstance(maintenance_reference, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{2,95}", maintenance_reference):
        fail("BACKUP_MAINTENANCE_REQUIRED")
    source = _root(localfs_root)
    sources = _area_sources(source)
    target = Path(output).absolute()
    if target.is_relative_to(source) or source.is_relative_to(target):
        fail("BACKUP_SOURCE_OUTPUT_OVERLAP")
    destination = _new_output(target)
    dump = destination / "database.dump"
    dump_writer(dump)  # trusted caller; must exclusively create a custom PG dump
    if not dump.exists():
        fail("BACKUP_DUMP_MISSING")
    with dump.open("rb") as handle:
        if handle.read(5) != b"PGDMP":
            fail("BACKUP_DUMP_FORMAT_INVALID")
    entries = {"database.dump": _hash_copy(dump)}
    total = entries["database.dump"]["size"]
    for relative, path in sorted(sources.items()):
        key = "files/" + relative
        payload = destination / key
        payload.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        entries[key] = _hash_copy(path, payload)
        total += entries[key]["size"]
        if total > MAX_TOTAL_BYTES or len(entries) > MAX_FILES:
            fail("BACKUP_RESOURCE_LIMIT")
    # Detect source changes/additions/removals, not a claim of a global snapshot.
    after = _area_sources(source)
    if set(after) != set(sources) or any(_hash_copy(p) != entries["files/" + k] for k, p in after.items()):
        fail("BACKUP_SOURCE_CHANGED")
    manifest = {"schema": "crawler.backup.v1", "backup_id": str(uuid.uuid4()), "pg_major": 17,
                "consistency": "maintenance-quiesced-claim", "maintenance_reference": maintenance_reference,
                "cross_resource_atomicity_verified": False, "history": history, "files": entries,
                "areas": list(AREAS), "excluded_ephemeral": ["spool", "tmp"],
                "resume_allowed": False, "publisher_authentication_verified": False}
    raw = (json.dumps(manifest, sort_keys=True, indent=2) + "\n").encode("utf-8")
    if len(raw) > MAX_MANIFEST_BYTES:
        fail("BACKUP_RESOURCE_LIMIT")
    with (destination / "manifest.json").open("xb") as handle:
        handle.write(raw)
        handle.flush()
        os.fsync(handle.fileno())
    (destination / ".incomplete").unlink()
    return verify_backup(destination)


def verify_backup(root: Path):
    root = _root(root)
    if (root / ".incomplete").exists():
        fail("BACKUP_INCOMPLETE")
    _regular(root / "manifest.json")
    with (root / "manifest.json").open("rb") as handle:
        raw = handle.read(MAX_MANIFEST_BYTES + 1)
    if len(raw) > MAX_MANIFEST_BYTES:
        fail("BACKUP_RESOURCE_LIMIT")
    value = loads_json(raw)
    required = {"schema", "backup_id", "pg_major", "consistency", "maintenance_reference", "cross_resource_atomicity_verified",
                "history", "files", "areas", "excluded_ephemeral", "resume_allowed", "publisher_authentication_verified"}
    if (not isinstance(value, dict) or set(value) != required or value["schema"] != "crawler.backup.v1" or
            type(value["pg_major"]) is not int or value["pg_major"] != 17 or
            value["areas"] != list(AREAS) or value["excluded_ephemeral"] != ["spool", "tmp"] or
            value["consistency"] != "maintenance-quiesced-claim" or
            not isinstance(value["maintenance_reference"], str) or
            not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{2,95}", value["maintenance_reference"]) or
            value["cross_resource_atomicity_verified"] is not False or value["resume_allowed"] is not False or
            value["publisher_authentication_verified"] is not False):
        fail("BACKUP_MANIFEST_INVALID")
    try:
        if str(uuid.UUID(value["backup_id"])) != value["backup_id"]:
            fail("BACKUP_MANIFEST_INVALID")
    except (ValueError, TypeError, AttributeError):
        fail("BACKUP_MANIFEST_INVALID")
    _history(value["history"])
    entries = value["files"]
    if not isinstance(entries, dict) or not 1 <= len(entries) <= MAX_FILES or "database.dump" not in entries:
        fail("BACKUP_MANIFEST_INVALID")
    if len({k.casefold() for k in entries}) != len(entries):
        fail("BACKUP_KEY_INVALID")
    total = 0
    for key, expected in entries.items():
        _key(key)
        if key != "database.dump" and not any(key.startswith("files/" + a + "/") for a in AREAS):
            fail("BACKUP_KEY_INVALID")
        if (not isinstance(expected, dict) or set(expected) != {"size", "sha256"} or
                type(expected["size"]) is not int or not 0 <= expected["size"] <= MAX_FILE_BYTES or
                not isinstance(expected["sha256"], str) or not SHA.fullmatch(expected["sha256"])):
            fail("BACKUP_MANIFEST_INVALID")
        total += expected["size"]
        if total > MAX_TOTAL_BYTES:
            fail("BACKUP_RESOURCE_LIMIT")
        path = root / key
        for parent in path.parents:
            if parent == root:
                break
            _directory(parent)
        if _hash_copy(path) != expected:
            fail("BACKUP_PAYLOAD_MISMATCH")
    if set(_inventory(root)) != set(entries) | {"manifest.json"}:
        fail("BACKUP_UNREGISTERED_FILE")
    with (root / "database.dump").open("rb") as handle:
        if handle.read(5) != b"PGDMP":
            fail("BACKUP_DUMP_FORMAT_INVALID")
    return {"schema": "crawler.backup-verification.v1", "pass": True, "backup_id": value["backup_id"],
            "manifest_sha256": hashlib.sha256(raw).hexdigest(), "file_count": len(entries),
            "resume_allowed": False, "publisher_authentication_verified": False,
            "cross_resource_atomicity_verified": False, "deployment_ready": False}


def restore_backup(root: Path, output: Path, *, expected_manifest_sha256: str, trusted_source: bool,
                   assert_fresh_database: Callable[[], None], database_restorer: Callable[[Path], None]):
    if trusted_source is not True:
        fail("RESTORE_TRUSTED_SOURCE_REQUIRED")
    verified = verify_backup(root)
    if verified["manifest_sha256"] != expected_manifest_sha256:
        fail("RESTORE_MANIFEST_PIN_MISMATCH")
    source = _root(root)
    target = Path(output).absolute()
    if target.is_relative_to(source) or source.is_relative_to(target):
        fail("BACKUP_SOURCE_OUTPUT_OVERLAP")
    if target.exists() or target.is_symlink():
        fail("BACKUP_OUTPUT_EXISTS")
    assert_fresh_database()  # trusted caller must refuse existing/live schemas
    destination = _new_output(target)
    (destination / "RECOVERY_REVIEW_REQUIRED").write_bytes(b"Do not resume dispatch or reuse Worker leases after restore.\n")
    with (source / "manifest.json").open("rb") as handle:
        raw = handle.read(MAX_MANIFEST_BYTES + 1)
    if len(raw) > MAX_MANIFEST_BYTES or hashlib.sha256(raw).hexdigest() != expected_manifest_sha256:
        fail("RESTORE_MANIFEST_PIN_MISMATCH")
    manifest = loads_json(raw)
    for area in AREAS + ("spool", "tmp"):
        (destination / area).mkdir(mode=0o700)
    for key, expected in manifest["files"].items():
        if key == "database.dump":
            continue
        copied = destination / key.removeprefix("files/")
        copied.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        if _hash_copy(source / key, copied) != expected:
            fail("BACKUP_PAYLOAD_MISMATCH")
    # Revalidate immediately before handing executable dump to a trusted restorer.
    if verify_backup(source)["manifest_sha256"] != expected_manifest_sha256:
        fail("RESTORE_MANIFEST_PIN_MISMATCH")
    database_restorer(source / "database.dump")
    (destination / ".incomplete").unlink()
    return {"schema": "crawler.restore-result.v1", "pass": True, "backup_id": verified["backup_id"],
            "resume_allowed": False, "recovery_review_required": True, "deployment_ready": False}
