"""Bounded raw-ZIP uploads; delegate all ZIP parsing to worker/project Go code.

The fixed helper is hash-pinned operator configuration. No shell, filename,
network download or archive entry is ever turned into an executable command.
One exclusive upload lease bounds staging + unpacking across API processes.
Crashes leave the lease for explicit operator inspection, never auto-unlock.
"""
from __future__ import annotations

from contextlib import contextmanager
import hashlib
import os
from pathlib import Path, PurePosixPath
import re
import stat
import subprocess
import tempfile

from crawler_contracts.schema import loads_json
from .service import ManagementError

MAX_UPLOAD_BYTES = 32 << 20
MAX_PREVIEW_BYTES = 256 << 10
PROJECT_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
SHA256 = re.compile(r"[0-9a-f]{64}")


def validate_file_path(value):
    if (not isinstance(value, str) or not value or len(value.encode("utf-8")) > 4096
            or PurePosixPath(value).is_absolute() or "\\" in value or ":" in value
            or any(part in {"", ".", ".."} for part in value.split("/"))
            or any(ord(ch) < 32 or ord(ch) == 127 for ch in value)):
        raise ManagementError("MANAGEMENT_PROJECT_FILE_PATH_INVALID")
    return value


def checked_path(value, *, directory=False):
    path = Path(value)
    if not path.is_absolute() or path.resolve() != path:
        raise ManagementError("MANAGEMENT_PROJECT_PATH_INVALID", 503)
    for part in (path, *path.parents):
        info = part.lstat()
        if stat.S_ISLNK(info.st_mode) or getattr(info, "st_file_attributes", 0) & 0x400:
            raise ManagementError("MANAGEMENT_PROJECT_PATH_INVALID", 503)
    info = path.stat()
    if directory and not stat.S_ISDIR(info.st_mode) or not directory and not stat.S_ISREG(info.st_mode):
        raise ManagementError("MANAGEMENT_PROJECT_PATH_INVALID", 503)
    return path


class ProjectStore:
    def __init__(self, *, root, staging_root, helper_binary, helper_sha256, max_versions=5000):
        try:
            self.root = checked_path(root, directory=True)
            self.staging = checked_path(staging_root, directory=True)
            self.helper = checked_path(helper_binary)
            self.expected_helper_sha256 = helper_sha256
            if (not isinstance(helper_sha256, str) or not SHA256.fullmatch(helper_sha256)
                    or type(max_versions) is not int or not 1 <= max_versions <= 100000):
                raise ManagementError("MANAGEMENT_PROJECT_CONFIG_INVALID", 503)
            if self.root == self.staging or self.root in self.staging.parents or self.staging in self.root.parents:
                raise ManagementError("MANAGEMENT_PROJECT_CONFIG_INVALID", 503)
            self.max_versions = max_versions
            self._call("--check-root", root=self.root)
            self._call("--check-root", root=self.staging)
        except ManagementError:
            raise
        except (OSError, ValueError, RuntimeError):
            raise ManagementError("MANAGEMENT_PROJECT_CONFIG_INVALID", 503) from None

    def _call(self, action, *, root=None, archive=None, digest=None):
        try:
            checked_path(self.helper)
            with self.helper.open("rb") as handle:
                actual = hashlib.file_digest(handle, "sha256").hexdigest()
            if actual != self.expected_helper_sha256:
                raise ManagementError("MANAGEMENT_PROJECT_HELPER_CHANGED", 503)
            args = [str(self.helper), action, "--root", str(root or self.root)]
            if action != "--check-root":
                args.extend(["--management-limits", "--metadata-json", "--sha256", digest])
            if archive is not None:
                args.extend(["--archive", str(archive)])
            result = subprocess.run(args, stdin=subprocess.DEVNULL, capture_output=True, timeout=125,
                creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0)
        except ManagementError:
            raise
        except (OSError, subprocess.TimeoutExpired):
            raise ManagementError("MANAGEMENT_PROJECT_HELPER_UNAVAILABLE", 503) from None
        # Never relay stderr/paths/archive-controlled names or raw helper output.
        if result.returncode != 0:
            code = result.stderr.decode("ascii", errors="ignore").strip()
            if code in {"ERR_HOSTILE_ENTRY_PATH", "ERR_DUPLICATE_ENTRY_PATH", "ERR_FORBIDDEN_ENTRY_TYPE",
                        "ERR_ENTRY_LIMIT", "ERR_BUDGET_EXCEEDED", "ERR_ARCHIVE_CORRUPT", "ERR_ARCHIVE_EMPTY",
                        "ERR_ARCHIVE_TOO_LARGE", "ERR_ARCHIVE_DIGEST_MISMATCH"}:
                raise ManagementError("MANAGEMENT_PROJECT_ARCHIVE_REJECTED", 422)
            raise ManagementError("MANAGEMENT_PROJECT_VERIFICATION_FAILED", 409)
        if len(result.stdout) > 1024 * 1024:
            raise ManagementError("MANAGEMENT_PROJECT_HELPER_RESULT_INVALID", 503)
        try:
            metadata = loads_json(result.stdout)
        except Exception:
            raise ManagementError("MANAGEMENT_PROJECT_HELPER_RESULT_INVALID", 503) from None
        if action == "--check-root":
            if metadata != {"root_verified": True}:
                raise ManagementError("MANAGEMENT_PROJECT_HELPER_RESULT_INVALID", 503)
            return metadata
        return self._metadata(metadata, digest)

    @staticmethod
    def _metadata(metadata, digest):
        invalid = ManagementError("MANAGEMENT_PROJECT_HELPER_RESULT_INVALID", 503)
        if not isinstance(metadata, dict) or set(metadata) != {"digest", "file_count", "total_bytes", "manifest_sha256", "files"}:
            raise invalid
        files = metadata["files"]
        if (metadata["digest"] != digest or not isinstance(metadata["manifest_sha256"], str)
                or not SHA256.fullmatch(metadata["manifest_sha256"])
                or type(metadata["file_count"]) is not int or not 1 <= metadata["file_count"] <= 512
                or type(metadata["total_bytes"]) is not int or not 0 <= metadata["total_bytes"] <= 128 << 20
                or not isinstance(files, list) or len(files) != metadata["file_count"]):
            raise invalid
        seen = set()
        for f in files:
            if (not isinstance(f, dict) or set(f) != {"path", "size", "sha256"}
                    or not isinstance(f["path"], str) or not f["path"] or PurePosixPath(f["path"]).is_absolute()
                    or any(p in {"", ".", ".."} for p in f["path"].split("/"))
                    or "\\" in f["path"] or ":" in f["path"] or len(f["path"].encode()) > 4096
                    or f["path"].lower() in seen
                    or type(f["size"]) is not int or not 0 <= f["size"] <= 16 << 20
                    or not isinstance(f["sha256"], str) or not SHA256.fullmatch(f["sha256"])):
                raise invalid
            seen.add(f["path"].lower())
        if sum(f["size"] for f in files) != metadata["total_bytes"]:
            raise invalid
        return metadata

    @contextmanager
    def upload(self, digest):
        if not isinstance(digest, str) or not SHA256.fullmatch(digest):
            raise ManagementError("MANAGEMENT_PROJECT_DIGEST_INVALID")
        lock, temp = self.staging / ".management-upload.lock", None
        locked = False
        try:
            # Reaudit private roots before each upload, not only at startup.
            self._call("--check-root", root=self.root)
            self._call("--check-root", root=self.staging)
            try:
                fd = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            except FileExistsError:
                raise ManagementError("MANAGEMENT_UPLOAD_BUSY", 429) from None
            locked = True
            os.close(fd)
            # Existing private root has an explicit finite retention budget.
            versions = self.root / "versions"
            if versions.exists():
                checked_path(versions, directory=True)
                count = 0
                for item in versions.iterdir():
                    count += 1
                    if count >= self.max_versions and not (versions / digest).exists():
                        raise ManagementError("MANAGEMENT_VERSION_QUOTA", 409)
            fd, name = tempfile.mkstemp(prefix="upload-", suffix=".zip", dir=self.staging)
            temp = Path(name)
            with os.fdopen(fd, "wb") as stream:
                yield temp, stream
        except ManagementError:
            raise
        except OSError:
            raise ManagementError("MANAGEMENT_PROJECT_STORAGE_FAILED", 503) from None
        finally:
            if temp is not None:
                temp.unlink(missing_ok=True)
            if locked:
                lock.unlink(missing_ok=True)

    @staticmethod
    def _sync_dir(path):
        if os.name == "posix":
            fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)

    def publish(self, archive, digest):
        # Keep an immutable original archive for future Worker HTTPS download.
        # Publication is FS-first; registry COMMIT occurs only after both the
        # verified content tree and archive are present. Orphans are harmless.
        metadata = self._call("--publish", archive=archive, digest=digest)
        archives = self.root / "archives"
        if not archives.exists():
            archives.mkdir(mode=0o700)
            self._sync_dir(self.root)
        checked_path(archives, directory=True)
        final = archives / (digest + ".zip")
        if final.exists():
            self._verify_archive(final, digest)
            return metadata
        fd, name = tempfile.mkstemp(prefix=".archive-", dir=archives)
        temporary = Path(name)
        try:
            with os.fdopen(fd, "wb") as out, Path(archive).open("rb") as source:
                sha, total = hashlib.sha256(), 0
                while block := source.read(65536):
                    total += len(block)
                    if total > MAX_UPLOAD_BYTES:
                        raise ManagementError("MANAGEMENT_PROJECT_ARCHIVE_REJECTED", 422)
                    sha.update(block)
                    out.write(block)
                out.flush()
                os.fsync(out.fileno())
            if sha.hexdigest() != digest:
                raise ManagementError("MANAGEMENT_PROJECT_DIGEST_MISMATCH", 422)
            # upload lease serializes cooperating publishers; never replace an
            # existing immutable archive, even after an ambiguous prior result.
            if final.exists():
                self._verify_archive(final, digest)
            else:
                # Bound leftover archive-only orphans too, not just extracted
                # versions. Never silently delete unknown retained objects.
                # Exclude only this operation's owned temporary file; all
                # retained entries (including unknown/orphan names) count.
                if sum(1 for p in archives.iterdir() if p != temporary) >= self.max_versions:
                    raise ManagementError("MANAGEMENT_VERSION_QUOTA", 409)
                os.rename(temporary, final)
                self._sync_dir(archives)
        finally:
            temporary.unlink(missing_ok=True)
        return metadata

    @staticmethod
    def _verify_archive(path, digest):
        checked_path(path)
        if path.stat().st_size > MAX_UPLOAD_BYTES:
            raise ManagementError("MANAGEMENT_PROJECT_VERIFICATION_FAILED", 409)
        with path.open("rb") as handle:
            if hashlib.file_digest(handle, "sha256").hexdigest() != digest:
                raise ManagementError("MANAGEMENT_PROJECT_VERIFICATION_FAILED", 409)

    def verify(self, digest):
        if not isinstance(digest, str) or not SHA256.fullmatch(digest):
            raise ManagementError("MANAGEMENT_PROJECT_DIGEST_INVALID")
        metadata = self._call("--verify", digest=digest)
        try:
            self._verify_archive(self.root / "archives" / (digest + ".zip"), digest)
        except (OSError, ValueError):
            raise ManagementError("MANAGEMENT_PROJECT_VERIFICATION_FAILED", 409) from None
        return metadata

    def read_archive(self, digest):
        """Return one verified immutable archive for a Worker download.

        The caller gets bytes, never a filesystem path.  The archive is
        re-audited immediately before and after reading so a missing,
        replaced, oversized, or tampered object fails closed.  This bounded
        read is intentional for the first artifact endpoint slice; a future
        production edge may replace it with an fd-backed streaming response
        while retaining the same verification contract.
        """
        if not isinstance(digest, str) or not SHA256.fullmatch(digest):
            raise ManagementError("MANAGEMENT_PROJECT_DIGEST_INVALID")
        try:
            archives = self.root / "archives"
            checked_path(archives, directory=True)
            archive = archives / (digest + ".zip")
            checked_path(archive)
            if archive.stat().st_size > MAX_UPLOAD_BYTES:
                raise ManagementError("MANAGEMENT_PROJECT_VERIFICATION_FAILED", 409)
            with archive.open("rb") as handle:
                raw = handle.read(MAX_UPLOAD_BYTES + 1)
            if len(raw) > MAX_UPLOAD_BYTES or hashlib.sha256(raw).hexdigest() != digest:
                raise ManagementError("MANAGEMENT_PROJECT_VERIFICATION_FAILED", 409)
            return raw
        except ManagementError:
            raise
        except (FileNotFoundError, NotADirectoryError):
            raise ManagementError("MANAGEMENT_PROJECT_ARCHIVE_NOT_FOUND", 404) from None
        except OSError:
            raise ManagementError("MANAGEMENT_PROJECT_VERIFICATION_FAILED", 409) from None

    def read_file(self, digest, relative, metadata):
        """Read bounded bytes from exactly one already-verified manifest entry.

        POSIX opens each directory relative to a held descriptor with
        O_NOFOLLOW; a renamed/replaced parent cannot redirect this read to a
        symlink. Windows re-audits reparse-free paths and checks the opened
        file identity. Caller must bind metadata to the immutable registry.
        """
        relative = validate_file_path(relative)
        metadata = self._metadata(metadata, digest)
        entry = next((f for f in metadata["files"] if f["path"] == relative), None)
        if entry is None:
            raise ManagementError("MANAGEMENT_PROJECT_FILE_NOT_FOUND", 404)
        if entry["size"] > MAX_PREVIEW_BYTES:
            raise ManagementError("MANAGEMENT_PROJECT_FILE_TOO_LARGE", 413)
        fd = None
        try:
            if os.name == "posix":
                directory = os.open(os.sep, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
                try:
                    parts = [*self.root.parts[1:], "versions", digest, "files", *relative.split("/")]
                    for part in parts[:-1]:
                        child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory)
                        os.close(directory)
                        directory = child
                    fd = os.open(parts[-1], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
                finally:
                    os.close(directory)
            else:
                path = checked_path(self.root / "versions" / digest / "files" / relative)
                before = path.stat()
                fd = os.open(path, os.O_RDONLY | getattr(os, "O_BINARY", 0))
                if not os.path.samestat(before, os.fstat(fd)):
                    raise ManagementError("MANAGEMENT_PROJECT_VERIFICATION_FAILED", 409)
            before = os.fstat(fd)
            if not stat.S_ISREG(before.st_mode) or before.st_nlink != 1 or before.st_size != entry["size"]:
                raise ManagementError("MANAGEMENT_PROJECT_VERIFICATION_FAILED", 409)
            with os.fdopen(fd, "rb") as stream:
                fd = None
                raw = stream.read(MAX_PREVIEW_BYTES + 1)
                after = os.fstat(stream.fileno())
            if (len(raw) != entry["size"] or hashlib.sha256(raw).hexdigest() != entry["sha256"]
                    or not os.path.samestat(before, after) or before.st_mtime_ns != after.st_mtime_ns
                    or before.st_size != after.st_size):
                raise ManagementError("MANAGEMENT_PROJECT_VERIFICATION_FAILED", 409)
            return raw
        except ManagementError:
            raise
        except (OSError, ValueError):
            raise ManagementError("MANAGEMENT_PROJECT_VERIFICATION_FAILED", 409) from None
        finally:
            if fd is not None:
                os.close(fd)

    def remove_ephemeral(self, digest: str) -> None:
        """Best-effort cleanup of one-shot ephemeral probe archives/trees."""
        import shutil
        if not isinstance(digest, str) or not SHA256.fullmatch(digest):
            return
        try:
            arc = self.root / "archives" / (digest + ".zip")
            if arc.is_file() and not arc.is_symlink():
                arc.unlink(missing_ok=True)
            ver_dir = self.root / "versions" / digest
            if ver_dir.is_dir() and not ver_dir.is_symlink():
                shutil.rmtree(ver_dir, ignore_errors=True)
        except OSError:
            pass
