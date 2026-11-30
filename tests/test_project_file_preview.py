"""Bounded source preview through production API/service and actual file reads."""
from contextlib import contextmanager
from copy import deepcopy
import hashlib
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock

from fastapi.testclient import TestClient

CODE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CODE / "src"))
from crawler_management.api import Credential, create_app
from crawler_management.projects import MAX_PREVIEW_BYTES, ProjectStore
from crawler_management.service import ManagementError, ManagementService


class ProjectFilePreviewTests(unittest.TestCase):
    def setUp(self):
        (CODE / ".cache").mkdir(parents=True, exist_ok=True)
        self.temp = tempfile.TemporaryDirectory(dir=CODE / ".cache")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        self.digest = "a" * 64
        self.base = self.root / "versions" / self.digest / "files"
        self.base.mkdir(parents=True)
        self.raw = "print('中文源码')\n<script>alert('not html')</script>\n".encode()
        self.path = self.base / "main.py"
        self.path.write_bytes(self.raw)
        self.store = object.__new__(ProjectStore)
        self.store.root = self.root
        self.service = object.__new__(ManagementService)
        self.service.projects = self.store
        self.row = {"project_id": "demo", "archive_sha256": self.digest,
                    "project_version_id": "demo@" + self.digest}
        self.set_metadata(self.raw)
        self.store.verify = Mock(side_effect=lambda d: deepcopy(self.metadata))
        self.cur = Mock()
        self.cur.fetchone.side_effect = lambda: deepcopy(self.row)
        self.in_transaction = False
        self.service.transaction = self.transaction
        self.token = "synthetic-preview-viewer-0123456789012345"
        self.headers = {"Authorization": "Bearer " + self.token}
        credential = Credential("preview-viewer", "viewer", hashlib.sha256(self.token.encode()).hexdigest())
        self.client = TestClient(create_app(self.service, (credential,)))
        self.url = "/api/v1/projects/demo/versions/" + self.digest + "/file"

    def set_metadata(self, raw, path="main.py"):
        self.metadata = {"digest": self.digest, "file_count": 1, "total_bytes": len(raw),
            "manifest_sha256": "b" * 64,
            "files": [{"path": path, "size": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}]}
        self.row.update({key: self.metadata[key] for key in ("file_count", "total_bytes", "manifest_sha256")})

    @contextmanager
    def transaction(self):
        self.in_transaction = True
        try:
            yield self.cur
        finally:
            self.in_transaction = False

    def preview(self, path="main.py"):
        return self.client.get(self.url, params={"path": path}, headers=self.headers)

    def test_viewer_reads_verified_utf8_text_not_html(self):
        response = self.preview()
        self.assertEqual(response.status_code, 200, response.text)
        body = response.json()
        self.assertEqual(body["text"], self.raw.decode())
        self.assertEqual(body["size"], len(self.raw))
        self.assertEqual(body["sha256"], hashlib.sha256(self.raw).hexdigest())
        self.assertEqual(body["path"], "main.py")
        self.assertEqual(response.headers["content-type"], "application/json")
        self.assertEqual(response.headers["cache-control"], "no-store")
        self.assertNotIn(str(self.root), response.text)

    def test_anonymous_cannot_read_source(self):
        self.assertEqual(self.client.get(self.url, params={"path": "main.py"}).status_code, 401)
        self.store.verify.assert_not_called()

    def test_missing_registry_never_reads_disk(self):
        self.row = None
        self.assertEqual(self.preview().status_code, 404)
        self.store.verify.assert_not_called()

    def test_paths_are_exact_manifest_entries(self):
        for value in ("../secret", "/etc/passwd", "C:/secret", "sub\\file", "sub//file", "./main.py", "main.py\x00", "main.py\n", "a/../main.py"):
            with self.subTest(path=repr(value)):
                response = self.preview(value)
                self.assertEqual(response.status_code, 400)
                self.assertEqual(response.json()["code"], "MANAGEMENT_PROJECT_FILE_PATH_INVALID")
        self.store.verify.assert_not_called()

    def test_unlisted_existing_file_is_not_read(self):
        (self.base / "private.txt").write_text("not registered")
        response = self.preview("private.txt")
        self.assertEqual(response.status_code, 404)
        self.assertNotIn("not registered", response.text)

    def test_large_file_is_refused_not_truncated(self):
        self.raw = b"x" * (MAX_PREVIEW_BYTES + 1)
        self.path.write_bytes(self.raw)
        self.set_metadata(self.raw)
        self.assertEqual(self.preview().status_code, 413)

    def test_exact_size_limit_is_supported(self):
        self.raw = b"x" * MAX_PREVIEW_BYTES
        self.path.write_bytes(self.raw)
        self.set_metadata(self.raw)
        response = self.preview()
        self.assertEqual(response.status_code, 200)
        self.assertEqual(len(response.json()["text"]), MAX_PREVIEW_BYTES)

    def test_binary_or_invalid_utf8_has_explicit_error(self):
        for raw in (b"\x00binary", b"\xffinvalid", b"a\x1bb", b"a\x7fb"):
            with self.subTest(raw=raw):
                self.path.write_bytes(raw)
                self.set_metadata(raw)
                self.assertEqual(self.preview().status_code, 415)

    def test_replaced_bytes_after_verification_are_rejected(self):
        self.path.write_bytes(b"tampered")
        response = self.preview()
        self.assertEqual(response.status_code, 409)
        self.assertNotIn("tampered", response.text)

    def test_same_size_tampering_is_rejected(self):
        self.path.write_bytes(b"x" * len(self.raw))
        self.assertEqual(self.preview().status_code, 409)

    def test_open_read_is_outside_database_transaction(self):
        original = self.store.read_file
        def read(*args):
            self.assertFalse(self.in_transaction)
            return original(*args)
        self.store.read_file = read
        self.assertEqual(self.preview().status_code, 200)

    def test_symlink_is_refused_even_when_target_hash_matches(self):
        target = self.root / "outside.py"
        target.write_bytes(self.raw)
        self.path.unlink()
        try:
            os.symlink(target, self.path)
        except OSError:
            self.skipTest("symlink privilege unavailable")
        self.assertEqual(self.preview().status_code, 409)

    def test_directory_component_symlink_is_refused(self):
        target = self.root / "outside"
        target.mkdir()
        (target / "main.py").write_bytes(self.raw)
        try:
            os.symlink(target, self.base / "link", target_is_directory=True)
        except OSError:
            self.skipTest("directory symlink privilege unavailable")
        self.set_metadata(self.raw, "link/main.py")
        self.assertEqual(self.preview("link/main.py").status_code, 409)

    def test_hardlink_is_refused(self):
        try:
            os.link(self.path, self.root / "extra-link")
        except OSError:
            self.skipTest("hardlink unavailable")
        self.assertEqual(self.preview().status_code, 409)

    def test_unicode_relative_file(self):
        (self.base / "中文.py").write_bytes(self.raw)
        self.set_metadata(self.raw, "中文.py")
        self.assertEqual(self.preview("中文.py").json()["text"], self.raw.decode())

    def test_no_write_http_methods(self):
        for method in ("POST", "PUT", "PATCH", "DELETE"):
            self.assertEqual(self.client.request(method, self.url, params={"path": "main.py"}, headers=self.headers).status_code, 405)


if __name__ == "__main__":
    unittest.main()
