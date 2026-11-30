"""Production service/API with a bounded fake registry/store; no live PG."""
from __future__ import annotations

from contextlib import contextmanager
from copy import deepcopy
import hashlib
from pathlib import Path
import sys
import unittest
from unittest.mock import Mock

from fastapi.testclient import TestClient

CODE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CODE / "src"))
from crawler_management.api import Credential, create_app
from crawler_management.service import ManagementError, ManagementService


class ProjectFilesTests(unittest.TestCase):
    def setUp(self):
        self.digest = "a" * 64
        self.metadata = {
            "digest": self.digest, "file_count": 2, "total_bytes": 12,
            "manifest_sha256": "b" * 64, "files": [
                {"path": "main.py", "size": 7, "sha256": "c" * 64},
                {"path": "子目录/readme.txt", "size": 5, "sha256": "d" * 64},
            ]}
        self.row = {"project_id": "demo", "archive_sha256": self.digest,
                    "project_version_id": "demo@" + self.digest, "file_count": 2,
                    "total_bytes": 12, "manifest_sha256": "b" * 64}
        self.in_transaction = False
        self.cursor = Mock()
        self.cursor.fetchone.side_effect = lambda: deepcopy(self.row)
        self.service = object.__new__(ManagementService)
        self.service.transaction = self.transaction
        self.service.projects = Mock()
        self.service.projects.verify.side_effect = self.verify
        self.token = "synthetic-viewer-token-0123456789012345"
        self.headers = {"Authorization": "Bearer " + self.token}
        credential = Credential("files-viewer", "viewer", hashlib.sha256(self.token.encode()).hexdigest())
        self.client = TestClient(create_app(self.service, (credential,)))
        self.url = "/api/v1/projects/demo/versions/" + self.digest + "/files"

    @contextmanager
    def transaction(self):
        self.assertFalse(self.in_transaction)
        self.in_transaction = True
        try:
            yield self.cursor
        finally:
            self.in_transaction = False

    def verify(self, digest):
        self.assertFalse(self.in_transaction, "filesystem rehash held PG transaction")
        self.assertEqual(digest, self.digest)
        return deepcopy(self.metadata)

    def test_anonymous_is_denied_before_storage(self):
        self.assertEqual(self.client.get(self.url).status_code, 401)
        self.service.projects.verify.assert_not_called()
        self.cursor.execute.assert_not_called()

    def test_viewer_reads_verified_relative_paths_only(self):
        response = self.client.get(self.url, headers=self.headers)
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json()["files"], self.metadata["files"])
        self.assertEqual(response.json()["project_version_id"], "demo@" + self.digest)
        self.assertNotIn('"root"', response.text)
        self.assertNotIn("content_dir", response.text)
        self.assertEqual(response.headers["cache-control"], "no-store")
        self.service.projects.verify.assert_called_once_with(self.digest)
        params = self.cursor.execute.call_args.args[1]
        self.assertEqual(params, ("demo", self.digest))

    def test_missing_registry_version_never_probes_disk(self):
        self.row = None
        response = self.client.get(self.url, headers=self.headers)
        self.assertEqual(response.status_code, 404)
        self.assertEqual(response.json()["code"], "MANAGEMENT_PROJECT_VERSION_NOT_FOUND")
        self.service.projects.verify.assert_not_called()

    def test_bad_identifiers_rejected_before_registry(self):
        for project, digest in (("bad id", self.digest), ("demo", "bad"), (None, self.digest), ("demo", None)):
            with self.subTest(project=project, digest=digest):
                with self.assertRaises(ManagementError) as caught:
                    self.service.list_project_files(project, digest)
                self.assertEqual(caught.exception.code, "MANAGEMENT_PROJECT_REQUEST_INVALID")
        self.cursor.execute.assert_not_called()

    def test_disabled_storage_reports_real_error(self):
        self.service.projects = None
        response = self.client.get(self.url, headers=self.headers)
        self.assertEqual(response.status_code, 503)
        self.assertEqual(response.json(), {"code": "MANAGEMENT_PROJECT_STORAGE_DISABLED"})

    def test_helper_and_registry_must_agree(self):
        for key, bad in (("file_count", 3), ("total_bytes", 13), ("manifest_sha256", "f" * 64)):
            with self.subTest(key=key):
                old = self.row[key]
                self.row[key] = bad
                response = self.client.get(self.url, headers=self.headers)
                self.assertEqual(response.status_code, 409)
                self.assertEqual(response.json()["code"], "MANAGEMENT_PROJECT_VERIFICATION_FAILED")
                self.row[key] = old

    def test_disk_corruption_is_not_an_empty_success(self):
        self.service.projects.verify.side_effect = ManagementError("MANAGEMENT_PROJECT_VERIFICATION_FAILED", 409)
        response = self.client.get(self.url, headers=self.headers)
        self.assertEqual(response.status_code, 409)
        self.assertNotIn("files", response.json())

    def test_malformed_helper_metadata_is_not_returned(self):
        for path in ("../secret", "/etc/passwd", "C:\\secret", "sub//file"):
            with self.subTest(path=path):
                self.metadata["files"][0]["path"] = path
                response = self.client.get(self.url, headers=self.headers)
                self.assertEqual(response.status_code, 503)
                self.assertEqual(response.json()["code"], "MANAGEMENT_PROJECT_HELPER_RESULT_INVALID")
                self.assertNotIn(path, response.text)

    def test_listing_has_no_write_methods(self):
        for method in ("POST", "PUT", "PATCH", "DELETE"):
            with self.subTest(method=method):
                self.assertEqual(self.client.request(method, self.url, headers=self.headers).status_code, 405)
        self.service.projects.verify.assert_not_called()


if __name__ == "__main__":
    unittest.main()
