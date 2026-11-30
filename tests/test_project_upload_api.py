"""Raw ZIP HTTP contract; fake publication store, no PostgreSQL/Go helper/network."""
from __future__ import annotations

import asyncio
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest

CODE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CODE / "src"))
from crawler_management.api import Credential, create_app
from crawler_management.service import ManagementError


TOKEN = "project-upload-operator-token-012345678901"
PROJECT = "fixture-project"
VALID_ZIP = b"PK\x03\x04" + b"synthetic-zip-body" * 4
ARCHIVE_SHA = hashlib.sha256(VALID_ZIP).hexdigest()
METADATA = {
    "digest": ARCHIVE_SHA,
    "file_count": 1,
    "total_bytes": 10,
    "manifest_sha256": hashlib.sha256(b"manifest").hexdigest(),
    "files": [{"path": "main.py", "size": 10, "sha256": hashlib.sha256(b"1234567890").hexdigest()}],
}


class FakeProjectStore:
    def __init__(self):
        (CODE / ".cache").mkdir(parents=True, exist_ok=True)
        self.temp = tempfile.TemporaryDirectory(dir=CODE / ".cache")
        self.root = Path(self.temp.name)
        self.upload_entries = 0
        self.publish_calls = []
        self.verify_calls = []
        self.cleanups = 0

    @contextmanager
    def upload(self, digest):
        self.upload_entries += 1
        fd, name = tempfile.mkstemp(prefix="api-upload-", suffix=".zip", dir=self.root)
        path = Path(name)
        stream = os.fdopen(fd, "wb")
        try:
            yield path, stream
        finally:
            if not stream.closed:
                stream.close()
            path.unlink(missing_ok=True)
            self.cleanups += 1

    def publish(self, archive, digest):
        raw = Path(archive).read_bytes()
        self.publish_calls.append((str(archive), digest, raw))
        if hashlib.sha256(raw).hexdigest() != digest:
            raise AssertionError("test fixture received wrong archive digest")
        return dict(METADATA)

    def verify(self, digest):
        self.verify_calls.append(digest)
        return dict(METADATA)


class FakeManagementService:
    def __init__(self, store):
        self.projects = store
        self.register_calls = []

    def register_project_version(self, actor, project_id, archive_sha256, archive_bytes, metadata):
        self.register_calls.append((actor, project_id, archive_sha256, archive_bytes, metadata))
        return {"project_id": project_id, "archive_sha256": archive_sha256,
                "project_version_id": f"{project_id}@{archive_sha256}",
                "archive_bytes": archive_bytes, "status": "MASTER_PUBLISHED", "worker_deployed": False}


class ProjectUploadAPITests(unittest.TestCase):
    def setUp(self):
        self.store = FakeProjectStore()
        self.service = FakeManagementService(self.store)
        cred = Credential("alice", "operator", hashlib.sha256(TOKEN.encode()).hexdigest())
        view = Credential("bob", "viewer", hashlib.sha256(b"viewer-token-abcdefghijklmnopqrstuvwxyz").hexdigest())
        self.app = create_app(self.service, (cred, view))
        self.auth = (b"authorization", f"Bearer {TOKEN}".encode())
        self.path = f"/api/v1/projects/{PROJECT}/versions"

    def tearDown(self):
        self.store.temp.cleanup()

    def request(self, *, method="POST", path=None, headers=(), body=b"", disconnect=False):
        all_headers = list(headers)
        if not any(k.lower() == b"authorization" for k, _ in all_headers):
            all_headers.append(self.auth)
        scope = {
            "type": "http", "asgi": {"version": "3.0", "spec_version": "2.3"},
            "http_version": "1.1", "method": method, "scheme": "http",
            "path": path or self.path, "raw_path": (path or self.path).encode(),
            "query_string": b"", "root_path": "", "headers": all_headers,
            "client": ("127.0.0.1", 12345), "server": ("127.0.0.1", 8001),
        }
        events = []
        received = False

        async def receive():
            nonlocal received
            if not received:
                received = True
                return {"type": "http.request", "body": body, "more_body": disconnect}
            if disconnect:
                return {"type": "http.disconnect"}
            return {"type": "http.request", "body": b"", "more_body": False}

        async def send(message):
            events.append(message)

        asyncio.run(self.app(scope, receive, send))
        start = next(e for e in events if e["type"] == "http.response.start")
        chunks = [e.get("body", b"") for e in events if e["type"] == "http.response.body"]
        return start["status"], json.loads(b"".join(chunks) or b"{}")

    def headers(self, raw=VALID_ZIP, *, digest=ARCHIVE_SHA, content_type=b"application/zip", length=None):
        if length is None:
            length = str(len(raw)).encode()
        return [self.auth, (b"content-type", content_type), (b"x-archive-sha256", digest.encode()), (b"content-length", length)]

    def test_valid_upload_registers_master_version_and_cleans_staging(self):
        status, body = self.request(headers=self.headers(), body=VALID_ZIP)
        self.assertEqual(status, 201)
        self.assertEqual(body["status"], "MASTER_PUBLISHED")
        self.assertFalse(body["worker_deployed"])
        self.assertEqual(len(self.store.publish_calls), 1)
        self.assertEqual(len(self.service.register_calls), 1)
        self.assertEqual(self.service.register_calls[0][3], len(VALID_ZIP))
        self.assertEqual(self.store.cleanups, 1)
        self.assertEqual(list(self.store.root.iterdir()), [])

    def test_unauthorized_and_viewer_never_enter_project_store(self):
        status, _ = self.request(headers=[(b"content-type", b"application/zip"),
            (b"content-length", str(len(VALID_ZIP)).encode()), (b"x-archive-sha256", ARCHIVE_SHA.encode()),
            (b"authorization", b"Bearer wrong-token-abcdefghijklmnopqrstuvwxyz")], body=VALID_ZIP)
        self.assertEqual(status, 401)
        viewer = (b"authorization", b"Bearer viewer-token-abcdefghijklmnopqrstuvwxyz")
        status, _ = self.request(headers=[viewer, (b"content-type", b"application/zip"),
            (b"content-length", str(len(VALID_ZIP)).encode()), (b"x-archive-sha256", ARCHIVE_SHA.encode())], body=VALID_ZIP)
        self.assertEqual(status, 403)
        self.assertEqual(self.store.upload_entries, 0)
        self.assertEqual(self.store.publish_calls, [])

    def test_wrong_digest_and_disconnect_cleanup_without_publish(self):
        status, _ = self.request(headers=self.headers(digest="0" * 64), body=VALID_ZIP)
        self.assertEqual(status, 422)
        self.assertEqual(self.store.cleanups, 1)
        status, _ = self.request(headers=self.headers(), body=VALID_ZIP[:8], disconnect=True)
        self.assertEqual(status, 400)
        self.assertEqual(self.store.cleanups, 2)
        self.assertEqual(self.store.publish_calls, [])

    def test_short_and_long_actual_body_never_publish(self):
        for raw, declared in ((VALID_ZIP[:-1], len(VALID_ZIP)), (VALID_ZIP + b"x", len(VALID_ZIP))):
            status, _ = self.request(headers=self.headers(raw=raw, length=str(declared).encode()), body=raw)
            self.assertEqual(status, 400)
        self.assertEqual(self.store.publish_calls, [])
        self.assertEqual(self.store.cleanups, 2)

    def test_missing_length_transfer_encoding_and_global_size_caps(self):
        headers = [self.auth, (b"content-type", b"application/zip"), (b"x-archive-sha256", ARCHIVE_SHA.encode())]
        status, _ = self.request(headers=headers, body=VALID_ZIP)
        self.assertEqual(status, 411)
        status, _ = self.request(headers=self.headers() + [(b"transfer-encoding", b"chunked")], body=VALID_ZIP)
        self.assertEqual(status, 400)
        status, _ = self.request(headers=self.headers(length=str(32 * 1024 * 1024 + 1).encode()), body=b"")
        self.assertEqual(status, 413)
        self.assertEqual(self.store.upload_entries, 0)

    def test_wrong_content_type_and_duplicate_lengths_rejected(self):
        status, _ = self.request(headers=self.headers(content_type=b"application/octet-stream"), body=VALID_ZIP)
        self.assertEqual(status, 415)
        status, _ = self.request(headers=self.headers() + [(b"content-length", str(len(VALID_ZIP)).encode())], body=VALID_ZIP)
        self.assertEqual(status, 400)
        self.assertEqual(self.store.upload_entries, 0)

    def test_non_upload_actual_body_limit_is_enforced(self):
        status, _ = self.request(path="/api/v1/runs", headers=[self.auth, (b"content-length", b"4097")], body=b"x" * 4097)
        self.assertEqual(status, 413)
        # Large-content routes (files, IDE, workflows) accept >4096 bytes while staying bounded at 2 MiB
        large_payload = b'{"x":"' + b"a" * 6000 + b'"}'
        status_files, _ = self.request(
            path="/api/v1/files",
            headers=[self.auth, (b"content-type", b"application/json"), (b"content-length", str(len(large_payload)).encode())],
            body=large_payload,
        )
        self.assertNotEqual(status_files, 413)
        oversize_payload = b"x" * (2 * 1024 * 1024 + 1)
        status_over, _ = self.request(
            path="/api/v1/files",
            headers=[self.auth, (b"content-length", str(len(oversize_payload)).encode())],
            body=oversize_payload,
        )
        self.assertEqual(status_over, 413)


if __name__ == "__main__":
    unittest.main(verbosity=2)
