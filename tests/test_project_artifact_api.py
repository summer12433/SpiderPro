"""Worker-only artifact response contract; fake store/service, no PG/network."""
from __future__ import annotations

import asyncio
import hashlib
import json
from pathlib import Path
import sys
import unittest

CODE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CODE / "src"))
from crawler_management.api import Credential, create_app


RAW = b"PK\x03\x04worker-archive"
DIGEST = hashlib.sha256(RAW).hexdigest()
PROJECT = "demo"


class ArtifactStore:
    def __init__(self, raw=RAW):
        self.raw = raw
        self.calls = []

    def read_archive(self, digest):
        self.calls.append(digest)
        if hashlib.sha256(self.raw).hexdigest() != digest:
            raise ValueError("tampered")
        return self.raw


class ArtifactService:
    def __init__(self, store):
        self.projects = store
        self.calls = []

    def get_project_version(self, project_id, digest):
        self.calls.append((project_id, digest))
        return {"project_id": project_id, "archive_sha256": digest,
                "archive_bytes": len(self.projects.raw), "status": "MASTER_PUBLISHED"}


class ArtifactAPITests(unittest.TestCase):
    def setUp(self):
        self.store = ArtifactStore()
        self.service = ArtifactService(self.store)
        self.worker = (b"x-worker-id", b"worker-01")
        def authorize(request):
            return request.headers.get("x-worker-id") == "worker-01" and "worker-01"
        def claim(worker_id, project_id, digest):
            return worker_id == "worker-01" and project_id == PROJECT and digest == DIGEST
        cred = Credential("alice", "operator", hashlib.sha256(b"operator-token-abcdefghijklmnopqrstuvwxyz").hexdigest())
        self.app = create_app(self.service, (cred,), worker_authenticator=authorize,
                              worker_artifact_authorizer=claim)
        self.path = f"/internal/v1/projects/{PROJECT}/versions/{DIGEST}/archive"

    def request(self, headers=(), body=b""):
        events = []
        scope = {"type": "http", "asgi": {"version": "3.0", "spec_version": "2.3"},
                 "http_version": "1.1", "method": "GET", "scheme": "https",
                 "path": self.path, "raw_path": self.path.encode(), "query_string": b"",
                 "root_path": "", "headers": list(headers), "client": ("127.0.0.1", 1),
                 "server": ("127.0.0.1", 443)}
        received = False
        async def receive():
            nonlocal received
            if received:
                return {"type": "http.request", "body": b"", "more_body": False}
            received = True
            return {"type": "http.request", "body": body, "more_body": False}
        async def send(message):
            events.append(message)
        asyncio.run(self.app(scope, receive, send))
        start = next(e for e in events if e["type"] == "http.response.start")
        payload = b"".join(e.get("body", b"") for e in events if e["type"] == "http.response.body")
        return start["status"], dict(start.get("headers", [])), payload

    def test_worker_gets_verified_archive_with_headers(self):
        status, headers, payload = self.request(headers=[self.worker])
        self.assertEqual(status, 200)
        self.assertEqual(payload, RAW)
        self.assertEqual(headers[b"content-type"], b"application/zip")
        self.assertEqual(headers[b"content-length"], str(len(RAW)).encode())
        self.assertEqual(headers[b"etag"], ('"' + DIGEST + '"').encode())
        self.assertEqual(headers[b"cache-control"], b"no-store")
        self.assertNotIn(b"authorization", headers)

    def test_bearer_or_bad_worker_cannot_read_archive(self):
        for headers in ([self.worker, (b"authorization", b"Bearer operator-token-abcdefghijklmnopqrstuvwxyz")],
                        [(b"x-worker-id", b"wrong")], []):
            status, _, payload = self.request(headers=headers)
            self.assertIn(status, (400, 401))
            self.assertNotEqual(payload, RAW)
        self.assertEqual(self.store.calls, [])

    def test_range_and_body_headers_rejected(self):
        status, _, _ = self.request(headers=[self.worker, (b"range", b"bytes=0-3")])
        self.assertEqual(status, 416)
        status, _, _ = self.request(headers=[self.worker, (b"content-length", b"1")], body=b"x")
        self.assertEqual(status, 400)
        self.assertEqual(self.store.calls, [])

    def test_registry_length_mismatch_and_unknown_digest_fail_closed(self):
        self.service.projects.raw = RAW + b"x"
        status, _, _ = self.request(headers=[self.worker])
        self.assertEqual(status, 409)
        self.assertEqual(self.store.calls, [DIGEST])
        bad = f"/internal/v1/projects/{PROJECT}/versions/{'0'*64}/archive"
        self.path = bad
        status, _, _ = self.request(headers=[self.worker])
        self.assertIn(status, (400, 401, 403, 404, 409))

    def test_claim_binds_worker_project_and_digest(self):
        # A valid authenticated worker cannot read a different project or
        # version merely by changing the URL; the claim callback must match all
        # three resource coordinates.
        self.service.projects.raw = RAW
        self.path = f"/internal/v1/projects/other/versions/{DIGEST}/archive"
        status, _, payload = self.request(headers=[self.worker])
        self.assertEqual(status, 403)
        self.assertNotEqual(payload, RAW)
        self.path = f"/internal/v1/projects/{PROJECT}/versions/{'0' * 64}/archive"
        status, _, payload = self.request(headers=[self.worker])
        self.assertEqual(status, 403)
        self.assertNotEqual(payload, RAW)

    def test_missing_claim_callback_is_disabled(self):
        def authenticate(request):
            return "worker-01"
        app = create_app(self.service, (Credential("alice", "operator", hashlib.sha256(
            b"operator-token-abcdefghijklmnopqrstuvwxyz").hexdigest()),),
            worker_authenticator=authenticate)
        old = self.app
        self.app = app
        status, _, payload = self.request(headers=[self.worker])
        self.assertEqual(status, 503)
        self.assertNotEqual(payload, RAW)
        self.app = old

    def test_claim_exception_is_service_failure_without_fs_read(self):
        def broken(worker_id, project_id, digest):
            raise RuntimeError("claim backend unavailable")
        cred = Credential("alice", "operator", hashlib.sha256(
            b"operator-token-abcdefghijklmnopqrstuvwxyz").hexdigest())
        self.app = create_app(self.service, (cred,), worker_authenticator=lambda request: "worker-01",
                              worker_artifact_authorizer=broken)
        status, _, payload = self.request(headers=[self.worker])
        self.assertEqual(status, 503)
        self.assertNotEqual(payload, RAW)
        self.assertEqual(self.store.calls, [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
