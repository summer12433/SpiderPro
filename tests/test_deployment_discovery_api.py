"""Worker deployment discovery API boundary; no PG/network required."""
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
from crawler_management.deployments import WorkerPrincipal
from crawler_management.mtls import internal_worker_only


WORKER = "worker-01"
CERT = "c" * 64
PROJECT = "demo"
DIGEST = "a" * 64
MANIFEST = "b" * 64
GRANT = "00000000-0000-4000-8000-000000000001"
OPERATOR = "operator-token-0123456789abcdef0123456789"


class FakeService:
    projects = None


class FakeLedger:
    def __init__(self):
        self.calls = []

    def pending(self, worker_id, *, certificate_sha256, limit=16):
        self.calls.append((worker_id, certificate_sha256, limit))
        return {
            "worker_id": worker_id,
            "certificate_sha256": certificate_sha256,
            "deployments": [{"grant_id": GRANT, "project_id": PROJECT,
                             "archive_sha256": DIGEST, "manifest_sha256": MANIFEST}],
        }


def credential(token: str) -> Credential:
    return Credential("operator", "operator", hashlib.sha256(token.encode()).hexdigest())


class DiscoveryAPITests(unittest.TestCase):
    def setUp(self):
        self.ledger = FakeLedger()
        self.principal = WorkerPrincipal(WORKER, CERT)
        self.app = create_app(FakeService(), (credential(OPERATOR),),
                              deployments=self.ledger,
                              worker_authenticator=lambda request: self.principal)

    def request(self, method, path, *, body=b"", headers=(), app=None):
        supplied = [(k.lower(), v) for k, v in headers]
        if body and not any(k == b"content-length" for k, _ in supplied):
            supplied.append((b"content-length", str(len(body)).encode()))
        events = []
        scope = {
            "type": "http", "asgi": {"version": "3.0", "spec_version": "2.3"},
            "http_version": "1.1", "method": method, "scheme": "https",
            "path": path, "raw_path": path.encode(), "query_string": b"",
            "root_path": "", "headers": supplied, "client": ("127.0.0.1", 1),
            "server": ("127.0.0.1", 443),
        }
        sent = False

        async def receive():
            nonlocal sent
            if sent:
                return {"type": "http.request", "body": b"", "more_body": False}
            sent = True
            return {"type": "http.request", "body": body, "more_body": False}

        async def send(message):
            events.append(message)

        asyncio.run((app or self.app)(scope, receive, send))
        start = next(e for e in events if e["type"] == "http.response.start")
        payload = b"".join(e.get("body", b"") for e in events if e["type"] == "http.response.body")
        return start["status"], json.loads(payload or b"{}")

    def test_pending_is_certificate_bound_and_minimal(self):
        status, body = self.request("GET", "/internal/v1/deployments/pending")
        self.assertEqual(status, 200)
        self.assertEqual(body["worker_id"], WORKER)
        self.assertEqual(body["certificate_sha256"], CERT)
        self.assertEqual(body["deployments"], [{"grant_id": GRANT, "project_id": PROJECT,
                                                 "archive_sha256": DIGEST, "manifest_sha256": MANIFEST}])
        self.assertEqual(set(body), {"worker_id", "certificate_sha256", "deployments"})
        self.assertEqual(self.ledger.calls, [(WORKER, CERT, 16)])

    def test_pending_rejects_bearer_and_non_worker_identity(self):
        path = "/internal/v1/deployments/pending"
        status, _ = self.request("GET", path,
                                 headers=[(b"authorization", b"Bearer " + OPERATOR.encode())])
        self.assertEqual(status, 400)
        bad = create_app(FakeService(), (credential(OPERATOR),), deployments=self.ledger,
                         worker_authenticator=lambda request: WORKER)
        status, _ = self.request("GET", path, app=bad)
        self.assertEqual(status, 401)
        self.assertEqual(self.ledger.calls, [])

    def test_pending_rejects_query_body_and_transport_headers_before_ledger(self):
        path = "/internal/v1/deployments/pending"
        for headers, body in (
                ([(b"content-encoding", b"gzip")], b""),
                ([(b"range", b"bytes=0-")], b""),
                ([(b"transfer-encoding", b"chunked")], b""),
                ([], b"forged")):
            status, _ = self.request("GET", path, headers=headers, body=body)
            self.assertIn(status, (400, 413))
        self.assertEqual(self.ledger.calls, [])

    def test_mtls_route_allows_only_exact_pending_path(self):
        calls = []

        async def app(scope, receive, send):
            calls.append((scope["method"], scope["path"]))
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"ok", "more_body": False})

        wrapped = internal_worker_only(app)

        async def invoke(path, query=b"", raw_path=None):
            events = []
            scope = {"type": "http", "scheme": "https", "method": "GET", "path": path,
                     "raw_path": raw_path if raw_path is not None else path.encode(),
                     "query_string": query, "headers": []}
            async def receive():
                return {"type": "http.request", "body": b"", "more_body": False}
            async def send(message):
                events.append(message)
            await wrapped(scope, receive, send)
            return next(e["status"] for e in events if e["type"] == "http.response.start")

        self.assertEqual(asyncio.run(invoke("/internal/v1/deployments/pending")), 200)
        self.assertEqual(asyncio.run(invoke("/internal/v1/deployments/pending", query=b"x=1")), 404)
        self.assertEqual(asyncio.run(invoke("/internal/v1/deployments/%70ending")), 404)
        self.assertEqual(calls, [("GET", "/internal/v1/deployments/pending")])


if __name__ == "__main__":
    unittest.main()
