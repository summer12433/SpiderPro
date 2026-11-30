"""Pending discovery guard tests: no PG, no network, no production mutation."""
from __future__ import annotations

import asyncio
import hashlib
import json
from contextlib import contextmanager
from pathlib import Path
import sys
import unittest

CODE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CODE / "src"))

from crawler_management.api import Credential, create_app
from crawler_management.deployments import DeploymentLedger, WorkerPrincipal
from crawler_management.mtls import internal_worker_only
from crawler_management.service import ManagementError


WORKER = "worker-01"
CERT = "a" * 64
GRANT = "00000000-0000-4000-8000-000000000001"
OPERATOR = "operator-token-0123456789abcdef0123456789"


class Cursor:
    def __init__(self, scripted):
        self.scripted = list(scripted)
        self.sql = []
        self.current = None

    def execute(self, sql, params=None):
        self.sql.append((sql, params))
        self.current = self.scripted.pop(0) if self.scripted else None

    def fetchone(self):
        return self.current

    def fetchall(self):
        return self.current or []


class Service:
    def __init__(self, cursor):
        self.cursor = cursor

    @contextmanager
    def transaction(self):
        yield self.cursor


class PendingLedgerGuardTests(unittest.TestCase):
    def test_wrong_certificate_fails_before_pending_query(self):
        cursor = Cursor([None])
        with self.assertRaisesRegex(ManagementError, "MANAGEMENT_WORKER_UNAVAILABLE"):
            DeploymentLedger(Service(cursor)).pending(WORKER, certificate_sha256=CERT)
        self.assertEqual(len(cursor.sql), 1)
        self.assertIn("c.certificate_sha256=%s", cursor.sql[0][0])
        self.assertNotIn("project_deployment_grants", cursor.sql[0][0])

    def test_pending_query_filters_receipt_revoke_expiry_and_orders_boundedly(self):
        cursor = Cursor([
            {"ok": 1},
            [{"grant_id": GRANT, "project_id": "demo", "archive_sha256": "b" * 64,
              "manifest_sha256": "c" * 64}],
        ])
        result = DeploymentLedger(Service(cursor)).pending(WORKER, certificate_sha256=CERT)
        sql, params = cursor.sql[1]
        self.assertIn("ON c.worker_id=g.worker_id AND c.certificate_sha256=%s", sql)
        self.assertIn("ON x.grant_id=g.grant_id", sql)
        self.assertIn("ON r.grant_id=g.grant_id", sql)
        for required in ("c.revoked_at IS NULL", "g.expires_at>clock_timestamp()",
                         "x.grant_id IS NULL", "r.grant_id IS NULL",
                         "ORDER BY g.created_at,g.grant_id", "LIMIT %s"):
            self.assertIn(required, sql)
        self.assertNotIn("USING(", sql)
        self.assertNotIn("actor_id", sql)
        self.assertEqual(params, (CERT, WORKER, 16))
        self.assertEqual(set(result), {"worker_id", "certificate_sha256", "deployments"})
        self.assertEqual(set(result["deployments"][0]),
                         {"grant_id", "project_id", "archive_sha256", "manifest_sha256"})


class PendingAPIGuardTests(unittest.TestCase):
    def setUp(self):
        self.calls = []
        self.app = create_app(type("Service", (), {"projects": None})(),
                              (Credential("operator", "operator", hashlib.sha256(OPERATOR.encode()).hexdigest()),),
                              deployments=self,
                              worker_authenticator=lambda request: WorkerPrincipal(WORKER, CERT))

    def pending(self, worker_id, *, certificate_sha256, limit=16):
        self.calls.append((worker_id, certificate_sha256, limit))
        return {"worker_id": worker_id, "certificate_sha256": certificate_sha256, "deployments": []}

    def request(self, path, *, query=b"", body=b"", headers=()):
        events = []
        scope = {"type": "http", "asgi": {"version": "3.0", "spec_version": "2.3"},
                 "http_version": "1.1", "method": "GET", "scheme": "https",
                 "path": path, "raw_path": path.encode(), "query_string": query,
                 "root_path": "", "headers": [(k.lower(), v) for k, v in headers],
                 "client": ("127.0.0.1", 1), "server": ("127.0.0.1", 443)}
        sent = False

        async def receive():
            nonlocal sent
            if sent:
                return {"type": "http.request", "body": b"", "more_body": False}
            sent = True
            return {"type": "http.request", "body": body, "more_body": False}

        async def send(message):
            events.append(message)

        asyncio.run(self.app(scope, receive, send))
        start = next(event for event in events if event["type"] == "http.response.start")
        payload = b"".join(event.get("body", b"") for event in events if event["type"] == "http.response.body")
        return start["status"], json.loads(payload or b"{}")

    def test_query_is_rejected_before_ledger_and_zero_content_length_is_allowed(self):
        status, _ = self.request("/internal/v1/deployments/pending", query=b"worker=other")
        self.assertEqual(status, 400)
        self.assertEqual(self.calls, [])
        status, body = self.request("/internal/v1/deployments/pending",
                                    headers=[(b"content-length", b"0")])
        self.assertEqual(status, 200)
        self.assertEqual(body["deployments"], [])
        self.assertEqual(self.calls, [(WORKER, CERT, 16)])
        status, _ = self.request("/internal/v1/deployments/pending",
                                 headers=[(b"content-length", b"1")], body=b"x")
        self.assertEqual(status, 400)
        self.assertEqual(len(self.calls), 1)

    def test_mtls_wrapper_rejects_query_without_reaching_application(self):
        reached = []

        async def app(scope, receive, send):
            reached.append(scope["path"])
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"ok"})

        wrapped = internal_worker_only(app)

        async def invoke(query):
            events = []
            scope = {"type": "http", "scheme": "https", "method": "GET",
                     "path": "/internal/v1/deployments/pending",
                     "raw_path": b"/internal/v1/deployments/pending",
                     "query_string": query, "headers": []}
            async def receive():
                return {"type": "http.request", "body": b"", "more_body": False}
            async def send(message):
                events.append(message)
            await wrapped(scope, receive, send)
            return next(event["status"] for event in events if event["type"] == "http.response.start")

        self.assertEqual(asyncio.run(invoke(b"limit=99")), 404)
        self.assertEqual(reached, [])


if __name__ == "__main__":
    unittest.main()
