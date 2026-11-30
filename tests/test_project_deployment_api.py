"""S5 deployment grant/receipt API boundary; fake ledger, no PG/network."""
from __future__ import annotations

import asyncio
import hashlib
import json
from pathlib import Path
import sys
import unittest
from uuid import UUID

CODE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CODE / "src"))
from crawler_management.api import Credential, create_app
from crawler_management.deployments import WorkerPrincipal


PROJECT = "demo"
DIGEST = "a" * 64
MANIFEST = "b" * 64
CERT = "c" * 64
GRANT = "00000000-0000-4000-8000-000000000001"
OPERATOR = "operator-token-012345678901234567890123"
VIEWER = "viewer-token-01234567890123456789012345"


class FakeService:
    projects = None


class FakeDeploymentLedger:
    def __init__(self):
        self.issue_calls = []
        self.get_calls = []
        self.revoke_calls = []
        self.receipt_calls = []
        self.authorize_calls = []
        self.authorize_result = True

    def issue(self, actor, worker_id, project_id, archive_sha256, key, ttl_seconds):
        self.issue_calls.append((actor, worker_id, project_id, archive_sha256, key, ttl_seconds))
        return {
            "grant_id": GRANT,
            "worker_id": worker_id,
            "project_id": project_id,
            "archive_sha256": archive_sha256,
            "expires_at": "2099-01-01T00:00:00+00:00",
            "replayed": False,
            "status": "GRANTED",
        }

    def get(self, grant_id):
        self.get_calls.append(grant_id)
        return {"grant_id": grant_id, "worker_id": "worker-01", "project_id": PROJECT,
                "archive_sha256": DIGEST, "status": "ACTIVE"}

    def revoke(self, actor, grant_id):
        self.revoke_calls.append((actor, grant_id))
        return {"grant_id": grant_id, "status": "REVOKED"}

    def record_receipt(self, worker_id, grant_id, archive_sha256, manifest_sha256, *, certificate_sha256):
        self.receipt_calls.append((worker_id, grant_id, archive_sha256, manifest_sha256, certificate_sha256))
        return {"grant_id": grant_id, "worker_id": worker_id, "archive_sha256": archive_sha256,
                "manifest_sha256": manifest_sha256, "status": "WORKER_REPORTED"}

    def authorize(self, worker_id, project_id, archive_sha256, *, certificate_sha256):
        self.authorize_calls.append((worker_id, project_id, archive_sha256, certificate_sha256))
        return self.authorize_result


def credential(token: str, actor: str, role: str) -> Credential:
    return Credential(actor, role, hashlib.sha256(token.encode()).hexdigest())


class DeploymentAPITests(unittest.TestCase):
    def setUp(self):
        self.ledger = FakeDeploymentLedger()
        self.principal = WorkerPrincipal("worker-01", CERT)
        self.authenticator = lambda request: self.principal
        self.app = create_app(
            FakeService(),
            (credential(OPERATOR, "alice", "operator"), credential(VIEWER, "bob", "viewer")),
            deployments=self.ledger,
            worker_authenticator=self.authenticator,
        )

    def request(self, method, path, *, token=None, body=None, headers=(), app=None):
        raw = b"" if body is None else json.dumps(body, separators=(",", ":")).encode()
        supplied = [(k.lower(), v) for k, v in headers]
        if raw and not any(k == b"content-type" for k, _ in supplied):
            supplied.append((b"content-type", b"application/json"))
        if raw and not any(k == b"content-length" for k, _ in supplied):
            supplied.append((b"content-length", str(len(raw)).encode()))
        if token is not None:
            supplied.append((b"authorization", f"Bearer {token}".encode()))
        events = []
        scope = {
            "type": "http", "asgi": {"version": "3.0", "spec_version": "2.3"},
            "http_version": "1.1", "method": method, "scheme": "https",
            "path": path, "raw_path": path.encode(), "query_string": b"", "root_path": "",
            "headers": supplied, "client": ("127.0.0.1", 1), "server": ("127.0.0.1", 443),
        }
        received = False

        async def receive():
            nonlocal received
            if received:
                return {"type": "http.request", "body": b"", "more_body": False}
            received = True
            return {"type": "http.request", "body": raw, "more_body": False}

        async def send(message):
            events.append(message)

        asyncio.run((app or self.app)(scope, receive, send))
        start = next(e for e in events if e["type"] == "http.response.start")
        payload = b"".join(e.get("body", b"") for e in events if e["type"] == "http.response.body")
        return start["status"], json.loads(payload or b"{}")

    def test_operator_grant_get_and_revoke(self):
        path = f"/api/v1/projects/{PROJECT}/versions/{DIGEST}/deployments"
        status, body = self.request("POST", path, token=OPERATOR,
                                    headers=[(b"idempotency-key", b"grant-1")],
                                    body={"worker_id": "worker-01", "ttl_seconds": 3600})
        self.assertEqual(status, 201)
        self.assertEqual(body["grant_id"], GRANT)
        self.assertEqual(self.ledger.issue_calls[0], ("alice", "worker-01", PROJECT, DIGEST, "grant-1", 3600))
        status, body = self.request("GET", f"/api/v1/deployments/{GRANT}", token=VIEWER)
        self.assertEqual(status, 200)
        self.assertEqual(self.ledger.get_calls, [GRANT])
        status, body = self.request("POST", f"/api/v1/deployments/{GRANT}/revoke", token=OPERATOR)
        self.assertEqual(status, 200)
        self.assertEqual(body["status"], "REVOKED")
        self.assertEqual(self.ledger.revoke_calls, [("alice", GRANT)])

    def test_viewer_cannot_issue_or_revoke(self):
        path = f"/api/v1/projects/{PROJECT}/versions/{DIGEST}/deployments"
        status, _ = self.request("POST", path, token=VIEWER,
                                 headers=[(b"idempotency-key", b"grant-v")],
                                 body={"worker_id": "worker-01", "ttl_seconds": 60})
        self.assertEqual(status, 403)
        status, _ = self.request("POST", f"/api/v1/deployments/{GRANT}/revoke", token=VIEWER)
        self.assertEqual(status, 403)
        self.assertEqual(self.ledger.issue_calls, [])
        self.assertEqual(self.ledger.revoke_calls, [])

    def test_grant_requires_key_ttl_and_forbids_extra_fields(self):
        path = f"/api/v1/projects/{PROJECT}/versions/{DIGEST}/deployments"
        status, _ = self.request("POST", path, token=OPERATOR,
                                 body={"worker_id": "worker-01", "ttl_seconds": 60})
        self.assertIn(status, (400, 422))
        status, _ = self.request("POST", path, token=OPERATOR,
                                 headers=[(b"idempotency-key", b"grant-bad")],
                                 body={"worker_id": "worker-01", "ttl_seconds": 0})
        self.assertIn(status, (400, 422))
        status, _ = self.request("POST", path, token=OPERATOR,
                                 headers=[(b"idempotency-key", b"grant-extra")],
                                 body={"worker_id": "worker-01", "ttl_seconds": 60, "project_id": "evil"})
        self.assertEqual(status, 422)
        self.assertEqual(self.ledger.issue_calls, [])

    def test_worker_receipt_binds_principal_and_certificate(self):
        path = f"/internal/v1/deployments/{GRANT}/receipt"
        status, body = self.request("POST", path, body={"archive_sha256": DIGEST, "manifest_sha256": MANIFEST})
        self.assertEqual(status, 200)
        self.assertEqual(self.ledger.receipt_calls,
                         [("worker-01", GRANT, DIGEST, MANIFEST, CERT)])
        self.assertEqual(body["status"], "WORKER_REPORTED")

    def test_receipt_requires_authenticated_worker_and_rejects_worker_in_body(self):
        path = f"/internal/v1/deployments/{GRANT}/receipt"
        status, _ = self.request("POST", path, body={"archive_sha256": DIGEST, "manifest_sha256": MANIFEST,
                                                       "worker_id": "forged"})
        self.assertEqual(status, 422)
        broken = create_app(FakeService(), (credential(OPERATOR, "alice", "operator"),), deployments=self.ledger,
                            worker_authenticator=lambda request: (_ for _ in ()).throw(RuntimeError("no mTLS")))
        status, _ = self.request("POST", path, body={"archive_sha256": DIGEST, "manifest_sha256": MANIFEST}, app=broken)
        self.assertEqual(status, 401)
        self.assertEqual(self.ledger.receipt_calls, [])

    def test_receipt_rejects_bearer_even_when_empty_and_never_calls_ledger(self):
        path = f"/internal/v1/deployments/{GRANT}/receipt"
        body = {"archive_sha256": DIGEST, "manifest_sha256": MANIFEST}
        for value in (b"Bearer " + OPERATOR.encode(), b""):
            status, _ = self.request("POST", path, headers=[(b"authorization", value)], body=body)
            self.assertIn(status, (400, 401))
        self.assertEqual(self.ledger.receipt_calls, [])

    def test_receipt_missing_worker_auth_is_rejected(self):
        def strict_auth(request):
            if request.headers.get("x-worker-id") != "worker-01":
                raise RuntimeError("verified mTLS principal missing")
            return self.principal
        app = create_app(FakeService(), (credential(OPERATOR, "alice", "operator"),),
                         deployments=self.ledger, worker_authenticator=strict_auth)
        status, _ = self.request("POST", f"/internal/v1/deployments/{GRANT}/receipt",
                                 body={"archive_sha256": DIGEST, "manifest_sha256": MANIFEST}, app=app)
        self.assertEqual(status, 401)
        self.assertEqual(self.ledger.receipt_calls, [])

    def test_receipt_plain_string_identity_is_rejected(self):
        app = create_app(FakeService(), (credential(OPERATOR, "alice", "operator"),),
                         deployments=self.ledger, worker_authenticator=lambda request: "worker-01")
        status, _ = self.request("POST", f"/internal/v1/deployments/{GRANT}/receipt",
                                 body={"archive_sha256": DIGEST, "manifest_sha256": MANIFEST}, app=app)
        self.assertEqual(status, 401)
        self.assertEqual(self.ledger.receipt_calls, [])

    def test_artifact_ledger_authorization_has_priority_over_external_true_hook(self):
        self.ledger.authorize_result = False
        external_calls = []
        app = create_app(
            FakeService(), (credential(OPERATOR, "alice", "operator"),),
            deployments=self.ledger,
            worker_authenticator=lambda request: self.principal,
            worker_artifact_authorizer=lambda *args: external_calls.append(args) or True,
        )
        status, _ = self.request("GET", f"/internal/v1/projects/{PROJECT}/versions/{DIGEST}/archive", app=app)
        self.assertEqual(status, 403)
        self.assertEqual(external_calls, [])
        self.assertEqual(self.ledger.authorize_calls,
                         [("worker-01", PROJECT, DIGEST, CERT)])

    def test_artifact_authorize_receives_exact_certificate_for_same_worker(self):
        wrong_cert = "d" * 64
        self.ledger.authorize_result = False
        app = create_app(
            FakeService(), (credential(OPERATOR, "alice", "operator"),),
            deployments=self.ledger,
            worker_authenticator=lambda request: WorkerPrincipal("worker-01", wrong_cert),
            worker_artifact_authorizer=lambda *args: True,
        )
        status, _ = self.request("GET", f"/internal/v1/projects/{PROJECT}/versions/{DIGEST}/archive", app=app)
        self.assertEqual(status, 403)
        self.assertEqual(self.ledger.authorize_calls,
                         [("worker-01", PROJECT, DIGEST, wrong_cert)])

    def test_missing_deployment_ledger_is_fail_closed(self):
        path = f"/api/v1/projects/{PROJECT}/versions/{DIGEST}/deployments"
        app = create_app(FakeService(), (credential(OPERATOR, "alice", "operator"),))
        status, _ = self.request("POST", path, token=OPERATOR,
                                 headers=[(b"idempotency-key", b"no-ledger")],
                                 body={"worker_id": "worker-01", "ttl_seconds": 60}, app=app)
        self.assertEqual(status, 503)


if __name__ == "__main__":
    unittest.main(verbosity=2)
