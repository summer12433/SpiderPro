"""API boundary tests for runtime provisioning, credential rotation, and notification retry."""
from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
from pathlib import Path
import sys
import unittest

from fastapi.testclient import TestClient

CODE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CODE / "src"))
from crawler_management.api import Credential, create_app
from crawler_management.service import ManagementService, TaskTemplate


RUNTIME = {
    "profile_id": "linux-worker-01-py310", "worker_id": "linux-worker-01", "os": "linux", "arch": "amd64",
    "python_version": "3.10", "python_path": "/usr/bin/python3", "requirements_hash": None,
    "node_version": "20.11.0", "node_path": "/usr/bin/node", "lock_hash": None,
    "max_concurrency": 4, "browser_profiles": [], "labels": ["python"],
    "profile_sha256": "a" * 64, "initial_enabled": True, "state_enabled": None,
    "created_by": "alice", "created_at": datetime.now(timezone.utc),
    "last_probe_id": None, "last_template_id": None, "last_run_id": None,
    "last_run_state": None, "last_exit_code": None, "last_failure_kind": None, "probe_count": 0, "last_probed_at": None,
}


class Revision31Service(ManagementService):
    def __init__(self):
        tpl = TaskTemplate(
            template_id="linux-py-probe",
            project_version_id="preinstalled-v1",
            worker_ids=("linux-worker-01",),
            task={"entrypoint": {"mode": "argv", "argv": ["/usr/bin/python3", "main.py"], "workdir": "."}, "timeout_sec": 30},
        )
        node = TaskTemplate(
            template_id="linux-node-probe",
            project_version_id="preinstalled-v1",
            worker_ids=("linux-worker-01",),
            task={"entrypoint": {"mode": "argv", "argv": ["/usr/bin/node", "main.js"], "workdir": "."}, "timeout_sec": 30},
        )
        super().__init__(lambda: None, (tpl, node))
        self.provisions = {}
        self.rotations = []
        self.jobs = {}
        self.delivery_id = "00000000-0000-4000-8000-000000000021"
        self.enabled = True

    @contextmanager
    def transaction(self):
        yield self._Cursor(self)

    class _Cursor:
        def __init__(self, svc):
            self.svc = svc
            self._one = None
            self._all = []

        def execute(self, sql, params=()):
            s = " ".join(sql.split())
            now = datetime.now(timezone.utc)
            self._one = None
            self._all = []
            if "FROM crawler.runtime_provision_runs" in s and "WHERE actor_id=" in s:
                row = self.svc.provisions.get(params)
                self._one = dict(row) if row else None
            elif "FROM crawler.runtime_profiles" in s:
                row = dict(RUNTIME)
                row["initial_enabled"] = self.svc.enabled
                self._one = row
            elif "FROM crawler.project_versions" in s:
                self._one = None
            elif "FROM crawler.workers w JOIN crawler.worker_presence" in s:
                self._one = {"worker_id": params[0]}
            elif "FROM crawler.commit_dispatch_admission(" in s:
                self._one = {"out_fencing_generation": 1}
            elif s.startswith("INSERT INTO crawler.runtime_provision_runs("):
                provision_id, profile_id, worker_id, kind, _lock, spec_sha, template_id, run, attempt, dispatch, generation, actor, key_hash, request_hash = params
                row = {
                    "provision_id": provision_id, "profile_id": profile_id, "worker_id": worker_id,
                    "provision_kind": kind, "spec_sha256": spec_sha, "template_id": template_id,
                    "run_id": run, "attempt_id": attempt, "dispatch_id": dispatch,
                    "fencing_generation": generation, "provisioned_at": now, "request_sha256": request_hash,
                }
                self.svc.provisions[(actor, key_hash)] = row
                self._one = {"provisioned_at": now}
            elif "FROM crawler.credential_rotations" in s and "WHERE actor_id=" in s:
                row = next((item for item in self.svc.rotations if item["actor_key"] == params), None)
                self._one = dict(row) if row else None
            elif "SELECT verifier_sha256 FROM crawler.credential_rotations" in s:
                same = [item for item in self.svc.rotations if item["subject_actor_id"] == params[0] and item["tenant_scope"] == params[1]]
                self._one = {"verifier_sha256": same[-1]["verifier_sha256"]} if same else None
            elif s.startswith("INSERT INTO crawler.credential_rotations("):
                rotation_id, subject, role, tenant, verifier, _previous, ttl, note, actor, key_hash, request_hash = params
                row = {
                    "rotation_id": rotation_id, "subject_actor_id": subject, "subject_role": role,
                    "tenant_scope": tenant, "verifier_sha256": verifier, "ttl_days": ttl, "note": note,
                    "actor_id": actor, "rotated_at": now, "request_sha256": request_hash,
                    "actor_key": (actor, key_hash),
                }
                self.svc.rotations.append(row)
                self._one = {"rotated_at": now, "expires_at": now}
            elif "FROM crawler.notification_retry_jobs" in s and "WHERE actor_id=" in s:
                row = self.svc.jobs.get(params)
                self._one = dict(row) if row else None
            elif "FROM crawler.notification_deliveries d" in s and "WHERE d.delivery_id = %s" in s:
                if str(params[0]) == self.svc.delivery_id:
                    self._one = {
                        "delivery_id": self.svc.delivery_id, "channel_id": "ops-wecom",
                        "payload_sha256": "b" * 64, "max_retries": 2, "initial_enabled": True,
                        "state_enabled": None,
                    }
            elif "FROM crawler.notification_deliveries d" in s and "NOT EXISTS" in s:
                self._one = {
                    "delivery_id": self.svc.delivery_id, "channel_id": "ops-wecom",
                    "payload_sha256": "b" * 64, "max_retries": 2, "initial_enabled": True,
                    "state_enabled": None,
                }
            elif s.startswith("INSERT INTO crawler.notification_retry_jobs("):
                retry_id, delivery_id, channel_id, attempt_no, backoff, _backoff2, status, _receipt, payload_sha, actor, key_hash, request_hash = params
                row = {
                    "retry_job_id": str(retry_id), "delivery_id": str(delivery_id), "channel_id": channel_id,
                    "gateway_status": status, "attempt_no": attempt_no,
                    "backoff_seconds": backoff, "gateway_receipt": _receipt, "payload_sha256": payload_sha,
                    "actor_id": actor, "processed_at": now, "next_retry_at": now, "request_sha256": request_hash,
                }
                self.svc.jobs[(actor, key_hash)] = row
                self._one = {"processed_at": now, "next_retry_at": now}

        def fetchone(self):
            return self._one

        def fetchall(self):
            return self._all


class Revision31APITests(unittest.TestCase):
    def setUp(self):
        self.operator = "operator-r31-token-01234567890123456789"
        self.viewer = "viewer-r31-token-0123456789012345678901"
        self.service = Revision31Service()
        app = create_app(self.service, (
            Credential("alice", "operator", hashlib.sha256(self.operator.encode()).hexdigest()),
            Credential("bob", "viewer", hashlib.sha256(self.viewer.encode()).hexdigest()),
        ))
        self.client = TestClient(app)
        self.op = {"Authorization": "Bearer " + self.operator}
        self.vw = {"Authorization": "Bearer " + self.viewer}

    def test_provision_rejects_unpinned_spec_and_dispatches_pinned_run(self):
        denied = self.client.post("/api/v1/environments/runtimes/linux-worker-01-py310/provision", headers={**self.vw, "Idempotency-Key": "vw"}, json={"provision_kind": "VENV_SYNC", "lock_spec": "requests==2.32.3"})
        self.assertEqual(denied.status_code, 403)
        bad = self.client.post("/api/v1/environments/runtimes/linux-worker-01-py310/provision", headers={**self.op, "Idempotency-Key": "bad"}, json={"provision_kind": "VENV_SYNC", "lock_spec": "requests --extra-index-url https://evil.example"})
        self.assertEqual(bad.status_code, 400)
        self.assertEqual(bad.json()["code"], "MANAGEMENT_PROVISION_SPEC_INVALID")
        ok = self.client.post("/api/v1/environments/runtimes/linux-worker-01-py310/provision", headers={**self.op, "Idempotency-Key": "ok"}, json={"provision_kind": "VENV_SYNC", "lock_spec": "requests==2.32.3\nbeautifulsoup4==4.12.3"})
        self.assertEqual(ok.status_code, 201, ok.text)
        self.assertEqual(ok.json()["template_id"], "linux-py-probe")
        self.assertTrue(ok.json()["spec_sha256"].startswith("sha256:") and len(ok.json()["spec_sha256"]) == 71)
        self.assertNotIn("requests==", ok.text.split("spec_sha256")[0])
        replay = self.client.post("/api/v1/environments/runtimes/linux-worker-01-py310/provision", headers={**self.op, "Idempotency-Key": "ok"}, json={"provision_kind": "VENV_SYNC", "lock_spec": "requests==2.32.3\nbeautifulsoup4==4.12.3"})
        self.assertTrue(replay.json()["replayed"])
        loose = self.client.post("/api/v1/environments/runtimes/linux-worker-01-py310/provision", headers={**self.op, "Idempotency-Key": "npm"}, json={"provision_kind": "NPM_CI", "lock_spec": "left-pad"})
        self.assertEqual(loose.status_code, 400)
        self.service.enabled = False
        disabled = self.client.post("/api/v1/environments/runtimes/linux-worker-01-py310/provision", headers={**self.op, "Idempotency-Key": "off"}, json={"provision_kind": "VENV_SYNC", "lock_spec": "requests==2.32.3"})
        self.assertEqual(disabled.status_code, 409)
        self.assertEqual(disabled.json()["code"], "MANAGEMENT_ENVIRONMENT_DISABLED")

    def test_credential_rotation_stores_only_sha256_and_rejects_reuse(self):
        payload = {"subject_actor_id": "ops-viewer", "subject_role": "viewer", "tenant_scope": "tenant-a", "verifier_sha256": "c" * 64, "ttl_days": 30, "note": "hash only"}
        created = self.client.post("/api/v1/access/credentials/rotate", headers={**self.op, "Idempotency-Key": "cred-1"}, json=payload)
        self.assertEqual(created.status_code, 201, created.text)
        self.assertEqual(created.json()["verifier_sha256"], "c" * 64)
        self.assertNotIn("token", created.text.lower())
        reused = self.client.post("/api/v1/access/credentials/rotate", headers={**self.op, "Idempotency-Key": "cred-2"}, json=payload)
        self.assertEqual(reused.status_code, 409)
        self.assertEqual(reused.json()["code"], "MANAGEMENT_CREDENTIAL_REUSED")
        nxt = dict(payload, verifier_sha256="d" * 64)
        rotated = self.client.post("/api/v1/access/credentials/rotate", headers={**self.op, "Idempotency-Key": "cred-3"}, json=nxt)
        self.assertEqual(rotated.status_code, 201, rotated.text)

    def test_notification_retry_uses_exponential_backoff_and_exhausts(self):
        delivered = self.client.post("/api/v1/notifications/retry-queue/process", headers={**self.op, "Idempotency-Key": "retry-1"}, json={"simulate_transient_failures": 1, "limit": 10})
        self.assertEqual(delivered.status_code, 201, delivered.text)
        self.assertEqual(delivered.json()["status"], "DELIVERED_EXTERNAL_GATEWAY")
        self.assertEqual(delivered.json()["backoff_seconds"], 2)
        self.assertEqual(delivered.json()["attempt_no"], 2)
        exhausted = self.client.post("/api/v1/notifications/retry-queue/process", headers={**self.op, "Idempotency-Key": "retry-2"}, json={"delivery_id": self.service.delivery_id, "simulate_transient_failures": 5, "limit": 10})
        self.assertEqual(exhausted.status_code, 201, exhausted.text)
        self.assertEqual(exhausted.json()["status"], "EXHAUSTED")
        self.assertEqual(exhausted.json()["attempt_no"], 3)
        self.assertEqual(exhausted.json()["backoff_seconds"], 4)


if __name__ == "__main__":
    unittest.main()
