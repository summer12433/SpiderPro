"""Unit and API boundary tests for System Settings (checkpoints, releases, capacity, certificates)."""
from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import sys
import unittest

from fastapi.testclient import TestClient

CODE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CODE / "src"))
from crawler_management.api import Credential, create_app
from crawler_management.service import ManagementService, TaskTemplate


class InMemorySettingsService(ManagementService):
    """In-memory SQL mock for system settings API boundary tests."""

    def __init__(self):
        tpl = TaskTemplate(
            template_id="crawl-tpl",
            project_version_id="real-crawl@" + "a" * 64,
            worker_ids=("linux-worker-01",),
            task={"entrypoint": {"mode": "argv", "argv": ["/usr/bin/python3", "main.py"], "workdir": "."}, "timeout_sec": 60},
        )
        super().__init__(lambda: None, (tpl,))
        self.checkpoints_by_id = {}
        self.checkpoints_by_key = {}
        self.releases_by_id = {}
        self.releases_by_key = {}
        self.stage_by_key = {}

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
            self._one = None
            self._all = []
            now = datetime.now(timezone.utc)
            if "AS schema_version" in s and "AS postgres_major" in s:
                self._one = {
                    "schema_version": 27, "postgres_major": 17,
                    "projects_count": 5, "project_versions_count": 14,
                    "deployments_count": 8, "runs_count": 49,
                    "schedules_count": 2, "runtimes_count": 3, "browsers_count": 2,
                    "alert_rules_count": 3, "alert_events_count": 3,
                    "access_policies_count": 2, "managed_files_count": 2,
                    "managed_files_bytes": 1677, "notification_channels_count": 1,
                }
            elif "FROM crawler.workers w LEFT JOIN crawler.worker_presence p" in s:
                self._all = [{"worker_id": "linux-worker-01", "status": "ACTIVE", "online": True}]
            elif "FROM crawler.worker_certificates" in s:
                self._all = [{
                    "certificate_sha256": "a" * 64, "worker_id": "linux-worker-01",
                    "not_before": now - timedelta(days=1),
                    "not_after": now + timedelta(days=365),
                    "revoked_at": None, "status": "VALID",
                }]
            elif "FROM crawler.system_checkpoints WHERE actor_id=" in s:
                row = self.svc.checkpoints_by_key.get(params)
                self._one = dict(row) if row else None
            elif "SELECT 1 FROM crawler.system_checkpoints WHERE checkpoint_id=" in s:
                self._one = {"1": 1} if params[0] in self.svc.checkpoints_by_id else None
            elif s.startswith("INSERT INTO crawler.system_checkpoints("):
                cid, ckind, sver, rref, rdays, sjson, msha, actor, key_hash, req_hash = params
                row = {
                    "checkpoint_id": cid, "checkpoint_kind": ckind, "schema_version": sver,
                    "rollback_ref": rref, "retention_days": rdays,
                    "summary_json": json.loads(sjson), "manifest_sha256": msha,
                    "created_by": actor, "created_at": now,
                }
                self.svc.checkpoints_by_id[cid] = row
                self.svc.checkpoints_by_key[(actor, key_hash)] = dict(row, request_sha256=req_hash)
                self._one = {"created_at": now}
            elif "FROM crawler.system_checkpoints ORDER BY created_at DESC" in s:
                self._all = [dict(r) for r in list(self.svc.checkpoints_by_id.values())[:params[0]]]
            elif "FROM crawler.agent_release_records WHERE actor_id=" in s:
                row = self.svc.releases_by_key.get(params)
                self._one = dict(row) if row else None
            elif "SELECT 1 FROM crawler.agent_release_records WHERE release_id=" in s:
                self._one = {"1": 1} if params[0] in self.svc.releases_by_id else None
            elif "SELECT 1 FROM crawler.workers WHERE worker_id=" in s:
                self._one = {"1": 1} if params[0] == "linux-worker-01" else None
            elif s.startswith("INSERT INTO crawler.agent_release_records("):
                rid, comp, os_name, wid, ver, bsha, rref, stage, actor, key_hash, req_hash = params
                row = {
                    "release_id": rid, "component": comp, "os": os_name,
                    "worker_id": wid, "version": ver, "binary_sha256": bsha,
                    "rollback_ref": rref, "initial_stage": stage,
                    "created_by": actor, "created_at": now,
                    "state_stage": None, "last_note": None, "last_updated_at": None,
                }
                self.svc.releases_by_id[rid] = row
                self.svc.releases_by_key[(actor, key_hash)] = {"release_id": rid, "request_sha256": req_hash}
            elif "FROM crawler.agent_release_records r" in s and "WHERE r.release_id =" in s:
                row = self.svc.releases_by_id.get(params[0])
                self._one = dict(row) if row else None
            elif "FROM crawler.agent_release_records r" in s and "ORDER BY r.created_at DESC" in s:
                self._all = [dict(r) for r in list(self.svc.releases_by_id.values())[:params[0]]]
            elif "FROM crawler.agent_release_state_events WHERE actor_id=" in s:
                row = self.svc.stage_by_key.get(params)
                self._one = dict(row) if row else None
            elif s.startswith("INSERT INTO crawler.agent_release_state_events("):
                _, rid, stage, note, actor, key_hash, req_hash = params
                r = self.svc.releases_by_id[rid]
                r["state_stage"] = stage
                r["last_note"] = note
                r["last_updated_at"] = now
                self.svc.stage_by_key[(actor, key_hash)] = {"release_id": rid, "request_sha256": req_hash}

        def fetchone(self):
            return self._one

        def fetchall(self):
            return self._all


class SystemSettingsAPITests(unittest.TestCase):
    def setUp(self):
        self.operator = "operator-sys-token-01234567890123456789"
        self.viewer = "viewer-sys-token-012345678901234567890"
        self.service = InMemorySettingsService()
        app = create_app(
            self.service,
            (
                Credential("alice", "operator", hashlib.sha256(self.operator.encode()).hexdigest()),
                Credential("bob", "viewer", hashlib.sha256(self.viewer.encode()).hexdigest()),
            ),
        )
        self.client = TestClient(app)
        self.op_headers = {"Authorization": "Bearer " + self.operator}
        self.vw_headers = {"Authorization": "Bearer " + self.viewer}

    def test_auth_and_checkpoint_and_release_lifecycle(self):
        self.assertEqual(self.client.get("/api/v1/settings").status_code, 401)
        get_res = self.client.get("/api/v1/settings", headers=self.vw_headers)
        self.assertEqual(get_res.status_code, 200)
        self.assertEqual(get_res.json()["health"]["schema_version"], 27)
        # Viewer cannot create checkpoint
        vw_cp = self.client.post(
            "/api/v1/settings/checkpoints",
            headers={**self.vw_headers, "Idempotency-Key": "vw-cp"},
            json={"checkpoint_id": "cp-1", "rollback_ref": "/deploy"},
        )
        self.assertEqual(vw_cp.status_code, 403)
        # Path traversal in rollback_ref rejected with 400
        bad_cp = self.client.post(
            "/api/v1/settings/checkpoints",
            headers={**self.op_headers, "Idempotency-Key": "bad-cp"},
            json={"checkpoint_id": "cp-bad", "rollback_ref": "../secret"},
        )
        self.assertEqual(bad_cp.status_code, 400)
        # Operator creates checkpoint + replay
        cp_payload = {
            "checkpoint_id": "backup-20261104",
            "checkpoint_kind": "BACKUP_MANIFEST",
            "rollback_ref": "/home/crawler-platform-master/deploy",
            "retention_days": 30,
        }
        cp1 = self.client.post("/api/v1/settings/checkpoints", headers={**self.op_headers, "Idempotency-Key": "cp-k1"}, json=cp_payload)
        self.assertEqual(cp1.status_code, 201, cp1.text)
        self.assertFalse(cp1.json()["replayed"])
        cp_rep = self.client.post("/api/v1/settings/checkpoints", headers={**self.op_headers, "Idempotency-Key": "cp-k1"}, json=cp_payload)
        self.assertEqual(cp_rep.status_code, 201)
        self.assertTrue(cp_rep.json()["replayed"])
        # Operator registers Agent release + stage transition
        rel_payload = {
            "release_id": "agent-211-20261103",
            "component": "worker-agent",
            "os": "linux",
            "worker_id": "linux-worker-01",
            "version": "2026.11.03",
            "binary_sha256": "6407dd49f4379d1e3abbccd57018c9069943d6f3a4777f867059d8824a3826ae",
            "rollback_ref": "/home/crawler-platform-worker/deploy/agent-increment-20261103T131100Z",
            "stage": "STAGED",
        }
        rel1 = self.client.post("/api/v1/settings/releases", headers={**self.op_headers, "Idempotency-Key": "rel-k1"}, json=rel_payload)
        self.assertEqual(rel1.status_code, 201, rel1.text)
        self.assertEqual(rel1.json()["stage"], "STAGED")
        st1 = self.client.post(
            "/api/v1/settings/releases/agent-211-20261103/stage",
            headers={**self.op_headers, "Idempotency-Key": "rel-st-1"},
            json={"stage": "ACTIVE", "note": "211 线上验收通过"},
        )
        self.assertEqual(st1.status_code, 200, st1.text)
        self.assertEqual(st1.json()["stage"], "ACTIVE")
        self.assertEqual(st1.json()["last_note"], "211 线上验收通过")


if __name__ == "__main__":
    unittest.main()
