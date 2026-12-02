"""Unit and API boundary tests for Access ACL, Managed Files, and Notifications."""
from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
from pathlib import Path
import sys
import unittest
from uuid import uuid4

from fastapi.testclient import TestClient

CODE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CODE / "src"))
from crawler_management.api import Credential, create_app
from crawler_management.service import ManagementService, TaskTemplate


class InMemoryGovernanceService(ManagementService):
    """In-memory SQL mock for access, managed files, and notifications."""

    def __init__(self):
        tpl = TaskTemplate(
            template_id="crawl-tpl",
            project_version_id="real-crawl@" + "a" * 64,
            worker_ids=("linux-worker-01",),
            task={"entrypoint": {"mode": "argv", "argv": ["/usr/bin/python3", "main.py"], "workdir": "."}, "timeout_sec": 60},
        )
        super().__init__(lambda: None, (tpl,))
        self.policies_by_id = {}
        self.policies_by_key = {}
        self.files_by_id = {}
        self.files_by_key = {}
        self.channels_by_id = {}
        self.channels_by_key = {}
        self.deliveries_by_key = {}
        self.deliveries = []
        self.sample_run_id = str(uuid4())
        self.sample_alert_id = str(uuid4())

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
            if "FROM crawler.access_policies WHERE actor_id=" in s:
                row = self.svc.policies_by_key.get(params)
                self._one = dict(row) if row else None
            elif "SELECT 1 FROM crawler.access_policies WHERE policy_id=" in s:
                self._one = {"1": 1} if params[0] in self.svc.policies_by_id else None
            elif s.startswith("INSERT INTO crawler.access_policies("):
                pid, sub_actor, sub_role, rkind, rid, perm, eff, enabled, actor, key_hash, req_hash = params
                row = {
                    "policy_id": pid, "subject_actor_id": sub_actor, "subject_role": sub_role,
                    "resource_kind": rkind, "resource_id": rid, "permission": perm,
                    "effect": eff, "initial_enabled": enabled, "created_by": actor,
                    "created_at": now, "state_enabled": None,
                }
                self.svc.policies_by_id[pid] = row
                self.svc.policies_by_key[(actor, key_hash)] = {"policy_id": pid, "request_sha256": req_hash}
            elif "FROM crawler.access_policies p" in s and "WHERE p.policy_id =" in s:
                row = self.svc.policies_by_id.get(params[0])
                self._one = dict(row) if row else None
            elif "FROM crawler.access_policies p" in s and "WHERE p.subject_actor_id =" in s:
                sub_actor, sub_role, rkind, rid, perm, _ = params
                self._all = [
                    dict(r) for r in self.svc.policies_by_id.values()
                    if r["subject_actor_id"] == sub_actor and r["subject_role"] == sub_role
                    and r["resource_kind"] == rkind and r["resource_id"] in {rid, "*"}
                    and r["permission"] == perm
                ]
            elif "FROM crawler.access_policies p" in s and "ORDER BY p.created_at DESC" in s:
                self._all = [dict(r) for r in list(self.svc.policies_by_id.values())[:params[0]]]
            elif "FROM crawler.managed_files f" in s and "WHERE f.actor_id=" in s:
                row = self.svc.files_by_key.get(params)
                self._one = dict(row) if row else None
            elif "SELECT request_sha256 FROM crawler.managed_files WHERE file_id=" in s:
                row = self.svc.files_by_id.get(str(params[0]))
                self._one = {"request_sha256": row["request_sha256"]} if row else None
            elif "FROM crawler.managed_files f" in s and "WHERE f.project_id =" in s:
                self._all = [dict(r) for r in self.svc.files_by_id.values() if r["project_id"] == params[0]]
            elif s.startswith("INSERT INTO crawler.managed_files("):
                fid, ns, pid, run_id, rel, ctype, size, sha, text, ret, actor, key_hash, req_hash = params
                row = {
                    "file_id": str(fid), "namespace": ns, "project_id": pid, "run_id": run_id,
                    "relative_path": rel, "content_type": ctype, "size_bytes": size,
                    "content_sha256": sha, "content_text": text, "retention_days": ret,
                    "initial_archived": False, "created_by": actor, "created_at": now,
                    "state_archived": None, "request_sha256": req_hash,
                }
                self.svc.files_by_id[str(fid)] = row
                self.svc.files_by_key[(actor, key_hash)] = row
            elif "FROM crawler.managed_files f" in s and "WHERE f.file_id =" in s:
                row = self.svc.files_by_id.get(str(params[0]))
                self._one = dict(row) if row else None
            elif "FROM crawler.runs r LEFT JOIN crawler.run_attempts a" in s and "WHERE r.run_id =" in s:
                if str(params[0]) == self.svc.sample_run_id:
                    self._one = {
                        "run_id": self.svc.sample_run_id,
                        "project_version_id": "real-crawl@" + "a" * 64,
                        "state": "SUCCEEDED",
                        "created_at": now,
                        "finished_at": now,
                        "attempt_id": str(uuid4()),
                        "worker_id": "linux-worker-01",
                        "exit_code": 0,
                        "failure_kind": None,
                    }
            elif "SELECT 1 FROM crawler.runs WHERE run_id=" in s:
                self._one = {"1": 1} if str(params[0]) == self.svc.sample_run_id else None
            elif "FROM crawler.stream_records WHERE run_id =" in s:
                self._all = [{
                    "stream": "STDOUT", "seq": 0,
                    "data": b'CRAWL-REPORT {"ok": true, "pages_fetched": 1, "pages_total": 1}\nCRAWLED 200 https://example.com bytes=512 title=Ex\n',
                }]
            elif "FROM crawler.notification_channels WHERE actor_id=" in s:
                row = self.svc.channels_by_key.get(params)
                self._one = dict(row) if row else None
            elif "SELECT 1 FROM crawler.notification_channels WHERE channel_id=" in s:
                self._one = {"1": 1} if params[0] in self.svc.channels_by_id else None
            elif s.startswith("INSERT INTO crawler.notification_channels("):
                cid, name, kind, target, secret, tpl, retries, enabled, actor, key_hash, req_hash = params
                row = {
                    "channel_id": cid, "name": name, "channel_kind": kind,
                    "target_ref": target, "secret_ref": secret, "message_template": tpl,
                    "max_retries": retries, "initial_enabled": enabled, "created_by": actor,
                    "created_at": now, "state_enabled": None, "last_delivery_id": None,
                    "last_delivery_status": None, "last_delivered_at": None, "delivery_count": 0,
                }
                self.svc.channels_by_id[cid] = row
                self.svc.channels_by_key[(actor, key_hash)] = {"channel_id": cid, "request_sha256": req_hash}
            elif "FROM crawler.notification_channels c" in s and "WHERE c.channel_id =" in s:
                row = self.svc.channels_by_id.get(params[0])
                self._one = dict(row) if row else None
            elif "FROM crawler.notification_deliveries d JOIN crawler.notification_channels c" in s and "WHERE d.actor_id=" in s:
                row = self.svc.deliveries_by_key.get(params)
                self._one = dict(row) if row else None
            elif "FROM crawler.alert_events WHERE alert_id =" in s:
                if str(params[0]) == self.svc.sample_alert_id:
                    self._one = {
                        "alert_id": self.svc.sample_alert_id,
                        "rule_id": "leased-backlog-guard",
                        "status": "FIRING",
                        "severity": "CRITICAL",
                        "summary": "23 >= 10 -> FIRING",
                    }
            elif s.startswith("INSERT INTO crawler.notification_deliveries("):
                did, cid, aid, dkind, rendered, psha, actor, key_hash, req_hash = params
                ch = self.svc.channels_by_id[cid]
                ch["last_delivery_id"] = str(did)
                ch["last_delivery_status"] = "DELIVERED_LOCAL_SINK"
                ch["last_delivered_at"] = now
                ch["delivery_count"] += 1
                d_row = {
                    "delivery_id": str(did), "channel_id": cid, "channel_name": ch["name"],
                    "channel_kind": ch["channel_kind"], "alert_id": aid,
                    "delivery_kind": dkind, "status": "DELIVERED_LOCAL_SINK",
                    "attempts": 1, "rendered_summary": rendered, "payload_sha256": psha,
                    "actor_id": actor, "delivered_at": now,
                }
                self.svc.deliveries.insert(0, d_row)
                self.svc.deliveries_by_key[(actor, key_hash)] = dict(d_row, request_sha256=req_hash)
                self._one = {"delivered_at": now}

        def fetchone(self):
            return self._one

        def fetchall(self):
            return self._all


class AccessFilesNotificationsAPITests(unittest.TestCase):
    def setUp(self):
        self.operator = "operator-gov-token-01234567890123456789"
        self.viewer = "viewer-gov-token-012345678901234567890"
        self.service = InMemoryGovernanceService()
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

    def test_access_acl_prevents_viewer_privilege_escalation_and_evaluates_deny_first(self):
        #Principals never expose token_sha256
        res = self.client.get("/api/v1/access", headers=self.vw_headers)
        self.assertEqual(res.status_code, 200)
        self.assertNotIn("token_sha256", res.text)
        # Viewer write escalation rejected with 409
        bad = self.client.post(
            "/api/v1/access/policies",
            headers={**self.op_headers, "Idempotency-Key": "esc-1"},
            json={
                "policy_id": "bad-viewer-exec",
                "subject_actor_id": "bob",
                "subject_role": "viewer",
                "resource_kind": "project",
                "resource_id": "real-crawl",
                "permission": "execute",
                "effect": "ALLOW",
            },
        )
        self.assertEqual(bad.status_code, 409)
        self.assertEqual(bad.json()["code"], "MANAGEMENT_ACCESS_ESCALATION_FORBIDDEN")
        # Create DENY policy for bob reading secret-proj
        deny = self.client.post(
            "/api/v1/access/policies",
            headers={**self.op_headers, "Idempotency-Key": "pol-deny-1"},
            json={
                "policy_id": "deny-bob-secret",
                "subject_actor_id": "bob",
                "subject_role": "viewer",
                "resource_kind": "project",
                "resource_id": "secret-proj",
                "permission": "read",
                "effect": "DENY",
            },
        )
        self.assertEqual(deny.status_code, 201)
        chk = self.client.post(
            "/api/v1/access/check",
            headers=self.vw_headers,
            json={
                "subject_actor_id": "bob",
                "subject_role": "viewer",
                "resource_kind": "project",
                "resource_id": "secret-proj",
                "permission": "read",
            },
        )
        self.assertEqual(chk.status_code, 200)
        self.assertFalse(chk.json()["allowed"])
        self.assertEqual(chk.json()["reason"], "EXPLICIT_DENY")

    def test_managed_files_isolation_traversal_rejection_and_run_output_archival(self):
        # Path traversal rejected with 400
        for bad_path in ("../etc/passwd", "/etc/passwd", "sub\\file.txt"):
            r_bad = self.client.post(
                "/api/v1/files",
                headers={**self.op_headers, "Idempotency-Key": "bad-" + bad_path},
                json={
                    "namespace": "PROJECT_DATA",
                    "project_id": "real-crawl",
                    "relative_path": bad_path,
                    "content_text": "hello",
                },
            )
            self.assertEqual(r_bad.status_code, 400)
        # Create project data file + read verified content
        r_ok = self.client.post(
            "/api/v1/files",
            headers={**self.op_headers, "Idempotency-Key": "mf-ok-1"},
            json={
                "namespace": "PROJECT_DATA",
                "project_id": "real-crawl",
                "relative_path": "data/seeds.txt",
                "content_text": "https://example.com\n",
                "content_type": "text/plain",
                "retention_days": 30,
            },
        )
        self.assertEqual(r_ok.status_code, 201, r_ok.text)
        fid = r_ok.json()["file_id"]
        read_ok = self.client.get(f"/api/v1/files/{fid}", headers=self.vw_headers)
        self.assertEqual(read_ok.status_code, 200)
        self.assertEqual(read_ok.json()["content_text"], "https://example.com\n")
        # Archive run output from stream_records
        arch = self.client.post(
            f"/api/v1/files/runs/{self.service.sample_run_id}/archive",
            headers={**self.op_headers, "Idempotency-Key": "mf-arch-1"},
            json={"retention_days": 14},
        )
        self.assertEqual(arch.status_code, 201, arch.text)
        self.assertEqual(arch.json()["namespace"], "RUN_OUTPUT")

    def test_notifications_reject_inline_secrets_and_render_alert_delivery(self):
        # Inline secret in target_ref rejected with 400
        for bad_target in ("https://user:pass@example.com/hook", "webhook://hook?token=secret123"):
            r_bad = self.client.post(
                "/api/v1/notifications/channels",
                headers={**self.op_headers, "Idempotency-Key": "bad-ch-" + bad_target[:12]},
                json={
                    "channel_id": "bad-ch",
                    "name": "Bad Channel",
                    "channel_kind": "WEBHOOK",
                    "target_ref": bad_target,
                    "secret_ref": "secret://webhook/ops",
                },
            )
            self.assertEqual(r_bad.status_code, 400)
            self.assertEqual(r_bad.json()["code"], "MANAGEMENT_NOTIFICATION_SECRET_FORBIDDEN")
        # Valid channel + alert-bound delivery
        ch = self.client.post(
            "/api/v1/notifications/channels",
            headers={**self.op_headers, "Idempotency-Key": "ch-ok-1"},
            json={
                "channel_id": "ops-wecom",
                "name": "Ops WeCom",
                "channel_kind": "WECOM",
                "target_ref": "wecom://ops-alert-room",
                "secret_ref": "secret://wecom/ops-bot",
                "message_template": "[{severity}] {rule_id} ({status}): {summary}",
            },
        )
        self.assertEqual(ch.status_code, 201, ch.text)
        dl = self.client.post(
            "/api/v1/notifications/channels/ops-wecom/test",
            headers={**self.op_headers, "Idempotency-Key": "dl-ok-1"},
            json={"alert_id": self.service.sample_alert_id},
        )
        self.assertEqual(dl.status_code, 201, dl.text)
        self.assertEqual(dl.json()["delivery_kind"], "ALERT")
        self.assertIn("[CRITICAL] leased-backlog-guard (FIRING)", dl.json()["rendered_summary"])


if __name__ == "__main__":
    unittest.main()
