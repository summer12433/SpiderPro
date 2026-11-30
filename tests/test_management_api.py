"""S5 management API boundary tests; fake service, no PG/Redis/network."""
from __future__ import annotations

import hashlib
import sys
from pathlib import Path
import unittest

from fastapi.testclient import TestClient

CODE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CODE / "src"))
from crawler_management.api import Credential, create_app
from crawler_management.service import ManagementError, TaskTemplate


class FakeService:
    def __init__(self):
        self.created = []
        self.cancelled = []

    def list_workers(self):
        return [{"worker_id": "linux-01", "status": "ACTIVE", "online": True}]

    def list_templates(self):
        return [{"template_id": "hello-v1", "project_version_id": "project@1", "worker_ids": ["linux-01"]}]

    def create_run(self, actor, template, worker, key):
        if template != "hello-v1" or worker != "linux-01":
            raise ManagementError("MANAGEMENT_TEMPLATE_WORKER_NOT_ALLOWED", 409)
        if not key:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        value = {"run_id": "00000000-0000-4000-8000-000000000001", "attempt_id": "00000000-0000-4000-8000-000000000002",
                 "dispatch_id": "00000000-0000-4000-8000-000000000003", "worker_id": worker,
                 "fencing_generation": 1, "replayed": bool(self.created)}
        self.created.append((actor, template, worker, key))
        return value

    def get_run(self, run_id):
        return {"run_id": run_id, "state": "LEASED"}

    def cancel_run(self, actor, run_id):
        self.cancelled.append((actor, run_id))
        return {"run_id": run_id, "status": "CANCEL_REQUESTED", "intent_id": "00000000-0000-4000-8000-000000000004"}

    def logs(self, run_id, attempt_id, stream, after, limit):
        return {"run_id": run_id, "attempt_id": attempt_id, "stream": stream,
                "records": ([{"seq": 0, "data_base64": "aGVsbG8=", "sha256": hashlib.sha256(b"hello").hexdigest()}] if after < 0 else []),
                "next_after": max(0, after)}

    def list_runs(self, limit):
        if type(limit) is not int or not 1 <= limit <= 100:
            raise ManagementError("MANAGEMENT_RUN_LIST_INVALID")
        return [{"run_id": "00000000-0000-4000-8000-000000000001", "state": "SUCCEEDED",
                 "worker_id": "linux-01", "project_version_id": "project@1"}][:limit]

    def list_project_versions(self, project_id):
        if project_id != "demo":
            raise ManagementError("MANAGEMENT_PROJECT_REQUEST_INVALID")
        return {"project_id": project_id, "versions": [
            {"archive_sha256": "a" * 64, "project_version_id": "demo@" + "a" * 64,
             "archive_bytes": 2048, "created_by": "alice"}]}

    def list_projects(self):
        return {"projects": [{"project_id": "demo", "versions": 1}]}

    def list_audit(self, limit):
        if type(limit) is not int or not 1 <= limit <= 200:
            raise ManagementError("MANAGEMENT_AUDIT_LIST_INVALID")
        return {"events": [{"action": "dispatch.outbox.admitted", "outcome": "accepted",
                            "worker_id": "linux-01"}][:limit]}


def token_credential(token: str, actor: str, role: str):
    return Credential(actor, role, hashlib.sha256(token.encode()).hexdigest())


class ManagementAPITests(unittest.TestCase):
    def setUp(self):
        self.operator = "operator-token-012345678901234567890123"
        self.viewer = "viewer-token-01234567890123456789012345"
        service = FakeService()
        self.service = service
        app = create_app(service, (token_credential(self.operator, "alice", "operator"),
                                   token_credential(self.viewer, "bob", "viewer")))
        self.client = TestClient(app)

    def test_health_is_liveness_only_and_auth_is_required(self):
        self.assertEqual(self.client.get("/healthz").status_code, 200)
        response = self.client.get("/api/v1/workers")
        self.assertEqual(response.status_code, 401)
        self.assertEqual(response.json(), {"code": "MANAGEMENT_UNAUTHENTICATED"})

    def test_duplicate_or_malformed_bearer_is_rejected(self):
        response = self.client.get("/api/v1/me", headers={"Authorization": "Basic abc"})
        self.assertEqual(response.status_code, 401)
        response = self.client.get("/api/v1/me", headers=[("authorization", f"Bearer {self.operator}"), ("authorization", f"Bearer {self.operator}")])
        self.assertEqual(response.status_code, 401)

    def test_viewer_can_read_but_cannot_create_or_cancel(self):
        headers = {"Authorization": f"Bearer {self.viewer}"}
        self.assertEqual(self.client.get("/api/v1/workers", headers=headers).status_code, 200)
        response = self.client.post("/api/v1/runs", headers={**headers, "Idempotency-Key": "once"}, json={"template_id": "hello-v1", "worker_id": "linux-01"})
        self.assertEqual(response.status_code, 403)
        response = self.client.post("/api/v1/runs/00000000-0000-4000-8000-000000000001/cancel", headers=headers)
        self.assertEqual(response.status_code, 403)
        self.assertEqual(response.json(), {"code": "MANAGEMENT_FORBIDDEN"})
        self.assertEqual(self.service.cancelled, [])

    def test_project_version_list_is_readable_and_validated(self):
        ok = self.client.get("/api/v1/projects/demo/versions",
                             headers={"Authorization": "Bearer " + self.viewer})
        self.assertEqual(ok.status_code, 200)
        self.assertEqual(ok.json()["versions"][0]["project_version_id"], "demo@" + "a" * 64)
        anon = self.client.get("/api/v1/projects/demo/versions")
        self.assertEqual(anon.status_code, 401)
        bad = self.client.get("/api/v1/projects/bad%20id/versions",
                              headers={"Authorization": "Bearer " + self.viewer})
        self.assertEqual(bad.status_code, 400)

    def test_projects_list_and_audit_limit_validated(self):
        projects = self.client.get("/api/v1/projects",
                                   headers={"Authorization": "Bearer " + self.viewer})
        self.assertEqual(projects.status_code, 200)
        self.assertEqual(projects.json()["projects"][0]["project_id"], "demo")
        audit = self.client.get("/api/v1/audit?limit=5",
                                headers={"Authorization": "Bearer " + self.viewer})
        self.assertEqual(audit.status_code, 200)
        self.assertEqual(audit.json()["events"][0]["outcome"], "accepted")
        low = self.client.get("/api/v1/audit?limit=0",
                              headers={"Authorization": "Bearer " + self.viewer})
        self.assertEqual(low.status_code, 400)
        high = self.client.get("/api/v1/audit?limit=201",
                               headers={"Authorization": "Bearer " + self.viewer})
        self.assertEqual(high.status_code, 400)
        anon = self.client.get("/api/v1/audit")
        self.assertEqual(anon.status_code, 401)

    def test_operator_create_cancel_and_log_cursor(self):
        headers = {"Authorization": f"Bearer {self.operator}", "Idempotency-Key": "once-1"}
        response = self.client.post("/api/v1/runs", headers=headers, json={"template_id": "hello-v1", "worker_id": "linux-01"})
        self.assertEqual(response.status_code, 201)
        self.assertFalse(response.json()["replayed"])
        run_id = response.json()["run_id"]
        replay = self.client.post("/api/v1/runs", headers=headers, json={"template_id": "hello-v1", "worker_id": "linux-01"})
        self.assertEqual(replay.status_code, 201)
        self.assertTrue(replay.json()["replayed"])
        response = self.client.get(f"/api/v1/runs/{run_id}", headers={"Authorization": f"Bearer {self.operator}"})
        self.assertEqual(response.status_code, 200)
        response = self.client.post(f"/api/v1/runs/{run_id}/cancel", headers={"Authorization": f"Bearer {self.operator}"})
        self.assertEqual(response.status_code, 202)
        self.assertEqual(response.json()["status"], "CANCEL_REQUESTED")
        self.assertNotIn("state", response.json())
        self.assertEqual(self.service.cancelled, [("alice", run_id)])
        response = self.client.get(f"/api/v1/runs/{run_id}/logs", headers={"Authorization": f"Bearer {self.operator}"}, params={"attempt_id": "00000000-0000-4000-8000-000000000002", "stream": "STDOUT"})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["records"][0]["seq"], 0)

    def test_cancel_requires_auth_and_safe_not_found_feedback(self):
        path = "/api/v1/runs/00000000-0000-4000-8000-000000000001/cancel"
        self.assertEqual(self.client.post(path).status_code, 401)
        self.assertEqual(self.service.cancelled, [])
        def missing(actor, run):
            raise ManagementError("MANAGEMENT_RUN_NOT_FOUND", 404)
        self.service.cancel_run = missing
        response = self.client.post(path, headers={"Authorization": "Bearer " + self.operator})
        self.assertEqual(response.status_code, 404)
        self.assertEqual(response.json(), {"code": "MANAGEMENT_RUN_NOT_FOUND"})
        self.assertNotIn(self.operator, response.text)

    def test_templates_are_readable_but_have_no_mutating_http_routes(self):
        headers = {"Authorization": "Bearer " + self.operator}
        self.assertEqual(self.client.get("/api/v1/templates").status_code, 401)
        response = self.client.get("/api/v1/templates", headers=headers)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(set(response.json()["templates"][0]), {"template_id", "project_version_id", "worker_ids"})
        for method in ("post", "put", "patch", "delete"):
            self.assertEqual(getattr(self.client, method)("/api/v1/templates", headers=headers).status_code, 405)

    def test_run_creation_requires_idempotency_key(self):
        response = self.client.post("/api/v1/runs", headers={"Authorization": "Bearer " + self.operator},
                                    json={"template_id": "hello-v1", "worker_id": "linux-01"})
        self.assertEqual(response.status_code, 422)
        self.assertEqual(response.json(), {"code": "MANAGEMENT_REQUEST_INVALID"})
        self.assertEqual(self.service.created, [])

    def test_log_page_cursor_and_invalid_query_feedback(self):
        path = "/api/v1/runs/00000000-0000-4000-8000-000000000001/logs"
        headers = {"Authorization": "Bearer " + self.viewer}
        query = {"attempt_id": "00000000-0000-4000-8000-000000000002", "stream": "STDOUT", "after": -1, "limit": 16}
        first = self.client.get(path, headers=headers, params=query)
        self.assertEqual(first.status_code, 200)
        second = self.client.get(path, headers=headers, params={**query, "after": first.json()["next_after"]})
        self.assertEqual(second.json()["records"], [])
        self.assertEqual(second.json()["next_after"], 0)
        for change in ({"after": -2}, {"limit": 17}, {"stream": "INVALID"}):
            invalid = self.client.get(path, headers=headers, params={**query, **change})
            self.assertEqual(invalid.status_code, 422)
            self.assertEqual(invalid.json(), {"code": "MANAGEMENT_REQUEST_INVALID"})

    def test_unknown_fields_and_bad_content_are_rejected(self):
        headers = {"Authorization": f"Bearer {self.operator}", "Idempotency-Key": "once-2"}
        response = self.client.post("/api/v1/runs", headers=headers, json={"template_id": "hello-v1", "worker_id": "linux-01", "secret": "no"})
        self.assertEqual(response.status_code, 422)
        response = self.client.post("/api/v1/runs", headers={**headers, "Content-Length": "999999"}, content=b"{}")
        self.assertEqual(response.status_code, 413)

    def test_runs_list_requires_auth_and_is_viewer_readable(self):
        self.assertEqual(self.client.get("/api/v1/runs").status_code, 401)
        viewer = {"Authorization": f"Bearer {self.viewer}"}
        response = self.client.get("/api/v1/runs", headers=viewer)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["runs"][0]["run_id"], "00000000-0000-4000-8000-000000000001")
        self.assertEqual(self.client.get("/api/v1/runs", headers=viewer, params={"limit": "0"}).status_code, 422)
        self.assertEqual(self.client.get("/api/v1/runs", headers=viewer, params={"limit": "101"}).status_code, 422)

    def test_ui_assets_are_served_with_self_csp(self):
        index = self.client.get("/spiderpro")
        self.assertEqual(index.status_code, 200)
        self.assertIn("text/html", index.headers["content-type"])
        self.assertIn("爬虫任务管理系统", index.text)
        self.assertIn('class="sidebar"', index.text)
        self.assertIn('data-page="dashboard"', index.text)
        self.assertNotIn("只读查看器", index.text)
        self.assertEqual(index.text.count('id="versions"'), 1)
        self.assertIn('id="cancel-run"', index.text)
        self.assertIn('id="template-note"', index.text)
        js = self.client.get("/spiderpro/app.js")
        self.assertEqual(js.status_code, 200)
        csp = js.headers["content-security-policy"]
        self.assertIn("script-src 'self'", csp)
        css = self.client.get("/spiderpro/app.css")
        self.assertEqual(css.status_code, 200)
        self.assertIn("text/css", css.headers["content-type"])
        for response in (index, js, css):
            self.assertIn("script-src 'self'", response.headers["content-security-policy"])
            self.assertNotIn("unsafe-inline", response.headers["content-security-policy"])
            self.assertEqual(response.headers["cache-control"], "no-store")
        api = self.client.get("/healthz")
        self.assertEqual(api.headers["content-security-policy"], "default-src 'none'; frame-ancestors 'none'")

    def test_http_run_cannot_inject_trusted_template_env(self):
        response = self.client.post("/api/v1/runs", headers={
            "Authorization": f"Bearer {self.operator}", "Idempotency-Key": "env-denied"},
            json={"template_id": "hello-v1", "worker_id": "linux-01",
                  "env": {"PYTHONPATH": "caller-controlled"}})
        self.assertEqual(response.status_code, 422)
        self.assertEqual(self.service.created, [])


class ManagementTemplateTests(unittest.TestCase):
    def test_server_installed_template_environment_is_bounded(self):
        task = {"entrypoint": {"mode": "argv", "argv": ["python", "main.py"], "workdir": "."}, "timeout_sec": 10}
        template = TaskTemplate("hello-v1", "project@1", ("linux-01",),
                                dict(task, env={"PYTHONDONTWRITEBYTECODE": "1"}))
        self.assertEqual(template.task["env"], {"PYTHONDONTWRITEBYTECODE": "1"})
        for invalid in (None, [], {"": "x"}, {"A=B": "x"}, {"A": "x\x00"},
                        {"A": 7}, {"A": "x" * 32769}, {str(i): "x" for i in range(257)}):
            with self.subTest(invalid_type=type(invalid).__name__), self.assertRaises(ManagementError):
                TaskTemplate("bad", "project@1", ("linux-01",), dict(task, env=invalid))

    def test_templates_require_allowlisted_argv_and_worker(self):
        with self.assertRaises(ManagementError):
            TaskTemplate("hello-v1", "project@1", ("linux-01",), {"entrypoint": {"mode": "shell"}})
        template = TaskTemplate("hello-v1", "project@1", ("linux-01",), {"entrypoint": {"mode": "argv", "argv": ["python", "main.py"], "workdir": "."}, "timeout_sec": 10})
        self.assertEqual(template.worker_ids, ("linux-01",))
        with self.assertRaises(ManagementError):
            TaskTemplate("bad", "project@1", ("linux-01",), {"entrypoint": {"mode": "argv", "argv": ["python"]}})

    def test_templates_require_a_worker_resolvable_workdir(self):
        # A task without a bounded cwd can never reach TaskAccepted: the Worker
        # rejects the Offer, so the run would sit in LEASED with no terminal.
        for invalid in (None, "", "..", "../outside", "sub/../..", 7,
                        "a" + chr(0) + "b", ["."], "x" * 4097):
            with self.subTest(workdir=repr(invalid)[:32]), self.assertRaises(ManagementError) as caught:
                TaskTemplate("bad", "project@1", ("linux-01",), {
                    "entrypoint": {"mode": "argv", "argv": ["/usr/bin/python3", "main.py"], "workdir": invalid},
                    "timeout_sec": 10})
            self.assertEqual(str(caught.exception), "MANAGEMENT_TEMPLATE_WORKDIR_REQUIRED")
        for valid in (".", "sub dir", "/srv/crawler/work", "." + "/" + "inner", "C:\\crawler"):
            template = TaskTemplate("ok", "project@1", ("linux-01",), {
                "entrypoint": {"mode": "argv", "argv": ["/usr/bin/python3", "main.py"], "workdir": valid},
                "timeout_sec": 10})
            self.assertEqual(template.task["entrypoint"]["workdir"], valid)


if __name__ == "__main__":
    unittest.main(verbosity=2)
