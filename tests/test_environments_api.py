"""Unit and API boundary tests for Runtime & Browser environment management."""
from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient

CODE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CODE / "src"))
from crawler_management.api import Credential, create_app
from crawler_management.service import ManagementService, TaskTemplate, _NODE_ENV_DISCOVERY_SCRIPT


class InMemoryEnvironmentLedgerService(ManagementService):
    """Exercises create_app + ManagementService environment methods against an in-memory SQL mock."""

    def __init__(self):
        tpl_py = TaskTemplate(
            template_id="linux-py-probe",
            project_version_id="preinstalled-v1",
            worker_ids=("linux-211",),
            task={"entrypoint": {"mode": "argv", "argv": ["/usr/bin/python3", "main.py"], "workdir": "."}, "timeout_sec": 30},
        )
        tpl_other = TaskTemplate(
            template_id="linux-other-probe",
            project_version_id="preinstalled-v1",
            worker_ids=("linux-211",),
            task={"entrypoint": {"mode": "argv", "argv": ["/opt/custom/python", "main.py"], "workdir": "."}, "timeout_sec": 30},
        )
        super().__init__(lambda: None, (tpl_py, tpl_other))
        self.browsers_by_id = {}
        self.browsers_by_key = {}
        self.runtimes_by_id = {}
        self.runtimes_by_key = {}
        self.state_by_key = {}
        self.probes_by_key = {}
        self.probes_by_rt = {}
        self.audit_by_id = {}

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
            if "FROM crawler.browser_profiles WHERE actor_id=" in s:
                row = self.svc.browsers_by_key.get(params)
                self._one = dict(row) if row else None
            elif "SELECT 1 FROM crawler.browser_profiles WHERE browser_id=" in s:
                self._one = {"1": 1} if params[0] in self.svc.browsers_by_id else None
            elif "SELECT 1 FROM crawler.workers WHERE worker_id=" in s:
                self._one = {"1": 1} if params[0] in {"linux-211", "windows-103"} else None
            elif s.startswith("INSERT INTO crawler.browser_profiles("):
                (
                    bid, wid, platform, kind, protocol, binary_path, version,
                    driver_path, driver_version, headful, labels_json, prof_json,
                    prof_sha, actor, key_hash, req_hash,
                ) = params
                now = datetime.now(timezone.utc)
                row = {
                    "browser_id": bid, "worker_id": wid, "platform": platform,
                    "kind": kind, "protocol": protocol, "binary_path": binary_path,
                    "version": version, "driver_path": driver_path,
                    "driver_version": driver_version, "headful": headful,
                    "labels": json.loads(labels_json), "profile_json": json.loads(prof_json),
                    "profile_sha256": prof_sha, "actor_id": actor, "created_at": now,
                }
                self.svc.browsers_by_id[bid] = row
                self.svc.browsers_by_key[(actor, key_hash)] = dict(row, request_sha256=req_hash)
                self._one = dict(row)
            elif s.startswith("INSERT INTO crawler.environment_audit("):
                ev_id, actor, action, pid, wid, probe_id, run_id, disp_id = params
                self.svc.audit_by_id.setdefault(pid, []).insert(0, {
                    "event_id": str(ev_id), "actor_id": actor, "action": action,
                    "profile_id": pid, "worker_id": wid,
                    "probe_id": str(probe_id) if probe_id else None,
                    "run_id": str(run_id) if run_id else None,
                    "dispatch_id": str(disp_id) if disp_id else None,
                    "occurred_at": datetime.now(timezone.utc).isoformat(),
                })
            elif "FROM crawler.runtime_profiles WHERE actor_id=" in s:
                row = self.svc.runtimes_by_key.get(params)
                self._one = dict(row) if row else None
            elif "SELECT 1 FROM crawler.runtime_profiles WHERE profile_id=" in s:
                self._one = {"1": 1} if params[0] in self.svc.runtimes_by_id else None
            elif "FROM crawler.browser_profiles WHERE browser_id = ANY(" in s:
                ids = params[0]
                self._all = [dict(self.svc.browsers_by_id[i]) for i in ids if i in self.svc.browsers_by_id]
            elif s.startswith("INSERT INTO crawler.runtime_profiles("):
                (
                    pid, wid, os_name, arch, py_ver, py_path, req_hash,
                    nd_ver, nd_path, lk_hash, max_conc, browsers_json, labels_json,
                    prof_json, prof_sha, enabled, actor, key_hash, request_hash,
                ) = params
                now = datetime.now(timezone.utc)
                row = {
                    "profile_id": pid, "worker_id": wid, "os": os_name, "arch": arch,
                    "python_version": py_ver, "python_path": py_path, "requirements_hash": req_hash,
                    "node_version": nd_ver, "node_path": nd_path, "lock_hash": lk_hash,
                    "max_concurrency": max_conc, "browser_profiles": json.loads(browsers_json),
                    "labels": json.loads(labels_json), "profile_sha256": prof_sha,
                    "initial_enabled": enabled, "created_by": actor, "created_at": now,
                    "state_enabled": None, "last_probe_id": None, "last_template_id": None,
                    "last_run_id": None, "last_probed_at": None, "last_run_state": None,
                    "last_exit_code": None, "last_failure_kind": None, "probe_count": 0,
                }
                self.svc.runtimes_by_id[pid] = row
                self.svc.runtimes_by_key[(actor, key_hash)] = {"profile_id": pid, "request_sha256": request_hash}
            elif "FROM crawler.runtime_profiles r" in s and "WHERE r.profile_id =" in s:
                row = self.svc.runtimes_by_id.get(params[0])
                self._one = dict(row) if row else None
            elif "FROM crawler.runtime_profiles r" in s and "ORDER BY r.created_at DESC" in s:
                self._all = [dict(r) for r in list(self.svc.runtimes_by_id.values())[:params[0]]]
            elif "FROM crawler.browser_profiles ORDER BY created_at DESC" in s:
                self._all = [dict(b) for b in list(self.svc.browsers_by_id.values())[:params[0]]]
            elif "FROM crawler.runtime_profile_state_events WHERE actor_id=" in s:
                row = self.svc.state_by_key.get(params)
                self._one = dict(row) if row else None
            elif s.startswith("INSERT INTO crawler.runtime_profile_state_events("):
                _, pid, enabled, actor, key_hash, req_hash = params
                self.svc.runtimes_by_id[pid]["state_enabled"] = enabled
                self.svc.state_by_key[(actor, key_hash)] = {"profile_id": pid, "request_sha256": req_hash}
            elif "FROM crawler.runtime_profile_probes WHERE actor_id=" in s:
                row = self.svc.probes_by_key.get(params)
                self._one = dict(row) if row else None
            elif "FROM crawler.project_versions WHERE project_version_id=" in s:
                self._one = None
            elif "FROM crawler.workers w JOIN crawler.worker_presence p" in s:
                self._one = {"worker_id": params[0]} if params[0] in {"linux-211", "windows-103"} else None
            elif "FROM crawler.commit_dispatch_admission(" in s:
                self._one = {"out_fencing_generation": 1}
            elif s.startswith("INSERT INTO crawler.runtime_profile_probes("):
                probe_id, pid, wid, tpl_id, run, attempt, dispatch, gen, actor, key_hash, req_hash = params
                now = datetime.now(timezone.utc)
                rt = self.svc.runtimes_by_id[pid]
                rt["last_probe_id"] = str(probe_id)
                rt["last_template_id"] = tpl_id
                rt["last_run_id"] = run
                rt["last_probed_at"] = now
                rt["last_run_state"] = "SUCCEEDED"
                rt["last_exit_code"] = 0
                rt["probe_count"] += 1
                probe_row = {
                    "probe_id": str(probe_id), "profile_id": pid, "worker_id": wid,
                    "template_id": tpl_id, "run_id": run, "attempt_id": attempt,
                    "dispatch_id": dispatch, "fencing_generation": gen,
                    "actor_id": actor, "probed_at": now, "run_state": "SUCCEEDED",
                    "exit_code": 0, "failure_kind": None,
                }
                self.svc.probes_by_rt.setdefault(pid, []).insert(0, probe_row)
                stored = {k: probe_row[k] for k in (
                    "probe_id", "profile_id", "worker_id", "template_id", "run_id",
                    "attempt_id", "dispatch_id", "fencing_generation", "probed_at",
                )}
                stored["request_sha256"] = req_hash
                self.svc.probes_by_key[(actor, key_hash)] = stored
                self._one = {"probed_at": now}
            elif "FROM crawler.runtime_profile_probes p" in s:
                self._all = list(self.svc.probes_by_rt.get(params[0], []))
            elif "FROM crawler.environment_audit" in s:
                self._all = list(self.svc.audit_by_id.get(params[0], []))

        def fetchone(self):
            return self._one

        def fetchall(self):
            return self._all


class EnvironmentAPITests(unittest.TestCase):
    def setUp(self):
        self.operator = "operator-env-token-01234567890123456789"
        self.viewer = "viewer-env-token-012345678901234567890"
        self.service = InMemoryEnvironmentLedgerService()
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

    def test_auth_and_role_boundaries(self):
        self.assertEqual(self.client.get("/api/v1/environments").status_code, 401)
        self.assertEqual(self.client.get("/api/v1/environments", headers=self.vw_headers).status_code, 200)
        res = self.client.post(
            "/api/v1/environments/browsers",
            headers={**self.vw_headers, "Idempotency-Key": "k1"},
            json={
                "browser_id": "b1", "worker_id": "linux-211", "platform": "linux",
                "kind": "chromium", "protocol": "cdp", "binary_path": "/usr/bin/chromium",
                "version": "130.0", "headful": False, "labels": ["headless"],
            },
        )
        self.assertEqual(res.status_code, 403)
        self.assertEqual(res.json(), {"code": "MANAGEMENT_FORBIDDEN"})

    def test_browser_contract_enforces_windows_headful_interactive_and_webdriver_fields(self):
        # Windows headful without 'interactive' label -> 400 MANAGEMENT_ENVIRONMENT_BROWSER_INVALID
        bad_win = self.client.post(
            "/api/v1/environments/browsers",
            headers={**self.op_headers, "Idempotency-Key": "win-bad"},
            json={
                "browser_id": "win-chrome", "worker_id": "windows-103", "platform": "windows",
                "kind": "chrome", "protocol": "cdp", "binary_path": "C:/Chrome/chrome.exe",
                "version": "130.0", "headful": True, "labels": ["desktop"],
            },
        )
        self.assertEqual(bad_win.status_code, 400)
        self.assertEqual(bad_win.json()["code"], "MANAGEMENT_ENVIRONMENT_BROWSER_INVALID")
        # Windows headful with 'interactive' label -> 201
        ok_win = self.client.post(
            "/api/v1/environments/browsers",
            headers={**self.op_headers, "Idempotency-Key": "win-ok"},
            json={
                "browser_id": "win-chrome", "worker_id": "windows-103", "platform": "windows",
                "kind": "chrome", "protocol": "cdp", "binary_path": "C:/Chrome/chrome.exe",
                "version": "130.0", "headful": True, "labels": ["interactive"],
            },
        )
        self.assertEqual(ok_win.status_code, 201, ok_win.text)
        # Webdriver without driver_path / driver_version -> 400
        bad_wd = self.client.post(
            "/api/v1/environments/browsers",
            headers={**self.op_headers, "Idempotency-Key": "wd-bad"},
            json={
                "browser_id": "linux-wd", "worker_id": "linux-211", "platform": "linux",
                "kind": "chromium", "protocol": "webdriver", "binary_path": "/usr/bin/chromium",
                "version": "130.0", "headful": False, "labels": ["headless"],
            },
        )
        self.assertEqual(bad_wd.status_code, 400)

    def test_runtime_binding_state_and_worker_probe_lifecycle(self):
        # Register Linux browser
        b_res = self.client.post(
            "/api/v1/environments/browsers",
            headers={**self.op_headers, "Idempotency-Key": "br-linux-1"},
            json={
                "browser_id": "linux-chromium", "worker_id": "linux-211", "platform": "linux",
                "kind": "chromium", "protocol": "cdp", "binary_path": "/usr/bin/chromium",
                "version": "130.0", "headful": False, "labels": ["headless"],
            },
        )
        self.assertEqual(b_res.status_code, 201)
        # Missing browser -> 404
        missing_br = self.client.post(
            "/api/v1/environments/runtimes",
            headers={**self.op_headers, "Idempotency-Key": "rt-missing-br"},
            json={
                "profile_id": "rt-bad", "worker_id": "linux-211", "os": "linux", "arch": "amd64",
                "python": {"version": "3.10", "path": "/usr/bin/python3"},
                "browser_profiles": ["no-such-browser"], "max_concurrency": 4, "labels": ["python"],
            },
        )
        self.assertEqual(missing_br.status_code, 404)
        self.assertEqual(missing_br.json()["code"], "MANAGEMENT_ENVIRONMENT_BROWSER_NOT_FOUND")
        # Platform mismatch (Windows OS runtime with Linux browser on same worker) -> 409
        mismatch_os = self.client.post(
            "/api/v1/environments/runtimes",
            headers={**self.op_headers, "Idempotency-Key": "rt-mismatch-os"},
            json={
                "profile_id": "rt-os-bad", "worker_id": "linux-211", "os": "windows", "arch": "amd64",
                "python": {"version": "3.10", "path": "/usr/bin/python3"},
                "browser_profiles": ["linux-chromium"], "max_concurrency": 4, "labels": ["python"],
            },
        )
        self.assertEqual(mismatch_os.status_code, 409)
        self.assertEqual(mismatch_os.json()["code"], "MANAGEMENT_ENVIRONMENT_PLATFORM_MISMATCH")
        # Valid Linux runtime -> 201 + replay
        rt_payload = {
            "profile_id": "linux-211-py310", "worker_id": "linux-211", "os": "linux", "arch": "amd64",
            "python": {"version": "3.10.12", "path": "/usr/bin/python3", "requirements_hash": "sha256:" + "a" * 64},
            "browser_profiles": ["linux-chromium"], "max_concurrency": 4, "labels": ["python", "headless"],
        }
        rt1 = self.client.post("/api/v1/environments/runtimes", headers={**self.op_headers, "Idempotency-Key": "rt-ok-1"}, json=rt_payload)
        self.assertEqual(rt1.status_code, 201, rt1.text)
        self.assertFalse(rt1.json()["replayed"])
        rt_rep = self.client.post("/api/v1/environments/runtimes", headers={**self.op_headers, "Idempotency-Key": "rt-ok-1"}, json=rt_payload)
        self.assertEqual(rt_rep.status_code, 201)
        self.assertTrue(rt_rep.json()["replayed"])
        # Disable runtime -> probe rejected with 409 MANAGEMENT_ENVIRONMENT_DISABLED
        dis = self.client.post(
            "/api/v1/environments/runtimes/linux-211-py310/state",
            headers={**self.op_headers, "Idempotency-Key": "rt-state-dis"},
            json={"enabled": False},
        )
        self.assertEqual(dis.status_code, 200)
        self.assertEqual(dis.json()["status"], "DISABLED")
        pr_dis = self.client.post(
            "/api/v1/environments/runtimes/linux-211-py310/probe",
            headers={**self.op_headers, "Idempotency-Key": "rt-probe-dis"},
            json={},
        )
        self.assertEqual(pr_dis.status_code, 409)
        self.assertEqual(pr_dis.json()["code"], "MANAGEMENT_ENVIRONMENT_DISABLED")
        # Re-enable runtime -> probe with mismatched template rejected with 409
        en = self.client.post(
            "/api/v1/environments/runtimes/linux-211-py310/state",
            headers={**self.op_headers, "Idempotency-Key": "rt-state-en"},
            json={"enabled": True},
        )
        self.assertEqual(en.status_code, 200)
        pr_mismatch = self.client.post(
            "/api/v1/environments/runtimes/linux-211-py310/probe",
            headers={**self.op_headers, "Idempotency-Key": "rt-probe-bad-tpl"},
            json={"template_id": "linux-other-probe"},
        )
        self.assertEqual(pr_mismatch.status_code, 409)
        self.assertEqual(pr_mismatch.json()["code"], "MANAGEMENT_ENVIRONMENT_ENTRYPOINT_MISMATCH")
        # Probe with auto-matched template -> 201
        pr_ok = self.client.post(
            "/api/v1/environments/runtimes/linux-211-py310/probe",
            headers={**self.op_headers, "Idempotency-Key": "rt-probe-ok"},
            json={},
        )
        self.assertEqual(pr_ok.status_code, 201, pr_ok.text)
        self.assertEqual(pr_ok.json()["template_id"], "linux-py-probe")
        self.assertIsNotNone(pr_ok.json()["run_id"])
        # Detail endpoint returns bound browser, probe history, and audit
        detail = self.client.get("/api/v1/environments/runtimes/linux-211-py310", headers=self.vw_headers)
        self.assertEqual(detail.status_code, 200)
        self.assertEqual(len(detail.json()["browsers"]), 1)
        self.assertEqual(len(detail.json()["probes"]), 1)
        self.assertGreaterEqual(len(detail.json()["audit"]), 4)

    def test_runtime_probe_falls_back_to_direct_interpreter_when_no_deployed_template(self):
        tpl_retired = TaskTemplate(
            template_id="retired-static-207",
            project_version_id="old-proj@" + "b" * 64,
            worker_ids=("windows-103",),
            task={"entrypoint": {"mode": "argv", "argv": ["C:/Python313/python.exe", "main.py"], "workdir": "."}, "timeout_sec": 30},
        )
        self.service.templates["retired-static-207"] = tpl_retired
        rt_res = self.client.post(
            "/api/v1/environments/runtimes",
            headers={**self.op_headers, "Idempotency-Key": "rt-win-direct"},
            json={
                "profile_id": "win-103-py313",
                "worker_id": "windows-103",
                "os": "windows",
                "arch": "amd64",
                "python": {"version": "3.13.14", "path": "C:/Python313/python.exe"},
                "max_concurrency": 2,
                "labels": ["python"],
            },
        )
        self.assertEqual(rt_res.status_code, 201, rt_res.text)
        probe_res = self.client.post(
            "/api/v1/environments/runtimes/win-103-py313/probe",
            headers={**self.op_headers, "Idempotency-Key": "rt-win-probe-1"},
            json={},
        )
        self.assertEqual(probe_res.status_code, 201, probe_res.text)
        body = probe_res.json()
        self.assertEqual(body["probe_mode"], "DIRECT_INTERPRETER")
        self.assertEqual(body["template_id"], "builtin:python-probe")
        self.assertEqual(body["verified_version"], "3.13.14")

    def test_runtime_protection_and_safe_uninstall_root_resolution(self):
        import sys
        is_prot_usr, _ = self.service._evaluate_runtime_protection("worker-a", "/usr/bin/python3", None, 0)
        self.assertTrue(is_prot_usr)
        is_prot_busy, _ = self.service._evaluate_runtime_protection("worker-a", "/opt/python/3.12/bin/python3", None, 2)
        self.assertTrue(is_prot_busy)
        is_prot_self, _ = self.service._evaluate_runtime_protection("local", sys.executable, None, 0)
        self.assertTrue(is_prot_self)
        is_prot_venv, _ = self.service._evaluate_runtime_protection("worker-a", "/root/miniconda3/envs/venv/bin/python", None, 0)
        self.assertFalse(is_prot_venv)

        self.assertEqual(
            self.service._resolve_safe_uninstall_root("/root/miniconda3/envs/venv/bin/python"),
            "/root/miniconda3/envs/venv",
        )
        self.assertEqual(
            self.service._resolve_safe_uninstall_root("/opt/crawler-envs/demo-env/bin/python"),
            "/opt/crawler-envs/demo-env",
        )
        self.assertEqual(
            self.service._resolve_safe_uninstall_root("/root/.nvm/versions/node/v18.20.7/bin/node"),
            "/root/.nvm/versions/node/v18.20.7",
        )
        # Base miniconda3 must NOT be rmtree'd while a child envs/venv is still active
        self.assertIsNone(
            self.service._resolve_safe_uninstall_root(
                "/root/miniconda3/bin/python",
                ["/root/miniconda3/envs/venv/bin/python"],
            )
        )
        self.assertIsNone(self.service._resolve_safe_uninstall_root("/usr/bin/python3"))

        # Protected environment (/usr/bin/python3) refuses uninstall with 409 MANAGEMENT_ENVIRONMENT_PROTECTED
        from crawler_management.service import ManagementError
        with self.assertRaises(ManagementError) as ctx_prot:
            self.service._execute_true_runtime_uninstall(
                "alice",
                profile_id="sys-py",
                worker_id="linux-211",
                python_path="/usr/bin/python3",
                python_version="3.10.12",
                key="k-prot-del-1",
            )
        self.assertEqual(ctx_prot.exception.code, "MANAGEMENT_ENVIRONMENT_PROTECTED")
        self.assertEqual(ctx_prot.exception.status, 409)

        # Local master node refuses deletion with 409 MANAGEMENT_WORKER_MASTER_PROTECTED
        with self.assertRaises(ManagementError) as ctx_m:
            self.service.delete_worker_node("alice", "local", key="k-del-master-1")
        self.assertEqual(ctx_m.exception.code, "MANAGEMENT_WORKER_MASTER_PROTECTED")
        self.assertEqual(ctx_m.exception.status, 409)

    def test_uninstall_only_records_exclusion_after_real_managed_deletion(self):
        probe_ns = {"__name__": "__env_delete_probe__"}
        exec(_NODE_ENV_DISCOVERY_SCRIPT, probe_ns)
        uninstall = probe_ns["uninstall_isolated_dir"]
        with tempfile.TemporaryDirectory() as temp_dir:
            temp_root = Path(temp_dir)
            external = temp_root / "external-env"
            (external / "bin").mkdir(parents=True)
            (external / "bin" / "python").write_text("external", encoding="utf-8")
            ledger = temp_root / ".spiderpro-excluded-runtimes.json"
            with patch.dict(os.environ, {"TEMP": temp_dir}):
                rejected = uninstall(str(external))
            self.assertFalse(rejected["removed"])
            self.assertEqual(rejected["reason"], "RUNTIME_PATH_NOT_MANAGED")
            self.assertTrue(external.exists())
            self.assertFalse(ledger.exists())

            managed = temp_root / "data" / "envs" / "throwaway"
            (managed / "bin").mkdir(parents=True)
            (managed / "bin" / "python").write_text("managed", encoding="utf-8")
            with patch.dict(os.environ, {"TEMP": temp_dir}):
                removed = uninstall(str(managed))
            self.assertTrue(removed["removed"])
            self.assertFalse(managed.exists())
            self.assertIn(str(managed), json.loads(ledger.read_text(encoding="utf-8")))

            conda_env = temp_root / "miniconda3" / "envs" / "throwaway-conda"
            (conda_env / "bin").mkdir(parents=True)
            (conda_env / "bin" / "python").write_text("conda", encoding="utf-8")
            with patch.dict(os.environ, {"TEMP": temp_dir}):
                conda_removed = uninstall(str(conda_env))
            self.assertTrue(conda_removed["removed"])
            self.assertFalse(conda_env.exists())
            self.assertIn(str(conda_env), json.loads(ledger.read_text(encoding="utf-8")))

    def test_remote_probe_bootstrap_prefers_registered_linux_system_python(self):
        original = self.service.list_environments
        self.service.list_environments = lambda limit=50: {"runtimes": [
            {"worker_id": "linux-207", "enabled": True, "python_path": "/root/miniconda3/bin/python", "labels": ["miniconda"]},
            {"worker_id": "linux-207", "enabled": True, "python_path": "/usr/bin/python3", "labels": ["system"]},
        ]}
        try:
            self.assertEqual(self.service._resolve_worker_bootstrap_python("linux-207"), "/usr/bin/python3")
        finally:
            self.service.list_environments = original

    def test_env_shell_accepts_optional_workdir_and_timeout_and_rejects_traversal(self):
        from crawler_management.service import ManagementError
        with self.assertRaises(ManagementError) as ctx:
            self.service.execute_env_shell_command("alice", "linux-207-py310", "python --version", workdir="../etc", key="k-sh-bad")
        self.assertEqual(ctx.exception.code, "MANAGEMENT_REQUEST_INVALID")


if __name__ == "__main__":
    unittest.main()
