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
            worker_ids=("linux-worker-01",),
            task={"entrypoint": {"mode": "argv", "argv": ["/usr/bin/python3", "main.py"], "workdir": "."}, "timeout_sec": 30},
        )
        tpl_other = TaskTemplate(
            template_id="linux-other-probe",
            project_version_id="preinstalled-v1",
            worker_ids=("linux-worker-01",),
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
                self._one = {"1": 1} if params[0] in {"linux-worker-01", "win-worker-02"} else None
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
                self._one = {"worker_id": params[0]} if params[0] in {"linux-worker-01", "win-worker-02"} else None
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
                "browser_id": "b1", "worker_id": "linux-worker-01", "platform": "linux",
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
                "browser_id": "win-chrome", "worker_id": "win-worker-02", "platform": "windows",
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
                "browser_id": "win-chrome", "worker_id": "win-worker-02", "platform": "windows",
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
                "browser_id": "linux-wd", "worker_id": "linux-worker-01", "platform": "linux",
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
                "browser_id": "linux-chromium", "worker_id": "linux-worker-01", "platform": "linux",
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
                "profile_id": "rt-bad", "worker_id": "linux-worker-01", "os": "linux", "arch": "amd64",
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
                "profile_id": "rt-os-bad", "worker_id": "linux-worker-01", "os": "windows", "arch": "amd64",
                "python": {"version": "3.10", "path": "/usr/bin/python3"},
                "browser_profiles": ["linux-chromium"], "max_concurrency": 4, "labels": ["python"],
            },
        )
        self.assertEqual(mismatch_os.status_code, 409)
        self.assertEqual(mismatch_os.json()["code"], "MANAGEMENT_ENVIRONMENT_PLATFORM_MISMATCH")
        # Valid Linux runtime -> 201 + replay
        rt_payload = {
            "profile_id": "linux-worker-01-py310", "worker_id": "linux-worker-01", "os": "linux", "arch": "amd64",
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
            "/api/v1/environments/runtimes/linux-worker-01-py310/state",
            headers={**self.op_headers, "Idempotency-Key": "rt-state-dis"},
            json={"enabled": False},
        )
        self.assertEqual(dis.status_code, 200)
        self.assertEqual(dis.json()["status"], "DISABLED")
        pr_dis = self.client.post(
            "/api/v1/environments/runtimes/linux-worker-01-py310/probe",
            headers={**self.op_headers, "Idempotency-Key": "rt-probe-dis"},
            json={},
        )
        self.assertEqual(pr_dis.status_code, 409)
        self.assertEqual(pr_dis.json()["code"], "MANAGEMENT_ENVIRONMENT_DISABLED")
        # Re-enable runtime -> probe with mismatched template rejected with 409
        en = self.client.post(
            "/api/v1/environments/runtimes/linux-worker-01-py310/state",
            headers={**self.op_headers, "Idempotency-Key": "rt-state-en"},
            json={"enabled": True},
        )
        self.assertEqual(en.status_code, 200)
        pr_mismatch = self.client.post(
            "/api/v1/environments/runtimes/linux-worker-01-py310/probe",
            headers={**self.op_headers, "Idempotency-Key": "rt-probe-bad-tpl"},
            json={"template_id": "linux-other-probe"},
        )
        self.assertEqual(pr_mismatch.status_code, 409)
        self.assertEqual(pr_mismatch.json()["code"], "MANAGEMENT_ENVIRONMENT_ENTRYPOINT_MISMATCH")
        # Probe with auto-matched template -> 201
        pr_ok = self.client.post(
            "/api/v1/environments/runtimes/linux-worker-01-py310/probe",
            headers={**self.op_headers, "Idempotency-Key": "rt-probe-ok"},
            json={},
        )
        self.assertEqual(pr_ok.status_code, 201, pr_ok.text)
        self.assertEqual(pr_ok.json()["template_id"], "linux-py-probe")
        self.assertIsNotNone(pr_ok.json()["run_id"])
        # Detail endpoint returns bound browser, probe history, and audit
        detail = self.client.get("/api/v1/environments/runtimes/linux-worker-01-py310", headers=self.vw_headers)
        self.assertEqual(detail.status_code, 200)
        self.assertEqual(len(detail.json()["browsers"]), 1)
        self.assertEqual(len(detail.json()["probes"]), 1)
        self.assertGreaterEqual(len(detail.json()["audit"]), 4)

    def test_runtime_probe_falls_back_to_direct_interpreter_when_no_deployed_template(self):
        tpl_retired = TaskTemplate(
            template_id="retired-static-207",
            project_version_id="old-proj@" + "b" * 64,
            worker_ids=("win-worker-02",),
            task={"entrypoint": {"mode": "argv", "argv": ["C:/Python313/python.exe", "main.py"], "workdir": "."}, "timeout_sec": 30},
        )
        self.service.templates["retired-static-207"] = tpl_retired
        rt_res = self.client.post(
            "/api/v1/environments/runtimes",
            headers={**self.op_headers, "Idempotency-Key": "rt-win-direct"},
            json={
                "profile_id": "win-103-py313",
                "worker_id": "win-worker-02",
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
                worker_id="linux-worker-01",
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
            {"worker_id": "master-node-01", "enabled": True, "python_path": "/root/miniconda3/bin/python", "labels": ["miniconda"]},
            {"worker_id": "master-node-01", "enabled": True, "python_path": "/usr/bin/python3", "labels": ["system"]},
        ]}
        try:
            self.assertEqual(self.service._resolve_worker_bootstrap_python("master-node-01"), "/usr/bin/python3")
        finally:
            self.service.list_environments = original

    def test_env_shell_accepts_optional_workdir_and_timeout_and_rejects_traversal(self):
        from crawler_management.service import ManagementError
        with self.assertRaises(ManagementError) as ctx:
            self.service.execute_env_shell_command("alice", "master-node-01-py310", "python --version", workdir="../etc", key="k-sh-bad")
        self.assertEqual(ctx.exception.code, "MANAGEMENT_REQUEST_INVALID")

    def test_agent_probe_run_shell_command_executes_and_masks_secrets(self):
        from crawler_management.service import _NODE_ENV_DISCOVERY_SCRIPT
        ns: dict[str, object] = {"__name__": "__sp_shell_test__"}
        exec(_NODE_ENV_DISCOVERY_SCRIPT, ns)
        run_shell = ns["run_shell_command"]

        py_res = run_shell({
            "command": 'python -c "print(__import__(\'os\').path.basename(__import__(\'sys\').executable))"',
            "python_path": sys.executable,
            "timeout_sec": 15,
        })
        self.assertTrue(py_res["executed"])
        self.assertEqual(py_res["exit_code"], 0)
        self.assertTrue(py_res["output"])

        with tempfile.TemporaryDirectory() as tmp_dir:
            pwd_res = run_shell({"command": "pwd", "workdir": tmp_dir})
            self.assertTrue(pwd_res["executed"])
            self.assertEqual(pwd_res["exit_code"], 0)
            self.assertEqual(os.path.normcase(pwd_res["output"]), os.path.normcase(os.path.abspath(tmp_dir)))

            missing_res = run_shell({"command": "pwd", "workdir": str(Path(tmp_dir) / "does-not-exist")})
            self.assertTrue(missing_res["executed"])
            self.assertEqual(missing_res["exit_code"], 2)

        with patch.dict(os.environ, {"SP_TEST_API_TOKEN": "super-secret-123", "SP_TEST_PUBLIC": "ok-val"}):
            env_res = run_shell({"command": "env"})
            self.assertTrue(env_res["executed"])
            self.assertEqual(env_res["exit_code"], 0)
            self.assertNotIn("super-secret-123", env_res["output"])
            self.assertIn("SP_TEST_API_TOKEN=••••••••", env_res["output"])
            self.assertIn("SP_TEST_PUBLIC=ok-val", env_res["output"])

        bad_meta = run_shell({"command": "python --version && whoami"})
        self.assertFalse(bad_meta["executed"])
        self.assertEqual(bad_meta["reason"], "SHELL_COMMAND_FORBIDDEN")

        bad_cmd = run_shell({"command": "rm -rf /"})
        self.assertFalse(bad_cmd["executed"])
        self.assertEqual(bad_cmd["reason"], "SHELL_COMMAND_FORBIDDEN")

    def test_remote_worker_shell_uses_agent_realtime_and_falls_back_when_offline(self):
        orig_local = self.service._is_local_master_worker
        orig_remote = self.service._run_remote_agent_env_discovery
        orig_global = self.service._active_global_env_map
        orig_fetch = self.service._fetch_runtime
        orig_pips = self.service.list_runtime_packages
        orig_npms = self.service.list_runtime_npm_packages
        self.service._is_local_master_worker = lambda wid: False
        self.service._active_global_env_map = lambda: {"API_SECRET": "raw-secret", "APP_ENV": "prod"}
        self.service._fetch_runtime = lambda cur, pid: {
            "profile_id": pid, "worker_id": "linux-worker-01",
            "python_path": "/opt/crawler-envs/demo/bin/python", "python_version": "3.11.8",
            "node_path": "/usr/bin/node", "node_version": "20.11.1",
        }
        self.service.list_runtime_packages = lambda pid: {"packages": [{"name": "httpx", "version": "0.27.0", "source": "pypi"}]}
        self.service.list_runtime_npm_packages = lambda pid: {"packages": []}
        calls: list[dict] = []

        def fake_remote(actor, wid, *, key, uninstall_dir="", shell_payload=None):
            calls.append({"actor": actor, "wid": wid, "key": key, "shell_payload": shell_payload})
            if shell_payload and shell_payload.get("command") == "pip list":
                return {"executed": True, "exit_code": 0, "output": "httpx 0.27.0"}
            if shell_payload and shell_payload.get("command") == "env":
                return {"executed": True, "exit_code": 0, "output": "NODE_HOME=/opt/node"}
            return None

        self.service._run_remote_agent_env_discovery = fake_remote
        try:
            res_rt = self.service.execute_env_shell_command("alice", "linux-worker-01-py311", "pip list", key="k-rem-1")
            self.assertEqual(res_rt["execution_mode"], "agent_realtime")
            self.assertEqual(res_rt["exit_code"], 0)
            self.assertEqual(res_rt["output"], "httpx 0.27.0")
            self.assertEqual(calls[-1]["shell_payload"]["command"], "pip list")

            res_env = self.service.execute_env_shell_command("alice", "linux-worker-01-py311", "env", key="k-rem-2")
            self.assertEqual(res_env["execution_mode"], "agent_realtime")
            self.assertNotIn("raw-secret", res_env["output"])
            self.assertIn("API_SECRET=••••••••", res_env["output"])
            self.assertIn("APP_ENV=prod", res_env["output"])
            self.assertIn("NODE_HOME=/opt/node", res_env["output"])

            res_fb = self.service.execute_env_shell_command("alice", "linux-worker-01-py311", "python --version", key="k-rem-3")
            self.assertEqual(res_fb["execution_mode"], "ledger_fallback")
            self.assertEqual(res_fb["exit_code"], 0)
            self.assertIn("Python", res_fb["output"])
        finally:
            self.service._is_local_master_worker = orig_local
            self.service._run_remote_agent_env_discovery = orig_remote
            self.service._active_global_env_map = orig_global
            self.service._fetch_runtime = orig_fetch
            self.service.list_runtime_packages = orig_pips
            self.service.list_runtime_npm_packages = orig_npms

    def test_auto_detected_worker_dirs_remote_venv_create_and_uninstall(self):
        ns: dict[str, object] = {"__name__": "__sp_venv_test__"}
        exec(_NODE_ENV_DISCOVERY_SCRIPT, ns)
        create_venv = ns["create_managed_venv"]
        uninstall = ns["uninstall_isolated_dir"]

        with tempfile.TemporaryDirectory() as tmp_dir:
            envs_dir = Path(tmp_dir) / "custom_worker" / "envs"
            res = create_venv({"envs_dir": str(envs_dir), "profile_id": "r66-auto-env", "python_version": "3.11"})
            self.assertTrue(res["created"])
            self.assertTrue(Path(res["python_path"]).is_file())

            with patch.dict(os.environ, {"TEMP": tmp_dir}):
                rm = uninstall(res["venv_dir"])
            self.assertTrue(rm["removed"])
            self.assertFalse(Path(res["venv_dir"]).exists())

    def test_portable_daemon_auto_detects_dir_and_loads_dotenv(self):
        daemon_src = self.service._render_portable_worker_daemon(
            "win-auto-1", "00000000-0000-4000-8000-000000000001", "0" * 64,
            "tpjoin_test_012345678901234567890123", "http://127.0.0.1:18446",
            "https://pypi.tuna.tsinghua.edu.cn/simple/", "https://registry.npmmirror.com",
        )
        self.assertIn("_load_local_dotenv", daemon_src)
        self.assertIn("resolve_worker_dirs", daemon_src)
        self.assertNotIn("C:/CrawlerWorker/envs", daemon_src)

        # Real packages put their credential in .env, not in generated/executable source.
        self.assertNotIn("tpjoin_test_012345678901234567890123", daemon_src)
        with patch.dict(os.environ, {}, clear=False), tempfile.TemporaryDirectory() as tmp_dir:
            for name in ("WORKER_ID", "JOIN_TOKEN", "INSTALL_DIR", "MANAGED_ENVS_DIR", "PROJECTS_DIR", "RUNS_DIR"):
                os.environ.pop(name, None)
            bundle_dir = Path(tmp_dir) / "SpiderWorkerPort"
            bundle_dir.mkdir(parents=True)
            env_file = bundle_dir / ".env"
            env_file.write_text("WORKER_ID=win-auto-1\n", encoding="utf-8")
            daemon_file = bundle_dir / "worker_daemon.py"
            daemon_file.write_text(daemon_src, encoding="utf-8")
            def read_daemon():
                result = {"__name__": "__not_main__", "__file__": str(daemon_file)}
                exec(compile(daemon_src, str(daemon_file), "exec"), result)
                return result
            with self.assertRaisesRegex(RuntimeError, "JOIN_TOKEN missing"):
                read_daemon()
            env_file.write_text("WORKER_ID=win-auto-1\nJOIN_TOKEN=fixture-from-private-env\n", encoding="utf-8")
            ns = read_daemon()
            self.assertEqual(ns["JOIN_TOKEN"], "fixture-from-private-env")
            os.environ["JOIN_TOKEN"] = "explicit-fixture-override"
            self.assertEqual(read_daemon()["JOIN_TOKEN"], "explicit-fixture-override")
            # Exercise native auto-discovery, even when the outer test suite itself runs in Docker.
            original_isfile = os.path.isfile
            with patch("os.path.isfile", side_effect=lambda path: False if path == "/.dockerenv" else original_isfile(path)):
                inst_dir, envs_dir, proj_dir = ns["resolve_worker_dirs"]()
            self.assertEqual(Path(inst_dir).resolve(), bundle_dir.resolve())
            self.assertEqual(Path(envs_dir).resolve(), (bundle_dir / "envs").resolve())
            self.assertEqual(Path(proj_dir).resolve(), (bundle_dir / "projects").resolve())
            self.assertTrue(Path(envs_dir).is_dir())
            self.assertTrue(Path(proj_dir).is_dir())

    def test_portable_worker_heartbeat_and_probe_roundtrip(self):
        ent_store: dict[str, dict] = {}
        orig_verify = self.service._verify_worker_join_token
        orig_record = self.service.record_entity_lifecycle
        orig_map = self.service._latest_entity_map

        def fake_verify(worker_id: str, join_token: str) -> dict:
            if worker_id != "win-102" or join_token != "tpjoin_test_012345678901234567890123":
                from crawler_management.service import ManagementError
                raise ManagementError("MANAGEMENT_UNAUTHENTICATED", 401)
            return {"worker_id": "win-102", "deploy_mode": "windows_green", "actor_id": "alice"}

        def fake_record(actor: str, entity_type: str, entity_id: str, action: str, payload: dict, *, key: str):
            ent_store[entity_id] = {
                "action": action,
                "payload": dict(payload),
                "recorded_at": datetime.now(timezone.utc).isoformat(),
            }
            return {"ok": True}

        def fake_map(entity_type: str) -> dict:
            return dict(ent_store)

        self.service._verify_worker_join_token = fake_verify
        self.service.record_entity_lifecycle = fake_record
        self.service._latest_entity_map = fake_map
        try:
            poll_empty = self.service.poll_worker_tasks("win-102", "tpjoin_test_012345678901234567890123")
            self.assertTrue(poll_empty["ok"])
            self.assertEqual(poll_empty["tasks"], [])

            hb_ok, _, age = self.service._portable_heartbeat_info(ent_store, "win-102")
            self.assertTrue(hb_ok)
            self.assertLessEqual(age, 5)

            import threading
            def worker_responder():
                for _ in range(40):
                    p = self.service.poll_worker_tasks("win-102", "tpjoin_test_012345678901234567890123")
                    if p["tasks"]:
                        t = p["tasks"][0]
                        self.service.submit_worker_probe_result(
                            "win-102", "tpjoin_test_012345678901234567890123",
                            t["request_id"], {"executed": True, "exit_code": 0, "output": "ok-from-win01"},
                            key="k-probe-res-1",
                        )
                        return
                    import time
                    time.sleep(0.05)

            th = threading.Thread(target=worker_responder, daemon=True)
            th.start()
            res = self.service._run_portable_worker_probe("win-102", shell_payload={"command": "echo hi", "timeout_sec": 10})
            th.join(timeout=3)
            self.assertEqual(res, {"executed": True, "exit_code": 0, "output": "ok-from-win01"})
            poll_after = self.service.poll_worker_tasks("win-102", "tpjoin_test_012345678901234567890123")
            self.assertEqual(poll_after["tasks"], [])
        finally:
            self.service._verify_worker_join_token = orig_verify
            self.service.record_entity_lifecycle = orig_record
            self.service._latest_entity_map = orig_map

    def test_portable_daemon_contains_poll_and_probe_execution(self):
        daemon_src = self.service._render_portable_worker_daemon(
            "win-102", "00000000-0000-4000-8000-000000000001", "0" * 64,
            "tpjoin_test_012345678901234567890123", "http://127.0.0.1:18446",
            "https://pypi.tuna.tsinghua.edu.cn/simple/", "https://registry.npmmirror.com",
        )
        self.assertIn("poll_once", daemon_src)
        self.assertIn("_execute_probe_task", daemon_src)
        self.assertIn("/api/v1/workers/{WORKER_ID}/poll", daemon_src)
        self.assertIn("/api/v1/workers/{WORKER_ID}/probe-result", daemon_src)

    def test_duplicate_system_path_alias_can_be_deleted_without_hiding_canonical_scan(self):
        peers = [
            {"profile_id": "master-node-01-py310", "worker_id": "master-node-01", "python_path": "/usr/bin/python3", "task_count": 2, "created_at": "2026-11-01T00:00:00Z"},
            {"profile_id": "r62-dist-env", "worker_id": "master-node-01", "python_path": "/usr/bin/python3", "task_count": 0, "created_at": "2026-11-02T00:00:00Z"},
        ]
        self.assertTrue(
            self.service._is_duplicate_env_alias("r62-dist-env", "master-node-01", "/usr/bin/python3", 0, peers)
        )
        self.assertFalse(
            self.service._is_duplicate_env_alias("master-node-01-py310", "master-node-01", "/usr/bin/python3", 2, peers)
        )
        # Single owner of /usr/bin/python3 is NOT a duplicate alias
        self.assertFalse(
            self.service._is_duplicate_env_alias("master-node-01-py310", "master-node-01", "/usr/bin/python3", 0, peers[:1])
        )

    def test_shared_and_unprivileged_project_envs_deregister_and_exclude_cleanly(self):
        """Both host-shared general envs and root-owned/offline project venvs can be deleted from SpiderPro."""
        admin_deletes: list[str] = []
        disabled_profiles: list[str] = []
        excluded_paths: list[tuple[str, str]] = []

        self.service._compute_env_active_task_count = lambda pid: 0
        self.service.list_distributed_environments = lambda: {"environments": []}
        self.service.list_environments = lambda limit=100, include_deleted=False: {"runtimes": [
            {"profile_id": "win-miniconda-base", "worker_id": "win-worker-03", "python_path": r"C:\ProgramData\miniconda3\python.exe", "node_path": None, "enabled": True},
            {"profile_id": "win-node-shared", "worker_id": "win-worker-03", "python_path": None, "node_path": r"C:\nvm4w\nodejs\node.exe", "enabled": True},
            {"profile_id": "proj-venv-rootowned", "worker_id": "master-node-01", "python_path": "/opt/crawler-envs/proj-demo/bin/python", "node_path": None, "enabled": True},
        ]}
        self.service._is_local_master_worker = lambda wid: wid == "master-node-01"
        self.service._run_remote_agent_env_discovery = lambda *a, **kw: {"removed": False, "reason": "RUNTIME_UNINSTALL_FAILED"}
        self.service.set_runtime_profile_state = lambda actor, pid, enabled, key: disabled_profiles.append(pid)
        self.service._exclude_worker_runtime_path = lambda actor, wid, exe, *, key: excluded_paths.append((wid, exe))
        self.service._latest_entity_map = lambda et: {}

        class _FakeCur:
            def execute(self, sql, params=None):
                if "platform_env_admin_revisions" in sql and params:
                    admin_deletes.append(params[1])

            def fetchone(self):
                return {"profile_id": "ok"}

        from contextlib import contextmanager

        @contextmanager
        def _fake_tx():
            yield _FakeCur()

        self.service.transaction = _fake_tx
        self.service._fetch_runtime = lambda cur, pid: {"profile_id": pid}

        # 1. Host-shared Miniconda base on Windows -> deregisters cleanly without rmtree
        res_shared_py = self.service._execute_true_runtime_uninstall(
            "alice",
            profile_id="win-miniconda-base",
            worker_id="win-worker-03",
            python_path=r"C:\ProgramData\miniconda3\python.exe",
            python_version="3.13.14",
            key="k-del-shared-py",
        )
        self.assertFalse(res_shared_py["physical_removed"])
        self.assertTrue(res_shared_py["unregistered_only"])
        self.assertEqual(res_shared_py["physical_skip_reason"], "HOST_SHARED_RUNTIME")
        self.assertIn("win-miniconda-base", admin_deletes)
        self.assertIn("win-miniconda-base", disabled_profiles)
        self.assertIn(("win-worker-03", r"C:\ProgramData\miniconda3\python.exe"), excluded_paths)

        # 2. Host-shared Node.js on Windows -> deregisters cleanly without rmtree
        res_shared_nd = self.service._execute_true_runtime_uninstall(
            "alice",
            profile_id="win-node-shared",
            worker_id="win-worker-03",
            node_path=r"C:\nvm4w\nodejs\node.exe",
            node_version="22.20.0",
            key="k-del-shared-nd",
        )
        self.assertFalse(res_shared_nd["physical_removed"])
        self.assertTrue(res_shared_nd["unregistered_only"])
        self.assertEqual(res_shared_nd["physical_skip_reason"], "HOST_SHARED_RUNTIME")
        self.assertIn("win-node-shared", admin_deletes)
        self.assertIn(("win-worker-03", r"C:\nvm4w\nodejs\node.exe"), excluded_paths)

        # 3. Project isolated venv owned by root (PermissionError locally + agent fails) -> deregisters cleanly
        with patch("pathlib.Path.exists", return_value=True), patch("shutil.rmtree", side_effect=PermissionError(13, "denied")):
            res_proj = self.service._execute_true_runtime_uninstall(
                "alice",
                profile_id="proj-venv-rootowned",
                worker_id="master-node-01",
                python_path="/opt/crawler-envs/proj-demo/bin/python",
                python_version="3.13.0",
                key="k-del-proj-venv",
            )
        self.assertFalse(res_proj["physical_removed"])
        self.assertTrue(res_proj["unregistered_only"])
        self.assertEqual(res_proj["physical_skip_reason"], "RUNTIME_UNINSTALL_FAILED")
        self.assertIn("proj-venv-rootowned", admin_deletes)
        self.assertIn(("master-node-01", "/opt/crawler-envs/proj-demo/bin/python"), excluded_paths)

    def test_pyver_delete_checks_protection_before_writing_tombstone(self):
        """Deleting a protected /usr/bin/python3 pyver must fail with 409 without writing a DELETE tombstone."""
        from crawler_management.service import ManagementError
        inserted: list[tuple] = []

        class _FakeCur:
            def execute(self, sql, params=None):
                if "INSERT INTO crawler.platform_entity_revisions" in sql:
                    inserted.append(params)

            def fetchone(self):
                return None

        from contextlib import contextmanager

        @contextmanager
        def _fake_tx():
            yield _FakeCur()

        self.service.transaction = _fake_tx
        self.service.list_environments = lambda limit=100, include_deleted=False: {"runtimes": [
            {"profile_id": "linux-worker-01-py310", "worker_id": "linux-worker-01", "python_path": "/usr/bin/python3", "python_version": "3.10.12", "enabled": True},
        ]}
        self.service.list_distributed_environments = lambda: {"environments": [
            {"profile_id": "linux-worker-01-py310", "worker_id": "linux-worker-01", "python_path": "/usr/bin/python3", "task_count": 0},
        ]}
        self.service._compute_env_active_task_count = lambda pid: 0

        with self.assertRaises(ManagementError) as ctx:
            self.service.record_entity_lifecycle(
                "alice", "pyver", "linux-worker-01:3.10.12", "DELETE",
                {"path": "/usr/bin/python3", "profile_id": "linux-worker-01-py310"},
                key="k-pyver-prot-1",
            )
        self.assertEqual(ctx.exception.code, "MANAGEMENT_ENVIRONMENT_PROTECTED")
        self.assertEqual(inserted, [])

    def test_discover_rescan_never_resurrects_deleted_env_or_duplicate_alias(self):
        """Force rescanning must match active canonical profiles first and never resurrect deleted envs/aliases."""
        from contextlib import contextmanager

        admin_calls: list[tuple[str, str]] = []
        created_calls: list[str] = []

        class _FakeCur:
            def execute(self, sql, params=None):
                pass

            def fetchall(self):
                return [
                    {"profile_id": "r62-dist-env", "action": "DELETE"},
                    {"profile_id": "linux-worker-01-default-env", "action": "DELETE"},
                    {"profile_id": "master-node-01-nodejs-v18", "action": "DELETE"},
                ]

        @contextmanager
        def _fake_tx():
            yield _FakeCur()

        self.service.transaction = _fake_tx
        self.service.list_workers = lambda: [{"worker_id": "master-node-01"}, {"worker_id": "linux-worker-01"}]
        self.service._latest_entity_map = lambda et: {}
        self.service._excluded_worker_paths = lambda wid: set()
        self.service._is_local_master_worker = lambda wid: False
        self.service.record_entity_lifecycle = lambda *a, **kw: {}
        self.service.list_environments = lambda limit=100, include_deleted=False: {"runtimes": [
            # Newer deleted duplicate alias appears BEFORE canonical active master-node-01-py310
            {"profile_id": "r62-dist-env", "worker_id": "master-node-01", "python_path": "/usr/bin/python3", "node_path": None, "enabled": False},
            {"profile_id": "master-node-01-py310", "worker_id": "master-node-01", "python_path": "/usr/bin/python3", "node_path": None, "enabled": True},
            {"profile_id": "master-node-01-nodejs-v18", "worker_id": "master-node-01", "python_path": None, "node_path": "/root/.nvm/versions/node/v18.20.7/bin/node", "enabled": False},
            {"profile_id": "linux-worker-01-default-env", "worker_id": "linux-worker-01", "python_path": "/usr/local/bin/python3", "node_path": None, "enabled": False},
        ]}
        self.service._run_remote_agent_env_discovery = lambda actor, wid, *, key: (
            {
                "os": "linux", "arch": "amd64", "hostname": wid,
                "pythons": [{"path": "/usr/bin/python3", "version": "3.10.12", "tag": "system"}],
                "nodes": [{"path": "/root/.nvm/versions/node/v18.20.7/bin/node", "version": "18.20.7"}],
            } if wid == "master-node-01" else {
                "os": "linux", "arch": "amd64", "hostname": wid,
                "pythons": [{"path": "/usr/local/bin/python3", "version": "3.11.12", "tag": "system"}],
                "nodes": [],
            }
        )
        self.service.manage_env_admin_or_offline = lambda actor, pid, action, **kw: admin_calls.append((pid, action))
        self.service.create_runtime_profile = lambda actor, pid, *a, **kw: created_calls.append(pid) or {"profile_id": pid}
        self.service.list_distributed_environments = lambda: {"environments": [], "node_scans": {}}

        res = self.service.discover_worker_environments("alice", force_rescan=True, key="k-rescan-no-revive")
        self.assertEqual(res["registered_profiles"], ["master-node-01-py310"])
        self.assertEqual(admin_calls, [])
        self.assertEqual(created_calls, [])


if __name__ == "__main__":
    unittest.main()
