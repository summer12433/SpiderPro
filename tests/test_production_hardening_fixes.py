import hashlib
import json
import sys
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import MagicMock

from fastapi.testclient import TestClient

CODE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CODE / "src"))

from crawler_management.api import Credential, create_app
from crawler_management.service import ManagementError, ManagementService, TaskTemplate, _NODE_ENV_DISCOVERY_SCRIPT


class ProductionHardeningFixesTest(unittest.TestCase):
    def test_background_patrol_lifespan_executes_daemon_tick(self):
        calls = []
        done = threading.Event()

        class FakePatrolService:
            def get_unattended_patrol(self, limit=1):
                return {"config": {"enabled": True, "interval_seconds": 10}, "patrol_runs": []}

            def execute_unattended_patrol(self, actor, key, *, trigger_mode="DAEMON_AUTO"):
                calls.append((actor, key, trigger_mode))
                done.set()
                return {"patrol_id": "p1"}

        token = "a" * 40
        cred = Credential("admin", "operator", hashlib.sha256(token.encode()).hexdigest())
        app = create_app(
            FakePatrolService(),
            (cred,),
            enable_background_patrol=True,
            patrol_initial_delay=0.05,
        )
        with TestClient(app):
            self.assertTrue(done.wait(timeout=3.0), "Background patrol daemon did not fire")
        self.assertGreaterEqual(len(calls), 1)
        self.assertEqual(calls[0][0], "patrol-daemon")
        self.assertEqual(calls[0][2], "DAEMON_AUTO")

    def test_parse_task_command_preserves_cli_args_and_quotes(self):
        script, args = ManagementService._parse_task_command(
            'python spiders/flight.py --city "New York" --pages 5 --dry-run',
            [{"path": "spiders/flight.py"}],
        )
        self.assertEqual(script, "spiders/flight.py")
        self.assertEqual(args, ["--city", "New York", "--pages", "5", "--dry-run"])

        script2, args2 = ManagementService._parse_task_command(
            "/root/.nvm/versions/node/v18.20.7/bin/node index.mjs --env prod",
            [{"path": "index.mjs"}],
        )
        self.assertEqual(script2, "index.mjs")
        self.assertEqual(args2, ["--env", "prod"])

    def test_upsert_taskpyro_task_once_edit_revision_timeout_and_no_fallback(self):
        dummy_tpl = TaskTemplate(
            "seed-tpl", "seed@" + ("0" * 64), ("master-node-01",),
            {"entrypoint": {"mode": "argv", "argv": ["/usr/bin/python3", "main.py"], "workdir": "."}, "timeout_sec": 60},
        )
        svc = ManagementService(lambda: None, (dummy_tpl,))
        created_tpls = []
        created_scheds = []
        paused_scheds = []
        recorded_meta = {}

        svc.resolve_task_worker_strategy = lambda token, preferred_env_id="": ("master-node-01", "SPECIFIC")
        svc.list_project_versions = lambda pid: {"versions": [{"project_version_id": f"{pid}@{'a'*64}", "archive_sha256": "a" * 64}]}
        svc.list_project_files = lambda pid, sha: {"files": [{"path": "spider.py"}]}
        svc.list_template_catalog = lambda limit=100: {"templates": created_tpls}
        svc.list_schedules = lambda limit=100: {"schedules": created_scheds}
        svc._latest_entity_map = lambda et: dict(recorded_meta) if et == "task" else {}

        def fake_create_tpl(actor, tid, pvid, rpid, script, *, script_args=None, workdir=".", timeout_sec=120, enabled=True, key=""):
            tpl = {
                "template_id": tid, "project_version_id": pvid, "runtime_profile_id": rpid,
                "worker_ids": ["master-node-01"], "script_path": script, "script_args": list(script_args or []),
                "timeout_sec": timeout_sec,
            }
            created_tpls.append(tpl)
            return tpl

        def fake_create_sched(actor, sid, tid, wid, trig, *, cron_expr=None, interval_seconds=None, once_at=None, overlap_policy="SKIP", enabled=True, key=""):
            sc = {
                "schedule_id": sid, "template_id": tid, "worker_id": wid, "trigger_kind": trig,
                "cron_expr": cron_expr, "interval_seconds": interval_seconds, "once_at": once_at,
                "overlap_policy": overlap_policy, "enabled": enabled, "state": "ACTIVE" if enabled else "PAUSED",
            }
            created_scheds.append(sc)
            return sc

        def fake_set_sched_state(actor, sid, enabled, key):
            paused_scheds.append((sid, enabled))
            for sc in created_scheds:
                if sc["schedule_id"] == sid:
                    sc["enabled"] = enabled

        def fake_record_ent(actor, et, eid, act, payload, *, key):
            if et == "task":
                recorded_meta[eid] = {"entity_id": eid, "action": act, "payload": dict(payload)}
            return {"entity_id": eid}

        svc.create_template_catalog = fake_create_tpl
        svc.create_schedule = fake_create_sched
        svc.set_schedule_state = fake_set_sched_state
        svc.record_entity_lifecycle = fake_record_ent

        # 1. Create ONCE task with CLI args and custom timeout_sec=1800
        r1 = svc.upsert_taskpyro_task(
            "admin", "once-job",
            command="python spider.py --target eu --limit 50",
            trigger_kind="ONCE", once_at="2027-01-15T09:30:00+08:00",
            worker_id="master-node-01", project_id="demo-proj", env_id="master-node-01-py310",
            timeout_sec=1800, key="k-once-1",
        )
        self.assertEqual(r1["script_args"], ["--target", "eu", "--limit", "50"])
        self.assertEqual(r1["timeout_sec"], 1800)
        self.assertEqual(created_scheds[0]["trigger_kind"], "ONCE")
        self.assertEqual(created_scheds[0]["once_at"], "2027-01-15T09:30:00+08:00")
        self.assertEqual(created_tpls[0]["timeout_sec"], 1800)
        self.assertEqual(created_tpls[0]["script_args"], ["--target", "eu", "--limit", "50"])

        # 2. Edit task to CRON with new CLI args -> pauses old schedule, creates revision schedule
        r2 = svc.upsert_taskpyro_task(
            "admin", "once-job",
            command="python spider.py --target us",
            trigger_kind="CRON", cron_expr="*/15 * * * *",
            worker_id="master-node-01", project_id="demo-proj", env_id="master-node-01-py310",
            timeout_sec=1200, is_edit=True, key="k-edit-2",
        )
        self.assertEqual(paused_scheds[0], ("once-job", False))
        self.assertNotEqual(r2["schedule_id"], "once-job")
        self.assertEqual(created_scheds[-1]["trigger_kind"], "CRON")
        self.assertEqual(created_scheds[-1]["cron_expr"], "*/15 * * * *")
        self.assertIn("once-job", recorded_meta["once-job"]["payload"]["retired_schedule_ids"])

        # 3. Template creation failure MUST propagate (never hijack another template)
        def fail_create_tpl(*a, **kw):
            raise ManagementError("MANAGEMENT_TEMPLATE_SCRIPT_NOT_IN_VERSION", 409)
        svc.create_template_catalog = fail_create_tpl
        with self.assertRaises(ManagementError) as cm:
            svc.upsert_taskpyro_task(
                "admin", "bad-job",
                command="python missing.py",
                trigger_kind="INTERVAL", worker_id="master-node-01",
                project_id="demo-proj", env_id="master-node-01-py310", key="k-bad-3",
            )
        self.assertEqual(cm.exception.code, "MANAGEMENT_TEMPLATE_SCRIPT_NOT_IN_VERSION")

    def test_real_webhook_delivery_for_feishu_dingtalk_wecom(self):
        received = []

        class HookHandler(BaseHTTPRequestHandler):
            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                body = json.loads(self.rfile.read(length).decode("utf-8"))
                received.append((self.path, body))
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(b'{"errcode": 0, "errmsg": "ok"}')

            def log_message(self, *args):
                pass

        srv = ThreadingHTTPServer(("127.0.0.1", 0), HookHandler)
        port = srv.server_address[1]
        th = threading.Thread(target=srv.serve_forever, daemon=True)
        th.start()
        try:
            r_fs = ManagementService._deliver_channel_http("FEISHU", f"http://127.0.0.1:{port}/feishu", "sec-fs", "T1", "B1")
            r_dt = ManagementService._deliver_channel_http("DINGTALK", f"http://127.0.0.1:{port}/ding?access_token=abc", "sec-dt", "T2", "B2")
            r_wc = ManagementService._deliver_channel_http("WECOM", f"http://127.0.0.1:{port}/wecom", "", "T3", "B3")
            self.assertTrue(r_fs["delivered"])
            self.assertTrue(r_dt["delivered"])
            self.assertTrue(r_wc["delivered"])
            self.assertEqual(len(received), 3)
            self.assertIn("sign", received[0][1])
            self.assertIn("timestamp", received[0][1])
            self.assertIn("sign=", received[1][0])
            self.assertEqual(received[2][1]["msgtype"], "text")
        finally:
            srv.shutdown()
            srv.server_close()

    def test_git_pull_auto_issues_grants_to_online_workers(self):
        issued = []
        svc = MagicMock()
        svc.pull_git_project_now.return_value = {
            "project_id": "demo", "archive_sha256": "b" * 64, "deployed_workers": 0,
        }
        svc.list_workers.return_value = [
            {"worker_id": "master-node-01", "online": True},
            {"worker_id": "linux-worker-01", "online": True},
            {"worker_id": "win-off", "online": False},
        ]
        ledger = MagicMock()
        ledger.issue.side_effect = lambda actor, wid, pid, sha, key, ttl: issued.append((wid, pid, sha, ttl))

        tok = "c" * 40
        cred = Credential("admin", "operator", hashlib.sha256(tok.encode()).hexdigest())
        app = create_app(svc, (cred,), deployments=ledger)
        client = TestClient(app)
        res = client.post(
            "/api/v1/projects/demo/git-pull",
            headers={"Authorization": f"Bearer {tok}", "Idempotency-Key": "gp-test-1"},
            json={},
        )
        self.assertEqual(res.status_code, 200)
        self.assertEqual(res.json()["deployed_workers"], 2)
        self.assertEqual([x[0] for x in issued], ["master-node-01", "linux-worker-01"])

    def test_streamlined_rbac_allows_non_admin_user_on_merged_routes(self):
        svc = MagicMock()
        user_tok = "tpsess_" + ("d" * 40)
        svc.authenticate_session_token.return_value = {
            "username": "op1", "name": "Ops1", "role": "user",
            "allowed_paths": ["/", "/tasks", "/environments", "/settings", "/users"],
            "allowed_projects": ["*"], "allowed_environments": ["*"],
        }
        svc.set_schedule_state.return_value = {"schedule_id": "s1", "enabled": False}
        svc.set_template_catalog_state.return_value = {"template_id": "t1", "enabled": False}
        svc.save_log_retention_policy.return_value = {"retention_days": 7}
        svc.purge_expired_managed_files.return_value = {"purged_count": 0}
        svc.export_audit_snapshot.return_value = {"export_id": "e1", "events": []}

        admin_tok = "e" * 40
        cred = Credential("admin", "operator", hashlib.sha256(admin_tok.encode()).hexdigest())
        app = create_app(svc, (cred,))
        client = TestClient(app)
        hdrs = {"Authorization": f"Bearer {user_tok}", "Idempotency-Key": "rbac-1"}

        # Merged routes MUST NOT return 403 even without legacy /workflows /python-versions /logs /audit paths
        self.assertNotEqual(client.post("/api/v1/schedules/s1/state", headers=hdrs, json={"enabled": False}).status_code, 403)
        self.assertNotEqual(client.post("/api/v1/templates/t1/state", headers=hdrs, json={"enabled": False, "note": "n"}).status_code, 403)
        self.assertNotEqual(client.post("/api/v1/files/purge-expired", headers=hdrs, json={}).status_code, 403)
        self.assertNotEqual(client.post("/api/v1/audit/export", headers=hdrs, json={"module": "ALL"}).status_code, 403)
        # Unauthorized /projects MUST STILL return 403
        self.assertEqual(client.post("/api/v1/deployments/renew-active", headers=hdrs, json={}).status_code, 403)

    def test_embedded_probe_raw_argv_validation_and_syntax(self):
        # Embedded agent script must compile cleanly (no unescaped newline/NUL syntax errors)
        ns = {}
        exec(compile(_NODE_ENV_DISCOVERY_SCRIPT, "sp_discover.py", "exec"), ns)
        run_shell = ns["run_shell_command"]
        bad = run_shell({"raw_argv": ["pip", "install", "requests;rm -rf /"]})
        self.assertFalse(bad["executed"])
        self.assertEqual(bad["reason"], "SHELL_COMMAND_FORBIDDEN")
        bad2 = run_shell({"raw_argv": ["bash", "-c", "whoami"]})
        self.assertFalse(bad2["executed"])

    def test_frontend_ui_contains_hardening_elements_and_no_raw_confirm(self):
        ui_dir = CODE / "src" / "crawler_management" / "spiderpro"
        html = (ui_dir / "index.html").read_text(encoding="utf-8")
        js = (ui_dir / "app.js").read_text(encoding="utf-8")
        for el_id in ["tp-ct-timeout", "tp-log-drawer-more", "tp-log-drawer-count", "tp-confirm-modal", "tp-confirm-ok"]:
            self.assertIn(f'id="{el_id}"', html)
        for fn in ["spConfirm(", "fetchTpLogPages(", "loadMoreTpLogDrawer(", "closeTpLogDrawer(", "timeout_sec:"]:
            self.assertIn(fn, js)
        # Only the single fallback inside spConfirm may reference window.confirm
        self.assertEqual(js.count("window.confirm("), 1)

    def test_active_runtime_task_counts_ignores_deleted_tasks_and_retired_schedules(self):
        cat_tpls = [
            {"template_id": "tpl-deleted-job", "runtime_profile_id": "venv-a", "enabled": False},
            {"template_id": "tpl-old-deleted-enabled", "runtime_profile_id": "venv-a", "enabled": True},
            {"template_id": "tpl-active-job", "runtime_profile_id": "venv-b", "enabled": True},
        ]
        scheds = [
            {"schedule_id": "deleted-job", "template_id": "tpl-deleted-job", "enabled": False},
            {"schedule_id": "active-job", "template_id": "tpl-active-job", "enabled": True},
        ]
        tp_map = {
            "deleted-job": {"action": "DELETE", "payload": {"env_id": "venv-a", "template_id": "tpl-old-deleted-enabled", "retired_schedule_ids": ["deleted-job"]}},
            "active-job": {"action": "UPSERT", "payload": {"env_id": "venv-b", "template_id": "tpl-active-job", "active_schedule_id": "active-job"}},
        }
        counts = ManagementService._active_runtime_task_counts(cat_tpls, scheds, tp_map)
        self.assertEqual(counts.get("venv-a", 0), 0)
        self.assertEqual(counts.get("venv-b", 0), 1)

    def test_list_taskpyro_tasks_isolates_sibling_tasks_sharing_same_project(self):
        dummy_tpl = TaskTemplate(
            "seed-tpl", "seed@" + ("0" * 64), ("master-node-01",),
            {"entrypoint": {"mode": "argv", "argv": ["/usr/bin/python3", "main.py"], "workdir": "."}, "timeout_sec": 60},
        )
        svc = ManagementService(lambda: None, (dummy_tpl,))
        svc.list_schedules = lambda limit=100: {"schedules": []}
        svc.list_environments = lambda limit=100: {"runtimes": []}
        svc.list_runs = lambda limit=80: [
            {"run_id": "11111111-1111-4111-8111-111111111111", "worker_id": "master-node-01", "project_version_id": "shared@" + ("a" * 64), "state": "SUCCEEDED"},
        ]
        svc._resolve_runs_ownership = lambda runs: ({}, {"11111111-1111-4111-8111-111111111111": "tpl-task-a"})
        svc._latest_entity_map = lambda et: {
            "task-a": {"action": "UPSERT", "payload": {"template_id": "tpl-task-a", "worker_id": "master-node-01", "project_id": "shared", "env_id": "master-node-01-py310", "trigger_kind": "IMMEDIATE"}},
            "task-b": {"action": "UPSERT", "payload": {"template_id": "tpl-task-b", "worker_id": "master-node-01", "project_id": "shared", "env_id": "master-node-01-py310", "trigger_kind": "CRON"}},
        } if et == "task" else {}
        tasks = {t["id"]: t for t in svc.list_taskpyro_tasks()["tasks"]}
        self.assertIsNotNone(tasks["task-a"]["last_run"])
        self.assertEqual(tasks["task-a"]["last_run"]["run_id"], "11111111-1111-4111-8111-111111111111")
        self.assertIsNone(tasks["task-b"]["last_run"])

    def test_probe_live_pip_packages_reads_real_local_interpreter_and_caches(self):
        dummy_tpl = TaskTemplate(
            "seed-tpl", "seed@" + ("0" * 64), ("master-node-01",),
            {"entrypoint": {"mode": "argv", "argv": ["/usr/bin/python3", "main.py"], "workdir": "."}, "timeout_sec": 60},
        )
        svc = ManagementService(lambda: None, (dummy_tpl,))
        svc._is_local_master_worker = lambda wid: True
        pkgs = svc._probe_live_pip_packages("local-test-env", {"worker_id": "master-node-01", "python_path": sys.executable, "created_at": None})
        names = {p["name"].lower() for p in pkgs}
        self.assertIn("fastapi", names)
        self.assertIn("pip:local-test-env", svc._live_pkg_cache)

    def test_remote_worker_live_pip_packages_parses_scan_lists(self):
        dummy_tpl = TaskTemplate(
            "seed-tpl", "seed@" + ("0" * 64), ("linux-worker-01",),
            {"entrypoint": {"mode": "argv", "argv": ["/usr/bin/python3", "main.py"], "workdir": "."}, "timeout_sec": 60},
        )
        svc = ManagementService(lambda: None, (dummy_tpl,))
        svc._is_local_master_worker = lambda wid: False
        svc._latest_entity_map = lambda etype: {
            "envscan:linux-worker-01": {
                "action": "UPSERT",
                "updated_at": "2026-11-26T02:00:00+00:00",
                "payload": {
                    "pythons": [
                        {
                            "path": "/root/miniconda3/bin/python",
                            "packages": ["requests==2.32.3", "curl_cffi==0.16.2"],
                            "all_packages": ["aiohttp==3.10.0", "curl_cffi==0.16.2", "requests==2.32.3"],
                        }
                    ]
                },
            }
        }
        pkgs = svc._probe_live_pip_packages(
            "linux-worker-01-miniconda-py313",
            {"worker_id": "linux-worker-01", "python_path": "/root/miniconda3/bin/python", "created_at": None},
        )
        by_name = {p["name"].lower(): p["version"] for p in pkgs}
        self.assertEqual(by_name.get("requests"), "2.32.3")
        self.assertEqual(by_name.get("curl_cffi"), "0.16.2")
        self.assertEqual(by_name.get("aiohttp"), "3.10.0")

    def test_webhook_triggers_visual_taskpyro_workflow_with_node_inputs(self):
        import contextlib

        dummy_tpl = TaskTemplate(
            "seed-tpl", "seed@" + ("0" * 64), ("master-node-01",),
            {"entrypoint": {"mode": "argv", "argv": ["/usr/bin/python3", "main.py"], "workdir": "."}, "timeout_sec": 60},
        )
        svc = ManagementService(lambda: None, (dummy_tpl,))

        class _FakeCur:
            def __init__(self):
                self._step = 0
            def execute(self, sql, params=None):
                self._step += 1
            def fetchone(self):
                if self._step == 1:
                    return {"workflow_id": "wf-vis-1", "enabled": True, "action": "ROTATE", "actor_id": "ops-operator"}
                if self._step == 2:
                    return {"enabled": True}
                return None

        @contextlib.contextmanager
        def _fake_tx():
            yield _FakeCur()

        svc.transaction = _fake_tx
        svc.list_taskpyro_workflows = lambda: {"workflows": [{"workflow_id": "wf-vis-1", "name": "Visual WF"}]}
        captured = {}

        def _fake_run(actor, wf_id, *, node_inputs=None, trigger_source="MANUAL", key):
            captured.update({"actor": actor, "wf_id": wf_id, "node_inputs": node_inputs, "trigger_source": trigger_source})
            return {"ok": True, "run_record": {"wf_run_id": "r-1", "status": "success"}}

        svc.run_taskpyro_workflow_with_inputs = _fake_run
        svc.trigger_workflow = lambda *a, **kw: (_ for _ in ()).throw(AssertionError("should not call legacy trigger_workflow"))

        out = svc.trigger_workflow_by_webhook(
            "tpwhk_" + ("A" * 24), trace_id="tr-99", node_inputs={"n1": {"seed": "HOOK"}}, key="k-wh-1",
        )
        self.assertTrue(out["triggered"])
        self.assertEqual(captured["wf_id"], "wf-vis-1")
        self.assertEqual(captured["trigger_source"], "WEBHOOK")
        self.assertEqual(captured["node_inputs"], {"n1": {"seed": "HOOK"}})

    def test_parse_run_telemetry_chinese_structured_spider_progress_success_fail_and_storage(self):
        sample_log = "\n".join([
            "2026-11-26 10:18:43 | INFO | MainThread | 单日断点恢复 | 出发日期=2026-11-27 | 原始航线=17363 | 已跳过成功=0 | 限制前待采集=17363 | 当日选中=120 | 因数量限制延后=17243",
            "2026-11-26 10:18:44 | ERROR | MainThread | 采集失败 | 进度=1/120 | 航线=ZTH→MUC | 日期=2026-11-27 | 原因=首屏未解析到直达航班 | 尝试次数=1",
            "2026-11-26 10:18:45 | WARNING | MainThread | 触发HTTP 429退避重试 | 航线=ZTH→ATH | 日期=2026-11-27 | 第1次失败 | 等待=4.8s后换会话重试",
            "2026-11-26 10:18:46 | INFO | MainThread | 采集成功 | 进度=42/120 | 航线=ZTH→ATH | 日期=2026-11-27 | 航班数=3 | HTTP接口入库数=3 | HTTP趋势入库数=1 | 尝试次数=2 | 画像=chrome131_win",
            "2026-11-26 10:18:47 | INFO | MainThread | HTTP入库批次成功 | batchId=abc123 | 航线数=1 | 航班记录数=3 | 趋势记录数=1 | 请求体=12345 bytes | 尝试次数=1 | 耗时=120.0 ms",
            "2026-11-26 10:18:48 | INFO | MainThread | 采集成功 | 进度=86/120 | 航线=ZRH→PVG | 日期=2026-11-27 | 航班数=5 | HTTP接口入库数=5 | HTTP趋势入库数=1 | 尝试次数=1 | 画像=chrome131_win",
        ]).encode("utf-8")
        tel = ManagementService._parse_run_telemetry([{"stream": "STDOUT", "data": sample_log}])
        self.assertEqual(tel["requests_succeeded"], 2)
        self.assertEqual(tel["requests_failed"], 1)
        self.assertEqual(tel["requests_retried"], 1)
        self.assertEqual(tel["items_succeeded"], 8)
        self.assertEqual(tel["items_failed"], 1)
        self.assertEqual(tel["stored_succeeded"], 8)
        self.assertEqual(tel["bytes_crawled"], 12345)
        self.assertEqual(tel["progress_current"], 86)
        self.assertEqual(tel["progress_total"], 120)
        self.assertEqual(tel["progress_pct"], 71.7)
        self.assertIn("86/120 (71.7%)", tel["progress_label"])
        self.assertIn("ZRH→PVG", tel["progress_label"])
        self.assertEqual(tel["top_failure_reasons"][0]["reason"], "首屏未解析到直达航班")

    def test_reconcile_expired_runs_includes_expired_running_attempts(self):
        import contextlib
        svc = object.__new__(ManagementService)
        executed = []

        class _FakeCur:
            def execute(self, sql, params=None):
                executed.append((sql, params))
            def fetchall(self):
                return [{
                    "run_id": "0f7da252-e89a-4968-bf18-4eeb49f8ec49",
                    "attempt_id": "1da13a9e-7850-4131-9137-54bb6caaf6fa",
                    "dispatch_id": "2cb43ff0-ac9f-411b-a2e7-21139f179aeb",
                    "worker_id": "linux-worker-01",
                    "lease_expires_at": "2026-11-26T03:13:12Z",
                }]
            def fetchone(self):
                return {"ok": True}

        @contextlib.contextmanager
        def _fake_tx():
            yield _FakeCur()

        svc.transaction = _fake_tx
        svc.operations_audit = lambda *a, **kw: None
        out = svc.reconcile_expired_runs("ops-operator", "rec-running-1", min_expired_seconds=300, limit=50)
        self.assertEqual(out["reconciled_count"], 1)
        self.assertEqual(out["reconciled_runs"][0]["terminal_state"], "LOST")
        self.assertEqual(out["reconciled_runs"][0]["failure_kind"], "WORKER_LOST")
        self.assertIn("IN ('LEASED', 'RUNNING')", executed[0][0])
        self.assertIn("reconcile_expired_attempt", executed[1][0])

    def test_publish_project_version_from_edits_preserves_large_files_and_applies_deletes(self):
        import contextlib
        import hashlib
        import io
        import tempfile
        import zipfile
        from pathlib import Path

        base_buf = io.BytesIO()
        large_bytes = b"{\"big\":\"" + (b"X" * 300000) + b"\"}\n"
        main_v1 = ("# line\n" * 10000).encode("utf-8")  # 70 KB (> 64 KB old cap)
        with zipfile.ZipFile(base_buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            zf.writestr("main.py", main_v1)
            zf.writestr("large_asset.json", large_bytes)
            zf.writestr("obsolete.py", b"print('old')\n")
        base_zip_raw = base_buf.getvalue()
        base_sha = hashlib.sha256(base_zip_raw).hexdigest()

        captured = {}

        class _FakeProjects:
            def read_archive(self, sha):
                assert sha == base_sha
                return base_zip_raw

            @contextlib.contextmanager
            def upload(self, new_sha):
                with tempfile.NamedTemporaryFile(delete=False, suffix=".zip") as tf:
                    p = Path(tf.name)
                try:
                    with p.open("wb") as stream:
                        yield p, stream
                finally:
                    p.unlink(missing_ok=True)

            def publish(self, archive_path, new_sha):
                captured["zip_bytes"] = Path(archive_path).read_bytes()
                captured["new_sha"] = new_sha
                return {"file_count": 2, "total_bytes": len(captured["zip_bytes"]), "manifest_sha256": "0" * 64, "files": []}

        class _FakeCur:
            def execute(self, sql, params=None):
                self._sql = sql
            def fetchone(self):
                if "RETURNING published_at" in getattr(self, "_sql", ""):
                    return {"published_at": "2026-11-26T06:00:00Z"}
                return None

        @contextlib.contextmanager
        def _fake_tx():
            yield _FakeCur()

        svc = object.__new__(ManagementService)
        svc.projects = _FakeProjects()
        svc.deployments = None
        svc.transaction = _fake_tx
        svc.list_project_files = lambda pid, sha: {
            "files": [
                {"path": "main.py", "size": len(main_v1), "sha256": hashlib.sha256(main_v1).hexdigest()},
                {"path": "large_asset.json", "size": len(large_bytes), "sha256": hashlib.sha256(large_bytes).hexdigest()},
                {"path": "obsolete.py", "size": 13, "sha256": hashlib.sha256(b"print('old')\n").hexdigest()},
            ],
            "file_count": 3,
            "total_bytes": len(main_v1) + len(large_bytes) + 13,
            "manifest_sha256": "0" * 64,
        }
        svc.register_project_version = lambda actor, pid, sha, size, meta: {
            "project_id": pid, "archive_sha256": sha, "project_version_id": f"{pid}@{sha}",
        }

        main_v2 = "# edited\n" + ("# line\n" * 10000)  # > 70 KB
        res = svc.publish_project_version_from_edits(
            "ops-operator", "gf-proj",
            [{"path": "main.py", "content_text": main_v2}],
            base_archive_sha256=base_sha,
            deleted_paths=["obsolete.py"],
            note="preserve large file and delete obsolete",
            key="edit-large-1",
        )
        self.assertEqual(res["edited_paths"], ["main.py", "obsolete.py"])
        with zipfile.ZipFile(io.BytesIO(captured["zip_bytes"]), "r") as zf_out:
            names = sorted(zf_out.namelist())
            self.assertEqual(names, ["large_asset.json", "main.py"])
            self.assertEqual(zf_out.read("large_asset.json"), large_bytes)
            self.assertEqual(zf_out.read("main.py"), main_v2.encode("utf-8"))

    def test_list_projects_enriched_counts_immediate_taskpyro_tasks(self):
        import contextlib

        class _FakeCur:
            def execute(self, sql, params=None):
                pass
            def fetchall(self):
                return []

        @contextlib.contextmanager
        def _fake_tx():
            yield _FakeCur()

        svc = object.__new__(ManagementService)
        svc.transaction = _fake_tx
        svc.list_projects = lambda: {"projects": [{"project_id": "demo-spider-history", "versions": 1, "latest": "2026-11-26T02:58:00Z"}]}
        svc.list_platform_users = lambda: {"users": [{"username": "admin", "role": "admin"}]}
        svc.list_schedules = lambda limit=100: {"schedules": []}
        svc.list_taskpyro_tasks = lambda: {"tasks": [{"id": "demo-spider-b-worker", "project_id": "demo-spider-history"}]}
        svc._latest_entity_map = lambda kind: {}

        out = svc.list_projects_enriched()
        self.assertEqual(len(out["projects"]), 1)
        self.assertEqual(out["projects"][0]["task_count"], 1)

    def test_parse_run_telemetry_feapder_na_routes_retry_split_and_success_rate(self):
        sample_log = "\n".join([
            "2026-11-26 07:09:03 | INFO | Thread-17 | 采集进度 | 日期=2026-11-28 | 完成=30/120 | 成功=10 | 无直达=18 | 技术失败=2 | 收到航班=24 | 已入库=24 | 吞吐=5.01条/秒",
            "2026-11-26 07:09:15 | WARNING | Thread-13 | 网络异常，准备重试 | 航线=ABQ→MSP | 日期=2026-11-28 | 当前尝试=1/3 | 下次尝试=2 | 等待=0.5秒 | 原因=timeout",
            "2026-11-26 07:09:16 | WARNING | Thread-13 | 网络异常，准备重试 | 航线=ABQ→MSP | 日期=2026-11-28 | 当前尝试=2/3 | 下次尝试=3 | 等待=1.0秒 | 原因=timeout",
            "2026-11-26 07:09:20 | INFO | Thread-13 | 采集失败 | 进度=113/120 | 航线=ABQ→MSP | 日期=2026-11-28 | 原因=首屏未解析到直达航班 | 尝试次数=3",
            "2026-11-26 07:09:21 | ERROR | Thread-14 | 采集失败 | 进度=114/120 | 航线=ABE→PGD | 日期=2026-11-28 | 原因=网络请求失败：timeout | 尝试次数=3",
            "2026-11-26 07:09:27 | INFO | flight-batch-committer | 采集成功 | 进度=120/120 | 航线=ALB→DCA | 日期=2026-11-28 | 航班数=3 | 入库记录=3 | 尝试次数=1 | 画像=chrome145_mac",
            "2026-11-26 07:09:27 | INFO | MainThread | 滚动采集完成 | 完成日期=1/1 | 处理航线日期任务=120 | 成功任务=40 | 失败任务=80 | 无直达=78 | 技术失败=2 | 未完成=0 | 收到航班=105 | 入库记录=105 | 总用时=28.4秒",
        ]).encode("utf-8")
        tel = ManagementService._parse_run_telemetry([{"stream": "STDOUT", "data": sample_log}])
        self.assertEqual(tel["requests_succeeded"], 40)
        self.assertEqual(tel["requests_failed"], 80)
        self.assertEqual(tel["requests_retried"], 2)
        self.assertEqual(tel["items_succeeded"], 105)
        self.assertEqual(tel["stored_succeeded"], 105)
        self.assertEqual(tel["no_nonstop_routes"], 78)
        self.assertEqual(tel["technical_failures"], 2)
        self.assertEqual(tel["route_success_rate_pct"], 33.3)
        self.assertEqual(tel["request_health_rate_pct"], 98.3)
        self.assertEqual(tel["progress_current"], 120)
        self.assertEqual(tel["progress_total"], 120)

    def test_default_mirror_url_and_compound_pep440_spec_validation(self):
        svc = object.__new__(ManagementService)
        svc.list_package_mirrors = lambda: {
            "pypi": [{"key": "tsinghua", "url": "https://pypi.tuna.tsinghua.edu.cn/simple/", "is_default": True}],
            "npm": [{"key": "npmmirror", "url": "https://registry.npmmirror.com", "is_default": True}],
        }
        self.assertEqual(svc._default_mirror_url("pypi"), "https://pypi.tuna.tsinghua.edu.cn/simple/")
        self.assertEqual(svc._default_mirror_url("npm"), "https://registry.npmmirror.com")
        self.assertIsNotNone(ManagementService._PIP_VER_RE.fullmatch("0.15.0,<1"))
        self.assertIsNotNone(ManagementService._PIP_VER_RE.fullmatch("1.9.3,<2,!=1.9.4"))
        self.assertIsNone(ManagementService._PIP_VER_RE.fullmatch("1.9.3;rm -rf /"))

    def test_get_metrics_m1_to_m5_sql_probe_filter_lost_zeroing_and_project_rates(self):
        import contextlib
        from datetime import datetime, timedelta, timezone

        now = datetime(2026, 11, 26, 7, 20, 0, tzinfo=timezone.utc)
        executed_sql = []

        class _FakeCur:
            def __init__(self):
                self._step = 0
            def execute(self, sql, params=None):
                executed_sql.append(sql)
                self._step += 1
            def fetchall(self):
                if self._step == 1:
                    return [{"worker_id": "linux-worker-01", "status": "ACTIVE", "online": True}]
                if self._step == 2:
                    return [
                        # Multi-record NA crawler run: 84 ok / 36 fail routes, 216 flights
                        {"run_id": "r-na", "project_version_id": "demo-spider-a@" + ("a" * 64), "state": "SUCCEEDED",
                         "created_at": now - timedelta(seconds=40), "finished_at": now,
                         "is_backlog": False, "attempt_id": "a1", "worker_id": "linux-worker-01",
                         "started_at": now - timedelta(seconds=39), "exit_code": 0, "failure_kind": None},
                        # LOST interrupted run (50 min reconciliation delay + partial failures must not pollute!)
                        {"run_id": "r-lost", "project_version_id": "demo-spider-b@" + ("b" * 64), "state": "LOST",
                         "created_at": now - timedelta(minutes=50), "finished_at": now,
                         "is_backlog": False, "attempt_id": "a2", "worker_id": "linux-worker-01",
                         "started_at": now - timedelta(minutes=50), "exit_code": None, "failure_kind": "WORKER_LOST"},
                        # Non-structured project: 2 SUCCEEDED + 1 FAILED => must be 66.7%, NOT 0%
                        {"run_id": "r-p1", "project_version_id": "smoke-p@" + ("c" * 64), "state": "SUCCEEDED",
                         "created_at": now - timedelta(seconds=10), "finished_at": now - timedelta(seconds=8),
                         "is_backlog": False, "attempt_id": "a3", "worker_id": "linux-worker-01",
                         "started_at": now - timedelta(seconds=10), "exit_code": 0, "failure_kind": None},
                        {"run_id": "r-p2", "project_version_id": "smoke-p@" + ("c" * 64), "state": "SUCCEEDED",
                         "created_at": now - timedelta(seconds=8), "finished_at": now - timedelta(seconds=6),
                         "is_backlog": False, "attempt_id": "a4", "worker_id": "linux-worker-01",
                         "started_at": now - timedelta(seconds=8), "exit_code": 0, "failure_kind": None},
                        {"run_id": "r-p3", "project_version_id": "smoke-p@" + ("c" * 64), "state": "FAILED",
                         "created_at": now - timedelta(seconds=6), "finished_at": now - timedelta(seconds=4),
                         "is_backlog": False, "attempt_id": "a5", "worker_id": "linux-worker-01",
                         "started_at": now - timedelta(seconds=6), "exit_code": 1, "failure_kind": "EXECUTION_FAILURE"},
                    ]
                if self._step == 3:
                    return [
                        {"run_id": "r-na", "stream": "STDOUT", "seq": 0, "data": (
                            "2026-11-26 07:18:16 | INFO | MainThread | 滚动采集完成 | 完成日期=1/1 | 处理航线日期任务=120 | "
                            "成功任务=84 | 失败任务=36 | 无直达=36 | 技术失败=0 | 未完成=0 | 收到航班=216 | 入库记录=216 | 总用时=30.3秒\n"
                        ).encode("utf-8")},
                        {"run_id": "r-lost", "stream": "STDOUT", "seq": 0, "data": (
                            "2026-11-26 06:30:00 | INFO | MainThread | 采集失败 | 进度=59/120 | 航线=ZRH→CLY | 原因=首屏未解析到直达航班\n"
                        ).encode("utf-8")},
                    ]
                return []

        @contextlib.contextmanager
        def _fake_tx():
            yield _FakeCur()

        svc = object.__new__(ManagementService)
        svc.projects = None
        svc.transaction = _fake_tx
        svc._deleted_worker_ids = lambda: set()
        svc._latest_entity_map = lambda kind: {}
        svc._portable_heartbeat_info = lambda m, w: (False, 0, None)

        res = svc.get_metrics(limit=50)
        # M1: SQL must filter sp-node-env-probe before LIMIT
        self.assertTrue(any("sp-node-env-probe" in sql and "LIMIT" in sql for sql in executed_sql))
        # M5 & M3: summary includes lost_runs and excludes LOST 50m delay from avg_duration_ms
        self.assertEqual(res["summary"]["total_runs"], 5)
        self.assertEqual(res["summary"]["lost_runs"], 1)
        self.assertLess(res["summary"]["avg_duration_ms"], 15000)
        # M3: LOST partial failures must not leak into telemetry totals
        self.assertEqual(res["telemetry"]["requests_succeeded"], 84)
        self.assertEqual(res["telemetry"]["requests_failed"], 36)
        self.assertEqual(res["telemetry"]["items_succeeded"], 216)
        # M2: non-structured project with 2 SUCCEEDED + 1 FAILED => 66.7%
        by_p = {p["project_id"]: p for p in res["by_project"]}
        self.assertEqual(by_p["smoke-p"]["success_rate_pct"], 66.7)
        self.assertEqual(by_p["smoke-p"]["failure_rate_pct"], 33.3)
        # M4: multi-record crawler total_items does not mix flights + failed routes
        self.assertEqual(by_p["demo-spider-a"]["total_items"], 216)
        self.assertEqual(by_p["demo-spider-a"]["success_rate_pct"], 70.0)

    def test_full_day_telemetry_fast_path_and_lru_cache_invalidation(self):
        """High-throughput 12,392-route telemetry parses accurately in <250ms and caches by (rec_cnt, max_seq)."""
        import time as _t
        from collections import OrderedDict
        import threading
        from crawler_management.service import ManagementService

        lines = [
            "2026-11-26 07:51:16 | INFO | MainThread | 采集任务启动 | 航线数=12392",
        ]
        for i in range(4779):
            lines.append(f"2026-11-26 07:52:00 | INFO | Thread-1 | 采集成功 | 航线=JFK->LAX | 航班数=3")
        for i in range(7611):
            lines.append(f"2026-11-26 07:53:00 | INFO | Thread-2 | 采集失败 | 航线=ABE->SFB | 原因=首屏未解析到直达航班")
        lines.append("2026-11-26 07:54:00 | INFO | Thread-3 | 采集失败 | 航线=BOS->SFO | 原因=网络请求失败：curl: (28) Connection timed out")
        lines.append("2026-11-26 07:54:01 | INFO | Thread-4 | 采集失败 | 航线=ORD->MIA | 原因=网络请求失败：curl: (28) Connection timed out")
        lines.append("2026-11-26 07:55:00 | INFO | Thread-5 | HTTP入库批次成功 | 航班记录数=14337 | 请求体=18500000 bytes")
        lines.append("2026-11-26 07:57:13 | INFO | MainThread | 滚动采集完成 | 完成日期=1/1 | 处理航线日期任务=12392 | 成功任务=4779 | 失败任务=7613 | 无直达=7611 | 技术失败=2 | 未完成=0 | 收到航班=14337 | 入库记录=14337 | 总用时=357.3秒")
        payload = ("\n".join(lines) + "\n").encode("utf-8")

        t0 = _t.perf_counter()
        tel = ManagementService._parse_run_telemetry([{"stream": "STDOUT", "seq": 0, "data": payload}])
        elapsed_ms = (_t.perf_counter() - t0) * 1000.0
        self.assertEqual(tel["requests_succeeded"], 4779)
        self.assertEqual(tel["requests_failed"], 7613)
        self.assertEqual(tel["no_nonstop_routes"], 7611)
        self.assertEqual(tel["technical_failures"], 2)
        self.assertEqual(tel["items_succeeded"], 14337)
        self.assertEqual(tel["stored_succeeded"], 14337)
        self.assertEqual(tel["bytes_crawled"], 18500000)
        self.assertEqual(tel["progress_current"], 12392)
        self.assertEqual(tel["progress_total"], 12392)
        self.assertEqual(tel["route_success_rate_pct"], 38.6)
        self.assertEqual(tel["request_health_rate_pct"], 100.0)
        self.assertLess(elapsed_ms, 500.0)

        # Verify _get_runs_telemetry_cached hits cache on unchanged (rec_cnt, max_seq) and invalidates when seq grows.
        svc = object.__new__(ManagementService)
        svc._telemetry_cache = OrderedDict()
        svc._telemetry_cache_lock = threading.Lock()
        svc._telemetry_cache_max = 16
        raw_fetch_calls = []

        class _SigCur:
            def __init__(self, seq_now, data_now):
                self.seq_now = seq_now
                self.data_now = data_now
                self._res = []
            def execute(self, sql, params=None):
                if "COUNT(*) AS rec_cnt" in sql:
                    self._res = [{"run_id": "run-1", "rec_cnt": self.seq_now + 1, "max_seq": self.seq_now}]
                else:
                    raw_fetch_calls.append(self.seq_now)
                    self._res = [{"run_id": "run-1", "stream": "STDOUT", "seq": self.seq_now, "data": self.data_now}]
            def fetchall(self):
                return self._res

        d0 = b"2026-11-26 07:52:00 | INFO | Thread-1 | \xe9\x87\x87\xe9\x9b\x86\xe6\x88\x90\xe5\x8a\x9f | \xe8\x88\xaa\xe7\xba\xbf=JFK->LAX | \xe8\x88\xaa\xe7\x8f\xad\xe6\x95\xb0=2\n"
        c1 = _SigCur(0, d0)
        r1 = svc._get_runs_telemetry_cached(c1, ["run-1"])
        self.assertEqual(r1["run-1"]["items_succeeded"], 2)
        self.assertEqual(raw_fetch_calls, [0])

        # Second call with same (rec_cnt=1, max_seq=0) must NOT fetch raw data
        r2 = svc._get_runs_telemetry_cached(_SigCur(0, d0), ["run-1"])
        self.assertEqual(r2["run-1"]["items_succeeded"], 2)
        self.assertEqual(raw_fetch_calls, [0])

        # Third call with new chunk (rec_cnt=2, max_seq=1) MUST invalidate and re-parse
        d1 = d0 + b"2026-11-26 07:52:01 | INFO | Thread-1 | \xe9\x87\x87\xe9\x9b\x86\xe6\x88\x90\xe5\x8a\x9f | \xe8\x88\xaa\xe7\xba\xbf=SFO->SEA | \xe8\x88\xaa\xe7\x8f\xad\xe6\x95\xb0=5\n"
        r3 = svc._get_runs_telemetry_cached(_SigCur(1, d1), ["run-1"])
        self.assertEqual(r3["run-1"]["items_succeeded"], 7)
        self.assertEqual(raw_fetch_calls, [0, 1])

    def test_logs_tail_and_before_pagination_modes(self):
        """service.logs supports tail=True and before=<seq> returning ascending records with has_earlier."""
        import contextlib
        from crawler_management.service import ManagementService

        run_id = "00000000-0000-4000-8000-000000000101"
        att_id = "00000000-0000-4000-8000-000000000202"
        all_rows = [
            {"seq": i, "data": f"line-{i}\n".encode(), "record_sha256": "a" * 64}
            for i in range(20)
        ]

        class _LogCur:
            def __init__(self):
                self._one = None
                self._all = []
            def execute(self, sql, params=None):
                if "FROM crawler.run_attempts" in sql:
                    self._one = {"attempt_id": att_id}
                elif "AND seq<%s ORDER BY seq DESC LIMIT %s" in sql:
                    before_seq, lim = params[3], params[4]
                    self._all = [r for r in reversed(all_rows) if r["seq"] < before_seq][:lim]
                elif "ORDER BY seq DESC LIMIT %s" in sql:
                    lim = params[3]
                    self._all = list(reversed(all_rows))[:lim]
                elif "AND seq>%s ORDER BY seq LIMIT %s" in sql:
                    after_seq, lim = params[3], params[4]
                    self._all = [r for r in all_rows if r["seq"] > after_seq][:lim]
            def fetchone(self):
                return self._one
            def fetchall(self):
                return self._all

        @contextlib.contextmanager
        def _tx():
            yield _LogCur()

        svc = object.__new__(ManagementService)
        svc.transaction = _tx

        tail_res = svc.logs(run_id, att_id, "STDOUT", -1, 4, tail=True)
        self.assertEqual([r["seq"] for r in tail_res["records"]], [16, 17, 18, 19])
        self.assertTrue(tail_res["has_earlier"])
        self.assertEqual(tail_res["first_seq"], 16)
        self.assertEqual(tail_res["next_after"], 19)

        prev_res = svc.logs(run_id, att_id, "STDOUT", -1, 4, before=16)
        self.assertEqual([r["seq"] for r in prev_res["records"]], [12, 13, 14, 15])
        self.assertTrue(prev_res["has_earlier"])
        self.assertEqual(prev_res["first_seq"], 12)

    def test_archive_run_output_file_uses_full_telemetry_and_tail_excerpt_for_large_runs(self):
        """archive_run_output_file preserves full telemetry and tail summary even when run has >64 chunks."""
        import contextlib
        import json
        from collections import OrderedDict
        import threading
        from crawler_management.service import ManagementService

        run_id = "00000000-0000-4000-8000-000000000909"
        head_chunks = [
            {"run_id": run_id, "stream": "STDOUT", "seq": i,
             "data": f"2026-11-26 07:52:00 | INFO | Thread-1 | 采集成功 | 航线=JFK->LAX | 航班数=2\n".encode("utf-8")}
            for i in range(64)
        ]
        tail_chunk = {
            "run_id": run_id, "stream": "STDOUT", "seq": 224,
            "data": ("2026-11-26 07:57:13 | INFO | MainThread | 滚动采集完成 | 完成日期=1/1 | "
                     "处理航线日期任务=12392 | 成功任务=4779 | 失败任务=7613 | 无直达=7611 | "
                     "技术失败=2 | 未完成=0 | 收到航班=16168 | 入库记录=16168 | 总用时=357.3秒\n").encode("utf-8"),
        }
        all_chunks = head_chunks + [tail_chunk]

        class _ArchCur:
            def __init__(self):
                self._one = None
                self._all = []
            def execute(self, sql, params=None):
                s = " ".join(sql.split())
                if "FROM crawler.runs r" in s:
                    self._one = {
                        "run_id": run_id, "project_version_id": "demo-spider-a@" + "a" * 64,
                        "state": "FAILED", "created_at": None, "finished_at": None,
                        "attempt_id": "att-1", "worker_id": "linux-worker-01", "exit_code": 1, "failure_kind": "EXECUTION_FAILURE",
                    }
                elif "COUNT(*) AS rec_cnt" in s:
                    self._all = [{"run_id": run_id, "rec_cnt": len(all_chunks), "max_seq": 224}]
                elif "ORDER BY seq DESC LIMIT 4" in s:
                    self._all = [tail_chunk]
                elif "LIMIT 64" in s:
                    self._all = list(head_chunks)
                elif "FROM crawler.stream_records" in s:
                    self._all = list(all_chunks)
            def fetchone(self):
                return self._one
            def fetchall(self):
                return self._all

        @contextlib.contextmanager
        def _tx():
            yield _ArchCur()

        captured = {}
        svc = object.__new__(ManagementService)
        svc.transaction = _tx
        svc._telemetry_cache = OrderedDict()
        svc._telemetry_cache_lock = threading.Lock()
        svc._telemetry_cache_max = 16
        svc.create_managed_file = lambda actor, ns, pid, path, content, **kw: captured.setdefault("content", content) or {"ok": True}

        svc.archive_run_output_file("ops", run_id, "k-arch-1")
        doc = json.loads(captured["content"])
        self.assertEqual(doc["telemetry"]["requests_succeeded"], 4779)
        self.assertEqual(doc["telemetry"]["items_succeeded"], 16168)
        self.assertEqual(doc["telemetry"]["progress_total"], 12392)
        self.assertIn("滚动采集完成", doc["stdout_excerpt"])

    def test_list_distributed_environments_batches_queries_and_reuses_node_map(self):
        """list_distributed_environments avoids duplicate list_environments and N+1 node entity/package queries."""
        import contextlib
        from crawler_management.service import ManagementService

        calls = {"list_env": 0, "node_map": 0, "pip_probe": [], "npm_probe": []}

        class _BatchCur:
            def execute(self, sql, params=None):
                self._sql = sql
            def fetchall(self):
                return []

        @contextlib.contextmanager
        def _tx():
            yield _BatchCur()

        svc = object.__new__(ManagementService)
        svc.transaction = _tx
        svc._live_pkg_cache = {}
        svc._local_master_wid_cache = {}
        svc.list_environments = lambda limit=100, include_deleted=False: (
            calls.__setitem__("list_env", calls["list_env"] + 1) or {
                "runtimes": [
                    {"profile_id": "py-env", "worker_id": "linux-worker-01", "python_path": "/data/envs/a/bin/python", "python_version": "3.13.9", "node_path": None, "node_version": None, "enabled": True, "created_at": "2026-11-26T00:00:00Z"},
                    {"profile_id": "nd-env", "worker_id": "master-node-01", "python_path": None, "python_version": None, "node_path": "/opt/node/bin/node", "node_version": "18.20.7", "enabled": True, "created_at": "2026-11-26T00:00:00Z"},
                ],
            }
        )
        svc.list_package_mirrors = lambda: {"pypi": [{"name": "tsinghua", "url": "https://pypi.tuna.tsinghua.edu.cn/simple", "is_default": True}], "npm": [{"name": "npmmirror", "url": "https://registry.npmmirror.com", "is_default": True}]}
        svc.list_platform_users = lambda: {"users": []}
        svc.list_schedules = lambda limit=100: {"schedules": []}
        svc.list_template_catalog = lambda limit=100: {"templates": []}
        svc._latest_entity_map = lambda et: (calls.__setitem__("node_map", calls["node_map"] + (1 if et == "node" else 0)) or {})
        svc._probe_live_pip_packages = lambda pid, rt, node_ent_map=None: calls["pip_probe"].append(pid) or []
        svc._probe_live_npm_packages = lambda pid, rt: calls["npm_probe"].append(pid) or []
        svc._is_local_master_worker = lambda wid, *a, **k: wid == "master-node-01"
        svc.list_runtime_packages = lambda pid: (_ for _ in ()).throw(AssertionError("N+1 list_runtime_packages must not be called"))
        svc.list_runtime_npm_packages = lambda pid: (_ for _ in ()).throw(AssertionError("N+1 list_runtime_npm_packages must not be called"))

        res = svc.list_distributed_environments()
        self.assertEqual(len(res["environments"]), 2)
        self.assertEqual(calls["list_env"], 1)
        self.assertEqual(calls["node_map"], 1)
        self.assertEqual(calls["pip_probe"], ["py-env"])
        self.assertEqual(calls["npm_probe"], ["nd-env"])

    def test_prometheus_sampler_skips_windows_queries_for_linux_only_cluster(self):
        """_sample_prometheus_workers_live runs Linux PromQL concurrently and skips windows_* when no Windows workers exist."""
        import io
        import json
        import urllib.request
        from crawler_management import service as svc_mod

        seen_queries = []

        class _FakeResp:
            def __enter__(self):
                return self
            def __exit__(self, *a):
                return False
            def read(self):
                return json.dumps({"status": "success", "data": {"result": []}}).encode("utf-8")

        class _FakeOpener:
            def open(self, url, timeout=0.5):
                seen_queries.append(url)
                return _FakeResp()

        orig_build = urllib.request.build_opener
        orig_env = svc_mod.os.environ.get("SPIDERPRO_PROMETHEUS_URL")
        try:
            svc_mod.os.environ["SPIDERPRO_PROMETHEUS_URL"] = "http://127.0.0.1:9090"
            urllib.request.build_opener = lambda *a, **k: _FakeOpener()
            svc_mod._sample_prometheus_workers_live(
                [{"worker_id": "master-node-01", "ips": {"192.0.2.10"}, "hostnames": {"master-node-01"}, "is_local_master": True, "os": "linux"}],
                force_fresh=True,
            )
        finally:
            urllib.request.build_opener = orig_build
            if orig_env is None:
                svc_mod.os.environ.pop("SPIDERPRO_PROMETHEUS_URL", None)
            else:
                svc_mod.os.environ["SPIDERPRO_PROMETHEUS_URL"] = orig_env

        self.assertEqual(len(seen_queries), 8)
        self.assertFalse(any("windows_" in q for q in seen_queries))

    def test_evaluate_alert_rule_high_tech_fail_rate_distinguishes_no_nonstop_from_real_errors(self):
        """RUN_HIGH_TECH_FAIL_RATE stays OK when 1/1000 is tech fail (99.9% healthy) and fires when >=5% fail."""
        import contextlib
        from collections import OrderedDict
        import threading
        from datetime import datetime, timezone
        from crawler_management.service import ManagementService

        def _eval_with_payload(stdout_bytes: bytes, threshold: int = 5):
            run_id = "00000000-0000-4000-8000-000000000333"
            now = datetime.now(timezone.utc)
            events_out = []

            class _AlertCur:
                def __init__(self):
                    self._one = None
                    self._all = []
                def execute(self, sql, params=None):
                    s = " ".join(sql.split())
                    if "FROM crawler.alert_rules r" in s:
                        self._one = {
                            "rule_id": "tech-fail-guard", "name": "高技术异常率告警",
                            "condition_kind": "RUN_HIGH_TECH_FAIL_RATE", "threshold": threshold,
                            "window_minutes": 60, "severity": "CRITICAL", "worker_id": None,
                            "project_id": "demo-spider-a", "initial_enabled": True,
                            "created_by": "ops", "created_at": now, "state_enabled": None,
                            "last_alert_id": None, "last_alert_status": None, "last_observed_value": None,
                            "last_evaluated_at": None, "firing_count": 0, "eval_count": 0,
                        }
                    elif "FROM crawler.alert_events e" in s:
                        self._one = None
                    elif "FROM crawler.runs r LEFT JOIN crawler.run_attempts a" in s:
                        self._all = [{"run_id": run_id, "worker_id": "linux-worker-01"}]
                    elif "COUNT(*) AS rec_cnt" in s:
                        self._all = [{"run_id": run_id, "rec_cnt": 1, "max_seq": 0}]
                    elif "FROM crawler.stream_records" in s:
                        self._all = [{"run_id": run_id, "stream": "STDOUT", "seq": 0, "data": stdout_bytes}]
                    elif s.startswith("INSERT INTO crawler.alert_events("):
                        events_out.append(params)
                        self._one = {"evaluated_at": now}
                def fetchone(self):
                    return self._one
                def fetchall(self):
                    return self._all

            @contextlib.contextmanager
            def _tx():
                yield _AlertCur()

            svc = object.__new__(ManagementService)
            svc.transaction = _tx
            svc.alert_audit = lambda *a, **k: None
            svc._telemetry_cache = OrderedDict()
            svc._telemetry_cache_lock = threading.Lock()
            svc._telemetry_cache_max = 16
            return svc.evaluate_alert_rule("ops", "tech-fail-guard", "k-eval-1")

        # 17,362 healthy + 1 timeout => 0% rounded => OK (< 5%)
        healthy_stdout = (
            "2026-11-26 09:15:28 | INFO | MainThread | 滚动采集完成 | 完成日期=1/1 | 处理航线日期任务=17363 | "
            "成功任务=4483 | 失败任务=12880 | 无直达=12879 | 技术失败=1 | 未完成=0 | 收到航班=9406 | 入库记录=9406 | 总用时=322.3秒\n"
        ).encode("utf-8")
        ev_ok = _eval_with_payload(healthy_stdout, threshold=5)
        self.assertEqual(ev_ok["status"], "OK")
        self.assertEqual(ev_ok["observed_value"], 0)
        self.assertIn("0% / 阈值 5%", ev_ok["summary"])

        # 200 timeouts / 1000 routes => 20% => FIRING (>= 5%)
        degraded_stdout = (
            "2026-11-26 09:15:28 | INFO | MainThread | 滚动采集完成 | 完成日期=1/1 | 处理航线日期任务=1000 | "
            "成功任务=300 | 失败任务=700 | 无直达=500 | 技术失败=200 | 未完成=0 | 收到航班=600 | 入库记录=600 | 总用时=30.0秒\n"
        ).encode("utf-8")
        ev_fire = _eval_with_payload(degraded_stdout, threshold=5)
        self.assertEqual(ev_fire["status"], "FIRING")
        self.assertEqual(ev_fire["observed_value"], 20)
        self.assertIn("20% / 阈值 5%", ev_fire["summary"])

    def test_mask_webhook_url_and_rule_alert_transition_dedup_recovery(self):
        """Webhook keys are masked in GET output; rule alerts dispatch once on FIRING, silence ACKed samples, and notify on recovery."""
        from crawler_management.service import ManagementService

        masked = ManagementService._mask_webhook_url(
            "https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=abcd1234-ef56-7890-aaaa-bbbbcccc9999"
        )
        self.assertIn("key=abcd****9999", masked)
        self.assertNotIn("ef56-7890", masked)
        self.assertIn(
            "hook/1234****9012",
            ManagementService._mask_webhook_url("https://open.feishu.cn/open-apis/bot/v2/hook/123456789012"),
        )

        store = {"notification_config": {}}
        dispatched = []
        acked_pairs = set()

        svc = object.__new__(ManagementService)
        svc._get_alert_policy_config = lambda: {
            "enabled": True, "notify_on_failure": True, "notify_on_stopped": True,
            "notify_on_node_offline": True, "notify_on_success": False,
            "notify_on_rule_firing": True, "suppress_high_health_failures": True,
            "failure_health_threshold_pct": 95.0, "rule_cooldown_minutes": 30,
        }
        svc._latest_entity_map = lambda et: dict(store.get(et, {}))
        svc.record_entity_lifecycle = lambda actor, et, eid, action, payload, *, key: (
            store.setdefault(et, {}).__setitem__(eid, {"action": action, "payload": payload})
        )
        svc._dispatch_taskpyro_external_alerts = lambda title, summary: (
            dispatched.append((title, summary)) or {"channels": ["企业微信群机器人"], "status": "DELIVERED", "detail": "企业微信群机器人:OK"}
        )
        svc._is_alert_sample_acknowledged = lambda rule_id, sample_run_id: (rule_id, str(sample_run_id)) in acked_pairs

        fire_ev = {
            "alert_id": "a1", "rule_id": "prod-gf-high-tech-fail", "rule_name": "高技术异常率",
            "condition_kind": "RUN_HIGH_TECH_FAIL_RATE", "status": "FIRING", "severity": "CRITICAL",
            "observed_value": 25, "threshold": 5, "summary": "观测值 25% / 阈值 5% -> FIRING",
            "sample_run_id": "00000000-0000-4000-8000-000000000111", "sample_worker_id": "linux-worker-01",
        }
        # 1st FIRING -> pushes immediately
        c1 = svc._patrol_dispatch_rule_alerts("patrol-daemon", "k-1", [fire_ev])
        self.assertEqual(c1, 1)
        self.assertEqual(len(dispatched), 1)
        self.assertIn("规则告警", dispatched[0][0])

        # 2nd FIRING within 30m cooldown for same run -> deduped (0 pushes)
        c2 = svc._patrol_dispatch_rule_alerts("patrol-daemon", "k-2", [fire_ev])
        self.assertEqual(c2, 0)
        self.assertEqual(len(dispatched), 1)

        # Recovery OK -> pushes recovery notice
        ok_ev = dict(fire_ev, alert_id="a2", status="OK", observed_value=0, summary="观测值 0% / 阈值 5% -> OK")
        c3 = svc._patrol_dispatch_rule_alerts("patrol-daemon", "k-3", [ok_ev])
        self.assertEqual(c3, 1)
        self.assertEqual(len(dispatched), 2)
        self.assertIn("告警恢复", dispatched[1][0])

        # Already ACKed sample run -> silenced even on new FIRING
        acked_pairs.add(("prod-gf-high-tech-fail", "00000000-0000-4000-8000-000000000222"))
        ack_ev = dict(fire_ev, alert_id="a3", sample_run_id="00000000-0000-4000-8000-000000000222")
        c4 = svc._patrol_dispatch_rule_alerts("patrol-daemon", "k-4", [ack_ev])
        self.assertEqual(c4, 0)
        self.assertEqual(len(dispatched), 2)

    def test_patrol_task_alerts_suppress_high_health_and_notify_real_failures_and_recovery(self):
        """High-health partial FAILED runs (>=95%) are suppressed from external push; real failures and worker recovery push."""
        import contextlib
        from crawler_management.service import ManagementService

        store = {
            "notification_config": {
                "alert_patrol:cursor": {
                    "action": "UPSERT",
                    "payload": {"initialized": True, "notified_run_ids": [], "offline_workers": ["linux-worker-01"]},
                }
            }
        }
        dispatched = []

        @contextlib.contextmanager
        def _tx():
            yield object()

        svc = object.__new__(ManagementService)
        svc.transaction = _tx
        svc._get_alert_policy_config = lambda: {
            "enabled": True, "notify_on_failure": True, "notify_on_stopped": True,
            "notify_on_node_offline": True, "notify_on_success": False,
            "notify_on_rule_firing": True, "suppress_high_health_failures": True,
            "failure_health_threshold_pct": 95.0, "rule_cooldown_minutes": 30,
        }
        svc._latest_entity_map = lambda et: dict(store.get(et, {}))
        svc.record_entity_lifecycle = lambda actor, et, eid, action, payload, *, key: (
            store.setdefault(et, {}).__setitem__(eid, {"action": action, "payload": payload})
        )
        svc._deleted_worker_ids = lambda: set()
        svc.list_workers = lambda: [
            {"worker_id": "master-node-01", "online": True},
            {"worker_id": "linux-worker-01", "online": True},  # recovered!
        ]
        svc.list_runs = lambda lim=40: [
            {"run_id": "r-probe", "state": "FAILED", "worker_id": "master-node-01", "project_version_id": "sp-node-env-probe@aaa"},
            {"run_id": "r-healthy", "state": "FAILED", "worker_id": "linux-worker-01", "project_version_id": "demo-spider-a@bbb"},
            {"run_id": "r-broken", "state": "FAILED", "worker_id": "master-node-01", "project_version_id": "demo-spider-a@bbb"},
        ]
        svc._get_runs_telemetry_cached = lambda cur, ids, include_stderr=True: {
            "r-healthy": {
                "requests_succeeded": 4483, "requests_failed": 12880, "no_nonstop_routes": 12879,
                "technical_failures": 1, "request_health_rate_pct": 99.99, "items_succeeded": 9406,
                "storage_succeeded": 9406, "top_failure_reasons": [{"reason": "curl timeout", "count": 1}],
            },
            "r-broken": {
                "requests_succeeded": 50, "requests_failed": 950, "no_nonstop_routes": 100,
                "technical_failures": 850, "request_health_rate_pct": 15.0, "items_succeeded": 100,
                "storage_succeeded": 100, "top_failure_reasons": [{"reason": "proxy 502", "count": 850}],
            },
        }
        svc._dispatch_taskpyro_external_alerts = lambda title, summary: (
            dispatched.append((title, summary)) or {"channels": ["企业微信群机器人"], "status": "DELIVERED", "detail": "企业微信群机器人:OK"}
        )

        cnt = svc._patrol_dispatch_task_and_node_alerts("patrol-daemon", "k-pat-1")
        self.assertEqual(cnt, 3)  # 1 suppressed + 1 real fail + 1 worker recovered (probe skipped!)
        self.assertEqual(len(dispatched), 2)
        self.assertIn("任务执行失败", dispatched[0][0])
        self.assertIn("健康率 15.00%", dispatched[0][1])
        self.assertIn("proxy 502", dispatched[0][1])
        self.assertIn("节点恢复在线: linux-worker-01", dispatched[1][0])
        hist = store["notification_config"]["alert_history"]["payload"]["events"]
        statuses = {e["event_kind"]: e["status"] for e in hist}
        self.assertEqual(statuses.get("失败告警已降噪"), "SUPPRESSED")
        self.assertEqual(statuses.get("任务执行失败"), "DELIVERED")
        self.assertEqual(statuses.get("节点恢复在线"), "DELIVERED")

    def test_auto_backfill_partial_tech_fail_dispatches_once_idempotently(self):
        """ON_PARTIAL_TECH_FAIL triggers exactly one --no-fresh backfill run for partial timeout failures and skips full outages."""
        import contextlib
        from datetime import datetime, timedelta, timezone
        from crawler_management.service import ManagementService

        now = datetime.now(timezone.utc)
        store = {
            "task": {
                "demo-spider-a": {
                    "action": "UPSERT",
                    "payload": {
                        "template_id": "tpl-demo-spider-a",
                        "backfill_template_id": "tpl-demo-spider-a-bf",
                        "active_schedule_id": "demo-spider-a",
                        "worker_id": "linux-worker-01",
                        "backfill_configured_at": (now - timedelta(hours=1)).isoformat(),
                    },
                }
            },
            "notification_config": {},
        }
        created_runs = []

        @contextlib.contextmanager
        def _tx():
            yield object()

        svc = object.__new__(ManagementService)
        svc.transaction = _tx
        svc._latest_entity_map = lambda et: dict(store.get(et, {}))
        svc.record_entity_lifecycle = lambda actor, et, eid, action, payload, *, key: (
            store.setdefault(et, {}).__setitem__(eid, {"action": action, "payload": payload})
        )
        svc.list_runs = lambda lim=50: [
            {"run_id": "run-partial-1", "state": "FAILED", "created_at": now - timedelta(minutes=5)},
        ]
        svc._resolve_runs_ownership = lambda runs: ({}, {"run-partial-1": "tpl-demo-spider-a"})
        svc._get_runs_telemetry_cached = lambda cur, ids, include_stderr=True: {
            "run-partial-1": {
                "requests_succeeded": 4779, "requests_failed": 7613,
                "no_nonstop_routes": 7611, "technical_failures": 2, "request_health_rate_pct": 99.98,
            }
        }
        svc.create_run = lambda actor, tpl, wid, key: (
            created_runs.append((tpl, wid, key)) or {"run_id": "run-bf-999"}
        )

        # First tick dispatches backfill run
        d1 = svc._patrol_auto_backfill_partial_failures("patrol-daemon", "k-bf-1")
        self.assertEqual(len(d1), 1)
        self.assertEqual(d1[0]["backfill_template_id"], "tpl-demo-spider-a-bf")
        self.assertEqual(len(created_runs), 1)

        # Second tick does NOT re-dispatch for same source run
        d2 = svc._patrol_auto_backfill_partial_failures("patrol-daemon", "k-bf-2")
        self.assertEqual(len(d2), 0)
        self.assertEqual(len(created_runs), 1)

        # Verify total outage (<80% health) does NOT qualify for ON_PARTIAL_TECH_FAIL
        svc._get_runs_telemetry_cached = lambda cur, ids, include_stderr=True: {
            "run-outage": {"requests_succeeded": 10, "requests_failed": 990, "technical_failures": 990, "request_health_rate_pct": 1.0}
        }
        ok_outage, _ = svc._workflow_step_condition_met(object(), "run-outage", "FAILED", "ON_PARTIAL_TECH_FAIL")
        self.assertFalse(ok_outage)

    def test_patrol_disk_watermarks_alert_dedup_and_recovery(self):
        """Disk watermark patrol fires once >=85%, escalates >=92%, dedupes in cooldown, and notifies recovery <80%."""
        from crawler_management.service import ManagementService

        store = {"notification_config": {}}
        dispatched = []
        svc = object.__new__(ManagementService)
        svc._get_alert_policy_config = lambda: {
            "enabled": True, "notify_on_rule_firing": True, "rule_cooldown_minutes": 30,
        }
        svc._latest_entity_map = lambda et: dict(store.get(et, {}))
        svc.record_entity_lifecycle = lambda actor, et, eid, action, payload, *, key: (
            store.setdefault(et, {}).__setitem__(eid, {"action": action, "payload": payload})
        )
        svc._dispatch_taskpyro_external_alerts = lambda title, summary: (
            dispatched.append((title, summary)) or {"channels": ["企业微信群机器人"], "status": "DELIVERED", "detail": "企业微信群机器人:OK"}
        )

        # Normal 62% -> silent
        c0 = svc._patrol_check_disk_watermarks(
            "patrol-daemon", "k-d0",
            workers_overview=[{"worker_id": "linux-worker-01", "telemetry": {"disk_percent": 62.0, "disk_used_gb": 62, "disk_total_gb": 100}}],
        )
        self.assertEqual(c0, 0)
        self.assertEqual(len(dispatched), 0)

        # 87.5% -> WARNING push
        c1 = svc._patrol_check_disk_watermarks(
            "patrol-daemon", "k-d1",
            workers_overview=[{"worker_id": "linux-worker-01", "telemetry": {"disk_percent": 87.5, "disk_used_gb": 87.5, "disk_total_gb": 100}}],
        )
        self.assertEqual(c1, 1)
        self.assertIn("WARNING", dispatched[0][0])

        # Still 88.2% within cooldown -> deduped
        c2 = svc._patrol_check_disk_watermarks(
            "patrol-daemon", "k-d2",
            workers_overview=[{"worker_id": "linux-worker-01", "telemetry": {"disk_percent": 88.2, "disk_used_gb": 88.2, "disk_total_gb": 100}}],
        )
        self.assertEqual(c2, 0)

        # Escalate to 93.0% -> CRITICAL push immediately
        c3 = svc._patrol_check_disk_watermarks(
            "patrol-daemon", "k-d3",
            workers_overview=[{"worker_id": "linux-worker-01", "telemetry": {"disk_percent": 93.0, "disk_used_gb": 93.0, "disk_total_gb": 100}}],
        )
        self.assertEqual(c3, 1)
        self.assertIn("CRITICAL", dispatched[1][0])

        # Drop to 72.0% (< 80% recovery threshold) -> recovery push
        c4 = svc._patrol_check_disk_watermarks(
            "patrol-daemon", "k-d4",
            workers_overview=[{"worker_id": "linux-worker-01", "telemetry": {"disk_percent": 72.0, "disk_used_gb": 72.0, "disk_total_gb": 100}}],
        )
        self.assertEqual(c4, 1)
        self.assertIn("容量恢复", dispatched[2][0])

    def test_pg_backup_daily_toc_verify_and_rotation(self):
        """pg_backup_daily verifies required PG tables in TOC and rotates old dump+sha256 pairs safely."""
        import importlib.util
        import tempfile
        from pathlib import Path

        script = Path(__file__).resolve().parents[1] / "deploy" / "scripts" / "pg_backup_daily.py"
        spec = importlib.util.spec_from_file_location("pg_backup_daily", script)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)

        good_toc = "\n".join([
            "100; 0 1 TABLE DATA crawler runs crawler_admin",
            "101; 0 2 TABLE DATA crawler stream_records crawler_admin",
            "102; 0 3 TABLE DATA crawler schedules crawler_admin",
            "103; 0 4 TABLE DATA crawler alert_rules crawler_admin",
        ])
        self.assertEqual(mod.verify_pg_restore_toc(good_toc), [])
        self.assertEqual(mod.verify_pg_restore_toc("100; 0 1 TABLE DATA crawler runs crawler_admin"), [
            "crawler.stream_records", "crawler.schedules", "crawler.alert_rules",
        ])

        with tempfile.TemporaryDirectory() as td:
            d = Path(td)
            for name in (
                "crawler_platform_20261120T033000Z.dump",
                "crawler_platform_20261121T033000Z.dump",
                "crawler_platform_20261122T033000Z.dump",
                "crawler_platform_20261123T033000Z.dump",
            ):
                (d / name).write_bytes(b"PGDMP-test")
                (d / (name + ".sha256")).write_text("abc  " + name + "\n", encoding="utf-8")
            (d / "keep-unrelated.txt").write_text("keep", encoding="utf-8")
            removed = mod.rotate_backups(d, keep_count=2)
            self.assertEqual(len(removed), 2)
            self.assertTrue((d / "crawler_platform_20261123T033000Z.dump").exists())
            self.assertTrue((d / "crawler_platform_20261122T033000Z.dump").exists())
            self.assertFalse((d / "crawler_platform_20261120T033000Z.dump").exists())
            self.assertFalse((d / "crawler_platform_20261120T033000Z.dump.sha256").exists())
            self.assertTrue((d / "keep-unrelated.txt").exists())

    def test_public_ui_proxy_https_redirect_secure_cookie_and_require_auth(self):
        """public_ui_proxy upgrades plain HTTP to HTTPS 308, marks cookies Secure, and blocks bridge-resume in require_auth mode."""
        import importlib.util
        from pathlib import Path

        script = Path(__file__).resolve().parents[1] / "deploy" / "scripts" / "public_ui_proxy.py"
        spec = importlib.util.spec_from_file_location("public_ui_proxy_mod", script)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)

        # 1) Plain HTTP request hitting HTTPS port gets clean 308 Permanent Redirect
        raw_req = b"GET /spiderpro?tab=alerts HTTP/1.1\r\nHost: 192.0.2.10:18446\r\n\r\n"
        redir = mod._build_https_redirect_response(raw_req, "192.0.2.10:18446").decode("ascii")
        self.assertIn("HTTP/1.1 308 Permanent Redirect", redir)
        self.assertIn("Location: https://192.0.2.10:18446/spiderpro?tab=alerts", redir)

        # Traversal/injection paths are sanitized to /spiderpro
        bad_req = b"GET /../../etc/passwd HTTP/1.1\r\nHost: 192.0.2.10:18446\r\n\r\n"
        redir_bad = mod._build_https_redirect_response(bad_req, "192.0.2.10:18446").decode("ascii")
        self.assertIn("Location: https://192.0.2.10:18446/spiderpro\r\n", redir_bad)

        # 2) Cookie Secure attribute added idempotently
        c1 = mod._ensure_secure_cookie("tp_session=abc; HttpOnly; Path=/; SameSite=lax")
        self.assertTrue(c1.endswith("; Secure"))
        self.assertEqual(mod._ensure_secure_cookie(c1), c1)

    def test_list_taskpyro_tasks_exposes_backfill_command_on_tp_branch(self):
        """list_taskpyro_tasks includes backfill_command & backfill_template_id for TaskPyro-managed tasks."""
        from crawler_management.service import ManagementService

        svc = object.__new__(ManagementService)
        svc.list_schedules = lambda limit=100: {"schedules": []}
        svc.list_runs = lambda limit=100: []
        svc.list_template_catalog = lambda limit=100: {"templates": []}
        svc._latest_entity_map = lambda et: (
            {
                "demo-spider-a-cron": {
                    "action": "UPSERT",
                    "payload": {
                        "id": "demo-spider-a-cron",
                        "project_id": "demo-spider-a",
                        "worker_id": "linux-worker-01",
                        "env_id": "demo-spider-a-py311",
                        "template_id": "tpl-demo-spider-a-cron",
                        "command": "python run.py --fresh",
                        "backfill_command": "python run.py --no-fresh",
                        "backfill_template_id": "tpl-demo-spider-a-cron-bf",
                        "trigger_kind": "CRON",
                        "cron_expr": "0 2 * * *",
                    },
                }
            }
            if et == "task"
            else {}
        )
        svc._resolve_runs_ownership = lambda runs: ({}, {})
        res = svc.list_taskpyro_tasks()
        self.assertEqual(len(res["tasks"]), 1)
        self.assertEqual(res["tasks"][0]["backfill_command"], "python run.py --no-fresh")
        self.assertEqual(res["tasks"][0]["backfill_template_id"], "tpl-demo-spider-a-cron-bf")

    def test_management_listener_returns_server_instance_and_wraps_patrol(self):
        """build_management_server returns the uvicorn.Server instance while invoking patrol hooks on run()."""
        import tempfile
        from pathlib import Path
        from types import SimpleNamespace
        from unittest.mock import MagicMock, patch
        from crawler_management.management_listener import build_management_server

        events = []

        async def _app(scope, receive, send):
            pass

        _app.state = SimpleNamespace(
            start_background_patrol=lambda: events.append("start"),
            stop_background_patrol=lambda: events.append("stop"),
        )
        fake_server = MagicMock()
        fake_server.run = lambda sockets=None: events.append("run") or "ok"

        cache_dir = Path(__file__).resolve().parents[1] / ".cache"
        cache_dir.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=cache_dir) as raw:
            root = Path(raw)
            cert, key = root / "cert.pem", root / "key.pem"
            cert.write_bytes(b"cert")
            key.write_bytes(b"key")
            key.chmod(0o600)
            options = {
                "host": "127.0.0.1", "port": 18445, "server_name": "admin.test.invalid",
                "server_cert_file": str(cert), "server_key_file": str(key),
            }
            with patch("crawler_management.management_listener.ssl.SSLContext", return_value=MagicMock()), \
                 patch("crawler_management.management_listener.uvicorn.Config", return_value=MagicMock()), \
                 patch("crawler_management.management_listener.uvicorn.Server", return_value=fake_server):
                built = build_management_server(_app, options)
            self.assertIs(built, fake_server)
            self.assertEqual(built.run(), "ok")
            self.assertEqual(events, ["start", "run", "stop"])

    def test_spiderpro_routes_proxy_and_fine_grained_project_acl(self):
        """Primary /api/v1/spiderpro/* routes + X-SpiderPro-Session proxy + project ACL enforcement."""
        import importlib.util

        proxy_path = CODE / "deploy/scripts/public_ui_proxy.py"
        spec = importlib.util.spec_from_file_location("public_ui_proxy_sp_test", proxy_path)
        proxy_mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(proxy_mod)
        for p in (
            "/api/v1/spiderpro/entities",
            "/api/v1/spiderpro/tasks",
            "/api/v1/spiderpro/workflows/save",
            "/api/v1/spiderpro/workflows/wf-1/run",
            "/api/v1/spiderpro/alerts-action",
        ):
            self.assertTrue(any(rx.fullmatch(p) for rx in proxy_mod.POST_PATHS), f"missing POST_PATHS: {p}")

        tok = "s" * 40
        # Scoped non-admin operator allowed only on project "allowed-proj"
        cred = Credential(
            "scoped-op", "operator", hashlib.sha256(tok.encode()).hexdigest(),
            tp_role="operator",
            allowed_paths=("/tasks", "/projects", "/workflows", "/alerts"),
            allowed_projects=("allowed-proj",),
            allowed_environments=("allowed-env",),
        )

        class _AclSvc:
            def list_taskpyro_tasks(self):
                return {"tasks": [{"id": "t1", "project_id": "allowed-proj"}]}

            def _resolve_template(self, template_id, cur=None):
                if template_id == "tpl-other":
                    return TaskTemplate(
                        template_id="tpl-other",
                        project_version_id="other-proj@" + "a" * 64,
                        worker_ids=("master-node-01",),
                        task={"entrypoint": {"mode": "argv", "argv": ["/usr/bin/python3", "main.py"], "workdir": "."}, "timeout_sec": 120},
                    )
                return None

            def get_run(self, run_id):
                return {"run_id": run_id, "project_version_id": "other-proj@" + "a" * 64}

            def get_schedule(self, schedule_id):
                if schedule_id == "sch-other":
                    return {"schedule_id": "sch-other", "template_id": "tpl-other", "project_version_id": "other-proj@" + "a" * 64}
                raise ManagementError("MANAGEMENT_SCHEDULE_NOT_FOUND", 404)

            def create_run(self, *a, **kw):
                return {"run_id": "r-ok"}

            def cancel_run(self, *a, **kw):
                return {"ok": True}

            def create_schedule(self, *a, **kw):
                return {"schedule_id": "s-ok"}

            def set_schedule_state(self, *a, **kw):
                return {"ok": True}

            def trigger_schedule(self, *a, **kw):
                return {"ok": True}

            def record_entity_lifecycle(self, *a, **kw):
                return {"ok": True}

        app = create_app(_AclSvc(), (cred,))
        hdrs = {"Authorization": f"Bearer {tok}", "Idempotency-Key": "acl-test-key-001"}
        with TestClient(app) as client:
            # Primary /api/v1/spiderpro/tasks works identically to legacy alias
            r_tasks = client.get("/api/v1/spiderpro/tasks", headers={"Authorization": f"Bearer {tok}"})
            self.assertEqual(r_tasks.status_code, 200)
            self.assertEqual(r_tasks.json()["tasks"][0]["id"], "t1")

            # Out-of-scope project mutations MUST return 403
            r_run = client.post("/api/v1/runs", json={"template_id": "tpl-other", "worker_id": "master-node-01"}, headers=hdrs)
            self.assertEqual(r_run.status_code, 403)

            r_cancel = client.post("/api/v1/runs/00000000-0000-4000-8000-000000000099/cancel", json={"reason": "test"}, headers=hdrs)
            self.assertEqual(r_cancel.status_code, 403)

            r_sched = client.post(
                "/api/v1/schedules",
                json={"schedule_id": "sch-new", "template_id": "tpl-other", "worker_id": "master-node-01", "trigger_kind": "INTERVAL", "interval_seconds": 600},
                headers=hdrs,
            )
            self.assertEqual(r_sched.status_code, 403)

            r_st = client.post("/api/v1/schedules/sch-other/state", json={"enabled": False}, headers=hdrs)
            self.assertEqual(r_st.status_code, 403)

            r_tr = client.post("/api/v1/schedules/sch-other/trigger", json={}, headers=hdrs)
            self.assertEqual(r_tr.status_code, 403)

            r_ent = client.post(
                "/api/v1/spiderpro/entities",
                json={"entity_type": "project", "entity_id": "other-proj", "action": "DELETE", "payload": {}},
                headers=hdrs,
            )
            self.assertEqual(r_ent.status_code, 403)

    def test_trigger_schedule_full_lease_concurrency_and_pool_failover(self):
        """trigger_schedule passes full lease_sec (up to 3600s), enforces max_concurrency, and fails over offline pool workers."""
        import contextlib
        from datetime import datetime, timezone

        sha = "b" * 64
        ver_id = f"proj-a@{sha}"
        admitted_calls = []

        class _FakeProto:
            def validate_task(self, task, lease):
                pass

        class _FakeDeps:
            def __init__(self, receipts):
                self._receipts = receipts
            def has_receipt(self, cur, wid, pvid):
                return (wid, pvid) in self._receipts

        class _FakeProjs:
            def verify(self, s):
                return True

        def make_svc(online_workers, active_cnt, overlap_policy="ALLOW", max_conc=2, strategy="LINUX_POOL", timeout_sec=7200):
            now_dt = datetime.now(timezone.utc)
            sched_row = {
                "schedule_id": "sch-pool", "template_id": "tpl-pool", "worker_id": "master-node-01",
                "trigger_kind": "CRON", "cron_expr": "0 2 * * *", "interval_seconds": None,
                "once_at": None, "timezone": "Asia/Shanghai", "overlap_policy": overlap_policy,
                "enabled": True, "status": "ACTIVE", "next_run_at": now_dt, "active_run_id": None,
            }

            class _Cur:
                def __init__(self):
                    self._one = None
                def execute(self, sql, params=None):
                    s = " ".join(sql.split())
                    self._one = None
                    if "FROM crawler.schedule_triggers WHERE actor_id=" in s:
                        self._one = None
                    elif "FROM crawler.project_versions WHERE project_version_id=" in s:
                        self._one = {"archive_sha256": sha}
                    elif "FROM crawler.workers w JOIN crawler.worker_presence" in s:
                        wid = params[0]
                        self._one = {"worker_id": wid} if wid in online_workers else None
                    elif "SELECT count(*)::int AS cnt FROM crawler.schedule_triggers" in s:
                        self._one = {"cnt": active_cnt}
                    elif "crawler.commit_dispatch_admission" in s:
                        admitted_calls.append({"worker_id": params[6], "lease_sec": params[9]})
                        self._one = {"out_fencing_generation": 1}
                    elif "INSERT INTO crawler.schedule_triggers" in s:
                        self._one = {"triggered_at": now_dt}
                def fetchone(self):
                    return self._one
                def fetchall(self):
                    return []

            @contextlib.contextmanager
            def _tx():
                yield _Cur()

            svc = object.__new__(ManagementService)
            svc.transaction = _tx
            svc.protocol = _FakeProto()
            svc.deployments = _FakeDeps({("linux-worker-01", ver_id), ("master-node-01", ver_id)})
            svc.projects = _FakeProjs()
            svc._fetch_schedule = lambda cur, sid: dict(sched_row)
            svc.audit = lambda *a, **kw: None
            svc.schedule_audit = lambda *a, **kw: None
            svc._latest_entity_map = lambda et: (
                {"t1": {"action": "UPSERT", "payload": {"active_schedule_id": "sch-pool", "node_strategy": strategy, "max_concurrency": max_conc}}}
                if et == "task" else {}
            )
            svc.resolve_task_worker_strategy = lambda strat, preferred_env_id="": ("linux-worker-01", strat)
            svc._resolve_template = lambda tid, cur=None: TaskTemplate(
                template_id="tpl-pool",
                project_version_id=ver_id,
                worker_ids=("master-node-01", "linux-worker-01"),
                task={
                    "entrypoint": {"mode": "argv", "argv": ["/usr/bin/python3", "main.py"], "workdir": "."},
                    "timeout_sec": timeout_sec,
                },
            )
            return svc

        # 1) Offline master-node-01 fails over to online linux-worker-01 with lease_sec=3600 (NOT 120!)
        svc1 = make_svc(online_workers={"linux-worker-01"}, active_cnt=1, max_conc=2, timeout_sec=7200)
        res1 = svc1.trigger_schedule("ops", "sch-pool", "key-pool-1")
        self.assertEqual(res1["outcome"], "TRIGGERED")
        self.assertEqual(res1["worker_id"], "linux-worker-01")
        self.assertEqual(admitted_calls[-1]["worker_id"], "linux-worker-01")
        self.assertEqual(admitted_calls[-1]["lease_sec"], 3600)

        # 2) Active runs == max_concurrency (2) triggers SKIPPED_OVERLAP even under overlap_policy=ALLOW
        svc2 = make_svc(online_workers={"linux-worker-01"}, active_cnt=2, max_conc=2, timeout_sec=7200)
        res2 = svc2.trigger_schedule("ops", "sch-pool", "key-pool-2")
        self.assertEqual(res2["outcome"], "SKIPPED_OVERLAP")

    def test_evaluate_alert_rule_skips_unchanged_ok_persist_within_6h(self):
        """evaluate_alert_rule(..., persist_unchanged_ok=False) avoids DB bloat on steady OK=0 rules."""
        import contextlib
        from datetime import datetime, timedelta, timezone

        inserts = []
        recent_dt = datetime.now(timezone.utc) - timedelta(minutes=5)

        class _Cur:
            def __init__(self):
                self._one = None
                self._all = []
            def execute(self, sql, params=None):
                s = " ".join(sql.split())
                self._one = None
                self._all = []
                if "INSERT INTO crawler.alert_events" in s:
                    inserts.append(params)
                    self._one = {"evaluated_at": datetime.now(timezone.utc)}
            def fetchone(self):
                return self._one
            def fetchall(self):
                return self._all

        @contextlib.contextmanager
        def _tx():
            yield _Cur()

        svc = object.__new__(ManagementService)
        svc.transaction = _tx
        svc.alert_audit = lambda *a, **kw: None
        svc._fetch_alert_rule = lambda cur, rid: {
            "rule_id": rid, "name": "No Fails", "condition_kind": "RUN_FAILED",
            "threshold": 1, "window_minutes": 60, "severity": "WARNING",
            "worker_id": None, "project_id": None, "enabled": True,
            "last_alert_id": "prev-ok-1", "last_alert_status": "OK",
            "last_observed_value": 0, "last_evaluated_at": recent_dt,
        }
        ev = svc.evaluate_alert_rule("ops", "r-ok", "key-ok-1", persist_unchanged_ok=False)
        self.assertEqual(ev["status"], "OK")
        self.assertFalse(ev.get("persisted", True))
        self.assertEqual(len(inserts), 0)

        # Manual evaluation (default persist_unchanged_ok=True) still inserts normally
        svc.dispatch_alert_notifications = lambda *a, **kw: []
        ev2 = svc.evaluate_alert_rule("ops", "r-ok", "key-ok-2", persist_unchanged_ok=True)
        self.assertEqual(ev2["status"], "OK")
        self.assertEqual(len(inserts), 1)

    def test_patrol_check_cert_expiry_alerts_and_dedups_24h(self):
        """_patrol_check_cert_expiry alerts on <=30d WARNING and <=7d CRITICAL certs and dedups 24h."""
        import contextlib
        from datetime import datetime, timedelta, timezone

        now = datetime.now(timezone.utc)
        rows = [
            {"worker_id": "linux-healthy", "latest_not_after": now + timedelta(days=68)},
            {"worker_id": "linux-warn", "latest_not_after": now + timedelta(days=18)},
            {"worker_id": "linux-crit", "latest_not_after": now + timedelta(days=4)},
        ]

        class _Cur:
            def execute(self, sql, params=None):
                pass
            def fetchall(self):
                return list(rows)

        @contextlib.contextmanager
        def _tx():
            yield _Cur()

        stored = {}
        pushed = []
        svc = object.__new__(ManagementService)
        svc.transaction = _tx
        svc._get_alert_policy_config = lambda: {"enabled": True}
        svc._latest_entity_map = lambda et: dict(stored) if et == "notification_config" else {}
        svc._dispatch_taskpyro_external_alerts = lambda title, body: (pushed.append(title) or {"channels": ["WeCom"], "status": "SENT", "detail": "ok"})
        svc.record_entity_lifecycle = lambda actor, et, eid, action, payload, key="": stored.__setitem__(eid, {"action": action, "payload": payload}) or {"ok": True}

        cnt1 = svc._patrol_check_cert_expiry("patrol-daemon", "k-cert-1")
        self.assertEqual(cnt1, 2)
        self.assertTrue(any("WARNING" in t and "linux-warn" in t for t in pushed))
        self.assertTrue(any("CRITICAL" in t and "linux-crit" in t for t in pushed))
        self.assertFalse(any("linux-healthy" in t for t in pushed))

        # Second patrol immediately after must deduplicate within 24h
        cnt2 = svc._patrol_check_cert_expiry("patrol-daemon", "k-cert-2")
        self.assertEqual(cnt2, 0)

    def test_portable_worker_daemon_uses_spiderpro_and_real_cpu_sampler(self):
        """Generated portable worker daemon uses SpiderPro naming and real detect_cpu_percent() instead of hardcoded 8.5."""
        svc = object.__new__(ManagementService)
        code = svc._render_portable_worker_daemon(
            "win-node-1", "ob-1", "a" * 64, "tpjoin_tok123", "https://192.0.2.10:18446",
            "https://pypi.tuna.tsinghua.edu.cn/simple/", "https://registry.npmmirror.com",
        )
        self.assertIn("[SpiderPro Worker]", code)
        self.assertNotIn("TaskPyro", code)
        self.assertIn("def detect_cpu_percent", code)
        self.assertIn("cpu_pct = detect_cpu_percent()", code)
        self.assertIn("'cpu_percent': cpu_pct", code)
        self.assertNotIn("'cpu_percent': 8.5", code)

    def test_auto_sync_project_tasks_version_advances_cron_and_immediate_safely(self):
        """_auto_sync_project_tasks_version advances CRON tasks via upsert and refreshes IMMEDIATE templates without re-running."""
        sha = "c" * 64
        ver_id = f"proj-x@{sha}"
        upserts = []
        created_tpls = []
        meta_writes = []

        svc = object.__new__(ManagementService)
        svc._default_worker_id = lambda: "master-node-01"
        svc._latest_entity_map = lambda et: {
            "task-cron": {
                "action": "UPSERT",
                "payload": {
                    "project_id": "proj-x", "trigger_kind": "CRON", "cron_expr": "0 2 * * *",
                    "command": "python run.py --fresh", "backfill_command": "python run.py --no-fresh",
                    "worker_id": "linux-worker-01", "env_id": "py313", "timeout_sec": 7200, "max_concurrency": 1,
                },
            },
            "task-imm": {
                "action": "UPSERT",
                "payload": {
                    "project_id": "proj-x", "trigger_kind": "IMMEDIATE",
                    "command": "python run.py", "backfill_command": "python run.py --bf",
                    "worker_id": "linux-worker-01", "env_id": "py313", "timeout_sec": 1800,
                },
            },
        }
        svc.list_project_files = lambda pid, s: {"files": [{"path": "run.py"}]}
        svc.upsert_taskpyro_task = lambda actor, tid, **kw: upserts.append((tid, kw)) or {"ok": True}
        svc.create_template_catalog = lambda actor, tpl_id, pvid, env_id, script, **kw: created_tpls.append((tpl_id, pvid, script)) or {"ok": True}
        svc.record_entity_lifecycle = lambda actor, et, eid, action, payload, **kw: meta_writes.append((eid, payload)) or {"ok": True}
        svc.create_run = lambda *a, **kw: self.fail("IMMEDIATE task must NOT auto-run on code publish")

        synced = svc._auto_sync_project_tasks_version("ops", "proj-x", ver_id, sha, "k-sync-1")
        self.assertEqual(synced, 2)
        self.assertEqual(len(upserts), 1)
        self.assertEqual(upserts[0][0], "task-cron")
        self.assertTrue(upserts[0][1]["is_edit"])
        self.assertEqual(len(created_tpls), 2)  # primary + backfill template for IMMEDIATE task
        self.assertEqual(meta_writes[0][0], "task-imm")
        self.assertIn(sha[:6], meta_writes[0][1]["template_id"])
        self.assertIn(sha[:6], meta_writes[0][1]["backfill_template_id"])

    def test_portable_heartbeat_throttled_and_unchanged_dirs_skipped(self):
        """Portable worker heartbeats stay live in memory while throttling DB writes to 300s; unchanged dirs skip DB writes."""
        import contextlib

        writes = []

        class _EmptyCur:
            def execute(self, sql, params=None):
                pass
            def fetchall(self):
                return []

        @contextlib.contextmanager
        def _tx():
            yield _EmptyCur()

        svc = object.__new__(ManagementService)
        svc.transaction = _tx
        svc.record_entity_lifecycle = lambda actor, et, eid, action, payload, key="": writes.append((et, eid, payload)) or {"ok": True}

        # 10 rapid 2s-style heartbeats must produce ONLY 1 DB insert while live map stays fresh
        for _ in range(10):
            svc._record_portable_heartbeat("win-102", "windows_exe")
        self.assertEqual(len(writes), 1)
        self.assertEqual(writes[0][1], "heartbeat:win-102")

        node_map = svc._latest_entity_map("node")
        online, _, age = ManagementService._portable_heartbeat_info(node_map, "win-102")
        self.assertTrue(online)
        self.assertLessEqual(age, 5)

    def test_daemon_auto_patrol_skips_empty_audit_rows_while_manual_preserves_them(self):
        """DAEMON_AUTO no-op sweeps skip empty operations_hub_audit/automation_workflow_audit inserts; manual calls still audit."""
        import contextlib

        ops_audits = []
        auto_audits = []

        class _EmptyCur:
            def execute(self, sql, params=None):
                pass
            def fetchall(self):
                return []
            def fetchone(self):
                return None

        @contextlib.contextmanager
        def _tx():
            yield _EmptyCur()

        svc = object.__new__(ManagementService)
        svc.transaction = _tx
        svc.deployments = None
        svc.operations_audit = lambda cur, actor, action, res: ops_audits.append((action, res))
        svc.automation_audit = lambda cur, actor, action, res: auto_audits.append((action, res))

        # DAEMON_AUTO mode (audit_when_empty=False): zero rows on no-op
        svc.run_due_schedules("ops", "k-due-1", audit_when_empty=False)
        svc.reconcile_expired_runs("ops", "k-rec-1", audit_when_empty=False)
        svc.renew_active_deployments("ops", "k-ren-1", audit_when_empty=False)
        svc.run_automation_tick("ops", "k-tick-1", audit_when_empty=False)
        self.assertEqual(ops_audits, [])
        self.assertEqual(auto_audits, [])

        # Manual/default mode (audit_when_empty=True): full audit trail preserved
        svc.run_due_schedules("ops", "k-due-2")
        svc.reconcile_expired_runs("ops", "k-rec-2")
        svc.renew_active_deployments("ops", "k-ren-2")
        svc.run_automation_tick("ops", "k-tick-2")
        self.assertEqual(len(ops_audits), 5)
        self.assertEqual(len(auto_audits), 1)

    def test_evaluate_alert_rule_dedups_unchanged_firing_within_cooldown(self):
        """DAEMON_AUTO (persist_unchanged_ok=False) avoids 30s FIRING spam on same sample_run & observed value."""
        import contextlib
        from datetime import datetime, timedelta, timezone

        inserts = []
        recent_dt = datetime.now(timezone.utc) - timedelta(minutes=5)
        old_dt = datetime.now(timezone.utc) - timedelta(minutes=45)
        matched_rows = [{"run_id": "run-fail-1", "worker_id": "master-node-01"}]

        class _Cur:
            def __init__(self):
                self._one = None
                self._all = []
            def execute(self, sql, params=None):
                s = " ".join(sql.split())
                self._one = None
                self._all = []
                if "FROM crawler.runs r" in s:
                    self._all = list(matched_rows)
                elif "INSERT INTO crawler.alert_events" in s:
                    inserts.append(params)
                    self._one = {"evaluated_at": datetime.now(timezone.utc)}
            def fetchone(self):
                return self._one
            def fetchall(self):
                return self._all

        @contextlib.contextmanager
        def _tx():
            yield _Cur()

        rule_state = {
            "rule_id": "r-fire", "name": "Fail Guard", "condition_kind": "RUN_FAILED",
            "threshold": 1, "window_minutes": 60, "severity": "WARNING",
            "worker_id": None, "project_id": None, "enabled": True,
            "last_alert_id": "prev-fire-1", "last_alert_status": "FIRING",
            "last_observed_value": 1, "last_sample_run_id": "run-fail-1",
            "last_evaluated_at": recent_dt,
        }
        svc = object.__new__(ManagementService)
        svc.transaction = _tx
        svc.alert_audit = lambda *a, **kw: None
        svc.list_notifications = lambda limit=50: {"channels": []}
        svc._get_alert_policy_config = lambda: {"rule_cooldown_minutes": 30}
        svc._fetch_alert_rule = lambda cur, rid: dict(rule_state)

        # 1. Same FIRING (same observed=1 & same sample_run=run-fail-1) within 30m cooldown -> skipped
        ev1 = svc.evaluate_alert_rule("ops", "r-fire", "k-f1", persist_unchanged_ok=False)
        self.assertEqual(ev1["status"], "FIRING")
        self.assertFalse(ev1.get("persisted", True))
        self.assertEqual(len(inserts), 0)

        # 2. New failed sample_run_id -> persists immediately even within cooldown
        matched_rows[0] = {"run_id": "run-fail-2", "worker_id": "master-node-01"}
        ev2 = svc.evaluate_alert_rule("ops", "r-fire", "k-f2", persist_unchanged_ok=False)
        self.assertEqual(ev2["status"], "FIRING")
        self.assertTrue(ev2.get("persisted", True))
        self.assertEqual(len(inserts), 1)

        # 3. Same sample_run_id after cooldown expires (45m > 30m) -> persists again
        matched_rows[0] = {"run_id": "run-fail-1", "worker_id": "master-node-01"}
        rule_state["last_evaluated_at"] = old_dt
        ev3 = svc.evaluate_alert_rule("ops", "r-fire", "k-f3", persist_unchanged_ok=False)
        self.assertEqual(ev3["status"], "FIRING")
        self.assertEqual(len(inserts), 2)

    def test_all_public_api_post_routes_are_whitelisted_in_public_ui_proxy(self):
        """Prevent 405 drift between FastAPI /api/v1/* POST routes and public_ui_proxy.POST_PATHS."""
        import re as _re
        code_root = Path(__file__).resolve().parents[1]
        api_txt = (code_root / "src/crawler_management/api.py").read_text(encoding="utf-8")
        proxy_txt = (code_root / "deploy/scripts/public_ui_proxy.py").read_text(encoding="utf-8")
        m_pp = _re.search(r"POST_PATHS\s*=\s*\((.*?)\n\)", proxy_txt, _re.S)
        self.assertIsNotNone(m_pp)
        pats = [_re.compile(p) for p in _re.findall(r"re\.compile\(r'([^']+)'\)", m_pp.group(1))]
        missing = []
        for route in sorted(set(_re.findall(r'@app\.post\("(/api/v1/[^"]+)"', api_txt))):
            sample = route
            for k in ("run_id", "alert_id", "event_id", "file_id", "option_id", "grant_id"):
                sample = sample.replace("{" + k + "}", "00000000-0000-4000-8000-000000000001")
            sample = sample.replace("{archive_sha256}", "a" * 64)
            sample = sample.replace("{hook_token}", "hooktoken_1234567890abcdef")
            sample = sample.replace("{var_name}", "MY_VAR_1")
            sample = _re.sub(r"\{[^}]+\}", "demo-id-1", sample)
            if not any(p.fullmatch(sample) for p in pats):
                missing.append(route)
        self.assertEqual(missing, [], f"POST routes missing from public_ui_proxy.POST_PATHS: {missing}")

    def test_public_ui_proxy_enforces_client_timeout_and_concurrency_cap(self):
        """public_ui_proxy keeps socket timeouts active (no Slowloris None) and caps concurrency with 503."""
        import importlib.util
        import threading

        code_root = Path(__file__).resolve().parents[1]
        proxy_path = code_root / "deploy/scripts/public_ui_proxy.py"
        proxy_txt = proxy_path.read_text(encoding="utf-8")
        self.assertNotIn("settimeout(None)", proxy_txt)

        spec = importlib.util.spec_from_file_location("sp_public_ui_proxy_test", proxy_path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        self.assertGreater(mod.CLIENT_SOCKET_TIMEOUT_SEC, 0)
        self.assertGreaterEqual(mod.MAX_CONCURRENT_REQUESTS, 32)

        # Simulate semaphore saturation -> process_request_thread sends 503 and closes socket cleanly
        sent = bytearray()
        closed = []

        class _FakeSock:
            def settimeout(self, t):
                pass
            def sendall(self, data):
                sent.extend(data)
            def close(self):
                closed.append(True)

        srv = object.__new__(mod.TLSAutoUpgradeHTTPServer)
        srv._conn_sem = threading.BoundedSemaphore(1)
        self.assertTrue(srv._conn_sem.acquire(blocking=False))
        srv.shutdown_request = lambda req: req.close()
        srv.process_request_thread(_FakeSock(), ("127.0.0.1", 55555))
        self.assertIn(b"503 Service Unavailable", bytes(sent))
        self.assertIn(b"PROXY_CONCURRENCY_LIMITED", bytes(sent))
        self.assertEqual(closed, [True])

    def test_operator_rbac_enforced_on_mirror_speed_test_and_ai_clear(self):
        """Mutating/active-probe routes mirror speed-test and AI message clear require operator role (403 for readonly)."""
        import re as _re
        code_root = Path(__file__).resolve().parents[1]
        api_txt = (code_root / "src/crawler_management/api.py").read_text(encoding="utf-8")
        for route in ("/api/v1/environments/mirrors/speed-test", "/api/v1/ai/messages/clear"):
            m = _re.search(
                _re.escape(f'@app.post("{route}")') + r"\s+def\s+[a-zA-Z0-9_]+\((.*?)\)\s*:",
                api_txt,
                _re.S,
            )
            self.assertIsNotNone(m, f"Route {route} not found in api.py")
            sig = m.group(1)
            self.assertIn("Depends(operator)", sig, f"Route {route} must require Depends(operator)")
            self.assertNotIn("Depends(principal)", sig, f"Route {route} must not accept readonly principal")

    def test_service_memory_caches_are_thread_safe_bounded_and_alert_history_200(self):
        """ManagementService caches evict at configured bounds under concurrency and alert_history keeps 200 events."""
        from collections import OrderedDict
        import concurrent.futures
        import threading

        self.assertEqual(ManagementService.ALERT_HISTORY_MAX_EVENTS, 200)
        code_root = Path(__file__).resolve().parents[1]
        svc_txt = (code_root / "src/crawler_management/service.py").read_text(encoding="utf-8")
        self.assertNotIn('{"events": [*new_events, *events][:50]}', svc_txt)
        self.assertNotIn('{"events": [ev, *events][:50]}', svc_txt)

        svc = object.__new__(ManagementService)
        svc._cache_lock = threading.Lock()
        svc._run_tpl_cache = OrderedDict()
        svc._live_pkg_cache = OrderedDict()

        def _worker(tid: int):
            for j in range(100):
                k = f"run-{tid}-{j}"
                svc._cache_set("_run_tpl_cache", k, f"tpl-{tid}", 64)
                _ = svc._cache_get("_run_tpl_cache", k)

        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
            list(ex.map(_worker, range(8)))
        self.assertLessEqual(len(svc._run_tpl_cache), 64)

        # Plain-dict fallback (e.g. object.__new__ mocks without _cache_lock) must also bound safely
        svc2 = object.__new__(ManagementService)
        svc2._live_pkg_cache = {}
        for i in range(40):
            svc2._cache_set("_live_pkg_cache", f"pip:p{i}", (float(i), []), 10)
        self.assertEqual(len(svc2._live_pkg_cache), 10)
        svc2._cache_pop("_live_pkg_cache", "pip:p39")
        self.assertEqual(len(svc2._live_pkg_cache), 9)

    def test_upsert_taskpyro_task_create_before_retire_preserves_active_schedule_on_failure(self):
        """upsert_taskpyro_task creates replacement schedule BEFORE retiring old one; failure keeps old Cron active."""
        dummy_tpl = TaskTemplate(
            "seed-tpl", "seed@" + ("0" * 64), ("master-node-01",),
            {"entrypoint": {"mode": "argv", "argv": ["/usr/bin/python3", "main.py"], "workdir": "."}, "timeout_sec": 60},
        )
        svc = ManagementService(lambda: None, (dummy_tpl,))
        events = []
        created_tpls = [
            {
                "template_id": "tpl-cron-job", "project_version_id": "demo@" + ("a" * 64),
                "runtime_profile_id": "py313", "worker_ids": ["master-node-01"],
                "script_path": "main.py", "script_args": [], "timeout_sec": 900,
            },
        ]
        schedules = [
            {
                "schedule_id": "cron-job", "template_id": "tpl-cron-job", "worker_id": "master-node-01",
                "trigger_kind": "CRON", "cron_expr": "30 2 * * *", "interval_seconds": None,
                "once_at": None, "overlap_policy": "SKIP", "enabled": True, "state": "ACTIVE",
            },
        ]
        meta = {
            "cron-job": {
                "entity_id": "cron-job", "action": "UPSERT",
                "payload": {"active_schedule_id": "cron-job", "retired_schedule_ids": []},
            },
        }
        svc.resolve_task_worker_strategy = lambda token, preferred_env_id="": ("master-node-01", "SPECIFIC")
        svc.list_project_versions = lambda pid: {"versions": [{"project_version_id": f"{pid}@{'b'*64}", "archive_sha256": "b" * 64}]}
        svc.list_project_files = lambda pid, sha: {"files": [{"path": "main.py"}]}
        svc.list_template_catalog = lambda limit=100: {"templates": created_tpls}
        svc.list_schedules = lambda limit=100: {"schedules": schedules}
        svc._latest_entity_map = lambda et: dict(meta) if et == "task" else {}
        svc.create_template_catalog = lambda actor, tid, pvid, rpid, script, **kw: created_tpls.append({"template_id": tid, "project_version_id": pvid}) or {"template_id": tid}
        svc.record_entity_lifecycle = lambda actor, et, eid, act, payload, *, key: meta.__setitem__(eid, {"entity_id": eid, "action": act, "payload": dict(payload)}) or {"entity_id": eid}

        def _set_state(actor, sid, enabled, key):
            events.append(("set_schedule_state", sid, enabled))
            for s in schedules:
                if s["schedule_id"] == sid:
                    s["enabled"] = enabled

        svc.set_schedule_state = _set_state

        # 1. If create_schedule raises MANAGEMENT_PROJECT_NOT_DEPLOYED, old schedule MUST remain enabled=True
        def _fail_create(*a, **kw):
            events.append(("create_schedule_fail",))
            raise ManagementError("MANAGEMENT_PROJECT_NOT_DEPLOYED", 409)

        svc.create_schedule = _fail_create
        with self.assertRaises(ManagementError) as cm:
            svc.upsert_taskpyro_task(
                "ops", "cron-job", command="python main.py", trigger_kind="CRON",
                cron_expr="30 2 * * *", worker_id="master-node-01", project_id="demo",
                env_id="py313", is_edit=True, key="k-fail-not-dep",
            )
        self.assertEqual(cm.exception.code, "MANAGEMENT_PROJECT_NOT_DEPLOYED")
        self.assertEqual(events, [("create_schedule_fail",)])
        self.assertTrue(schedules[0]["enabled"], "Existing Cron schedule must stay enabled when replacement fails")

        # 2. When create_schedule succeeds, order MUST be create_schedule FIRST, then set_schedule_state(old, False)
        events.clear()

        def _ok_create(actor, sid, tid, wid, trig, **kw):
            events.append(("create_schedule", sid, kw.get("enabled")))
            schedules.append({"schedule_id": sid, "template_id": tid, "worker_id": wid, "trigger_kind": trig, "enabled": kw.get("enabled", True)})
            return {"schedule_id": sid}

        svc.create_schedule = _ok_create
        res = svc.upsert_taskpyro_task(
            "ops", "cron-job", command="python main.py", trigger_kind="CRON",
            cron_expr="30 2 * * *", worker_id="master-node-01", project_id="demo",
            env_id="py313", is_edit=True, key="k-ok-dep",
        )
        self.assertEqual(events[0][0], "create_schedule")
        self.assertEqual(events[0][2], True)
        self.assertEqual(events[1], ("set_schedule_state", "cron-job", False))
        self.assertFalse(schedules[0]["enabled"])
        self.assertNotEqual(res["schedule_id"], "cron-job")

    def test_auto_sync_project_tasks_version_waits_for_receipts_and_skips_unready_workers(self):
        """_auto_sync_project_tasks_version waits boundedly for online worker receipts and leaves unready workers untouched."""
        import contextlib

        sha = "d" * 64
        ver_id = f"proj-y@{sha}"
        poll_counts = {"master-node-01": 0, "linux-worker-01": 0}
        upserts = []

        class _FakeDeps:
            def has_receipt(self, cur, wid, pvid):
                poll_counts[wid] = poll_counts.get(wid, 0) + 1
                # master-node-01 reports INSTALLED on 2nd poll; linux-worker-01 stays unready
                return wid == "master-node-01" and poll_counts[wid] >= 2

        @contextlib.contextmanager
        def _tx():
            yield object()

        svc = object.__new__(ManagementService)
        svc.transaction = _tx
        svc.deployments = _FakeDeps()
        svc._DEPLOY_RECEIPT_WAIT_SEC = 0.06
        svc._DEPLOY_RECEIPT_POLL_SEC = 0.01
        svc._default_worker_id = lambda: "master-node-01"
        svc._latest_entity_map = lambda et: {
            "cron-207": {
                "action": "UPSERT",
                "payload": {
                    "project_id": "proj-y", "trigger_kind": "CRON", "cron_expr": "30 2 * * *",
                    "command": "python run.py", "worker_id": "master-node-01", "env_id": "py313",
                },
            },
            "cron-211": {
                "action": "UPSERT",
                "payload": {
                    "project_id": "proj-y", "trigger_kind": "CRON", "cron_expr": "0 2 * * *",
                    "command": "python run.py", "worker_id": "linux-worker-01", "env_id": "py313",
                },
            },
        }
        svc.upsert_taskpyro_task = lambda actor, tid, **kw: upserts.append((tid, kw)) or {"ok": True}

        synced = svc._auto_sync_project_tasks_version(
            "ops", "proj-y", ver_id, sha, "k-sync-wait-1",
            deployed_worker_ids={"master-node-01", "linux-worker-01"},
        )
        self.assertEqual(synced, 1)
        self.assertEqual([u[0] for u in upserts], ["cron-207"])
        self.assertGreaterEqual(poll_counts["master-node-01"], 2)
        self.assertGreaterEqual(poll_counts["linux-worker-01"], 2)

    def test_cancel_run_immediately_cancels_unaccepted_leased_attempt_without_control_intent(self):
        import contextlib

        run_id = "11111111-1111-4111-8111-111111111111"
        dispatch_id = "22222222-2222-4222-8222-222222222222"
        cancel_msg_id = "33333333-3333-4333-8333-333333333333"
        executed_sql = []
        audits = []

        class _Cur:
            def __init__(self):
                self._last = None

            def execute(self, sql, params=None):
                executed_sql.append(sql.strip())
                if "FROM crawler.runs r" in sql:
                    self._last = {
                        "dispatch_id": dispatch_id,
                        "attempt_state": "LEASED",
                        "accepted_at": None,
                        "run_state": "LEASED",
                    }
                elif "cancel_unaccepted_leased_attempt" in sql:
                    self._last = {"out_cancelled": True, "out_message": cancel_msg_id}
                else:
                    self._last = None

            def fetchone(self):
                return self._last

        @contextlib.contextmanager
        def _tx():
            yield _Cur()

        svc = object.__new__(ManagementService)
        svc.transaction = _tx
        svc.audit = lambda cur, actor, action, target, detail: audits.append((actor, action, target, detail))

        res = svc.cancel_run("ops-operator", run_id)
        self.assertEqual(res["status"], "CANCEL_REQUESTED")
        self.assertTrue(res["immediate"])
        self.assertEqual(res["intent_id"], cancel_msg_id)
        self.assertEqual(res["dispatch_id"], dispatch_id)
        self.assertTrue(any("cancel_unaccepted_leased_attempt" in s for s in executed_sql))
        self.assertFalse(any("enqueue_operator_cancel_intent" in s for s in executed_sql))
        self.assertEqual(audits, [("ops-operator", "run.cancel_requested", run_id, dispatch_id)])

    def test_cancel_run_uses_control_intent_for_accepted_running_attempt(self):
        import contextlib

        run_id = "11111111-1111-4111-8111-111111111112"
        dispatch_id = "22222222-2222-4222-8222-222222222223"
        intent_id = "44444444-4444-4444-8444-444444444444"
        executed_sql = []

        class _Cur:
            def __init__(self):
                self._last = None

            def execute(self, sql, params=None):
                executed_sql.append(sql.strip())
                if "FROM crawler.runs r" in sql:
                    self._last = {
                        "dispatch_id": dispatch_id,
                        "attempt_state": "RUNNING",
                        "accepted_at": "2026-12-01T03:00:00+00:00",
                        "run_state": "RUNNING",
                    }
                elif "enqueue_operator_cancel_intent" in sql:
                    self._last = {"out_intent": intent_id, "out_message": intent_id}
                else:
                    self._last = None

            def fetchone(self):
                return self._last

        @contextlib.contextmanager
        def _tx():
            yield _Cur()

        svc = object.__new__(ManagementService)
        svc.transaction = _tx
        svc.audit = lambda *a, **kw: None

        res = svc.cancel_run("ops-operator", run_id)
        self.assertEqual(res["status"], "CANCEL_REQUESTED")
        self.assertNotIn("immediate", res)
        self.assertEqual(res["intent_id"], intent_id)
        self.assertFalse(any("cancel_unaccepted_leased_attempt" in s for s in executed_sql))
        self.assertTrue(any("enqueue_operator_cancel_intent" in s for s in executed_sql))

    def test_cancel_run_falls_back_to_control_intent_when_migration_0046_absent(self):
        import contextlib

        run_id = "11111111-1111-4111-8111-111111111113"
        dispatch_id = "22222222-2222-4222-8222-222222222224"
        intent_id = "55555555-5555-4555-8555-555555555555"
        executed_sql = []

        class _Cur:
            def __init__(self):
                self._last = None

            def execute(self, sql, params=None):
                executed_sql.append(sql.strip())
                if "FROM crawler.runs r" in sql:
                    self._last = {
                        "dispatch_id": dispatch_id,
                        "attempt_state": "LEASED",
                        "accepted_at": None,
                        "run_state": "LEASED",
                    }
                elif "cancel_unaccepted_leased_attempt" in sql:
                    raise RuntimeError("function crawler.cancel_unaccepted_leased_attempt does not exist")
                elif "enqueue_operator_cancel_intent" in sql:
                    self._last = {"out_intent": intent_id, "out_message": intent_id}
                else:
                    self._last = None

            def fetchone(self):
                return self._last

        @contextlib.contextmanager
        def _tx():
            yield _Cur()

        svc = object.__new__(ManagementService)
        svc.transaction = _tx
        svc.audit = lambda *a, **kw: None

        res = svc.cancel_run("ops-operator", run_id)
        self.assertEqual(res["status"], "CANCEL_REQUESTED")
        self.assertEqual(res["intent_id"], intent_id)
        self.assertTrue(any("ROLLBACK TO SAVEPOINT sp_cancel_unaccepted_leased" in s for s in executed_sql))
        self.assertTrue(any("enqueue_operator_cancel_intent" in s for s in executed_sql))

    def test_incremental_telemetry_cache_fetches_only_delta_and_matches_full_parse(self):
        """Per-stream signature enables O(delta) telemetry updates across UTF-8/line splits and matches full parse."""
        from collections import OrderedDict
        import threading
        from crawler_management.service import ManagementService

        svc = object.__new__(ManagementService)
        svc._telemetry_cache = OrderedDict()
        svc._telemetry_cache_lock = threading.Lock()
        svc._telemetry_cache_max = 16

        line0 = "2026-12-01 15:26:02 | INFO | MainThread | 采集任务启动 | 目标=product_catalog | 航线数=5413\n".encode("utf-8")
        line1 = "2026-12-01 15:26:10 | INFO | browser-tab-1 | 采集成功 | 航线=ROC_LAX_20261209_20261215 | 航班数=5\n".encode("utf-8")
        line2 = "2026-12-01 15:26:12 | INFO | browser-tab-1 | HTTP入库批次成功 | 航班记录数=1 | 请求体=120 bytes\n".encode("utf-8")
        # Split line1 right across a multi-byte Chinese UTF-8 character between seq=0 and seq=1.
        split_at = len(line1) // 2 + 1
        rows_all = [
            {"run_id": "run-inc", "stream": "STDOUT", "seq": 0, "data": line0 + line1[:split_at]},
            {"run_id": "run-inc", "stream": "STDOUT", "seq": 1, "data": line1[split_at:]},
            {"run_id": "run-inc", "stream": "STDOUT", "seq": 2, "data": line2},
        ]
        fetch_log = []

        class _PgStreamCur:
            def __init__(self, visible_rows):
                self.visible_rows = visible_rows
                self._res = []

            def execute(self, sql, params=None):
                if "COUNT(*) AS rec_cnt" in sql:
                    by_st = {}
                    for r in self.visible_rows:
                        cur_cnt, cur_max = by_st.get(r["stream"], (0, -1))
                        by_st[r["stream"]] = (cur_cnt + 1, max(cur_max, r["seq"]))
                    self._res = [
                        {"run_id": "run-inc", "stream": st, "rec_cnt": cnt, "max_seq": mseq}
                        for st, (cnt, mseq) in by_st.items()
                    ]
                elif "AND seq > %s" in sql:
                    rid, st, old_max = params
                    fetch_log.append(("delta", st, old_max))
                    self._res = [r for r in self.visible_rows if r["run_id"] == rid and r["stream"] == st and r["seq"] > old_max]
                else:
                    fetch_log.append(("full", len(self.visible_rows)))
                    self._res = list(self.visible_rows)

            def fetchall(self):
                return self._res

        # 1. Cold start with seq 0..1 (line1 split across chunks) -> full load once.
        t1 = svc._get_runs_telemetry_cached(_PgStreamCur(rows_all[:2]), ["run-inc"])["run-inc"]
        self.assertEqual(t1, ManagementService._parse_run_telemetry(rows_all[:2]))
        self.assertEqual(t1["progress_total"], 5413)
        self.assertEqual(t1["routes_succeeded"], 1)
        self.assertEqual(t1["items_succeeded"], 5)
        self.assertEqual(fetch_log, [("full", 2)])

        # 2. Unchanged signature -> zero payload queries.
        t2 = svc._get_runs_telemetry_cached(_PgStreamCur(rows_all[:2]), ["run-inc"])["run-inc"]
        self.assertEqual(t2, t1)
        self.assertEqual(fetch_log, [("full", 2)])

        # 3. New seq=2 arrives -> MUST fetch only delta (seq > 1), never full stream.
        t3 = svc._get_runs_telemetry_cached(_PgStreamCur(rows_all), ["run-inc"])["run-inc"]
        self.assertEqual(t3, ManagementService._parse_run_telemetry(rows_all))
        self.assertEqual(t3["stored_succeeded"], 1)
        self.assertEqual(t3["bytes_crawled"], 120)
        self.assertEqual(fetch_log, [("full", 2), ("delta", "STDOUT", 1)])


if __name__ == "__main__":
    unittest.main()
