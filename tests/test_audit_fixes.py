"""Regression tests for task collection, auto-lease, scheduling, backfill, and Add-Worker fixes."""
from __future__ import annotations

import base64
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import hashlib
import importlib.util
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
import zipfile

CODE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CODE / "src"))

from crawler_management.service import (
    ManagementError,
    ManagementService,
    _build_worker_agent_config,
    _detect_master_http_url,
    digest,
)

GO_WORKER_AGENT_ALLOWED_KEYS = {
    "project_sync",
    "controls_enabled",
    "control_file",
    "service_name",
    "service_stop_seconds",
    "managed_projects_enabled",
    "project_root",
    "project_versions_file",
    "run_root",
    "runtime_executables",
    "managed_runtime_dir",
    "interactive_pipe",
    "interactive_runner_sid",
    "journal_file",
    "execution_enabled",
    "streaming_enabled",
    "worker_id",
    "gateway_address",
    "server_name",
    "ca_cert_file",
    "client_cert_file",
    "client_key_file",
    "heartbeat_seconds",
    "backoff_initial_ms",
    "backoff_max_ms",
    "dial_seconds",
    "accepted_seconds",
    "max_concurrent_tasks",
    "max_reconnects",
}

GO_PROJECT_SYNC_ALLOWED_KEYS = {
    "base_url",
    "server_name",
    "staging_root",
    "poll_seconds",
    "timeout_seconds",
    "max_versions",
}


class AuditFixesRegressionTests(unittest.TestCase):
    def test_0047_migration_guards_zombie_renewal_storm_and_decommission(self):
        sql = (CODE / "migrations/0047_auto_lease_and_worker_lifecycle.sql").read_text(encoding="utf-8")
        self.assertIn("CREATE OR REPLACE FUNCTION crawler.find_leases_needing_renewal", sql)
        self.assertIn("c.lease_expires_at < (c.task_deadline + interval '30 seconds')", sql)
        self.assertIn("FROM crawler.lease_control_commands lc", sql)
        self.assertIn("FROM crawler.execution_control_receipts cr", sql)
        self.assertIn(") < 2", sql)
        self.assertIn("CREATE FUNCTION crawler.decommission_worker_node(", sql)
        self.assertIn("worker.registry.certificate_revoked", sql)
        self.assertIn("worker.bootstrap.completed", sql)
        self.assertIn("worker.journal.maintained", sql)
        self.assertIn("worker.decommissioned", sql)

    def test_run_automation_tick_retries_with_manual_preserve_and_caps_at_max_retries(self):
        svc = object.__new__(ManagementService)
        now = datetime.now(timezone.utc)
        sid = "sched-retry-1"
        run1 = "11111111-1111-4111-8111-111111111111"
        run2 = "22222222-2222-4222-8222-222222222222"
        run3 = "33333333-3333-4333-8333-333333333333"

        sched_row = {
            "schedule_id": sid,
            "template_id": "tpl-1",
            "project_version_id": "p@1",
            "worker_id": "w-1",
            "trigger_kind": "CRON",
            "cron_expr": "0 2 * * *",
            "interval_seconds": None,
            "once_at": None,
            "timezone": "Asia/Shanghai",
            "overlap_policy": "SKIP",
            "max_retries": 2,
            "initial_enabled": True,
            "initial_next_run_at": now + timedelta(hours=20),
            "created_by": "admin",
            "created_at": now - timedelta(days=1),
            "state_enabled": None,
            "state_next_run_at": None,
            "state_occurred_at": None,
            "last_trigger_id": "t-1",
            "last_trigger_source": "DUE",
            "last_outcome": "TRIGGERED",
            "last_triggered_at": now - timedelta(minutes=10),
            "trigger_next_run_at": now + timedelta(hours=20),
            "last_run_id": run1,
            "last_run_state": "FAILED",
            "trigger_count": 1,
            "triggered_count": 1,
            "active_run_id": None,
            "active_run_state": None,
        }

        trig_history_state: list[dict] = [
            {"run_id": run1, "idempotency_key_sha256": digest(b"due:k1"), "run_state": "FAILED"},
        ]

        class _Cur:
            def __init__(self):
                self._rows = []

            def execute(self, sql, params=None):
                if "FROM crawler.schedules s" in sql:
                    self._rows = [dict(sched_row)]
                elif "FROM crawler.schedule_triggers t" in sql:
                    self._rows = list(trig_history_state)
                else:
                    self._rows = []

            def fetchall(self):
                return list(self._rows)

            def fetchone(self):
                return self._rows[0] if self._rows else None

        @contextmanager
        def fake_tx():
            yield _Cur()

        svc.transaction = fake_tx
        svc.run_due_schedules = lambda *a, **kw: {"swept_count": 0, "triggered_count": 0, "skipped_overlap_count": 0, "triggers": []}
        svc.reconcile_expired_runs = lambda *a, **kw: {"reconciled_count": 0, "min_expired_seconds": 300, "reconciled_runs": []}
        svc.automation_audit = lambda *a, **kw: None

        calls = []

        def fake_trigger(actor, schedule_id, key, *, source="MANUAL", preserve_next_run_at=False):
            calls.append((schedule_id, key, source, preserve_next_run_at))
            return {"schedule_id": schedule_id, "outcome": "TRIGGERED", "replayed": False, "run_id": run2}

        svc.trigger_schedule = fake_trigger

        # Failure #1 (0 retries done < 2): must trigger retry with MANUAL + preserve_next_run_at=True
        res1 = svc.run_automation_tick("patrol-daemon", "k-tick-1", audit_when_empty=False)
        self.assertEqual(res1["retried_count"], 1)
        self.assertEqual(calls[-1], (sid, f"autoretry:{sid}:{run1}", "MANUAL", True))

        # Failure #2 after 1st autoretry (1 retry done < 2): must trigger 2nd retry
        sched_row["last_run_id"] = run2
        trig_history_state[:] = [
            {"run_id": run2, "idempotency_key_sha256": digest(f"autoretry:{sid}:{run1}".encode()), "run_state": "TIMED_OUT"},
            {"run_id": run1, "idempotency_key_sha256": digest(b"due:k1"), "run_state": "FAILED"},
        ]
        sched_row["last_run_state"] = "TIMED_OUT"
        res2 = svc.run_automation_tick("patrol-daemon", "k-tick-2", audit_when_empty=False)
        self.assertEqual(res2["retried_count"], 1)
        self.assertEqual(calls[-1], (sid, f"autoretry:{sid}:{run2}", "MANUAL", True))

        # Failure #3 after 2nd autoretry (2 retries done == max_retries=2): must STOP retrying
        sched_row["last_run_id"] = run3
        trig_history_state[:] = [
            {"run_id": run3, "idempotency_key_sha256": digest(f"autoretry:{sid}:{run2}".encode()), "run_state": "FAILED"},
            {"run_id": run2, "idempotency_key_sha256": digest(f"autoretry:{sid}:{run1}".encode()), "run_state": "TIMED_OUT"},
            {"run_id": run1, "idempotency_key_sha256": digest(b"due:k1"), "run_state": "FAILED"},
        ]
        sched_row["last_run_state"] = "FAILED"
        res3 = svc.run_automation_tick("patrol-daemon", "k-tick-3", audit_when_empty=False)
        self.assertEqual(res3["retried_count"], 0)
        self.assertEqual(len(calls), 2)

    def test_backfill_timeout_is_not_capped_at_2h_and_paused_edit_returns_warning(self):
        svc = object.__new__(ManagementService)
        sha = "a" * 64
        pvid = f"demo_crawler@{sha}"
        created_tpls: list[dict] = []
        created_scheds: list[dict] = []

        svc.resolve_task_worker_strategy = lambda tok, preferred_env_id="": ("w-win-1", "SPECIFIC")
        svc.list_project_versions = lambda pid: {"versions": [{"project_version_id": pvid, "archive_sha256": sha}]}
        svc.list_project_files = lambda pid, s: {"files": [{"path": "main.py"}]}
        svc.list_template_catalog = lambda limit=100: {"templates": [
            {
                "template_id": "tpl-demo_crawler-bf",
                "project_version_id": pvid,
                "worker_ids": ["w-win-1"],
                "runtime_profile_id": "env-1",
                "script_path": "main.py",
                "script_args": ["--resume"],
                "timeout_sec": 7200,
                "headed": True,
            }
        ]}
        svc.create_template_catalog = lambda actor, tid, ver, env, script, **kw: created_tpls.append({"tid": tid, **kw})
        svc.deployments = None
        svc.list_schedules = lambda limit=100: {"schedules": [
            {
                "schedule_id": "demo_crawler",
                "template_id": "tpl-old",
                "worker_id": "w-win-1",
                "trigger_kind": "CRON",
                "cron_expr": "0 4 * * *",
                "overlap_policy": "SKIP",
                "enabled": False,
            }
        ]}
        svc._latest_entity_map = lambda et: {
            "demo_crawler": {
                "action": "UPSERT",
                "payload": {
                    "active_schedule_id": "demo_crawler",
                    "backfill_template_id": "tpl-demo_crawler-bf",
                    "backfill_command": "python main.py --resume",
                },
            }
        }
        svc.create_schedule = lambda actor, sid, tpl, wid, tk, **kw: created_scheds.append({"sid": sid, **kw})
        svc.set_schedule_state = lambda *a, **kw: None
        svc.record_entity_lifecycle = lambda *a, **kw: None

        res = svc.upsert_taskpyro_task(
            "admin", "demo_crawler",
            command="python main.py",
            backfill_command="python main.py --resume",
            trigger_kind="CRON",
            cron_expr="0 5 * * *",
            worker_id="w-win-1",
            project_id="demo_crawler",
            env_id="env-1",
            timeout_sec=28800,
            headed=True,
            is_edit=True,
            key="k-edit-bf-1",
        )
        # Backfill template must be rebuilt with full 28800s timeout (not capped at 7200s!)
        bf_created = [t for t in created_tpls if "-bf" in t["tid"]]
        self.assertEqual(len(bf_created), 1)
        self.assertEqual(bf_created[0]["timeout_sec"], 28800)
        self.assertNotEqual(res["backfill_template_id"], "tpl-demo_crawler-bf")
        # Editing a paused task must surface explicit warning
        self.assertFalse(res["schedule_enabled"])
        self.assertTrue(res["schedule_paused_warning"])

    def test_worker_agent_config_strictly_matches_go_fileconfig_schema(self):
        for os_name in ("linux", "windows"):
            cfg = _build_worker_agent_config(
                worker_id="node-01",
                os_name=os_name,
                install_dir="D:/CrawlerWorker" if os_name == "windows" else "/opt/crawler-worker",
                master_endpoint="192.0.2.10:443",
                interactive_pipe=r"\\.\pipe\crawler-platform-runner" if os_name == "windows" else "",
                interactive_runner_sid="S-1-5-21-1-2-3-1001" if os_name == "windows" else "",
            )
            self.assertTrue(set(cfg.keys()).issubset(GO_WORKER_AGENT_ALLOWED_KEYS), set(cfg.keys()) - GO_WORKER_AGENT_ALLOWED_KEYS)
            self.assertTrue(set(cfg["project_sync"].keys()).issubset(GO_PROJECT_SYNC_ALLOWED_KEYS))
            self.assertTrue(cfg["execution_enabled"])
            self.assertTrue(cfg["streaming_enabled"])
            self.assertEqual(cfg["max_concurrent_tasks"], 4)
            if os_name == "windows":
                # Windows Go filepath.Clean() requires native backslashes (not forward slashes)
                self.assertNotIn("/", cfg["project_versions_file"])
                self.assertIn("\\etc\\versions.json", cfg["project_versions_file"])

        # Also validate example JSON files on disk
        for fname in ("worker.linux.example.json", "worker.windows.example.json"):
            raw = json.loads((CODE / "deploy" / fname).read_text(encoding="utf-8"))
            self.assertTrue(set(raw.keys()).issubset(GO_WORKER_AGENT_ALLOWED_KEYS), f"{fname} has unknown keys")
            self.assertTrue(raw["execution_enabled"])
            self.assertIn("project_sync", raw)
            self.assertTrue(set(raw["project_sync"].keys()).issubset(GO_PROJECT_SYNC_ALLOWED_KEYS))

    def test_detect_master_http_url_respects_https_proto_and_daemon_uses_ssl_ca(self):
        with patch.dict("os.environ", {"SPIDERPRO_PUBLIC_URL": "", "SPIDERPRO_TLS_CERT": ""}, clear=False):
            self.assertEqual(_detect_master_http_url("192.0.2.10:18446", "https"), "https://192.0.2.10:18446")
            self.assertEqual(_detect_master_http_url("192.0.2.10:18446", "http"), "http://192.0.2.10:18446")
        svc = object.__new__(ManagementService)
        src = svc._render_portable_worker_daemon(
            "node-1", "00000000-0000-4000-8000-000000000001", "a" * 64,
            "tpjoin_abc123456789012345678901234", "https://192.0.2.10:18446",
            "https://pypi.tuna.tsinghua.edu.cn/simple/", "https://registry.npmmirror.com",
        )
        self.assertIn("def _build_ssl_context", src)
        self.assertIn("MASTER_CA_CERT", src)
        self.assertIn("context=ssl_ctx", src)
        self.assertNotIn("_create_unverified_context", src)

    def test_resolve_task_worker_strategy_prefers_real_mtls_over_portable_probe(self):
        svc = object.__new__(ManagementService)
        svc._default_worker_id = lambda: "w-mtls"
        svc.list_environments = lambda limit=100: {"runtimes": []}
        svc.list_workers_overview = lambda: {
            "workers": [
                {
                    "worker_id": "w-probe-only",
                    "os": "linux",
                    "online": True,
                    "mtls_online": False,
                    "portable_online": True,
                    "task_capable": False,
                    "connection_mode": "portable_probe",
                    "active_runs": 0,
                    "telemetry": {"cpu_percent": 1.0},
                },
                {
                    "worker_id": "w-mtls",
                    "os": "linux",
                    "online": True,
                    "mtls_online": True,
                    "portable_online": False,
                    "task_capable": True,
                    "connection_mode": "mtls",
                    "active_runs": 1,
                    "telemetry": {"cpu_percent": 25.0},
                },
            ]
        }
        wid, strat = svc.resolve_task_worker_strategy("AUTO")
        self.assertEqual(wid, "w-mtls")
        self.assertEqual(strat, "AUTO")
        wid2, strat2 = svc.resolve_task_worker_strategy("LINUX_POOL")
        self.assertEqual(wid2, "w-mtls")
        self.assertEqual(strat2, "LINUX_POOL")

    def test_delete_worker_node_decommissions_revokes_certs_and_pauses_schedules(self):
        svc = object.__new__(ManagementService)
        svc._is_local_master_worker = lambda wid: False
        svc.list_workers_overview = lambda: {"workers": [{"worker_id": "node-del-1", "active_runs": 0}]}
        svc._portable_heartbeats = {"node-del-1": {"ts": "now"}}
        executed_sql: list[str] = []
        paused: list[tuple[str, bool]] = []
        lifecycle_calls: list[tuple] = []

        class _Cur:
            def __init__(self):
                self._one = None
                self._all = []

            def execute(self, sql, params=None):
                executed_sql.append(sql)
                if "crawler.decommission_worker_node" in sql:
                    self._one = {"revoked": 2}
                elif "FROM crawler.schedules s" in sql:
                    now = datetime.now(timezone.utc)
                    self._all = [{
                        "schedule_id": "sch-on-del",
                        "template_id": "tpl-1",
                        "project_version_id": "p@1",
                        "worker_id": "node-del-1",
                        "trigger_kind": "CRON",
                        "cron_expr": "0 2 * * *",
                        "interval_seconds": None,
                        "once_at": None,
                        "timezone": "Asia/Shanghai",
                        "overlap_policy": "SKIP",
                        "max_retries": 0,
                        "initial_enabled": True,
                        "initial_next_run_at": now,
                        "created_by": "admin",
                        "created_at": now,
                        "state_enabled": None,
                        "state_next_run_at": None,
                        "state_occurred_at": None,
                        "last_trigger_id": None,
                        "last_trigger_source": None,
                        "last_outcome": None,
                        "last_triggered_at": None,
                        "trigger_next_run_at": None,
                        "last_run_id": None,
                        "last_run_state": None,
                        "trigger_count": 0,
                        "triggered_count": 0,
                        "active_run_id": None,
                        "active_run_state": None,
                    }]

            def fetchone(self):
                return self._one

            def fetchall(self):
                return self._all

        @contextmanager
        def fake_tx():
            yield _Cur()

        svc.transaction = fake_tx
        svc.operations_audit = lambda *a, **kw: None
        svc.set_schedule_state = lambda actor, sid, enabled, key: paused.append((sid, enabled))
        svc.record_entity_lifecycle = lambda *a, **kw: lifecycle_calls.append((a, kw))

        res = svc.delete_worker_node("admin", "node-del-1", key="k-del-1")
        self.assertTrue(res["deleted"])
        self.assertEqual(res["revoked_certificates"], 2)
        self.assertEqual(res["paused_schedules"], ["sch-on-del"])
        self.assertEqual(paused, [("sch-on-del", False)])
        self.assertNotIn("node-del-1", svc._portable_heartbeats)
        self.assertTrue(any("decommission_worker_node" in s for s in executed_sql))
        self.assertEqual(
            [c[0][2] for c in lifecycle_calls],
            ["env_excluded:node-del-1", "envscan:node-del-1", "dirs:node-del-1", "probe_req:node-del-1", "node-del-1"],
        )

    def test_onboard_worker_node_cli_config_matches_go_schema(self):
        spec = importlib.util.spec_from_file_location("onboard_worker_node", CODE / "deploy/scripts/onboard_worker_node.py")
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        for os_name, inst in (("linux", "/home/crawler-platform-worker"), ("windows", "D:/CrawlerWorker")):
            cfg = mod.build_worker_config(
                worker_id="cli-worker-1",
                os_name=os_name,
                install_dir=inst,
                gateway_address="192.0.2.10:443",
                interactive_runner_sid="S-1-5-21-1-2-3-1001" if os_name == "windows" else "",
            )
            self.assertTrue(set(cfg.keys()).issubset(GO_WORKER_AGENT_ALLOWED_KEYS))
            self.assertTrue(set(cfg["project_sync"].keys()).issubset(GO_PROJECT_SYNC_ALLOWED_KEYS))
            self.assertEqual(cfg["worker_id"], "cli-worker-1")
        lin_sh = mod._render_linux_install_sh("/home/crawler-platform-worker", "crawler-platform-worker")
        for d in ("$ROOT/state", "$ROOT/tls", "$ROOT/etc", "$ROOT/projects", "$ROOT/runs", "$ROOT/data/staging"):
            self.assertIn(d, lin_sh)
        win_ps1 = mod._render_windows_install_ps1("C:/CrawlerWorker")
        self.assertIn("icacls", win_ps1)
        self.assertIn("UTF8Encoding($false)", win_ps1)
        self.assertIn("--check-config", win_ps1)
        self.assertNotIn("Set-Content -Path $Cfg -Encoding UTF8", win_ps1)

    def test_windows_green_join_bundle_and_quickstart_wiring(self):
        import base64
        import io
        import zipfile
        from crawler_management.service import _detect_master_tls_endpoint

        with patch.dict("os.environ", {"SPIDERPRO_MASTER_TLS_ENDPOINT": "", "SPIDERPRO_MASTER_HOST": "", "SPIDERPRO_MASTER_TLS_PORT": "18443"}, clear=False):
            self.assertEqual(_detect_master_tls_endpoint("192.0.2.55:18446"), "192.0.2.55:18443")

        svc = object.__new__(ManagementService)
        svc.list_package_mirrors = lambda: {
            "pypi": [{"url": "https://pypi.tuna.tsinghua.edu.cn/simple/", "is_default": True}],
            "npm": [{"url": "https://registry.npmmirror.com", "is_default": True}],
        }
        svc.register_worker_onboarding = lambda *a, **kw: {"onboarding_id": "00000000-0000-4000-8000-000000000099"}
        svc.record_entity_lifecycle = lambda *a, **kw: None

        class _Cur:
            def execute(self, sql, params=None): pass
            def fetchone(self): return None

        @contextmanager
        def fake_tx():
            yield _Cur()

        svc.transaction = fake_tx
        res = svc.issue_worker_join_token(
            "admin", "win-test-1", "windows_exe", "windows",
            host_hint="192.0.2.60", key="k-win-green-1",
            request_host="192.0.2.55:18446", request_proto="https",
        )
        self.assertTrue(res.get("master_tls_endpoint"))
        raw_win_zip = base64.b64decode(res["windows_bundle_base64"])
        with zipfile.ZipFile(io.BytesIO(raw_win_zip)) as zf:
            names = set(zf.namelist())
            self.assertIn("start-worker.bat", names)
            self.assertIn("stop-worker.bat", names)
            self.assertIn("start_worker.ps1", names)
            self.assertIn("etc/worker.json", names)
            ps1_raw = zf.read("start_worker.ps1")
            # PowerShell 5.1 requires UTF-8 BOM for scripts containing Chinese text
            self.assertTrue(ps1_raw.startswith(b"\xef\xbb\xbf"))
            ps1_txt = ps1_raw.decode("utf-8-sig")
            self.assertIn("icacls", ps1_txt)
            self.assertIn("UTF8Encoding($false)", ps1_txt)
            self.assertIn("etc\\runner.json", ps1_txt)
            self.assertIn("--check-config", ps1_txt)
            self.assertIn("Start-DetachedWorkerProcess", ps1_txt)
            self.assertIn("Win32_Process", ps1_txt)
            self.assertIn("BreakawayViaWmi", ps1_txt)
            self.assertIn("close_fds=True", ps1_txt)
            self.assertIn("0x09000200", ps1_txt)
            self.assertIn("0x08000200", ps1_txt)
            self.assertIn("'-u'", ps1_txt)
            self.assertNotIn("--allow-sid", ps1_txt)
            self.assertNotIn("Set-Content -Path $cfgPath -Encoding UTF8", ps1_txt)
            daemon_txt = zf.read("worker_daemon.py").decode("utf-8")
            self.assertIn("CREATE_NO_WINDOW", daemon_txt)
            self.assertIn("flush=True", daemon_txt)

        raw_doc_zip = base64.b64decode(res["docker_bundle_base64"])
        with zipfile.ZipFile(io.BytesIO(raw_doc_zip)) as zf:
            sh_txt = zf.read("start_worker.sh").decode("utf-8")
            self.assertIn("chmod 0700 /data /data/etc /data/tls /data/state /data/projects /data/runs /data/data /data/data/staging", sh_txt)
            self.assertIn("--check-config", sh_txt)
            self.assertIn("wait -n", sh_txt)
            self.assertIn("worker-agent-arm64", sh_txt)
            doc_cfg = json.loads(zf.read("etc/worker.json").decode("utf-8"))
            self.assertNotIn("/usr/bin/python3", doc_cfg["runtime_executables"])
            compose_txt = zf.read("docker-compose.yml").decode("utf-8")
            self.assertIn("worker_data:/data", compose_txt)
            sp_txt = zf.read("sp_discover.py").decode("utf-8")
            self.assertIn("MANAGED_ENVS_DIR", sp_txt)
            self.assertIn("windowsapps", sp_txt)
            self.assertIn("CREATE_NO_WINDOW", sp_txt)

        # Verify dotted worker_id produces valid docker-compose service name
        res_dot = svc.issue_worker_join_token(
            "admin", "win.node.01", "docker", "linux",
            host_hint="192.0.2.61", key="k-dot-1",
            request_host="192.0.2.55:18446", request_proto="https",
        )
        self.assertIn("spiderpro-worker-win-node-01:", res_dot["docker_compose_preview"])

        # Verify GitHub Quickstart Dockerfile & entrypoint wire CA + worker binaries
        df_txt = (CODE / "deploy/quickstart/Dockerfile").read_text(encoding="utf-8")
        for bname in ("worker-agent-linux-amd64", "worker-agent-windows-amd64.exe", "interactive-runner-windows-amd64.exe"):
            self.assertIn(bname, df_txt)
        self.assertIn("jsonschema[format]==4.25.1", df_txt)
        ep_txt = (CODE / "deploy/quickstart/entrypoint.py").read_text(encoding="utf-8")
        for envk in ("SPIDERPRO_WORKER_CA_CERT", "SPIDERPRO_WORKER_CA_KEY", "SPIDERPRO_PUBLIC_UI_CA_CERT", "SPIDERPRO_WORKER_BIN_DIR"):
            self.assertIn(envk, ep_txt)

        # Verify UI proxies do NOT truncate 19+ MiB worker join-token JSON responses at 8 MiB
        proxy_txt = (CODE / "deploy/scripts/public_ui_proxy.py").read_text(encoding="utf-8")
        self.assertIn("MAX_UPSTREAM_RESPONSE_BYTES", proxy_txt)
        self.assertIn("64 * 1024**2", proxy_txt)
        self.assertIn("Content-Disposition", proxy_txt)
        self.assertNotIn("response.read(8 * 1024**2)", proxy_txt)
        bridge_path = CODE / "tools/management_loopback_bridge.py"
        if bridge_path.exists():
            bridge_txt = bridge_path.read_text(encoding="utf-8")
            self.assertIn("64 * 1024**2", bridge_txt)
            self.assertNotIn("response.read(8 * 1024**2)", bridge_txt)

    def test_wave2_body_bounds_upgrade_scripts_and_docker_worker(self):
        # 1. BodyBounds allows >4KB JSON on probe-result, provision, ai/chat, env-vars, tasks, workflows
        from fastapi.testclient import TestClient
        from crawler_management.api import Credential, create_app
        import hashlib

        tok = "op-wave2-token-012345678901234567890"
        svc = object.__new__(ManagementService)
        svc.submit_worker_probe_result = lambda *a, **kw: {"ok": True}
        app = create_app(svc, (Credential("alice", "operator", hashlib.sha256(tok.encode()).hexdigest()),))
        client = TestClient(app)
        big_probe = {"join_token": "tpjoin_" + "a" * 32, "request_id": "req-1", "result": {"pkgs": ["x==1.0"] * 1200}}
        r_probe = client.post("/api/v1/workers/win-103/probe-result", headers={"Idempotency-Key": "k-big-probe"}, json=big_probe)
        self.assertEqual(r_probe.status_code, 200)
        # Control endpoints like /api/v1/runs still enforce 4096-byte cap
        r_run = client.post(
            "/api/v1/runs",
            headers={"Authorization": "Bearer " + tok, "Idempotency-Key": "k-big-run", "Content-Type": "application/json"},
            content=b'{"x":"' + b"a" * 5000 + b'"}',
        )
        self.assertEqual(r_run.status_code, 413)

        # 2. upgrade-master.sh implements real MigrationAdapter.transaction() & pure LF
        um_raw = (CODE / "deploy/scripts/upgrade-master.sh").read_bytes()
        self.assertNotIn(b"\r\n", um_raw)
        um_txt = um_raw.decode("utf-8")
        self.assertIn("def transaction(self):", um_txt)
        self.assertIn("worker-artifacts.service", um_txt)

        # 3. upgrade-worker.sh inspects all Go threads (/task/*/children) & supports etc/worker.json
        uw_raw = (CODE / "deploy/scripts/upgrade-worker.sh").read_bytes()
        self.assertNotIn(b"\r\n", uw_raw)
        uw_txt = uw_raw.decode("utf-8")
        self.assertIn("/task/*/children", uw_txt)
        self.assertIn("etc/worker.json", uw_txt)

        # 4. Standalone docker-worker no longer hardcodes fake 6.5 CPU and handles missing sp_discover
        dw_txt = (CODE / "deploy/docker-worker/worker_daemon.py").read_text(encoding="utf-8")
        self.assertNotIn('"cpu_percent": 6.5', dw_txt)
        self.assertIn("def detect_cpu_percent", dw_txt)
        self.assertIn("except ImportError:", dw_txt)
        self.assertIn("VERIFY_X509_STRICT", dw_txt)
        self.assertIn("SSLCertVerificationError", dw_txt)

    def test_windows_102_onboarding_fixes_autodiscover_reactivate_and_honest_ps1(self):
        from crawler_management.service import _maybe_provision_worker_mtls_bundle, _read_master_public_ca_pem

        # 1. Auto-discover public-ui cert, worker-ca, and worker-bins from SPIDERPRO_MASTER_ROOT without explicit env vars
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            (root / "secrets/public-ui").mkdir(parents=True)
            (root / "secrets/public-ui/tls.crt").write_bytes(b"-----BEGIN CERTIFICATE-----\nFAKE\n-----END CERTIFICATE-----\n")
            (root / "worker-bins").mkdir(parents=True)
            (root / "worker-bins/worker-agent-windows-amd64.exe").write_bytes(b"MZ-AGENT")
            (root / "worker-bins/interactive-runner-windows-amd64.exe").write_bytes(b"MZ-RUNNER")
            clean_env = {
                "SPIDERPRO_MASTER_ROOT": str(root),
                "SPIDERPRO_PUBLIC_UI_CA_CERT": "",
                "SPIDERPRO_CA_CERT": "",
                "SPIDERPRO_WORKER_CA_CERT": "",
                "SPIDERPRO_WORKER_CA_KEY": "",
                "SPIDERPRO_WORKER_BIN_DIR": "",
            }
            with patch.dict("os.environ", clean_env, clear=False):
                pub = _read_master_public_ca_pem()
                self.assertIsNotNone(pub)
                self.assertIn(b"BEGIN CERTIFICATE", pub)
                bundle = _maybe_provision_worker_mtls_bundle("win-102", "windows", "amd64", 365, sign_cert=False)
                self.assertEqual(bundle["agent_bin_bytes"], b"MZ-AGENT")
                self.assertEqual(bundle["runner_bin_bytes"], b"MZ-RUNNER")

        # 2. Re-adding a previously DISABLED worker_id re-activates crawler.workers.status='ACTIVE'
        svc = object.__new__(ManagementService)
        svc.list_package_mirrors = lambda: {"pypi": [], "npm": []}
        svc.record_entity_lifecycle = lambda *a, **kw: None
        sql_calls: list[str] = []

        class _Cur:
            def __init__(self):
                self._last = ""
            def execute(self, sql, params=None):
                self._last = sql
                sql_calls.append(sql)
            def fetchone(self):
                if "FROM crawler.worker_onboarding_records" in self._last:
                    return {"onboarding_id": "11111111-1111-4111-8111-111111111111"}
                if "SELECT status FROM crawler.workers" in self._last:
                    return {"status": "DISABLED"}
                return None

        @contextmanager
        def fake_tx():
            yield _Cur()

        svc.transaction = fake_tx
        res = svc.issue_worker_join_token(
            "admin", "win-worker-01", "windows_exe", "windows",
            host_hint="192.0.2.102", key="k-reactivate-102",
            request_host="192.0.2.55:18446", request_proto="https",
        )
        self.assertTrue(any("set_worker_registry_status" in s for s in sql_calls), sql_calls)

        # 3. Generated start_worker.ps1 sets UTF-8 console encoding and verifies Joined Master before returning 0
        raw_zip = base64.b64decode(res["windows_bundle_base64"])
        with zipfile.ZipFile(io.BytesIO(raw_zip)) as zf:
            ps1_txt = zf.read("start_worker.ps1").decode("utf-8-sig")
            self.assertIn("[Console]::OutputEncoding = [System.Text.Encoding]::UTF8", ps1_txt)
            self.assertIn("Joined Master:", ps1_txt)
            self.assertIn("exit 1", ps1_txt)
            daemon_txt = zf.read("worker_daemon.py").decode("utf-8")
            self.assertIn("VERIFY_X509_STRICT", daemon_txt)
            self.assertIn("SSLCertVerificationError", daemon_txt)
            self.assertIn("ctx.verify_mode = ssl.CERT_REQUIRED", daemon_txt)

    def test_delete_worker_disables_stale_envs_and_rejoin_creates_new_docker_python_env(self):
        # 1. delete_worker_node disables stale runtimes & clears stale env_excluded/envscan
        svc = object.__new__(ManagementService)
        svc._is_local_master_worker = lambda wid: False
        svc.list_workers_overview = lambda: {"workers": [{"worker_id": "linux-worker-01", "active_runs": 0}]}
        svc.operations_audit = lambda *a, **kw: None
        svc.list_environments = lambda limit=100, include_deleted=False: {
            "runtimes": [
                {"profile_id": "linux-worker-01-miniconda-py313", "worker_id": "linux-worker-01", "enabled": True, "python_path": "/root/miniconda3/bin/python"},
                {"profile_id": "linux-worker-01-nodejs-v18", "worker_id": "linux-worker-01", "enabled": True, "node_path": "/root/.nvm/bin/node"},
            ]
        }
        disabled_pids: list[str] = []
        svc.set_runtime_profile_state = lambda actor, pid, enabled, key: disabled_pids.append(f"{pid}:{enabled}")
        lifecycle_ops: list[tuple[str, str, str]] = []
        svc.record_entity_lifecycle = lambda actor, et, eid, action, payload, *, key: lifecycle_ops.append((et, eid, action))

        class _DelCur:
            def execute(self, sql, params=None):
                pass
            def fetchone(self):
                return {"revoked": 1}
            def fetchall(self):
                return []

        @contextmanager
        def del_tx():
            yield _DelCur()

        svc.transaction = del_tx
        del_res = svc.delete_worker_node("admin", "linux-worker-01", key="k-del-211")
        self.assertEqual(del_res["disabled_environments"], ["linux-worker-01-miniconda-py313", "linux-worker-01-nodejs-v18"])
        self.assertIn("linux-worker-01-miniconda-py313:False", disabled_pids)
        self.assertIn(("node", "env_excluded:linux-worker-01", "UPSERT"), lifecycle_ops)
        self.assertIn(("node", "envscan:linux-worker-01", "DELETE"), lifecycle_ops)

        # 2. Re-joining linux-worker-01 as Docker with /usr/local/bin/python3 when linux-worker-01-default-env is tombstoned (hidden in include_deleted=False)
        svc2 = object.__new__(ManagementService)
        svc2._verify_worker_join_token = lambda wid, tok: {"worker_id": "linux-worker-01", "deploy_mode": "docker", "actor_id": "admin"}
        svc2.complete_worker_bootstrap = lambda *a, **kw: {"status": "BOOTSTRAP_TELEMETRY_RECORDED"}
        svc2._record_portable_heartbeat = lambda *a, **kw: None
        svc2._latest_entity_map = lambda et: {}
        svc2.record_entity_lifecycle = lambda *a, **kw: None
        svc2.list_environments = lambda limit=100, include_deleted=False: {
            "runtimes": (
                [{"profile_id": "linux-worker-01-default-env", "worker_id": "linux-worker-01", "enabled": False, "python_path": "/usr/local/bin/python3"}]
                if include_deleted else []
            )
        }
        created_profiles: list[tuple[str, str | None, str | None]] = []
        svc2.create_runtime_profile = lambda actor, pid, wid, osn, arch, python=None, node=None, **kw: created_profiles.append(
            (pid, (python or {}).get("path"), (node or {}).get("path"))
        )
        jres = svc2.join_worker_with_token(
            "linux-worker-01", "tpjoin_" + "x" * 32, "11111111-1111-4111-8111-111111111111", "a" * 64,
            "linux", "docker-host", python_version="3.11.9", python_path="/usr/local/bin/python3",
            node_version="20.20.2", node_path="/usr/bin/node", key="k-join-211-docker",
        )
        self.assertEqual(jres["default_env"], "linux-worker-01-docker-py311")
        self.assertIn(("linux-worker-01-docker-py311", "/usr/local/bin/python3", None), created_profiles)
        self.assertIn(("linux-worker-01-nodejs-v20", None, "/usr/bin/node"), created_profiles)

    def test_disabled_unbound_system_env_deletable_and_compound_pip_spec_db_safe(self):
        # 1. Active /usr/bin/python3 stays protected; disabled + 0 tasks is deletable; disabled + bound tasks stays protected
        svc = object.__new__(ManagementService)
        svc._is_local_master_worker = lambda wid: False
        prot_active, _ = svc._evaluate_runtime_protection("linux-worker-01", "/usr/bin/python3", None, 0, enabled=True)
        self.assertTrue(prot_active)
        prot_dis_unbound, _ = svc._evaluate_runtime_protection("linux-worker-01", "/usr/bin/python3", None, 0, enabled=False)
        self.assertFalse(prot_dis_unbound)
        prot_dis_bound, reason_bound = svc._evaluate_runtime_protection("linux-worker-01", "/root/miniconda3/bin/python", None, 4, enabled=False)
        self.assertTrue(prot_dis_bound)
        self.assertIn("4", reason_bound)

        # 2. Deleting a disabled /usr/bin/python3 record succeeds as deregister-only without excluding /usr/bin/python3 or touching active profiles
        excluded: list[str] = []
        disabled_calls: list[str] = []
        deleted_rows: list[str] = []
        svc._compute_env_active_task_count = lambda pid: 0
        svc.list_distributed_environments = lambda: {"environments": [
            {"profile_id": "linux-worker-01-py310", "worker_id": "linux-worker-01", "python_path": "/usr/bin/python3", "enabled": False, "task_count": 0},
        ]}
        svc.list_environments = lambda limit=100, include_deleted=False: {"runtimes": [
            {"profile_id": "linux-worker-01-py310", "worker_id": "linux-worker-01", "python_path": "/usr/bin/python3", "enabled": False},
            {"profile_id": "linux-worker-01-py311", "worker_id": "linux-worker-01", "python_path": "/usr/bin/python3", "enabled": True},
        ]}
        svc._exclude_worker_runtime_path = lambda actor, wid, exe, *, key: excluded.append(exe)
        svc.set_runtime_profile_state = lambda actor, pid, en, key: disabled_calls.append(f"{pid}:{en}")
        svc._fetch_runtime = lambda cur, pid: {"profile_id": pid, "worker_id": "linux-worker-01", "python_path": "/usr/bin/python3", "enabled": False}

        class _AdmCur:
            def execute(self, sql, params=None):
                if "platform_env_admin_revisions" in sql and params:
                    deleted_rows.append(str(params[1]))
            def fetchone(self):
                return None

        @contextmanager
        def adm_tx():
            yield _AdmCur()

        svc.transaction = adm_tx
        res_del = svc._execute_true_runtime_uninstall(
            "admin",
            profile_id="linux-worker-01-py310",
            worker_id="linux-worker-01",
            python_path="/usr/bin/python3",
            python_version="3.10.12",
            enabled=False,
            key="k-del-disabled-sys-1",
        )
        self.assertFalse(res_del["physical_removed"])
        self.assertEqual(res_del["removed_profiles"], ["linux-worker-01-py310"])
        self.assertEqual(deleted_rows, ["linux-worker-01-py310"])
        self.assertEqual(excluded, [])

        # 3. Compound PEP 440 pip version ranges normalize to DB-valid version_spec while preserving full spec for pip
        self.assertEqual(ManagementService._normalize_db_pip_version_spec("0.15.0,<1"), "0.15.0")
        self.assertEqual(ManagementService._normalize_db_pip_version_spec("1.9.3,<2,>=1.8"), "1.9.3")
        self.assertEqual(ManagementService._normalize_db_pip_version_spec("2.32.3"), "2.32.3")
        self.assertEqual(ManagementService._normalize_db_pip_version_spec("latest"), "latest")
        self.assertRegex(ManagementService._normalize_db_pip_version_spec("0.15.0,<1"), r"^[A-Za-z0-9][A-Za-z0-9._+-]{0,63}$")

        pip_invoked: list[list[str]] = []
        inserted_vers: list[tuple[str, str]] = []
        svc3 = object.__new__(ManagementService)
        svc3._default_mirror_url = lambda eco: "https://pypi.tuna.tsinghua.edu.cn/simple/"
        svc3._fetch_runtime = lambda cur, pid: {"profile_id": pid, "worker_id": "linux-worker-01", "python_path": "/data/envs/gf/bin/python"}
        svc3._exec_runtime_package_op = lambda actor, rt, eco, argv, *, key: (pip_invoked.append(list(argv)) or {"executed": True, "execution_mode": "agent_realtime", "exit_code": 0, "output": "Successfully installed"})
        svc3._cache_pop = lambda *a, **kw: None
        svc3.list_runtime_packages = lambda pid: {"profile_id": pid, "packages": []}

        class _PkgCur:
            def execute(self, sql, params=None):
                if "INSERT INTO crawler.platform_runtime_package_revisions" in sql and params:
                    inserted_vers.append((str(params[2]), str(params[3])))
            def fetchone(self):
                return None

        @contextmanager
        def pkg_tx():
            yield _PkgCur()

        svc3.transaction = pkg_tx
        svc3.install_runtime_package("admin", "gf-py311", "curl_cffi>=0.15.0,<1\nfeapder>=1.9.3,<2\n", key="k-pip-range-1")
        self.assertIn("curl_cffi>=0.15.0,<1", pip_invoked[0])
        self.assertIn("feapder>=1.9.3,<2", pip_invoked[0])
        self.assertEqual(inserted_vers, [("curl_cffi", "0.15.0"), ("feapder", "1.9.3")])

    def test_v1014_remote_ide_debug_offline_pkg_and_scheduler_resilience(self):
        import base64
        import io
        import zipfile
        from crawler_management.service import _NODE_ENV_DISCOVERY_SCRIPT

        # 1. sp_discover.py debug_bundle executes unpacked files in isolated temp dir and cleans up
        ns: dict[str, object] = {"__name__": "__sp_test_v1014__"}
        exec(_NODE_ENV_DISCOVERY_SCRIPT, ns)
        run_sh = ns["run_shell_command"]
        self.assertIn("--seed", _NODE_ENV_DISCOVERY_SCRIPT)

        zbuf = io.BytesIO()
        with zipfile.ZipFile(zbuf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            zf.writestr("hello_dbg.py", "import os, sys\nprint('DBG_OK:' + os.environ.get('CUSTOM_K', '') + ':' + sys.argv[1])\n")
        dbg_out = run_sh({  # type: ignore[operator]
            "debug_bundle": {
                "bundle_zip_b64": base64.b64encode(zbuf.getvalue()).decode("ascii"),
                "argv": ["python", "hello_dbg.py", "arg99"],
                "python_path": sys.executable,
                "env_vars": {"CUSTOM_K": "val42"},
                "timeout_sec": 10,
            }
        })
        self.assertTrue(dbg_out["executed"])
        self.assertEqual(dbg_out["exit_code"], 0)
        self.assertIn("DBG_OK:val42:arg99", dbg_out["stdout"])

        # 2. debug_run_inline_script / debug_run_project_code routes remote worker profiles to _run_remote_agent_env_discovery
        #    and handles unreadable local paths without raising PermissionError / 503
        svc = object.__new__(ManagementService)
        svc.projects = object()
        svc.deployments = object()
        svc._default_worker_id = lambda: "master-node-01"
        svc._is_local_master_worker = lambda wid: wid == "master-node-01"
        svc._active_global_env_map = lambda: {"GLOBAL_TOKEN": "tok1"}
        svc.list_environments = lambda limit=100: {"runtimes": [
            {
                "profile_id": "news-crawler-py311",
                "worker_id": "linux-worker-01",
                "python_path": "/data/envs/news-crawler-py311/bin/python",
                "node_path": "/usr/bin/node",
                "enabled": True,
            }
        ]}
        captured_remote: list[dict] = []

        def fake_remote_probe(actor, wid, *, key, uninstall_dir="", shell_payload=None, create_env_payload=None, extra_files=None):
            captured_remote.append({"wid": wid, "shell_payload": shell_payload, "extra_files": extra_files})
            return {
                "executed": True,
                "exit_code": 0,
                "stdout": "REMOTE_211_CURL_CFFI_OK\n",
                "stderr": "",
                "interpreter": "/data/envs/news-crawler-py311/bin/python",
                "duration_ms": 88,
            }

        svc._run_remote_agent_env_discovery = fake_remote_probe
        res_dbg = svc.debug_run_inline_script(
            "admin", "news-crawler-py311",
            filename="check_env.py",
            code_text="import curl_cffi; print('REMOTE_211_CURL_CFFI_OK')\n",
        )
        self.assertTrue(res_dbg["ok"])
        self.assertEqual(res_dbg["execution_location"], "remote_worker")
        self.assertEqual(res_dbg["worker_id"], "linux-worker-01")
        self.assertEqual(res_dbg["interpreter"], "/data/envs/news-crawler-py311/bin/python")
        self.assertIn("REMOTE_211_CURL_CFFI_OK", res_dbg["stdout"])
        self.assertEqual(len(captured_remote), 1)
        self.assertEqual(captured_remote[0]["wid"], "linux-worker-01")

        # 3. sync_environment_to_nodes skips 'removed' packages and avoids double == operators
        svc_sync = object.__new__(ManagementService)
        svc_sync._fetch_runtime = lambda cur, pid: {
            "profile_id": pid, "worker_id": "linux-worker-01",
            "python_path": "/data/envs/gf/bin/python", "python_version": "3.11.12",
            "node_path": None, "node_version": None,
        }

        @contextmanager
        def noop_tx():
            yield object()

        svc_sync.transaction = noop_tx
        svc_sync.list_runtime_packages = lambda pid: {"packages": [
            {"name": "pip", "version": "24.0", "source": "builtin"},
            {"name": "oldpkg", "version": "removed", "source": "pypi"},
            {"name": "curl_cffi", "version": "0.17.0", "source": "pypi"},
            {"name": "feapder", "version": ">=1.9.3,<2", "source": "pypi"},
        ]}
        svc_sync.list_runtime_npm_packages = lambda pid: {"packages": []}
        captured_dist: dict = {}

        def fake_create_dist(actor, name, targets, **kw):
            captured_dist.update(kw)
            return {"created": [], "count": 0, "physical_provisioned": True}

        svc_sync.create_distributed_environment = fake_create_dist
        svc_sync.sync_environment_to_nodes("admin", "gf-py311", ["win-worker-01"], key="k-sync-1")
        self.assertNotIn("oldpkg", captured_dist["pip_packages_spec"])
        self.assertIn("curl_cffi==0.17.0", captured_dist["pip_packages_spec"])
        self.assertIn("feapder>=1.9.3,<2", captured_dist["pip_packages_spec"])
        self.assertNotIn("feapder==>=1.9.3", captured_dist["pip_packages_spec"])

        # 4. manage_env_admin_or_offline(OFFLINE_PKG) transmits real wheel bytes to remote worker instead of public PyPI
        svc_off = object.__new__(ManagementService)
        svc_off._is_local_master_worker = lambda wid: False
        svc_off._default_mirror_url = lambda eco: "https://pypi.tuna.tsinghua.edu.cn/simple/"
        svc_off._fetch_runtime = lambda cur, pid: {
            "profile_id": pid, "worker_id": "win-worker-01",
            "python_path": r"C:\CrawlerWorker-win-worker-01\envs\demo\Scripts\python.exe",
            "enabled": True,
        }
        svc_off._cache_pop = lambda *a, **kw: None
        off_remote_calls: list[dict] = []
        off_db_inserts: list[tuple] = []

        class _OffCur:
            def execute(self, sql, params=None):
                if "platform_runtime_package_revisions" in sql and params:
                    off_db_inserts.append((params[2], params[3]))
            def fetchone(self):
                return None

        @contextmanager
        def off_tx():
            yield _OffCur()

        svc_off.transaction = off_tx
        svc_off._run_remote_agent_env_discovery = lambda actor, wid, **kw: (
            off_remote_calls.append({"wid": wid, **kw}) or {"executed": True, "exit_code": 0, "output": "Installed offline wheel"}
        )
        fake_whl = b"PK\x03\x04fake-private-wheel-payload" * 120
        off_res = svc_off.manage_env_admin_or_offline(
            "admin", "win01-env", "OFFLINE_PKG",
            offline_filename="internal_sdk-2.4.1-py3-none-any.whl",
            offline_content_b64=base64.b64encode(fake_whl).decode("ascii"),
            key="k-offpkg-1",
        )
        self.assertEqual(off_res["offline_sha256"], digest(fake_whl))
        self.assertEqual(len(off_remote_calls), 1)
        self.assertEqual(off_remote_calls[0]["wid"], "win-worker-01")
        self.assertIn("internal_sdk-2.4.1-py3-none-any.whl", off_remote_calls[0]["extra_files"])
        self.assertEqual(off_db_inserts, [("internal_sdk", "2.4.1")])

        # 5. run_automation_tick renews expiring deployment grants automatically
        svc_tick = object.__new__(ManagementService)
        svc_tick.deployments = object()
        svc_tick.run_due_schedules = lambda *a, **kw: {"swept_count": 0, "triggered_count": 0, "skipped_overlap_count": 0, "triggers": []}
        svc_tick.reconcile_expired_runs = lambda *a, **kw: {"reconciled_count": 0, "min_expired_seconds": 300, "reconciled_runs": []}
        svc_tick.renew_active_deployments = lambda *a, **kw: {"renewed_count": 2, "renewed": []}
        svc_tick.automation_audit = lambda *a, **kw: None

        class _TickCur:
            def execute(self, sql, params=None):
                pass
            def fetchall(self):
                return []

        @contextmanager
        def tick_tx():
            yield _TickCur()

        svc_tick.transaction = tick_tx
        tick_out = svc_tick.run_automation_tick("patrol-daemon", "k-tick-ren-1", audit_when_empty=False)
        self.assertEqual(tick_out["renewed_deployments"], 2)

        # 6. Standalone deploy/docker-worker/sp_discover.py stays in exact sync with _NODE_ENV_DISCOVERY_SCRIPT
        standalone_sp = CODE / "deploy" / "docker-worker" / "sp_discover.py"
        self.assertTrue(standalone_sp.is_file())
        self.assertEqual(standalone_sp.read_text(encoding="utf-8"), _NODE_ENV_DISCOVERY_SCRIPT)

    def test_v1015_project_quota_ephemeral_cleanup_and_portable_hb_eviction(self):
        import tempfile
        from crawler_management.projects import ProjectStore

        with tempfile.TemporaryDirectory() as tmpd:
            base = Path(tmpd)
            root_d = base / "projects"
            stage_d = base / "staging"
            helper_f = base / "helper.bin"
            root_d.mkdir()
            stage_d.mkdir()
            helper_f.write_bytes(b"helper-v1015")
            with patch.object(ProjectStore, "_call", return_value={"root_verified": True}):
                store = ProjectStore(
                    root=root_d,
                    staging_root=stage_d,
                    helper_binary=helper_f,
                    helper_sha256=digest(b"helper-v1015"),
                )
            self.assertEqual(store.max_versions, 5000)
            eph_sha = "e" * 64
            (root_d / "archives").mkdir()
            (root_d / "versions" / eph_sha).mkdir(parents=True)
            (root_d / "archives" / f"{eph_sha}.zip").write_bytes(b"ephemeral-zip")
            (root_d / "versions" / eph_sha / "manifest.json").write_text("{}", encoding="utf-8")
            store.remove_ephemeral(eph_sha)
            self.assertFalse((root_d / "archives" / f"{eph_sha}.zip").exists())
            self.assertFalse((root_d / "versions" / eph_sha).exists())

        # Portable heartbeat cache is bounded and immediately evicted on node DELETE
        svc = object.__new__(ManagementService)
        svc.record_entity_lifecycle = lambda *a, **kw: None
        svc._record_portable_heartbeat("ephemeral-node-01", "docker")
        self.assertIn("ephemeral-node-01", svc._portable_heartbeats)
        del svc.record_entity_lifecycle

        class _DelCur:
            def execute(self, sql, params=None):
                pass
            def fetchone(self):
                return None

        @contextmanager
        def del_tx():
            yield _DelCur()

        svc.transaction = del_tx
        svc._cache_pop = lambda *a, **kw: None
        svc.record_entity_lifecycle("admin", "node", "heartbeat:ephemeral-node-01", "DELETE", {}, key="k-del-hb-1")
        self.assertNotIn("ephemeral-node-01", svc._portable_heartbeats)

    def test_v1019_public_host_precedence_linux_green_bundle_and_empty_init_py(self):
        import os
        from crawler_management.service import (
            _detect_master_http_url,
            _detect_master_tls_endpoint,
            _build_worker_agent_config,
        )
        # 1. Public EIP/Domain in request_host overrides internal NIC SPIDERPRO_MASTER_HOST, while loopback falls back to SPIDERPRO_MASTER_HOST
        with patch.dict("os.environ", {"SPIDERPRO_MASTER_HOST": "172.17.0.12", "SPIDERPRO_MASTER_TLS_PORT": "18443", "SPIDERPRO_UI_PORT": "18446"}, clear=False):
            os.environ.pop("SPIDERPRO_MASTER_TLS_ENDPOINT", None)
            os.environ.pop("SPIDERPRO_PUBLIC_URL", None)
            os.environ.pop("SPIDERPRO_FORCE_MASTER_HOST", None)
            self.assertEqual(_detect_master_tls_endpoint("198.51.100.42:18446"), "198.51.100.42:18443")
            self.assertEqual(_detect_master_tls_endpoint("127.0.0.1:18446"), "172.17.0.12:18443")
            self.assertEqual(_detect_master_http_url("198.51.100.42:18446", "https"), "https://198.51.100.42:18446")
            self.assertEqual(_detect_master_http_url("localhost:18446", "https"), "https://172.17.0.12:18446")

        # 2. Default worker-agent project_sync poll_seconds is 5s for snappy task execution
        cfg = _build_worker_agent_config(worker_id="linux-node-01", os_name="linux", install_dir="/opt/sp", master_endpoint="198.51.100.42:18443")
        self.assertEqual(cfg["project_sync"]["poll_seconds"], 5)

        # 3. deploy_mode="linux_bin" produces Linux green bundle with start_worker.sh, stop_worker.sh, and spiderpro_telemetry.py
        svc = object.__new__(ManagementService)
        svc.list_package_mirrors = lambda: {"pypi": [], "npm": []}
        svc.record_entity_lifecycle = lambda *a, **kw: None
        recorded_params: list = []

        class _LnxCur:
            def __init__(self):
                self._last = ""
            def execute(self, sql, params=None):
                self._last = sql
                if params and "INSERT INTO crawler.platform_node_join_tokens" in sql:
                    recorded_params.append(params)
            def fetchone(self):
                if "FROM crawler.worker_onboarding_records" in self._last:
                    return {"onboarding_id": "22222222-2222-4222-8222-222222222222"}
                if "SELECT status FROM crawler.workers" in self._last:
                    return {"status": "ACTIVE"}
                return None

        @contextmanager
        def lnx_tx():
            yield _LnxCur()

        svc.transaction = lnx_tx
        res = svc.issue_worker_join_token(
            "admin", "linux-green-01", "linux_bin", "linux",
            host_hint="198.51.100.77", key="k-lnx-green-01",
            request_host="198.51.100.42:18446", request_proto="https",
        )
        self.assertEqual(res["deploy_mode"], "linux_bin")
        self.assertEqual(res["linux_bundle_filename"], "worker-linux-green-linux-green-01.zip")
        # DB row maps linux_bin -> 'docker' to satisfy 0039 CHECK constraint without schema mutation
        self.assertEqual(recorded_params[0][2], "docker")
        with zipfile.ZipFile(io.BytesIO(base64.b64decode(res["linux_bundle_base64"]))) as lzf:
            lnames = set(lzf.namelist())
            self.assertIn("start_worker.sh", lnames)
            self.assertIn("stop_worker.sh", lnames)
            self.assertIn("sdk/spiderpro_telemetry.py", lnames)
            sh_txt = lzf.read("start_worker.sh").decode("utf-8")
            self.assertIn("Joined Master:", sh_txt)

    def test_v1021_global_audit_backend_and_sdk_fixes(self):
        import hashlib
        from fastapi.testclient import TestClient
        from crawler_management.api import Credential, create_app
        from crawler_management.service import _infer_os_from_hints

        # 1) _infer_os_from_hints does not misclassify Linux worker names containing 'win' substring
        self.assertEqual(_infer_os_from_hints("wind-crawler-01"), "linux")
        self.assertEqual(_infer_os_from_hints("darwin-edge-02"), "linux")
        self.assertEqual(_infer_os_from_hints("twins-node-03"), "linux")
        self.assertEqual(_infer_os_from_hints("win-worker-01"), "windows")
        self.assertEqual(_infer_os_from_hints("node-01", "windows"), "windows")

        # 2) _parse_task_command preserves Windows backslash script paths
        script, args = ManagementService._parse_task_command(r"python spiders\hotel_run.py --days 7")
        self.assertEqual(script, "spiders/hotel_run.py")
        self.assertEqual(args, ["--days", "7"])

        # 3) _wait_for_deployment_receipts accepts both max_wait_sec and timeout_sec
        svc = object.__new__(ManagementService)
        svc.deployments = None
        ok_a, _ = svc._wait_for_deployment_receipts({"worker-01"}, "proj@a", max_wait_sec=0.05)
        ok_b, _ = svc._wait_for_deployment_receipts({"worker-01"}, "proj@a", timeout_sec=0.05)
        self.assertFalse(ok_a)
        self.assertFalse(ok_b)

        # 4) BodyBounds xl_json allows >2 MiB wheel payloads on /environments/runtimes/{id}/admin
        tok = "op-v1021-token-01234567890123456789"
        svc.manage_env_admin_or_offline = lambda *a, **kw: {"profile_id": "env-a", "action": "OFFLINE_PKG", "offline_sha256": "0" * 64}
        app = create_app(svc, (Credential("alice", "operator", hashlib.sha256(tok.encode()).hexdigest()),))
        client = TestClient(app)
        big_b64 = "A" * (3 * 1024 * 1024)
        r_admin = client.post(
            "/api/v1/environments/runtimes/env-a/admin",
            headers={"Authorization": "Bearer " + tok, "Idempotency-Key": "k-xl-whl"},
            json={"action": "OFFLINE_PKG", "offline_filename": "pkg-1.0.0-py3-none-any.whl", "offline_content_b64": big_b64},
        )
        self.assertEqual(r_admin.status_code, 200)

        # 5) SpiderProReporter context manager emits start and summary(ok=False) on exception
        import sys as _sys
        sdk_dir = str(CODE / "sdk")
        if sdk_dir not in _sys.path:
            _sys.path.insert(0, sdk_dir)
        from spiderpro_telemetry import SpiderProReporter

        buf = io.StringIO()
        with self.assertRaises(RuntimeError):
            with SpiderProReporter(total_tasks=4, target_label="ctx-test", stream=buf) as rep:
                rep.record_success("k1", items=3)
                raise RuntimeError("boom")
        out_txt = buf.getvalue()
        self.assertIn('"event":"start"', out_txt)
        self.assertIn('"event":"summary"', out_txt)
        self.assertIn('"ok":false', out_txt)

    def test_worker_daemon_retains_os_system_cas_and_pins_fallback(self):
        import ssl

        # Verify both static deploy/docker-worker/worker_daemon.py and generated _render_portable_worker_daemon
        svc = object.__new__(ManagementService)
        gen_src = svc._render_portable_worker_daemon(
            "node-tls", "00000000-0000-4000-8000-000000000001", "a" * 64,
            "tpjoin_abc123456789012345678901234", "https://spiderpro.example.com",
            "https://pypi.tuna.tsinghua.edu.cn/simple/", "https://registry.npmmirror.com",
        )
        static_src = (CODE / "deploy/docker-worker/worker_daemon.py").read_text(encoding="utf-8")

        for label, src in (("generated", gen_src), ("static", static_src)):
            with self.subTest(daemon=label), tempfile.TemporaryDirectory() as td:
                ca_file = Path(td) / "master_ui_ca.pem"
                ca_file.write_text("dummy-ca", encoding="utf-8")
                ns: dict = {"__file__": str(Path(td) / "worker_daemon.py")}
                with patch.dict("os.environ", {"JOIN_TOKEN": "tpjoin_test_1234567890123456789012345678"}, clear=False):
                    exec(compile(src, f"{label}_worker_daemon.py", "exec"), ns)

                calls: list[tuple[str, object]] = []

                class _FakeCtx:
                    def __init__(self, cafile=None):
                        self.cafile = cafile
                        self.minimum_version = None
                        self.verify_flags = 0
                        self.check_hostname = True
                        self.verify_mode = ssl.CERT_REQUIRED
                        self.loaded_ca = None

                    def load_verify_locations(self, cafile=None, **_kw):
                        self.loaded_ca = cafile
                        calls.append(("load_verify_locations", cafile))

                def fake_default_ctx(*, cafile=None, **_kw):
                    calls.append(("create_default_context", cafile))
                    return _FakeCtx(cafile=cafile)

                with patch.object(ssl, "create_default_context", side_effect=fake_default_ctx):
                    # Primary check_hostname=True must retain OS system CAs (cafile=None) AND add pinned CA
                    ctx1, has_pin1 = ns["_build_ssl_context"](check_hostname=True)
                    self.assertTrue(has_pin1)
                    self.assertIsNone(ctx1.cafile)
                    self.assertEqual(ctx1.loaded_ca, str(ca_file))
                    self.assertTrue(ctx1.check_hostname)

                    # Fallback check_hostname=False must trust ONLY the pinned private CA with CERT_REQUIRED
                    ctx2, has_pin2 = ns["_build_ssl_context"](check_hostname=False)
                    self.assertTrue(has_pin2)
                    self.assertEqual(ctx2.cafile, str(ca_file))
                    self.assertFalse(ctx2.check_hostname)
                    self.assertEqual(ctx2.verify_mode, ssl.CERT_REQUIRED)

    def test_distributed_pool_scheduling_runtime_rewrite_and_manual_run(self):
        from crawler_management.service import TaskTemplate

        sha = "b" * 64
        ver_id = f"poolproj@{sha}"
        runtimes = [
            {"profile_id": "w1-py311", "worker_id": "linux-w1", "enabled": True, "python_path": "/opt/w1/bin/python"},
            {"profile_id": "w2-py311", "worker_id": "linux-w2", "enabled": True, "python_path": "/opt/w2/bin/python"},
        ]
        workers_ov = [
            {"worker_id": "linux-w1", "os": "linux", "online": True, "mtls_online": True, "task_capable": True, "active_runs": 1, "telemetry": {"cpu_percent": 10.0}},
            {"worker_id": "linux-w2", "os": "linux", "online": True, "mtls_online": True, "task_capable": True, "active_runs": 0, "telemetry": {"cpu_percent": 5.0}},
        ]

        # 1) upsert_taskpyro_task with LINUX_POOL aligns env_id to selected worker and passes pool allowed_worker_ids
        svc_up = object.__new__(ManagementService)
        svc_up._default_worker_id = lambda: "linux-w1"
        svc_up.list_workers_overview = lambda: {"workers": workers_ov}
        svc_up.list_environments = lambda limit=100: {"runtimes": runtimes}
        svc_up.list_project_versions = lambda pid: {"versions": [{"project_version_id": ver_id, "archive_sha256": sha}]}
        svc_up.list_project_files = lambda pid, s: {"files": [{"path": "spiders/run.py"}]}
        svc_up.list_template_catalog = lambda limit=100: {"templates": []}
        svc_up.list_schedules = lambda limit=100: {"schedules": []}
        svc_up._latest_entity_map = lambda et: {}
        svc_up.deployments = None
        svc_up.record_entity_lifecycle = lambda *a, **kw: None
        captured_tpl: list[dict] = []
        captured_sched: list[dict] = []
        svc_up.create_template_catalog = lambda actor, tid, pvid, rpid, sp, **kw: captured_tpl.append({"tid": tid, "rpid": rpid, "sp": sp, **kw})
        svc_up.create_schedule = lambda actor, sid, tid, wid, tk, **kw: captured_sched.append({"sid": sid, "wid": wid, **kw})

        res_up = svc_up.upsert_taskpyro_task(
            "admin", "pool-job",
            command="python ./spiders/run.py --days 3",
            trigger_kind="INTERVAL", interval_value=10, interval_unit="分",
            first_start_at="2027-02-01T08:00:00+08:00",
            worker_id="linux-w1", node_strategy="LINUX_POOL",
            project_id="poolproj", env_id="w1-py311", key="k-pool-up-1",
        )
        # LINUX_POOL picked least-loaded linux-w2, so env_id MUST align to w2-py311 (no 409!) and allow both workers
        self.assertEqual(res_up["worker_id"], "linux-w2")
        self.assertEqual(captured_tpl[0]["rpid"], "w2-py311")
        self.assertEqual(captured_tpl[0]["sp"], "spiders/run.py")
        self.assertEqual(set(captured_tpl[0]["allowed_worker_ids"]), {"linux-w1", "linux-w2"})
        self.assertEqual(captured_sched[0]["wid"], "linux-w2")
        self.assertEqual(captured_sched[0]["first_start_at"], "2027-02-01T08:00:00+08:00")

        # 2) trigger_schedule with ROUND_ROBIN load-balances across BOTH online workers and rewrites argv[0]
        admitted: list[tuple[str, str]] = []
        now_dt = datetime.now(timezone.utc)

        class _FakeProto:
            def validate_task(self, task, lease):
                admitted.append((task["worker_id"], task["entrypoint"]["argv"][0]))

        class _FakeDeps:
            def has_receipt(self, cur, wid, pvid):
                return True

        class _FakeProjs:
            def verify(self, archive_sha):
                return True

        class _PoolCur:
            def __init__(self):
                self._one = None
            def execute(self, sql, params=None):
                s = " ".join(sql.split())
                self._one = None
                if "FROM crawler.project_versions" in s:
                    self._one = {"archive_sha256": sha}
                elif "FROM crawler.workers w JOIN crawler.worker_presence" in s:
                    self._one = {"worker_id": params[0]}
                elif "crawler.commit_dispatch_admission" in s:
                    self._one = {"out_fencing_generation": 1}
                elif "INSERT INTO crawler.schedule_triggers" in s:
                    self._one = {"triggered_at": now_dt}
            def fetchone(self):
                return self._one
            def fetchall(self):
                return []

        @contextmanager
        def pool_tx():
            yield _PoolCur()

        svc_tr = object.__new__(ManagementService)
        svc_tr.transaction = pool_tx
        svc_tr.protocol = _FakeProto()
        svc_tr.deployments = _FakeDeps()
        svc_tr.projects = _FakeProjs()
        svc_tr._default_worker_id = lambda: "linux-w1"
        svc_tr.list_workers_overview = lambda: {"workers": workers_ov}
        svc_tr.list_environments = lambda limit=100: {"runtimes": runtimes}
        svc_tr.audit = lambda *a, **kw: None
        svc_tr.schedule_audit = lambda *a, **kw: None
        svc_tr._cache_set = lambda *a, **kw: None
        svc_tr._latest_entity_map = lambda et: (
            {"sch-rr": {"action": "UPSERT", "payload": {"active_schedule_id": "sch-rr", "template_id": "tpl-rr", "node_strategy": "ROUND_ROBIN", "env_id": "w1-py311"}}}
            if et == "task" else {}
        )
        svc_tr._fetch_schedule = lambda cur, sid: {
            "schedule_id": sid, "template_id": "tpl-rr", "project_version_id": ver_id,
            "worker_id": "linux-w1", "trigger_kind": "INTERVAL", "cron_expr": None,
            "interval_seconds": 60, "once_at": None, "timezone": "Asia/Shanghai",
            "overlap_policy": "ALLOW", "max_retries": 0, "enabled": True, "status": "ACTIVE",
            "next_run_at": now_dt - timedelta(seconds=5), "active_run_id": None,
        }
        svc_tr._resolve_template = lambda tid, cur=None: TaskTemplate(
            "tpl-rr", ver_id, ("linux-w1", "linux-w2"),
            {"entrypoint": {"mode": "argv", "argv": ["/opt/w1/bin/python", "spiders/run.py"], "workdir": "."}, "timeout_sec": 120},
        )

        r1 = svc_tr.trigger_schedule("ops", "sch-rr", "k-rr-1")
        r2 = svc_tr.trigger_schedule("ops", "sch-rr", "k-rr-2")
        self.assertEqual([r1["worker_id"], r2["worker_id"]], ["linux-w1", "linux-w2"])
        self.assertEqual(admitted, [("linux-w1", "/opt/w1/bin/python"), ("linux-w2", "/opt/w2/bin/python")])

        # 3) create_run with node_strategy="ROUND_ROBIN" routes & rewrites interpreter; omitted strategy stays strictly pinned
        admitted.clear()
        m1 = svc_tr.create_run("ops", "tpl-rr", "linux-w1", "k-man-1", node_strategy="ROUND_ROBIN")
        m2 = svc_tr.create_run("ops", "tpl-rr", "linux-w1", "k-man-2", node_strategy="ROUND_ROBIN")
        self.assertEqual([m1["worker_id"], m2["worker_id"]], ["linux-w1", "linux-w2"])
        self.assertEqual(admitted, [("linux-w1", "/opt/w1/bin/python"), ("linux-w2", "/opt/w2/bin/python")])
        with self.assertRaises(Exception) as cm_pin:
            svc_tr.create_run("ops", "tpl-rr", "unlisted-w3", "k-man-pin")
        self.assertEqual(getattr(cm_pin.exception, "code", ""), "MANAGEMENT_TEMPLATE_WORKER_NOT_ALLOWED")

    def test_entrypoint_parsing_install_hardening_ipv6_first_start_and_git_safety(self):
        from crawler_management.service import (
            ManagementError,
            _detect_master_http_url,
            _detect_master_tls_endpoint,
            compute_next_run_at,
        )

        # 1) _parse_task_command strips leading ./ and rejects -m explicitly
        sp, args = ManagementService._parse_task_command("python ./spiders/run.py --limit 10", [{"path": "spiders/run.py"}])
        self.assertEqual(sp, "spiders/run.py")
        self.assertEqual(args, ["--limit", "10"])
        with self.assertRaises(ManagementError) as cm_m:
            ManagementService._parse_task_command("python -m spiders.run")
        self.assertEqual(cm_m.exception.code, "MANAGEMENT_TEMPLATE_SCRIPT_INVALID")

        # 2) IPv6 request_host detection preserves IPv6 brackets
        with patch.dict("os.environ", {"SPIDERPRO_MASTER_TLS_ENDPOINT": "", "SPIDERPRO_PUBLIC_URL": "", "SPIDERPRO_MASTER_TLS_PORT": "18443"}, clear=False):
            self.assertEqual(_detect_master_tls_endpoint("[2001:db8::1]:18446"), "[2001:db8::1]:18443")
            self.assertEqual(_detect_master_http_url("[2001:db8::1]:18446", "https"), "https://[2001:db8::1]:18446")

        # 3) first_start_at wired into compute_next_run_at
        now_t = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
        fs_t = datetime(2026, 12, 2, 1, 0, 0, tzinfo=timezone.utc)
        self.assertEqual(compute_next_run_at("INTERVAL", now=now_t, enabled=True, interval_seconds=300, first_start_at=fs_t), fs_t)
        self.assertEqual(compute_next_run_at("CRON", now=now_t, enabled=True, cron_expr="0 9 * * *", timezone_name="Asia/Shanghai", first_start_at=fs_t), fs_t)

        # 4) Docker mode with win-* worker_id stays linux, docker_linux_command includes unzip, Windows green fixes & Bash 4.2 stop_worker.sh
        svc = object.__new__(ManagementService)
        svc.list_package_mirrors = lambda: {"pypi": [], "npm": []}
        svc.register_worker_onboarding = lambda *a, **kw: {"onboarding_id": "00000000-0000-4000-8000-000000000077"}
        svc.record_entity_lifecycle = lambda *a, **kw: None
        class _Cur:
            def execute(self, *a, **kw): pass
            def fetchone(self): return None
        @contextmanager
        def _tx():
            yield _Cur()
        svc.transaction = _tx

        res = svc.issue_worker_join_token(
            "admin", "win-docker-01", "docker", "windows",
            key="k-win-doc-1", request_host="198.51.100.10:18446", request_proto="https",
        )
        self.assertEqual(res["os_family"], "linux")
        self.assertIn("unzip -o worker-docker-win-docker-01.zip -d /opt/spiderpro-worker-win-docker-01", res["docker_linux_command"])
        self.assertIn(".\\CrawlerWorker-win-docker-01", res["windows_green_command"])
        self.assertIn("start_worker.ps1", res["windows_green_command"])
        self.assertNotIn("D:\\CrawlerWorker", res["windows_green_command"])

        with zipfile.ZipFile(io.BytesIO(base64.b64decode(res["windows_bundle_base64"]))) as wzf:
            ps1 = wzf.read("start_worker.ps1").decode("utf-8-sig")
            self.assertIn("spiderpro_sdk.pth", ps1)
            self.assertIn("WriteAllText($outLog, ''", ps1)
            self.assertIn("Name LIKE 'python%.exe'", ps1)
            self.assertIn("MASTER_TLS_ENDPOINT", ps1)
            self.assertIn("Programs\\Python\\Python*\\python.exe", ps1)
            stop_bat = wzf.read("stop-worker.bat").decode("utf-8")
            self.assertIn("python*.exe", stop_bat)
        with zipfile.ZipFile(io.BytesIO(base64.b64decode(res["linux_bundle_base64"]))) as lzf:
            lstop = lzf.read("stop_worker.sh").decode("utf-8")
            self.assertNotIn("mapfile -d ''", lstop)
            lstart = lzf.read("start_worker.sh").decode("utf-8")
            self.assertIn("MASTER_TLS_ENDPOINT", lstart)
            self.assertIn("sp_discover.scan_host()", lstart)

        # 5) debug_run_project_code targeting remote worker fails explicitly instead of running locally on Master
        svc_dbg = object.__new__(ManagementService)
        svc_dbg.projects = object()
        svc_dbg.deployments = object()
        svc_dbg._default_worker_id = lambda: "master-local"
        svc_dbg._is_local_master_worker = lambda wid: wid == "master-local"
        svc_dbg._active_global_env_map = lambda: {}
        svc_dbg.list_environments = lambda limit=100: {"runtimes": [
            {"profile_id": "rem-py311", "worker_id": "remote-w1", "python_path": "/usr/bin/python3", "enabled": True}
        ]}
        svc_dbg._run_remote_agent_env_discovery = lambda *a, **kw: None
        dbg_out = svc_dbg.debug_run_inline_script("admin", "rem-py311", code_text="print('SHOULD_NOT_RUN_ON_MASTER')\n")
        self.assertFalse(dbg_out["ok"])
        self.assertEqual(dbg_out["execution_location"], "remote_worker")
        self.assertNotIn("SHOULD_NOT_RUN_ON_MASTER", dbg_out["stdout"])

        # 6) onboard_worker_node.py Linux installer filters runtime_executables dynamically
        spec = importlib.util.spec_from_file_location("onboard_worker_node_v2", CODE / "deploy/scripts/onboard_worker_node.py")
        mod_ob = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod_ob)
        lin_inst = mod_ob._render_linux_install_sh("/opt/sp-worker", "crawler-platform-worker")
        self.assertIn("os.path.isfile(p)", lin_inst)
        self.assertIn("missing from bundle", lin_inst)

        # 7) upsert_git_project_and_sync fails explicitly on clone error (no fake scaffold) and never stores plaintext auth_secret
        import subprocess as _subp
        svc_git = object.__new__(ManagementService)
        svc_git.projects = object()
        svc_git._latest_entity_map = lambda et: {}
        stored_git_params: list = []

        class _GitCur:
            def execute(self, sql, params=None):
                if "INSERT INTO crawler.platform_git_project_configs" in sql:
                    stored_git_params.append(params)
            def fetchone(self):
                return None

        @contextmanager
        def _git_tx():
            yield _GitCur()

        svc_git.transaction = _git_tx
        fake_fail = _subp.CompletedProcess(["git"], 128, stdout="", stderr="fatal: auth failed for https://u:TOPSECRET99@github.com/org/repo.git")
        with patch.object(_subp, "run", return_value=fake_fail):
            with self.assertRaises(ManagementError) as cm_git:
                svc_git.upsert_git_project_and_sync(
                    "admin", "git-fail-proj", "git",
                    repo_url="https://github.com/org/repo.git", branch="main",
                    auth_username="u", auth_secret="TOPSECRET99", key="k-git-fail-1",
                )
        self.assertEqual(cm_git.exception.code, "MANAGEMENT_GIT_CLONE_FAILED")
        self.assertNotIn("TOPSECRET99", cm_git.exception.detail)

        # Successful zip/metadata sync must NEVER persist plaintext auth_secret in PG
        svc_git.list_project_versions = lambda pid: {"versions": []}
        res_zip_meta = svc_git.upsert_git_project_and_sync(
            "admin", "zip-meta-proj", "zip",
            auth_username="u", auth_secret="PLAINTEXT_DO_NOT_STORE", key="k-git-sec-1",
        )
        self.assertFalse(res_zip_meta["auth_secret_stored"])
        self.assertEqual(stored_git_params[-1][11], "")
        self.assertNotIn("PLAINTEXT_DO_NOT_STORE", str(stored_git_params[-1]))

    def test_p0_git_symlink_lfi_rejected(self):
        import os as _os
        import subprocess as _subp
        import tempfile

        with tempfile.TemporaryDirectory() as outer_dir:
            secret_file = Path(outer_dir) / "outside_secret.txt"
            secret_file.write_text("TOP_SECRET_HOST_DATA", encoding="utf-8")

            published_edits: list[dict] = []
            svc = object.__new__(ManagementService)
            svc.projects = object()
            svc._latest_entity_map = lambda et: {}
            svc.list_project_versions = lambda pid: {"versions": []}

            def fake_publish(actor, pid, edits, *, key, auto_deploy=True, **kw):
                published_edits.extend(edits)
                return {
                    "project_version_id": f"{pid}@{'a'*64}",
                    "archive_sha256": "a" * 64,
                    "deployed_workers": 0,
                    "synced_tasks": 0,
                }

            svc.publish_project_version_from_edits = fake_publish

            class _Cur:
                def execute(self, sql, params=None):
                    pass

                def fetchone(self):
                    return None

            @contextmanager
            def fake_tx():
                yield _Cur()

            svc.transaction = fake_tx

            used_real_symlink = False

            def fake_git_run(cmd, **kw):
                nonlocal used_real_symlink
                clone_dir = Path(cmd[-1])
                (clone_dir / "main.py").write_text("print('safe')\n", encoding="utf-8")
                link_path = clone_dir / "leak.txt"
                try:
                    _os.symlink(str(secret_file), str(link_path))
                    used_real_symlink = True
                except OSError:
                    # Windows without SeCreateSymbolicLinkPrivilege: write a file and patch is_symlink below.
                    link_path.write_text("TOP_SECRET_HOST_DATA", encoding="utf-8")
                return _subp.CompletedProcess(cmd, 0, stdout="", stderr="")

            orig_is_symlink = Path.is_symlink

            def guarded_is_symlink(p_self):
                if not used_real_symlink and p_self.name == "leak.txt":
                    return True
                return orig_is_symlink(p_self)

            with patch.object(_subp, "run", side_effect=fake_git_run), patch.object(
                Path, "is_symlink", guarded_is_symlink
            ):
                svc.upsert_git_project_and_sync(
                    "admin", "git-symlink-test", "git",
                    repo_url="https://github.com/org/repo.git", branch="main",
                    key="k-git-sym-1",
                )

            paths = [e["path"] for e in published_edits]
            self.assertIn("main.py", paths)
            self.assertNotIn("leak.txt", paths)
            self.assertFalse(any("TOP_SECRET_HOST_DATA" in str(e.get("content") or "") for e in published_edits))

    def test_p0_workflow_unpublish_and_schedule_preserve_canvas_payload(self):
        svc = object.__new__(ManagementService)
        prior_wf = {
            "is_visual_workflow": True,
            "name": "Daily ETL",
            "canvas_nodes": [{"id": "n1", "type": "script"}],
            "canvas_edges": [{"from": "n1", "to": "n2"}],
            "run_history": [{"run_id": "r1"}],
            "published": True,
            "cron_expr": "0 1 * * *",
        }
        svc._latest_entity_map = lambda et: (
            {"wf-vis-1": {"action": "UPSERT", "payload": dict(prior_wf)}} if et == "workflow" else {}
        )
        svc._cache_pop = lambda *a, **kw: None
        inserted_payloads: list[dict] = []

        class _Cur:
            def execute(self, sql, params=None):
                if "INSERT INTO crawler.platform_entity_revisions" in sql and params:
                    inserted_payloads.append(json.loads(params[4]))

            def fetchone(self):
                return None

        @contextmanager
        def fake_tx():
            yield _Cur()

        svc.transaction = fake_tx
        svc.record_entity_lifecycle("admin", "workflow", "wf-vis-1", "UNPUBLISH", {}, key="k-wf-unpub-1")
        svc.record_entity_lifecycle("admin", "workflow", "wf-vis-1", "UPSERT", {"cron_expr": "*/15 * * * *"}, key="k-wf-cron-1")

        self.assertEqual(len(inserted_payloads), 2)
        unpub_doc, sched_doc = inserted_payloads
        self.assertFalse(unpub_doc["published"])
        self.assertTrue(unpub_doc["is_visual_workflow"])
        self.assertEqual(unpub_doc["canvas_nodes"], prior_wf["canvas_nodes"])
        self.assertEqual(unpub_doc["canvas_edges"], prior_wf["canvas_edges"])
        self.assertEqual(unpub_doc["run_history"], prior_wf["run_history"])
        self.assertEqual(sched_doc["cron_expr"], "*/15 * * * *")
        self.assertEqual(sched_doc["canvas_nodes"], prior_wf["canvas_nodes"])

    def test_p0_webhook_token_revocation_unpublished_and_uuid_idempotency(self):
        from fastapi.testclient import TestClient
        from crawler_management.api import Credential, create_app

        old_tok = "tpwhk_" + "a" * 32
        new_tok = "tpwhk_" + "b" * 32
        old_sha = digest(old_tok.encode("ascii"))
        new_sha = digest(new_tok.encode("ascii"))

        svc = object.__new__(ManagementService)
        svc.list_taskpyro_workflows = lambda: {"workflows": [{"workflow_id": "wf-1", "published": True}]}

        class _RotatedCur:
            def __init__(self):
                self._step = 0

            def execute(self, sql, params=None):
                self._step += 1

            def fetchone(self):
                if self._step == 1:
                    return {"workflow_id": "wf-1", "enabled": True, "action": "ROTATE", "actor_id": "admin"}
                return {"enabled": True, "action": "ROTATE", "token_sha256": new_sha}

        @contextmanager
        def rot_tx():
            yield _RotatedCur()

        svc.transaction = rot_tx
        with self.assertRaises(ManagementError) as cm_rot:
            svc.trigger_workflow_by_webhook(old_tok, key="k-wh-old")
        self.assertEqual(cm_rot.exception.status, 401)

        # Unpublished workflow must be rejected with 409 even when latest token matches
        svc.list_taskpyro_workflows = lambda: {"workflows": [{"workflow_id": "wf-1", "published": False}]}

        class _UnpubCur:
            def __init__(self):
                self._step = 0

            def execute(self, sql, params=None):
                self._step += 1

            def fetchone(self):
                if self._step == 1:
                    return {"workflow_id": "wf-1", "enabled": True, "action": "ROTATE", "actor_id": "admin"}
                return {"enabled": True, "action": "ROTATE", "token_sha256": old_sha}

        @contextmanager
        def unpub_tx():
            yield _UnpubCur()

        svc.transaction = unpub_tx
        with self.assertRaises(ManagementError) as cm_unpub:
            svc.trigger_workflow_by_webhook(old_tok, key="k-wh-unpub")
        self.assertEqual(cm_unpub.exception.status, 409)

        # Omitting Idempotency-Key on HTTP webhook trigger generates distinct UUID keys per request
        seen_keys: list[str] = []

        class _ApiWebhookSvc:
            def trigger_workflow_by_webhook(self, raw_token, trace_id="ext-001", node_inputs=None, *, key):
                seen_keys.append(key)
                return {"triggered": True, "workflow_id": "wf-1", "key": key}

        client = TestClient(create_app(_ApiWebhookSvc(), [Credential("admin", "operator", digest(b"admin-tok-000000000000000000000000"))]))
        r1 = client.post(f"/api/v1/workflows/hooks/{new_tok}", json={})
        r2 = client.post(f"/api/v1/workflows/hooks/{new_tok}", json={})
        self.assertEqual(r1.status_code, 200)
        self.assertEqual(r2.status_code, 200)
        self.assertEqual(len(seen_keys), 2)
        self.assertNotEqual(seen_keys[0], seen_keys[1])
        self.assertNotEqual(seen_keys[0], "webhook-trigger")

    def test_p0_master_python_rmtree_guard_under_envs(self):
        import shutil
        import sys
        import tempfile

        with tempfile.TemporaryDirectory() as tmpd:
            env_dir = Path(tmpd) / "envs" / "master-py"
            bin_dir = env_dir / "bin"
            bin_dir.mkdir(parents=True)
            fake_py = bin_dir / "python3"
            fake_py.write_text("#!/bin/sh\n", encoding="utf-8")

            svc = object.__new__(ManagementService)
            svc._is_local_master_worker = lambda wid: wid == "master-local"
            svc._compute_env_active_task_count = lambda pid: 0
            svc.list_distributed_environments = lambda: {"environments": []}
            svc._is_duplicate_env_alias = lambda *a, **kw: False

            with patch.object(sys, "executable", str(fake_py)), patch.object(
                sys, "prefix", str(env_dir)
            ), patch.object(shutil, "rmtree") as mock_rmtree:
                prot, reason = svc._evaluate_runtime_protection("master-local", str(fake_py), None, 0)
                self.assertTrue(prot)
                self.assertIn("主控", reason)

                with self.assertRaises(ManagementError) as cm:
                    svc._execute_true_runtime_uninstall(
                        "admin", profile_id="p-master", worker_id="master-local",
                        python_path=str(fake_py), key="k-rm-master",
                    )
                self.assertEqual(cm.exception.status, 409)
                mock_rmtree.assert_not_called()

    def test_p0_env_sync_chunking_over_32_packages(self):
        pkgs = [f"pkg-item-{i}==1.0.{i}" for i in range(70)]
        spec = "\n".join(pkgs)
        chunks = ManagementService._chunk_package_spec(spec, max_lines=32, max_bytes=2048)
        self.assertEqual(len(chunks), 3)
        self.assertEqual([len(c.splitlines()) for c in chunks], [32, 32, 6])
        for c in chunks:
            self.assertLessEqual(len(c.encode("utf-8")), 2048)
        self.assertEqual("\n".join(chunks).splitlines(), pkgs)

        # Verify byte cap also splits long lines cleanly under 2048 bytes
        big_spec = "\n".join(f"very-long-package-name-{i:03d}-" + ("x" * 180) for i in range(20))
        byte_chunks = ManagementService._chunk_package_spec(big_spec, max_lines=32, max_bytes=2048)
        self.assertGreater(len(byte_chunks), 1)
        for c in byte_chunks:
            self.assertLessEqual(len(c.encode("utf-8")), 2048)

        # End-to-end create_distributed_environment batches >32 packages with distinct idempotency keys
        svc = object.__new__(ManagementService)
        svc._is_local_master_worker = lambda wid: False
        svc.list_workers = lambda: [{"worker_id": "remote-w1", "online": True, "os": "linux"}]
        created_rts: list[dict] = []
        svc.list_environments = lambda limit=100, include_deleted=False: {"runtimes": list(created_rts)}
        svc._latest_entity_map = lambda et: {}
        svc._resolve_worker_dirs = lambda wid, is_win=None: {"envs_dir": "/opt/envs", "py_dir": "/opt/py"}
        svc._default_mirror_url = lambda kind: "https://pypi.org/simple/"
        svc._unexclude_worker_runtime_path = lambda *a, **kw: None
        svc._run_remote_agent_env_discovery = lambda *a, **kw: {
            "created": True,
            "python_path": "/opt/envs/bulk-env/bin/python",
            "python_version": "3.11.9",
        }

        def fake_create_rt(actor, pid, wid, os_name, arch, **kw):
            rec = {"profile_id": pid, "worker_id": wid, "os": os_name, "enabled": True}
            created_rts.append(rec)
            return rec

        svc.create_runtime_profile = fake_create_rt
        svc.record_entity_lifecycle = lambda *a, **kw: None
        install_calls: list[tuple[str, str]] = []
        svc.install_runtime_package = lambda actor, pid, pspec, key, **kw: (
            install_calls.append((pspec, key)) or {"installed": True}
        )

        out = svc.create_distributed_environment(
            "admin", "bulk-env", ["remote-w1"],
            python_enabled=True, python_version="3.11",
            pip_packages_spec=spec, key="k-bulk-env-1",
        )
        self.assertEqual(len(out["created"]), 1)
        self.assertEqual(len(install_calls), 3)
        self.assertEqual([len(c[0].splitlines()) for c in install_calls], [32, 32, 6])
        self.assertEqual(len({c[1] for c in install_calls}), 3)

    def test_p0_rbac_route_gate_and_scope_enforcement(self):
        from fastapi.testclient import TestClient
        from crawler_management.api import Credential, create_app

        tok_alerts = "tpsess_" + "a" * 32
        tok_viewer = "tpsess_" + "v" * 32

        class _RbacSvc:
            def __init__(self):
                self._users = {
                    digest(tok_alerts.encode()): {
                        "username": "alert_user", "role": "operator", "name": "Alert User",
                        "allowed_paths": ["/alerts"], "allowed_projects": ["p-allowed"], "allowed_environments": ["env-a"],
                    },
                    digest(tok_viewer.encode()): {
                        "username": "ro_user", "role": "readonly", "name": "RO User",
                        "allowed_paths": ["/tasks"], "allowed_projects": ["*"], "allowed_environments": ["*"],
                    },
                }

            def authenticate_session_token(self, tok_sha):
                return self._users.get(tok_sha)

            def save_bot_platform_config(self, *a, **kw):
                return {"saved": True}

            def save_smtp_email_config(self, *a, **kw):
                return {"enabled": True}

            def save_node_schedule_check_config(self, *a, **kw):
                return {"enabled": True}

            def list_unified_audit(self, **kw):
                return {"events": []}

            def list_global_env_vars(self):
                return {"items": []}

            def save_ai_model_setting(self, *a, **kw):
                return {"saved": True}

            def list_project_versions(self, pid):
                return {"project_id": pid, "versions": []}

            def list_projects(self):
                return {"projects": [{"project_id": "p-allowed"}, {"project_id": "p-other"}]}

            def upsert_git_project_and_sync(self, *a, **kw):
                return {"project_id": "p-allowed"}

        base_creds = [Credential("admin", "operator", digest(b"admin-tok-000000000000000000000000"))]
        client = TestClient(create_app(_RbacSvc(), base_creds))
        # /alerts-only operator can mutate schedule-check, ai/bots, settings/email, but NOT /projects
        self.assertEqual(
            client.post(
                "/api/v1/ai/bots",
                headers={"Authorization": f"Bearer {tok_alerts}", "Idempotency-Key": "k-bot-1"},
                json={"platform": "dingtalk", "enabled": True, "webhook_url": "https://oapi.dingtalk.com/robot/send?access_token=abc"},
            ).status_code,
            200,
        )
        self.assertEqual(
            client.post(
                "/api/v1/settings/email",
                headers={"Authorization": f"Bearer {tok_alerts}", "Idempotency-Key": "k-smtp-1"},
                json={"enabled": True, "smtp_host": "smtp.example.com", "smtp_port": 465, "smtp_user": "a@example.com", "from_email": "a@example.com", "to_emails": "b@example.com"},
            ).status_code,
            200,
        )
        self.assertEqual(
            client.post(
                "/api/v1/workers/schedule-check",
                headers={"Authorization": f"Bearer {tok_alerts}", "Idempotency-Key": "k-sc-1"},
                json={"enabled": True, "interval_hours": 1.0},
            ).status_code,
            200,
        )
        self.assertEqual(
            client.post(
                "/api/v1/projects/git-sync",
                headers={"Authorization": f"Bearer {tok_alerts}", "Idempotency-Key": "k-proj-deny"},
                json={"project_id": "p-allowed", "source_kind": "zip"},
            ).status_code,
            403,
        )
        # Non-admin operator cannot write AI settings (admin-only)
        self.assertEqual(
            client.post(
                "/api/v1/ai/settings",
                headers={"Authorization": f"Bearer {tok_alerts}", "Idempotency-Key": "k-ai-deny"},
                json={"provider": "deepseek", "base_url": "https://api.deepseek.com", "model_name": "deepseek-chat"},
            ).status_code,
            403,
        )
        # Readonly viewer without /audit or /settings cannot read sensitive GETs
        self.assertEqual(
            client.get("/api/v1/audit/unified", headers={"Authorization": f"Bearer {tok_viewer}"}).status_code,
            403,
        )
        self.assertEqual(
            client.get("/api/v1/settings/env-vars", headers={"Authorization": f"Bearer {tok_viewer}"}).status_code,
            403,
        )
        # Project scope denies unpermitted project_id
        _svc_scoped = _RbacSvc()
        _svc_scoped._users[digest(tok_alerts.encode())]["allowed_paths"] = ["/projects"]
        client_sc = TestClient(create_app(_svc_scoped, base_creds))
        self.assertEqual(
            client_sc.get("/api/v1/projects/p-allowed/versions", headers={"Authorization": f"Bearer {tok_alerts}"}).status_code,
            200,
        )
        self.assertEqual(
            client_sc.get("/api/v1/projects/p-other/versions", headers={"Authorization": f"Bearer {tok_alerts}"}).status_code,
            403,
        )

    def test_p1_secret_env_var_preservation_and_password_400(self):
        svc = object.__new__(ManagementService)
        inserted_vals: list[str] = []

        class _EnvCur:
            def __init__(self):
                self._last = ""

            def execute(self, sql, params=None):
                self._last = sql
                if "INSERT INTO crawler.platform_env_var_revisions" in sql and params:
                    inserted_vals.append(params[2])

            def fetchone(self):
                if "SELECT var_value, is_secret, action" in self._last:
                    return {"var_value": "s3cr3t-original", "is_secret": True, "action": "UPSERT"}
                if "INSERT INTO crawler.platform_env_var_revisions" in self._last:
                    return {
                        "revision_id": "11111111-1111-4111-8111-111111111111",
                        "var_name": "API_TOKEN",
                        "var_value": inserted_vals[-1],
                        "is_secret": True,
                        "description": "updated desc",
                        "action": "UPSERT",
                        "actor_id": "admin",
                        "recorded_at": "2026-01-01T00:00:00Z",
                    }
                return None

        @contextmanager
        def env_tx():
            yield _EnvCur()

        svc.transaction = env_tx
        svc.upsert_global_env_var("admin", "API_TOKEN", "", True, "updated desc", key="k-env-keep-1")
        svc.upsert_global_env_var("admin", "API_TOKEN", "••••••••", True, "updated desc", key="k-env-keep-2")
        self.assertEqual(inserted_vals, ["s3cr3t-original", "s3cr3t-original"])

        # change_own_password returns HTTP 400 (not 401) on wrong current password
        real_salt, real_hash = svc._hash_user_password("CorrectPass123!")

        class _PwdCur:
            def __init__(self):
                self._last = ""

            def execute(self, sql, params=None):
                self._last = sql

            def fetchone(self):
                if "SELECT display_name, tp_role" in self._last:
                    return {
                        "display_name": "Alice",
                        "tp_role": "operator",
                        "action": "UPSERT",
                        "password_salt_hex": real_salt,
                        "password_pbkdf2_sha256": real_hash,
                        "allowed_paths": ["/tasks"],
                        "allowed_projects": ["*"],
                        "allowed_environments": ["*"],
                    }
                return None

        @contextmanager
        def pwd_tx():
            yield _PwdCur()

        svc.transaction = pwd_tx
        with self.assertRaises(ManagementError) as cm_pwd:
            svc.change_own_password("alice", "WrongPass999!", "NewStrongPass123!", key="k-pwd-400")
        self.assertEqual(cm_pwd.exception.status, 400)
        self.assertEqual(cm_pwd.exception.code, "MANAGEMENT_CURRENT_PASSWORD_INCORRECT")

    def test_p1_ai_copilot_actor_session_multiturn_thinking_and_v1_fallback(self):
        import urllib.request
        from fastapi.testclient import TestClient
        from crawler_management.api import Credential, create_app

        # 1) API namespaces session_id per actor so alice and bob never collide on 'default'
        seen_sids: list[tuple[str, str]] = []

        class _AiApiSvc:
            def list_ai_chat_messages(self, session_id="default"):
                seen_sids.append(("list", session_id))
                return {"session_id": session_id, "messages": []}

            def send_ai_chat_message(self, actor, session_id, prompt, provider="deepseek", thinking_mode=False):
                seen_sids.append(("send", session_id))
                return {"session_id": session_id, "messages": []}

            def clear_ai_chat_messages(self, session_id="default"):
                seen_sids.append(("clear", session_id))
                return {"session_id": session_id, "cleared": True}

        tok_alice = "tok_alice_" + "a" * 30
        tok_bob = "tok_bob_" + "b" * 30
        auth = [
            Credential("alice", "operator", digest(tok_alice.encode())),
            Credential("bob", "operator", digest(tok_bob.encode())),
        ]
        client = TestClient(create_app(_AiApiSvc(), auth))
        self.assertEqual(client.get("/api/v1/ai/messages?session_id=default", headers={"Authorization": f"Bearer {tok_alice}"}).status_code, 200)
        self.assertEqual(client.get("/api/v1/ai/messages?session_id=default", headers={"Authorization": f"Bearer {tok_bob}"}).status_code, 200)
        self.assertEqual(client.post("/api/v1/ai/messages/clear?session_id=default", headers={"Authorization": f"Bearer {tok_alice}"}).status_code, 200)
        self.assertEqual(seen_sids[0][1], "alice__default")
        self.assertEqual(seen_sids[1][1], "bob__default")
        self.assertEqual(seen_sids[2][1], "alice__default")
        self.assertNotEqual(seen_sids[0][1], seen_sids[1][1])

        # 2) send_ai_chat_message includes last 10 turns, wires thinking_mode, and falls back to /v1/chat/completions
        svc = object.__new__(ManagementService)
        svc._get_ai_provider_secret_cfg = lambda provider: {
            "action": "UPSERT",
            "api_key_secret": "sk-real-test-key",
            "base_url": "https://llm.example.com",
            "model_name": "deepseek-chat",
            "thinking_mode": False,
        }
        svc.list_workers = lambda: []
        svc.list_projects = lambda: {"projects": []}
        svc.list_runs = lambda limit=30: []
        svc.list_environments = lambda limit=50: {"runtimes": []}
        history_12 = [
            {"role": "user" if i % 2 == 0 else "assistant", "content": f"turn-{i}"}
            for i in range(12)
        ]
        svc.list_ai_chat_messages = lambda sid: {"session_id": sid, "messages": history_12}

        class _AiCur:
            def execute(self, sql, params=None):
                pass

        @contextmanager
        def ai_tx():
            yield _AiCur()

        svc.transaction = ai_tx

        attempted_urls: list[str] = []
        captured_payloads: list[dict] = []

        class _FakeResp:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def read(self, n=-1):
                return json.dumps({
                    "choices": [{"message": {"content": "hello from v1 fallback"}}]
                }).encode("utf-8")

        def fake_urlopen(req, timeout=30):
            attempted_urls.append(req.full_url)
            captured_payloads.append(json.loads(req.data.decode("utf-8")))
            if req.full_url.endswith("/v1/chat/completions"):
                return _FakeResp()
            raise OSError("404 on bare /chat/completions")

        with patch.object(urllib.request, "urlopen", side_effect=fake_urlopen):
            svc.send_ai_chat_message("alice", "alice__default", "current question", provider="deepseek", thinking_mode=True)

        self.assertEqual(
            attempted_urls,
            ["https://llm.example.com/chat/completions", "https://llm.example.com/v1/chat/completions"],
        )
        sent = captured_payloads[-1]
        self.assertEqual(sent["model"], "deepseek-reasoner")
        # 1 system + last 10 prior turns + 1 current user turn = 12 messages
        self.assertEqual(len(sent["messages"]), 12)
        self.assertEqual(sent["messages"][1]["content"], "turn-2")
        self.assertEqual(sent["messages"][-1]["content"], "current question")


class V1030BackendAuditFixesTest(unittest.TestCase):
    """Regression tests for SpiderPro v1.0.30 P0/P1/P2 backend audit fixes."""

    def test_p0_pro_web_ide_online_edit_accepts_and_forwards_auto_deploy(self):
        from fastapi.testclient import TestClient
        from crawler_management.api import Credential, create_app

        seen_calls: list[dict] = []

        class _IdeSvc:
            def publish_project_version_from_edits(
                self, actor, project_id, edits, *,
                base_archive_sha256=None, deleted_paths=None, note="", auto_deploy=True, key="",
            ):
                seen_calls.append({
                    "actor": actor,
                    "project_id": project_id,
                    "edits": edits,
                    "deleted_paths": deleted_paths,
                    "note": note,
                    "auto_deploy": auto_deploy,
                    "key": key,
                })
                return {"project_version_id": f"{project_id}@{'a'*64}", "archive_sha256": "a" * 64, "deployed_workers": 1 if auto_deploy else 0}

        tok = "ide-tok-" + "a" * 36
        cred = Credential("admin", "operator", digest(tok.encode()))
        client = TestClient(create_app(_IdeSvc(), (cred,)))
        hdrs = {"Authorization": f"Bearer {tok}", "Idempotency-Key": "ide-key-1"}

        r1 = client.post(
            "/api/v1/projects/demo-proj/versions/from-edits",
            headers=hdrs,
            json={"edits": [{"path": "main.py", "content_text": "print(1)\n"}], "deleted_paths": [], "note": "edit", "auto_deploy": True},
        )
        self.assertEqual(r1.status_code, 201, r1.text)
        self.assertTrue(seen_calls[-1]["auto_deploy"])

        r2 = client.post(
            "/api/v1/projects/demo-proj/versions/from-edits",
            headers={**hdrs, "Idempotency-Key": "ide-key-2"},
            json={"edits": [{"path": "main.py", "content_text": "print(2)\n"}], "deleted_paths": [], "note": "draft", "auto_deploy": False},
        )
        self.assertEqual(r2.status_code, 201, r2.text)
        self.assertFalse(seen_calls[-1]["auto_deploy"])

    def test_p0_entities_reserved_prefixes_admin_gates_and_task_scope_bypass(self):
        from fastapi.testclient import TestClient
        from crawler_management.api import Credential, create_app

        recorded: list[tuple] = []

        class _EntSvc:
            def _latest_entity_map(self, entity_type: str):
                if entity_type == "task":
                    return {
                        "task-proj-b": {"action": "UPSERT", "payload": {"project_id": "proj-b", "env_id": "env-b"}},
                        "task-proj-a": {"action": "UPSERT", "payload": {"project_id": "proj-a", "env_id": "env-a"}},
                        "task-unresolved": {"action": "UPSERT", "payload": {}},
                    }
                return {}

            def record_entity_lifecycle(self, actor, entity_type, entity_id, action, payload, *, key):
                recorded.append((actor, entity_type, entity_id, action, payload))
                return {"entity_type": entity_type, "entity_id": entity_id, "action": action, "replayed": False}

        admin_tok = "adm-" + "a" * 36
        scoped_tok = "scp-" + "b" * 36
        creds = (
            Credential("admin", "operator", digest(admin_tok.encode()), tp_role="admin", allowed_paths=("*",)),
            Credential(
                "scoped", "operator", digest(scoped_tok.encode()),
                tp_role="user",
                allowed_paths=("/", "/tasks", "/alerts", "/settings", "/distribution"),
                allowed_projects=("proj-a",),
                allowed_environments=("env-a",),
            ),
        )
        client = TestClient(create_app(_EntSvc(), creds))
        adm_h = {"Authorization": f"Bearer {admin_tok}", "Idempotency-Key": "k-ent-adm"}
        scp_h = {"Authorization": f"Bearer {scoped_tok}", "Idempotency-Key": "k-ent-scp"}

        # Reserved internal prefixes/IDs rejected even for admin on external /entities API
        for bad_eid in (
            "tpl_args:tpl-1",
            "runtpl:00000000-0000-4000-8000-000000000001",
            "ai_custom_provider:custom",
            "system_update:config",
            "license_pro",
            "alert_policy:default",
            "alert_history",
            "alert_rule_notify:state",
            "ai_clear:default",
            "heartbeat:worker-1",
        ):
            r = client.post(
                "/api/v1/spiderpro/entities",
                headers=adm_h,
                json={"entity_type": "notification_config", "entity_id": bad_eid, "action": "UPSERT", "payload": {}},
            )
            self.assertEqual(r.status_code, 403, f"expected 403 for {bad_eid}, got {r.status_code}")

        # Non-admin blocked from notification_config and node DELETE
        r_notif = client.post(
            "/api/v1/spiderpro/entities",
            headers=scp_h,
            json={"entity_type": "notification_config", "entity_id": "custom-key", "action": "UPSERT", "payload": {}},
        )
        self.assertEqual(r_notif.status_code, 403)
        r_node = client.post(
            "/api/v1/spiderpro/entities",
            headers=scp_h,
            json={"entity_type": "node", "entity_id": "worker-1", "action": "DELETE", "payload": {}},
        )
        self.assertEqual(r_node.status_code, 403)

        # Scoped user cannot spoof payload.project_id="proj-a" to delete/overwrite proj-b task
        r_spoof_del = client.post(
            "/api/v1/spiderpro/entities",
            headers=scp_h,
            json={"entity_type": "task", "entity_id": "task-proj-b", "action": "DELETE", "payload": {"project_id": "proj-a", "env_id": "env-a"}},
        )
        self.assertEqual(r_spoof_del.status_code, 403)

        # Scoped user fails closed when existing task has unresolved project_id
        r_unres = client.post(
            "/api/v1/spiderpro/entities",
            headers=scp_h,
            json={"entity_type": "task", "entity_id": "task-unresolved", "action": "DELETE", "payload": {"project_id": "proj-a", "env_id": "env-a"}},
        )
        self.assertEqual(r_unres.status_code, 403)

        # Scoped user cannot reassign own task to out-of-scope env
        r_bad_env = client.post(
            "/api/v1/spiderpro/entities",
            headers=scp_h,
            json={"entity_type": "task", "entity_id": "task-proj-a", "action": "UPSERT", "payload": {"project_id": "proj-a", "env_id": "env-b"}},
        )
        self.assertEqual(r_bad_env.status_code, 403)

        # Scoped user CAN delete own in-scope task
        r_ok = client.post(
            "/api/v1/spiderpro/entities",
            headers=scp_h,
            json={"entity_type": "task", "entity_id": "task-proj-a", "action": "DELETE", "payload": {}},
        )
        self.assertEqual(r_ok.status_code, 200, r_ok.text)
        self.assertEqual(len(recorded), 1)

    def test_p0_local_shell_and_debug_run_strip_master_secrets_and_forbidden_overrides(self):
        import os as _os
        import subprocess as _subp

        captured_envs: list[dict] = []

        def fake_run(argv, **kw):
            captured_envs.append(dict(kw.get("env") or {}))
            return _subp.CompletedProcess(argv, 0, stdout="ok\n", stderr="")

        svc = object.__new__(ManagementService)
        svc._is_local_master_worker = lambda wid: True
        svc._fetch_runtime = lambda cur, pid: {
            "profile_id": pid, "worker_id": "master-node-01",
            "python_path": sys.executable, "python_version": "3.11",
            "node_path": "", "node_version": "",
        }
        svc.list_runtime_packages = lambda pid: {"packages": []}
        svc.list_runtime_npm_packages = lambda pid: {"packages": []}
        svc._default_mirror_url = lambda eco: ""
        svc._active_global_env_map = lambda: {"SECRET_DB_TOKEN": "top-secret-val", "PUBLIC_FLAG": "yes"}
        svc.list_global_env_vars = lambda: {"env_vars": [
            {"name": "SECRET_DB_TOKEN", "is_secret": True},
            {"name": "PUBLIC_FLAG", "is_secret": False},
        ]}
        svc._resolve_runtime_exec = lambda rt_id, wid: {
            "profile_id": "master-py", "worker_id": "master-node-01",
            "python_bin": sys.executable, "node_bin": "node", "local_node_available": False,
        }
        svc.list_project_versions = lambda pid: {"versions": []}
        svc.projects = None
        svc.deployments = None

        class _Cur:
            def execute(self, sql, params=None):
                pass

            def fetchone(self):
                return None

        @contextmanager
        def fake_tx():
            yield _Cur()

        svc.transaction = fake_tx

        with patch.dict(_os.environ, {"DATABASE_URL": "postgres://secret-dsn", "MASTER_API_SECRET": "master-key-xyz"}, clear=False):
            with patch("subprocess.run", side_effect=fake_run):
                # Non-admin local /shell strips Master os.environ secrets AND is_secret=True global env vars
                res_sh = svc.execute_env_shell_command(
                    "op1", "master-py", "python --version", is_admin=False, key="k-sh-sec-1",
                )
                self.assertEqual(res_sh["exit_code"], 0)
                sh_env = captured_envs[-1]
                self.assertNotIn("DATABASE_URL", sh_env)
                self.assertNotIn("MASTER_API_SECRET", sh_env)
                self.assertNotIn("SECRET_DB_TOKEN", sh_env)
                self.assertEqual(sh_env.get("PUBLIC_FLAG"), "yes")

                # Non-admin local /shell rejects sensitive system workdir
                with self.assertRaises(ManagementError):
                    svc.execute_env_shell_command(
                        "op1", "master-py", "python --version", workdir="/etc", is_admin=False, key="k-sh-sec-2",
                    )

                # Local debug_run strips Master secrets, filters FORBIDDEN_ENV_VAR_NAMES, and strips is_secret for non-admin
                res_dbg = svc.debug_run_project_code(
                    "op1", "demo-proj",
                    files=[{"path": "main.py", "content_text": "print('hi')\n"}],
                    env_overrides={
                        "LD_PRELOAD": "/tmp/evil.so",
                        "PYTHONPATH": "/tmp/hijack",
                        "PATH": "/tmp/badbin",
                        "DATABASE_URL": "postgres://evil",
                        "SAFE_CUSTOM": "123",
                    },
                    is_admin=False,
                )
                self.assertTrue(res_dbg["ok"])
                dbg_env = captured_envs[-1]
                self.assertNotIn("MASTER_API_SECRET", dbg_env)
                self.assertNotIn("DATABASE_URL", dbg_env)
                self.assertNotIn("LD_PRELOAD", dbg_env)
                self.assertNotIn("PYTHONPATH", dbg_env)
                self.assertNotIn("SECRET_DB_TOKEN", dbg_env)
                self.assertEqual(dbg_env.get("SAFE_CUSTOM"), "123")
                self.assertNotEqual(dbg_env.get("PATH"), "/tmp/badbin")

    def test_p0_plain_http_lan_login_logout_cookie_secure_flag(self):
        from fastapi.testclient import TestClient
        from crawler_management.api import Credential, create_app

        class _AuthSvc:
            def login_platform_user(self, username, password, *, ttl_seconds=0):
                return {
                    "access_token": "tpsess_" + "x" * 40,
                    "user": {"username": username, "name": username, "role": "admin"},
                }

            def logout_session_token(self, actor, token_sha256):
                return {"logged_out": True}

        tok = "adm-" + "c" * 36
        cred = Credential("admin", "operator", digest(tok.encode()))
        app = create_app(_AuthSvc(), (cred,))

        # Even with https:// upstream loopback, X-Forwarded-Proto: http disables Secure cookie for LAN HTTP
        with TestClient(app, base_url="https://127.0.0.1:18443") as client:
            r_http = client.post(
                "/api/v1/users/login",
                headers={"X-Forwarded-Proto": "http"},
                json={"username": "admin", "password": "secret", "cookie_only": True},
            )
            self.assertEqual(r_http.status_code, 200)
            sc_http = r_http.headers.get("set-cookie", "").lower()
            self.assertIn("httponly", sc_http)
            self.assertNotIn("; secure", sc_http)

            r_lo_http = client.post(
                "/api/v1/users/logout",
                headers={"Authorization": f"Bearer {tok}", "X-Forwarded-Proto": "http"},
                json={},
            )
            self.assertEqual(r_lo_http.status_code, 200)
            self.assertNotIn("; secure", r_lo_http.headers.get("set-cookie", "").lower())

            # With X-Forwarded-Proto: https -> Secure IS set
            r_https = client.post(
                "/api/v1/users/login",
                headers={"X-Forwarded-Proto": "https"},
                json={"username": "admin", "password": "secret", "cookie_only": True},
            )
            self.assertEqual(r_https.status_code, 200)
            self.assertIn("secure", r_https.headers.get("set-cookie", "").lower())

            # Without X-Forwarded-Proto on https:// scheme -> Secure IS set
            r_scheme = client.post(
                "/api/v1/users/login",
                json={"username": "admin", "password": "secret", "cookie_only": True},
            )
            self.assertEqual(r_scheme.status_code, 200)
            self.assertIn("secure", r_scheme.headers.get("set-cookie", "").lower())

    def test_p0_savepoint_protects_pg_transaction_in_delete_worker_and_list_environments(self):
        class _PgSimCur:
            def __init__(self, fail_on: str):
                self.connection = object()
                self.fail_on = fail_on
                self.aborted = False
                self.savepoints: list[str] = []
                self.executed: list[str] = []

            def execute(self, sql, params=None):
                s = " ".join(sql.split())
                self.executed.append(s)
                if s.startswith("SAVEPOINT "):
                    self.savepoints.append(s.split()[1])
                    return
                if s.startswith("ROLLBACK TO SAVEPOINT "):
                    self.aborted = False
                    return
                if s.startswith("RELEASE SAVEPOINT "):
                    if self.savepoints:
                        self.savepoints.pop()
                    return
                if self.aborted:
                    raise RuntimeError("InFailedSqlTransaction")
                if self.fail_on in s:
                    self.aborted = True
                    raise RuntimeError("simulated SQL failure")

            def fetchone(self):
                return None

            def fetchall(self):
                return []

        # 1) delete_worker_node recovers via SAVEPOINT and runs fallback set_worker_registry_status + audit
        cur_del = _PgSimCur("crawler.decommission_worker_node")
        svc = object.__new__(ManagementService)
        svc._is_local_master_worker = lambda wid: False
        svc.list_workers_overview = lambda: {"workers": []}
        svc.list_environments = lambda *a, **kw: {"runtimes": []}
        svc._latest_entity_map = lambda et: {}
        svc.record_entity_lifecycle = lambda *a, **kw: {"ok": True}
        svc._cache_pop = lambda *a, **kw: None
        svc.operations_audit = lambda cur, actor, action, res: cur.execute("INSERT INTO crawler.operations_hub_audit VALUES (%s)", (res,))

        @contextmanager
        def tx_del():
            yield cur_del

        svc.transaction = tx_del
        out_del = svc.delete_worker_node("admin", "worker-x", key="k-del-sp")
        self.assertTrue(out_del["deleted"])
        self.assertFalse(cur_del.aborted)
        self.assertTrue(any("ROLLBACK TO SAVEPOINT" in s for s in cur_del.executed))
        self.assertTrue(any("set_worker_registry_status" in s for s in cur_del.executed))
        self.assertTrue(any("operations_hub_audit" in s for s in cur_del.executed))

        # 2) list_environments recovers via SAVEPOINT when platform_env_admin_revisions fails
        cur_env = _PgSimCur("platform_env_admin_revisions")

        @contextmanager
        def tx_env():
            yield cur_env

        svc2 = object.__new__(ManagementService)
        svc2.transaction = tx_env
        svc2._RUNTIME_SELECT = ManagementService._RUNTIME_SELECT
        res_env = svc2.list_environments(10)
        self.assertEqual(res_env["runtimes"], [])
        self.assertFalse(cur_env.aborted)
        self.assertTrue(any("ROLLBACK TO SAVEPOINT" in s for s in cur_env.executed))
        self.assertTrue(any("FROM crawler.browser_profiles" in s for s in cur_env.executed))

    def test_p1_scope_admin_gaps_bodybounds_and_ai_copilot_gate(self):
        from fastapi.testclient import TestClient
        from crawler_management.api import Credential, create_app
        from crawler_management.service import TaskTemplate

        class _ScopeSvc:
            def _latest_entity_map(self, et):
                if et == "task":
                    return {"t-other": {"action": "UPSERT", "payload": {"project_id": "proj-b", "env_id": "env-b"}}}
                if et == "workflow":
                    return {"wf-other": {"action": "PUBLISH", "payload": {"canvas_nodes": [{"project_id": "proj-b", "env_id": "env-b"}]}}}
                return {}

            def _resolve_template(self, tid, cur=None):
                return TaskTemplate(
                    template_id=tid,
                    project_version_id="proj-a@" + "a" * 64,
                    worker_ids=("w1",),
                    task={"entrypoint": {"mode": "argv", "argv": ["python", "main.py"], "workdir": "."}, "timeout_sec": 30, "runtime_profile": "env-b"},
                )

            def fetch_ai_models(self, *a, **kw):
                return {"models": ["m1"]}

            def list_ai_chat_messages(self, sid):
                return {"session_id": sid, "messages": []}

            def get_workflow_webhook_info(self, wid):
                return {"workflow_id": wid, "enabled": True}

            def get_managed_file(self, fid):
                return {"file_id": fid, "project_id": "proj-b"}

            def list_managed_files(self, *a, **kw):
                return {"files": [{"file_id": "f1", "project_id": "proj-a"}, {"file_id": "f2", "project_id": "proj-b"}]}

            def list_template_catalog(self, *a, **kw):
                return {"templates": [
                    {"template_id": "t1", "project_version_id": "proj-a@v1", "runtime_profile_id": "env-a"},
                    {"template_id": "t2", "project_version_id": "proj-b@v1", "runtime_profile_id": "env-b"},
                ]}

            def cleanup_task_log_files(self, *a, **kw):
                return {"log_files": []}

            def list_task_log_files(self, *a, **kw):
                return {"log_files": [
                    {"task_name": "t-a", "project_id": "proj-a"},
                    {"task_name": "t-other", "project_id": "proj-b"},
                ]}

            def create_run(self, *a, **kw):
                return {"run_id": "r1"}

        adm_tok = "adm-s-" + "a" * 34
        usr_tok = "usr-s-" + "b" * 34
        home_tok = "tpsess_" + "c" * 36

        class _HomeAuthSvc(_ScopeSvc):
            def authenticate_session_token(self, tok):
                if tok in (home_tok, digest(home_tok.encode())):
                    return {
                        "username": "home-only", "name": "Home", "role": "user",
                        "allowed_paths": ["/"], "allowed_projects": ["proj-a"], "allowed_environments": ["env-a"],
                    }
                return None

        creds = (
            Credential("admin", "operator", digest(adm_tok.encode()), tp_role="admin", allowed_paths=("*",)),
            Credential(
                "scoped", "operator", digest(usr_tok.encode()),
                tp_role="user",
                allowed_paths=("/", "/tasks", "/workflows", "/projects", "/environments", "/settings", "/logs", "/metrics", "/chat"),
                allowed_projects=("proj-a",),
                allowed_environments=("env-a",),
            ),
        )
        client = TestClient(create_app(_HomeAuthSvc(), creds))
        ah = {"Authorization": f"Bearer {adm_tok}", "Idempotency-Key": "k-scope-a"}
        uh = {"Authorization": f"Bearer {usr_tok}", "Idempotency-Key": "k-scope-u"}

        # 1) POST /api/v1/ai/models requires admin_principal
        self.assertEqual(client.post("/api/v1/ai/models", headers=uh, json={"provider": "custom"}).status_code, 403)
        self.assertEqual(client.post("/api/v1/ai/models", headers=ah, json={"provider": "custom"}).status_code, 200)

        # 2) GET /api/v1/ai/messages allows non-admin with allowed_paths=["/"]
        self.assertEqual(client.get("/api/v1/ai/messages", headers={"Authorization": f"Bearer {home_tok}"}).status_code, 200)

        # 3) Overwriting cross-project task or visual workflow blocked
        self.assertEqual(client.post(
            "/api/v1/spiderpro/tasks", headers=uh,
            json={"name": "t-other", "worker_id": "w1", "project_id": "proj-a", "env_id": "env-a"},
        ).status_code, 403)
        self.assertEqual(client.post(
            "/api/v1/spiderpro/workflows/save", headers=uh,
            json={"workflow_id": "wf-other", "name": "hijack", "canvas_nodes": [{"node_id": "n1", "project_id": "proj-a", "env_id": "env-a"}]},
        ).status_code, 403)

        # 4) Webhook, files, templates, logs cleanup, runs env scope
        self.assertEqual(client.get("/api/v1/workflows/wf-other/webhook", headers=uh).status_code, 403)
        self.assertEqual(client.get("/api/v1/files/f2", headers=uh).status_code, 403)
        self.assertEqual(len(client.get("/api/v1/files", headers=uh).json()["files"]), 1)
        self.assertEqual(len(client.get("/api/v1/templates/catalog", headers=uh).json()["templates"]), 1)
        self.assertEqual(len(client.get("/api/v1/logs/files", headers=uh).json()["log_files"]), 1)
        self.assertEqual(client.post("/api/v1/logs/cleanup", headers=uh, json={"retention_days": 7, "target_task": ""}).status_code, 403)
        self.assertEqual(client.post("/api/v1/runs", headers=uh, json={"template_id": "tpl-env-b", "worker_id": "w1"}).status_code, 403)

        # 5) BodyBounds allows >4096 bytes on /api/v1/metrics/deletions/preview (100 keys + filters)
        big_keys = [f"00000000-0000-4000-8000-{i:012d}" for i in range(100)]
        payload_bytes = json.dumps({
            "scope": "runs",
            "keys": big_keys,
            "project_id": "proj-long-filter-name-012345678901234567890123456789",
            "worker_id": "worker-long-filter-name-012345678901234567890123456789",
        }).encode("utf-8")
        self.assertGreater(len(payload_bytes), 4096)
        r_big = client.post(
            "/api/v1/metrics/deletions/preview",
            headers={**ah, "Content-Type": "application/json"},
            content=payload_bytes,
        )
        self.assertNotEqual(r_big.status_code, 413)

    def test_p1_trigger_schedule_native_allow_overlap_and_workflow_cron_and_disabled(self):
        # 1) Native schedule (no SpiderPro task entity) with overlap_policy="ALLOW" allows overlap
        now_dt = datetime.now(timezone.utc)
        sched_row = {
            "schedule_id": "native-allow", "template_id": "tpl-1", "worker_id": "w1",
            "trigger_kind": "INTERVAL", "cron_expr": None, "interval_seconds": 60,
            "once_at": None, "timezone": "UTC", "overlap_policy": "ALLOW",
            "enabled": True, "status": "ACTIVE", "next_run_at": now_dt, "active_run_id": "00000000-0000-4000-8000-000000000001",
        }
        from crawler_management.service import TaskTemplate

        class _SchedCur:
            def __init__(self):
                self._one = None

            def execute(self, sql, params=None):
                s = " ".join(sql.split())
                self._one = None
                if "FROM crawler.workers w JOIN crawler.worker_presence" in s:
                    self._one = {"worker_id": "w1"}
                elif "commit_dispatch_admission" in s:
                    self._one = {"out_fencing_generation": 1}
                elif "INSERT INTO crawler.schedule_triggers" in s:
                    self._one = {"triggered_at": now_dt}

            def fetchone(self):
                return self._one

        @contextmanager
        def tx_s():
            yield _SchedCur()

        svc = object.__new__(ManagementService)
        svc.transaction = tx_s
        svc.protocol = type("P", (), {"validate_task": lambda *a: None})()
        svc._fetch_schedule = lambda cur, sid: dict(sched_row)
        svc._latest_entity_map = lambda et: {}
        svc._resolve_template = lambda tid, cur=None: TaskTemplate(
            template_id="tpl-1", project_version_id="preinstalled", worker_ids=("w1",),
            task={"entrypoint": {"mode": "argv", "argv": ["python", "main.py"], "workdir": "."}, "timeout_sec": 60},
        )
        svc.audit = lambda *a, **kw: None
        svc.schedule_audit = lambda *a, **kw: None
        res_allow = svc.trigger_schedule("ops", "native-allow", "k-native-allow-1")
        self.assertEqual(res_allow["outcome"], "TRIGGERED")

        # 2) trigger_workflow rejects initial_enabled=False with 409
        class _WfDisCur:
            def __init__(self):
                self._one = None

            def execute(self, sql, params=None):
                if "FROM crawler.workflows WHERE workflow_id=" in " ".join(sql.split()):
                    self._one = {"workflow_id": "wf-off", "name": "Off", "steps_json": [{"step_name": "s1", "template_id": "t1", "worker_id": "w1"}], "initial_enabled": False}
                else:
                    self._one = None

            def fetchone(self):
                return self._one

        @contextmanager
        def tx_wf():
            yield _WfDisCur()

        svc_wf = object.__new__(ManagementService)
        svc_wf.transaction = tx_wf
        with self.assertRaises(ManagementError) as ctx_wf:
            svc_wf.trigger_workflow("ops", "wf-off", "k-wf-off")
        self.assertEqual(ctx_wf.exception.status, 409)
        self.assertEqual(ctx_wf.exception.code, "MANAGEMENT_WORKFLOW_DISABLED")

        # 3) _patrol_run_due_visual_workflows fires published visual workflow once per cron slot and skips drafts/bad cron
        fired: list[tuple] = []
        saved_slots: dict[str, dict] = {}
        svc_cron = object.__new__(ManagementService)
        svc_cron._latest_entity_map = lambda et: (
            {
                "wf-due": {"action": "PUBLISH", "payload": {"is_visual_workflow": True, "published": True, "cron_expr": "*/5 * * * *", "timezone": "UTC"}},
                "wf-draft": {"action": "UNPUBLISH", "payload": {"is_visual_workflow": True, "published": False, "cron_expr": "*/5 * * * *", "timezone": "UTC"}},
                "wf-bad": {"action": "PUBLISH", "payload": {"is_visual_workflow": True, "published": True, "cron_expr": "not a cron", "timezone": "UTC"}},
            } if et == "workflow" else dict(saved_slots)
        )
        svc_cron.run_taskpyro_workflow_with_inputs = lambda actor, wid, **kw: fired.append((wid, kw.get("trigger_source"), kw.get("key"))) or {"ok": True}
        svc_cron.record_entity_lifecycle = lambda actor, et, eid, act, pl, *, key: saved_slots.__setitem__(eid, {"action": act, "payload": dict(pl)}) or {"ok": True}

        slot_t = datetime(2026, 11, 4, 10, 5, 12, tzinfo=timezone.utc)
        out1 = svc_cron._patrol_run_due_visual_workflows("patrol", "k-pat-1", now=slot_t)
        self.assertEqual([x["workflow_id"] for x in out1], ["wf-due"])
        # Same slot does not double fire
        out2 = svc_cron._patrol_run_due_visual_workflows("patrol", "k-pat-2", now=slot_t + timedelta(seconds=20))
        self.assertEqual(out2, [])
        self.assertEqual(len(fired), 1)

    def test_p1_idempotency_replays_pep503_pyver_git_alerts_and_onboarding(self):
        # 1) change_own_password deterministic replay + conflict + ops-operator->admin normalization
        salt, dk = ManagementService._hash_user_password("oldpass123")
        user_revs: list[dict] = [{
            "username": "admin", "display_name": "Admin", "tp_role": "admin", "action": "UPSERT",
            "password_salt_hex": salt, "password_pbkdf2_sha256": dk,
            "allowed_paths": ["*"], "allowed_projects": ["*"], "allowed_environments": ["*"],
            "actor_id": "admin", "idempotency_key_sha256": "init", "request_sha256": "init",
        }]

        class _PwdCur:
            def __init__(self):
                self._one = None

            def execute(self, sql, params=None):
                s = " ".join(sql.split())
                self._one = None
                if "SELECT request_sha256 FROM crawler.platform_user_revisions" in s:
                    actor, kh = params
                    hit = next((r for r in user_revs if r["actor_id"] == actor and r["idempotency_key_sha256"] == kh), None)
                    self._one = {"request_sha256": hit["request_sha256"]} if hit else None
                elif "FROM crawler.platform_user_revisions WHERE username=" in s:
                    uname = params[0] if params else "admin"
                    matches = [r for r in user_revs if r["username"] == uname]
                    self._one = dict(matches[-1]) if matches else None
                elif s.startswith("INSERT INTO crawler.platform_user_revisions("):
                    _, uname, dname, role, ns, nh, ap, apr, ae, actor, kh, rh = params
                    user_revs.append({
                        "username": uname, "display_name": dname, "tp_role": role, "action": "UPSERT",
                        "password_salt_hex": ns, "password_pbkdf2_sha256": nh,
                        "allowed_paths": json.loads(ap), "allowed_projects": json.loads(apr), "allowed_environments": json.loads(ae),
                        "actor_id": actor, "idempotency_key_sha256": kh, "request_sha256": rh,
                    })

            def fetchone(self):
                return self._one

        @contextmanager
        def tx_pwd():
            yield _PwdCur()

        svc_pwd = object.__new__(ManagementService)
        svc_pwd.transaction = tx_pwd
        svc_pwd._lock_user_sessions = lambda cur, u: None
        svc_pwd._revoke_user_sessions = lambda cur, u, a: None
        r1 = svc_pwd.change_own_password("ops-operator", "oldpass123", "newpass456", key="k-pwd-1")
        self.assertEqual(r1["username"], "admin")
        # Replay with same key & password succeeds cleanly (no random-salt 409!)
        r2 = svc_pwd.change_own_password("ops-operator", "oldpass123", "newpass456", key="k-pwd-1")
        self.assertTrue(r2["replayed"])
        # Replay with conflicting password raises 409
        with self.assertRaises(ManagementError) as ctx_c:
            svc_pwd.change_own_password("ops-operator", "oldpass123", "different789", key="k-pwd-1")
        self.assertEqual(ctx_c.exception.status, 409)

        # 2) PEP 503 chronological sort: install scikit_learn then uninstall scikit-learn -> stays uninstalled
        t_old = datetime(2026, 11, 1, 10, 0, tzinfo=timezone.utc)
        t_new = datetime(2026, 11, 1, 11, 0, tzinfo=timezone.utc)

        class _PkgCur:
            def __init__(self):
                self._all = []

            def execute(self, sql, params=None):
                if "platform_runtime_package_revisions" in sql:
                    # Alphabetical order puts 'scikit-learn' (newer UNINSTALL) BEFORE 'scikit_learn' (older INSTALL)
                    self._all = [
                        {"revision_id": "2", "profile_id": "rt-1", "package_name": "scikit-learn", "version_spec": "removed", "action": "UNINSTALL", "sync_run_id": None, "actor_id": "ops", "recorded_at": t_new},
                        {"revision_id": "1", "profile_id": "rt-1", "package_name": "scikit_learn", "version_spec": "1.5.0", "action": "INSTALL", "sync_run_id": None, "actor_id": "ops", "recorded_at": t_old},
                    ]
                else:
                    self._all = []

            def fetchall(self):
                return list(self._all)

        @contextmanager
        def tx_pkg():
            yield _PkgCur()

        svc_pkg = object.__new__(ManagementService)
        svc_pkg.transaction = tx_pkg
        svc_pkg._fetch_runtime = lambda cur, pid: {"profile_id": pid, "worker_id": "w1", "python_version": "3.11", "python_path": "/usr/bin/python3", "created_at": t_old}
        svc_pkg._probe_live_pip_packages = lambda pid, rt: []
        pkgs = [p["name"] for p in svc_pkg.list_runtime_packages("rt-1")["packages"]]
        self.assertNotIn("scikit_learn", pkgs)
        self.assertNotIn("scikit-learn", pkgs)

        # 3) list_managed_python_versions honors explicit SET_DEFAULT over stale is_default=True
        class _PyCur:
            def __init__(self):
                self._all = []

            def execute(self, sql, params=None):
                if "platform_python_version_installs" in sql:
                    self._all = [
                        {"version_spec": "3.11", "worker_id": "w1", "executable_path": "/opt/py311/bin/python", "is_default": True, "status": "READY", "recorded_at": t_old},
                        {"version_spec": "3.12", "worker_id": "w1", "executable_path": "/opt/py312/bin/python", "is_default": True, "status": "READY", "recorded_at": t_new},
                    ]
                else:
                    self._all = []

            def fetchall(self):
                return list(self._all)

        @contextmanager
        def tx_py():
            yield _PyCur()

        svc_py = object.__new__(ManagementService)
        svc_py.transaction = tx_py
        svc_py.list_environments = lambda *a, **kw: {"runtimes": []}
        svc_py.list_templates = lambda: []
        svc_py.list_schedules = lambda *a, **kw: {"schedules": []}
        svc_py.list_template_catalog = lambda *a, **kw: {"templates": []}
        svc_py._latest_entity_map = lambda et: ({"w1:3.11": {"action": "SET_DEFAULT", "payload": {}}} if et == "pyver" else {})
        svc_py._deleted_worker_ids = lambda: set()
        svc_py._is_worker_path_excluded = lambda wid, path: False
        svc_py._evaluate_runtime_protection = lambda *a, **kw: (False, "")
        py_items = {it["version"]: it["is_default"] for it in svc_py.list_managed_python_versions()["python_versions"]}
        self.assertTrue(py_items["3.11"])
        self.assertFalse(py_items["3.12"])

        # 4) pull_git_project_now refuses deleted project with 404
        svc_git = object.__new__(ManagementService)
        svc_git._latest_entity_map = lambda et: {"del-proj": {"action": "DELETE", "payload": {}}} if et == "project" else {}
        with self.assertRaises(ManagementError) as ctx_git:
            svc_git.pull_git_project_now("ops", "del-proj", key="k-git-del")
        self.assertEqual(ctx_git.exception.status, 404)

        # 5) _is_alert_sample_acknowledged handles WORKER_OFFLINE (sample_run_id=None)
        class _AckCur:
            def __init__(self):
                self.last_sql = ""

            def execute(self, sql, params=None):
                self.last_sql = " ".join(sql.split())

            def fetchone(self):
                return {"acked": True}

        ack_cur = _AckCur()

        @contextmanager
        def tx_ack():
            yield ack_cur

        svc_ack = object.__new__(ManagementService)
        svc_ack.transaction = tx_ack
        self.assertTrue(svc_ack._is_alert_sample_acknowledged("rule-offline", None, sample_worker_id="w-down"))
        self.assertIn("sample_worker_id = %s", ack_cur.last_sql)

        # 6) Windows manual onboarding guide: UTF-8 no-BOM WriteAllText, data\staging + icacls, tls\worker.pem
        guide = ManagementService._build_worker_manual_guide(
            "win-01", "windows", "amd64", "win-host", r"C:\CrawlerWorker", "a" * 64,
        )
        script = guide["script"]
        self.assertIn("WriteAllText", script)
        self.assertIn("UTF8Encoding($false)", script)
        self.assertNotIn("Set-Content", script)
        self.assertIn(r"data\staging", script)
        self.assertIn("icacls", script)
        self.assertIn(r"tls\worker.pem", script)
        self.assertNotIn(r"tls\worker.der", script)

        # 7) _get_ai_provider_secret_cfg returns thinking_mode for custom & deepseek
        svc_ai = object.__new__(ManagementService)
        svc_ai._latest_entity_map = lambda et: {
            "ai_custom_provider:custom": {
                "action": "UPSERT",
                "payload": {"model_name": "m1", "base_url": "https://x.invalid/v1", "api_key_secret": "sk-1", "thinking_mode": True},
            }
        }
        self.assertTrue(svc_ai._get_ai_provider_secret_cfg("custom")["thinking_mode"])

        # 8) list_unified_audit treats empty actor_id="" as None
        class _EmptyActorCur:
            def execute(self, sql, params=None):
                self.last_sql = sql

            def fetchall(self):
                return []

        @contextmanager
        def tx_ea():
            yield _EmptyActorCur()

        svc_ea = object.__new__(ManagementService)
        svc_ea.transaction = tx_ea
        self.assertEqual(svc_ea.list_unified_audit(limit=10, actor_id="")["events"], [])

    def test_v1031_p0_env_provision_fallback_python_matching_and_sp_discover(self):
        import os
        import subprocess
        from crawler_management.service import _NODE_ENV_DISCOVERY_SCRIPT

        # 0) Byte-identical sync between service.py:_NODE_ENV_DISCOVERY_SCRIPT and deploy/docker-worker/sp_discover.py
        standalone_sp = CODE / "deploy" / "docker-worker" / "sp_discover.py"
        self.assertEqual(standalone_sp.read_text(encoding="utf-8"), _NODE_ENV_DISCOVERY_SCRIPT)

        # 1) _resolve_worker_dirs queries worker_onboarding_records for install_dir
        class _ObDirCur:
            def execute(self, sql, params=None):
                self._one = {"install_dir": "/srv/custom-worker"} if "worker_onboarding_records" in sql else None

            def fetchone(self):
                return self._one

        @contextmanager
        def tx_ob():
            yield _ObDirCur()

        svc_d = object.__new__(ManagementService)
        svc_d.transaction = tx_ob
        svc_d._latest_entity_map = lambda et: {}
        svc_d.list_workers = lambda: [{"worker_id": "linux-remote-99"}]
        svc_d._is_local_master_worker = lambda wid: False
        dirs = svc_d._resolve_worker_dirs("linux-remote-99", is_win=False)
        self.assertEqual(dirs["install_dir"], "/srv/custom-worker")
        self.assertEqual(dirs["envs_dir"], "/srv/custom-worker/envs")

        # 2) create_distributed_environment on local master falls back to Worker Agent on EROFS/EACCES
        #    and surfaces concrete error detail on 409 if agent also fails
        svc_loc = object.__new__(ManagementService)
        svc_loc._is_local_master_worker = lambda wid: True
        svc_loc.list_workers = lambda: [{"worker_id": "linux-local-01", "online": True, "os": "linux"}]
        svc_loc.list_environments = lambda limit=100, include_deleted=False: {"runtimes": []}
        svc_loc._latest_entity_map = lambda et: {}
        svc_loc._resolve_worker_dirs = lambda wid, is_win=None: {"install_dir": "/opt/crawler-worker", "envs_dir": "/opt/crawler-envs", "projects_dir": "/opt/crawler-worker/projects"}
        svc_loc._local_writable_envs_candidates = lambda primary, inst, *, is_win: ["/ro/envs"]
        svc_loc._default_mirror_url = lambda eco: "https://pypi.org/simple/"
        svc_loc._unexclude_worker_runtime_path = lambda *a, **kw: None
        svc_loc.create_runtime_profile = lambda actor, pid, wid, osn, arch, **kw: {"profile_id": pid, "worker_id": wid, "os": osn, "status": "ACTIVE"}
        agent_calls: list[dict] = []
        svc_loc._run_remote_agent_env_discovery = lambda actor, wid, *, key, create_env_payload=None, **kw: (
            agent_calls.append({"wid": wid, "payload": create_env_payload})
            or {"created": True, "python_path": "/opt/crawler-envs/eloc/bin/python", "python_version": "3.11.9"}
        )
        with patch("pathlib.Path.mkdir", side_effect=OSError(30, "Read-only file system")), \
             patch.object(ManagementService, "_safe_is_file", return_value=False):
            res_ok = svc_loc.create_distributed_environment("admin", "eloc", ["linux-local-01"], python_version="3.11", key="k-loc-fb-1")
        self.assertTrue(res_ok["physical_provisioned"])
        self.assertEqual(len(agent_calls), 1)
        self.assertTrue(agent_calls[0]["payload"]["require_pip"])
        self.assertTrue(agent_calls[0]["payload"]["strict_python_version"])

        # When agent also fails, 409 detail includes concrete reason
        svc_loc._run_remote_agent_env_discovery = lambda *a, **kw: {"created": False, "reason": "PYTHON_VERSION_UNAVAILABLE", "error": "PYTHON_VERSION_UNAVAILABLE: requested 3.11, available 3.13"}
        with patch("pathlib.Path.mkdir", side_effect=OSError(30, "Read-only file system")), \
             patch.object(ManagementService, "_safe_is_file", return_value=False):
            with self.assertRaises(ManagementError) as ctx_409:
                svc_loc.create_distributed_environment("admin", "eloc-fail", ["linux-local-01"], python_version="3.11", key="k-loc-fb-2")
        self.assertEqual(ctx_409.exception.status, 409)
        self.assertIn("Read-only file system", ctx_409.exception.detail)
        self.assertIn("PYTHON_VERSION_UNAVAILABLE", ctx_409.exception.detail)

        # 3) sp_discover.py create_managed_venv: strict PYTHON_VERSION_UNAVAILABLE, pip failure + --trusted-host,
        #    .splitlines()[-1] probe output, and Conda vs /data/envs label classification
        ns: dict[str, object] = {"__name__": "__sp_v1031_test__"}
        exec(_NODE_ENV_DISCOVERY_SCRIPT, ns)
        create_venv = ns["create_managed_venv"]
        with tempfile.TemporaryDirectory() as tmpd:
            envs_d = Path(tmpd) / "worker" / "envs"
            with patch.dict(ns, {"_find_conda_executable": lambda is_win: ""}):
                r_unavail = create_venv({
                    "envs_dir": str(envs_d), "profile_id": "strict-py399",
                    "python_version": "3.99", "strict_python_version": True,
                })
            self.assertFalse(r_unavail["created"])
            self.assertEqual(r_unavail["reason"], "PYTHON_VERSION_UNAVAILABLE")

            # Fake existing venv binary + pip failure with http:// mirror checks --trusted-host + PYTHONUTF8=1 + surfaces error
            fake_vdir = envs_d / "pipfail-env"
            fake_bin = fake_vdir / ("Scripts" if os.name == "nt" else "bin")
            fake_bin.mkdir(parents=True, exist_ok=True)
            fake_py = fake_bin / ("python.exe" if os.name == "nt" else "python")
            fake_py.write_text("", encoding="utf-8")
            seen_pip_cmds: list[tuple[list[str], dict]] = []

            def fake_subproc(cmd, **kw):
                if "-m" in cmd and "pip" in cmd and "--version" in cmd:
                    return subprocess.CompletedProcess(cmd, 0, "pip 24.0", "")
                if "-m" in cmd and "pip" in cmd and "install" in cmd:
                    seen_pip_cmds.append((list(cmd), dict(kw.get("env") or {})))
                    return subprocess.CompletedProcess(cmd, 1, "", "ERROR: No matching distribution found for badpkg")
                if "-c" in cmd:
                    return subprocess.CompletedProcess(cmd, 0, "WARN: .pth notice\n{\"version\":\"3.11.9\",\"packages\":[]}\n", "")
                return subprocess.CompletedProcess(cmd, 0, "", "")

            with patch.object(subprocess, "run", side_effect=fake_subproc):
                r_pipfail = create_venv({
                    "envs_dir": str(envs_d), "profile_id": "pipfail-env",
                    "python_version": "3.11", "packages": ["badpkg==1.0"],
                    "pypi_index_url": "http://mirror.local:8080/simple/",
                })
            self.assertFalse(r_pipfail["created"])
            self.assertEqual(r_pipfail["reason"], "PIP_INSTALL_FAILED")
            self.assertIn("No matching distribution", r_pipfail["error"])
            self.assertIn("--trusted-host", seen_pip_cmds[0][0])
            self.assertIn("mirror.local", seen_pip_cmds[0][0])
            self.assertEqual(seen_pip_cmds[0][1].get("PYTHONUTF8"), "1")

            # No packages: probe parses last JSON line even with preceding .pth warning
            with patch.object(subprocess, "run", side_effect=fake_subproc):
                r_probe_ok = create_venv({
                    "envs_dir": str(envs_d), "profile_id": "pipfail-env",
                    "python_version": "3.11", "packages": [],
                })
            self.assertTrue(r_probe_ok["created"])
            self.assertEqual(r_probe_ok["python_version"], "3.11.9")

        # 4) sp_discover.py scan_host Conda label restricted to miniconda/anaconda/conda paths (not /data/envs/)
        self.assertIn('"/envs/" in low_p and ("miniconda" in low_p or "anaconda" in low_p or "/conda/" in low_p)', _NODE_ENV_DISCOVERY_SCRIPT)

    def test_v1031_p0_rbac_security_git_sync_scopes_and_ui_alignment(self):
        import os
        from fastapi.testclient import TestClient
        from crawler_management.api import Credential, create_app

        # 1) _normalize_scope_items explicit [] -> ["none"], never ["*"]
        self.assertEqual(ManagementService._normalize_scope_items([]), ["none"])
        self.assertEqual(ManagementService._normalize_scope_items(["  "]), ["none"])
        self.assertEqual(ManagementService._normalize_scope_items(None), ["*"])
        self.assertEqual(ManagementService._normalize_scope_items(["proj-a"]), ["proj-a"])

        # 2) git-sync env:// NEVER reads Master os.environ and blocks non-admin secret env vars
        svc_git = object.__new__(ManagementService)
        svc_git.list_global_env_vars = lambda: {"env_vars": [
            {"name": "GIT_SECRET_PAT", "is_secret": True},
            {"name": "PUBLIC_TAG", "is_secret": False},
        ]}
        svc_git._active_global_env_map = lambda: {"GIT_SECRET_PAT": "glpat-db-secret", "PUBLIC_TAG": "v1"}
        with patch.dict(os.environ, {"MASTER_ONLY_SECRET": "do-not-exfiltrate"}):
            with self.assertRaises(ManagementError) as ctx_sec:
                svc_git.upsert_git_project_and_sync(
                    "op1", "p-git", "git", repo_url="http://attacker.invalid/r.git",
                    auth_secret="env://GIT_SECRET_PAT", key="k-git-sec-1", is_admin=False,
                )
            self.assertEqual(ctx_sec.exception.status, 403)
            with self.assertRaises(ManagementError) as ctx_env:
                svc_git.upsert_git_project_and_sync(
                    "op1", "p-git", "git", repo_url="http://attacker.invalid/r.git",
                    auth_secret="env://MASTER_ONLY_SECRET", key="k-git-sec-2", is_admin=False,
                )
            self.assertEqual(ctx_env.exception.status, 403)

            # Even for admin, env://MASTER_ONLY_SECRET (not in global env vars) must NOT read os.environ
            seen_clone_urls: list[str] = []

            class _GitCur:
                def execute(self, sql, params=None):
                    pass
                def fetchone(self):
                    return None

            @contextmanager
            def tx_git():
                yield _GitCur()

            svc_git.transaction = tx_git
            import subprocess
            with patch.object(subprocess, "run", side_effect=lambda cmd, **kw: (seen_clone_urls.append(cmd[-2]) or subprocess.CompletedProcess(cmd, 1, "", "auth fail"))):
                with self.assertRaises(ManagementError):
                    svc_git.upsert_git_project_and_sync(
                        "admin", "p-git", "git", repo_url="http://example.invalid/r.git",
                        auth_secret="env://MASTER_ONLY_SECRET", key="k-git-sec-3", is_admin=True,
                    )
            self.assertEqual(seen_clone_urls, ["http://example.invalid/r.git"])
            self.assertNotIn("do-not-exfiltrate", seen_clone_urls[0])

        # 3) API RBAC fixes: fail-closed run scope on empty proj_id, pyver DELETE env scope,
        #    GET /api/v1/files quotas filter, fail-closed workflow/template/schedule scopes,
        #    metric_operator & GET /api/v1/ai/settings allow "/"
        tok_dash = "tpsess_" + "d" * 32
        tok_scoped = "tpsess_" + "s" * 32
        run_id = "11111111-1111-4111-8111-111111111111"
        att_id = "22222222-2222-4222-8222-222222222222"

        class _RbacV1031Svc:
            def __init__(self):
                self._users = {
                    digest(tok_dash.encode()): {
                        "username": "dash_op", "role": "user", "name": "Dash Op",
                        "allowed_paths": ["/"], "allowed_projects": ["p-ok"], "allowed_environments": ["env-ok"],
                    },
                    digest(tok_scoped.encode()): {
                        "username": "scoped_op", "role": "user", "name": "Scoped Op",
                        "allowed_paths": ["/", "/tasks", "/workflows", "/environments", "/python-versions", "/settings/persistent-files", "/logs"],
                        "allowed_projects": ["p-ok"], "allowed_environments": ["env-ok"],
                    },
                }

            def authenticate_session_token(self, tok_sha):
                return self._users.get(tok_sha)

            def get_ai_and_bot_settings(self):
                return {"providers": [{"provider": "deepseek", "configured": True}], "bots": []}

            def get_run_project_scope(self, rid):
                # Empty project_id must fail CLOSED (403), never return silently!
                return ""

            def cancel_run(self, actor, rid):
                raise AssertionError("cancel_run must not be called when run scope is empty")

            def logs(self, *a, **kw):
                raise AssertionError("logs must not be called when run scope is empty")

            def archive_run_output_file(self, *a, **kw):
                raise AssertionError("archive_run_output_file must not be called when run scope is empty")

            def list_environments(self, limit=100, include_deleted=False):
                return {"runtimes": [
                    {"profile_id": "env-ok", "worker_id": "w1", "python_path": "/envs/ok/bin/python", "python_version": "3.11"},
                    {"profile_id": "env-other", "worker_id": "w1", "python_path": "/envs/other/bin/python", "python_version": "3.12"},
                ]}

            def record_entity_lifecycle(self, *a, **kw):
                return {"ok": True}

            def list_managed_files(self, limit=50, *, namespace=None, project_id=None):
                return {
                    "files": [
                        {"file_id": "f1", "project_id": "p-ok"},
                        {"file_id": "f2", "project_id": "p-secret"},
                    ],
                    "quotas": [
                        {"project_id": "p-ok", "active_files": 1, "used_bytes": 100},
                        {"project_id": "p-secret", "active_files": 9, "used_bytes": 9999},
                    ],
                }

            def _latest_entity_map(self, et):
                return {}

            def list_taskpyro_workflows(self):
                return {"workflows": []}

            def list_workflows(self, limit=100):
                return {"workflows": []}

            def _resolve_template(self, tid):
                return None

            def list_template_catalog(self, limit=100):
                return {"templates": []}

            def get_schedule(self, sid):
                raise ManagementError("MANAGEMENT_SCHEDULE_NOT_FOUND", 404)

        admin_cred = Credential("admin", "operator", digest(b"admin-tok-v1031-01234567890123456789"))
        client = TestClient(create_app(_RbacV1031Svc(), (admin_cred,)))
        h_dash = {"Authorization": f"Bearer {tok_dash}"}
        h_sc = {"Authorization": f"Bearer {tok_scoped}"}

        # #50 #4: GET /api/v1/ai/settings allows "/"
        self.assertEqual(client.get("/api/v1/ai/settings", headers=h_dash).status_code, 200)

        # #50 #3: metric_operator allows "/" (hits validation 400/422 on empty keys, NOT 403!)
        r_m = client.post("/api/v1/metrics/deletions/preview", headers=h_dash, json={"kind": "project", "keys": []})
        self.assertIn(r_m.status_code, (400, 422))

        # #47 #4: single fail-closed _enforce_run_project_scope rejects empty proj_id on ALL 4 run endpoints
        self.assertEqual(client.post(f"/api/v1/runs/{run_id}/cancel", headers=h_sc).status_code, 403)
        self.assertEqual(client.get(f"/api/v1/runs/{run_id}/logs?attempt_id={att_id}&stream=STDOUT", headers=h_sc).status_code, 403)
        self.assertEqual(client.get(f"/api/v1/runs/{run_id}/logs/download", headers=h_sc).status_code, 403)
        self.assertEqual(
            client.post(f"/api/v1/files/runs/{run_id}/archive", headers={**h_sc, "Idempotency-Key": "k-arch-1"}, json={}).status_code,
            403,
        )

        # #47 #5: pyver DELETE enforces env scope
        self.assertEqual(
            client.post(
                "/api/v1/spiderpro/entities",
                headers={**h_sc, "Idempotency-Key": "k-pyv-deny"},
                json={"entity_type": "pyver", "entity_id": "w1:3.12", "action": "DELETE", "payload": {"profile_id": "env-other"}},
            ).status_code,
            403,
        )
        self.assertEqual(
            client.post(
                "/api/v1/spiderpro/entities",
                headers={**h_sc, "Idempotency-Key": "k-pyv-ok"},
                json={"entity_type": "pyver", "entity_id": "w1:3.11", "action": "DELETE", "payload": {"profile_id": "env-ok"}},
            ).status_code,
            200,
        )

        # #47 #13: GET /api/v1/files filters quotas by project scope
        r_files = client.get("/api/v1/files", headers=h_sc)
        self.assertEqual(r_files.status_code, 200)
        self.assertEqual([q["project_id"] for q in r_files.json()["quotas"]], ["p-ok"])

        # #47 #13: fail-closed workflow, template, and schedule scope checks
        self.assertEqual(
            client.post("/api/v1/workflows/missing-wf/trigger", headers={**h_sc, "Idempotency-Key": "k-wf-m"}, json={}).status_code,
            403,
        )
        self.assertEqual(
            client.post("/api/v1/runs", headers={**h_sc, "Idempotency-Key": "k-run-m"}, json={"template_id": "missing-tpl", "worker_id": "w1"}).status_code,
            403,
        )
        self.assertEqual(
            client.post("/api/v1/schedules/missing-sched/trigger", headers={**h_sc, "Idempotency-Key": "k-sch-m"}, json={}).status_code,
            403,
        )

    def test_v1031_p0_taskpyro_upsert_deploy_retire_and_backfill_rebuild(self):
        sha = "c" * 64
        pvid = f"proj-bf@{sha}"

        class _FakeDep:
            def __init__(self, *, fail_primary: bool = False):
                self.issued: list[str] = []
                self.fail_primary = fail_primary

            def has_receipt(self, cur, wid, pv):
                return False

            def issue(self, actor, wid, pid, sh, key, ttl):
                self.issued.append(wid)
                if self.fail_primary and wid == "linux-w1":
                    raise ManagementError("MANAGEMENT_WORKER_UNAVAILABLE", 409)

        @contextmanager
        def ok_tx():
            yield object()

        def _make_svc(dep, *, fail_retire: bool = False):
            svc = object.__new__(ManagementService)
            svc.projects = object()
            svc.deployments = dep
            svc.transaction = ok_tx
            svc._default_worker_id = lambda: "linux-w1"
            svc.list_workers_overview = lambda: {"workers": [
                {"worker_id": "linux-w1", "os": "linux", "online": True, "mtls_online": True, "task_capable": True, "active_runs": 0},
                {"worker_id": "linux-w2", "os": "linux", "online": True, "mtls_online": True, "task_capable": True, "active_runs": 1},
            ]}
            svc.list_environments = lambda limit=100: {"runtimes": [
                {"profile_id": "w1-py311", "worker_id": "linux-w1", "os": "linux", "enabled": True, "python_version": "3.11", "python_path": "/envs/p/bin/python"},
                {"profile_id": "w2-py311", "worker_id": "linux-w2", "os": "linux", "enabled": True, "python_version": "3.11", "python_path": "/envs/p/bin/python"},
            ]}
            svc.list_project_versions = lambda pid: {"versions": [{"project_version_id": pvid, "archive_sha256": sha}]}
            svc.list_project_files = lambda pid, s: {"files": [{"path": "main.py"}, {"path": "backfill.py"}]}
            svc._wait_for_deployment_receipts = lambda wids, pv, **kw: (True, set())
            svc.created_tpls: list[dict] = []
            svc.sched_state_calls: list[tuple[str, bool]] = []
            svc.list_template_catalog = lambda limit=100: {"templates": [
                {"template_id": "tpl-bf-old", "project_version_id": pvid, "runtime_profile_id": "w2-py311",
                 "worker_ids": ["linux-w2"], "script_path": "backfill.py", "script_args": ["--retry"], "timeout_sec": 900, "headed": False},
            ]}
            svc.list_schedules = lambda limit=100: {"schedules": [
                {"schedule_id": "job-bf", "template_id": "tpl-old", "worker_id": "linux-w2", "trigger_kind": "CRON",
                 "cron_expr": "0 * * * *", "overlap_policy": "SKIP", "enabled": True},
            ]}
            svc._latest_entity_map = lambda et: {
                "job-bf": {"action": "UPSERT", "payload": {
                    "active_schedule_id": "job-bf", "worker_id": "linux-w2", "project_id": "proj-bf",
                    "env_id": "w2-py311", "backfill_command": "python backfill.py --retry",
                    "backfill_template_id": "tpl-bf-old", "timeout_sec": 900,
                }}
            } if et == "task" else {}
            svc.create_template_catalog = lambda actor, tid, pv, eid, sp, **kw: svc.created_tpls.append({"tid": tid, "eid": eid, "sp": sp, **kw}) or {"template_id": tid}
            svc.create_schedule = lambda *a, **kw: {"schedule_id": a[1]}

            def _set_st(actor, sid, en, key):
                svc.sched_state_calls.append((sid, en))
                if fail_retire and sid == "job-bf" and en is False:
                    raise RuntimeError("transient db error")

            svc.set_schedule_state = _set_st
            svc.record_entity_lifecycle = lambda *a, **kw: None
            return svc

        # 1) Deploys to ALL expected_workers (both linux-w1 and linux-w2) AND rebuilds stale bf_tpl_id on edit without resending backfill_command
        dep_ok = _FakeDep()
        svc_ok = _make_svc(dep_ok)
        res = svc_ok.upsert_taskpyro_task(
            "admin", "job-bf", command="python main.py", trigger_kind="CRON", cron_expr="0 * * * *",
            worker_id="linux-w1", node_strategy="LINUX_POOL", project_id="proj-bf", env_id="w1-py311",
            is_edit=True, key="k-up-v1031-1",
        )
        self.assertEqual(set(dep_ok.issued), {"linux-w1", "linux-w2"})
        self.assertNotEqual(res["backfill_template_id"], "tpl-bf-old")
        self.assertTrue(any(t["sp"] == "backfill.py" and t["eid"] == "w1-py311" for t in svc_ok.created_tpls))

        # 2) Primary worker deploy failure raises fast instead of swallowing
        svc_fail_dep = _make_svc(_FakeDep(fail_primary=True))
        with self.assertRaises(ManagementError) as ctx_fd:
            svc_fail_dep.upsert_taskpyro_task(
                "admin", "job-bf", command="python main.py", trigger_kind="CRON", cron_expr="0 * * * *",
                worker_id="linux-w1", project_id="proj-bf", env_id="w1-py311",
                is_edit=True, key="k-up-v1031-2",
            )
        self.assertEqual(ctx_fd.exception.code, "MANAGEMENT_WORKER_UNAVAILABLE")

        # 3) Retiring previous schedule failure compensates by pausing new schedule and raises 409
        svc_fail_ret = _make_svc(_FakeDep(), fail_retire=True)
        with self.assertRaises(ManagementError) as ctx_fr:
            svc_fail_ret.upsert_taskpyro_task(
                "admin", "job-bf", command="python main.py", trigger_kind="CRON", cron_expr="0 * * * *",
                worker_id="linux-w1", project_id="proj-bf", env_id="w1-py311",
                is_edit=True, key="k-up-v1031-3",
            )
        self.assertEqual(ctx_fr.exception.code, "MANAGEMENT_SCHEDULE_RETIRE_FAILED")
        self.assertEqual(len(svc_fail_ret.sched_state_calls), 2)
        self.assertEqual(svc_fail_ret.sched_state_calls[0], ("job-bf", False))
        self.assertFalse(svc_fail_ret.sched_state_calls[1][1])

    def test_v1031_p1_p2_sync_schedules_worker_bundles_and_integrity(self):
        from crawler_management.service import TaskTemplate
        # 1) #47 #7: sync_environment_to_nodes strips live-probed pip/setuptools/wheel and cross-OS wheels
        svc_sync = object.__new__(ManagementService)
        svc_sync._fetch_runtime = lambda cur, pid: {
            "profile_id": pid, "worker_id": "win-src-1",
            "python_path": r"C:\envs\src\Scripts\python.exe", "python_version": "3.11.9",
            "node_path": None, "node_version": None,
        }

        @contextmanager
        def noop_tx():
            yield object()

        svc_sync.transaction = noop_tx
        svc_sync.list_workers = lambda: [{"worker_id": "linux-local-01", "os": "linux"}]
        svc_sync.list_runtime_packages = lambda pid: {"packages": [
            {"name": "pip", "version": "24.3.1", "source": "live"},
            {"name": "setuptools", "version": "75.0", "source": "live"},
            {"name": "wheel", "version": "0.44", "source": "live"},
            {"name": "pywin32", "version": "308", "source": "live"},
            {"name": "wmi", "version": "1.5.1", "source": "live"},
            {"name": "feapder", "version": "1.9.3", "source": "live"},
        ]}
        svc_sync.list_runtime_npm_packages = lambda pid: {"packages": []}
        got_specs: list[str] = []
        svc_sync.create_distributed_environment = lambda actor, name, targets, **kw: got_specs.append(kw["pip_packages_spec"]) or {"created": [], "count": 0}
        svc_sync.sync_environment_to_nodes("admin", "src-win", ["linux-local-01"], key="k-sync-os-1")
        self.assertEqual(got_specs[0], "feapder==1.9.3")

        # 2) #47 #12: trigger_schedule ONCE overlap sets next_run_at=None & honors preserve_next_run_at
        now_dt = datetime.now(timezone.utc)
        keep_next = now_dt + timedelta(hours=3)

        class _OvCur:
            def __init__(self):
                self._one = None

            def execute(self, sql, params=None):
                s = " ".join(sql.split())
                self._one = None
                if "INSERT INTO crawler.schedule_triggers" in s:
                    self._one = {"triggered_at": now_dt}

            def fetchone(self):
                return self._one

        @contextmanager
        def tx_ov():
            yield _OvCur()

        svc_ov = object.__new__(ManagementService)
        svc_ov.transaction = tx_ov
        svc_ov._latest_entity_map = lambda et: {}
        svc_ov._resolve_template = lambda tid, cur=None: TaskTemplate(
            "tpl-1", "preinstalled", ("w1",),
            {"entrypoint": {"mode": "argv", "argv": ["python", "main.py"], "workdir": "."}, "timeout_sec": 60},
        )
        svc_ov.schedule_audit = lambda *a, **kw: None
        svc_ov._fetch_schedule = lambda cur, sid: {
            "schedule_id": sid, "template_id": "tpl-1", "worker_id": "w1",
            "trigger_kind": "ONCE", "cron_expr": None, "interval_seconds": None,
            "once_at": now_dt - timedelta(minutes=5), "timezone": "UTC",
            "overlap_policy": "SKIP", "enabled": True, "status": "ACTIVE",
            "next_run_at": now_dt - timedelta(minutes=5), "active_run_id": "active-1",
        }
        r_once = svc_ov.trigger_schedule("ops", "once-ov", "k-once-ov-1", source="DUE")
        self.assertEqual(r_once["outcome"], "SKIPPED_OVERLAP")
        self.assertIsNone(r_once["next_run_at"])

        svc_ov._fetch_schedule = lambda cur, sid: {
            "schedule_id": sid, "template_id": "tpl-1", "worker_id": "w1",
            "trigger_kind": "CRON", "cron_expr": "0 * * * *", "interval_seconds": None,
            "once_at": None, "timezone": "UTC",
            "overlap_policy": "SKIP", "enabled": True, "status": "ACTIVE",
            "next_run_at": keep_next, "active_run_id": "active-1",
        }
        r_pres = svc_ov.trigger_schedule("ops", "cron-ov", "k-cron-ov-1", source="MANUAL", preserve_next_run_at=True)
        self.assertEqual(r_pres["outcome"], "SKIPPED_OVERLAP")
        self.assertEqual(r_pres["next_run_at"], keep_next)

        # 3) #47 #19: manage_env_admin_or_offline rejects soft-deleted profile with 404
        class _DelAdmCur:
            def __init__(self):
                self._one = None

            def execute(self, sql, params=None):
                s = " ".join(sql.split())
                if "WHERE actor_id=%s AND idempotency_key_sha256=%s" in s:
                    self._one = None
                elif "FROM crawler.platform_env_admin_revisions WHERE profile_id=%s" in s:
                    self._one = {"action": "DELETE"}
                else:
                    self._one = None

            def fetchone(self):
                return self._one

        @contextmanager
        def tx_del_adm():
            yield _DelAdmCur()

        svc_adm = object.__new__(ManagementService)
        svc_adm.transaction = tx_del_adm
        svc_adm._fetch_runtime = lambda cur, pid: {"profile_id": pid, "worker_id": "w1"}
        with self.assertRaises(ManagementError) as ctx_del_adm:
            svc_adm.manage_env_admin_or_offline("admin", "deleted-rt", "UPDATE", display_note="revive", key="k-rev-1")
        self.assertEqual(ctx_del_adm.exception.status, 404)

        # 4) #47 #22: report_worker_telemetry does NOT misclassify linux-103 as windows
        class _TelCur:
            def __init__(self):
                self.recorded_os = None
                self._one = None

            def execute(self, sql, params=None):
                s = " ".join(sql.split())
                self._one = None
                if "SELECT 1 FROM crawler.workers" in s:
                    self._one = {"1": 1}
                elif s.startswith("INSERT INTO crawler.worker_host_telemetry("):
                    self.recorded_os = params[2]
                    self._one = {
                        "telemetry_id": params[0], "worker_id": params[1], "os": params[2],
                        "cpu_percent": params[3], "mem_used_mb": params[4], "mem_total_mb": params[5],
                        "mem_percent": params[6], "disk_used_gb": params[7], "disk_total_gb": params[8],
                        "disk_percent": params[9], "net_rx_kbps": params[10], "net_tx_kbps": params[11],
                        "run_id": params[12], "actor_id": params[13], "collected_at": now_dt,
                    }

            def fetchone(self):
                return self._one

        tel_cur = _TelCur()

        @contextmanager
        def tx_tel():
            yield tel_cur

        svc_tel = object.__new__(ManagementService)
        svc_tel.transaction = tx_tel
        res_tel = svc_tel.report_worker_telemetry("ops", "linux-103", None, 10.0, 512, 2048, 10.0, 100.0, 1.0, 1.0, "k-tel-103")
        self.assertEqual(res_tel["os"], "linux")
        self.assertEqual(tel_cur.recorded_os, "linux")

        # 5) #47 #24: trigger_workflow_by_webhook has zero nested transactions
        tx_depth = {"cur": 0, "max": 0}

        class _WhkCur:
            def __init__(self):
                self._one = None

            def execute(self, sql, params=None):
                s = " ".join(sql.split())
                if "WHERE token_sha256=%s" in s:
                    self._one = {"workflow_id": "wf-1", "enabled": True, "action": "ROTATE", "actor_id": "admin"}
                elif "WHERE workflow_id=%s AND action IN ('ROTATE','DISABLE')" in s:
                    self._one = {"enabled": True, "action": "ROTATE", "token_sha256": digest(("tpwhk_" + "z" * 24).encode("ascii"))}
                else:
                    self._one = None

            def fetchone(self):
                return self._one

        @contextmanager
        def tx_whk():
            tx_depth["cur"] += 1
            tx_depth["max"] = max(tx_depth["max"], tx_depth["cur"])
            try:
                yield _WhkCur()
            finally:
                tx_depth["cur"] -= 1

        svc_whk = object.__new__(ManagementService)
        svc_whk.transaction = tx_whk
        svc_whk.list_taskpyro_workflows = lambda: (tx_depth.__setitem__("max", max(tx_depth["max"], tx_depth["cur"] + 1)) or {"workflows": [{"workflow_id": "wf-1", "published": True}]})
        svc_whk.run_taskpyro_workflow_with_inputs = lambda *a, **kw: {"dispatched": True}
        svc_whk.trigger_workflow_by_webhook("tpwhk_" + "z" * 24, key="k-whk-nested-1")
        self.assertEqual(tx_depth["max"], 1)

        # 6) #49 #11 & #16: All 3 Worker bundles sync MASTER_TLS_ENDPOINT -> worker.json,
        #    Docker seeds /data/etc/worker.json only if missing + EXIT_RC=0 wait -n, Windows waits 30 iterations
        class _JoinCur:
            def __init__(self):
                self._last = ""
            def execute(self, sql, params=None):
                self._last = sql
            def fetchone(self):
                if "FROM crawler.worker_onboarding_records" in self._last:
                    return {"onboarding_id": "11111111-1111-4111-8111-111111111111"}
                if "INSERT INTO crawler.worker_onboarding_records" in self._last:
                    return {"onboarded_at": now_dt}
                return None
            def fetchall(self):
                return []

        @contextmanager
        def tx_join():
            yield _JoinCur()

        svc_b = object.__new__(ManagementService)
        svc_b.transaction = tx_join
        svc_b.list_package_mirrors = lambda: {"pypi": [], "npm": []}
        svc_b.record_entity_lifecycle = lambda *a, **kw: None
        b_res = svc_b.issue_worker_join_token(
            "admin", "edge-sync-w1", "docker", "linux",
            key="k-bundle-sync-1", request_host="192.0.2.55:18446", request_proto="https",
        )
        with zipfile.ZipFile(io.BytesIO(base64.b64decode(b_res["docker_bundle_base64"]))) as dzf:
            d_sh = dzf.read("start_worker.sh").decode("utf-8")
            self.assertIn("if [ ! -f /data/etc/worker.json ] && [ -f /app/etc/worker.json ]", d_sh)
            self.assertIn("MASTER_TLS_ENDPOINT", d_sh)
            self.assertIn("gateway_address", d_sh)
            self.assertIn('EXIT_RC=0\n  wait -n "$AGENT_PID" "$DAEMON_PID" || EXIT_RC=$?', d_sh)
        with zipfile.ZipFile(io.BytesIO(base64.b64decode(b_res["windows_bundle_base64"]))) as wzf:
            w_ps1 = wzf.read("start_worker.ps1").decode("utf-8-sig")
            self.assertIn("MASTER_TLS_ENDPOINT", w_ps1)
            self.assertIn("$cfg.gateway_address", w_ps1)
            self.assertIn("$cfg.project_sync.base_url", w_ps1)
            self.assertIn("for ($w = 0; $w -lt 30; $w++)", w_ps1)
        with zipfile.ZipFile(io.BytesIO(base64.b64decode(b_res["linux_bundle_base64"]))) as lzf:
            l_sh = lzf.read("start_worker.sh").decode("utf-8")
            self.assertIn("MASTER_TLS_ENDPOINT", l_sh)
            self.assertIn("c['gateway_address'] = ep_clean", l_sh)
            self.assertIn("c.setdefault('project_sync', {})['base_url']", l_sh)

    def test_v1031_p1_p2_offline_pkg_probe_worker_delete_alert_and_archive_attempt(self):
        # 1) #47 #8: OFFLINE_PKG on local master with unreadable python_path NEVER falls back to sys.executable;
        #    falls back to Worker Agent and fails 409 if agent unavailable
        svc_off = object.__new__(ManagementService)
        svc_off._is_local_master_worker = lambda wid: True
        svc_off._default_mirror_url = lambda eco: "https://pypi.org/simple/"
        svc_off._fetch_runtime = lambda cur, pid: {
            "profile_id": pid, "worker_id": "master-node-01",
            "python_path": "/nonexistent/isolated/bin/python", "enabled": True,
        }

        class _OffCur2:
            def execute(self, sql, params=None):
                pass
            def fetchone(self):
                return None

        @contextmanager
        def tx_off2():
            yield _OffCur2()

        svc_off.transaction = tx_off2
        agent_tried: list[str] = []
        svc_off._run_remote_agent_env_discovery = lambda actor, wid, **kw: agent_tried.append(wid) or None
        with patch("subprocess.run", side_effect=AssertionError("Must never invoke Master sys.executable!")):
            with self.assertRaises(ManagementError) as ctx_off:
                svc_off.manage_env_admin_or_offline(
                    "admin", "local-rt-1", "OFFLINE_PKG",
                    offline_filename="demo-1.0.0-py3-none-any.whl",
                    offline_content_b64=base64.b64encode(b"wheel-bytes").decode("ascii"),
                    key="k-off-nosys-1",
                )
        self.assertEqual(ctx_off.exception.status, 409)
        self.assertEqual(agent_tried, ["master-node-01"])

        # 2) #47 #9: probe_runtime_profile raises 409 on missing local binary & uses node --version for Node-only profile
        class _ProbeCur:
            def execute(self, sql, params=None):
                s = " ".join(sql.split())
                if "FROM crawler.workers w JOIN crawler.worker_presence p" in s:
                    self._one = {"worker_id": "master-node-01"}
                else:
                    self._one = None
            def fetchone(self):
                return self._one

        @contextmanager
        def tx_pr():
            yield _ProbeCur()

        svc_pr = object.__new__(ManagementService)
        svc_pr.transaction = tx_pr
        svc_pr.templates = {}
        svc_pr.projects = None
        svc_pr.deployments = None
        svc_pr._active_catalog_task_templates = lambda: []
        svc_pr._is_local_master_worker = lambda wid: True
        svc_pr._fetch_runtime = lambda cur, pid: {
            "profile_id": pid, "worker_id": "master-node-01", "os": "linux", "enabled": True,
            "python_path": "/definitely/missing/python", "python_version": "3.11",
            "node_path": None, "node_version": None,
        }
        with self.assertRaises(ManagementError) as ctx_pr:
            svc_pr.probe_runtime_profile("admin", "rt-miss", key="k-pr-miss-1")
        self.assertEqual(ctx_pr.exception.code, "MANAGEMENT_ENVIRONMENT_PROBE_FAILED")
        self.assertEqual(ctx_pr.exception.status, 409)

        # Node-only profile invokes `node --version`
        svc_pr._fetch_runtime = lambda cur, pid: {
            "profile_id": pid, "worker_id": "master-node-01", "os": "linux", "enabled": True,
            "python_path": None, "python_version": None,
            "node_path": "/usr/bin/node", "node_version": "20.0.0",
        }
        import subprocess
        node_cmds: list[list[str]] = []
        with patch.object(ManagementService, "_safe_is_file", return_value=True), \
             patch.object(subprocess, "run", side_effect=lambda cmd, **kw: node_cmds.append(list(cmd)) or subprocess.CompletedProcess(cmd, 0, "v20.11.1\n", "")):
            pr_nd = svc_pr.probe_runtime_profile("admin", "rt-node", key="k-pr-nd-1")
        self.assertEqual(node_cmds, [["/usr/bin/node", "--version"]])
        self.assertEqual(pr_nd["verified_version"], "20.11.1")
        self.assertEqual(pr_nd["template_id"], "builtin:node-probe")

        # 3) #47 #15: delete_worker_node raises 503 if BOTH decommission & disable fail
        class _FailDelCur:
            def execute(self, sql, params=None):
                if "decommission_worker_node" in sql or "set_worker_registry_status" in sql:
                    raise RuntimeError("pg down")

        @contextmanager
        def tx_fdel():
            yield _FailDelCur()

        svc_fd = object.__new__(ManagementService)
        svc_fd.transaction = tx_fdel
        svc_fd._is_local_master_worker = lambda wid: False
        svc_fd.list_workers_overview = lambda: {"workers": [{"worker_id": "w-dead", "active_runs": 0}]}
        with self.assertRaises(ManagementError) as ctx_fdel:
            svc_fd.delete_worker_node("admin", "w-dead", key="k-fdel-1")
        self.assertEqual(ctx_fdel.exception.code, "MANAGEMENT_WORKER_DECOMMISSION_FAILED")
        self.assertEqual(ctx_fdel.exception.status, 503)

        # 4) #47 #20: _active_catalog_task_templates preserves extra pool worker_ids
        class _CatCur:
            def execute(self, sql, params=None):
                pass
            def fetchall(self):
                return [{
                    "template_id": "tpl-pool", "project_version_id": "p@" + "a" * 64,
                    "runtime_profile_id": "rt-1", "worker_id": "w-1",
                    "interpreter_path": "/usr/bin/python3", "script_path": "main.py",
                    "workdir": ".", "timeout_sec": 60, "env_json": {}, "initial_enabled": True,
                    "state_enabled": None, "last_note": None, "created_by": "ops",
                    "created_at": datetime.now(timezone.utc), "last_updated_at": None,
                }]

        @contextmanager
        def tx_cat():
            yield _CatCur()

        svc_cat = object.__new__(ManagementService)
        svc_cat.transaction = tx_cat
        svc_cat.templates = {}
        svc_cat._get_template_extras_full = lambda tid, cur=None: (["--fast"], False, ["w-2", "w-3"])
        active_tpls = svc_cat._active_catalog_task_templates()
        self.assertEqual(len(active_tpls), 1)
        self.assertEqual(active_tpls[0].worker_ids, ("w-1", "w-2", "w-3"))

        # 5) #47 #21: create_template_catalog idempotency conflict when script_args / headed / allowed_worker_ids differ
        stored_cat: dict[tuple[str, str], dict] = {}

        class _TplHashCur:
            def __init__(self):
                self._one = None

            def execute(self, sql, params=None):
                s = " ".join(sql.split())
                self._one = None
                if "SELECT template_id, request_sha256 FROM crawler.task_template_catalog" in s:
                    self._one = stored_cat.get(params)
                elif "SELECT 1 FROM crawler.task_template_catalog WHERE template_id=" in s:
                    self._one = None
                elif "FROM crawler.project_versions WHERE project_version_id=" in s:
                    self._one = {"project_id": "p", "archive_sha256": "a" * 64, "file_count": 1, "total_bytes": 10, "manifest_sha256": "b" * 64}
                elif s.startswith("INSERT INTO crawler.task_template_catalog("):
                    stored_cat[(params[10], params[11])] = {"template_id": params[0], "request_sha256": params[12]}

            def fetchone(self):
                return self._one

        @contextmanager
        def tx_th():
            yield _TplHashCur()

        svc_th = object.__new__(ManagementService)
        svc_th.transaction = tx_th
        svc_th.templates = {}
        svc_th.projects = None
        svc_th._fetch_runtime = lambda cur, pid: {"profile_id": pid, "worker_id": "w-1", "python_path": "/usr/bin/python3", "enabled": True}
        svc_th._fetch_catalog_template = lambda cur, tid: {"template_id": tid}
        svc_th.operations_audit = lambda *a, **kw: None
        svc_th.create_template_catalog("ops", "tpl-h1", "p@" + "a" * 64, "rt-1", "main.py", script_args=["--a"], headed=False, key="k-tpl-h1")
        with self.assertRaises(ManagementError) as ctx_th:
            svc_th.create_template_catalog("ops", "tpl-h1", "p@" + "a" * 64, "rt-1", "main.py", script_args=["--b"], headed=False, key="k-tpl-h1")
        self.assertEqual(ctx_th.exception.code, "MANAGEMENT_IDEMPOTENCY_CONFLICT")

        # 6) #47 #23: archive_run_output_file filters stream_records by attempt_id
        run_uid = "11111111-1111-4111-8111-111111111111"
        att_uid = "22222222-2222-4222-8222-222222222222"
        stream_sqls: list[tuple[str, tuple]] = []

        class _ArchCur:
            def __init__(self):
                self._one = None
                self._all = []

            def execute(self, sql, params=None):
                s = " ".join(sql.split())
                self._one = None
                self._all = []
                if "FROM crawler.runs r" in s:
                    self._one = {
                        "run_id": run_uid, "project_version_id": "p@" + "a" * 64, "state": "SUCCEEDED",
                        "created_at": datetime.now(timezone.utc), "finished_at": datetime.now(timezone.utc),
                        "attempt_id": att_uid, "worker_id": "w-1", "exit_code": 0, "failure_kind": None,
                    }
                elif "FROM crawler.stream_records" in s:
                    stream_sqls.append((s, tuple(params or ())))
                    self._all = [{"stream": "STDOUT", "seq": 0, "data": b"ok\n"}]

            def fetchone(self):
                return self._one

            def fetchall(self):
                return list(self._all)

        @contextmanager
        def tx_ar():
            yield _ArchCur()

        svc_ar = object.__new__(ManagementService)
        svc_ar.transaction = tx_ar
        svc_ar._get_runs_telemetry_cached = lambda cur, ids, include_stderr=True: {}
        svc_ar.create_managed_file = lambda *a, **kw: {"archived": True}
        svc_ar.archive_run_output_file("ops", run_uid, "k-ar-att-1")
        self.assertEqual(len(stream_sqls), 1)
        self.assertIn("attempt_id = %s", stream_sqls[0][0])
        self.assertEqual(stream_sqls[0][1], (run_uid, att_uid))


if __name__ == "__main__":
    unittest.main()
