import importlib.util
from pathlib import Path
import unittest

CODE = Path(__file__).resolve().parents[1]
MOD_PATH = CODE / "deploy/scripts/nightly_run_audit.py"
spec = importlib.util.spec_from_file_location("nightly_run_audit_mod", MOD_PATH)
audit = importlib.util.module_from_spec(spec)
spec.loader.exec_module(audit)


class NightlyRunAuditTests(unittest.TestCase):
    def test_evaluate_cluster_readiness_ready_and_issue_detection(self):
        workers = {
            "workers": [
                {"worker_id": "master-node-01", "online": True, "telemetry": {"cpu_percent": 3.0, "mem_percent": 11.0, "disk_percent": 38.8}},
                {"worker_id": "linux-worker-01", "online": True, "telemetry": {"cpu_percent": 1.0, "mem_percent": 6.2, "disk_percent": 15.1}},
            ]
        }
        tasks = {
            "tasks": [
                {
                    "id": "demo-spider-daily", "worker_id": "linux-worker-01", "trigger_kind": "CRON",
                    "sched_rule": "Cron: 0 2 * * *", "next_run": "2026-11-27T02:00:00+08:00",
                    "active": True, "timeout_sec": 2400, "backfill_command": "python run.py --no-fresh",
                    "backfill_template_id": "tpl-bf",
                    "last_run": {"run_id": "r1", "state": "SUCCEEDED", "telemetry": {"request_health_rate_pct": 100.0, "technical_failures": 0, "items_succeeded": 14337}},
                },
            ]
        }
        settings = {
            "health": {"schema_version": 44},
            "capacity": {"pg_database_bytes": 240000000, "alert_events_count": 2260},
            "certificates": [
                {"worker_id": "master-node-01", "status": "VALID", "certificate_sha256": "a" * 64, "days_remaining": 364},
                {"worker_id": "linux-worker-01", "status": "VALID", "certificate_sha256": "b" * 64, "days_remaining": 364},
            ],
            "checkpoints": [
                {"checkpoint_id": "pg-drill-1", "checkpoint_kind": "RECOVERY_DRILL", "created_at": "2026-11-26T15:15:00Z"},
                {"checkpoint_id": "pg-backup-1", "checkpoint_kind": "BACKUP_MANIFEST", "created_at": "2026-11-26T15:14:00Z"},
            ],
        }
        alerts = {"rules": [{"rule_id": "r1", "enabled": True, "last_alert_status": "OK"}]}

        rep = audit.evaluate_cluster_readiness(
            workers_payload=workers, tasks_payload=tasks, settings_payload=settings, alerts_payload=alerts,
        )
        self.assertEqual(rep["status"], "READY")
        self.assertEqual(rep["issues"], [])
        self.assertEqual(rep["latest_recovery_drill"]["checkpoint_id"], "pg-drill-1")
        txt = audit.format_text_report(rep)
        self.assertIn("[READY]", txt)
        self.assertIn("demo-spider-daily", txt)
        digest = audit.format_wecom_digest(rep)
        self.assertIn("【SpiderPro 每日运维晨报】", digest)
        self.assertIn("pg-backup-1", digest)
        self.assertIn("pg-drill-1", digest)
        self.assertIn("364", digest)

        # Offline worker & expiring cert trigger CRITICAL
        workers["workers"][1]["online"] = False
        settings["certificates"][0]["days_remaining"] = 12
        rep2 = audit.evaluate_cluster_readiness(
            workers_payload=workers, tasks_payload=tasks, settings_payload=settings, alerts_payload=alerts,
        )
        self.assertEqual(rep2["status"], "CRITICAL")
        codes = {i["code"] for i in rep2["issues"]}
        self.assertIn("WORKER_OFFLINE", codes)
        self.assertIn("CERT_EXPIRING_SOON", codes)

        # Active scheduled task FAILED with low health triggers LAST_RUN_FAILED (CRITICAL if <80%, WARNING if 80..95%)
        workers["workers"][1]["online"] = True
        settings["certificates"][0]["days_remaining"] = 300
        tasks["tasks"][0]["last_run"] = {
            "run_id": "r-fail-low", "state": "FAILED",
            "telemetry": {"request_health_rate_pct": 77.2, "technical_failures": 250, "items_succeeded": 8764},
        }
        rep3 = audit.evaluate_cluster_readiness(
            workers_payload=workers, tasks_payload=tasks, settings_payload=settings, alerts_payload=alerts,
        )
        self.assertEqual(rep3["status"], "CRITICAL")
        self.assertTrue(any(i["code"] == "LAST_RUN_FAILED" and i["severity"] == "CRITICAL" for i in rep3["issues"]))

        tasks["tasks"][0]["last_run"]["telemetry"]["request_health_rate_pct"] = 86.5
        rep4 = audit.evaluate_cluster_readiness(
            workers_payload=workers, tasks_payload=tasks, settings_payload=settings, alerts_payload=alerts,
        )
        self.assertEqual(rep4["status"], "WARN")
        self.assertTrue(any(i["code"] == "LAST_RUN_FAILED" and i["severity"] == "WARNING" for i in rep4["issues"]))

        # High-health (>=95%) failure stays suppressed (READY)
        tasks["tasks"][0]["last_run"]["telemetry"]["request_health_rate_pct"] = 98.5
        rep5 = audit.evaluate_cluster_readiness(
            workers_payload=workers, tasks_payload=tasks, settings_payload=settings, alerts_payload=alerts,
        )
        self.assertEqual(rep5["status"], "READY")

    def test_ephemeral_session_login_and_guaranteed_logout_on_error(self):
        import os
        from unittest import mock

        logged_out = []
        os.environ["TEST_SP_AUDIT_PWD"] = "synthetic-test-pwd"
        try:
            with mock.patch.object(audit, "login_session", return_value="tpsess_" + ("x" * 40)) as m_login, \
                 mock.patch.object(audit, "fetch_json", side_effect=RuntimeError("BOOM_FETCH")), \
                 mock.patch.object(audit, "logout_session", side_effect=lambda op, base, tok: logged_out.append(tok)):
                rc = audit.main(["--base-url", "https://127.0.0.1:18446", "--username", "admin", "--password-env", "TEST_SP_AUDIT_PWD"])
            self.assertEqual(rc, 1)
            m_login.assert_called_once()
            self.assertEqual(logged_out, ["tpsess_" + ("x" * 40)])
        finally:
            os.environ.pop("TEST_SP_AUDIT_PWD", None)


if __name__ == "__main__":
    unittest.main()
