"""Migration file/plan checks. Actual SQL is a separate --sql regression step."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import unittest
from urllib.parse import urlsplit

CODE = Path(__file__).resolve().parents[1]


class MigrationManifestTests(unittest.TestCase):
    def setUp(self):
        self.manifest = json.loads((CODE / "migrations/manifest.json").read_text(encoding="utf-8"))
        self.node = shutil.which("node")

    def test_schema_and_target_major_match_infrastructure(self):
        self.assertEqual(self.manifest["schema"], "crawler.pg-migrations.v1")
        self.assertEqual(self.manifest["target_major"], 17)
        self.assertEqual(self.manifest["schema_name"], "crawler")

    def test_source_checksums_and_registered_sql_match(self):
        revisions = self.manifest["revisions"]
        self.assertEqual([r["version"] for r in revisions], list(range(1, len(revisions) + 1)))
        self.assertEqual({r["file"] for r in revisions}, {p.name for p in (CODE / "migrations").glob("*.sql")})
        for revision in revisions:
            self.assertEqual(hashlib.sha256((CODE / "migrations" / revision["file"]).read_bytes()).hexdigest(), revision["sha256"])

    def test_dispatch_core_migration_bytes_are_frozen_and_identity_is_forward_only(self):
        core = (CODE / "migrations/0001_dispatch_core.sql").read_bytes()
        self.assertEqual(hashlib.sha256(core).hexdigest(), "61ed0414e33d20c3d9f17ab4b30f3e68a08fa942215de90a354605a66fc8f874")
        self.assertEqual([item["name"] for item in self.manifest["revisions"]], ["dispatch_core", "identity_dispatch", "acceptance_message_digest", "hello_identity_audit", "service_roles", "terminal_resolution", "task_started", "stream_durable_ack", "dispatch_admission", "dispatch_lifecycle", "dispatch_replacement", "message_ledger", "worker_presence", "relay_claim_reconcile", "operator_control", "control_intent_retry", "execution_control", "cancel_intent_replay", "management_api", "project_versions", "project_deployments", "audit_read", "schedules", "environments", "metrics_alerts", "access_files_notifications", "system_settings", "templates_scheduler_nodes_audit", "automation_workflows_node_control", "online_edit_env_templates_retention", "runtime_provisioning_credentials_notify_retry", "runtime_install_options", "runtime_env_lifecycle_cleanup", "unattended_patrol_daemon", "worker_onboarding_telemetry", "taskpyro_users", "taskpyro_envvars_and_sessions", "runtime_packages", "distributed_nodes_and_mirrors", "taskpyro_full_parity", "taskpyro_entity_lifecycle", "reconcile_expired_running_attempt", "alert_high_tech_fail_rate", "task_template_timeout_24h", "gateway_auto_lease_scan_fn", "cancel_unaccepted_leased_attempt", "auto_lease_and_worker_lifecycle", "metric_projection_deletions"])
        identity = (CODE / "migrations/0002_identity_dispatch.sql").read_text(encoding="utf-8")
        for name in ("workers", "worker_certificates", "dispatch_inbox", "outbox_relay_claims", "audit_events"):
            self.assertIn(f"CREATE TABLE crawler.{name}", identity)
        self.assertIn("legacy-unverified.invalid", identity)
        adapter = (CODE / "src/crawler_storage/dispatch.py").read_text(encoding="utf-8")
        self.assertIn("FOR UPDATE OF o SKIP LOCKED", adapter)
        for forbidden in ("CREATE ROLE", "CREATE USER", "ALTER SYSTEM", "CREATE EXTENSION", "DROP SCHEMA", "DROP TABLE"):
            self.assertNotIn(forbidden, identity.upper())
        roles = (CODE / "migrations/0005_service_roles.sql").read_text(encoding="utf-8").upper()
        self.assertEqual(roles.count("CREATE ROLE"), 4)
        for name in ("CRAWLER_MIGRATOR", "CRAWLER_GATEWAY", "CRAWLER_RELAY", "CRAWLER_REGISTRY"):
            self.assertIn("CREATE ROLE " + name + " NOLOGIN", roles)
        commands = "\n".join(line for line in roles.splitlines() if not line.lstrip().startswith("--"))
        self.assertNotIn("PASSWORD", commands)
        self.assertNotIn(" LOGIN", " " + commands)
        self.assertNotIn("SUPERUSER", roles.replace("NOSUPERUSER", ""))

    def test_hello_roles_and_lock_helpers_are_explicit_and_closed(self):
        hello = (CODE / "migrations/0004_hello_identity_audit.sql").read_text(encoding="utf-8")
        roles = (CODE / "migrations/0005_service_roles.sql").read_text(encoding="utf-8")
        self.assertIn("guard_worker_sessions BEFORE UPDATE OR DELETE", hello)
        self.assertIn("worker.hello.accepted", hello)
        self.assertIn("worker.identity.snapshot_refreshed", hello)
        self.assertIn("NOT LIKE '%certificate_sha256%'", hello)
        self.assertIn("NOT LIKE '%actor_kind%'", hello)
        self.assertIn("lock_worker_identity", roles)
        self.assertIn("lock_dispatch_assignment", roles)
        self.assertIn("SECURITY DEFINER", roles)
        self.assertIn("SET search_path=pg_catalog,crawler", roles)
        self.assertIn("UPDATE (accepted_at)", roles)
        self.assertNotIn("GRANT UPDATE ON TABLE crawler.runs", roles)
        self.assertIn("service role is not an unprivileged NOLOGIN group", roles)
        terminal = (CODE / "migrations/0006_terminal_resolution.sql").read_text(encoding="utf-8")
        self.assertIn("dispatch.terminal.committed", terminal)
        self.assertIn("commit_terminal_resolution", terminal)
        self.assertNotIn("GRANT UPDATE", terminal.upper())
        self.assertNotIn("CREATE ROLE", terminal.upper())
        started = (CODE / "migrations/0007_task_started.sql").read_text(encoding="utf-8")
        self.assertIn("dispatch.task.started", started)
        self.assertIn("commit_task_started", started)
        self.assertIn("started_message_id", started)
        self.assertIn("REVOKE ALL ON FUNCTION crawler.commit_task_started(uuid,uuid) FROM PUBLIC", started)
        self.assertIn("GRANT EXECUTE ON FUNCTION crawler.commit_task_started(uuid,uuid) TO crawler_gateway", started)
        self.assertNotIn("GRANT UPDATE", started.upper())
        self.assertNotIn("CREATE ROLE", started.upper())
        durable = (CODE / "migrations/0008_stream_durable_ack.sql").read_text(encoding="utf-8")
        self.assertIn("stream_records", durable)
        self.assertIn("stream_batches", durable)
        self.assertIn("UNIQUE (event_id)", durable)
        self.assertNotIn("GRANT UPDATE", durable.upper())
        self.assertNotIn("CREATE ROLE", durable.upper())
        ledger = (CODE / "migrations/0012_message_ledger.sql").read_text(encoding="utf-8")
        self.assertIn("message_ledger", ledger)

        presence = (CODE / "migrations/0013_worker_presence.sql").read_text(encoding="utf-8")
        self.assertIn("worker_presence", presence)
        self.assertIn("mark_worker_online", presence)
        self.assertIn("mark_worker_heartbeat", presence)
        self.assertIn("mark_worker_offline", presence)
        self.assertIn("mark_stale_workers_offline", presence)
        reconcile = (CODE / "migrations/0014_relay_claim_reconcile.sql").read_text(encoding="utf-8")
        self.assertIn("purge_stale_outbox_claims", reconcile)
        self.assertIn("dispatch_replacement_candidates", reconcile)
        self.assertIn("started_at IS NULL", reconcile)
        self.assertNotIn("GRANT SELECT", reconcile.upper())
        view_select = reconcile.split("CREATE VIEW crawler.dispatch_replacement_candidates", 1)[1].split("FROM", 1)[0]
        self.assertNotIn("task_payload", view_select)
        self.assertNotIn("lease_token_sha256", view_select)
        self.assertIn("message_id uuid PRIMARY KEY", ledger)
        self.assertIn("SELECT, INSERT", ledger)
        self.assertNotIn("GRANT UPDATE", ledger.upper())
        self.assertNotIn("GRANT UPDATE ON TABLE crawler.runs", roles)

        operator = (CODE / "migrations/0015_operator_control.sql").read_text(encoding="utf-8")
        self.assertIn("actor_kind IN (''worker'',''operator'')", operator)
        self.assertIn("dispatch.cancel.requested", operator)
        self.assertNotIn("CREATE ROLE", operator.upper())
        retry = (CODE / "migrations/0016_control_intent_retry.sql").read_text(encoding="utf-8")
        self.assertIn("control_intents", retry)
        self.assertIn("claim_next_control_intent", retry)
        self.assertIn("mark_control_intent_delivered", retry)
        self.assertIn("mark_control_intent_stale", retry)
        definition = retry.split("CREATE TABLE crawler.control_intents", 1)[1].split("CREATE INDEX", 1)[0]
        self.assertNotIn("lease_token", definition.lower())
        self.assertNotIn("task_payload", definition.lower())

    def test_stream_durable_ack_has_closed_gateway_write_shape_and_append_only_guards(self):
        durable = (CODE / "migrations/0008_stream_durable_ack.sql").read_text(encoding="utf-8")
        self.assertIn("CREATE TABLE crawler.stream_batches", durable)
        self.assertIn("CREATE TABLE crawler.stream_records", durable)
        self.assertIn("message_id uuid PRIMARY KEY", durable)
        self.assertIn("UNIQUE (event_id)", durable)
        self.assertIn("PRIMARY KEY (run_id, attempt_id, stream, seq)", durable)
        self.assertIn("BEFORE UPDATE OR DELETE ON crawler.stream_batches", durable)
        self.assertIn("BEFORE UPDATE OR DELETE ON crawler.stream_records", durable)
        self.assertIn("REVOKE ALL ON FUNCTION crawler.guard_stream_append_only() FROM PUBLIC", durable)
        self.assertIn("REVOKE ALL ON TABLE crawler.stream_batches, crawler.stream_records FROM PUBLIC", durable)
        self.assertIn("REVOKE ALL ON TABLE crawler.stream_batches, crawler.stream_records FROM crawler_gateway", durable)
        self.assertIn("GRANT SELECT, INSERT ON TABLE crawler.stream_batches, crawler.stream_records TO crawler_gateway", durable)
        commands = "\n".join(line for line in durable.splitlines() if not line.lstrip().startswith("--")).upper()
        for forbidden in ("GRANT UPDATE", "GRANT DELETE", "GRANT TRUNCATE", "GRANT ALL", "SECURITY DEFINER", "CREATE ROLE"):
            self.assertNotIn(forbidden, commands)

    def test_sql_has_no_probe_global_changes_or_auto_down(self):
        sql = (CODE / "migrations/0001_dispatch_core.sql").read_text(encoding="utf-8")
        commands = "\n".join(line for line in sql.splitlines() if not line.lstrip().startswith("--")).upper()
        for forbidden in ("DROP SCHEMA", "DROP TABLE", "ALTER SYSTEM", "CREATE EXTENSION", "CREATE ROLE", "CREATE USER", "\\SET", "\\CONNECT"):
            self.assertNotIn(forbidden, commands)
        self.assertNotIn("BEGIN;", commands)
        self.assertNotIn("COMMIT;", commands)

    def test_fencing_owner_and_ack_tables_exist_but_no_fake_log_storage(self):
        sql = (CODE / "migrations/0001_dispatch_core.sql").read_text(encoding="utf-8")
        for name in ("runs", "run_attempts", "outbox_messages", "dispatch_resolutions"):
            self.assertIn(f"CREATE TABLE crawler.{name}", sql)
        for key in ("fencing_generation", "worker_id", "lease_token_sha256", "attempt_requires_outbox_fk", "resolution_terminal_fk"):
            self.assertIn(key, sql)
        self.assertNotIn("CREATE TABLE crawler.logs", sql)

    def test_plan_cli_does_not_load_database_or_accept_dsn(self):
        if not self.node:
            self.skipTest("Node unavailable; offline plan CLI not run")
        completed = subprocess.run([self.node, str(CODE / "migrate_database.mjs"), "--plan"], capture_output=True, text=True, encoding="utf-8")
        self.assertEqual(completed.returncode, 0, completed.stderr)
        report = json.loads(completed.stdout)
        self.assertFalse(report["database_contacted"])
        self.assertEqual(len(report["revisions"]), len(self.manifest["revisions"]))
        completed = subprocess.run([self.node, str(CODE / "migrate_database.mjs"), "--dsn", "fixture-do-not-echo"], capture_output=True, text=True, encoding="utf-8")
        self.assertEqual(completed.returncode, 2)
        self.assertNotIn("fixture-do-not-echo", completed.stderr)

    def test_node_dependency_is_exact_and_lock_has_integrity(self):
        package = json.loads((CODE / "package.json").read_text(encoding="utf-8"))
        self.assertEqual(package["devDependencies"]["@electric-sql/pglite"], "0.3.14")
        lock = json.loads((CODE / "package-lock.json").read_text(encoding="utf-8"))
        artifact = lock["packages"]["node_modules/@electric-sql/pglite"]
        self.assertEqual(artifact["version"], "0.3.14")
        self.assertTrue(artifact["integrity"].startswith("sha512-"))
        source = urlsplit(artifact["resolved"])
        self.assertEqual(source.scheme, "https")
        self.assertIsNone(source.username)
        self.assertIsNone(source.password)


if __name__ == "__main__":
    unittest.main(verbosity=2)
