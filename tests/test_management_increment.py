"""Offline exact-delta deployment/rollback tests. No remote/service commands."""
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

EXPECTED_UID = os.geteuid() if hasattr(os, "geteuid") else 0

CODE = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("management_increment", CODE / "deploy/scripts/management_increment.py")
increment = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(increment)


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


class ManagementIncrementTests(unittest.TestCase):
    def fixture(self, raw):
        root, control = Path(raw) / "installed", Path(raw) / "staging"
        control.mkdir()
        files = {}
        for name in increment.PAYLOAD:
            target, source = root / name, control / "payload" / name
            target.parent.mkdir(parents=True, exist_ok=True)
            source.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(("old:" + name).encode())
            source.write_bytes(("new:" + name).encode())
            files[name] = sha(target)
        manifest = root / "etc/python-runtime-manifest.json"
        manifest.parent.mkdir()
        manifest.write_text(json.dumps({"schema": "fixture", "files": files}))
        pins = [root / ("deploy/preflight/" + role + ".sh") for role in ("management", "artifacts")]
        for pin in pins:
            pin.parent.mkdir(parents=True, exist_ok=True)
            pin.write_text("checked " + str(manifest) + " file " + sha(manifest) + "\nKEEP_ORIGINAL_CHECKER_CONFIG_PIN\n")
        release = {name: sha(control / "payload" / name) for name in increment.PAYLOAD}
        (control / "payload.json").write_text(json.dumps(release))
        services = {role: {"MainPID": str(i), "ActiveState": "active"}
                    for i, role in enumerate(("management-https", "worker-artifacts", "gateway", "edge"), 1)}
        before = {"pass": True, "services": services}
        after = {"pass": True, "services": {**services, "management-https": {"MainPID": "8", "ActiveState": "active"}}}
        ops = SimpleNamespace(MANIFEST=manifest, PINS=pins, sha=sha,
            snapshot=Mock(side_effect=[before, after]), real_preflights=Mock(return_value={"all": "ok"}),
            inventory=lambda: {"schema": "fixture", "files": {name: sha(root / name) for name in increment.PAYLOAD}},
            atomic=lambda path, data, mode: path.write_bytes(data))
        return root, control, ops, before, after, release

    def test_exact_increment_backs_up_and_restarts_only_management(self):
        with tempfile.TemporaryDirectory() as raw:
            root, control, ops, before, after, release = self.fixture(raw)
            originals = {p: p.read_bytes() for p in [*(root / name for name in increment.PAYLOAD), ops.MANIFEST, *ops.PINS]}
            with patch.multiple(increment, APP=root, CONTROL=control, EXPECTED_UID=EXPECTED_UID), patch.object(increment, "service") as service, patch.object(increment.time, "sleep"):
                report = increment.deploy(ops)
            self.assertTrue(report["pass"])
            self.assertFalse(report["rollback"])
            self.assertEqual(report["services_restarted"], ["management-https"])
            self.assertEqual([c.args for c in service.call_args_list], [("stop",), ("start",)])
            for path, original in originals.items():
                self.assertEqual((Path(report["backup_root"]) / path.relative_to(root)).read_bytes(), original)
            for name in increment.PAYLOAD:
                self.assertEqual(sha(root / name), release[name])
            for pin in ops.PINS:
                self.assertIn(sha(ops.MANIFEST), pin.read_text())
                self.assertIn("KEEP_ORIGINAL_CHECKER_CONFIG_PIN", pin.read_text())
            self.assertEqual(report["after"], after)

    def test_preflight_failure_rolls_back_before_restarting(self):
        with tempfile.TemporaryDirectory() as raw:
            root, control, ops, before, _, _ = self.fixture(raw)
            originals = {p: p.read_bytes() for p in [*(root / name for name in increment.PAYLOAD), ops.MANIFEST, *ops.PINS]}
            ops.real_preflights.side_effect = [RuntimeError("REAL_PREFLIGHT_FAILED"), {"all": "ok"}]
            ops.snapshot.side_effect = [before, before]
            with patch.multiple(increment, APP=root, CONTROL=control, EXPECTED_UID=EXPECTED_UID), patch.object(increment, "service") as service, patch.object(increment.time, "sleep"):
                report = increment.deploy(ops)
            self.assertFalse(report["pass"])
            self.assertTrue(report["rollback"])
            self.assertEqual([c.args for c in service.call_args_list], [("stop",), ("stop",), ("start",)])
            for path, original in originals.items():
                self.assertEqual(path.read_bytes(), original)

    def test_baseline_drift_never_stops_service(self):
        ops = SimpleNamespace(snapshot=Mock(return_value={"pass": False}))
        with patch.object(increment, "service") as service:
            with self.assertRaisesRegex(RuntimeError, "BASELINE_NOT_HEALTHY"):
                increment.deploy(ops)
        service.assert_not_called()

    def test_payload_hash_failure_never_stops_service(self):
        with tempfile.TemporaryDirectory() as raw:
            root, control, ops, *_ = self.fixture(raw)
            (control / "payload" / increment.PAYLOAD[0]).write_bytes(b"unexpected")
            with patch.multiple(increment, APP=root, CONTROL=control, EXPECTED_UID=EXPECTED_UID), patch.object(increment, "service") as service:
                with self.assertRaisesRegex(RuntimeError, "PAYLOAD_HASH_INVALID"):
                    increment.deploy(ops)
                service.assert_not_called()

    def test_extra_payload_is_not_installed(self):
        with tempfile.TemporaryDirectory() as raw:
            root, control, ops, *_ = self.fixture(raw)
            release = json.loads((control / "payload.json").read_bytes())
            release["etc/management-https.json"] = "a" * 64
            (control / "payload.json").write_text(json.dumps(release))
            with patch.multiple(increment, APP=root, CONTROL=control, EXPECTED_UID=EXPECTED_UID), patch.object(increment, "service") as service:
                with self.assertRaisesRegex(RuntimeError, "PAYLOAD_SET_INVALID"):
                    increment.deploy(ops)
                service.assert_not_called()

    def test_unrelated_service_change_fails_postcheck(self):
        with tempfile.TemporaryDirectory() as raw:
            root, control, ops, before, after, release = self.fixture(raw)
            after["services"]["edge"] = {"MainPID": "unexpected"}
            ops.snapshot = Mock(return_value=after)
            with patch.object(increment, "APP", root):
                with self.assertRaisesRegex(RuntimeError, "UNRELATED_SERVICE_CHANGED"):
                    increment.postcheck(ops, before, release)

    def test_migration_payload_creates_new_sql_and_updates_manifest(self):
        with tempfile.TemporaryDirectory() as raw:
            root, control, ops, before, after, release = self.fixture(raw)
            mig_dir = root / "app/migrations"
            mig_dir.mkdir(parents=True, exist_ok=True)
            (mig_dir / "manifest.json").write_bytes(b"old-manifest")
            for name in increment.MIGRATION_PAYLOAD:
                src = control / "payload" / name
                src.parent.mkdir(parents=True, exist_ok=True)
                src.write_bytes(("new:" + name).encode())
                release[name] = sha(src)
            (control / "payload.json").write_text(json.dumps(release))
            all_names = (*increment.PAYLOAD, *increment.MIGRATION_PAYLOAD)
            ops.inventory = lambda: {
                "schema": "fixture",
                "files": {name: sha(root / name) for name in all_names if (root / name).exists()},
            }
            ops.MANIFEST.write_text(json.dumps(ops.inventory()))
            for pin in ops.PINS:
                pin.write_text("checked " + str(ops.MANIFEST) + " file " + sha(ops.MANIFEST) + "\nKEEP_ORIGINAL_CHECKER_CONFIG_PIN\n")
            with patch.multiple(increment, APP=root, CONTROL=control, EXPECTED_UID=EXPECTED_UID), \
                    patch.object(increment, "service"), \
                    patch.object(increment, "apply_migration_23", return_value={"applied": True}) as mig23, \
                    patch.object(increment, "apply_forward_migration", return_value={"applied": True}) as mig_fwd, \
                    patch.object(increment.time, "sleep"):
                report = increment.deploy(ops)
            self.assertTrue(report["pass"])
            mig23.assert_called_once()
            self.assertEqual(mig_fwd.call_count, 24)
            self.assertTrue((root / "app/migrations/0023_schedules.sql").is_file())
            self.assertTrue((root / "app/migrations/0024_environments.sql").is_file())
            self.assertTrue((root / "app/migrations/0025_metrics_alerts.sql").is_file())
            self.assertTrue((root / "app/migrations/0026_access_files_notifications.sql").is_file())
            self.assertTrue((root / "app/migrations/0027_system_settings.sql").is_file())
            self.assertTrue((root / "app/migrations/0028_templates_scheduler_nodes_audit.sql").is_file())
            self.assertTrue((root / "app/migrations/0029_automation_workflows_node_control.sql").is_file())
            self.assertTrue((root / "app/migrations/0030_online_edit_env_templates_retention.sql").is_file())
            self.assertTrue((root / "app/migrations/0031_runtime_provisioning_credentials_notify_retry.sql").is_file())
            self.assertTrue((root / "app/migrations/0032_runtime_install_options.sql").is_file())
            self.assertTrue((root / "app/migrations/0033_runtime_env_lifecycle_cleanup.sql").is_file())
            self.assertTrue((root / "app/migrations/0034_unattended_patrol_daemon.sql").is_file())
            self.assertTrue((root / "app/migrations/0035_worker_onboarding_telemetry.sql").is_file())
            self.assertTrue((root / "app/migrations/0036_taskpyro_users.sql").is_file())
            self.assertTrue((root / "app/migrations/0037_taskpyro_envvars_and_sessions.sql").is_file())
            self.assertTrue((root / "app/migrations/0038_runtime_packages.sql").is_file())
            self.assertTrue((root / "app/migrations/0039_distributed_nodes_and_mirrors.sql").is_file())
            self.assertTrue((root / "app/migrations/0040_taskpyro_full_parity.sql").is_file())
            self.assertTrue((root / "app/migrations/0041_taskpyro_entity_lifecycle.sql").is_file())
            self.assertTrue((root / "app/migrations/0042_reconcile_expired_running_attempt.sql").is_file())
            self.assertTrue((root / "app/migrations/0043_alert_high_tech_fail_rate.sql").is_file())
            self.assertTrue((root / "app/migrations/0044_task_template_timeout_24h.sql").is_file())
            self.assertTrue((root / "app/migrations/0045_gateway_auto_lease_scan_fn.sql").is_file())
            self.assertTrue((root / "app/migrations/0046_cancel_unaccepted_leased_attempt.sql").is_file())
            self.assertTrue((root / "app/migrations/0047_auto_lease_and_worker_lifecycle.sql").is_file())
            self.assertTrue((root / "app/migrations/0046_cancel_unaccepted_leased_attempt.sql").is_file())

    def test_migration_payload_rolls_back_created_sql_on_preflight_failure(self):
        with tempfile.TemporaryDirectory() as raw:
            root, control, ops, before, _, release = self.fixture(raw)
            mig_dir = root / "app/migrations"
            mig_dir.mkdir(parents=True, exist_ok=True)
            (mig_dir / "manifest.json").write_bytes(b"old-manifest")
            for name in increment.MIGRATION_PAYLOAD:
                src = control / "payload" / name
                src.parent.mkdir(parents=True, exist_ok=True)
                src.write_bytes(("new:" + name).encode())
                release[name] = sha(src)
            (control / "payload.json").write_text(json.dumps(release))
            all_names = (*increment.PAYLOAD, *increment.MIGRATION_PAYLOAD)
            ops.inventory = lambda: {
                "schema": "fixture",
                "files": {name: sha(root / name) for name in all_names if (root / name).exists()},
            }
            ops.MANIFEST.write_text(json.dumps(ops.inventory()))
            for pin in ops.PINS:
                pin.write_text("checked " + str(ops.MANIFEST) + " file " + sha(ops.MANIFEST) + "\nKEEP_ORIGINAL_CHECKER_CONFIG_PIN\n")
            ops.snapshot = Mock(side_effect=[before, before])
            ops.real_preflights = Mock(side_effect=[RuntimeError("REAL_PREFLIGHT_FAILED"), {"all": "ok"}])
            with patch.multiple(increment, APP=root, CONTROL=control, EXPECTED_UID=EXPECTED_UID), \
                    patch.object(increment, "service"), \
                    patch.object(increment, "apply_migration_23", return_value={"applied": False}), \
                    patch.object(increment, "apply_forward_migration", return_value={"applied": False}), \
                    patch.object(increment.time, "sleep"):
                rb = increment.deploy(ops)
            self.assertFalse(rb["pass"])
            self.assertTrue(rb["rollback"])
            self.assertFalse((root / "app/migrations/0023_schedules.sql").exists())
            self.assertFalse((root / "app/migrations/0024_environments.sql").exists())
            self.assertFalse((root / "app/migrations/0025_metrics_alerts.sql").exists())
            self.assertFalse((root / "app/migrations/0026_access_files_notifications.sql").exists())
            self.assertFalse((root / "app/migrations/0027_system_settings.sql").exists())
            self.assertFalse((root / "app/migrations/0028_templates_scheduler_nodes_audit.sql").exists())
            self.assertFalse((root / "app/migrations/0029_automation_workflows_node_control.sql").exists())
            self.assertFalse((root / "app/migrations/0030_online_edit_env_templates_retention.sql").exists())
            self.assertFalse((root / "app/migrations/0031_runtime_provisioning_credentials_notify_retry.sql").exists())
            self.assertFalse((root / "app/migrations/0032_runtime_install_options.sql").exists())
            self.assertFalse((root / "app/migrations/0033_runtime_env_lifecycle_cleanup.sql").exists())
            self.assertFalse((root / "app/migrations/0034_unattended_patrol_daemon.sql").exists())
            self.assertFalse((root / "app/migrations/0035_worker_onboarding_telemetry.sql").exists())
            self.assertFalse((root / "app/migrations/0036_taskpyro_users.sql").exists())
            self.assertFalse((root / "app/migrations/0037_taskpyro_envvars_and_sessions.sql").exists())
            self.assertFalse((root / "app/migrations/0038_runtime_packages.sql").exists())
            self.assertFalse((root / "app/migrations/0039_distributed_nodes_and_mirrors.sql").exists())
            self.assertFalse((root / "app/migrations/0040_taskpyro_full_parity.sql").exists())
            self.assertFalse((root / "app/migrations/0041_taskpyro_entity_lifecycle.sql").exists())
            self.assertFalse((root / "app/migrations/0042_reconcile_expired_running_attempt.sql").exists())
            self.assertEqual((mig_dir / "manifest.json").read_bytes(), b"old-manifest")


if __name__ == "__main__":
    unittest.main()
