"""Exact management/API+UI increment with baseline audit and reversible files.

Uses the existing ui5_assets.py snapshot/preflight helpers from this staging
directory. Only management-https is stopped/started; other services stay live.
No database, secrets, Worker, Gateway, Edge or infrastructure mutation.
"""
import argparse
from datetime import datetime, timezone
import importlib.util
import json
import os
from pathlib import Path
import re
import shutil
import socket
import stat
import subprocess
import time

CONTROL = Path(__file__).resolve().parent
APP = Path("/home/crawler-platform-master")
EXPECTED_UID = 0
PAYLOAD = (
    "app/src/crawler_management/api.py",
    "app/src/crawler_management/service.py",
    "app/src/crawler_management/telemetry.py",
    "app/src/crawler_management/telemetry_adapters.py",
    "app/src/crawler_management/projects.py",
    "app/src/crawler_management/management_listener.py",
    "app/src/crawler_management/spiderpro/index.html",
    "app/src/crawler_management/spiderpro/app.js",
    "app/src/crawler_management/spiderpro/app.css",
    "app/src/crawler_management/spiderpro/redesign.css",
)
MIGRATION_PAYLOAD = (
    "app/migrations/manifest.json",
    "app/migrations/0023_schedules.sql",
    "app/migrations/0024_environments.sql",
    "app/migrations/0025_metrics_alerts.sql",
    "app/migrations/0026_access_files_notifications.sql",
    "app/migrations/0027_system_settings.sql",
    "app/migrations/0028_templates_scheduler_nodes_audit.sql",
    "app/migrations/0029_automation_workflows_node_control.sql",
    "app/migrations/0030_online_edit_env_templates_retention.sql",
    "app/migrations/0031_runtime_provisioning_credentials_notify_retry.sql",
    "app/migrations/0032_runtime_install_options.sql",
    "app/migrations/0033_runtime_env_lifecycle_cleanup.sql",
    "app/migrations/0034_unattended_patrol_daemon.sql",
    "app/migrations/0035_worker_onboarding_telemetry.sql",
    "app/migrations/0036_taskpyro_users.sql",
    "app/migrations/0037_taskpyro_envvars_and_sessions.sql",
    "app/migrations/0038_runtime_packages.sql",
    "app/migrations/0039_distributed_nodes_and_mirrors.sql",
    "app/migrations/0040_taskpyro_full_parity.sql",
    "app/migrations/0041_taskpyro_entity_lifecycle.sql",
    "app/migrations/0042_reconcile_expired_running_attempt.sql",
    "app/migrations/0043_alert_high_tech_fail_rate.sql",
    "app/migrations/0044_task_template_timeout_24h.sql",
    "app/migrations/0045_gateway_auto_lease_scan_fn.sql",
    "app/migrations/0046_cancel_unaccepted_leased_attempt.sql",
    "app/migrations/0047_auto_lease_and_worker_lifecycle.sql",
)
FORWARD_MIGRATIONS = (
    (23, "schedules", "app/migrations/0023_schedules.sql"),
    (24, "environments", "app/migrations/0024_environments.sql"),
    (25, "metrics_alerts", "app/migrations/0025_metrics_alerts.sql"),
    (26, "access_files_notifications", "app/migrations/0026_access_files_notifications.sql"),
    (27, "system_settings", "app/migrations/0027_system_settings.sql"),
    (28, "templates_scheduler_nodes_audit", "app/migrations/0028_templates_scheduler_nodes_audit.sql"),
    (29, "automation_workflows_node_control", "app/migrations/0029_automation_workflows_node_control.sql"),
    (30, "online_edit_env_templates_retention", "app/migrations/0030_online_edit_env_templates_retention.sql"),
    (31, "runtime_provisioning_credentials_notify_retry", "app/migrations/0031_runtime_provisioning_credentials_notify_retry.sql"),
    (32, "runtime_install_options", "app/migrations/0032_runtime_install_options.sql"),
    (33, "runtime_env_lifecycle_cleanup", "app/migrations/0033_runtime_env_lifecycle_cleanup.sql"),
    (34, "unattended_patrol_daemon", "app/migrations/0034_unattended_patrol_daemon.sql"),
    (35, "worker_onboarding_telemetry", "app/migrations/0035_worker_onboarding_telemetry.sql"),
    (36, "taskpyro_users", "app/migrations/0036_taskpyro_users.sql"),
    (37, "taskpyro_envvars_and_sessions", "app/migrations/0037_taskpyro_envvars_and_sessions.sql"),
    (38, "runtime_packages", "app/migrations/0038_runtime_packages.sql"),
    (39, "distributed_nodes_and_mirrors", "app/migrations/0039_distributed_nodes_and_mirrors.sql"),
    (40, "taskpyro_full_parity", "app/migrations/0040_taskpyro_full_parity.sql"),
    (41, "taskpyro_entity_lifecycle", "app/migrations/0041_taskpyro_entity_lifecycle.sql"),
    (42, "reconcile_expired_running_attempt", "app/migrations/0042_reconcile_expired_running_attempt.sql"),
    (43, "alert_high_tech_fail_rate", "app/migrations/0043_alert_high_tech_fail_rate.sql"),
    (44, "task_template_timeout_24h", "app/migrations/0044_task_template_timeout_24h.sql"),
    (45, "gateway_auto_lease_scan_fn", "app/migrations/0045_gateway_auto_lease_scan_fn.sql"),
    (46, "cancel_unaccepted_leased_attempt", "app/migrations/0046_cancel_unaccepted_leased_attempt.sql"),
    (47, "auto_lease_and_worker_lifecycle", "app/migrations/0047_auto_lease_and_worker_lifecycle.sql"),
)
MANAGEMENT = "crawler-platform-master-management-https.service"


def helper():
    spec = importlib.util.spec_from_file_location("ui5_assets", CONTROL / "ui5_assets.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def service(action):
    result = subprocess.run(["systemctl", action, MANAGEMENT], capture_output=True, timeout=180)
    if result.returncode:
        raise RuntimeError("MANAGEMENT_SERVICE_" + action.upper() + "_FAILED")


def apply_forward_migration(version: int, mig_name: str, sql_raw: bytes, expected_sha: str):
    psql = ["docker", "exec", "-i", "crawler-platform-infra-postgres-1",
            "psql", "-X", "-v", "ON_ERROR_STOP=1", "-U", "crawler_admin", "-d", "crawler_platform"]
    check = subprocess.run([*psql, "-Atc", f"SELECT version,name,sha256 FROM crawler_meta.schema_migrations WHERE version={version}"],
                           capture_output=True, text=True, timeout=30)
    if check.returncode:
        raise RuntimeError(f"MIGRATION_{version}_CHECK_FAILED")
    expected_row = f"{version}|{mig_name}|" + expected_sha
    if check.stdout.strip() == expected_row:
        return {"applied": False, "ledger": expected_row}
    if check.stdout.strip():
        raise RuntimeError(f"MIGRATION_{version}_LEDGER_CONFLICT")
    max_ver = subprocess.run([*psql, "-Atc", "SELECT max(version) FROM crawler_meta.schema_migrations"],
                             capture_output=True, text=True, timeout=30)
    if max_ver.returncode or max_ver.stdout.strip() != str(version - 1):
        raise RuntimeError(f"MIGRATION_{version}_BASELINE_INVALID")
    script = (
        "BEGIN;\n"
        + sql_raw.decode("utf-8")
        + f"\nINSERT INTO crawler_meta.schema_migrations(version,name,sha256) VALUES ({version},'{mig_name}','"
        + expected_sha
        + "');\nCOMMIT;\n"
    ).encode("utf-8")
    applied = subprocess.run([*psql, "-f", "-"], input=script, capture_output=True, timeout=60)
    if applied.returncode:
        raise RuntimeError(f"MIGRATION_{version}_APPLY_FAILED")
    verify = subprocess.run([*psql, "-Atc", f"SELECT version,name,sha256 FROM crawler_meta.schema_migrations WHERE version={version}"],
                            capture_output=True, text=True, timeout=30)
    if verify.returncode or verify.stdout.strip() != expected_row:
        raise RuntimeError(f"MIGRATION_{version}_VERIFY_FAILED")
    return {"applied": True, "ledger": expected_row}


def apply_migration_23(sql_raw: bytes, expected_sha: str):
    return apply_forward_migration(23, "schedules", sql_raw, expected_sha)


def validate_payload(ops):
    release = json.loads((CONTROL / "payload.json").read_bytes())
    allowed_sets = (
        set(PAYLOAD),
        set(PAYLOAD) | {"app/migrations/manifest.json", "app/migrations/0023_schedules.sql"},
        set(PAYLOAD) | {"app/migrations/manifest.json", "app/migrations/0023_schedules.sql", "app/migrations/0024_environments.sql"},
        set(PAYLOAD) | {"app/migrations/manifest.json", "app/migrations/0023_schedules.sql", "app/migrations/0024_environments.sql", "app/migrations/0025_metrics_alerts.sql"},
        set(PAYLOAD) | {"app/migrations/manifest.json", "app/migrations/0023_schedules.sql", "app/migrations/0024_environments.sql", "app/migrations/0025_metrics_alerts.sql", "app/migrations/0026_access_files_notifications.sql"},
        set(PAYLOAD) | {"app/migrations/manifest.json", "app/migrations/0023_schedules.sql", "app/migrations/0024_environments.sql", "app/migrations/0025_metrics_alerts.sql", "app/migrations/0026_access_files_notifications.sql", "app/migrations/0027_system_settings.sql"},
        set(PAYLOAD) | {"app/migrations/manifest.json", "app/migrations/0023_schedules.sql", "app/migrations/0024_environments.sql", "app/migrations/0025_metrics_alerts.sql", "app/migrations/0026_access_files_notifications.sql", "app/migrations/0027_system_settings.sql", "app/migrations/0028_templates_scheduler_nodes_audit.sql"},
        set(PAYLOAD) | {"app/migrations/manifest.json", "app/migrations/0023_schedules.sql", "app/migrations/0024_environments.sql", "app/migrations/0025_metrics_alerts.sql", "app/migrations/0026_access_files_notifications.sql", "app/migrations/0027_system_settings.sql", "app/migrations/0028_templates_scheduler_nodes_audit.sql", "app/migrations/0029_automation_workflows_node_control.sql"},
        set(PAYLOAD) | {"app/migrations/manifest.json", "app/migrations/0023_schedules.sql", "app/migrations/0024_environments.sql", "app/migrations/0025_metrics_alerts.sql", "app/migrations/0026_access_files_notifications.sql", "app/migrations/0027_system_settings.sql", "app/migrations/0028_templates_scheduler_nodes_audit.sql", "app/migrations/0029_automation_workflows_node_control.sql", "app/migrations/0030_online_edit_env_templates_retention.sql"},
        set(PAYLOAD) | {"app/migrations/manifest.json", "app/migrations/0023_schedules.sql", "app/migrations/0024_environments.sql", "app/migrations/0025_metrics_alerts.sql", "app/migrations/0026_access_files_notifications.sql", "app/migrations/0027_system_settings.sql", "app/migrations/0028_templates_scheduler_nodes_audit.sql", "app/migrations/0029_automation_workflows_node_control.sql", "app/migrations/0030_online_edit_env_templates_retention.sql", "app/migrations/0031_runtime_provisioning_credentials_notify_retry.sql"},
        set(PAYLOAD) | {"app/migrations/manifest.json", "app/migrations/0023_schedules.sql", "app/migrations/0024_environments.sql", "app/migrations/0025_metrics_alerts.sql", "app/migrations/0026_access_files_notifications.sql", "app/migrations/0027_system_settings.sql", "app/migrations/0028_templates_scheduler_nodes_audit.sql", "app/migrations/0029_automation_workflows_node_control.sql", "app/migrations/0030_online_edit_env_templates_retention.sql", "app/migrations/0031_runtime_provisioning_credentials_notify_retry.sql", "app/migrations/0032_runtime_install_options.sql"},
        set(PAYLOAD) | {"app/migrations/manifest.json", "app/migrations/0023_schedules.sql", "app/migrations/0024_environments.sql", "app/migrations/0025_metrics_alerts.sql", "app/migrations/0026_access_files_notifications.sql", "app/migrations/0027_system_settings.sql", "app/migrations/0028_templates_scheduler_nodes_audit.sql", "app/migrations/0029_automation_workflows_node_control.sql", "app/migrations/0030_online_edit_env_templates_retention.sql", "app/migrations/0031_runtime_provisioning_credentials_notify_retry.sql", "app/migrations/0032_runtime_install_options.sql", "app/migrations/0033_runtime_env_lifecycle_cleanup.sql"},
        set(PAYLOAD) | {"app/migrations/manifest.json", "app/migrations/0023_schedules.sql", "app/migrations/0024_environments.sql", "app/migrations/0025_metrics_alerts.sql", "app/migrations/0026_access_files_notifications.sql", "app/migrations/0027_system_settings.sql", "app/migrations/0028_templates_scheduler_nodes_audit.sql", "app/migrations/0029_automation_workflows_node_control.sql", "app/migrations/0030_online_edit_env_templates_retention.sql", "app/migrations/0031_runtime_provisioning_credentials_notify_retry.sql", "app/migrations/0032_runtime_install_options.sql", "app/migrations/0033_runtime_env_lifecycle_cleanup.sql", "app/migrations/0034_unattended_patrol_daemon.sql"},
        set(PAYLOAD) | {"app/migrations/manifest.json", "app/migrations/0023_schedules.sql", "app/migrations/0024_environments.sql", "app/migrations/0025_metrics_alerts.sql", "app/migrations/0026_access_files_notifications.sql", "app/migrations/0027_system_settings.sql", "app/migrations/0028_templates_scheduler_nodes_audit.sql", "app/migrations/0029_automation_workflows_node_control.sql", "app/migrations/0030_online_edit_env_templates_retention.sql", "app/migrations/0031_runtime_provisioning_credentials_notify_retry.sql", "app/migrations/0032_runtime_install_options.sql", "app/migrations/0033_runtime_env_lifecycle_cleanup.sql", "app/migrations/0034_unattended_patrol_daemon.sql", "app/migrations/0035_worker_onboarding_telemetry.sql"},
        set(PAYLOAD) | {"app/migrations/manifest.json", "app/migrations/0023_schedules.sql", "app/migrations/0024_environments.sql", "app/migrations/0025_metrics_alerts.sql", "app/migrations/0026_access_files_notifications.sql", "app/migrations/0027_system_settings.sql", "app/migrations/0028_templates_scheduler_nodes_audit.sql", "app/migrations/0029_automation_workflows_node_control.sql", "app/migrations/0030_online_edit_env_templates_retention.sql", "app/migrations/0031_runtime_provisioning_credentials_notify_retry.sql", "app/migrations/0032_runtime_install_options.sql", "app/migrations/0033_runtime_env_lifecycle_cleanup.sql", "app/migrations/0034_unattended_patrol_daemon.sql", "app/migrations/0035_worker_onboarding_telemetry.sql", "app/migrations/0036_taskpyro_users.sql"},
        set(PAYLOAD) | {"app/migrations/manifest.json", "app/migrations/0023_schedules.sql", "app/migrations/0024_environments.sql", "app/migrations/0025_metrics_alerts.sql", "app/migrations/0026_access_files_notifications.sql", "app/migrations/0027_system_settings.sql", "app/migrations/0028_templates_scheduler_nodes_audit.sql", "app/migrations/0029_automation_workflows_node_control.sql", "app/migrations/0030_online_edit_env_templates_retention.sql", "app/migrations/0031_runtime_provisioning_credentials_notify_retry.sql", "app/migrations/0032_runtime_install_options.sql", "app/migrations/0033_runtime_env_lifecycle_cleanup.sql", "app/migrations/0034_unattended_patrol_daemon.sql", "app/migrations/0035_worker_onboarding_telemetry.sql", "app/migrations/0036_taskpyro_users.sql", "app/migrations/0037_taskpyro_envvars_and_sessions.sql"},
        set(PAYLOAD) | {"app/migrations/manifest.json", "app/migrations/0023_schedules.sql", "app/migrations/0024_environments.sql", "app/migrations/0025_metrics_alerts.sql", "app/migrations/0026_access_files_notifications.sql", "app/migrations/0027_system_settings.sql", "app/migrations/0028_templates_scheduler_nodes_audit.sql", "app/migrations/0029_automation_workflows_node_control.sql", "app/migrations/0030_online_edit_env_templates_retention.sql", "app/migrations/0031_runtime_provisioning_credentials_notify_retry.sql", "app/migrations/0032_runtime_install_options.sql", "app/migrations/0033_runtime_env_lifecycle_cleanup.sql", "app/migrations/0034_unattended_patrol_daemon.sql", "app/migrations/0035_worker_onboarding_telemetry.sql", "app/migrations/0036_taskpyro_users.sql", "app/migrations/0037_taskpyro_envvars_and_sessions.sql", "app/migrations/0038_runtime_packages.sql"},
        set(PAYLOAD) | {"app/migrations/manifest.json", "app/migrations/0023_schedules.sql", "app/migrations/0024_environments.sql", "app/migrations/0025_metrics_alerts.sql", "app/migrations/0026_access_files_notifications.sql", "app/migrations/0027_system_settings.sql", "app/migrations/0028_templates_scheduler_nodes_audit.sql", "app/migrations/0029_automation_workflows_node_control.sql", "app/migrations/0030_online_edit_env_templates_retention.sql", "app/migrations/0031_runtime_provisioning_credentials_notify_retry.sql", "app/migrations/0032_runtime_install_options.sql", "app/migrations/0033_runtime_env_lifecycle_cleanup.sql", "app/migrations/0034_unattended_patrol_daemon.sql", "app/migrations/0035_worker_onboarding_telemetry.sql", "app/migrations/0036_taskpyro_users.sql", "app/migrations/0037_taskpyro_envvars_and_sessions.sql", "app/migrations/0038_runtime_packages.sql", "app/migrations/0039_distributed_nodes_and_mirrors.sql"},
        set(PAYLOAD) | {"app/migrations/manifest.json", "app/migrations/0023_schedules.sql", "app/migrations/0024_environments.sql", "app/migrations/0025_metrics_alerts.sql", "app/migrations/0026_access_files_notifications.sql", "app/migrations/0027_system_settings.sql", "app/migrations/0028_templates_scheduler_nodes_audit.sql", "app/migrations/0029_automation_workflows_node_control.sql", "app/migrations/0030_online_edit_env_templates_retention.sql", "app/migrations/0031_runtime_provisioning_credentials_notify_retry.sql", "app/migrations/0032_runtime_install_options.sql", "app/migrations/0033_runtime_env_lifecycle_cleanup.sql", "app/migrations/0034_unattended_patrol_daemon.sql", "app/migrations/0035_worker_onboarding_telemetry.sql", "app/migrations/0036_taskpyro_users.sql", "app/migrations/0037_taskpyro_envvars_and_sessions.sql", "app/migrations/0038_runtime_packages.sql", "app/migrations/0039_distributed_nodes_and_mirrors.sql", "app/migrations/0040_taskpyro_full_parity.sql"},
        set(PAYLOAD) | set(MIGRATION_PAYLOAD),
    )
    if not isinstance(release, dict) or set(release) not in allowed_sets:
        raise RuntimeError("PAYLOAD_SET_INVALID")
    for name in sorted(release):
        source = CONTROL / "payload" / name
        target = APP / name
        # New payload members are validated at their destination parent below;
        # requiring the target to exist here makes first-time asset addition
        # impossible.
        paths = [source, target] if target.exists() else [source]
        for path in paths:
            info = path.lstat()
            if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or
                    info.st_uid != EXPECTED_UID or info.st_size > 1024**2 or path.is_symlink()):
                raise RuntimeError("PAYLOAD_MEMBER_INVALID")
        if not target.exists():
            parent = target.parent.lstat()
            if not stat.S_ISDIR(parent.st_mode) or parent.st_uid != EXPECTED_UID or target.parent.is_symlink():
                raise RuntimeError("PAYLOAD_MEMBER_INVALID")
        if not re.fullmatch(r"[a-f0-9]{64}", release[name]) or ops.sha(source) != release[name]:
            raise RuntimeError("PAYLOAD_HASH_INVALID")
    return release


def postcheck(ops, before, release):
    after = ops.snapshot()
    if not after["pass"]:
        diagnostic = {
            "operational_pass": after.get("operational_pass"),
            "http": after.get("http"),
            "assets": after.get("assets"),
            "served_assets": after.get("served_assets"),
            "runtime_manifest": after.get("runtime_manifest"),
            "services": {k: {"ActiveState": v.get("ActiveState"), "SubState": v.get("SubState"), "NRestarts": v.get("NRestarts")} for k, v in after.get("services", {}).items()},
            "pel": after.get("pel"),
        }
        raise RuntimeError("POSTCHECK_FAILED:" + json.dumps(diagnostic, sort_keys=True)[:1800])
    for role in ("worker-artifacts", "gateway", "edge"):
        if after["services"][role] != before["services"][role]:
            raise RuntimeError("UNRELATED_SERVICE_CHANGED")
    if any(ops.sha(APP / name) != release[name] for name in release):
        raise RuntimeError("DEPLOYED_PAYLOAD_MISMATCH")
    return after


def deploy(ops):
    before = ops.snapshot()
    if not before["pass"]:
        raise RuntimeError("BASELINE_NOT_HEALTHY")
    asset_parent = APP / "app/src/crawler_management/spiderpro"
    created_asset_parent = False
    if not asset_parent.exists():
        asset_parent.mkdir(parents=True, mode=0o755)
        created_asset_parent = True
    try:
        release = validate_payload(ops)
    except Exception:
        if created_asset_parent:
            try:
                asset_parent.rmdir()
            except OSError:
                pass
        raise
    changed = [name for name in sorted(release)
               if not (APP / name).exists() or ops.sha(APP / name) != release[name]]
    if not changed:
        raise RuntimeError("NO_MANAGEMENT_DELTA")
    original_manifest = json.loads(ops.MANIFEST.read_bytes())
    if original_manifest != ops.inventory():
        raise RuntimeError("BASELINE_RUNTIME_DRIFT")
    # Validate exact pin replacements before stopping any service.
    old_sha = ops.sha(ops.MANIFEST)
    old_pin = ("checked " + str(ops.MANIFEST) + " file " + old_sha).encode()
    for pin in ops.PINS:
        if pin.read_bytes().count(old_pin) != 1:
            raise RuntimeError("PREFLIGHT_PIN_BASELINE_INVALID")
    backup = APP / "deploy" / ("management-files-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"))
    backup.mkdir(mode=0o700, exist_ok=False)
    existing_changed = [APP / name for name in changed if (APP / name).exists()]
    created_targets = [APP / name for name in changed if not (APP / name).exists()]
    # Only existing files can be copied into the backup. New payload files are
    # tracked in created_targets and removed by rollback when necessary.
    targets = existing_changed + [ops.MANIFEST, *ops.PINS]
    modes = {path: stat.S_IMODE(path.stat().st_mode) for path in targets}
    for path in created_targets:
        modes[path] = 0o644
    for target in targets:
        dest = backup / target.relative_to(APP)
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(target, dest)
    receipt = {"pass": False, "backup_root": str(backup), "before": before,
               "changed_paths": changed, "services_restarted": [], "rollback": False}
    stopped = False
    try:
        service("stop")
        stopped = True
        for ver, mig_name, sql_name in FORWARD_MIGRATIONS:
            if sql_name in release:
                raw_sql = (CONTROL / "payload" / sql_name).read_bytes()
                if ver == 23:
                    receipt["migration_23"] = apply_migration_23(raw_sql, release[sql_name])
                else:
                    receipt[f"migration_{ver}"] = apply_forward_migration(ver, mig_name, raw_sql, release[sql_name])
        for name in changed:
            ops.atomic(APP / name, (CONTROL / "payload" / name).read_bytes(), modes[APP / name])
        current = ops.inventory()
        delta = sorted(name for name in set(current["files"]) | set(original_manifest["files"])
                       if current["files"].get(name) != original_manifest["files"].get(name))
        if delta != sorted(changed):
            raise RuntimeError("UNEXPECTED_RUNTIME_DELTA")
        ops.atomic(ops.MANIFEST, (json.dumps(current, sort_keys=True, indent=2) + "\n").encode(), modes[ops.MANIFEST])
        new_pin = ("checked " + str(ops.MANIFEST) + " file " + ops.sha(ops.MANIFEST)).encode()
        for pin in ops.PINS:
            ops.atomic(pin, pin.read_bytes().replace(old_pin, new_pin), modes[pin])
        receipt["preflight"] = ops.real_preflights()
        service("start")
        receipt["services_restarted"] = ["management-https"]
        time.sleep(4)
        receipt["after"] = postcheck(ops, before, release)
        receipt["pass"] = True
    except Exception as error:
        receipt["failure_code"] = str(error) if re.fullmatch(r"[A-Z0-9_:-]+", str(error)) else type(error).__name__
        receipt["failure_detail"] = str(error)[:2400]
        if stopped:
            try:
                service("stop")
                for created in reversed(created_targets):
                    created.unlink(missing_ok=True)
                for target in reversed(targets):
                    ops.atomic(target, (backup / target.relative_to(APP)).read_bytes(), modes[target])
                receipt["rollback_preflight"] = ops.real_preflights()
                service("start")
                time.sleep(4)
                receipt["rollback"] = True
                receipt["after_rollback"] = ops.snapshot()
            except Exception as rollback_error:
                receipt["rollback_failure"] = type(rollback_error).__name__
    (backup / "receipt.json").write_text(json.dumps(receipt, indent=2) + "\n")
    return receipt


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=("readonly", "deploy"), required=True)
    args = parser.parse_args()
    os.umask(0o077)
    report = {"pass": False}
    try:
        expected_host = os.environ.get("SPIDERPRO_EXPECTED_HOSTNAME", "").strip()
        if os.geteuid() != 0 or (expected_host and socket.gethostname() != expected_host):
            raise RuntimeError("IDENTITY_MISMATCH")
        ops = helper()
        if args.mode == "readonly":
            report = ops.snapshot()
            release = validate_payload(ops)
            report["payload_sha256"] = release
            report["would_change"] = [name for name in sorted(release)
                                      if not (APP / name).exists() or ops.sha(APP / name) != release[name]]
        else:
            report = deploy(ops)
    except Exception as error:
        import traceback
        traceback.print_exc()
        report["failure_code"] = str(error) if re.fullmatch(r"[A-Z0-9_:-]+", str(error)) else type(error).__name__
    (CONTROL / (args.mode + ".json")).write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps({"mode": args.mode, "pass": report["pass"], "backup_root": report.get("backup_root"),
                      "failure_code": report.get("failure_code")}), flush=True)
    return int(not report["pass"])


if __name__ == "__main__":
    raise SystemExit(main())
