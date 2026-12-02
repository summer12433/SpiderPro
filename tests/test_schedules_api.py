"""Unit and API boundary tests for schedule persistence and triggering."""
from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import hashlib
from pathlib import Path
import sys
import unittest

from fastapi.testclient import TestClient

CODE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CODE / "src"))
from crawler_management.api import Credential, create_app
from crawler_management.service import (
    ManagementError,
    ManagementService,
    TaskTemplate,
    compute_next_run_at,
    next_cron_time,
    parse_cron,
    parse_once_at,
    resolve_timezone,
)


class CronAndScheduleTimeTests(unittest.TestCase):
    def test_valid_cron_expressions_and_timezone_evaluation(self):
        base = datetime(2026, 11, 4, 2, 12, 30, tzinfo=timezone.utc)
        # 2026-11-04 02:12 UTC is 10:12 CST (+08:00)
        nxt = next_cron_time("*/15 * * * *", base, "Asia/Shanghai")
        self.assertEqual(nxt, datetime(2026, 11, 4, 2, 15, 0, tzinfo=timezone.utc))
        # Daily at 09:00 Asia/Shanghai (01:00 UTC) -> next is 2026-11-05 01:00 UTC
        nxt_daily = next_cron_time("0 9 * * *", base, "Asia/Shanghai")
        self.assertEqual(nxt_daily, datetime(2026, 11, 5, 1, 0, 0, tzinfo=timezone.utc))
        # Sunday as both 0 and 7
        _, _, _, _, weekdays, _, _ = parse_cron("0 0 * * 0,7")
        self.assertEqual(weekdays, {0})

    def test_invalid_cron_and_impossible_dates_rejected(self):
        for bad in (
            "",
            "* * * *",
            "* * * * * *",
            "60 * * * *",
            "* 24 * * *",
            "* * 0 * *",
            "* * 32 * *",
            "* * * 13 *",
            "* * * * 8",
            "*/0 * * * *",
            "10-5 * * * *",
            "5/2 * * * *",
            "0 0 31 2 *",
            "0 0 31 4 *",
        ):
            with self.subTest(cron=bad):
                with self.assertRaises(ManagementError) as ctx:
                    next_cron_time(bad, datetime(2026, 11, 4, tzinfo=timezone.utc), "UTC")
                self.assertEqual(ctx.exception.code, "MANAGEMENT_SCHEDULE_CRON_INVALID")

    def test_invalid_timezone_and_once_at_rejected(self):
        for bad_tz in ("", "/Asia/Shanghai", "Asia/Shanghai/", "../UTC", "Not/A_Real_Zone"):
            with self.subTest(tz=bad_tz):
                with self.assertRaises(ManagementError) as ctx:
                    resolve_timezone(bad_tz)
                self.assertEqual(ctx.exception.code, "MANAGEMENT_SCHEDULE_TIMEZONE_INVALID")
        with self.assertRaises(ManagementError):
            parse_once_at("not-a-timestamp", "UTC")

    def test_compute_next_run_at_all_kinds(self):
        now = datetime(2026, 11, 4, 8, 0, 0, tzinfo=timezone.utc)
        self.assertEqual(
            compute_next_run_at("INTERVAL", now=now, enabled=True, interval_seconds=60),
            now + timedelta(seconds=60),
        )
        self.assertIsNone(
            compute_next_run_at("INTERVAL", now=now, enabled=False, interval_seconds=60),
        )
        once_dt = parse_once_at("2026-11-05T10:00:00+08:00", "Asia/Shanghai")
        self.assertEqual(
            compute_next_run_at("ONCE", now=now, enabled=True, once_at=once_dt),
            datetime(2026, 11, 5, 2, 0, 0, tzinfo=timezone.utc),
        )
        self.assertIsNone(
            compute_next_run_at("ONCE", now=now, enabled=True, once_at=once_dt, after_trigger=True),
        )


class InMemoryScheduleLedgerService(ManagementService):
    """Exercises create_app + ManagementService schedule methods against an in-memory SQL mock."""

    def __init__(self):
        template = TaskTemplate(
            template_id="hello-v1",
            project_version_id="preinstalled-v1",
            worker_ids=("linux-worker-01",),
            task={"entrypoint": {"mode": "argv", "argv": ["/usr/bin/python3", "main.py"], "workdir": "."}, "timeout_sec": 60},
        )
        super().__init__(lambda: None, (template,))
        self.schedules_by_id = {}
        self.schedules_by_key = {}
        self.state_by_key = {}
        self.triggers_by_key = {}
        self.triggers_by_sched = {}
        self.audit_by_sched = {}
        self.active_run_for_sched = {}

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
            if "FROM crawler.schedules WHERE actor_id=" in s:
                actor, key_hash = params
                row = self.svc.schedules_by_key.get((actor, key_hash))
                self._one = dict(row) if row else None
            elif "FROM crawler.project_versions WHERE project_version_id=" in s:
                self._one = None
            elif "SELECT 1 FROM crawler.schedules WHERE schedule_id=" in s:
                self._one = {"1": 1} if params[0] in self.svc.schedules_by_id else None
            elif "SELECT 1 FROM crawler.workers WHERE worker_id=" in s:
                self._one = {"1": 1} if params[0] == "linux-worker-01" else None
            elif s.startswith("INSERT INTO crawler.schedules("):
                (
                    schedule_id, template_id, project_version_id, worker_id, trigger_kind,
                    cron_expr, interval_seconds, once_at, tz, overlap_policy, max_retries,
                    initial_enabled, initial_next_run_at, actor, key_hash, request_hash,
                ) = params
                now = datetime.now(timezone.utc)
                row = {
                    "schedule_id": schedule_id, "template_id": template_id,
                    "project_version_id": project_version_id, "worker_id": worker_id,
                    "trigger_kind": trigger_kind, "cron_expr": cron_expr,
                    "interval_seconds": interval_seconds, "once_at": once_at,
                    "timezone": tz, "overlap_policy": overlap_policy,
                    "max_retries": max_retries, "initial_enabled": initial_enabled,
                    "initial_next_run_at": initial_next_run_at, "created_by": actor,
                    "created_at": now, "state_enabled": None, "state_next_run_at": None,
                    "state_occurred_at": None, "last_trigger_id": None,
                    "last_trigger_source": None, "last_outcome": None,
                    "last_triggered_at": None, "trigger_next_run_at": None,
                    "last_run_id": None, "last_run_state": None,
                    "trigger_count": 0, "triggered_count": 0,
                    "active_run_id": None, "active_run_state": None,
                }
                self.svc.schedules_by_id[schedule_id] = row
                self.svc.schedules_by_key[(actor, key_hash)] = {"schedule_id": schedule_id, "request_sha256": request_hash}
            elif s.startswith("INSERT INTO crawler.schedule_audit("):
                ev_id, actor, action, sched_id, trig_id, run_id, disp_id = params
                self.svc.audit_by_sched.setdefault(sched_id, []).insert(0, {
                    "event_id": str(ev_id), "actor_id": actor, "action": action,
                    "schedule_id": sched_id, "trigger_id": str(trig_id) if trig_id else None,
                    "run_id": str(run_id) if run_id else None,
                    "dispatch_id": str(disp_id) if disp_id else None,
                    "occurred_at": datetime.now(timezone.utc).isoformat(),
                })
            elif "FROM crawler.schedules s" in s and "WHERE s.schedule_id =" in s:
                row = self.svc.schedules_by_id.get(params[0])
                if row:
                    r = dict(row)
                    act = self.svc.active_run_for_sched.get(params[0])
                    r["active_run_id"] = act
                    r["active_run_state"] = "RUNNING" if act else None
                    self._one = r
            elif "FROM crawler.schedules s" in s and "ORDER BY s.created_at DESC" in s:
                limit = params[0]
                self._all = [dict(r) for r in list(self.svc.schedules_by_id.values())[:limit]]
            elif "FROM crawler.schedule_state_events WHERE actor_id=" in s:
                actor, key_hash = params
                row = self.svc.state_by_key.get((actor, key_hash))
                self._one = dict(row) if row else None
            elif s.startswith("INSERT INTO crawler.schedule_state_events("):
                _, sched_id, enabled, next_run_at, actor, key_hash, request_hash = params
                row = self.svc.schedules_by_id[sched_id]
                row["state_enabled"] = enabled
                row["state_next_run_at"] = next_run_at
                row["state_occurred_at"] = datetime.now(timezone.utc)
                self.svc.state_by_key[(actor, key_hash)] = {"schedule_id": sched_id, "request_sha256": request_hash}
            elif "FROM crawler.schedule_triggers WHERE actor_id=" in s:
                actor, key_hash = params
                row = self.svc.triggers_by_key.get((actor, key_hash))
                self._one = dict(row) if row else None
            elif "FROM crawler.workers w JOIN crawler.worker_presence p" in s:
                self._one = {"worker_id": params[0]} if params[0] == "linux-worker-01" else None
            elif "FROM crawler.commit_dispatch_admission(" in s:
                self._one = {"out_fencing_generation": 1}
            elif s.startswith("INSERT INTO crawler.schedule_triggers("):
                now = datetime.now(timezone.utc)
                if "'SKIPPED_OVERLAP'" in s:
                    trig_id, sched_id, source, sched_for, next_run_at, worker_id, actor, key_hash, req_hash = params
                    outcome, run, attempt, dispatch, gen = "SKIPPED_OVERLAP", None, None, None, None
                else:
                    trig_id, sched_id, source, sched_for, next_run_at, run, attempt, dispatch, worker_id, gen, actor, key_hash, req_hash = params
                    outcome = "TRIGGERED"
                row = self.svc.schedules_by_id[sched_id]
                row["last_trigger_id"] = str(trig_id)
                row["last_trigger_source"] = source
                row["last_outcome"] = outcome
                row["last_triggered_at"] = now
                row["trigger_next_run_at"] = next_run_at
                row["trigger_count"] += 1
                if outcome == "TRIGGERED":
                    row["triggered_count"] += 1
                    row["last_run_id"] = str(run)
                    row["last_run_state"] = "LEASED"
                trig_row = {
                    "trigger_id": str(trig_id), "schedule_id": sched_id,
                    "trigger_source": source, "outcome": outcome,
                    "scheduled_for": sched_for, "next_run_at": next_run_at,
                    "run_id": run, "attempt_id": attempt, "dispatch_id": dispatch,
                    "worker_id": worker_id, "fencing_generation": gen,
                    "actor_id": actor, "triggered_at": now,
                    "run_state": "LEASED" if run else None, "exit_code": None, "failure_kind": None,
                }
                self.svc.triggers_by_sched.setdefault(sched_id, []).insert(0, trig_row)
                stored = dict(trig_row, request_sha256=req_hash)
                stored.pop("actor_id", None)
                stored.pop("run_state", None)
                stored.pop("exit_code", None)
                stored.pop("failure_kind", None)
                self.svc.triggers_by_key[(actor, key_hash)] = stored
                self._one = {"triggered_at": now}
            elif "FROM crawler.schedule_triggers t" in s:
                self._all = list(self.svc.triggers_by_sched.get(params[0], []))
            elif "FROM crawler.schedule_audit" in s:
                self._all = list(self.svc.audit_by_sched.get(params[0], []))

        def fetchone(self):
            return self._one

        def fetchall(self):
            return self._all


class ScheduleAPIBoundaryTests(unittest.TestCase):
    def setUp(self):
        self.operator = "operator-schedule-token-0123456789012345"
        self.viewer = "viewer-schedule-token-012345678901234567"
        self.service = InMemoryScheduleLedgerService()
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

    def test_auth_and_role_boundaries_on_schedule_routes(self):
        self.assertEqual(self.client.get("/api/v1/schedules").status_code, 401)
        self.assertEqual(self.client.get("/api/v1/schedules", headers=self.vw_headers).status_code, 200)
        res = self.client.post(
            "/api/v1/schedules",
            headers={**self.vw_headers, "Idempotency-Key": "k1"},
            json={"schedule_id": "s1", "template_id": "hello-v1", "worker_id": "linux-worker-01", "trigger_kind": "INTERVAL", "interval_seconds": 60},
        )
        self.assertEqual(res.status_code, 403)
        self.assertEqual(res.json(), {"code": "MANAGEMENT_FORBIDDEN"})

    def test_create_replay_conflict_pause_enable_and_trigger(self):
        payload = {
            "schedule_id": "crawl-int-1",
            "template_id": "hello-v1",
            "worker_id": "linux-worker-01",
            "trigger_kind": "INTERVAL",
            "interval_seconds": 120,
            "timezone": "Asia/Shanghai",
            "overlap_policy": "SKIP",
            "max_retries": 1,
        }
        r1 = self.client.post("/api/v1/schedules", headers={**self.op_headers, "Idempotency-Key": "create-1"}, json=payload)
        self.assertEqual(r1.status_code, 201, r1.text)
        self.assertFalse(r1.json()["replayed"])
        self.assertEqual(r1.json()["status"], "ACTIVE")
        # Exact replay returns 201 with replayed=True
        r2 = self.client.post("/api/v1/schedules", headers={**self.op_headers, "Idempotency-Key": "create-1"}, json=payload)
        self.assertEqual(r2.status_code, 201)
        self.assertTrue(r2.json()["replayed"])
        # Same key with different payload -> 409 MANAGEMENT_IDEMPOTENCY_CONFLICT
        r_conflict = self.client.post(
            "/api/v1/schedules",
            headers={**self.op_headers, "Idempotency-Key": "create-1"},
            json={**payload, "interval_seconds": 300},
        )
        self.assertEqual(r_conflict.status_code, 409)
        self.assertEqual(r_conflict.json()["code"], "MANAGEMENT_IDEMPOTENCY_CONFLICT")
        # Duplicate schedule_id with new key -> 409 MANAGEMENT_SCHEDULE_EXISTS
        r_dup = self.client.post("/api/v1/schedules", headers={**self.op_headers, "Idempotency-Key": "create-2"}, json=payload)
        self.assertEqual(r_dup.status_code, 409)
        self.assertEqual(r_dup.json()["code"], "MANAGEMENT_SCHEDULE_EXISTS")
        # Pause and re-enable
        paused = self.client.post(
            "/api/v1/schedules/crawl-int-1/state",
            headers={**self.op_headers, "Idempotency-Key": "state-1"},
            json={"enabled": False},
        )
        self.assertEqual(paused.status_code, 200)
        self.assertEqual(paused.json()["status"], "PAUSED")
        self.assertIsNone(paused.json()["next_run_at"])
        enabled = self.client.post(
            "/api/v1/schedules/crawl-int-1/state",
            headers={**self.op_headers, "Idempotency-Key": "state-2"},
            json={"enabled": True},
        )
        self.assertEqual(enabled.status_code, 200)
        self.assertEqual(enabled.json()["status"], "ACTIVE")
        self.assertIsNotNone(enabled.json()["next_run_at"])
        # Manual trigger admits a Run
        trig = self.client.post(
            "/api/v1/schedules/crawl-int-1/trigger",
            headers={**self.op_headers, "Idempotency-Key": "trig-1"},
            json={"source": "MANUAL"},
        )
        self.assertEqual(trig.status_code, 201, trig.text)
        self.assertEqual(trig.json()["outcome"], "TRIGGERED")
        self.assertIsNotNone(trig.json()["run_id"])
        # Overlap SKIP when active run exists
        self.service.active_run_for_sched["crawl-int-1"] = trig.json()["run_id"]
        skip = self.client.post(
            "/api/v1/schedules/crawl-int-1/trigger",
            headers={**self.op_headers, "Idempotency-Key": "trig-2"},
            json={"source": "MANUAL"},
        )
        self.assertEqual(skip.status_code, 201, skip.text)
        self.assertEqual(skip.json()["outcome"], "SKIPPED_OVERLAP")
        self.assertIsNone(skip.json()["run_id"])
        self.assertEqual(skip.json()["active_run_id"], trig.json()["run_id"])
        # Detail endpoint returns triggers and audit
        detail = self.client.get("/api/v1/schedules/crawl-int-1", headers=self.vw_headers)
        self.assertEqual(detail.status_code, 200)
        self.assertEqual(len(detail.json()["triggers"]), 2)
        self.assertGreaterEqual(len(detail.json()["audit"]), 4)

    def test_once_schedule_completes_after_first_trigger(self):
        r = self.client.post(
            "/api/v1/schedules",
            headers={**self.op_headers, "Idempotency-Key": "once-create"},
            json={
                "schedule_id": "once-job",
                "template_id": "hello-v1",
                "worker_id": "linux-worker-01",
                "trigger_kind": "ONCE",
                "once_at": "2026-11-05T10:00:00+08:00",
            },
        )
        self.assertEqual(r.status_code, 201)
        trig = self.client.post(
            "/api/v1/schedules/once-job/trigger",
            headers={**self.op_headers, "Idempotency-Key": "once-trig-1"},
            json={"source": "MANUAL"},
        )
        self.assertEqual(trig.status_code, 201)
        self.assertIsNone(trig.json()["next_run_at"])
        detail = self.client.get("/api/v1/schedules/once-job", headers=self.vw_headers).json()
        self.assertEqual(detail["status"], "COMPLETED")
        self.assertFalse(detail["enabled"])
        again = self.client.post(
            "/api/v1/schedules/once-job/trigger",
            headers={**self.op_headers, "Idempotency-Key": "once-trig-2"},
            json={"source": "MANUAL"},
        )
        self.assertEqual(again.status_code, 409)
        self.assertEqual(again.json()["code"], "MANAGEMENT_SCHEDULE_ALREADY_COMPLETED")
        reenable = self.client.post(
            "/api/v1/schedules/once-job/state",
            headers={**self.op_headers, "Idempotency-Key": "once-state-1"},
            json={"enabled": True},
        )
        self.assertEqual(reenable.status_code, 409)
        self.assertEqual(reenable.json()["code"], "MANAGEMENT_SCHEDULE_ALREADY_COMPLETED")


if __name__ == "__main__":
    unittest.main()
