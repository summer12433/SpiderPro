"""Automatic backfill: recent terminal events, not recent starts, are actionable."""
import contextlib
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
import unittest
from unittest.mock import Mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))
from crawler_management.service import ManagementService


class BackfillCompletionWindowTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.now = datetime.now(timezone.utc)

    def examine(self, created, finished, *, configured=None, state='TIMED_OUT', configured_text=None):
        service = object.__new__(ManagementService)
        pid = 'tpl-synthetic-job'; wid = 'worker-test'; rid = 'run-1'
        row = dict(run_id=rid, state=state, created_at=created, finished_at=finished)
        service.list_runs = lambda n: [row]
        service._resolve_runs_ownership = lambda rows: ({}, {rid: pid})
        store = {'task': {'synthetic-job': {'action': 'UPSERT', 'payload': {
            'template_id': pid, 'backfill_template_id': 'tpl-synthetic-bf', 'worker_id': wid,
            'backfill_configured_at': configured_text if configured_text is not None else
            (configured or self.now - timedelta(days=4)).isoformat(),
        }}}, 'notification_config': {}}
        service._latest_entity_map = lambda kind: store[kind]
        service.record_entity_lifecycle = lambda actor, kind, entity, action, payload, *, key: store[kind].update({entity: {'action':action, 'payload':payload}})
        service.transaction = lambda: contextlib.nullcontext(object())
        service._get_runs_telemetry_cached = lambda *a, **kw: {rid: {'progress_current': 50, 'progress_total': 100, 'request_health_rate_pct': 99.0}}
        service._workflow_step_condition_met = lambda *a: (True, 'synthetic partial failure')
        service.create_run = Mock(return_value={'run_id': 'new-synthetic'})
        first = service._patrol_auto_backfill_partial_failures('patrol', 'synthetic-tick-1')
        second = service._patrol_auto_backfill_partial_failures('patrol', 'synthetic-tick-2')
        return len(first),len(second),service.create_run.call_count

    def test_long_run_just_finished_within_window_is_considered_once(self):
        for state in ('TIMED_OUT', 'FAILED'):
            with self.subTest(state=state):
                self.assertEqual(self.examine(self.now-timedelta(hours=25), (self.now-timedelta(minutes=1)).isoformat(),state=state),(1,0,1))

    def test_old_or_inconsistent_events_and_unconfigured_history_do_not_dispatch(self):
        start=self.now-timedelta(days=2)
        for c,f,opts in [
            (start,self.now-timedelta(hours=25),{}),
            (start,self.now-timedelta(minutes=1),{'configured': self.now-timedelta(hours=3)}),
            (None,self.now-timedelta(minutes=1),{}),
            (self.now-timedelta(minutes=5),'not-a-date',{}),
            (self.now-timedelta(minutes=5),self.now-timedelta(hours=1),{}),
            (self.now,self.now+timedelta(hours=1),{}),
            (self.now-timedelta(minutes=5),self.now-timedelta(minutes=1),{'configured_text':'not-a-date'}),
            (start,self.now-timedelta(minutes=1),{'state':'CANCELLED'}),
            (start,self.now-timedelta(minutes=1),{'state':'RUNNING'}),
        ]:
            with self.subTest(c=c,f=f,opts=opts):self.assertEqual(self.examine(c,f,**opts),(0,0,0))

    def test_legacy_row_without_finished_at_still_uses_known_start(self):
        self.assertEqual(self.examine(self.now-timedelta(minutes=15),None),(1,0,1))
        self.assertEqual(self.examine(self.now-timedelta(days=2),None),(0,0,0))


if __name__ == '__main__': unittest.main()
