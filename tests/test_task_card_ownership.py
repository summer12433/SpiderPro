"""Read-side ownership/telemetry only; no scheduler, runs, worker, credentials or production DSN."""
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import shutil
import sys
import unittest
from uuid import UUID

CODE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CODE / 'src'))
from crawler_management.service import ManagementService


def rid(n):
    return str(UUID(int=n))


def entry(tid, *templates, sid=None):
    return {'tid': tid, 'tpl_id': templates[0], 'owned_sids': {sid or tid},
            'tp': {'backfill_template_id': templates[1] if len(templates) > 1 else ''}}


class TaskCardOwnershipTests(unittest.TestCase):
    def test_latest_completion_and_older_live_attempt_never_share_counters_or_run_ids(self):
        svc = object.__new__(ManagementService)
        svc.list_schedules = lambda limit: {'schedules': []}
        svc._latest_entity_map = lambda _: {'a': {'action':'UPSERT','payload':{'worker_id':'w','project_id':'p'}}}
        now = datetime.now(timezone.utc)
        latest = {'run_id':rid(1),'state':'FAILED','finished_at':now,'created_at':now-timedelta(minutes=2)}
        active = {'run_id':rid(2),'state':'RUNNING','created_at':now-timedelta(days=2)}
        svc._task_card_run_candidates = lambda entries: {'a': {'last':latest, 'active':active}}
        @contextmanager
        def tx():
            yield object()
        svc.transaction = tx
        svc._get_runs_telemetry_cached = lambda cur, ids, **kw: {rid(1):{'count':11}, rid(2):{'count':22}}
        card, = svc.list_taskpyro_tasks()['tasks']
        self.assertEqual((card['last_run']['run_id'],card['last_run']['state'],card['last_run']['telemetry']['count']), (rid(1),'FAILED',11))
        self.assertEqual((card['active_run']['run_id'],card['active_run_id'],card['active_run']['telemetry']['count']), (rid(2),rid(2),22))
        self.assertNotIn('telemetry', latest); self.assertNotIn('telemetry', active)
        self.assertTrue(card['is_running'])

    def test_last_24h_is_bounded_and_allows_five_minutes_of_clock_skew(self):
        now = datetime(2026, 12, 3, 8, 0, tzinfo=timezone.utc)
        recent = ManagementService._task_card_run_is_recent
        for hours, expected in ((-24,True),(-25,False),(2,False),(0,True)):
            self.assertEqual(recent({'state':'FAILED','finished_at':(now+timedelta(hours=hours)).isoformat()},now), expected)
        self.assertTrue(recent({'state':'FAILED','finished_at':now+timedelta(minutes=5)},now))
        self.assertTrue(recent({'state':'RUNNING','created_at':now-timedelta(days=3)},now))
        self.assertFalse(recent({'state':'FAILED','finished_at':'bad'},now))

    @unittest.skipUnless(os.environ.get('CRAWLER_NATIVE_PG_TOOLS'), 'opt-in isolated loopback PostgreSQL 17')
    def test_real_pg_identity_query_revisions_siblings_crowding_delete_and_ambiguity(self):
        # Use a disposable minimal ledger fixture. The production SELECT and PG17 window / JSONB
        # behavior are real; this is NOT a full dispatch migration, scheduler run or telemetry read.
        sys.path.insert(0, str(Path(os.environ.get('CRAWLER_NATIVE_PG_HARNESS') or CODE/'tools').resolve()))
        from native_pg_runtime import NativeCluster, SESSION_ROOT
        cluster = NativeCluster(Path(os.environ['CRAWLER_NATIVE_PG_TOOLS']), allow_local_server=True)
        when = datetime.now(timezone.utc) - timedelta(hours=10)
        try:
            cluster.start()
            with cluster.connect() as conn, conn.transaction(), conn.cursor() as c:
                c.execute('''CREATE SCHEMA crawler;
                CREATE TABLE crawler.runs(run_id uuid PRIMARY KEY, project_version_id text,state text,created_at timestamptz,finished_at timestamptz,active_attempt_id uuid);
                CREATE TABLE crawler.run_attempts(attempt_id uuid,worker_id text,started_at timestamptz,exit_code int,failure_kind text);
                CREATE TABLE crawler.platform_entity_revisions(entity_type text,entity_id text,action text,payload_json jsonb,recorded_at timestamptz,revision_id uuid DEFAULT gen_random_uuid());
                CREATE TABLE crawler.schedule_triggers(schedule_id text,run_id uuid);
                CREATE ROLE ownership_fixture; GRANT USAGE ON SCHEMA crawler TO ownership_fixture;
                GRANT SELECT ON ALL TABLES IN SCHEMA crawler TO ownership_fixture''')
                def task(k, num, meta, action='UPSERT'):
                    c.execute('INSERT INTO crawler.platform_entity_revisions(entity_type,entity_id,action,payload_json,recorded_at) VALUES (%s,%s,%s,%s,%s)',
                              ('task',k,action,json.dumps(meta),when+timedelta(minutes=num)))
                def run(n, state, tpl=None, sid=None):
                    c.execute('INSERT INTO crawler.runs VALUES (%s,%s,%s,%s,NULL,NULL)', (rid(n),'shared@v',state,when+timedelta(minutes=n)))
                    if tpl:
                        c.execute('INSERT INTO crawler.platform_entity_revisions(entity_type,entity_id,action,payload_json,recorded_at) VALUES (%s,%s,%s,%s,%s)',
                                  ('notification_config','runtpl:'+rid(n),'UPSERT',json.dumps({'template_id':tpl}),when+timedelta(minutes=n)))
                    if sid:
                        c.execute('INSERT INTO crawler.schedule_triggers VALUES (%s,%s)',(sid,rid(n)))
                task('report',0,{'template_id':'retired-template','backfill_template_id':'retired-backfill','active_schedule_id':'retired-schedule'})
                task('report',1,{'template_id':'tpl-report'})
                task('report-us',0,{'template_id':'tpl-report-us','backfill_template_id':'tpl-report-us-bf'})
                task('recreated',0,{'template_id':'used-again'}); task('recreated',10,{},'DELETE'); task('recreated',11,{'template_id':'used-again'})
                run(1,'RUNNING',tpl='retired-backfill'); run(2,'FAILED',tpl='retired-template'); run(3,'SUCCEEDED',sid='retired-schedule')
                run(4,'SUCCEEDED',tpl='tpl-report-us-bf'); run(5,'RUNNING',tpl='tpl-report-us'); run(6,'RUNNING',tpl='used-again')
                run(7,'RUNNING',tpl='tpl-report',sid='other-schedule'); run(8,'RUNNING',tpl='tpl-report-unknown'); run(9,'RUNNING')
                run(12,'SUCCEEDED',tpl='shared-template'); run(13,'SUCCEEDED',tpl='old-tpl-bf',sid='shared-schedule')
                # Even an erroneous later binding tombstone/duplicate schedule cannot revive a false owner.
                run(14,'RUNNING',tpl='tpl-report'); run(15,'RUNNING',sid='report');
                c.execute('INSERT INTO crawler.platform_entity_revisions(entity_type,entity_id,action,payload_json,recorded_at) VALUES (%s,%s,%s,%s,%s)',
                          ('notification_config','runtpl:'+rid(14),'DELETE','{}',when+timedelta(minutes=15)))
                c.execute('INSERT INTO crawler.schedule_triggers VALUES (%s,%s)',('report-us',rid(15)))
                for n in range(30,181): run(n,'SUCCEEDED',tpl='unrelated')
                c.execute('SELECT run_id FROM crawler.runs ORDER BY created_at DESC LIMIT 80')
                self.assertNotIn(UUID(rid(1)), {a[0] for a in c.fetchall()})
            svc = object.__new__(ManagementService)
            def db():
                conn = cluster.connect(); conn.execute('SET ROLE ownership_fixture'); return conn
            svc.connect = db
            result = svc._task_card_run_candidates([entry('report','tpl-report'),entry('report-us','tpl-report-us','tpl-report-us-bf'),
                      entry('recreated','used-again'),entry('s1','shared-template',sid='shared-schedule'),
                      entry('s2','shared-template',sid='shared-schedule'),entry('orphan','tpl-orphan')])
            self.assertEqual(set(result),{'report','report-us'})
            self.assertEqual((str(result['report']['last']['run_id']),str(result['report']['active']['run_id'])),(rid(3),rid(1)))
            self.assertEqual(str(result['report-us']['active']['run_id']),rid(5))
            self.assertEqual(str(result['report-us']['last']['run_id']),rid(5))
        finally:
            cluster.stop()
            if cluster.stopped and cluster.root:
                session = cluster.root.resolve()
                self.assertEqual(session.parent,SESSION_ROOT.resolve()); self.assertTrue(session.name.startswith('pg17-'))
                shutil.rmtree(session)


if __name__ == '__main__':
    unittest.main()
