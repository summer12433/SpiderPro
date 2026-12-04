"""Owned-loopback PG17 regression for dashboard counts, Shanghai boundaries and project ACLs."""
from contextlib import closing
import hashlib
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import secrets
import shutil
import sys
import unittest
from uuid import uuid4

CODE = Path(__file__).resolve().parents[1]


class DashboardActivityNativeTests(unittest.TestCase):
    @unittest.skipUnless(os.environ.get("CRAWLER_NATIVE_PG_TOOLS"), "opt-in, owned loopback PG17")
    def test_full_cohort_rollover_zero_today_and_project_scope(self):
        from fastapi.testclient import TestClient
        tools = Path(os.environ.get("CRAWLER_NATIVE_PG_HARNESS") or CODE / "tools").resolve()
        self.assertTrue((tools/"native_pg_runtime.py").is_file())
        sys.path[:0] = [str(CODE/"src"), str(tools)]
        from crawler_management.service import ManagementService, TaskTemplate
        from crawler_management.api import Credential, create_app
        from crawler_storage.migrations import apply_migrations, load_migrations
        from crawler_storage.psycopg_migrations import PsycopgMigrationAdapter
        from native_pg_runtime import NativeCluster, SESSION_ROOT
        cluster=NativeCluster(Path(os.environ["CRAWLER_NATIVE_PG_TOOLS"]),allow_local_server=True)
        template=TaskTemplate("demo", "a@v", ("worker",), {"entrypoint":{"mode":"argv","argv":["python","main.py"],"workdir":"."},"timeout_sec":15})
        def db():
            c=cluster.connect();c.execute("SET ROLE crawler_management");return c
        raw=secrets.token_urlsafe(32)
        credentials=(Credential("viewer", "viewer", hashlib.sha256(raw.encode()).hexdigest(), tp_role="readonly", allowed_projects=("a",)),)
        try:
            cluster.start()
            with cluster.connect() as conn:
                revisions=load_migrations();apply_migrations(PsycopgMigrationAdapter(conn),revisions)
                engine=conn.execute('show server_version').fetchone()[0]
                now=conn.execute('select statement_timestamp()').fetchone()[0]
                with closing(TestClient(create_app(ManagementService(db,(template,)),credentials,enable_background_patrol=False))) as client:
                    def query():
                        res=client.get('/api/v1/dashboard/activity',headers={'Authorization':'Bearer '+raw});self.assertEqual(res.status_code,200);return res.json()
                    empty=query();self.assertEqual(len(empty['days']),30);self.assertEqual(len(empty['hours']),24)
                    self.assertTrue(all(b['total']==0 for b in empty['days']+empty['hours']))
                    zone=timezone(timedelta(hours=8));midnight=now.astimezone(zone).replace(hour=0,minute=0,second=0,microsecond=0)
                    rows=[(uuid4(),'a@v','QUEUED',now,None) for _ in range(105)]
                    yesterday=uuid4()
                    rows.extend([(yesterday,'a@v','QUEUED',midnight-timedelta(seconds=1),None),
                                 (uuid4(),'a@v','QUEUED',midnight-timedelta(days=30),None),
                                 (uuid4(),'b@v','QUEUED',now,None),(uuid4(),'sp-node-env-probe@1','QUEUED',now,None)])
                    with conn.cursor() as cur:
                        cur.executemany('INSERT INTO crawler.runs(run_id,project_version_id,state,created_at,finished_at) VALUES(%s,%s,%s,%s,%s)',rows)
                    conn.execute("UPDATE crawler.runs SET state='CANCELLED', finished_at=%s WHERE run_id=%s",(midnight,yesterday))
                    scoped=query();self.assertEqual(scoped['days'][-1]['day'],scoped['today']);self.assertEqual(scoped['days'][-1]['pending'],105)
                    self.assertEqual(scoped['days'][-2]['cancelled'],1);self.assertEqual(sum(b['total'] for b in scoped['days']),106)
                    self.assertEqual(sum(b['total'] for b in scoped['hours']),scoped['trailing_24h']['total'])
                    unrestricted=ManagementService(db,(template,)).dashboard_activity();self.assertEqual(sum(b['total'] for b in unrestricted['days']),107)
                    self.assertEqual(client.get('/api/v1/dashboard/activity').status_code,401)
                    print('DASH_PG '+json.dumps(dict(engine=engine,role='crawler_management',days=30,hours=24,today_zero_before=True,today_count=105,previous_day_cancelled=1,acl_total=106,all_visible_nonprobe_total=107)),flush=True)
        finally:
            cluster.stop()
            if cluster.stopped and cluster.root:
                p=cluster.root.resolve();self.assertEqual(p.parent,SESSION_ROOT.resolve());self.assertTrue(p.name.startswith('pg17-'));shutil.rmtree(p)
