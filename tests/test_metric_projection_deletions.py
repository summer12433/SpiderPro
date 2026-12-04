"""Metric projection removal: API authorization and opt-in owned PostgreSQL integration."""
import os
from pathlib import Path
import sys
import unittest
from uuid import uuid4

CODE=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(CODE/'src'))
from fastapi.testclient import TestClient
from crawler_management.api import Credential, create_app
from crawler_management.service import ManagementService, TaskTemplate, digest


class MetricsDeletionTests(unittest.TestCase):
    def test_public_proxy_only_allows_the_two_exact_metric_post_paths(self):
        from runpy import run_path
        patterns=run_path(str(CODE/'deploy/scripts/public_ui_proxy.py'))['POST_PATHS']
        can=lambda route:any(pattern.fullmatch('/api/v1/metrics/'+route) for pattern in patterns)
        self.assertTrue(can('deletions/preview') and can('deletions/confirm'))
        for bad in ('deletions','deletions/all','deletions/confirm/extra','deletions/confirm/','deletions/unconfirmed'):
            with self.subTest(path=bad):self.assertFalse(can(bad))

    def setUp(self):
        self.credentials=tuple(Credential(n,r,digest(('metric-integration-fixture-only-'+n).encode()),tp_role=tp,allowed_projects=projects)
            for n,r,tp,projects in [('read','viewer','readonly',('*',)),('limited','operator','operator',('alpha',)),('admin','operator','admin',('*',))])
        self.credentials += (Credential('no-metrics','operator',digest(b'metric-integration-fixture-only-no-metrics'),
                                        tp_role='operator',allowed_paths=('/tasks',),allowed_projects=('alpha',)),)

    def post(self,client,endpoint,body,actor='limited',key='one'):
        return client.post('/api/v1/metrics/deletions/'+endpoint,json=body,headers={
            'Authorization':'Bearer metric-integration-fixture-only-'+actor,'Idempotency-Key':key})

    def test_empty_invalid_and_viewer_requests_cannot_delete(self):
        with TestClient(create_app(object(),self.credentials)) as client:
            scope={'kind':'project','keys':['alpha']}
            self.assertEqual(self.post(client,'preview',scope,'read').status_code,403)
            self.assertEqual(self.post(client,'preview',scope,'no-metrics').status_code,403)
            self.assertEqual(self.post(client,'confirm',dict(scope,expected_digest='0'*64,expected_count=1),'read').status_code,403)
            self.assertEqual(self.post(client,'preview',dict(scope,keys=['beta'])).status_code,403)
            self.assertIn(self.post(client,'preview',dict(scope,keys=[])).status_code,(400,422))
            self.assertIn(self.post(client,'confirm',scope).status_code,(400,422))

    @unittest.skipUnless(os.environ.get('CRAWLER_NATIVE_PG_TOOLS') and (CODE/'tools/native_pg_runtime.py').is_file(),
                         'opt-in owned PostgreSQL17 harness')
    def test_real_pg_0048_rollups_snapshots_acl_replay_and_source_preservation(self):
        from datetime import datetime,timezone,timedelta
        from crawler_storage.migrations import apply_migrations, load_migrations
        from crawler_storage.psycopg_migrations import PsycopgMigrationAdapter
        sys.path.insert(0,str(CODE/'tools'))
        from native_pg_runtime import NativeCluster
        from check_management_api_native import safe_remove
        cluster=NativeCluster(Path(os.environ['CRAWLER_NATIVE_PG_TOOLS']),allow_local_server=True)
        try:
            cluster.start()
            with cluster.connect() as conn:
                apply_migrations(PsycopgMigrationAdapter(conn),load_migrations())
                def conn_factory():
                    db=cluster.connect();db.execute('SET ROLE crawler_management');return db
                def mkservice():
                    return ManagementService(conn_factory,(TaskTemplate('t','alpha@1',('test-worker',),
                        {'entrypoint':{'mode':'argv','argv':['python','test.py'],'workdir':'.'},'timeout_sec':60}),))
                today=datetime.now(timezone.utc).replace(minute=2,second=0,microsecond=0)
                def seed(pid,n,ts,done=True):
                    ids=[uuid4() for _ in range(n)]
                    with conn.transaction(),conn.cursor() as cur:
                        cur.executemany('INSERT INTO crawler.runs(run_id,project_version_id,created_at) VALUES(%s,%s,%s)',[(i,pid+'@1',ts) for i in ids])
                        if done:cur.execute("UPDATE crawler.runs SET state='CANCELLED',finished_at=now() WHERE run_id=ANY(%s)",(ids,))
                    return [str(i) for i in ids]
                many=seed('alpha',123,today); foreign=seed('beta',1,today)[0];live=seed('alpha',1,today,False)[0]
                msg,aid,did=uuid4(),uuid4(),uuid4()
                conn.execute("INSERT INTO crawler.stream_batches(message_id,run_id,attempt_id,dispatch_id,worker_id,fencing_generation,stream,batch_sha256) VALUES(%s,%s,%s,%s,'local',1,'STDOUT',%s)",(msg,many[0],aid,did,'f'*64))
                conn.execute("INSERT INTO crawler.stream_records(run_id,attempt_id,dispatch_id,worker_id,fencing_generation,stream,seq,data,record_sha256,batch_message_id) VALUES(%s,%s,%s,'local',1,'STDOUT',0,%s,%s,%s)",(many[0],aid,did,b'fixture core evidence','f'*64,msg))
                with TestClient(create_app(mkservice(),self.credentials)) as client:
                    peek=lambda s:self.post(client,'preview',s)
                    def apply(s,p,k):
                        return self.post(client,'confirm',dict(s,expected_count=p['count'],expected_digest=p['snapshot_sha256']),key=k)
                    hdr={'Authorization':'Bearer metric-integration-fixture-only-limited'}
                    self.assertEqual(client.get('/api/v1/metrics?project_id=beta',headers=hdr).status_code,403)
                    self.assertEqual(peek({'kind':'run','keys':[many[0],foreign]}).status_code,403)
                    self.assertEqual(peek({'kind':'run','keys':[live]}).json()['count'],0)
                    group={'kind':'hour','keys':[today.strftime('%Y-%m-%dT%H:00:00Z')]};old=peek(group).json()
                    self.assertEqual(old['count'],123)
                    seed('alpha',1,today)
                    self.assertEqual(apply(group,old,'stale').status_code,409)
                    self.assertEqual(conn.execute('SELECT count(*) FROM crawler.metric_deleted_runs').fetchone()[0],0)
                    all_scoped={'kind':'project','keys':['alpha']};pr=peek(all_scoped).json();self.assertEqual(pr['count'],124)
                    self.assertEqual(apply(all_scoped,dict(pr,snapshot_sha256='f'*64),'forged').status_code,409)
                    done=apply(all_scoped,pr,'all-alpha'); self.assertEqual(done.status_code,200,done.text)
                    self.assertEqual(done.json()['deleted_count'],124)
                    self.assertTrue(apply(all_scoped,pr,'all-alpha').json()['replayed'])
                    self.assertEqual(apply(group,pr,'all-alpha').status_code,409)
                    self.assertEqual(conn.execute('SELECT count(*) FROM crawler.metric_deletion_operations').fetchone()[0],1)
                    self.assertEqual(conn.execute('SELECT count(*) FROM crawler.stream_records WHERE run_id=%s',(many[0],)).fetchone()[0],1)
                    self.assertEqual(conn.execute('SELECT count(*) FROM crawler.runs').fetchone()[0],126)
                    later=seed('alpha',2,today)
                    tables=client.get('/api/v1/metrics?limit=100',headers=hdr);self.assertEqual(tables.status_code,200,tables.text)
                    self.assertEqual({x['run_id'] for x in tables.json()['recent_runs']},{*later,live})
                    self.assertEqual(tables.json()['by_project'][0]['total_runs'],3)
                    self.assertEqual(peek(group).json()['count'],2)
                    self.assertEqual(apply(group,peek(group).json(),'same-hour').json()['deleted_count'],2)
                    seed('alpha',1,today)
                    # Owned fixture fault: PG rejects member insertion after the audit INSERT.
                    conn.execute("ALTER TABLE crawler.metric_deleted_runs ADD CONSTRAINT fixture_stop_insert CHECK (false) NOT VALID")
                    try:
                        blocked=peek(group).json();res=apply(group,blocked,'atomic-retry')
                        self.assertEqual(res.status_code,503,res.text)
                    finally:conn.execute('ALTER TABLE crawler.metric_deleted_runs DROP CONSTRAINT fixture_stop_insert')
                    self.assertEqual(peek(group).json()['count'],1)
                    self.assertEqual(apply(group,blocked,'atomic-retry').json()['deleted_count'],1)
                    pick={'kind':'run','keys':seed('alpha',2,today)}; self.assertEqual(apply(pick,peek(pick).json(),'two-runs').json()['deleted_count'],2)
                    seed('alpha',1,today-timedelta(days=1));w={'kind':'worker','keys':['unassigned']}
                    self.assertEqual(apply(w,peek(w).json(),'worker').json()['deleted_count'],1)
                with TestClient(create_app(mkservice(),self.credentials)) as other:
                    res=other.get('/api/v1/metrics?limit=100',headers={'Authorization':'Bearer metric-integration-fixture-only-admin'}).json()
                    self.assertEqual({x['run_id'] for x in res['recent_runs']},{live,foreign})
        finally:
            cluster.stop()
            if cluster.stopped and cluster.root:self.assertTrue(safe_remove(cluster.root))


if __name__=='__main__':unittest.main(verbosity=2)
