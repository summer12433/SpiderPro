"""Browser-safe login, absolute session lifetime and revocation on a disposable PostgreSQL instance."""
import hashlib
import os
from pathlib import Path
import secrets
import shutil
import sys
import unittest
from uuid import uuid4

from fastapi.testclient import TestClient

CODE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CODE/'src'))
from crawler_management.api import Credential, create_app
from crawler_management.service import ManagementService, SESSION_REMEMBER_SECONDS, SESSION_SHORT_SECONDS, TaskTemplate


def app_for(db):
    template = TaskTemplate('fixture','fixture@1',('fixture',),{'entrypoint':{'mode':'argv','argv':['python','main.py'],'workdir':'.'},'timeout_sec':30})
    svc = ManagementService(db,(template,))
    optok = secrets.token_urlsafe(40)
    cred=Credential('fixture_operator','operator',hashlib.sha256(optok.encode()).hexdigest())
    return svc, create_app(svc,(cred,),enable_background_patrol=False)


@unittest.skipUnless(os.environ.get('CRAWLER_NATIVE_PG_TOOLS'), 'opt-in owned loopback PostgreSQL 17')
class RememberedLoginTests(unittest.TestCase):
    def test_remember_ttl_short_sessions_restarts_revocation_and_legacy_session(self):
        sys.path.insert(0, str(Path(os.environ.get('CRAWLER_NATIVE_PG_HARNESS') or CODE/'tools').resolve()))
        from native_pg_runtime import NativeCluster,SESSION_ROOT
        from crawler_storage.migrations import apply_migrations,load_migrations
        from crawler_storage.psycopg_migrations import PsycopgMigrationAdapter
        cluster=NativeCluster(Path(os.environ['CRAWLER_NATIVE_PG_TOOLS']),allow_local_server=True)
        def db():
            conn=cluster.connect(); conn.execute('SET ROLE crawler_management'); return conn
        def fresh():
            return TestClient(app_for(db)[1],base_url='https://fixture.test')
        def me(tok):
            with fresh() as c:return c.get('/api/v1/me',headers={'Cookie':'tp_session='+tok}).status_code
        def login(password,remember):
            with fresh() as c:r=c.post('/api/v1/users/login',json={'username':user,'password':password,'cookie_only':True,'remember_me':remember})
            self.assertEqual(r.status_code,200);body=r.json();self.assertEqual(set(body),{'user','remembered','expires_in'})
            self.assertNotIn(password,r.text);self.assertNotIn('tpsess_',r.text);self.assertEqual(r.headers['cache-control'],'no-store')
            h=r.headers['set-cookie'].lower();self.assertTrue(all(v in h for v in ('httponly','secure','samesite=lax','path=/')))
            self.assertEqual('max-age=604800' in h,remember);self.assertEqual('max-age=' in h,remember)
            tok=r.cookies['tp_session'];self.assertTrue(tok.startswith('tpsess_'));self.assertEqual(me(tok),200)
            with db() as conn:
                stored,age=conn.execute('SELECT token_sha256,expires_at-created_at FROM crawler.platform_user_sessions WHERE token_sha256=%s',
                                         (hashlib.sha256(tok.encode()).hexdigest(),)).fetchone()
            self.assertNotEqual(stored,tok);self.assertLess(abs(age.total_seconds()-body['expires_in']),.05)
            self.assertEqual(body['expires_in'],SESSION_REMEMBER_SECONDS if remember else SESSION_SHORT_SECONDS)
            return tok
        user='fixture_'+uuid4().hex[:10];pwd=secrets.token_urlsafe(24);pwd2=secrets.token_urlsafe(24);pwd3=secrets.token_urlsafe(24)
        try:
            cluster.start()
            with cluster.connect() as conn:apply_migrations(PsycopgMigrationAdapter(conn),load_migrations())
            svc,_=app_for(db);svc.create_platform_user('fixture_operator',user,'Session fixture',pwd,'user',['/'],[],[],key=uuid4().hex)
            a=login(pwd,True);b=login(pwd,False);self.assertNotEqual(a,b)
            with fresh() as c:
                r=c.post('/api/v1/users/logout',json={},headers={'Cookie':'tp_session='+a});self.assertEqual(r.status_code,200)
            self.assertEqual(me(a),401);self.assertEqual(me(b),200)
            # Persisted legacy-format records issued previously still work, but genuinely expired records do not.
            legacy='tpsess_'+secrets.token_urlsafe(32);expired='tpsess_'+secrets.token_urlsafe(32)
            with db() as cn:
                for tok,ttl in ((legacy,3600),(expired,-1)):
                    cn.execute('INSERT INTO crawler.platform_user_sessions(session_id,username,token_sha256,expires_at) VALUES (%s,%s,%s,clock_timestamp()+make_interval(secs=>%s))',
                               (uuid4(),user,hashlib.sha256(tok.encode()).hexdigest(),ttl))
            self.assertEqual(me(legacy),200);self.assertEqual(me(expired),401)
            ctoken=login(pwd,True)
            with fresh() as c:
                r=c.post('/api/v1/users/me/password',json={'current_password':pwd,'new_password':pwd2},
                         headers={'Cookie':'tp_session='+ctoken,'Idempotency-Key':uuid4().hex});self.assertEqual(r.status_code,200)
            self.assertEqual([me(t) for t in (b,legacy,ctoken)],[401,401,401])
            d=login(pwd2,True);svc.update_platform_user('fixture_operator',user,'New display name',None,'user',['/'],[],[],key=uuid4().hex)
            self.assertEqual(me(d),200)
            svc.update_platform_user('fixture_operator',user,'New display name',pwd3,'user',['/'],[],[],key=uuid4().hex)
            self.assertEqual(me(d),401)
            e=login(pwd3,True);svc.delete_platform_user('fixture_operator',user,key=uuid4().hex);self.assertEqual(me(e),401)
            svc.create_platform_user('fixture_operator',user,'Recreated',pwd3,'user',['/'],[],[],key=uuid4().hex);self.assertEqual(me(e),401)
        finally:
            cluster.stop()
            if cluster.stopped and cluster.root:
                p=cluster.root.resolve();self.assertEqual(p.parent,SESSION_ROOT.resolve());self.assertTrue(p.name.startswith('pg17-'));shutil.rmtree(p)
