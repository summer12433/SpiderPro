"""Opt-in, localhost-only native PG clock, patrol, durable dispatch and log cursor checks."""
from datetime import datetime, timedelta, timezone
import base64
import os
from pathlib import Path
import sys
import time
import unittest
from uuid import uuid4

CODE = Path(__file__).resolve().parents[1]


class CronDueNativeTests(unittest.TestCase):
    @unittest.skipUnless(os.environ.get("CRAWLER_NATIVE_PG_TOOLS") and (CODE / "tools/native_pg_runtime.py").is_file(),
                         "opt-in native PostgreSQL + isolated cluster harness")
    def test_real_minute_two_patrols_after_501_future_schedules_and_cursor_reconnect(self):
        sys.path[:0] = [str(CODE / "src"), str(CODE / "tools")]
        from crawler_storage.migrations import apply_migrations, load_migrations
        from crawler_storage.psycopg_migrations import PsycopgMigrationAdapter
        from crawler_management.api import Credential, create_app
        from crawler_management.service import ManagementService, TaskTemplate, digest
        from native_pg_runtime import NativeCluster
        from check_management_api_native import safe_remove

        cluster = NativeCluster(Path(os.environ["CRAWLER_NATIVE_PG_TOOLS"]), allow_local_server=True)
        apps = []
        try:
            cluster.start()
            def as_management():
                conn = cluster.connect()
                conn.execute("SET ROLE crawler_management")
                return conn
            worker = 'cron-worker'
            tmpl = (TaskTemplate('timer', 'cron@1', (worker,), {
                'entrypoint': {'mode': 'argv', 'argv': ['python', 'clock.py'], 'workdir': '.'}, 'timeout_sec': 60,
            }),)
            with cluster.connect() as conn:
                apply_migrations(PsycopgMigrationAdapter(conn), load_migrations())
                conn.execute("INSERT INTO crawler.workers(worker_id,trust_domain,status,created_by) VALUES(%s,'workers.example.invalid','ACTIVE','fixture')", (worker,))
                conn.execute("""INSERT INTO crawler.worker_certificates(certificate_sha256,worker_id,not_before,not_after,registered_by)
                    VALUES(%s,%s,now()-interval '1 hour',now()+interval '1 hour','fixture')""", ('a' * 64, worker))
                conn.execute("""INSERT INTO crawler.worker_presence(worker_id,connection_id,certificate_sha256,state,
                    connected_at,last_heartbeat_at,heartbeat_seq) VALUES(%s,%s,%s,'ONLINE',now(),now(),0)""", (worker, uuid4(), 'a' * 64))
                conn.execute("""INSERT INTO crawler.schedules(schedule_id,template_id,project_version_id,worker_id,trigger_kind,
                    interval_seconds,timezone,overlap_policy,max_retries,initial_enabled,initial_next_run_at,actor_id,
                    idempotency_key_sha256,request_sha256) SELECT 'future-'||n,'timer','cron@1',%s,'INTERVAL',86400,'UTC','SKIP',0,
                    true,now()+interval '1 day','fixture',md5(n::text)||md5(n::text),repeat('0',64) FROM generate_series(1,501) n""", (worker,))
                svc = ManagementService(as_management, tmpl)
                svc.configure_unattended_patrol('fixture', False, 3600, 'test-core-only', note='Core cron, independent of hourly alert policy')
                s = svc.create_schedule('fixture', 'clock-minute', 'timer', worker, 'CRON', cron_expr='* * * * *',
                                        timezone_name='UTC', key='create-minute')
                due = s['next_run_at']
                self.assertGreater(due, datetime.now(timezone.utc) - timedelta(seconds=1))
                for _ in range(2):
                    # Independent, public management process lifecycles. Never call trigger_schedule / sweep by hand.
                    app = create_app(ManagementService(as_management, tmpl), (Credential('fixture', 'operator', 'f' * 64),))
                    apps.append(app)
                    app.state.start_background_patrol(initial_delay=0)
                deadline = time.monotonic() + max(0, (due - datetime.now(timezone.utc)).total_seconds()) + 28
                rows = []
                while time.monotonic() < deadline and not rows:
                    conn.execute("UPDATE crawler.worker_presence SET last_heartbeat_at=clock_timestamp(), heartbeat_seq=heartbeat_seq+1 WHERE worker_id=%s", (worker,))
                    rows = conn.execute("SELECT run_id,attempt_id,dispatch_id,trigger_source,scheduled_for,triggered_at FROM crawler.schedule_triggers WHERE schedule_id='clock-minute'").fetchall()
                    if not rows:
                        time.sleep(.4)
                self.assertEqual(len(rows), 1, 'no due admission / duplicate on a real minute boundary')
                for app in apps:
                    app.state.stop_background_patrol()
                run, att, dispatch, source, slot, fired = rows[0]
                self.assertEqual((source, slot), ('DUE', due))
                self.assertGreaterEqual(fired, due)
                self.assertLess(fired, due + timedelta(seconds=25))
                self.assertEqual(conn.execute("SELECT count(*) FROM crawler.schedule_triggers WHERE schedule_id='clock-minute'").fetchone()[0], 1)
                self.assertEqual(conn.execute("SELECT count(*) FROM crawler.outbox_messages WHERE run_id=%s", (run,)).fetchone()[0], 1)

                # Feed the real durable tables using a gateway-role fixture producer, then deliberately
                # discard a read response and reconnect independently. A worker/network E2E is separate.
                payload = (('日志 — 😀 / ' + 'data' * 16 + '\n') * 1000).encode()
                parts = [payload[i:i + 321] for i in range(0, len(payload), 321)]
                with conn.transaction():
                    conn.execute("SET LOCAL ROLE crawler_gateway")
                    for start in range(0, len(parts), 24):
                        chunk = parts[start:start+24]
                        mid = uuid4()
                        conn.execute("""INSERT INTO crawler.stream_batches(message_id,run_id,attempt_id,dispatch_id,worker_id,
                            fencing_generation,stream,batch_sha256) VALUES(%s,%s,%s,%s,%s,1,'STDOUT',%s)""",
                            (mid, run, att, dispatch, worker, digest(b''.join(chunk))))
                        with conn.cursor() as cur:
                            cur.executemany("""INSERT INTO crawler.stream_records(run_id,attempt_id,dispatch_id,worker_id,
                                fencing_generation,stream,seq,data,record_sha256,batch_message_id) VALUES(%s,%s,%s,%s,1,'STDOUT',%s,%s,%s,%s)""",
                                [(run, att, dispatch, worker, start+j, block, digest(block), mid) for j, block in enumerate(chunk)])
                cursor = -1
                body = bytearray()
                replayed_page = False
                while True:
                    page = svc.logs(str(run), str(att), 'STDOUT', cursor, 16)
                    if not replayed_page and cursor >= 15:
                        svc = ManagementService(as_management, tmpl)
                        self.assertEqual(svc.logs(str(run), str(att), 'STDOUT', cursor, 16), page)
                        replayed_page = True
                    for row in page['records']:
                        self.assertEqual(row['seq'], cursor+1)
                        body.extend(base64.b64decode(row['data_base64'], validate=True))
                        cursor = row['seq']
                    self.assertEqual(page['next_after'], cursor)
                    if not page['has_more']:
                        break
                self.assertTrue(replayed_page)
                self.assertEqual((body, cursor+1), (payload, len(parts)))
                print(f"CRON_NATIVE: future=501 triggers=1 outbox=1 late_s={(fired-slot).total_seconds():.2f} records={len(parts)} bytes={len(body)}", flush=True)
        finally:
            for app in apps:
                app.state.stop_background_patrol()
            cluster.stop()
            if cluster.stopped and cluster.root:
                self.assertTrue(safe_remove(cluster.root))


if __name__ == '__main__':
    unittest.main(verbosity=2)
