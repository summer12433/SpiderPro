"""History visibility is independent of the durable log stream. No production DSN accepted."""
import contextlib
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sys
import unittest
from unittest.mock import MagicMock
from uuid import uuid4

CODE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CODE / "src"))
from crawler_management.service import ManagementError, ManagementService, TaskTemplate, digest


class HistoryVisibilityTest(unittest.TestCase):
    def test_invalid_scopes_cannot_be_reinterpreted_as_hide_all(self):
        service = object.__new__(ManagementService)
        for days, target in [(-1, ""), (3651, ""), (0, "  "), (0, "x" * 129)]:
            with self.subTest(days=days, target=target), self.assertRaises(ManagementError) as err:
                service.cleanup_task_log_files("fixture", days, False, target, key="invalid-scope")
            self.assertEqual(err.exception.status, 400)

    def test_cutoffs_use_completion_time_and_never_hide_live_runs(self):
        now = datetime.now(timezone.utc)
        old = now - timedelta(days=60)
        hidden_at = now - timedelta(hours=3)
        service = object.__new__(ManagementService)
        runs = [dict(run_id=str(uuid4()), project_version_id=name + "@1", worker_id="w", state=state,
                     created_at=old, finished_at=finished) for name, state, finished in (
            ("active", "RUNNING", None), ("before", "SUCCEEDED", old), ("after", "SUCCEEDED", now),
            ("target", "SUCCEEDED", hidden_at - timedelta(minutes=1)),
        )]
        service.list_runs = lambda limit: runs
        service.list_schedules = lambda limit: {"schedules": []}
        service._resolve_runs_ownership = lambda rows: ({}, {})
        cur = MagicMock()
        cur.fetchone.return_value = {"retention_days": 7, "auto_clean_enabled": True}
        cur.fetchall.side_effect = [[{"target_task": "target_w", "cutoff": hidden_at}], []]
        service.transaction = lambda: contextlib.nullcontext(cur)
        result = service.list_task_log_files()
        self.assertEqual([(r["task_name"], r["estimated_bytes"]) for r in result["log_files"]],
                         [("active_w", 0), ("after_w", 0)])

    @unittest.skipUnless(os.environ.get("CRAWLER_NATIVE_PG_TOOLS") and (CODE / "tools/native_pg_runtime.py").is_file(),
                         "opt-in owned native PG17 test harness")
    def test_native_pg17_policy_hide_replay_and_raw_live_log(self):
        from base64 import b64decode
        from crawler_storage.dispatch import PsycopgDispatchStore
        from crawler_storage.migrations import apply_migrations, load_migrations
        from crawler_storage.psycopg_migrations import PsycopgMigrationAdapter
        sys.path.insert(0, str(CODE / "tools"))
        from native_pg_runtime import NativeCluster
        from check_management_api_native import safe_remove

        cluster = NativeCluster(Path(os.environ["CRAWLER_NATIVE_PG_TOOLS"]), allow_local_server=True)
        now = datetime.now(timezone.utc)
        try:
            cluster.start()
            worker = "history-fixture"
            run, attempt, dispatch, batch = [str(uuid4()) for _ in range(4)]
            with cluster.connect() as conn:
                apply_migrations(PsycopgMigrationAdapter(conn), load_migrations())
                def ended(name, age):
                    rid = uuid4()
                    at = now - timedelta(days=age)
                    conn.execute("INSERT INTO crawler.runs(run_id,project_version_id,created_at) VALUES(%s,%s,%s)",
                                 (rid, name + "@1", at - timedelta(minutes=1)))
                    conn.execute("UPDATE crawler.runs SET state='CANCELLED',finished_at=%s WHERE run_id=%s", (at, rid))
                    return str(rid)

                old_id = ended("old", 20)
                ended("recent", 1)
                store = PsycopgDispatchStore(conn)
                store.register_worker(worker_id=worker, trust_domain="workers.example.invalid", certificate_sha256="a" * 64,
                                      actor_id="fixture", not_before=now - timedelta(days=1), not_after=now + timedelta(days=1))
                fixture = next(p for p in [CODE / "schemas/fixtures/task.valid.json", CODE.parent / "schemas/fixtures/task.valid.json"] if p.is_file())
                task = json.loads(fixture.read_text(encoding="utf-8"))
                lease = uuid4().hex
                task.update(schema="crawler.task.v2", run_id=run, attempt_id=attempt, dispatch_id=dispatch,
                            message_id=dispatch, worker_id=worker, fencing_generation=1, lease_token=lease)
                store.commit_dispatch_admission(admission_id=str(uuid4()), run_id=run, project_version_id="active@1",
                    attempt_id=attempt, dispatch_id=dispatch, message_id=str(uuid4()), worker_id=worker,
                    idempotency_key="lease-fixture", lease_token=lease, lease_seconds=600, task_payload=task)
                with conn.transaction():
                    conn.execute("UPDATE crawler.run_attempts SET state='RUNNING',started_at=clock_timestamp() WHERE attempt_id=%s", (attempt,))
                    conn.execute("UPDATE crawler.runs SET state='RUNNING' WHERE run_id=%s", (run,))

                def add_log(rid, aid, seq, payload):
                    msg = batch if rid == run and seq == 0 else str(uuid4())
                    conn.execute("""INSERT INTO crawler.stream_batches(message_id,run_id,attempt_id,dispatch_id,
                        worker_id,fencing_generation,stream,batch_sha256) VALUES(%s,%s,%s,%s,%s,1,'STDOUT',%s)""",
                                 (msg, rid, aid, dispatch, worker, digest(payload)))
                    conn.execute("""INSERT INTO crawler.stream_records(run_id,attempt_id,dispatch_id,worker_id,
                        fencing_generation,stream,seq,data,record_sha256,batch_message_id) VALUES(%s,%s,%s,%s,1,'STDOUT',%s,%s,%s,%s)""",
                                 (rid, aid, dispatch, worker, seq, payload, digest(payload), msg))
                add_log(old_id, str(uuid4()), 0, b"archived")
                add_log(run, attempt, 0, b"before")

                def management_connection():
                    client = cluster.connect()
                    client.execute("SET ROLE crawler_management")
                    return client
                svc = ManagementService(management_connection, (TaskTemplate("fixture", "active@1", (worker,), {
                    "entrypoint": {"mode": "argv", "argv": ["python", "fixture.py"], "workdir": "."}, "timeout_sec": 30,
                }),))
                names = lambda res: {row["task_name"] for row in res["log_files"]}
                save = lambda days, auto, task, key: svc.cleanup_task_log_files("fixture", days, auto, task, key=key)
                self.assertEqual(names(svc.list_task_log_files()), {"recent_node", "active_history-fixture"})
                self.assertEqual(save(15, False, "", "save-policy")["retention_days"], 15)
                self.assertIn("old_node", names(svc.list_task_log_files()))
                save(0, True, "recent_node", "one-task")
                save(0, True, "recent_node", "one-task")  # No new cutoff or uniqueness error on retry.
                with self.assertRaises(ManagementError) as err:
                    save(7, True, "", "one-task")
                self.assertEqual(err.exception.status, 409)
                for i in range(21):
                    save(30, False, "", "policy-" + str(i))
                self.assertEqual(names(svc.list_task_log_files()), {"old_node", "active_history-fixture"})
                res = save(0, True, "", "hide-all")
                self.assertEqual((res["retention_days"], res["auto_clean_enabled"]), (30, False))
                self.assertEqual(names(res), {"active_history-fixture"})
                add_log(run, attempt, 1, b"after")
                raw = svc.logs(run, attempt, "STDOUT", -1, 16)
                self.assertEqual([b64decode(x["data_base64"]) for x in raw["records"]], [b"before", b"after"])
                self.assertEqual(conn.execute("SELECT count(*) FROM crawler.stream_records WHERE run_id=%s", (old_id,)).fetchone()[0], 1)
                self.assertEqual(conn.execute("SELECT count(*) FROM crawler.platform_log_cleanups").fetchone()[0], 24)
                self.assertFalse(conn.execute("SELECT has_table_privilege('crawler_management','crawler.stream_records','DELETE')").fetchone()[0])
        finally:
            cluster.stop()
            if cluster.stopped and cluster.root is not None:
                self.assertTrue(safe_remove(cluster.root))


if __name__ == "__main__":
    unittest.main(verbosity=2)
