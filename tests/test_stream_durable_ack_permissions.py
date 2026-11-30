"""Live SQL checks for the v7-v9 permission and append-only boundaries.

The default run uses PGlite/WASM with no sockets. A separately opted-in run can
execute the same boundary against a fresh owned native PG17 cluster by setting
CRAWLER_NATIVE_PG_TOOLS to its local bin directory. Neither proves production
deployment, Redis, WAL durability, or multi-process recovery.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from uuid import uuid4

CODE = Path(__file__).resolve().parents[1]
NODE = shutil.which("node")
PGLITE_PACKAGE = CODE / "node_modules/@electric-sql/pglite/package.json"


SCRIPT = r"""
import { PGlite } from '@electric-sql/pglite';
import assert from 'node:assert/strict';

const migrationsModule = __MIGRATIONS_MODULE__;
const { loadMigrations, applyMigrations } = await import(migrationsModule);
const db = await PGlite.create();

const uid = n => `00000000-0000-4000-8000-${String(n).padStart(12, '0')}`;
const digest = 'a'.repeat(64);
const revisions = await loadMigrations();
await applyMigrations(db, revisions);

const one = async (sql, params = []) => (await db.query(sql, params)).rows[0];
const rows = async (sql, params = []) => (await db.query(sql, params)).rows;
const ledger = await rows(
  'SELECT version,name,sha256 FROM crawler_meta.schema_migrations ORDER BY version',
);
assert.deepEqual(
  ledger.map(row => ({ version: row.version, name: row.name, sha256: row.sha256 })),
  revisions.map(({ version, name, sha256 }) => ({ version, name, sha256 })),
  'registered ledger must match all manifest revisions',
);
assert.deepEqual((await applyMigrations(db, revisions)).applied, [], 'repeat apply must be a no-op');

async function expectCode(sql, expected, params = []) {
  let caught;
  try {
    await db.query(sql, params);
  } catch (error) {
    caught = error;
  }
  assert.ok(caught, `expected SQL rejection ${expected}`);
  assert.equal(caught.code, expected);
}

async function asGateway(sql, params = []) {
  return db.transaction(async tx => {
    await tx.exec('SET LOCAL ROLE crawler_gateway');
    return (await tx.query(sql, params)).rows;
  });
}

async function gatewayLocked(sql, params = []) {
  let caught;
  const rollback = new Error('ROLLBACK_GATEWAY_PROBE');
  try {
    await db.transaction(async tx => {
      await tx.exec('SET LOCAL ROLE crawler_gateway');
      try {
        await tx.query(sql, params);
      } catch (error) {
        caught = error;
      }
      throw rollback;
    });
  } catch (error) {
    if (error !== rollback) throw error;
  }
  assert.ok(caught, 'expected gateway SQL rejection');
  assert.equal(caught.code, '42501');
}

async function gatewayRejected(sql, expected, params = []) {
  let caught;
  const rollback = new Error('ROLLBACK_GATEWAY_PROBE');
  try {
    await db.transaction(async tx => {
      await tx.exec('SET LOCAL ROLE crawler_gateway');
      try {
        await tx.query(sql, params);
      } catch (error) {
        caught = error;
      }
      throw rollback;
    });
  } catch (error) {
    if (error !== rollback) throw error;
  }
  assert.ok(caught, `expected gateway SQL rejection ${expected}`);
  assert.equal(caught.code, expected);
}

async function gatewayAllowed(sql, params = []) {
  await db.transaction(async tx => {
    await tx.exec('SET LOCAL ROLE crawler_gateway');
    await tx.query(sql, params);
  });
}

const startedExecute = await one(`
  SELECT has_function_privilege(
    'crawler_gateway',
    'crawler.commit_task_started(uuid,uuid)',
    'EXECUTE'
  ) AS allowed
`);
assert.equal(startedExecute.allowed, true, 'gateway must execute the fixed TaskStarted helper');
const startedPublicExecute = await one(`
  SELECT count(*)::int AS n
  FROM pg_proc p
  JOIN pg_namespace n ON n.oid = p.pronamespace
  CROSS JOIN LATERAL aclexplode(COALESCE(p.proacl, acldefault('f', p.proowner))) a
  WHERE n.nspname = 'crawler'
    AND p.proname = 'commit_task_started'
    AND a.grantee = 0
`);
assert.equal(startedPublicExecute.n, 0, 'TaskStarted helper must not be PUBLIC executable');
await gatewayRejected(
  `SELECT crawler.commit_task_started($1::uuid, $2::uuid)`,
  '23514',
  [uid(31), uid(32)],
);
await gatewayLocked(`UPDATE crawler.runs SET state = 'QUEUED' WHERE false`);
await gatewayLocked(`UPDATE crawler.run_attempts SET state = 'RUNNING' WHERE false`);
await gatewayLocked(
  `UPDATE crawler.run_attempts SET started_message_id = $1 WHERE false`,
  [uid(33)],
);
await gatewayAllowed(
  `UPDATE crawler.run_attempts SET accepted_at = accepted_at WHERE false`,
);

const tables = ['stream_batches', 'stream_records'];
for (const table of tables) {
  for (const privilege of ['SELECT', 'INSERT']) {
    const row = await one(
      `SELECT has_table_privilege('crawler_gateway', $1, $2) AS allowed`,
      [`crawler.${table}`, privilege],
    );
    assert.equal(row.allowed, true, `${table} ${privilege} must be granted`);
  }
  for (const privilege of ['UPDATE', 'DELETE', 'TRUNCATE', 'REFERENCES', 'TRIGGER']) {
    const row = await one(
      `SELECT has_table_privilege('crawler_gateway', $1, $2) AS allowed`,
      [`crawler.${table}`, privilege],
    );
    assert.equal(row.allowed, false, `${table} ${privilege} must not be granted`);
  }
}

const publicTableAccess = await one(`
  SELECT count(*)::int AS n
  FROM pg_class c
  JOIN pg_namespace n ON n.oid = c.relnamespace,
  LATERAL aclexplode(COALESCE(c.relacl, acldefault('r', c.relowner))) a
  WHERE n.nspname = 'crawler'
    AND c.relname IN ('stream_batches', 'stream_records')
    AND a.grantee = 0
`);
assert.equal(publicTableAccess.n, 0, 'stream tables must not grant PUBLIC privileges');

const publicExecute = await one(`
  SELECT count(*)::int AS n
  FROM pg_proc p
  JOIN pg_namespace n ON n.oid = p.pronamespace
  CROSS JOIN LATERAL aclexplode(COALESCE(p.proacl, acldefault('f', p.proowner))) a
  WHERE n.nspname = 'crawler'
    AND p.proname = 'guard_stream_append_only'
    AND a.grantee = 0
`);
assert.equal(publicExecute.n, 0, 'trigger function must not be PUBLIC executable');

const gatewayExecute = await one(`
  SELECT has_function_privilege(
    'crawler_gateway',
    'crawler.guard_stream_append_only()',
    'EXECUTE'
  ) AS allowed
`);
assert.equal(gatewayExecute.allowed, false, 'gateway must not execute trigger function');

const batch = {
  run: uid(1),
  attempt: uid(2),
  dispatch: uid(3),
  message: uid(4),
};
await asGateway(
  `INSERT INTO crawler.stream_batches
   (message_id, run_id, attempt_id, dispatch_id, worker_id, fencing_generation,
    stream, batch_sha256)
   VALUES ($1, $2, $3, $4, 'gateway-worker', 1, 'STDOUT', $5)`,
  [batch.message, batch.run, batch.attempt, batch.dispatch, digest],
);
await asGateway(
  `INSERT INTO crawler.stream_records
   (run_id, attempt_id, dispatch_id, worker_id, fencing_generation, stream, seq,
    data, record_sha256, event_id, batch_message_id)
   VALUES ($1, $2, $3, 'gateway-worker', 1, 'STDOUT', 0, $4, $5, NULL, $6)`,
  [batch.run, batch.attempt, batch.dispatch, Buffer.from('hello'), digest, batch.message],
);
const visible = await asGateway(
  `SELECT count(*)::int AS n FROM crawler.stream_records
   WHERE run_id = $1 AND attempt_id = $2 AND stream = 'STDOUT'`,
  [batch.run, batch.attempt],
);
assert.equal(visible[0].n, 1, 'gateway SELECT/INSERT path must be usable');

await gatewayLocked(
  `UPDATE crawler.stream_batches SET worker_id = 'changed' WHERE message_id = $1`,
  [batch.message],
);
await gatewayLocked(
  `DELETE FROM crawler.stream_batches WHERE message_id = $1`,
  [batch.message],
);
await gatewayLocked(
  `UPDATE crawler.stream_records SET data = $3 WHERE run_id = $1 AND attempt_id = $2`,
  [batch.run, batch.attempt, Buffer.from('changed')],
);
await gatewayLocked(
  `DELETE FROM crawler.stream_records WHERE run_id = $1 AND attempt_id = $2`,
  [batch.run, batch.attempt],
);
await gatewayLocked(`TRUNCATE crawler.stream_batches`);
await gatewayLocked(`TRUNCATE crawler.stream_records`);
await gatewayLocked(`SELECT crawler.guard_stream_append_only()`);

await expectCode(
  `UPDATE crawler.stream_batches SET worker_id = 'owner-changed' WHERE message_id = $1`,
  '23514',
  [batch.message],
);
await expectCode(
  `DELETE FROM crawler.stream_batches WHERE message_id = $1`,
  '23514',
  [batch.message],
);
await expectCode(
  `UPDATE crawler.stream_records SET data = $3 WHERE run_id = $1 AND attempt_id = $2`,
  '23514',
  [batch.run, batch.attempt, Buffer.from('owner-changed')],
);
await expectCode(
  `DELETE FROM crawler.stream_records WHERE run_id = $1 AND attempt_id = $2`,
  '23514',
  [batch.run, batch.attempt],
);

const event = {
  run: uid(11),
  attempt: uid(12),
  dispatch: uid(13),
  message: uid(14),
  eventId: uid(15),
};
await db.query(
  `INSERT INTO crawler.stream_batches
   (message_id, run_id, attempt_id, dispatch_id, worker_id, fencing_generation,
    stream, batch_sha256)
   VALUES ($1, $2, $3, $4, 'event-worker', 1, 'EVENT', $5)`,
  [event.message, event.run, event.attempt, event.dispatch, digest],
);
await db.query(
  `INSERT INTO crawler.stream_records
   (run_id, attempt_id, dispatch_id, worker_id, fencing_generation, stream, seq,
    data, record_sha256, event_id, batch_message_id)
   VALUES ($1, $2, $3, 'event-worker', 1, 'EVENT', 0, $4, $5, $6, $7)`,
  [event.run, event.attempt, event.dispatch, Buffer.from('{}'), digest, event.eventId, event.message],
);
await expectCode(
  `INSERT INTO crawler.stream_records
   (run_id, attempt_id, dispatch_id, worker_id, fencing_generation, stream, seq,
    data, record_sha256, event_id, batch_message_id)
   VALUES ($1, $2, $3, 'event-worker', 1, 'EVENT', 1, $4, $5, $6, $7)`,
  '23505',
  [event.run, event.attempt, event.dispatch, Buffer.from('{}'), digest, event.eventId, event.message],
);

const secondBatch = uid(21);
await expectCode(
  `INSERT INTO crawler.stream_batches
   (message_id, run_id, attempt_id, dispatch_id, worker_id, fencing_generation,
    stream, batch_sha256)
   VALUES ($1, $2, $3, $4, 'gateway-worker', 1, 'STDOUT', $5)`,
  '23505',
  [batch.message, batch.run, batch.attempt, batch.dispatch, digest],
);
await db.query(
  `INSERT INTO crawler.stream_batches
   (message_id, run_id, attempt_id, dispatch_id, worker_id, fencing_generation,
    stream, batch_sha256)
   VALUES ($1, $2, $3, $4, 'gateway-worker', 1, 'STDOUT', $5)`,
  [secondBatch, batch.run, batch.attempt, batch.dispatch, digest],
);
await expectCode(
  `INSERT INTO crawler.stream_records
   (run_id, attempt_id, dispatch_id, worker_id, fencing_generation, stream, seq,
    data, record_sha256, event_id, batch_message_id)
   VALUES ($1, $2, $3, 'gateway-worker', 1, 'STDOUT', 0, $4, $5, NULL, $6)`,
  '23505',
  [batch.run, batch.attempt, batch.dispatch, Buffer.from('duplicate'), digest, secondBatch],
);

assert.equal((await one('SELECT count(*)::int AS n FROM crawler.stream_batches')).n, 3);
assert.equal((await one('SELECT count(*)::int AS n FROM crawler.stream_records')).n, 2);
await db.close();
console.log('stream durable ack permission boundary passed');
"""


class StreamDurableAckPermissionTests(unittest.TestCase):
    @unittest.skipUnless(NODE and PGLITE_PACKAGE.is_file(), "Node/PGlite unavailable")
    def test_gateway_minimum_privileges_append_only_and_unique_keys(self):
        cache = CODE / ".cache/stream-permission-tests"
        cache.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=cache) as temporary:
            script = Path(temporary) / "stream_permissions.mjs"
            module_url = (CODE / "src/crawler_storage/migrations.mjs").as_uri()
            script.write_text(
                SCRIPT.replace("__MIGRATIONS_MODULE__", json.dumps(module_url)),
                encoding="utf-8",
            )
            result = subprocess.run(
                [NODE, str(script)],
                cwd=CODE,
                env=dict(os.environ, NODE_OPTIONS=""),
                capture_output=True,
                text=True,
                encoding="utf-8",
                check=False,
            )
            self.assertEqual(
                result.returncode,
                0,
                result.stdout + result.stderr,
            )

    @unittest.skipUnless(
        os.environ.get("CRAWLER_NATIVE_PG_TOOLS"),
        "native PG17 tools are opt-in",
    )
    def test_native_pg17_gateway_matrix_if_opted_in(self):
        tools = Path(os.environ["CRAWLER_NATIVE_PG_TOOLS"])
        sys.path[:0] = [str(CODE / "src"), str(CODE / "tools")]
        from crawler_storage.migrations import apply_migrations, load_migrations
        from crawler_storage.psycopg_migrations import PsycopgMigrationAdapter
        from native_pg_runtime import NativeCluster
        import psycopg

        cluster = NativeCluster(tools, allow_local_server=True)
        try:
            cluster.start()
            with cluster.connect() as conn:
                revisions = load_migrations()
                applied = apply_migrations(PsycopgMigrationAdapter(conn), revisions)
                self.assertEqual(applied["applied"], [r.version for r in revisions])
                history = conn.execute(
                    "SELECT version,name,sha256 FROM crawler_meta.schema_migrations ORDER BY version"
                ).fetchall()
                self.assertEqual(
                    history,
                    [(r.version, r.name, r.sha256) for r in revisions],
                )

                def sqlstate(sql, params=(), role=None):
                    try:
                        with conn.transaction():
                            if role:
                                conn.execute("SET LOCAL ROLE " + role)
                            conn.execute(sql, params)
                        return "00000"
                    except psycopg.Error as error:
                        return error.sqlstate

                for table in ("stream_batches", "stream_records"):
                    for privilege in ("SELECT", "INSERT"):
                        self.assertTrue(
                            conn.execute(
                                "SELECT has_table_privilege('crawler_gateway', %s, %s)",
                                (f"crawler.{table}", privilege),
                            ).fetchone()[0]
                        )
                    for privilege in ("UPDATE", "DELETE", "TRUNCATE"):
                        self.assertFalse(
                            conn.execute(
                                "SELECT has_table_privilege('crawler_gateway', %s, %s)",
                                (f"crawler.{table}", privilege),
                            ).fetchone()[0]
                        )

                self.assertEqual(
                    conn.execute(
                        """SELECT count(*) FROM pg_proc p
                           JOIN pg_namespace n ON n.oid=p.pronamespace,
                           LATERAL aclexplode(COALESCE(p.proacl,acldefault('f',p.proowner))) a
                           WHERE n.nspname='crawler'
                             AND p.proname='guard_stream_append_only'
                             AND a.grantee=0"""
                    ).fetchone()[0],
                    0,
                )
                self.assertFalse(
                    conn.execute(
                        "SELECT has_function_privilege('crawler_gateway','crawler.guard_stream_append_only()','EXECUTE')"
                    ).fetchone()[0]
                )
                self.assertTrue(
                    conn.execute(
                        "SELECT has_function_privilege('crawler_gateway','crawler.commit_task_started(uuid,uuid)','EXECUTE')"
                    ).fetchone()[0]
                )

                run, attempt, dispatch, message = (str(uuid4()) for _ in range(4))
                digest = "a" * 64
                self.assertEqual(
                    sqlstate(
                        """INSERT INTO crawler.stream_batches
                           (message_id,run_id,attempt_id,dispatch_id,worker_id,fencing_generation,stream,batch_sha256)
                           VALUES(%s,%s,%s,%s,'native-gateway',1,'STDOUT',%s)""",
                        (message, run, attempt, dispatch, digest),
                        "crawler_gateway",
                    ),
                    "00000",
                )
                self.assertEqual(
                    sqlstate(
                        """INSERT INTO crawler.stream_records
                           (run_id,attempt_id,dispatch_id,worker_id,fencing_generation,stream,seq,data,record_sha256,event_id,batch_message_id)
                           VALUES(%s,%s,%s,'native-gateway',1,'STDOUT',0,%s,%s,NULL,%s)""",
                        (run, attempt, dispatch, b"hello", digest, message),
                        "crawler_gateway",
                    ),
                    "00000",
                )
                self.assertEqual(
                    sqlstate(
                        "UPDATE crawler.stream_batches SET worker_id='changed' WHERE message_id=%s",
                        (message,),
                        "crawler_gateway",
                    ),
                    "42501",
                )
                self.assertEqual(
                    sqlstate(
                        "DELETE FROM crawler.stream_records WHERE batch_message_id=%s",
                        (message,),
                        "crawler_gateway",
                    ),
                    "42501",
                )
                self.assertEqual(
                    sqlstate("TRUNCATE crawler.stream_records", role="crawler_gateway"),
                    "42501",
                )
                self.assertEqual(
                    sqlstate(
                        "UPDATE crawler.stream_batches SET worker_id='owner' WHERE message_id=%s",
                        (message,),
                    ),
                    "23514",
                )
                self.assertEqual(
                    sqlstate(
                        "DELETE FROM crawler.stream_records WHERE batch_message_id=%s",
                        (message,),
                    ),
                    "23514",
                )
                self.assertEqual(
                    sqlstate(
                        """INSERT INTO crawler.stream_batches
                           (message_id,run_id,attempt_id,dispatch_id,worker_id,fencing_generation,stream,batch_sha256)
                           VALUES(%s,%s,%s,%s,'native-gateway',1,'STDOUT',%s)""",
                        (message, run, attempt, dispatch, digest),
                    ),
                    "23505",
                )

                event_run, event_attempt, event_dispatch, event_batch, event_id = (
                    str(uuid4()) for _ in range(5)
                )
                self.assertEqual(
                    sqlstate(
                        """INSERT INTO crawler.stream_batches
                           (message_id,run_id,attempt_id,dispatch_id,worker_id,fencing_generation,stream,batch_sha256)
                           VALUES(%s,%s,%s,%s,'native-event',1,'EVENT',%s)""",
                        (event_batch, event_run, event_attempt, event_dispatch, digest),
                    ),
                    "00000",
                )
                self.assertEqual(
                    sqlstate(
                        """INSERT INTO crawler.stream_records
                           (run_id,attempt_id,dispatch_id,worker_id,fencing_generation,stream,seq,data,record_sha256,event_id,batch_message_id)
                           VALUES(%s,%s,%s,'native-event',1,'EVENT',0,%s,%s,%s,%s)""",
                        (event_run, event_attempt, event_dispatch, b"{}", digest, event_id, event_batch),
                    ),
                    "00000",
                )
                self.assertEqual(
                    sqlstate(
                        """INSERT INTO crawler.stream_records
                           (run_id,attempt_id,dispatch_id,worker_id,fencing_generation,stream,seq,data,record_sha256,event_id,batch_message_id)
                           VALUES(%s,%s,%s,'native-event',1,'EVENT',1,%s,%s,%s,%s)""",
                        (event_run, event_attempt, event_dispatch, b"{}", digest, event_id, event_batch),
                    ),
                    "23505",
                )
        finally:
            cluster.stop()
        self.assertTrue(cluster.stopped)
        if cluster.root is not None:
            try:
                (cluster.root / ".incomplete").unlink()
            except OSError:
                pass


if __name__ == "__main__":
    unittest.main(verbosity=2)
