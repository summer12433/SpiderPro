/** Forward-only manifest runner. No DSN/network/client creation or secret logging. */
import { readFile, readdir } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { createHash } from 'node:crypto';

export const defaultDirectory = fileURLToPath(new URL('../../migrations/', import.meta.url));
const marker = 'crawler-platform-migrations-v1';

export class MigrationError extends Error {
  constructor(code, sqlstate = '') {
    super(code);
    this.name = 'MigrationError';
    this.code = code;
    this.sqlstate = /^[A-Z0-9]{5}$/.test(sqlstate) ? sqlstate : '';
  }
}

export async function loadMigrations(directory = defaultDirectory) {
  let manifest;
  try { manifest = JSON.parse(await readFile(path.join(directory, 'manifest.json'), 'utf8')); }
  catch { throw new MigrationError('MIGRATION_MANIFEST_INVALID'); }
  if (!manifest || typeof manifest !== 'object' || Array.isArray(manifest) ||
      manifest.schema !== 'crawler.pg-migrations.v1' || manifest.target_major !== 17 ||
      manifest.schema_name !== 'crawler' || !Array.isArray(manifest.revisions) || !manifest.revisions.length ||
      Object.keys(manifest).sort().join(',') !== 'revisions,schema,schema_name,target_major') {
    throw new MigrationError('MIGRATION_MANIFEST_INVALID');
  }
  const revisions = [];
  for (const [index, revision] of manifest.revisions.entries()) {
    if (!revision || typeof revision !== 'object' || Array.isArray(revision) ||
        revision.version !== index + 1 || !/^[a-z][a-z0-9_]{0,63}$/.test(revision.name ?? '') ||
        !/^\d{4}_[a-z][a-z0-9_]*\.sql$/.test(revision.file ?? '') ||
        Number(revision.file.slice(0, 4)) !== revision.version || !/^[a-f0-9]{64}$/.test(revision.sha256 ?? '') ||
        Object.keys(revision).sort().join(',') !== 'file,name,sha256,version') {
      throw new MigrationError('MIGRATION_MANIFEST_INVALID');
    }
    let source;
    try { source = await readFile(path.join(directory, revision.file)); }
    catch { throw new MigrationError('MIGRATION_SOURCE_UNREADABLE'); }
    if (createHash('sha256').update(source).digest('hex') !== revision.sha256) {
      throw new MigrationError('MIGRATION_CHECKSUM_MISMATCH');
    }
    const sql = source.toString('utf8');
    if (!Buffer.from(sql, 'utf8').equals(source) || !sql.trim()) throw new MigrationError('MIGRATION_SOURCE_INVALID');
    revisions.push(Object.freeze({ ...revision, sql }));
  }
  const sqlFiles = (await readdir(directory)).filter(name => name.endsWith('.sql')).sort();
  if (JSON.stringify(sqlFiles) !== JSON.stringify(revisions.map(r => r.file).sort())) {
    throw new MigrationError('MIGRATION_UNREGISTERED_SQL');
  }
  return Object.freeze(revisions);
}

export function migrationPlan(revisions) {
  return { schema: 'crawler.pg-migration-plan.v1', target_major: 17, database_contacted: false,
    revisions: revisions.map(({ version, name, sha256 }) => ({ version, name, sha256 })) };
}

/** db adapter: transaction(async tx => ...), tx.query(sql, params), tx.exec(sql).
 * The adapter must serialize all operations on one connection inside that tx.
 * Caller supplies a vetted disposable/owned database; this module never connects.
 */
export async function applyMigrations(db, revisions) {
  // Reload from disk at call sites; this is not an API for untrusted SQL input.
  try {
    return await db.transaction(async tx => {
      const version = Number((await tx.query("SELECT current_setting('server_version_num') AS n")).rows[0].n);
      if (!Number.isInteger(version) || version < 170000 || version >= 180000) throw new MigrationError('PG_MAJOR_UNSUPPORTED');
      await tx.exec("SET LOCAL lock_timeout = '5s'; SET LOCAL statement_timeout = '60s';");
      await tx.query('SELECT pg_advisory_xact_lock(163403, 1)');
      const schemas = (await tx.query(`SELECT to_regnamespace('crawler') IS NOT NULL AS app,
        to_regnamespace('crawler_meta') IS NOT NULL AS meta`)).rows[0];
      if (!schemas.meta) {
        if (schemas.app) throw new MigrationError('UNMANAGED_SCHEMA');
        await tx.exec(`CREATE SCHEMA crawler_meta;
          REVOKE ALL ON SCHEMA crawler_meta FROM PUBLIC;
          COMMENT ON SCHEMA crawler_meta IS 'crawler-platform-migrations-v1';
          CREATE TABLE crawler_meta.schema_migrations (
            version integer PRIMARY KEY CHECK (version > 0), name text NOT NULL,
            sha256 text NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
            applied_at timestamptz NOT NULL DEFAULT clock_timestamp());
          REVOKE ALL ON crawler_meta.schema_migrations FROM PUBLIC;`);
      } else {
        const owner = (await tx.query(`SELECT obj_description('crawler_meta'::regnamespace,'pg_namespace') AS marker,
          to_regclass('crawler_meta.schema_migrations') IS NOT NULL AS ledger`)).rows[0];
        if (owner.marker !== marker || !owner.ledger) throw new MigrationError('UNMANAGED_SCHEMA');
      }
      const history = (await tx.query('SELECT version,name,sha256 FROM crawler_meta.schema_migrations ORDER BY version')).rows;
      if (history.length > revisions.length) throw new MigrationError('MIGRATION_DATABASE_NEWER');
      for (const [i, row] of history.entries()) {
        const expected = revisions[i];
        if (row.version !== expected.version || row.name !== expected.name || row.sha256 !== expected.sha256) {
          throw new MigrationError('MIGRATION_HISTORY_MISMATCH');
        }
      }
      if (schemas.meta && (!history.length || !schemas.app)) throw new MigrationError('MIGRATION_STATE_INVALID');
      const applied = [];
      for (const revision of revisions.slice(history.length)) {
        await tx.exec(revision.sql);
        await tx.query('INSERT INTO crawler_meta.schema_migrations(version,name,sha256) VALUES ($1,$2,$3)',
                       [revision.version, revision.name, revision.sha256]);
        applied.push(revision.version);
      }
      if (!(await tx.query("SELECT to_regnamespace('crawler') IS NOT NULL AS managed")).rows[0].managed) {
        throw new MigrationError('MIGRATION_STATE_INVALID');
      }
      return { schema: 'crawler.pg-migration-result.v1', applied, current_version: revisions.length };
    });
  } catch (error) {
    if (error instanceof MigrationError) throw error;
    // PG DETAIL/query may contain payloads/credentials: never propagate them.
    throw new MigrationError('MIGRATION_SQL_FAILED', error.code);
  }
}
