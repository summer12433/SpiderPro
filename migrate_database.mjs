/** Offline manifest/checksum plan only. No DSN, Docker or live apply command. */
import { loadMigrations, migrationPlan } from './src/crawler_storage/migrations.mjs';

if (process.argv.slice(2).join(' ') !== '--plan') {
  process.stderr.write('{"code":"PLAN_ONLY_ARGUMENT_REQUIRED"}\n');
  process.exitCode = 2;
} else {
  try { process.stdout.write(JSON.stringify(migrationPlan(await loadMigrations()), null, 2) + '\n'); }
  catch (error) {
    process.stderr.write(JSON.stringify({ code: error.code ?? 'MIGRATION_INPUT_UNAVAILABLE' }) + '\n');
    process.exitCode = 1;
  }
}
