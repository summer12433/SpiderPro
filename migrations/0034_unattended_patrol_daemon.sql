-- Forward-only S5/S8 unattended background patrol configuration and execution ledger.
CREATE TABLE crawler.unattended_patrol_configs (
    config_id uuid PRIMARY KEY,
    enabled boolean NOT NULL,
    interval_seconds integer NOT NULL CHECK(interval_seconds BETWEEN 10 AND 3600),
    advance_workflows boolean NOT NULL DEFAULT true,
    evaluate_alerts boolean NOT NULL DEFAULT true,
    purge_expired_files boolean NOT NULL DEFAULT true,
    note text NOT NULL CHECK(length(note) BETWEEN 1 AND 256),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    configured_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);

CREATE TABLE crawler.unattended_patrol_runs (
    patrol_id uuid PRIMARY KEY,
    trigger_mode text NOT NULL CHECK(trigger_mode IN ('DAEMON_AUTO','MANUAL_PATROL')),
    due_triggered_count integer NOT NULL CHECK(due_triggered_count >= 0),
    retried_count integer NOT NULL CHECK(retried_count >= 0),
    workflows_advanced_count integer NOT NULL CHECK(workflows_advanced_count >= 0),
    alerts_evaluated_count integer NOT NULL CHECK(alerts_evaluated_count >= 0),
    files_purged_count integer NOT NULL CHECK(files_purged_count >= 0),
    expired_reconciled_count integer NOT NULL CHECK(expired_reconciled_count >= 0),
    summary_json jsonb NOT NULL CHECK(jsonb_typeof(summary_json)='object'),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    patrolled_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);

CREATE TRIGGER guard_unattended_patrol_configs BEFORE UPDATE OR DELETE ON crawler.unattended_patrol_configs
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_unattended_patrol_runs BEFORE UPDATE OR DELETE ON crawler.unattended_patrol_runs
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();

REVOKE ALL ON TABLE crawler.unattended_patrol_configs,crawler.unattended_patrol_runs
    FROM PUBLIC,crawler_migrator,crawler_gateway,crawler_relay,crawler_registry;
GRANT SELECT,INSERT ON TABLE crawler.unattended_patrol_configs,crawler.unattended_patrol_runs
    TO crawler_management;
