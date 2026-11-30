-- Forward-only S5 append-only system checkpoints, Agent/component release registry, and stage transitions.
CREATE TABLE crawler.system_checkpoints (
    checkpoint_id text PRIMARY KEY CHECK(checkpoint_id ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$'),
    checkpoint_kind text NOT NULL CHECK(checkpoint_kind IN ('BACKUP_MANIFEST','RECOVERY_DRILL','CAPACITY_AUDIT')),
    schema_version integer NOT NULL CHECK(schema_version >= 21),
    rollback_ref text NOT NULL CHECK(length(rollback_ref) BETWEEN 1 AND 256),
    retention_days integer NOT NULL CHECK(retention_days BETWEEN 1 AND 365),
    summary_json jsonb NOT NULL CHECK(jsonb_typeof(summary_json)='object'),
    manifest_sha256 text NOT NULL CHECK(manifest_sha256 ~ '^[0-9a-f]{64}$'),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);

CREATE TABLE crawler.agent_release_records (
    release_id text PRIMARY KEY CHECK(release_id ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$'),
    component text NOT NULL CHECK(component IN ('worker-agent','interactive-runner','management-https','gateway-daemon','edge-router')),
    os text NOT NULL CHECK(os IN ('linux','windows')),
    worker_id text REFERENCES crawler.workers(worker_id),
    version text NOT NULL CHECK(length(version) BETWEEN 1 AND 64),
    binary_sha256 text NOT NULL CHECK(binary_sha256 ~ '^[0-9a-f]{64}$'),
    rollback_ref text NOT NULL CHECK(length(rollback_ref) BETWEEN 1 AND 256),
    initial_stage text NOT NULL CHECK(initial_stage IN ('ACTIVE','STAGED','ROLLED_BACK')),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);

CREATE TABLE crawler.agent_release_state_events (
    event_id uuid PRIMARY KEY,
    release_id text NOT NULL REFERENCES crawler.agent_release_records(release_id),
    stage text NOT NULL CHECK(stage IN ('ACTIVE','STAGED','ROLLED_BACK')),
    note text NOT NULL CHECK(length(note) BETWEEN 1 AND 256),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);

CREATE TABLE crawler.system_settings_audit (
    event_id uuid PRIMARY KEY,
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    action text NOT NULL CHECK(action IN (
        'settings.checkpoint.created','settings.checkpoint.replayed',
        'settings.release.created','settings.release.replayed',
        'settings.release.stage_changed','settings.release.stage.replayed')),
    resource_id text NOT NULL CHECK(length(resource_id) BETWEEN 1 AND 128),
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TRIGGER guard_system_checkpoints BEFORE UPDATE OR DELETE ON crawler.system_checkpoints
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_agent_release_records BEFORE UPDATE OR DELETE ON crawler.agent_release_records
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_agent_release_state_events BEFORE UPDATE OR DELETE ON crawler.agent_release_state_events
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_system_settings_audit BEFORE UPDATE OR DELETE ON crawler.system_settings_audit
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();

REVOKE ALL ON TABLE crawler.system_checkpoints,crawler.agent_release_records,
    crawler.agent_release_state_events,crawler.system_settings_audit
    FROM PUBLIC,crawler_migrator,crawler_gateway,crawler_relay,crawler_registry;
GRANT SELECT,INSERT ON TABLE crawler.system_checkpoints,crawler.agent_release_records,
    crawler.agent_release_state_events,crawler.system_settings_audit TO crawler_management;
