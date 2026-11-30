-- Forward-only S5 online source-edit publication ledger, template env_json parameter column, and signed audit export snapshots.
ALTER TABLE crawler.task_template_catalog
    ADD COLUMN env_json jsonb NOT NULL DEFAULT '{}'::jsonb
    CHECK(jsonb_typeof(env_json)='object');

CREATE TABLE crawler.project_online_edits (
    edit_id uuid PRIMARY KEY,
    project_id text NOT NULL CHECK(project_id ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$'),
    base_archive_sha256 text CHECK(base_archive_sha256 IS NULL OR base_archive_sha256 ~ '^[0-9a-f]{64}$'),
    new_archive_sha256 text NOT NULL CHECK(new_archive_sha256 ~ '^[0-9a-f]{64}$'),
    project_version_id text NOT NULL REFERENCES crawler.project_versions(project_version_id),
    edited_paths jsonb NOT NULL CHECK(jsonb_typeof(edited_paths)='array' AND jsonb_array_length(edited_paths) BETWEEN 1 AND 32),
    note text NOT NULL CHECK(length(note) BETWEEN 1 AND 256),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    published_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);

CREATE TABLE crawler.audit_export_snapshots (
    export_id uuid PRIMARY KEY,
    module text NOT NULL CHECK(module IN ('ALL','CORE','RUNS','SCHEDULES','ENVIRONMENTS','ALERTS','GOVERNANCE','SETTINGS','OPERATIONS','AUTOMATION')),
    query_text text CHECK(query_text IS NULL OR length(query_text) BETWEEN 1 AND 64),
    event_count integer NOT NULL CHECK(event_count >= 0),
    manifest_sha256 text NOT NULL CHECK(manifest_sha256 ~ '^[0-9a-f]{64}$'),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    exported_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TRIGGER guard_project_online_edits BEFORE UPDATE OR DELETE ON crawler.project_online_edits
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_audit_export_snapshots BEFORE UPDATE OR DELETE ON crawler.audit_export_snapshots
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();

REVOKE ALL ON TABLE crawler.project_online_edits,crawler.audit_export_snapshots
    FROM PUBLIC,crawler_migrator,crawler_gateway,crawler_relay,crawler_registry;
GRANT SELECT,INSERT ON TABLE crawler.project_online_edits,crawler.audit_export_snapshots
    TO crawler_management;
