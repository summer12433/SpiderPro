-- Metrics are derived from immutable run/stream evidence. Delete membership
-- from the metrics projection only; never grant UPDATE or DELETE on the source.
-- No secret in the migration text: generate the preview signing material per
-- database. Management can read it but cannot rotate/change it via the API.
CREATE TABLE crawler.metric_preview_signing (
    singleton boolean PRIMARY KEY CHECK (singleton),
    signing_key bytea NOT NULL CHECK (octet_length(signing_key)=32)
);
INSERT INTO crawler.metric_preview_signing(singleton,signing_key)
    VALUES (true, uuid_send(gen_random_uuid()) || uuid_send(gen_random_uuid()));
REVOKE ALL ON crawler.metric_preview_signing FROM PUBLIC;
GRANT SELECT ON crawler.metric_preview_signing TO crawler_management;

CREATE TABLE crawler.metric_deletion_operations (
    operation_id uuid PRIMARY KEY,
    actor_id text NOT NULL,
    key_sha256 text NOT NULL CHECK (key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK (request_sha256 ~ '^[0-9a-f]{64}$'),
    selections jsonb NOT NULL,
    member_count integer NOT NULL CHECK (member_count > 0),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (actor_id, key_sha256)
);
CREATE TABLE crawler.metric_deleted_runs (
    run_id uuid PRIMARY KEY REFERENCES crawler.runs(run_id),
    operation_id uuid NOT NULL REFERENCES crawler.metric_deletion_operations(operation_id)
);
CREATE TRIGGER guard_metric_deletion_operations BEFORE UPDATE OR DELETE ON crawler.metric_deletion_operations
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_metric_deleted_runs BEFORE UPDATE OR DELETE ON crawler.metric_deleted_runs
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
REVOKE ALL ON crawler.metric_deletion_operations, crawler.metric_deleted_runs FROM PUBLIC;
GRANT SELECT, INSERT ON crawler.metric_deletion_operations, crawler.metric_deleted_runs TO crawler_management;
