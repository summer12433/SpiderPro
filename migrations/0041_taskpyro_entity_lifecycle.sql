-- Forward-only S9 TaskPyro complete CRUD lifecycle revisions for tasks, workflows, projects, nodes, python versions, and notification settings.
CREATE TABLE crawler.platform_entity_revisions (
    revision_id uuid PRIMARY KEY,
    entity_type text NOT NULL CHECK(entity_type IN ('task','workflow','project','node','pyver','notification_config')),
    entity_id text NOT NULL CHECK(length(entity_id) BETWEEN 1 AND 128),
    action text NOT NULL CHECK(action IN ('UPSERT','PUBLISH','UNPUBLISH','SET_DEFAULT','DELETE')),
    payload_json jsonb NOT NULL DEFAULT '{}'::jsonb CHECK(jsonb_typeof(payload_json)='object'),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);
CREATE INDEX idx_platform_entity_revisions_lookup
    ON crawler.platform_entity_revisions(entity_type, entity_id, recorded_at DESC, revision_id DESC);

CREATE TRIGGER guard_platform_entity_revisions BEFORE UPDATE OR DELETE ON crawler.platform_entity_revisions
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();

REVOKE ALL ON TABLE crawler.platform_entity_revisions
    FROM PUBLIC,crawler_migrator,crawler_gateway,crawler_relay,crawler_registry;
GRANT SELECT,INSERT ON TABLE crawler.platform_entity_revisions
    TO crawler_management;
