-- Forward-only S5 immutable Master project-version registry.
-- LocalFS publication precedes registry COMMIT; registry is never an execution
-- or Worker deployment receipt. Failed DB commits may leave safe orphan trees.
CREATE TABLE crawler.project_versions (
    project_id text NOT NULL CHECK(project_id ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$'),
    archive_sha256 text NOT NULL CHECK(archive_sha256 ~ '^[0-9a-f]{64}$'),
    project_version_id text NOT NULL UNIQUE,
    archive_bytes bigint NOT NULL CHECK(archive_bytes BETWEEN 22 AND 33554432),
    file_count integer NOT NULL CHECK(file_count BETWEEN 1 AND 512),
    total_bytes bigint NOT NULL CHECK(total_bytes BETWEEN 0 AND 134217728),
    manifest_sha256 text NOT NULL CHECK(manifest_sha256 ~ '^[0-9a-f]{64}$'),
    created_by text NOT NULL CHECK(created_by ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(project_id,archive_sha256),
    CHECK(project_version_id=project_id||'@'||archive_sha256)
);
CREATE TABLE crawler.project_version_audit (
    event_id uuid PRIMARY KEY,
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    action text NOT NULL CHECK(action IN ('project.version.published','project.version.replayed')),
    project_id text NOT NULL,
    archive_sha256 text NOT NULL,
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY(project_id,archive_sha256) REFERENCES crawler.project_versions(project_id,archive_sha256)
);
CREATE TRIGGER guard_project_versions BEFORE UPDATE OR DELETE ON crawler.project_versions
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_project_version_audit BEFORE UPDATE OR DELETE ON crawler.project_version_audit
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
REVOKE ALL ON TABLE crawler.project_versions,crawler.project_version_audit FROM PUBLIC,
    crawler_migrator,crawler_gateway,crawler_relay,crawler_registry;
GRANT SELECT,INSERT ON crawler.project_versions TO crawler_management;
GRANT INSERT ON crawler.project_version_audit TO crawler_management;
-- Startup may inspect the forward revision, not the migration contents.
GRANT USAGE ON SCHEMA crawler_meta TO crawler_management;
GRANT SELECT(version) ON crawler_meta.schema_migrations TO crawler_management;
