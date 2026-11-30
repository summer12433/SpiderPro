-- Forward-only S9 TaskPyro Python virtual environment pip package revision ledger.
CREATE TABLE crawler.platform_runtime_package_revisions (
    revision_id uuid PRIMARY KEY,
    profile_id text NOT NULL REFERENCES crawler.runtime_profiles(profile_id),
    package_name text NOT NULL CHECK(package_name ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$'),
    version_spec text NOT NULL CHECK(version_spec ~ '^[A-Za-z0-9][A-Za-z0-9._+-]{0,63}$'),
    action text NOT NULL CHECK(action IN ('INSTALL','UNINSTALL')),
    sync_run_id uuid REFERENCES crawler.runs(run_id),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);
CREATE INDEX idx_platform_runtime_package_revisions_lookup
    ON crawler.platform_runtime_package_revisions(profile_id, package_name, recorded_at DESC, revision_id DESC);

CREATE TRIGGER guard_platform_runtime_package_revisions BEFORE UPDATE OR DELETE ON crawler.platform_runtime_package_revisions
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();

REVOKE ALL ON TABLE crawler.platform_runtime_package_revisions
    FROM PUBLIC,crawler_migrator,crawler_gateway,crawler_relay,crawler_registry;
GRANT SELECT,INSERT ON TABLE crawler.platform_runtime_package_revisions
    TO crawler_management;
