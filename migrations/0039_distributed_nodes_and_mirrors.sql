-- Forward-only S9 TaskPyro dual-mode distributed node join tokens, node health-check schedule, PyPI/npm mirror sources, and Node.js npm package revisions.
CREATE TABLE crawler.platform_node_join_tokens (
    token_id uuid PRIMARY KEY,
    worker_id text NOT NULL CHECK(worker_id ~ '^[A-Za-z0-9._-]{1,128}$'),
    deploy_mode text NOT NULL CHECK(deploy_mode IN ('docker','windows_exe')),
    os_family text NOT NULL CHECK(os_family IN ('linux','windows')),
    token_sha256 text NOT NULL UNIQUE CHECK(token_sha256 ~ '^[0-9a-f]{64}$'),
    host_hint text NOT NULL DEFAULT '' CHECK(length(host_hint) <= 128),
    description text NOT NULL DEFAULT '' CHECK(length(description) <= 256),
    expires_at timestamptz NOT NULL,
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);
CREATE INDEX idx_platform_node_join_tokens_worker
    ON crawler.platform_node_join_tokens(worker_id, created_at DESC);

CREATE TABLE crawler.platform_node_check_configs (
    config_id uuid PRIMARY KEY,
    enabled boolean NOT NULL,
    interval_hours double precision NOT NULL CHECK(interval_hours >= 0.1 AND interval_hours <= 168.0),
    target_worker_id text CHECK(target_worker_id IS NULL OR target_worker_id ~ '^[A-Za-z0-9._-]{1,128}$'),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);

CREATE TABLE crawler.platform_mirror_revisions (
    revision_id uuid PRIMARY KEY,
    ecosystem text NOT NULL CHECK(ecosystem IN ('pypi','npm')),
    mirror_key text NOT NULL CHECK(mirror_key ~ '^[a-z0-9][a-z0-9._-]{0,31}$'),
    mirror_url text NOT NULL CHECK(length(mirror_url) <= 512),
    description text NOT NULL DEFAULT '' CHECK(length(description) <= 256),
    is_default boolean NOT NULL DEFAULT false,
    action text NOT NULL CHECK(action IN ('UPSERT','DELETE')),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);
CREATE INDEX idx_platform_mirror_revisions_lookup
    ON crawler.platform_mirror_revisions(ecosystem, mirror_key, recorded_at DESC, revision_id DESC);

CREATE TABLE crawler.platform_npm_package_revisions (
    revision_id uuid PRIMARY KEY,
    profile_id text NOT NULL REFERENCES crawler.runtime_profiles(profile_id),
    package_name text NOT NULL CHECK(package_name ~ '^(@[A-Za-z0-9._-]+/)?[A-Za-z0-9][A-Za-z0-9._-]{0,63}$'),
    version_spec text NOT NULL CHECK(version_spec ~ '^[A-Za-z0-9^~><=*][A-Za-z0-9._+-]{0,63}$'),
    action text NOT NULL CHECK(action IN ('INSTALL','UNINSTALL')),
    sync_run_id uuid REFERENCES crawler.runs(run_id),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);
CREATE INDEX idx_platform_npm_package_revisions_lookup
    ON crawler.platform_npm_package_revisions(profile_id, package_name, recorded_at DESC, revision_id DESC);

CREATE TRIGGER guard_platform_node_join_tokens BEFORE UPDATE OR DELETE ON crawler.platform_node_join_tokens
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_platform_node_check_configs BEFORE UPDATE OR DELETE ON crawler.platform_node_check_configs
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_platform_mirror_revisions BEFORE UPDATE OR DELETE ON crawler.platform_mirror_revisions
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_platform_npm_package_revisions BEFORE UPDATE OR DELETE ON crawler.platform_npm_package_revisions
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();

REVOKE ALL ON TABLE crawler.platform_node_join_tokens,crawler.platform_node_check_configs,crawler.platform_mirror_revisions,crawler.platform_npm_package_revisions
    FROM PUBLIC,crawler_migrator,crawler_gateway,crawler_relay,crawler_registry;
GRANT SELECT,INSERT ON TABLE crawler.platform_node_join_tokens,crawler.platform_node_check_configs,crawler.platform_mirror_revisions,crawler.platform_npm_package_revisions
    TO crawler_management;
