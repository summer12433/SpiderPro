-- Forward-only S9 TaskPyro session logout revocation ledger and global environment variables ledger.
CREATE TABLE crawler.platform_session_revocations (
    revocation_id uuid PRIMARY KEY,
    token_sha256 text NOT NULL UNIQUE CHECK(token_sha256 ~ '^[0-9a-f]{64}$'),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    revoked_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE crawler.platform_env_var_revisions (
    revision_id uuid PRIMARY KEY,
    var_name text NOT NULL CHECK(var_name ~ '^[A-Z][A-Z0-9_]{0,63}$'),
    var_value text NOT NULL CHECK(length(var_value) <= 2048),
    is_secret boolean NOT NULL DEFAULT false,
    description text NOT NULL DEFAULT '' CHECK(length(description) <= 256),
    action text NOT NULL CHECK(action IN ('UPSERT','DELETE')),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);
CREATE INDEX idx_platform_env_var_revisions_lookup
    ON crawler.platform_env_var_revisions(var_name, recorded_at DESC, revision_id DESC);

CREATE TRIGGER guard_platform_session_revocations BEFORE UPDATE OR DELETE ON crawler.platform_session_revocations
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_platform_env_var_revisions BEFORE UPDATE OR DELETE ON crawler.platform_env_var_revisions
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();

REVOKE ALL ON TABLE crawler.platform_session_revocations,crawler.platform_env_var_revisions
    FROM PUBLIC,crawler_migrator,crawler_gateway,crawler_relay,crawler_registry;
GRANT SELECT,INSERT ON TABLE crawler.platform_session_revocations,crawler.platform_env_var_revisions
    TO crawler_management;
