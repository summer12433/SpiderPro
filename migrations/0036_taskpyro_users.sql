-- Forward-only S9 TaskPyro-aligned user management, page-access RBAC, and hashed session ledger.
-- Purge legacy synthetic ACL policy and credential rotation fixture rows on upgrade.
TRUNCATE TABLE crawler.access_policy_state_events, crawler.access_policies, crawler.credential_rotations;

CREATE TABLE crawler.platform_user_revisions (
    revision_id uuid PRIMARY KEY,
    username text NOT NULL CHECK(username ~ '^[A-Za-z0-9][A-Za-z0-9._@-]{0,63}$'),
    display_name text NOT NULL CHECK(length(display_name) BETWEEN 1 AND 128),
    tp_role text NOT NULL CHECK(tp_role IN ('admin','user','readonly')),
    action text NOT NULL CHECK(action IN ('UPSERT','DELETE')),
    password_salt_hex text NOT NULL CHECK(password_salt_hex ~ '^[0-9a-f]{32}$'),
    password_pbkdf2_sha256 text NOT NULL CHECK(password_pbkdf2_sha256 ~ '^[0-9a-f]{64}$'),
    allowed_paths jsonb NOT NULL CHECK(jsonb_typeof(allowed_paths) = 'array'),
    allowed_projects jsonb NOT NULL DEFAULT '["*"]'::jsonb CHECK(jsonb_typeof(allowed_projects) = 'array'),
    allowed_environments jsonb NOT NULL DEFAULT '["*"]'::jsonb CHECK(jsonb_typeof(allowed_environments) = 'array'),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);
CREATE INDEX idx_platform_user_revisions_lookup
    ON crawler.platform_user_revisions(username, recorded_at DESC, revision_id DESC);

CREATE TABLE crawler.platform_user_sessions (
    session_id uuid PRIMARY KEY,
    username text NOT NULL CHECK(username ~ '^[A-Za-z0-9][A-Za-z0-9._@-]{0,63}$'),
    token_sha256 text NOT NULL UNIQUE CHECK(token_sha256 ~ '^[0-9a-f]{64}$'),
    expires_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX idx_platform_user_sessions_username
    ON crawler.platform_user_sessions(username, expires_at DESC);

CREATE TRIGGER guard_platform_user_revisions BEFORE UPDATE OR DELETE ON crawler.platform_user_revisions
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_platform_user_sessions BEFORE UPDATE OR DELETE ON crawler.platform_user_sessions
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();

REVOKE ALL ON TABLE crawler.platform_user_revisions,crawler.platform_user_sessions
    FROM PUBLIC,crawler_migrator,crawler_gateway,crawler_relay,crawler_registry;
GRANT SELECT,INSERT ON TABLE crawler.platform_user_revisions,crawler.platform_user_sessions
    TO crawler_management;
