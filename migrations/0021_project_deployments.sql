-- Forward-only S5 operator-issued, time-bounded Worker deployment grants.
-- A receipt records a Worker-reported digest/manifest acknowledgement only;
-- it is neither an execution receipt nor proof of task completion.
-- revision19 introduced this trigger helper after the original blanket revoke.
-- Close its default PUBLIC EXECUTE grant forward-only, without rewriting 0019.
REVOKE ALL ON FUNCTION crawler.guard_management_append_only() FROM PUBLIC;

CREATE TABLE crawler.project_deployment_grants (
    grant_id uuid PRIMARY KEY,
    worker_id text NOT NULL REFERENCES crawler.workers(worker_id),
    project_id text NOT NULL,
    archive_sha256 text NOT NULL,
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    FOREIGN KEY(project_id,archive_sha256)
        REFERENCES crawler.project_versions(project_id,archive_sha256),
    UNIQUE(actor_id,idempotency_key_sha256),
    UNIQUE(grant_id,worker_id,archive_sha256),
    CHECK(expires_at > created_at AND expires_at <= created_at + interval '24 hours')
);

CREATE TABLE crawler.project_deployment_revocations (
    grant_id uuid PRIMARY KEY REFERENCES crawler.project_deployment_grants(grant_id),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    revoked_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE crawler.project_deployment_receipts (
    grant_id uuid PRIMARY KEY,
    worker_id text NOT NULL,
    archive_sha256 text NOT NULL CHECK(archive_sha256 ~ '^[0-9a-f]{64}$'),
    certificate_sha256 text NOT NULL,
    manifest_sha256 text NOT NULL CHECK(manifest_sha256 ~ '^[0-9a-f]{64}$'),
    reported_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY(grant_id,worker_id,archive_sha256)
        REFERENCES crawler.project_deployment_grants(grant_id,worker_id,archive_sha256),
    FOREIGN KEY(worker_id,certificate_sha256)
        REFERENCES crawler.worker_certificates(worker_id,certificate_sha256)
);

CREATE TRIGGER guard_project_deployment_grants BEFORE UPDATE OR DELETE ON crawler.project_deployment_grants
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_project_deployment_revocations BEFORE UPDATE OR DELETE ON crawler.project_deployment_revocations
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_project_deployment_receipts BEFORE UPDATE OR DELETE ON crawler.project_deployment_receipts
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();

REVOKE ALL ON TABLE crawler.project_deployment_grants,
    crawler.project_deployment_revocations,crawler.project_deployment_receipts
    FROM PUBLIC,crawler_migrator,crawler_gateway,crawler_relay,crawler_registry;
GRANT SELECT,INSERT ON TABLE crawler.project_deployment_grants,
    crawler.project_deployment_revocations,crawler.project_deployment_receipts TO crawler_management;
GRANT SELECT(certificate_sha256,worker_id,not_before,not_after,revoked_at)
    ON crawler.worker_certificates TO crawler_management;
