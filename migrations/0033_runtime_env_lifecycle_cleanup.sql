-- Forward-only S5 ephemeral Miniconda/virtualenv execution and mandatory post-verification cleanup ledger.
CREATE TABLE crawler.runtime_env_lifecycle_runs (
    lifecycle_id uuid PRIMARY KEY,
    option_id uuid NOT NULL REFERENCES crawler.runtime_install_options(option_id),
    worker_id text NOT NULL REFERENCES crawler.workers(worker_id),
    os text NOT NULL CHECK(os IN ('linux','windows')),
    action_kind text NOT NULL CHECK(action_kind IN ('CREATE_VERIFY','CLEANUP_REMOVE')),
    env_name text NOT NULL CHECK(env_name ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$'),
    target_env_path text NOT NULL CHECK(length(target_env_path) BETWEEN 1 AND 256),
    template_id text NOT NULL CHECK(template_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    run_id uuid NOT NULL REFERENCES crawler.runs(run_id),
    attempt_id uuid NOT NULL,
    dispatch_id uuid NOT NULL REFERENCES crawler.dispatch_admissions(dispatch_id),
    fencing_generation bigint NOT NULL CHECK(fencing_generation > 0),
    cleanup_required boolean NOT NULL DEFAULT true,
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    executed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256),
    FOREIGN KEY(run_id,attempt_id,fencing_generation)
        REFERENCES crawler.run_attempts(run_id,attempt_id,fencing_generation)
);

CREATE TRIGGER guard_runtime_env_lifecycle_runs BEFORE UPDATE OR DELETE ON crawler.runtime_env_lifecycle_runs
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();

REVOKE ALL ON TABLE crawler.runtime_env_lifecycle_runs
    FROM PUBLIC,crawler_migrator,crawler_gateway,crawler_relay,crawler_registry;
GRANT SELECT,INSERT ON TABLE crawler.runtime_env_lifecycle_runs TO crawler_management;
