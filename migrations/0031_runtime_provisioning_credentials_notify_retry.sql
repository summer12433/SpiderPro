-- Forward-only S5/S7 Worker remote runtime provisioning ledger, SHA-256 credential rotation ledger, and notification exponential-backoff retry queue.
CREATE TABLE crawler.runtime_provision_runs (
    provision_id uuid PRIMARY KEY,
    profile_id text NOT NULL REFERENCES crawler.runtime_profiles(profile_id),
    worker_id text NOT NULL REFERENCES crawler.workers(worker_id),
    provision_kind text NOT NULL CHECK(provision_kind IN ('VENV_SYNC','NPM_CI','DRIVER_VERIFY')),
    lock_spec text NOT NULL CHECK(length(lock_spec) BETWEEN 1 AND 2048),
    spec_sha256 text NOT NULL CHECK(spec_sha256 ~ '^sha256:[0-9a-f]{64}$'),
    template_id text NOT NULL CHECK(template_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    run_id uuid NOT NULL REFERENCES crawler.runs(run_id),
    attempt_id uuid NOT NULL,
    dispatch_id uuid NOT NULL REFERENCES crawler.dispatch_admissions(dispatch_id),
    fencing_generation bigint NOT NULL CHECK(fencing_generation > 0),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    provisioned_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256),
    FOREIGN KEY(run_id,attempt_id,fencing_generation)
        REFERENCES crawler.run_attempts(run_id,attempt_id,fencing_generation)
);

CREATE TABLE crawler.credential_rotations (
    rotation_id uuid PRIMARY KEY,
    subject_actor_id text NOT NULL CHECK(subject_actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    subject_role text NOT NULL CHECK(subject_role IN ('viewer','operator')),
    tenant_scope text NOT NULL DEFAULT 'default' CHECK(tenant_scope = '*' OR tenant_scope ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$'),
    verifier_sha256 text NOT NULL CHECK(verifier_sha256 ~ '^[0-9a-f]{64}$'),
    previous_verifier_sha256 text CHECK(previous_verifier_sha256 IS NULL OR previous_verifier_sha256 ~ '^[0-9a-f]{64}$'),
    expires_at timestamptz NOT NULL,
    note text NOT NULL CHECK(length(note) BETWEEN 1 AND 256),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    rotated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256),
    CHECK(previous_verifier_sha256 IS NULL OR previous_verifier_sha256 <> verifier_sha256)
);

CREATE TABLE crawler.notification_retry_jobs (
    retry_job_id uuid PRIMARY KEY,
    delivery_id uuid NOT NULL REFERENCES crawler.notification_deliveries(delivery_id),
    channel_id text NOT NULL REFERENCES crawler.notification_channels(channel_id),
    attempt_no integer NOT NULL CHECK(attempt_no BETWEEN 1 AND 6),
    backoff_seconds integer NOT NULL CHECK(backoff_seconds BETWEEN 0 AND 86400),
    next_retry_at timestamptz NOT NULL,
    gateway_status text NOT NULL CHECK(gateway_status IN ('QUEUED_BACKOFF','DELIVERED_EXTERNAL_GATEWAY','EXHAUSTED')),
    gateway_receipt text NOT NULL CHECK(length(gateway_receipt) BETWEEN 1 AND 256),
    payload_sha256 text NOT NULL CHECK(payload_sha256 ~ '^[0-9a-f]{64}$'),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    processed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);

CREATE TRIGGER guard_runtime_provision_runs BEFORE UPDATE OR DELETE ON crawler.runtime_provision_runs
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_credential_rotations BEFORE UPDATE OR DELETE ON crawler.credential_rotations
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_notification_retry_jobs BEFORE UPDATE OR DELETE ON crawler.notification_retry_jobs
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();

REVOKE ALL ON TABLE crawler.runtime_provision_runs,crawler.credential_rotations,crawler.notification_retry_jobs
    FROM PUBLIC,crawler_migrator,crawler_gateway,crawler_relay,crawler_registry;
GRANT SELECT,INSERT ON TABLE crawler.runtime_provision_runs,crawler.credential_rotations,crawler.notification_retry_jobs
    TO crawler_management;
