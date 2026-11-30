-- Forward-only S2 identity, TaskAccepted inbox and Outbox relay claim tables.
-- Existing attempts are preserved as pending, unverified registrations.

CREATE TABLE crawler.workers (
    worker_id text PRIMARY KEY CHECK (length(worker_id) > 0),
    trust_domain text NOT NULL CHECK (length(trust_domain) BETWEEN 1 AND 253),
    status text NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING','ACTIVE','DISABLED')),
    created_by text NOT NULL CHECK (length(created_by) BETWEEN 1 AND 128),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK (isfinite(created_at)),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK (isfinite(updated_at))
);

INSERT INTO crawler.workers(worker_id, trust_domain, status, created_by)
SELECT DISTINCT worker_id, 'legacy-unverified.invalid', 'PENDING', 'migration:0002'
FROM crawler.run_attempts
ON CONFLICT (worker_id) DO NOTHING;

ALTER TABLE crawler.run_attempts
    ADD CONSTRAINT attempt_worker_registry_fk
    FOREIGN KEY (worker_id) REFERENCES crawler.workers(worker_id);

CREATE TABLE crawler.worker_certificates (
    certificate_sha256 text PRIMARY KEY CHECK (certificate_sha256 ~ '^[0-9a-f]{64}$'),
    worker_id text NOT NULL REFERENCES crawler.workers(worker_id),
    not_before timestamptz NOT NULL CHECK (isfinite(not_before)),
    not_after timestamptz NOT NULL CHECK (isfinite(not_after)),
    registered_by text NOT NULL CHECK (length(registered_by) BETWEEN 1 AND 128),
    registered_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK (isfinite(registered_at)),
    revoked_at timestamptz,
    CHECK (not_before < not_after),
    CHECK (revoked_at IS NULL OR isfinite(revoked_at)),
    UNIQUE (worker_id, certificate_sha256)
);

CREATE TABLE crawler.audit_events (
    event_id uuid PRIMARY KEY,
    occurred_at timestamptz NOT NULL CHECK (isfinite(occurred_at)),
    actor_kind text NOT NULL CHECK (actor_kind IN ('worker','operator','system')),
    actor_id text NOT NULL CHECK (actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    action text NOT NULL CHECK (action IN (
        'worker.identity.accepted','worker.identity.rejected',
        'worker.registry.created','worker.registry.certificate_added',
        'worker.registry.certificate_revoked','worker.registry.enabled','worker.registry.disabled',
        'dispatch.outbox.admitted','dispatch.outbox.replayed','dispatch.outbox.rejected')),
    outcome text NOT NULL CHECK (outcome IN ('accepted','rejected','duplicate')),
    reason_code text CHECK (reason_code IS NULL OR reason_code ~ '^[A-Z0-9_]{1,64}$'),
    worker_id text CHECK (worker_id IS NULL OR worker_id ~ '^[A-Za-z0-9._-]{1,128}$'),
    run_id uuid,
    attempt_id uuid,
    dispatch_id uuid,
    fencing_generation bigint CHECK (fencing_generation BETWEEN 1 AND 9223372036854775807),
    payload_sha256 text CHECK (payload_sha256 IS NULL OR payload_sha256 ~ '^[0-9a-f]{64}$'),
    certificate_sha256 text CHECK (certificate_sha256 IS NULL OR certificate_sha256 ~ '^[0-9a-f]{64}$'),
    CHECK (
        (action IN ('worker.identity.accepted','worker.registry.created',
                    'worker.registry.certificate_added','worker.registry.certificate_revoked',
                    'worker.registry.enabled','worker.registry.disabled') AND outcome='accepted') OR
        (action IN ('worker.identity.rejected','dispatch.outbox.rejected') AND outcome='rejected') OR
        (action='dispatch.outbox.admitted' AND outcome='accepted') OR
        (action='dispatch.outbox.replayed' AND outcome='duplicate')
    ),
    CHECK (
        (action LIKE 'worker.registry.%' AND actor_kind='operator' AND worker_id IS NOT NULL) OR
        (action='worker.identity.accepted' AND actor_kind='worker' AND worker_id IS NOT NULL) OR
        (action='worker.identity.rejected' AND outcome='rejected') OR
        (action='dispatch.outbox.admitted' AND actor_kind='worker' AND worker_id IS NOT NULL
            AND run_id IS NOT NULL AND attempt_id IS NOT NULL AND dispatch_id IS NOT NULL
            AND fencing_generation IS NOT NULL AND payload_sha256 IS NOT NULL) OR
        (action='dispatch.outbox.replayed' AND actor_kind='worker' AND worker_id IS NOT NULL AND dispatch_id IS NOT NULL) OR
        (action='dispatch.outbox.rejected' AND outcome='rejected')
    ),
    CHECK (action NOT IN ('worker.registry.created','worker.registry.certificate_added',
                          'worker.registry.certificate_revoked') OR certificate_sha256 IS NOT NULL)
);

ALTER TABLE crawler.outbox_messages
    ADD CONSTRAINT outbox_inbox_reference_key
    UNIQUE (dispatch_id, run_id, attempt_id, worker_id, fencing_generation);

CREATE TABLE crawler.dispatch_inbox (
    dispatch_id uuid PRIMARY KEY,
    message_id uuid NOT NULL UNIQUE,
    run_id uuid NOT NULL,
    attempt_id uuid NOT NULL,
    worker_id text NOT NULL,
    fencing_generation bigint NOT NULL CHECK (fencing_generation > 0),
    payload_sha256 text NOT NULL CHECK (payload_sha256 ~ '^[0-9a-f]{64}$'),
    certificate_sha256 text NOT NULL,
    accepted_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK (isfinite(accepted_at)),
    FOREIGN KEY (dispatch_id, run_id, attempt_id, worker_id, fencing_generation)
        REFERENCES crawler.outbox_messages(dispatch_id, run_id, attempt_id, worker_id, fencing_generation),
    FOREIGN KEY (worker_id, certificate_sha256)
        REFERENCES crawler.worker_certificates(worker_id, certificate_sha256)
);

CREATE TABLE crawler.outbox_relay_claims (
    dispatch_id uuid PRIMARY KEY REFERENCES crawler.outbox_messages(dispatch_id),
    claim_id uuid NOT NULL,
    claimed_at timestamptz NOT NULL CHECK (isfinite(claimed_at)),
    lease_expires_at timestamptz NOT NULL CHECK (isfinite(lease_expires_at) AND lease_expires_at > claimed_at)
);
CREATE INDEX outbox_relay_claim_id ON crawler.outbox_relay_claims(claim_id);

CREATE FUNCTION crawler.guard_worker() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog, crawler AS $$
BEGIN
    IF TG_OP = 'UPDATE' AND
       (NEW.worker_id, NEW.trust_domain, NEW.created_by, NEW.created_at)
       IS DISTINCT FROM (OLD.worker_id, OLD.trust_domain, OLD.created_by, OLD.created_at) THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='worker identity is immutable';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_worker BEFORE UPDATE ON crawler.workers
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_worker();

CREATE FUNCTION crawler.guard_worker_certificate() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog, crawler AS $$
BEGIN
    IF (NEW.certificate_sha256, NEW.worker_id, NEW.not_before, NEW.not_after,
        NEW.registered_by, NEW.registered_at)
        IS DISTINCT FROM (OLD.certificate_sha256, OLD.worker_id, OLD.not_before, OLD.not_after,
        OLD.registered_by, OLD.registered_at)
       OR (OLD.revoked_at IS NOT NULL AND NEW.revoked_at IS DISTINCT FROM OLD.revoked_at)
       OR (OLD.revoked_at IS NULL AND NEW.revoked_at IS NULL AND NEW IS DISTINCT FROM OLD) THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='worker certificate identity is immutable';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_worker_certificate BEFORE UPDATE ON crawler.worker_certificates
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_worker_certificate();

CREATE FUNCTION crawler.guard_attempt_worker_registration() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog, crawler AS $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM crawler.workers w
        JOIN crawler.worker_certificates c USING (worker_id)
        WHERE w.worker_id=NEW.worker_id AND w.status='ACTIVE'
          AND c.revoked_at IS NULL AND c.not_before <= clock_timestamp() AND c.not_after > clock_timestamp()
    ) THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='attempt worker is not actively registered';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_attempt_worker_registration BEFORE INSERT ON crawler.run_attempts
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_attempt_worker_registration();

CREATE FUNCTION crawler.guard_append_only() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog AS $$
BEGIN
    RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='append-only record';
END $$;
CREATE TRIGGER guard_audit_events BEFORE UPDATE OR DELETE ON crawler.audit_events
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_append_only();
CREATE TRIGGER guard_dispatch_inbox BEFORE UPDATE OR DELETE ON crawler.dispatch_inbox
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_append_only();

REVOKE ALL ON ALL TABLES IN SCHEMA crawler FROM PUBLIC;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA crawler FROM PUBLIC;
