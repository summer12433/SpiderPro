-- Forward-only S2 Hello admission audit and identity snapshot read helper.
-- 0001/0002/0003 bytes stay unchanged. No secrets, tokens, or private keys.

CREATE TABLE crawler.worker_sessions (
    connection_id uuid PRIMARY KEY,
    worker_id text NOT NULL,
    trust_domain text NOT NULL CHECK (length(trust_domain) BETWEEN 1 AND 253),
    certificate_sha256 text NOT NULL CHECK (certificate_sha256 ~ '^[0-9a-f]{64}$'),
    protocol_version text NOT NULL CHECK (protocol_version = 'crawler.gateway.v1'),
    snapshot_observed_at timestamptz NOT NULL CHECK (isfinite(snapshot_observed_at)),
    hello_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK (isfinite(hello_at)),
    FOREIGN KEY (worker_id, certificate_sha256)
        REFERENCES crawler.worker_certificates(worker_id, certificate_sha256)
);

CREATE TRIGGER guard_worker_sessions BEFORE UPDATE OR DELETE ON crawler.worker_sessions
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_append_only();

DO $$
DECLARE
    action_name text;
    outcome_name text;
    shape_name text;
    cert_name text;
BEGIN
    SELECT c.conname INTO action_name
    FROM pg_constraint c
    JOIN pg_class t ON t.oid=c.conrelid
    JOIN pg_namespace n ON n.oid=t.relnamespace
    WHERE n.nspname='crawler' AND t.relname='audit_events' AND c.contype='c'
      AND pg_get_constraintdef(c.oid) LIKE '%worker.registry.disabled%'
      AND pg_get_constraintdef(c.oid) NOT LIKE '%outcome%'
      AND pg_get_constraintdef(c.oid) NOT LIKE '%certificate_sha256%';
    SELECT c.conname INTO outcome_name
    FROM pg_constraint c
    JOIN pg_class t ON t.oid=c.conrelid
    JOIN pg_namespace n ON n.oid=t.relnamespace
    WHERE n.nspname='crawler' AND t.relname='audit_events' AND c.contype='c'
      AND pg_get_constraintdef(c.oid) LIKE '%dispatch.outbox.replayed%'
      AND pg_get_constraintdef(c.oid) LIKE '%outcome%'
      AND pg_get_constraintdef(c.oid) NOT LIKE '%actor_kind%';
    SELECT c.conname INTO shape_name
    FROM pg_constraint c
    JOIN pg_class t ON t.oid=c.conrelid
    JOIN pg_namespace n ON n.oid=t.relnamespace
    WHERE n.nspname='crawler' AND t.relname='audit_events' AND c.contype='c'
      AND pg_get_constraintdef(c.oid) LIKE '%actor_kind%'
      AND pg_get_constraintdef(c.oid) LIKE '%dispatch.outbox.admitted%';
    SELECT c.conname INTO cert_name
    FROM pg_constraint c
    JOIN pg_class t ON t.oid=c.conrelid
    JOIN pg_namespace n ON n.oid=t.relnamespace
    WHERE n.nspname='crawler' AND t.relname='audit_events' AND c.contype='c'
      AND pg_get_constraintdef(c.oid) LIKE '%certificate_sha256 IS NOT NULL%';
    IF action_name IS NULL OR outcome_name IS NULL OR shape_name IS NULL OR cert_name IS NULL
       OR action_name=outcome_name OR action_name=shape_name OR action_name=cert_name
       OR outcome_name=shape_name OR outcome_name=cert_name OR shape_name=cert_name THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='audit check identity is ambiguous';
    END IF;
    EXECUTE format('ALTER TABLE crawler.audit_events DROP CONSTRAINT %I', action_name);
    EXECUTE format('ALTER TABLE crawler.audit_events ADD CONSTRAINT %I CHECK (%s)', action_name,
        'action IN (''worker.identity.accepted'',''worker.identity.rejected'',''worker.registry.created'',''worker.registry.certificate_added'',''worker.registry.certificate_revoked'',''worker.registry.enabled'',''worker.registry.disabled'',''worker.hello.accepted'',''worker.identity.snapshot_refreshed'',''dispatch.outbox.admitted'',''dispatch.outbox.replayed'',''dispatch.outbox.rejected'')');
    EXECUTE format('ALTER TABLE crawler.audit_events DROP CONSTRAINT %I', outcome_name);
    EXECUTE format('ALTER TABLE crawler.audit_events ADD CONSTRAINT %I CHECK (%s)', outcome_name,
        '(action IN (''worker.identity.accepted'',''worker.registry.created'',''worker.registry.certificate_added'',''worker.registry.certificate_revoked'',''worker.registry.enabled'',''worker.registry.disabled'',''worker.hello.accepted'',''worker.identity.snapshot_refreshed'') AND outcome=''accepted'') OR (action IN (''worker.identity.rejected'',''dispatch.outbox.rejected'') AND outcome=''rejected'') OR (action=''dispatch.outbox.admitted'' AND outcome=''accepted'') OR (action=''dispatch.outbox.replayed'' AND outcome=''duplicate'')');
    EXECUTE format('ALTER TABLE crawler.audit_events DROP CONSTRAINT %I', shape_name);
    EXECUTE format('ALTER TABLE crawler.audit_events ADD CONSTRAINT %I CHECK (%s)', shape_name,
        '(action LIKE ''worker.registry.%'' AND actor_kind=''operator'' AND worker_id IS NOT NULL) OR (action IN (''worker.identity.accepted'',''worker.hello.accepted'') AND actor_kind=''worker'' AND worker_id IS NOT NULL) OR (action=''worker.identity.snapshot_refreshed'' AND actor_kind=''system'') OR (action=''worker.identity.rejected'' AND outcome=''rejected'') OR (action=''dispatch.outbox.admitted'' AND actor_kind=''worker'' AND worker_id IS NOT NULL AND run_id IS NOT NULL AND attempt_id IS NOT NULL AND dispatch_id IS NOT NULL AND fencing_generation IS NOT NULL AND payload_sha256 IS NOT NULL) OR (action=''dispatch.outbox.replayed'' AND actor_kind=''worker'' AND worker_id IS NOT NULL AND dispatch_id IS NOT NULL) OR (action=''dispatch.outbox.rejected'' AND outcome=''rejected'')');
    EXECUTE format('ALTER TABLE crawler.audit_events DROP CONSTRAINT %I', cert_name);
    EXECUTE format('ALTER TABLE crawler.audit_events ADD CONSTRAINT %I CHECK (%s)', cert_name,
        'action NOT IN (''worker.registry.created'',''worker.registry.certificate_added'',''worker.registry.certificate_revoked'',''worker.hello.accepted'') OR certificate_sha256 IS NOT NULL');
END $$;

CREATE FUNCTION crawler.load_active_fingerprints(p_trust_domain text)
RETURNS TABLE(worker_id text, certificate_sha256 text)
LANGUAGE sql VOLATILE
SET search_path = pg_catalog, crawler AS $$
    SELECT w.worker_id, c.certificate_sha256
    FROM crawler.workers w
    JOIN crawler.worker_certificates c USING (worker_id)
    WHERE w.trust_domain = p_trust_domain
      AND w.status = 'ACTIVE'
      AND c.revoked_at IS NULL
      AND c.not_before <= clock_timestamp()
      AND c.not_after > clock_timestamp()
    ORDER BY w.worker_id, c.certificate_sha256;
$$;

