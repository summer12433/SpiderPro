-- Forward-only cancellation intent and lease renewal control functions.
-- 0001-0009 stay byte-frozen. No LOGIN, secret, or arbitrary state UPDATE is
-- granted to Gateway; all writes use fixed SECURITY DEFINER functions.

ALTER TABLE crawler.runs
    ADD COLUMN cancel_reason_code text,
    ADD CONSTRAINT run_cancel_reason_shape CHECK
        (cancel_reason_code IS NULL OR (cancel_requested_at IS NOT NULL AND cancel_reason_code ~ '^[A-Z0-9_]{1,64}$'));

CREATE FUNCTION crawler.guard_cancel_intent() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog, crawler AS $$
BEGIN
    IF OLD.cancel_requested_at IS NOT NULL AND
       (NEW.cancel_requested_at IS DISTINCT FROM OLD.cancel_requested_at OR
        NEW.cancel_reason_code IS DISTINCT FROM OLD.cancel_reason_code) THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='cancel intent is immutable';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_cancel_intent BEFORE UPDATE ON crawler.runs
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_cancel_intent();
REVOKE ALL ON FUNCTION crawler.guard_cancel_intent() FROM PUBLIC;

DO $$
DECLARE
    action_name text;
    outcome_name text;
    shape_name text;
    cert_name text;
BEGIN
    SELECT c.conname INTO action_name FROM pg_constraint c JOIN pg_class t ON t.oid=c.conrelid JOIN pg_namespace n ON n.oid=t.relnamespace
    WHERE n.nspname='crawler' AND t.relname='audit_events' AND c.contype='c'
      AND pg_get_constraintdef(c.oid) LIKE '%worker.registry.disabled%' AND pg_get_constraintdef(c.oid) NOT LIKE '%outcome%' AND pg_get_constraintdef(c.oid) NOT LIKE '%certificate_sha256%';
    SELECT c.conname INTO outcome_name FROM pg_constraint c JOIN pg_class t ON t.oid=c.conrelid JOIN pg_namespace n ON n.oid=t.relnamespace
    WHERE n.nspname='crawler' AND t.relname='audit_events' AND c.contype='c'
      AND pg_get_constraintdef(c.oid) LIKE '%dispatch.outbox.replayed%' AND pg_get_constraintdef(c.oid) LIKE '%outcome%' AND pg_get_constraintdef(c.oid) NOT LIKE '%actor_kind%';
    SELECT c.conname INTO shape_name FROM pg_constraint c JOIN pg_class t ON t.oid=c.conrelid JOIN pg_namespace n ON n.oid=t.relnamespace
    WHERE n.nspname='crawler' AND t.relname='audit_events' AND c.contype='c'
      AND pg_get_constraintdef(c.oid) LIKE '%actor_kind%' AND pg_get_constraintdef(c.oid) LIKE '%dispatch.outbox.admitted%';
    SELECT c.conname INTO cert_name FROM pg_constraint c JOIN pg_class t ON t.oid=c.conrelid JOIN pg_namespace n ON n.oid=t.relnamespace
    WHERE n.nspname='crawler' AND t.relname='audit_events' AND c.contype='c'
      AND pg_get_constraintdef(c.oid) LIKE '%certificate_sha256 IS NOT NULL%';
    IF action_name IS NULL OR outcome_name IS NULL OR shape_name IS NULL OR cert_name IS NULL THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='audit check identity is ambiguous';
    END IF;
    EXECUTE format('ALTER TABLE crawler.audit_events DROP CONSTRAINT %I', action_name);
    EXECUTE format('ALTER TABLE crawler.audit_events ADD CONSTRAINT %I CHECK (%s)', action_name,
        'action IN (''worker.identity.accepted'',''worker.identity.rejected'',''worker.registry.created'',''worker.registry.certificate_added'',''worker.registry.certificate_revoked'',''worker.registry.enabled'',''worker.registry.disabled'',''worker.hello.accepted'',''worker.identity.snapshot_refreshed'',''dispatch.outbox.admitted'',''dispatch.outbox.replayed'',''dispatch.outbox.rejected'',''dispatch.task.started'',''dispatch.terminal.committed'',''dispatch.cancel.requested'',''dispatch.lease.renewed'')');
    EXECUTE format('ALTER TABLE crawler.audit_events DROP CONSTRAINT %I', outcome_name);
    EXECUTE format('ALTER TABLE crawler.audit_events ADD CONSTRAINT %I CHECK (%s)', outcome_name,
        '(action IN (''worker.identity.accepted'',''worker.registry.created'',''worker.registry.certificate_added'',''worker.registry.certificate_revoked'',''worker.registry.enabled'',''worker.registry.disabled'',''worker.hello.accepted'',''worker.identity.snapshot_refreshed'') AND outcome=''accepted'') OR (action IN (''worker.identity.rejected'',''dispatch.outbox.rejected'') AND outcome=''rejected'') OR (action IN (''dispatch.outbox.admitted'',''dispatch.task.started'',''dispatch.terminal.committed'',''dispatch.cancel.requested'',''dispatch.lease.renewed'') AND outcome=''accepted'') OR (action=''dispatch.outbox.replayed'' AND outcome=''duplicate'')');
    EXECUTE format('ALTER TABLE crawler.audit_events DROP CONSTRAINT %I', shape_name);
    EXECUTE format('ALTER TABLE crawler.audit_events ADD CONSTRAINT %I CHECK (%s)', shape_name,
        '(action LIKE ''worker.registry.%'' AND actor_kind=''operator'' AND worker_id IS NOT NULL) OR (action IN (''worker.identity.accepted'',''worker.hello.accepted'') AND actor_kind=''worker'' AND worker_id IS NOT NULL) OR (action=''worker.identity.snapshot_refreshed'' AND actor_kind=''system'') OR (action=''worker.identity.rejected'' AND outcome=''rejected'') OR (action IN (''dispatch.outbox.admitted'',''dispatch.task.started'',''dispatch.terminal.committed'',''dispatch.cancel.requested'',''dispatch.lease.renewed'') AND actor_kind=''worker'' AND worker_id IS NOT NULL AND run_id IS NOT NULL AND attempt_id IS NOT NULL AND dispatch_id IS NOT NULL AND fencing_generation IS NOT NULL AND payload_sha256 IS NOT NULL) OR (action=''dispatch.outbox.replayed'' AND actor_kind=''worker'' AND worker_id IS NOT NULL AND dispatch_id IS NOT NULL) OR (action=''dispatch.outbox.rejected'' AND outcome=''rejected'')');
    EXECUTE format('ALTER TABLE crawler.audit_events DROP CONSTRAINT %I', cert_name);
    EXECUTE format('ALTER TABLE crawler.audit_events ADD CONSTRAINT %I CHECK (%s)', cert_name,
        'action NOT IN (''worker.registry.created'',''worker.registry.certificate_added'',''worker.registry.certificate_revoked'',''worker.hello.accepted'',''dispatch.task.started'',''dispatch.terminal.committed'',''dispatch.cancel.requested'',''dispatch.lease.renewed'') OR certificate_sha256 IS NOT NULL');
END $$;

CREATE FUNCTION crawler.request_cancel(p_dispatch uuid, p_reason text)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog,crawler AS $$
DECLARE v_run uuid; v_attempt uuid; v_generation bigint; v_state text; v_active uuid;
BEGIN
    IF p_dispatch IS NULL OR p_reason IS NULL OR p_reason !~ '^[A-Z0-9_]{1,64}$' THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='cancel request invalid';
    END IF;
    PERFORM crawler.lock_dispatch_assignment(p_dispatch);
    SELECT o.run_id,o.attempt_id,o.fencing_generation,r.state,r.active_attempt_id
      INTO v_run,v_attempt,v_generation,v_state,v_active
    FROM crawler.outbox_messages o JOIN crawler.runs r ON r.run_id=o.run_id
    WHERE o.dispatch_id=p_dispatch;
    IF NOT FOUND OR v_active IS DISTINCT FROM v_attempt OR v_state NOT IN ('LEASED','RUNNING') THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='cancel assignment stale';
    END IF;
    UPDATE crawler.runs SET cancel_requested_at=clock_timestamp(),cancel_reason_code=p_reason
    WHERE run_id=v_run AND active_attempt_id=v_attempt AND fencing_generation=v_generation
      AND state IN ('LEASED','RUNNING') AND cancel_requested_at IS NULL;
    RETURN true;
END $$;

CREATE FUNCTION crawler.renew_lease(p_dispatch uuid, p_worker text, p_token_sha256 text, p_generation bigint, p_seconds integer)
RETURNS timestamptz LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog,crawler AS $$
DECLARE v_expires timestamptz;
BEGIN
    IF p_dispatch IS NULL OR p_worker IS NULL OR p_token_sha256 IS NULL OR p_generation < 1 OR p_seconds NOT BETWEEN 1 AND 3600 THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='lease renewal invalid';
    END IF;
    PERFORM crawler.lock_dispatch_assignment(p_dispatch);
    UPDATE crawler.run_attempts a SET lease_expires_at=GREATEST(a.lease_expires_at, clock_timestamp()+make_interval(secs=>p_seconds))
    FROM crawler.runs r
    WHERE a.dispatch_id=p_dispatch AND a.worker_id=p_worker AND a.fencing_generation=p_generation
      AND a.lease_token_sha256=p_token_sha256 AND a.state IN ('LEASED','RUNNING')
      AND r.active_attempt_id=a.attempt_id AND r.fencing_generation=a.fencing_generation
      AND r.state IN ('LEASED','RUNNING') AND r.cancel_requested_at IS NULL
      AND a.lease_expires_at>clock_timestamp()
    RETURNING a.lease_expires_at INTO v_expires;
    IF NOT FOUND THEN RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='lease renewal rejected'; END IF;
    RETURN v_expires;
END $$;

REVOKE ALL ON FUNCTION crawler.request_cancel(uuid,text), crawler.renew_lease(uuid,text,text,bigint,integer) FROM PUBLIC, crawler_migrator, crawler_gateway, crawler_relay, crawler_registry;
GRANT EXECUTE ON FUNCTION crawler.request_cancel(uuid,text), crawler.renew_lease(uuid,text,text,bigint,integer) TO crawler_gateway;
