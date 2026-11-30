-- Forward-only TaskStarted state transition and replay identity.
-- 0001-0006 stay byte-frozen. Gateway receives only this fixed SECURITY DEFINER
-- write shape; it never receives arbitrary run/attempt UPDATE privileges.

ALTER TABLE crawler.run_attempts
    ADD COLUMN started_message_id uuid;

ALTER TABLE crawler.run_attempts
    ADD CONSTRAINT attempt_started_message_unique UNIQUE (started_message_id),
    ADD CONSTRAINT attempt_started_message_shape CHECK
        (started_message_id IS NULL OR state <> 'LEASED');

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
        'action IN (''worker.identity.accepted'',''worker.identity.rejected'',''worker.registry.created'',''worker.registry.certificate_added'',''worker.registry.certificate_revoked'',''worker.registry.enabled'',''worker.registry.disabled'',''worker.hello.accepted'',''worker.identity.snapshot_refreshed'',''dispatch.outbox.admitted'',''dispatch.outbox.replayed'',''dispatch.outbox.rejected'',''dispatch.task.started'',''dispatch.terminal.committed'')');
    EXECUTE format('ALTER TABLE crawler.audit_events DROP CONSTRAINT %I', outcome_name);
    EXECUTE format('ALTER TABLE crawler.audit_events ADD CONSTRAINT %I CHECK (%s)', outcome_name,
        '(action IN (''worker.identity.accepted'',''worker.registry.created'',''worker.registry.certificate_added'',''worker.registry.certificate_revoked'',''worker.registry.enabled'',''worker.registry.disabled'',''worker.hello.accepted'',''worker.identity.snapshot_refreshed'') AND outcome=''accepted'') OR (action IN (''worker.identity.rejected'',''dispatch.outbox.rejected'') AND outcome=''rejected'') OR (action IN (''dispatch.outbox.admitted'',''dispatch.task.started'',''dispatch.terminal.committed'') AND outcome=''accepted'') OR (action=''dispatch.outbox.replayed'' AND outcome=''duplicate'')');
    EXECUTE format('ALTER TABLE crawler.audit_events DROP CONSTRAINT %I', shape_name);
    EXECUTE format('ALTER TABLE crawler.audit_events ADD CONSTRAINT %I CHECK (%s)', shape_name,
        '(action LIKE ''worker.registry.%'' AND actor_kind=''operator'' AND worker_id IS NOT NULL) OR (action IN (''worker.identity.accepted'',''worker.hello.accepted'') AND actor_kind=''worker'' AND worker_id IS NOT NULL) OR (action=''worker.identity.snapshot_refreshed'' AND actor_kind=''system'') OR (action=''worker.identity.rejected'' AND outcome=''rejected'') OR (action IN (''dispatch.outbox.admitted'',''dispatch.task.started'',''dispatch.terminal.committed'') AND actor_kind=''worker'' AND worker_id IS NOT NULL AND run_id IS NOT NULL AND attempt_id IS NOT NULL AND dispatch_id IS NOT NULL AND fencing_generation IS NOT NULL AND payload_sha256 IS NOT NULL) OR (action=''dispatch.outbox.replayed'' AND actor_kind=''worker'' AND worker_id IS NOT NULL AND dispatch_id IS NOT NULL) OR (action=''dispatch.outbox.rejected'' AND outcome=''rejected'')');
    EXECUTE format('ALTER TABLE crawler.audit_events DROP CONSTRAINT %I', cert_name);
    EXECUTE format('ALTER TABLE crawler.audit_events ADD CONSTRAINT %I CHECK (%s)', cert_name,
        'action NOT IN (''worker.registry.created'',''worker.registry.certificate_added'',''worker.registry.certificate_revoked'',''worker.hello.accepted'',''dispatch.task.started'',''dispatch.terminal.committed'') OR certificate_sha256 IS NOT NULL');
END $$;

CREATE FUNCTION crawler.commit_task_started(p_dispatch uuid, p_message uuid)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog,crawler AS $$
DECLARE
    v_run uuid;
    v_attempt uuid;
    v_generation bigint;
    v_run_state text;
    v_attempt_state text;
    v_accepted timestamptz;
    v_started_message uuid;
BEGIN
    IF p_dispatch IS NULL OR p_message IS NULL THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='started identity missing';
    END IF;
    PERFORM crawler.lock_dispatch_assignment(p_dispatch);
    SELECT o.run_id,o.attempt_id,o.fencing_generation,r.state,a.state,a.accepted_at,a.started_message_id
      INTO v_run,v_attempt,v_generation,v_run_state,v_attempt_state,v_accepted,v_started_message
    FROM crawler.outbox_messages o
    JOIN crawler.run_attempts a ON a.attempt_id=o.attempt_id AND a.run_id=o.run_id
    JOIN crawler.runs r ON r.run_id=o.run_id
    WHERE o.dispatch_id=p_dispatch;
    IF NOT FOUND THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='started assignment missing';
    END IF;
    IF v_started_message IS NOT NULL THEN
        IF v_started_message = p_message THEN RETURN; END IF;
        RAISE EXCEPTION USING ERRCODE='23505', MESSAGE='started message conflict';
    END IF;
    IF v_run_state <> 'LEASED' OR v_attempt_state <> 'LEASED' OR v_accepted IS NULL
       OR v_attempt_state IS DISTINCT FROM 'LEASED' THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='started state rejected';
    END IF;
    UPDATE crawler.run_attempts SET state='RUNNING',started_at=clock_timestamp(),started_message_id=p_message
    WHERE attempt_id=v_attempt AND run_id=v_run AND fencing_generation=v_generation
      AND state='LEASED' AND accepted_at IS NOT NULL AND started_at IS NULL
      AND lease_expires_at>clock_timestamp();
    IF NOT FOUND THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='started attempt write rejected';
    END IF;
    UPDATE crawler.runs SET state='RUNNING'
    WHERE run_id=v_run AND active_attempt_id=v_attempt AND fencing_generation=v_generation AND state='LEASED';
    IF NOT FOUND THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='started run write rejected';
    END IF;
END $$;

REVOKE ALL ON FUNCTION crawler.commit_task_started(uuid,uuid) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION crawler.commit_task_started(uuid,uuid) TO crawler_gateway;
