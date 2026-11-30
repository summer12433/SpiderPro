-- Forward-only terminal resolution audit and least-privilege writes.
-- 0001-0005 stay byte-frozen. No new resolution table, role, LOGIN, or secret.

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
        'action IN (''worker.identity.accepted'',''worker.identity.rejected'',''worker.registry.created'',''worker.registry.certificate_added'',''worker.registry.certificate_revoked'',''worker.registry.enabled'',''worker.registry.disabled'',''worker.hello.accepted'',''worker.identity.snapshot_refreshed'',''dispatch.outbox.admitted'',''dispatch.outbox.replayed'',''dispatch.outbox.rejected'',''dispatch.terminal.committed'')');
    EXECUTE format('ALTER TABLE crawler.audit_events DROP CONSTRAINT %I', outcome_name);
    EXECUTE format('ALTER TABLE crawler.audit_events ADD CONSTRAINT %I CHECK (%s)', outcome_name,
        '(action IN (''worker.identity.accepted'',''worker.registry.created'',''worker.registry.certificate_added'',''worker.registry.certificate_revoked'',''worker.registry.enabled'',''worker.registry.disabled'',''worker.hello.accepted'',''worker.identity.snapshot_refreshed'') AND outcome=''accepted'') OR (action IN (''worker.identity.rejected'',''dispatch.outbox.rejected'') AND outcome=''rejected'') OR (action IN (''dispatch.outbox.admitted'',''dispatch.terminal.committed'') AND outcome=''accepted'') OR (action=''dispatch.outbox.replayed'' AND outcome=''duplicate'')');
    EXECUTE format('ALTER TABLE crawler.audit_events DROP CONSTRAINT %I', shape_name);
    EXECUTE format('ALTER TABLE crawler.audit_events ADD CONSTRAINT %I CHECK (%s)', shape_name,
        '(action LIKE ''worker.registry.%'' AND actor_kind=''operator'' AND worker_id IS NOT NULL) OR (action IN (''worker.identity.accepted'',''worker.hello.accepted'') AND actor_kind=''worker'' AND worker_id IS NOT NULL) OR (action=''worker.identity.snapshot_refreshed'' AND actor_kind=''system'') OR (action=''worker.identity.rejected'' AND outcome=''rejected'') OR (action IN (''dispatch.outbox.admitted'',''dispatch.terminal.committed'') AND actor_kind=''worker'' AND worker_id IS NOT NULL AND run_id IS NOT NULL AND attempt_id IS NOT NULL AND dispatch_id IS NOT NULL AND fencing_generation IS NOT NULL AND payload_sha256 IS NOT NULL) OR (action=''dispatch.outbox.replayed'' AND actor_kind=''worker'' AND worker_id IS NOT NULL AND dispatch_id IS NOT NULL) OR (action=''dispatch.outbox.rejected'' AND outcome=''rejected'')');
    EXECUTE format('ALTER TABLE crawler.audit_events DROP CONSTRAINT %I', cert_name);
    EXECUTE format('ALTER TABLE crawler.audit_events ADD CONSTRAINT %I CHECK (%s)', cert_name,
        'action NOT IN (''worker.registry.created'',''worker.registry.certificate_added'',''worker.registry.certificate_revoked'',''worker.hello.accepted'',''dispatch.terminal.committed'') OR certificate_sha256 IS NOT NULL');
END $$;

-- Row triggers require table UPDATE. Keep that authority inside one fixed
-- SECURITY DEFINER shape instead of granting Gateway arbitrary state writes.
CREATE FUNCTION crawler.commit_terminal_resolution(
    p_dispatch uuid, p_message uuid, p_status text, p_exit_code bigint, p_failure text, p_commit uuid)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog,crawler AS $$
DECLARE
    v_run uuid;
    v_attempt uuid;
    v_generation bigint;
    v_started timestamptz;
    v_attempt_state text;
BEGIN
    IF p_status NOT IN ('SUCCEEDED','FAILED','CANCELLED','TIMED_OUT','LOST') THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='terminal status invalid';
    END IF;
    SELECT o.run_id,o.attempt_id,o.fencing_generation,a.started_at,a.state
      INTO v_run,v_attempt,v_generation,v_started,v_attempt_state
    FROM crawler.outbox_messages o
    JOIN crawler.run_attempts a ON a.attempt_id=o.attempt_id AND a.run_id=o.run_id
    WHERE o.dispatch_id=p_dispatch;
    IF NOT FOUND THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='terminal assignment missing';
    END IF;
    IF p_status='SUCCEEDED' THEN
        UPDATE crawler.run_attempts SET state='SUCCEEDED',finished_at=clock_timestamp(),
            terminal_message_id=p_message,exit_code=0
        WHERE attempt_id=v_attempt AND state='RUNNING' AND started_at IS NOT NULL
          AND finished_at IS NULL AND accepted_at IS NOT NULL
          AND lease_expires_at>clock_timestamp();
    ELSE
        UPDATE crawler.run_attempts SET state=p_status,finished_at=clock_timestamp(),
            terminal_message_id=p_message,exit_code=p_exit_code,failure_kind=p_failure
        WHERE attempt_id=v_attempt AND state IN ('LEASED','RUNNING') AND finished_at IS NULL
          AND accepted_at IS NOT NULL AND (p_status='LOST' OR lease_expires_at>clock_timestamp());
    END IF;
    IF NOT FOUND THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='terminal attempt write rejected';
    END IF;
    UPDATE crawler.runs SET state=p_status,finished_at=clock_timestamp()
    WHERE run_id=v_run AND active_attempt_id=v_attempt AND fencing_generation=v_generation
      AND state IN ('LEASED','RUNNING');
    IF NOT FOUND THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='terminal run write rejected';
    END IF;
    INSERT INTO crawler.dispatch_resolutions(dispatch_id,run_id,attempt_id,fencing_generation,
        commit_id,outcome,terminal_status)
    VALUES(p_dispatch,v_run,v_attempt,v_generation,p_commit,'terminal',p_status);
END $$;

REVOKE ALL ON FUNCTION crawler.commit_terminal_resolution(uuid,uuid,text,bigint,text,uuid) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION crawler.commit_terminal_resolution(uuid,uuid,text,bigint,text,uuid) TO crawler_gateway;
