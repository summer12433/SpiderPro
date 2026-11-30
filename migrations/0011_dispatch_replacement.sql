-- Forward-only expired-attempt replacement and superseded resolution.
-- 0001-0010 stay byte-frozen. The replacement is one SECURITY DEFINER
-- transaction: old attempt LOST, new lease/outbox/admission, resolution.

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
        'action IN (''worker.identity.accepted'',''worker.identity.rejected'',''worker.registry.created'',''worker.registry.certificate_added'',''worker.registry.certificate_revoked'',''worker.registry.enabled'',''worker.registry.disabled'',''worker.hello.accepted'',''worker.identity.snapshot_refreshed'',''dispatch.outbox.admitted'',''dispatch.outbox.replayed'',''dispatch.outbox.rejected'',''dispatch.task.started'',''dispatch.terminal.committed'',''dispatch.cancel.requested'',''dispatch.lease.renewed'',''dispatch.attempt.superseded'')');
    EXECUTE format('ALTER TABLE crawler.audit_events DROP CONSTRAINT %I', outcome_name);
    EXECUTE format('ALTER TABLE crawler.audit_events ADD CONSTRAINT %I CHECK (%s)', outcome_name,
        '(action IN (''worker.identity.accepted'',''worker.registry.created'',''worker.registry.certificate_added'',''worker.registry.certificate_revoked'',''worker.registry.enabled'',''worker.registry.disabled'',''worker.hello.accepted'',''worker.identity.snapshot_refreshed'') AND outcome=''accepted'') OR (action IN (''worker.identity.rejected'',''dispatch.outbox.rejected'') AND outcome=''rejected'') OR (action IN (''dispatch.outbox.admitted'',''dispatch.task.started'',''dispatch.terminal.committed'',''dispatch.cancel.requested'',''dispatch.lease.renewed'',''dispatch.attempt.superseded'') AND outcome=''accepted'') OR (action=''dispatch.outbox.replayed'' AND outcome=''duplicate'')');
    EXECUTE format('ALTER TABLE crawler.audit_events DROP CONSTRAINT %I', shape_name);
    EXECUTE format('ALTER TABLE crawler.audit_events ADD CONSTRAINT %I CHECK (%s)', shape_name,
        '(action LIKE ''worker.registry.%'' AND actor_kind=''operator'' AND worker_id IS NOT NULL) OR (action IN (''worker.identity.accepted'',''worker.hello.accepted'') AND actor_kind=''worker'' AND worker_id IS NOT NULL) OR (action=''worker.identity.snapshot_refreshed'' AND actor_kind=''system'') OR (action=''worker.identity.rejected'' AND outcome=''rejected'') OR (action IN (''dispatch.outbox.admitted'',''dispatch.task.started'',''dispatch.terminal.committed'',''dispatch.cancel.requested'',''dispatch.lease.renewed'') AND actor_kind=''worker'' AND worker_id IS NOT NULL AND run_id IS NOT NULL AND attempt_id IS NOT NULL AND dispatch_id IS NOT NULL AND fencing_generation IS NOT NULL AND payload_sha256 IS NOT NULL) OR (action=''dispatch.attempt.superseded'' AND actor_kind=''system'' AND worker_id IS NOT NULL AND run_id IS NOT NULL AND attempt_id IS NOT NULL AND dispatch_id IS NOT NULL AND fencing_generation IS NOT NULL AND payload_sha256 IS NOT NULL) OR (action=''dispatch.outbox.replayed'' AND actor_kind=''worker'' AND worker_id IS NOT NULL AND dispatch_id IS NOT NULL) OR (action=''dispatch.outbox.rejected'' AND outcome=''rejected'')');
    EXECUTE format('ALTER TABLE crawler.audit_events DROP CONSTRAINT %I', cert_name);
    EXECUTE format('ALTER TABLE crawler.audit_events ADD CONSTRAINT %I CHECK (%s)', cert_name,
        'action NOT IN (''worker.registry.created'',''worker.registry.certificate_added'',''worker.registry.certificate_revoked'',''worker.hello.accepted'',''dispatch.task.started'',''dispatch.terminal.committed'',''dispatch.cancel.requested'',''dispatch.lease.renewed'') OR certificate_sha256 IS NOT NULL');
END $$;

CREATE FUNCTION crawler.replace_expired_dispatch(
    p_old_dispatch uuid, p_loss_message uuid, p_new_admission uuid,
    p_new_attempt uuid, p_new_dispatch uuid, p_new_message uuid,
    p_worker text, p_idempotency_key text, p_lease_token text,
    p_lease_seconds integer, p_task_payload jsonb, p_commit uuid, p_event uuid
) RETURNS TABLE(out_new_generation bigint, out_new_dispatch uuid)
LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog,crawler AS $$
DECLARE
    v_old_run uuid; v_old_attempt uuid; v_old_worker text; v_old_generation bigint;
    v_old_payload_hash text; v_old_token_hash text; v_run_state text; v_attempt_state text;
    v_active_attempt uuid; v_run_generation bigint; v_old_expires timestamptz;
    v_payload jsonb; v_payload_hash text; v_new_token_hash text; v_commit uuid;
BEGIN
    IF p_old_dispatch IS NULL OR p_loss_message IS NULL OR p_new_admission IS NULL OR p_new_attempt IS NULL OR
       p_new_dispatch IS NULL OR p_new_message IS NULL OR p_worker IS NULL OR p_idempotency_key IS NULL OR
       p_lease_token IS NULL OR p_task_payload IS NULL OR p_commit IS NULL OR p_event IS NULL OR p_lease_seconds NOT BETWEEN 1 AND 3600 THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='replacement input invalid';
    END IF;
    PERFORM crawler.lock_dispatch_assignment(p_old_dispatch);
    SELECT o.run_id,o.attempt_id,o.worker_id,o.fencing_generation,
           encode(sha256(convert_to(o.task_payload::text,'UTF8')),'hex'),o.lease_token_sha256,
           r.state,a.state,r.active_attempt_id,r.fencing_generation,a.lease_expires_at
      INTO v_old_run,v_old_attempt,v_old_worker,v_old_generation,v_old_payload_hash,v_old_token_hash,
           v_run_state,v_attempt_state,v_active_attempt,v_run_generation,v_old_expires
    FROM crawler.outbox_messages o JOIN crawler.run_attempts a ON a.attempt_id=o.attempt_id AND a.run_id=o.run_id
      JOIN crawler.runs r ON r.run_id=o.run_id
    WHERE o.dispatch_id=p_old_dispatch;
    IF NOT FOUND OR v_active_attempt IS DISTINCT FROM v_old_attempt OR v_run_generation <> v_old_generation OR
       v_attempt_state NOT IN ('LEASED','RUNNING') OR v_run_state NOT IN ('LEASED','RUNNING') OR
       v_old_expires > clock_timestamp() THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='replacement requires expired current attempt';
    END IF;
    IF p_worker !~ '^[A-Za-z0-9._-]{1,128}$' OR p_idempotency_key !~ '^[A-Za-z0-9._:@/-]{1,128}$' OR
       length(p_lease_token) NOT BETWEEN 16 AND 256 OR jsonb_typeof(p_task_payload) <> 'object' THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='replacement input invalid';
    END IF;
    v_new_token_hash := encode(sha256(convert_to(p_lease_token,'UTF8')),'hex');
    v_payload := jsonb_set(jsonb_set(jsonb_set(jsonb_set(jsonb_set(jsonb_set(jsonb_set(
        p_task_payload,'{schema}',to_jsonb('crawler.task.v2'::text),true),
        '{run_id}',to_jsonb(v_old_run::text),true),'{attempt_id}',to_jsonb(p_new_attempt::text),true),
        '{dispatch_id}',to_jsonb(p_new_dispatch::text),true),'{message_id}',to_jsonb(p_new_dispatch::text),true),
        '{worker_id}',to_jsonb(p_worker),true),'{fencing_generation}',to_jsonb(v_old_generation+1),true);
    v_payload := jsonb_set(v_payload,'{lease_token}',to_jsonb(p_lease_token),true);
    IF jsonb_typeof(v_payload->'worker_selector')='object' THEN
        v_payload := jsonb_set(v_payload,'{worker_selector,worker_id}',to_jsonb(p_worker),true);
    END IF;
    v_payload_hash := encode(sha256(convert_to(v_payload::text,'UTF8')),'hex');
    UPDATE crawler.run_attempts SET state='LOST',finished_at=clock_timestamp(),terminal_message_id=p_loss_message,failure_kind='WORKER_LOST'
    WHERE attempt_id=v_old_attempt AND run_id=v_old_run AND state IN ('LEASED','RUNNING');
    IF NOT FOUND THEN RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='old attempt replacement rejected'; END IF;
    UPDATE crawler.runs SET state='LEASED',active_attempt_id=p_new_attempt,fencing_generation=v_old_generation+1
    WHERE run_id=v_old_run AND active_attempt_id=v_old_attempt AND fencing_generation=v_old_generation;
    IF NOT FOUND THEN RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='run replacement rejected'; END IF;
    INSERT INTO crawler.run_attempts(attempt_id,run_id,dispatch_id,worker_id,fencing_generation,lease_token_sha256,lease_expires_at)
    VALUES(p_new_attempt,v_old_run,p_new_dispatch,p_worker,v_old_generation+1,v_new_token_hash,clock_timestamp()+make_interval(secs=>p_lease_seconds));
    INSERT INTO crawler.outbox_messages(dispatch_id,message_id,run_id,attempt_id,worker_id,fencing_generation,lease_token_sha256,task_payload)
    VALUES(p_new_dispatch,p_new_message,v_old_run,p_new_attempt,p_worker,v_old_generation+1,v_new_token_hash,v_payload);
    INSERT INTO crawler.dispatch_admissions(admission_id,dispatch_id,run_id,attempt_id,worker_id,fencing_generation,lease_token_sha256,admission_source,idempotency_key,request_sha256,payload_sha256)
    VALUES(p_new_admission,p_new_dispatch,v_old_run,p_new_attempt,p_worker,v_old_generation+1,v_new_token_hash,'controlled',p_idempotency_key,
           encode(sha256(convert_to(p_idempotency_key,'UTF8')),'hex'),v_payload_hash);
    INSERT INTO crawler.dispatch_resolutions(dispatch_id,run_id,attempt_id,fencing_generation,commit_id,outcome,replacement_attempt_id,replacement_generation)
    VALUES(p_old_dispatch,v_old_run,v_old_attempt,v_old_generation,p_commit,'superseded',p_new_attempt,v_old_generation+1);
    INSERT INTO crawler.audit_events(event_id,occurred_at,actor_kind,actor_id,action,outcome,worker_id,run_id,attempt_id,dispatch_id,fencing_generation,payload_sha256)
    VALUES(p_event,clock_timestamp(),'system','system','dispatch.attempt.superseded','accepted',v_old_worker,v_old_run,v_old_attempt,p_old_dispatch,v_old_generation,v_old_payload_hash);
    RETURN QUERY SELECT v_old_generation+1,p_new_dispatch;
END $$;

REVOKE ALL ON FUNCTION crawler.replace_expired_dispatch(uuid,uuid,uuid,uuid,uuid,uuid,text,text,text,integer,jsonb,uuid,uuid) FROM PUBLIC,crawler_migrator,crawler_gateway,crawler_relay,crawler_registry;
GRANT EXECUTE ON FUNCTION crawler.replace_expired_dispatch(uuid,uuid,uuid,uuid,uuid,uuid,text,text,text,integer,jsonb,uuid,uuid) TO crawler_gateway;

GRANT SELECT (run_id, active_attempt_id, fencing_generation, state, cancel_requested_at)
    ON TABLE crawler.runs TO crawler_relay;
GRANT SELECT (run_id, attempt_id, dispatch_id, fencing_generation, state, lease_expires_at)
    ON TABLE crawler.run_attempts TO crawler_relay;
