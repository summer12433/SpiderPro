-- Forward-only migration: allow crawler_management to immediately cancel an
-- unaccepted LEASED attempt (accepted_at IS NULL, started_at IS NULL) without
-- enqueuing a control_intents row that can never be confirmed by a Worker
-- (commit_execution_control requires accepted_at IS NOT NULL).
-- 0001-0045 stay byte-frozen.

CREATE OR REPLACE FUNCTION crawler.cancel_unaccepted_leased_attempt(
    p_dispatch uuid, p_actor_id text, p_message uuid, p_commit uuid, p_reason text
) RETURNS TABLE(out_cancelled boolean, out_message uuid)
LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog,crawler AS $$
DECLARE
    v_run uuid;
    v_attempt uuid;
    v_worker text;
    v_generation bigint;
    v_payload_hash text;
    v_run_state text;
    v_attempt_state text;
    v_accepted timestamptz;
    v_started timestamptz;
    v_finished timestamptz;
    v_lease_expires timestamptz;
    v_terminal_msg uuid;
BEGIN
    IF p_dispatch IS NULL OR p_message IS NULL OR p_commit IS NULL OR p_actor_id IS NULL OR
       p_actor_id !~ '^[A-Za-z0-9._:@/-]{1,128}$' OR p_reason IS NULL OR
       p_reason !~ '^[A-Z0-9_]{1,64}$' THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='unaccepted cancel input invalid';
    END IF;
    PERFORM crawler.lock_dispatch_assignment(p_dispatch);
    SELECT o.run_id, o.attempt_id, o.worker_id, o.fencing_generation,
           encode(sha256(convert_to(o.task_payload::text,'UTF8')),'hex'),
           r.state, a.state, a.accepted_at, a.started_at, a.finished_at,
           a.lease_expires_at, a.terminal_message_id
      INTO v_run, v_attempt, v_worker, v_generation, v_payload_hash,
           v_run_state, v_attempt_state, v_accepted, v_started, v_finished,
           v_lease_expires, v_terminal_msg
    FROM crawler.outbox_messages o
    JOIN crawler.run_attempts a ON a.attempt_id=o.attempt_id AND a.run_id=o.run_id
    JOIN crawler.runs r ON r.run_id=o.run_id
    WHERE o.dispatch_id=p_dispatch
      AND r.active_attempt_id=a.attempt_id
      AND r.fencing_generation=a.fencing_generation
    FOR UPDATE OF r, a;
    IF NOT FOUND THEN
        RETURN QUERY SELECT false, NULL::uuid;
        RETURN;
    END IF;
    IF v_run_state = 'CANCELLED' AND v_attempt_state = 'CANCELLED' AND v_accepted IS NULL THEN
        RETURN QUERY SELECT true, COALESCE(v_terminal_msg, p_message);
        RETURN;
    END IF;
    IF v_run_state <> 'LEASED' OR v_attempt_state <> 'LEASED'
       OR v_accepted IS NOT NULL OR v_started IS NOT NULL OR v_finished IS NOT NULL
       OR v_lease_expires <= clock_timestamp() THEN
        RETURN QUERY SELECT false, NULL::uuid;
        RETURN;
    END IF;
    UPDATE crawler.run_attempts
       SET state='CANCELLED', finished_at=clock_timestamp(),
           terminal_message_id=p_message, exit_code=NULL, failure_kind='TASK_CANCELLED'
     WHERE attempt_id=v_attempt AND state='LEASED' AND accepted_at IS NULL AND finished_at IS NULL;
    UPDATE crawler.runs
       SET state='CANCELLED', finished_at=clock_timestamp(),
           cancel_requested_at=COALESCE(cancel_requested_at, clock_timestamp()),
           cancel_reason_code=COALESCE(cancel_reason_code, p_reason)
     WHERE run_id=v_run AND active_attempt_id=v_attempt
       AND fencing_generation=v_generation AND state='LEASED';
    INSERT INTO crawler.dispatch_resolutions(
        dispatch_id, run_id, attempt_id, fencing_generation, commit_id, outcome, terminal_status)
    VALUES(p_dispatch, v_run, v_attempt, v_generation, p_commit, 'terminal', 'CANCELLED')
    ON CONFLICT (dispatch_id) DO NOTHING;
    UPDATE crawler.control_intents
       SET stale_at=clock_timestamp(), claim_id=NULL, claim_expires_at=NULL,
           last_error_code='CANCELLED_BEFORE_ACCEPT'
     WHERE dispatch_id=p_dispatch AND stale_at IS NULL;
    INSERT INTO crawler.audit_events(
        event_id, occurred_at, actor_kind, actor_id, action, outcome,
        worker_id, run_id, attempt_id, dispatch_id, fencing_generation, payload_sha256)
    VALUES(p_commit, clock_timestamp(), 'operator', p_actor_id, 'dispatch.cancel.requested', 'accepted',
        v_worker, v_run, v_attempt, p_dispatch, v_generation, v_payload_hash);
    RETURN QUERY SELECT true, p_message;
END $$;

REVOKE ALL ON FUNCTION crawler.cancel_unaccepted_leased_attempt(uuid,text,uuid,uuid,text)
    FROM PUBLIC, crawler_migrator, crawler_gateway, crawler_relay, crawler_registry;
GRANT EXECUTE ON FUNCTION crawler.cancel_unaccepted_leased_attempt(uuid,text,uuid,uuid,text)
    TO crawler_management;
