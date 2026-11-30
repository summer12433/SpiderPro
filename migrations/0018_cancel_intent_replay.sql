-- Forward-only fix: repeated operator Cancel requests must be idempotent even
-- after the first command has committed a terminal CANCELLED state.
-- The current assignment is still checked before creating a new intent, but an
-- existing same-generation/same-reason intent is returned first.

CREATE OR REPLACE FUNCTION crawler.enqueue_operator_cancel_intent(
    p_dispatch uuid, p_actor_id text, p_intent uuid, p_message uuid, p_reason text
) RETURNS TABLE(
    out_intent uuid, out_message uuid, out_run uuid, out_attempt uuid,
    out_dispatch uuid, out_worker text, out_generation bigint, out_reason text
)
LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog,crawler AS $$
DECLARE
    v_run uuid; v_attempt uuid; v_worker text; v_generation bigint;
    v_payload_hash text; v_active_attempt uuid; v_run_generation bigint;
    v_run_state text; v_attempt_state text; v_lease_expires timestamptz;
    v_existing crawler.control_intents%ROWTYPE;
BEGIN
    IF p_dispatch IS NULL OR p_intent IS NULL OR p_message IS NULL OR p_actor_id IS NULL OR
       p_actor_id !~ '^[A-Za-z0-9._:@/-]{1,128}$' OR p_reason IS NULL OR
       p_reason !~ '^[A-Z0-9_]{1,64}$' THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='control intent input invalid';
    END IF;
    PERFORM crawler.lock_dispatch_assignment(p_dispatch);
    SELECT o.run_id,o.attempt_id,o.worker_id,o.fencing_generation,
           encode(sha256(convert_to(o.task_payload::text,'UTF8')),'hex'),
           r.active_attempt_id,r.fencing_generation,r.state,a.state,a.lease_expires_at
      INTO v_run,v_attempt,v_worker,v_generation,v_payload_hash,
           v_active_attempt,v_run_generation,v_run_state,v_attempt_state,v_lease_expires
    FROM crawler.outbox_messages o
    JOIN crawler.run_attempts a ON a.attempt_id=o.attempt_id AND a.run_id=o.run_id
    JOIN crawler.runs r ON r.run_id=o.run_id
    WHERE o.dispatch_id=p_dispatch;
    IF NOT FOUND THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='control intent assignment stale';
    END IF;
    SELECT * INTO v_existing FROM crawler.control_intents
    WHERE kind='CANCEL' AND dispatch_id=p_dispatch AND fencing_generation=v_generation
    FOR UPDATE;
    IF FOUND THEN
        IF v_existing.reason_code <> p_reason THEN
            RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='control intent conflict';
        END IF;
        RETURN QUERY SELECT v_existing.intent_id,v_existing.message_id,v_existing.run_id,
            v_existing.attempt_id,v_existing.dispatch_id,v_existing.worker_id,
            v_existing.fencing_generation,v_existing.reason_code;
        RETURN;
    END IF;
    IF v_active_attempt IS DISTINCT FROM v_attempt OR v_run_generation <> v_generation OR
       v_run_state NOT IN ('LEASED','RUNNING') OR v_attempt_state NOT IN ('LEASED','RUNNING') OR
       v_lease_expires <= clock_timestamp() THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='control intent assignment stale';
    END IF;
    PERFORM crawler.request_cancel(p_dispatch,p_reason);
    INSERT INTO crawler.control_intents(
        intent_id,message_id,kind,actor_kind,actor_id,run_id,attempt_id,dispatch_id,
        worker_id,fencing_generation,reason_code)
    VALUES(p_intent,p_message,'CANCEL','operator',p_actor_id,v_run,v_attempt,p_dispatch,
        v_worker,v_generation,p_reason)
    RETURNING intent_id,message_id,run_id,attempt_id,dispatch_id,worker_id,fencing_generation,reason_code
    INTO out_intent,out_message,out_run,out_attempt,out_dispatch,out_worker,out_generation,out_reason;
    INSERT INTO crawler.audit_events(
        event_id,occurred_at,actor_kind,actor_id,action,outcome,worker_id,run_id,attempt_id,
        dispatch_id,fencing_generation,payload_sha256)
    VALUES(p_intent,clock_timestamp(),'operator',p_actor_id,'dispatch.cancel.requested','accepted',
        v_worker,v_run,v_attempt,p_dispatch,v_generation,v_payload_hash);
    RETURN NEXT;
END $$;

REVOKE ALL ON FUNCTION crawler.enqueue_operator_cancel_intent(uuid,text,uuid,uuid,text)
    FROM PUBLIC,crawler_migrator,crawler_relay,crawler_registry;
GRANT EXECUTE ON FUNCTION crawler.enqueue_operator_cancel_intent(uuid,text,uuid,uuid,text)
    TO crawler_gateway;
