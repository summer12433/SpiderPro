-- Forward-only durable operator control intent retry ledger.
-- No lease token or task payload is copied here. The Gateway re-reads the
-- current PG assignment binding immediately before each downstream send.

CREATE TABLE crawler.control_intents (
    intent_id uuid PRIMARY KEY,
    message_id uuid NOT NULL UNIQUE,
    kind text NOT NULL CHECK (kind IN ('CANCEL')),
    actor_kind text NOT NULL CHECK (actor_kind IN ('operator','system')),
    actor_id text NOT NULL CHECK (actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    run_id uuid NOT NULL,
    attempt_id uuid NOT NULL,
    dispatch_id uuid NOT NULL,
    worker_id text NOT NULL CHECK (worker_id ~ '^[A-Za-z0-9._-]{1,128}$'),
    fencing_generation bigint NOT NULL CHECK (fencing_generation > 0),
    reason_code text NOT NULL CHECK (reason_code ~ '^[A-Z0-9_]{1,64}$'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK (isfinite(created_at)),
    available_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK (isfinite(available_at)),
    claim_id uuid,
    claim_expires_at timestamptz,
    attempt_count bigint NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    delivered_at timestamptz CHECK (delivered_at IS NULL OR isfinite(delivered_at)),
    stale_at timestamptz CHECK (stale_at IS NULL OR isfinite(stale_at)),
    last_error_code text CHECK (last_error_code IS NULL OR last_error_code ~ '^[A-Z0-9_]{3,96}$'),
    UNIQUE (kind, dispatch_id, fencing_generation),
    CONSTRAINT control_intent_claim_shape CHECK (
        (claim_id IS NULL AND claim_expires_at IS NULL) OR
        (claim_id IS NOT NULL AND claim_expires_at IS NOT NULL AND isfinite(claim_expires_at))
    ),
    CONSTRAINT control_intent_terminal_shape CHECK (NOT (delivered_at IS NOT NULL AND stale_at IS NOT NULL)),
    CONSTRAINT control_intent_assignment_fk FOREIGN KEY
        (dispatch_id, run_id, attempt_id, worker_id, fencing_generation)
        REFERENCES crawler.outbox_messages(dispatch_id, run_id, attempt_id, worker_id, fencing_generation)
);
CREATE INDEX control_intents_retry_ready ON crawler.control_intents(available_at, intent_id)
    WHERE delivered_at IS NULL AND stale_at IS NULL;

CREATE FUNCTION crawler.guard_control_intent() RETURNS trigger LANGUAGE plpgsql
SET search_path=pg_catalog,crawler AS $$
BEGIN
    IF TG_OP = 'UPDATE' AND (
        (NEW.intent_id,NEW.message_id,NEW.kind,NEW.actor_kind,NEW.actor_id,
         NEW.run_id,NEW.attempt_id,NEW.dispatch_id,NEW.worker_id,NEW.fencing_generation,
         NEW.reason_code,NEW.created_at)
        IS DISTINCT FROM
        (OLD.intent_id,OLD.message_id,OLD.kind,OLD.actor_kind,OLD.actor_id,
         OLD.run_id,OLD.attempt_id,OLD.dispatch_id,OLD.worker_id,OLD.fencing_generation,
         OLD.reason_code,OLD.created_at)
        OR NEW.attempt_count < OLD.attempt_count
        OR NEW.attempt_count > OLD.attempt_count + 1
        OR (OLD.delivered_at IS NOT NULL AND NEW.delivered_at IS DISTINCT FROM OLD.delivered_at)
        OR (OLD.stale_at IS NOT NULL AND NEW.stale_at IS DISTINCT FROM OLD.stale_at)
    ) THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='control intent identity or terminal state is immutable';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_control_intent BEFORE UPDATE ON crawler.control_intents
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_control_intent();
REVOKE ALL ON FUNCTION crawler.guard_control_intent() FROM PUBLIC;

CREATE FUNCTION crawler.enqueue_operator_cancel_intent(
    p_dispatch uuid, p_actor_id text, p_intent uuid, p_message uuid, p_reason text
) RETURNS TABLE(
    out_intent uuid, out_message uuid, out_run uuid, out_attempt uuid,
    out_dispatch uuid, out_worker text, out_generation bigint, out_reason text
)
LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog,crawler AS $$
DECLARE
    v_run uuid; v_attempt uuid; v_worker text; v_generation bigint; v_payload_hash text;
    v_existing crawler.control_intents%ROWTYPE;
BEGIN
    IF p_dispatch IS NULL OR p_intent IS NULL OR p_message IS NULL OR p_actor_id IS NULL OR
       p_actor_id !~ '^[A-Za-z0-9._:@/-]{1,128}$' OR p_reason IS NULL OR
       p_reason !~ '^[A-Z0-9_]{1,64}$' THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='control intent input invalid';
    END IF;
    PERFORM crawler.lock_dispatch_assignment(p_dispatch);
    SELECT o.run_id,o.attempt_id,o.worker_id,o.fencing_generation,
           encode(sha256(convert_to(o.task_payload::text,'UTF8')),'hex')
      INTO v_run,v_attempt,v_worker,v_generation,v_payload_hash
    FROM crawler.outbox_messages o
    JOIN crawler.run_attempts a ON a.attempt_id=o.attempt_id AND a.run_id=o.run_id
    JOIN crawler.runs r ON r.run_id=o.run_id
    WHERE o.dispatch_id=p_dispatch
      AND r.active_attempt_id=a.attempt_id AND r.fencing_generation=a.fencing_generation
      AND r.state IN ('LEASED','RUNNING') AND a.state IN ('LEASED','RUNNING')
      AND a.lease_expires_at>clock_timestamp();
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

CREATE FUNCTION crawler.claim_control_intent(p_intent uuid, p_claim uuid, p_lease_seconds integer)
RETURNS TABLE(
    out_intent uuid, out_message uuid, out_run uuid, out_attempt uuid,
    out_dispatch uuid, out_worker text, out_generation bigint, out_reason text,
    out_claim uuid, out_attempt_count bigint
)
LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog,crawler AS $$
BEGIN
    IF p_intent IS NULL OR p_claim IS NULL OR p_lease_seconds NOT BETWEEN 5 AND 300 THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='control intent claim invalid';
    END IF;
    RETURN QUERY
    UPDATE crawler.control_intents i
       SET claim_id=p_claim, claim_expires_at=clock_timestamp()+make_interval(secs=>p_lease_seconds),
           attempt_count=i.attempt_count+1
     WHERE i.intent_id=p_intent AND i.delivered_at IS NULL AND i.stale_at IS NULL
       AND i.available_at<=clock_timestamp()
       AND (i.claim_id IS NULL OR i.claim_expires_at<=clock_timestamp())
    RETURNING i.intent_id,i.message_id,i.run_id,i.attempt_id,i.dispatch_id,i.worker_id,
              i.fencing_generation,i.reason_code,i.claim_id,i.attempt_count;
END $$;

CREATE FUNCTION crawler.claim_next_control_intent(p_claim uuid, p_lease_seconds integer)
RETURNS TABLE(
    out_intent uuid, out_message uuid, out_run uuid, out_attempt uuid,
    out_dispatch uuid, out_worker text, out_generation bigint, out_reason text,
    out_claim uuid, out_attempt_count bigint
)
LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog,crawler AS $$
DECLARE v_intent uuid;
BEGIN
    IF p_claim IS NULL OR p_lease_seconds NOT BETWEEN 5 AND 300 THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='control intent claim invalid';
    END IF;
    SELECT i.intent_id INTO v_intent
    FROM crawler.control_intents i
    WHERE i.delivered_at IS NULL AND i.stale_at IS NULL
      AND i.available_at<=clock_timestamp()
      AND (i.claim_id IS NULL OR i.claim_expires_at<=clock_timestamp())
    ORDER BY i.available_at,i.intent_id
    LIMIT 1 FOR UPDATE SKIP LOCKED;
    IF v_intent IS NULL THEN RETURN; END IF;
    RETURN QUERY SELECT * FROM crawler.claim_control_intent(v_intent,p_claim,p_lease_seconds);
END $$;

CREATE FUNCTION crawler.release_control_intent(
    p_intent uuid, p_claim uuid, p_delay_seconds integer, p_error text
) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog,crawler AS $$
DECLARE v_count integer;
BEGIN
    IF p_intent IS NULL OR p_claim IS NULL OR p_delay_seconds NOT BETWEEN 0 AND 3600 OR
       p_error IS NULL OR p_error !~ '^[A-Z0-9_]{3,96}$' THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='control intent release invalid';
    END IF;
    UPDATE crawler.control_intents SET claim_id=NULL,claim_expires_at=NULL,
        available_at=clock_timestamp()+make_interval(secs=>p_delay_seconds),last_error_code=p_error
    WHERE intent_id=p_intent AND claim_id=p_claim AND delivered_at IS NULL AND stale_at IS NULL;
    GET DIAGNOSTICS v_count=ROW_COUNT;
    RETURN v_count=1;
END $$;

CREATE FUNCTION crawler.mark_control_intent_delivered(p_intent uuid, p_claim uuid)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog,crawler AS $$
DECLARE v_count integer;
BEGIN
    UPDATE crawler.control_intents SET delivered_at=clock_timestamp(),claim_id=NULL,claim_expires_at=NULL,
        last_error_code=NULL
    WHERE intent_id=p_intent AND claim_id=p_claim AND delivered_at IS NULL AND stale_at IS NULL;
    GET DIAGNOSTICS v_count=ROW_COUNT;
    RETURN v_count=1;
END $$;

CREATE FUNCTION crawler.mark_control_intent_stale(p_intent uuid, p_claim uuid, p_error text)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog,crawler AS $$
DECLARE v_count integer;
BEGIN
    IF p_error IS NULL OR p_error !~ '^[A-Z0-9_]{3,96}$' THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='control intent stale error invalid';
    END IF;
    UPDATE crawler.control_intents SET stale_at=clock_timestamp(),claim_id=NULL,claim_expires_at=NULL,last_error_code=p_error
    WHERE intent_id=p_intent AND claim_id=p_claim AND delivered_at IS NULL AND stale_at IS NULL;
    GET DIAGNOSTICS v_count=ROW_COUNT;
    RETURN v_count=1;
END $$;

REVOKE ALL ON TABLE crawler.control_intents FROM PUBLIC,crawler_migrator,crawler_gateway,crawler_relay,crawler_registry;
REVOKE ALL ON FUNCTION crawler.enqueue_operator_cancel_intent(uuid,text,uuid,uuid,text),
    crawler.claim_control_intent(uuid,uuid,integer),
    crawler.claim_next_control_intent(uuid,integer),
    crawler.release_control_intent(uuid,uuid,integer,text),
    crawler.mark_control_intent_delivered(uuid,uuid),
    crawler.mark_control_intent_stale(uuid,uuid,text)
    FROM PUBLIC,crawler_migrator,crawler_relay,crawler_registry;
GRANT EXECUTE ON FUNCTION crawler.enqueue_operator_cancel_intent(uuid,text,uuid,uuid,text),
    crawler.claim_control_intent(uuid,uuid,integer),
    crawler.claim_next_control_intent(uuid,integer),
    crawler.release_control_intent(uuid,uuid,integer,text),
    crawler.mark_control_intent_delivered(uuid,uuid),
    crawler.mark_control_intent_stale(uuid,uuid,text) TO crawler_gateway;
