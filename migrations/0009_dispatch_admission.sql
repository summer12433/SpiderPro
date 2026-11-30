-- Forward-only S2 dispatch admission gate.
-- 0001-0008 stay byte-frozen. A dispatch intent may reach either relay only
-- after this table contains the exact attempt/outbox binding.

CREATE TABLE crawler.dispatch_admissions (
    admission_id uuid PRIMARY KEY,
    dispatch_id uuid NOT NULL UNIQUE REFERENCES crawler.outbox_messages(dispatch_id),
    run_id uuid NOT NULL,
    attempt_id uuid NOT NULL,
    worker_id text NOT NULL CHECK (length(worker_id) BETWEEN 1 AND 128),
    fencing_generation bigint NOT NULL CHECK (fencing_generation > 0),
    lease_token_sha256 text NOT NULL CHECK (lease_token_sha256 ~ '^[0-9a-f]{64}$'),
    admission_source text NOT NULL DEFAULT 'controlled'
        CHECK (admission_source IN ('controlled','legacy-quarantined')),
    idempotency_key text NOT NULL UNIQUE
        CHECK (idempotency_key ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    request_sha256 text NOT NULL CHECK (request_sha256 ~ '^[0-9a-f]{64}$'),
    payload_sha256 text NOT NULL CHECK (payload_sha256 ~ '^[0-9a-f]{64}$'),
    admitted_at timestamptz NOT NULL DEFAULT clock_timestamp()
        CHECK (isfinite(admitted_at)),
    CONSTRAINT admission_attempt_binding FOREIGN KEY
        (dispatch_id, run_id, attempt_id, worker_id, fencing_generation, lease_token_sha256)
        REFERENCES crawler.run_attempts
        (dispatch_id, run_id, attempt_id, worker_id, fencing_generation, lease_token_sha256),
    CONSTRAINT admission_outbox_binding UNIQUE
        (dispatch_id, run_id, attempt_id, worker_id, fencing_generation, lease_token_sha256)
);

CREATE FUNCTION crawler.guard_dispatch_admission() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog, crawler AS $$
BEGIN
    IF NEW IS DISTINCT FROM OLD THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='dispatch admission is immutable';
    END IF;
    RETURN NEW;
END $$;

CREATE TRIGGER guard_dispatch_admission
    BEFORE UPDATE OR DELETE ON crawler.dispatch_admissions
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_dispatch_admission();

-- Existing pre-gate intents are retained for audit/cleanup but are never
-- eligible for relay claim or worker acceptance. No legacy row is reclassified.
INSERT INTO crawler.dispatch_admissions(
    admission_id, dispatch_id, run_id, attempt_id, worker_id,
    fencing_generation, lease_token_sha256, admission_source,
    idempotency_key, request_sha256, payload_sha256
)
SELECT o.dispatch_id, o.dispatch_id, o.run_id, o.attempt_id, o.worker_id,
       o.fencing_generation, o.lease_token_sha256, 'legacy-quarantined',
       'legacy:' || replace(o.dispatch_id::text, '-', ''),
       encode(sha256(convert_to(o.task_payload::text, 'UTF8')), 'hex'),
       encode(sha256(convert_to(o.task_payload::text, 'UTF8')), 'hex')
FROM crawler.outbox_messages o;

ALTER TABLE crawler.outbox_messages
    ADD CONSTRAINT outbox_requires_dispatch_admission_fk FOREIGN KEY
        (dispatch_id, run_id, attempt_id, worker_id, fencing_generation, lease_token_sha256)
        REFERENCES crawler.dispatch_admissions
        (dispatch_id, run_id, attempt_id, worker_id, fencing_generation, lease_token_sha256)
        DEFERRABLE INITIALLY DEFERRED;

-- The caller supplies the stable dispatch intent but not the generation. The
-- function locks the idempotency key and Run, reserves exactly old+1, then
-- creates Attempt -> Outbox -> Admission in one caller-owned transaction.
CREATE FUNCTION crawler.commit_dispatch_admission(
    p_admission uuid, p_run uuid, p_project_version text, p_attempt uuid,
    p_dispatch uuid, p_message uuid, p_worker text, p_idempotency_key text,
    p_lease_token text, p_lease_seconds integer, p_task_payload jsonb
) RETURNS TABLE(
    out_admission_id uuid, out_dispatch_id uuid, out_run_id uuid,
    out_attempt_id uuid, out_worker_id text, out_fencing_generation bigint,
    out_replayed boolean
) LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, crawler AS $$
DECLARE
    v_existing crawler.dispatch_admissions%ROWTYPE;
    v_run crawler.runs%ROWTYPE;
    v_generation bigint;
    v_request_sha256 text;
    v_payload_sha256 text;
    v_token_sha256 text;
    v_base_payload jsonb;
    v_payload jsonb;
    v_live boolean;
BEGIN
    IF p_admission IS NULL OR p_run IS NULL OR p_attempt IS NULL OR
       p_dispatch IS NULL OR p_message IS NULL OR p_worker IS NULL OR
       p_project_version IS NULL OR p_idempotency_key IS NULL OR
       p_lease_token IS NULL OR p_task_payload IS NULL THEN
        RAISE EXCEPTION USING ERRCODE='DA005', MESSAGE='dispatch admission input missing';
    END IF;
    IF length(p_project_version) NOT BETWEEN 1 AND 256 OR
       length(p_lease_token) NOT BETWEEN 16 AND 256 OR
       p_idempotency_key !~ '^[A-Za-z0-9._:@/-]{1,128}$' OR
       p_lease_seconds NOT BETWEEN 1 AND 3600 OR
       jsonb_typeof(p_task_payload) <> 'object' OR
       pg_column_size(p_task_payload) > 1048576 THEN
        RAISE EXCEPTION USING ERRCODE='DA005', MESSAGE='dispatch admission input invalid';
    END IF;

    PERFORM pg_advisory_xact_lock(hashtextextended(p_idempotency_key, 163403));
    PERFORM pg_advisory_xact_lock(hashtextextended(p_run::text, 163404));
    PERFORM pg_advisory_xact_lock(hashtextextended(p_dispatch::text, 163405));
    v_token_sha256 := encode(sha256(convert_to(p_lease_token, 'UTF8')), 'hex');
    -- The stable intent excludes values reserved by this function. Idempotent
    -- replay must not depend on a caller's stale generation or token projection.
    v_base_payload := p_task_payload - ARRAY[
        'schema','run_id','attempt_id','dispatch_id','message_id','worker_id',
        'fencing_generation','lease_token'
    ];
    v_request_sha256 := encode(sha256(convert_to(jsonb_build_object(
        'schema', 'crawler.dispatch-admission-request.v1',
        'project_version_id', p_project_version,
        'run_id', p_run,
        'attempt_id', p_attempt,
        'dispatch_id', p_dispatch,
        'message_id', p_message,
        'worker_id', p_worker,
        'lease_token_sha256', v_token_sha256,
        'payload', v_base_payload
    )::text, 'UTF8')), 'hex');

    SELECT * INTO v_existing
    FROM crawler.dispatch_admissions
    WHERE idempotency_key = p_idempotency_key
    FOR UPDATE;
    IF FOUND THEN
        IF v_existing.admission_source IS DISTINCT FROM 'controlled' OR
           v_existing.request_sha256 IS DISTINCT FROM v_request_sha256 THEN
            RAISE EXCEPTION USING ERRCODE='DA001', MESSAGE='dispatch admission idempotency conflict';
        END IF;
        RETURN QUERY SELECT v_existing.admission_id, v_existing.dispatch_id,
            v_existing.run_id, v_existing.attempt_id, v_existing.worker_id,
            v_existing.fencing_generation, true;
        RETURN;
    END IF;

    SELECT * INTO v_existing
    FROM crawler.dispatch_admissions
    WHERE dispatch_id = p_dispatch
    FOR UPDATE;
    IF FOUND THEN
        RAISE EXCEPTION USING ERRCODE='DA001', MESSAGE='dispatch admission idempotency conflict';
    END IF;

    SELECT * INTO v_run
    FROM crawler.runs
    WHERE run_id = p_run
    FOR UPDATE;
    IF NOT FOUND THEN
        INSERT INTO crawler.runs(run_id, project_version_id, state)
        VALUES(p_run, p_project_version, 'PENDING')
        RETURNING * INTO v_run;
    ELSE
        IF v_run.project_version_id IS DISTINCT FROM p_project_version OR
           v_run.cancel_requested_at IS NOT NULL OR
           v_run.state NOT IN ('PENDING','QUEUED','LEASED','RUNNING') THEN
            RAISE EXCEPTION USING ERRCODE='DA003', MESSAGE='dispatch run state conflict';
        END IF;
        SELECT EXISTS(
            SELECT 1 FROM crawler.run_attempts a
            WHERE a.run_id = p_run AND a.state IN ('LEASED','RUNNING')
        ) INTO v_live;
        IF v_live THEN
            RAISE EXCEPTION USING ERRCODE='DA002', MESSAGE='dispatch has a live attempt';
        END IF;
    END IF;

    IF v_run.fencing_generation >= 9223372036854775807 THEN
        RAISE EXCEPTION USING ERRCODE='DA004', MESSAGE='dispatch generation exhausted';
    END IF;
    v_generation := v_run.fencing_generation + 1;

    UPDATE crawler.runs
    SET state='LEASED', active_attempt_id=p_attempt, fencing_generation=v_generation
    WHERE run_id=p_run;
    IF NOT FOUND THEN
        RAISE EXCEPTION USING ERRCODE='DA004', MESSAGE='dispatch generation reservation failed';
    END IF;

    INSERT INTO crawler.run_attempts(
        attempt_id, run_id, dispatch_id, worker_id, fencing_generation,
        lease_token_sha256, lease_expires_at
    ) VALUES(
        p_attempt, p_run, p_dispatch, p_worker, v_generation,
        v_token_sha256, clock_timestamp() + make_interval(secs => p_lease_seconds)
    );

    v_payload := jsonb_set(
        jsonb_set(
            jsonb_set(
                jsonb_set(
                    jsonb_set(
                        jsonb_set(
                            jsonb_set(
                                jsonb_set(
                                    p_task_payload,
                                    '{schema}', to_jsonb('crawler.task.v2'::text), true
                                ),
                                '{run_id}', to_jsonb(p_run::text), true
                            ),
                            '{attempt_id}', to_jsonb(p_attempt::text), true
                        ),
                        '{dispatch_id}', to_jsonb(p_dispatch::text), true
                    ),
                    '{message_id}', to_jsonb(p_dispatch::text), true
                ),
                '{worker_id}', to_jsonb(p_worker), true
            ),
            '{fencing_generation}', to_jsonb(v_generation), true
        ),
        '{lease_token}', to_jsonb(p_lease_token), true
    );
    IF jsonb_typeof(v_payload->'worker_selector') = 'object' THEN
        v_payload := jsonb_set(v_payload, '{worker_selector,worker_id}', to_jsonb(p_worker), true);
    END IF;
    v_payload_sha256 := encode(sha256(convert_to(v_payload::text, 'UTF8')), 'hex');

    INSERT INTO crawler.outbox_messages(
        dispatch_id, message_id, run_id, attempt_id, worker_id,
        fencing_generation, lease_token_sha256, task_payload
    ) VALUES(
        p_dispatch, p_message, p_run, p_attempt, p_worker,
        v_generation, v_token_sha256, v_payload
    );

    INSERT INTO crawler.dispatch_admissions(
        admission_id, dispatch_id, run_id, attempt_id, worker_id,
        fencing_generation, lease_token_sha256, admission_source, idempotency_key,
        request_sha256, payload_sha256
    ) VALUES(
        p_admission, p_dispatch, p_run, p_attempt, p_worker,
        v_generation, v_token_sha256, 'controlled', p_idempotency_key,
        v_request_sha256, v_payload_sha256
    );

    RETURN QUERY SELECT p_admission, p_dispatch, p_run, p_attempt, p_worker,
        v_generation, false;
END $$;

REVOKE ALL ON TABLE crawler.dispatch_admissions FROM PUBLIC;
REVOKE ALL ON TABLE crawler.dispatch_admissions
    FROM crawler_migrator, crawler_gateway, crawler_relay, crawler_registry;
GRANT SELECT (admission_id, dispatch_id, run_id, attempt_id, worker_id,
    fencing_generation, lease_token_sha256, admission_source, payload_sha256)
    ON TABLE crawler.dispatch_admissions TO crawler_gateway, crawler_relay;

REVOKE ALL ON FUNCTION crawler.guard_dispatch_admission() FROM PUBLIC;
REVOKE ALL ON FUNCTION crawler.commit_dispatch_admission(
    uuid,uuid,text,uuid,uuid,uuid,text,text,text,integer,jsonb
) FROM PUBLIC, crawler_migrator, crawler_gateway, crawler_relay, crawler_registry;
GRANT EXECUTE ON FUNCTION crawler.commit_dispatch_admission(
    uuid,uuid,text,uuid,uuid,uuid,text,text,text,integer,jsonb
) TO crawler_gateway;
