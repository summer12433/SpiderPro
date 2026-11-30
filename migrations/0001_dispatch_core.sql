-- Forward-only PostgreSQL 17 migration. Transaction/ledger/lock owned by runner.
-- Never execute this against an unowned schema. No pgcrypto/global role changes.
CREATE SCHEMA crawler;
REVOKE ALL ON SCHEMA crawler FROM PUBLIC;

CREATE TABLE crawler.runs (
    run_id uuid PRIMARY KEY,
    project_version_id text NOT NULL CHECK (length(project_version_id) > 0),
    state text NOT NULL DEFAULT 'PENDING' CHECK (state IN
        ('PENDING','QUEUED','LEASED','RUNNING','SUCCEEDED','FAILED','CANCELLED','TIMED_OUT','LOST')),
    fencing_generation bigint NOT NULL DEFAULT 0 CHECK (fencing_generation >= 0),
    active_attempt_id uuid,
    cancel_requested_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    finished_at timestamptz,
    CONSTRAINT run_assignment_presence CHECK (
        (fencing_generation = 0 AND active_attempt_id IS NULL AND state IN ('PENDING','QUEUED','CANCELLED')) OR
        (fencing_generation > 0 AND active_attempt_id IS NOT NULL)),
    CONSTRAINT run_terminal_time CHECK (
        (state IN ('SUCCEEDED','FAILED','CANCELLED','TIMED_OUT','LOST')) = (finished_at IS NOT NULL)),
    CHECK (isfinite(created_at)),
    CHECK (finished_at IS NULL OR isfinite(finished_at)),
    CHECK (cancel_requested_at IS NULL OR isfinite(cancel_requested_at))
);

CREATE TABLE crawler.run_attempts (
    attempt_id uuid PRIMARY KEY,
    run_id uuid NOT NULL REFERENCES crawler.runs(run_id),
    dispatch_id uuid NOT NULL UNIQUE,
    worker_id text NOT NULL CHECK (length(worker_id) > 0),
    fencing_generation bigint NOT NULL CHECK (fencing_generation > 0),
    lease_token_sha256 text NOT NULL CHECK (lease_token_sha256 ~ '^[0-9a-f]{64}$'),
    lease_expires_at timestamptz NOT NULL CHECK (isfinite(lease_expires_at)),
    state text NOT NULL DEFAULT 'LEASED' CHECK (state IN
        ('LEASED','RUNNING','SUCCEEDED','FAILED','CANCELLED','TIMED_OUT','LOST')),
    accepted_at timestamptz,
    started_at timestamptz,
    finished_at timestamptz,
    terminal_message_id uuid UNIQUE,
    exit_code bigint CHECK (exit_code BETWEEN -2147483648 AND 4294967295),
    failure_kind text CHECK (failure_kind IN
        ('EXECUTION_FAILURE','RUNTIME_UNAVAILABLE','TASK_CANCELLED','DEADLINE_EXCEEDED','WORKER_LOST')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (run_id, fencing_generation),
    UNIQUE (run_id, lease_token_sha256),
    UNIQUE (run_id, attempt_id, fencing_generation),
    UNIQUE (dispatch_id, run_id, attempt_id, worker_id, fencing_generation, lease_token_sha256),
    UNIQUE (attempt_id, run_id, fencing_generation, state),
    CONSTRAINT attempt_terminal_shape CHECK ((
        (state IN ('LEASED','RUNNING') AND finished_at IS NULL AND terminal_message_id IS NULL
            AND exit_code IS NULL AND failure_kind IS NULL) OR
        (state NOT IN ('LEASED','RUNNING') AND finished_at IS NOT NULL AND terminal_message_id IS NOT NULL AND (
            (state = 'SUCCEEDED' AND exit_code = 0 AND failure_kind IS NULL AND started_at IS NOT NULL) OR
            (state = 'FAILED' AND failure_kind IN ('EXECUTION_FAILURE','RUNTIME_UNAVAILABLE')
                AND (exit_code IS NULL OR exit_code <> 0)) OR
            (state = 'CANCELLED' AND failure_kind = 'TASK_CANCELLED') OR
            (state = 'TIMED_OUT' AND failure_kind = 'DEADLINE_EXCEEDED') OR
            (state = 'LOST' AND failure_kind = 'WORKER_LOST' AND exit_code IS NULL)
        ))
    ) IS TRUE),
    CONSTRAINT attempt_phase_time CHECK ((state <> 'RUNNING' OR started_at IS NOT NULL)
        AND (state <> 'LEASED' OR started_at IS NULL)),
    CHECK (isfinite(created_at)),
    CHECK (accepted_at IS NULL OR isfinite(accepted_at)),
    CHECK (started_at IS NULL OR isfinite(started_at)),
    CHECK (finished_at IS NULL OR isfinite(finished_at))
);
CREATE UNIQUE INDEX one_live_attempt_per_run ON crawler.run_attempts(run_id)
    WHERE state IN ('LEASED','RUNNING');

ALTER TABLE crawler.runs ADD CONSTRAINT run_current_assignment_fk
    FOREIGN KEY (run_id, active_attempt_id, fencing_generation)
    REFERENCES crawler.run_attempts(run_id, attempt_id, fencing_generation)
    DEFERRABLE INITIALLY DEFERRED;

CREATE TABLE crawler.outbox_messages (
    dispatch_id uuid PRIMARY KEY,
    message_id uuid NOT NULL UNIQUE,
    run_id uuid NOT NULL,
    attempt_id uuid NOT NULL,
    worker_id text NOT NULL,
    fencing_generation bigint NOT NULL CHECK (fencing_generation > 0),
    lease_token_sha256 text NOT NULL CHECK (lease_token_sha256 ~ '^[0-9a-f]{64}$'),
    task_payload jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    published_at timestamptz,
    publication_attempts bigint NOT NULL DEFAULT 0 CHECK (publication_attempts >= 0),
    CONSTRAINT outbox_assignment_fk FOREIGN KEY
        (dispatch_id, run_id, attempt_id, worker_id, fencing_generation, lease_token_sha256)
        REFERENCES crawler.run_attempts
        (dispatch_id, run_id, attempt_id, worker_id, fencing_generation, lease_token_sha256),
    UNIQUE (dispatch_id, run_id, attempt_id, fencing_generation),
    CONSTRAINT outbox_v2_binding CHECK ((
        jsonb_typeof(task_payload) = 'object' AND
        task_payload->>'schema' = 'crawler.task.v2' AND
        task_payload->>'run_id' = run_id::text AND
        task_payload->>'attempt_id' = attempt_id::text AND
        task_payload->>'dispatch_id' = dispatch_id::text AND
        task_payload->>'message_id' = dispatch_id::text AND
        task_payload->>'worker_id' = worker_id AND
        jsonb_typeof(task_payload->'fencing_generation') = 'number' AND
        task_payload->'fencing_generation' = to_jsonb(fencing_generation) AND
        jsonb_typeof(task_payload->'lease_token') = 'string' AND
        length(task_payload->>'lease_token') BETWEEN 16 AND 256 AND
        encode(sha256(convert_to(task_payload->>'lease_token','UTF8')),'hex') = lease_token_sha256
    ) IS TRUE),
    CHECK (isfinite(created_at)),
    CHECK (published_at IS NULL OR isfinite(published_at))
);
CREATE INDEX outbox_unpublished ON crawler.outbox_messages(created_at, dispatch_id)
    WHERE published_at IS NULL;

-- Assignment and Outbox cannot commit separately. Pending/queued Runs without
-- an assignment remain valid. Insert Run -> reserve generation -> Attempt -> Outbox.
ALTER TABLE crawler.run_attempts ADD CONSTRAINT attempt_requires_outbox_fk
    FOREIGN KEY (dispatch_id, run_id, attempt_id, fencing_generation)
    REFERENCES crawler.outbox_messages(dispatch_id, run_id, attempt_id, fencing_generation)
    DEFERRABLE INITIALLY DEFERRED;

CREATE TABLE crawler.dispatch_resolutions (
    dispatch_id uuid PRIMARY KEY,
    run_id uuid NOT NULL,
    attempt_id uuid NOT NULL,
    fencing_generation bigint NOT NULL,
    commit_id uuid NOT NULL UNIQUE,
    outcome text NOT NULL CHECK (outcome IN ('terminal','superseded')),
    terminal_status text,
    replacement_attempt_id uuid,
    replacement_generation bigint,
    committed_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK (isfinite(committed_at)),
    CONSTRAINT resolution_outbox_fk FOREIGN KEY (dispatch_id, run_id, attempt_id, fencing_generation)
        REFERENCES crawler.outbox_messages(dispatch_id, run_id, attempt_id, fencing_generation),
    CONSTRAINT resolution_shape CHECK ((
        (outcome = 'terminal' AND terminal_status IN ('SUCCEEDED','FAILED','CANCELLED','TIMED_OUT','LOST')
            AND replacement_attempt_id IS NULL AND replacement_generation IS NULL) OR
        (outcome = 'superseded' AND terminal_status IS NULL AND replacement_attempt_id IS NOT NULL
            AND replacement_generation > fencing_generation)
    ) IS TRUE),
    CONSTRAINT resolution_terminal_fk FOREIGN KEY (attempt_id, run_id, fencing_generation, terminal_status)
        REFERENCES crawler.run_attempts(attempt_id, run_id, fencing_generation, state),
    CONSTRAINT resolution_replacement_fk FOREIGN KEY (run_id, replacement_attempt_id, replacement_generation)
        REFERENCES crawler.run_attempts(run_id, attempt_id, fencing_generation)
);

CREATE FUNCTION crawler.guard_run() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog, crawler AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.fencing_generation <> 0 OR NEW.active_attempt_id IS NOT NULL OR NEW.state NOT IN ('PENDING','QUEUED') THEN
            RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='run must start unassigned';
        END IF;
        RETURN NEW;
    END IF;
    IF (NEW.run_id,NEW.project_version_id,NEW.created_at) IS DISTINCT FROM (OLD.run_id,OLD.project_version_id,OLD.created_at)
       OR (OLD.state IN ('SUCCEEDED','FAILED','CANCELLED','TIMED_OUT','LOST') AND NEW IS DISTINCT FROM OLD)
       OR (OLD.cancel_requested_at IS NOT NULL AND NEW.cancel_requested_at IS DISTINCT FROM OLD.cancel_requested_at) THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='run identity terminal or cancellation is immutable';
    END IF;
    IF NEW.fencing_generation < OLD.fencing_generation
       OR (NEW.fencing_generation = OLD.fencing_generation AND NEW.active_attempt_id IS DISTINCT FROM OLD.active_attempt_id)
       OR (NEW.fencing_generation > OLD.fencing_generation AND
           (NEW.fencing_generation::numeric <> OLD.fencing_generation::numeric + 1 OR
            NEW.active_attempt_id IS NOT DISTINCT FROM OLD.active_attempt_id)) THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='invalid fencing succession';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_run BEFORE INSERT OR UPDATE ON crawler.runs FOR EACH ROW EXECUTE FUNCTION crawler.guard_run();

CREATE FUNCTION crawler.guard_attempt() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog, crawler AS $$
DECLARE parent crawler.runs%ROWTYPE;
BEGIN
    SELECT * INTO STRICT parent FROM crawler.runs WHERE run_id=NEW.run_id FOR UPDATE;
    IF TG_OP = 'UPDATE' THEN
        IF (NEW.run_id,NEW.attempt_id,NEW.dispatch_id,NEW.worker_id,NEW.fencing_generation,NEW.lease_token_sha256,NEW.created_at)
            IS DISTINCT FROM (OLD.run_id,OLD.attempt_id,OLD.dispatch_id,OLD.worker_id,OLD.fencing_generation,OLD.lease_token_sha256,OLD.created_at)
            OR (OLD.state NOT IN ('LEASED','RUNNING') AND NEW IS DISTINCT FROM OLD)
            OR (OLD.state = 'RUNNING' AND NEW.state = 'LEASED') THEN
            RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='attempt identity or terminal is immutable';
        END IF;
        IF NEW IS NOT DISTINCT FROM OLD THEN RETURN NEW; END IF;
        IF NEW.lease_expires_at < OLD.lease_expires_at OR
           (NEW.lease_expires_at <> OLD.lease_expires_at AND OLD.lease_expires_at <= clock_timestamp()) THEN
            RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='invalid lease renewal';
        END IF;
    ELSIF NEW.state <> 'LEASED' THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='attempt must start leased';
    END IF;
    IF parent.active_attempt_id IS DISTINCT FROM NEW.attempt_id OR parent.fencing_generation <> NEW.fencing_generation
        OR parent.state NOT IN ('LEASED','RUNNING','QUEUED') THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='attempt is not current assignment';
    END IF;
    IF NEW.state <> 'LOST' AND NEW.lease_expires_at <= clock_timestamp() THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='lease expired for state write';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_attempt BEFORE INSERT OR UPDATE ON crawler.run_attempts
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_attempt();

CREATE FUNCTION crawler.guard_outbox() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog, crawler AS $$
BEGIN
    IF (NEW.dispatch_id,NEW.message_id,NEW.run_id,NEW.attempt_id,NEW.worker_id,NEW.fencing_generation,
        NEW.lease_token_sha256,NEW.task_payload,NEW.created_at)
        IS DISTINCT FROM (OLD.dispatch_id,OLD.message_id,OLD.run_id,OLD.attempt_id,OLD.worker_id,OLD.fencing_generation,
        OLD.lease_token_sha256,OLD.task_payload,OLD.created_at) OR NEW.publication_attempts < OLD.publication_attempts
        OR (OLD.published_at IS NOT NULL AND NEW.published_at IS DISTINCT FROM OLD.published_at) THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='outbox intent is immutable';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_outbox BEFORE UPDATE ON crawler.outbox_messages
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_outbox();

CREATE FUNCTION crawler.guard_resolution() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog, crawler AS $$
BEGIN
    IF NEW IS DISTINCT FROM OLD THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='dispatch resolution is immutable';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_resolution BEFORE UPDATE ON crawler.dispatch_resolutions
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_resolution();

REVOKE ALL ON ALL TABLES IN SCHEMA crawler FROM PUBLIC;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA crawler FROM PUBLIC;
