-- Forward-only S5 management API. No raw API credential/task/lease in ledgers.
DO $$ BEGIN
    IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname='crawler_management') THEN
        CREATE ROLE crawler_management NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION NOBYPASSRLS;
    END IF;
    IF EXISTS(SELECT 1 FROM pg_roles WHERE rolname='crawler_management' AND
        (rolcanlogin OR rolsuper OR rolcreatedb OR rolcreaterole OR rolinherit OR rolreplication OR rolbypassrls OR rolvaliduntil IS NOT NULL))
       OR EXISTS(SELECT 1 FROM pg_auth_members m JOIN pg_roles r ON r.oid=m.member WHERE r.rolname='crawler_management') THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='management role must be unprivileged NOLOGIN';
    END IF;
END $$;
GRANT USAGE ON SCHEMA crawler TO crawler_management;

CREATE TABLE crawler.management_requests (
    actor_id text NOT NULL CHECK (actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    key_sha256 text NOT NULL CHECK (key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK (request_sha256 ~ '^[0-9a-f]{64}$'),
    run_id uuid NOT NULL REFERENCES crawler.runs(run_id),
    attempt_id uuid NOT NULL,
    dispatch_id uuid NOT NULL REFERENCES crawler.dispatch_admissions(dispatch_id),
    worker_id text NOT NULL REFERENCES crawler.workers(worker_id),
    fencing_generation bigint NOT NULL CHECK (fencing_generation > 0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(actor_id,key_sha256),
    FOREIGN KEY(run_id,attempt_id,fencing_generation)
        REFERENCES crawler.run_attempts(run_id,attempt_id,fencing_generation)
);
CREATE TABLE crawler.management_audit (
    event_id uuid PRIMARY KEY,
    actor_id text NOT NULL CHECK (actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    action text NOT NULL CHECK (action IN ('run.created','run.replayed','run.cancel_requested')),
    run_id uuid NOT NULL REFERENCES crawler.runs(run_id),
    dispatch_id uuid NOT NULL REFERENCES crawler.dispatch_admissions(dispatch_id),
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE FUNCTION crawler.guard_management_append_only() RETURNS trigger LANGUAGE plpgsql
SET search_path=pg_catalog,crawler AS $$ BEGIN
    RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='management ledger is append-only';
END $$;
CREATE TRIGGER guard_management_requests BEFORE UPDATE OR DELETE ON crawler.management_requests
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_management_audit BEFORE UPDATE OR DELETE ON crawler.management_audit
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
REVOKE ALL ON TABLE crawler.management_requests,crawler.management_audit FROM PUBLIC,
    crawler_migrator,crawler_gateway,crawler_relay,crawler_registry;
GRANT SELECT,INSERT ON crawler.management_requests TO crawler_management;
GRANT INSERT ON crawler.management_audit TO crawler_management;
GRANT SELECT(worker_id,status) ON crawler.workers TO crawler_management;
GRANT SELECT(worker_id,not_before,not_after,revoked_at) ON crawler.worker_certificates TO crawler_management;
GRANT SELECT(worker_id,state,last_heartbeat_at) ON crawler.worker_presence TO crawler_management;
GRANT SELECT(run_id,project_version_id,state,fencing_generation,active_attempt_id,
    cancel_requested_at,created_at,finished_at) ON crawler.runs TO crawler_management;
GRANT SELECT(attempt_id,run_id,dispatch_id,worker_id,fencing_generation,state,started_at,
    finished_at,exit_code,failure_kind) ON crawler.run_attempts TO crawler_management;
GRANT SELECT(run_id,attempt_id,stream,seq,data,record_sha256) ON crawler.stream_records TO crawler_management;
GRANT EXECUTE ON FUNCTION crawler.commit_dispatch_admission(
    uuid,uuid,text,uuid,uuid,uuid,text,text,text,integer,jsonb
) TO crawler_management;
GRANT EXECUTE ON FUNCTION crawler.enqueue_operator_cancel_intent(uuid,text,uuid,uuid,text)
    TO crawler_management;
