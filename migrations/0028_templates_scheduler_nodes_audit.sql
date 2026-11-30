-- Forward-only S5 trusted task template catalog, expired-lease reconciliation, and unified audit read grants.
CREATE TABLE crawler.task_template_catalog (
    template_id text PRIMARY KEY CHECK(template_id ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$'),
    project_version_id text NOT NULL REFERENCES crawler.project_versions(project_version_id),
    runtime_profile_id text NOT NULL REFERENCES crawler.runtime_profiles(profile_id),
    worker_id text NOT NULL REFERENCES crawler.workers(worker_id),
    interpreter_path text NOT NULL CHECK(length(interpreter_path) BETWEEN 1 AND 512),
    script_path text NOT NULL CHECK(script_path ~ '^[A-Za-z0-9._/-]{1,128}\.(py|js|mjs|cjs)$'),
    workdir text NOT NULL DEFAULT '.' CHECK(length(workdir) BETWEEN 1 AND 256),
    timeout_sec integer NOT NULL CHECK(timeout_sec BETWEEN 10 AND 3600),
    initial_enabled boolean NOT NULL DEFAULT true,
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);

CREATE TABLE crawler.task_template_state_events (
    event_id uuid PRIMARY KEY,
    template_id text NOT NULL REFERENCES crawler.task_template_catalog(template_id),
    enabled boolean NOT NULL,
    note text NOT NULL CHECK(length(note) BETWEEN 1 AND 256),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);

CREATE TABLE crawler.operations_hub_audit (
    event_id uuid PRIMARY KEY,
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    action text NOT NULL CHECK(action IN (
        'template.catalog.created','template.catalog.replayed',
        'template.catalog.state_changed','template.catalog.state.replayed',
        'schedule.due.swept','schedule.due.replayed',
        'run.expired.reconciled','run.expired.replayed')),
    resource_id text NOT NULL CHECK(length(resource_id) BETWEEN 1 AND 128),
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TRIGGER guard_task_template_catalog BEFORE UPDATE OR DELETE ON crawler.task_template_catalog
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_task_template_state_events BEFORE UPDATE OR DELETE ON crawler.task_template_state_events
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_operations_hub_audit BEFORE UPDATE OR DELETE ON crawler.operations_hub_audit
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();

CREATE FUNCTION crawler.reconcile_expired_attempt(
    p_dispatch uuid, p_message uuid, p_commit uuid, p_min_expired_seconds integer
) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog,crawler AS $$
DECLARE
    v_run uuid;
    v_attempt uuid;
    v_generation bigint;
    v_accepted timestamptz;
BEGIN
    IF p_dispatch IS NULL OR p_message IS NULL OR p_commit IS NULL
       OR p_min_expired_seconds IS NULL OR p_min_expired_seconds NOT BETWEEN 60 AND 86400 THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='expired attempt reconcile input invalid';
    END IF;
    SELECT r.run_id, a.attempt_id, a.fencing_generation, a.accepted_at
      INTO v_run, v_attempt, v_generation, v_accepted
    FROM crawler.runs r
    JOIN crawler.run_attempts a ON a.attempt_id=r.active_attempt_id AND a.run_id=r.run_id
    WHERE a.dispatch_id=p_dispatch
      AND r.state='LEASED'
      AND a.state='LEASED'
      AND a.started_at IS NULL
      AND a.finished_at IS NULL
      AND a.lease_expires_at <= clock_timestamp() - make_interval(secs => p_min_expired_seconds)
    FOR UPDATE OF r, a;
    IF NOT FOUND THEN
        RETURN false;
    END IF;
    IF v_accepted IS NOT NULL THEN
        PERFORM crawler.commit_terminal_resolution(p_dispatch, p_message, 'LOST', NULL, 'WORKER_LOST', p_commit);
    ELSE
        UPDATE crawler.run_attempts
           SET state='LOST', finished_at=clock_timestamp(),
               terminal_message_id=p_message, exit_code=NULL, failure_kind='WORKER_LOST'
         WHERE attempt_id=v_attempt AND state='LEASED' AND finished_at IS NULL
           AND lease_expires_at <= clock_timestamp();
        UPDATE crawler.runs
           SET state='LOST', finished_at=clock_timestamp()
         WHERE run_id=v_run AND active_attempt_id=v_attempt
           AND fencing_generation=v_generation AND state='LEASED';
        INSERT INTO crawler.dispatch_resolutions(
            dispatch_id, run_id, attempt_id, fencing_generation, commit_id, outcome, terminal_status)
        VALUES(p_dispatch, v_run, v_attempt, v_generation, p_commit, 'terminal', 'LOST');
    END IF;
    RETURN true;
END $$;

REVOKE ALL ON TABLE crawler.task_template_catalog,crawler.task_template_state_events,
    crawler.operations_hub_audit
    FROM PUBLIC,crawler_migrator,crawler_gateway,crawler_relay,crawler_registry;
GRANT SELECT,INSERT ON TABLE crawler.task_template_catalog,crawler.task_template_state_events,
    crawler.operations_hub_audit TO crawler_management;
GRANT SELECT ON TABLE crawler.management_audit TO crawler_management;
GRANT SELECT(trust_domain,created_by,created_at,updated_at) ON TABLE crawler.workers TO crawler_management;
GRANT SELECT(lease_expires_at,accepted_at,created_at) ON TABLE crawler.run_attempts TO crawler_management;
REVOKE ALL ON FUNCTION crawler.reconcile_expired_attempt(uuid,uuid,uuid,integer)
    FROM PUBLIC,crawler_migrator,crawler_gateway,crawler_relay,crawler_registry;
GRANT EXECUTE ON FUNCTION crawler.reconcile_expired_attempt(uuid,uuid,uuid,integer)
    TO crawler_management;
