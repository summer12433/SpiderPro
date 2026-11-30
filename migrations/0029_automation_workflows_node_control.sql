-- Forward-only S5/S8 worker state control, project version pointers, multi-step workflows, and automation audit.
CREATE TABLE crawler.worker_state_requests (
    event_id uuid PRIMARY KEY,
    worker_id text NOT NULL REFERENCES crawler.workers(worker_id),
    status text NOT NULL CHECK(status IN ('ACTIVE','DISABLED')),
    note text NOT NULL CHECK(length(note) BETWEEN 1 AND 256),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);

CREATE TABLE crawler.project_version_pointers (
    pointer_id uuid PRIMARY KEY,
    project_id text NOT NULL CHECK(project_id ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$'),
    pointer_tag text NOT NULL CHECK(pointer_tag IN ('production','staging','canary')),
    project_version_id text NOT NULL REFERENCES crawler.project_versions(project_version_id),
    note text NOT NULL CHECK(length(note) BETWEEN 1 AND 256),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    pointed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);

CREATE TABLE crawler.workflows (
    workflow_id text PRIMARY KEY CHECK(workflow_id ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$'),
    name text NOT NULL CHECK(length(name) BETWEEN 1 AND 128),
    steps_json jsonb NOT NULL CHECK(jsonb_typeof(steps_json)='array' AND jsonb_array_length(steps_json) BETWEEN 1 AND 10),
    initial_enabled boolean NOT NULL DEFAULT true,
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);

CREATE TABLE crawler.workflow_step_runs (
    step_run_id uuid PRIMARY KEY,
    workflow_run_id uuid NOT NULL,
    workflow_id text NOT NULL REFERENCES crawler.workflows(workflow_id),
    step_index integer NOT NULL CHECK(step_index BETWEEN 0 AND 9),
    step_name text NOT NULL CHECK(length(step_name) BETWEEN 1 AND 128),
    template_id text NOT NULL CHECK(template_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    worker_id text NOT NULL REFERENCES crawler.workers(worker_id),
    run_id uuid NOT NULL REFERENCES crawler.runs(run_id),
    attempt_id uuid NOT NULL,
    dispatch_id uuid NOT NULL REFERENCES crawler.dispatch_admissions(dispatch_id),
    fencing_generation bigint NOT NULL CHECK(fencing_generation > 0),
    trigger_source text NOT NULL CHECK(trigger_source IN ('MANUAL','WEBHOOK','STEP_ADVANCE')),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    dispatched_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256),
    UNIQUE(workflow_run_id,step_index),
    FOREIGN KEY(run_id,attempt_id,fencing_generation)
        REFERENCES crawler.run_attempts(run_id,attempt_id,fencing_generation)
);

CREATE TABLE crawler.automation_workflow_audit (
    event_id uuid PRIMARY KEY,
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    action text NOT NULL CHECK(action IN (
        'worker.state.changed','worker.state.replayed',
        'project.pointer.updated','project.pointer.replayed',
        'workflow.created','workflow.replayed',
        'workflow.step.dispatched','workflow.step.replayed',
        'automation.tick.executed')),
    resource_id text NOT NULL CHECK(length(resource_id) BETWEEN 1 AND 128),
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TRIGGER guard_worker_state_requests BEFORE UPDATE OR DELETE ON crawler.worker_state_requests
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_project_version_pointers BEFORE UPDATE OR DELETE ON crawler.project_version_pointers
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_workflows BEFORE UPDATE OR DELETE ON crawler.workflows
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_workflow_step_runs BEFORE UPDATE OR DELETE ON crawler.workflow_step_runs
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_automation_workflow_audit BEFORE UPDATE OR DELETE ON crawler.automation_workflow_audit
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();

CREATE FUNCTION crawler.set_worker_registry_status(
    p_worker_id text, p_status text, p_actor_id text, p_event_id uuid
) RETURNS text LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog,crawler AS $$
DECLARE
    v_action text;
BEGIN
    IF p_worker_id IS NULL OR p_status NOT IN ('ACTIVE','DISABLED')
       OR p_actor_id IS NULL OR p_actor_id !~ '^[A-Za-z0-9._:@/-]{1,128}$'
       OR p_event_id IS NULL THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='worker status update input invalid';
    END IF;
    UPDATE crawler.workers
       SET status=p_status, updated_at=clock_timestamp()
     WHERE worker_id=p_worker_id;
    IF NOT FOUND THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='worker not found';
    END IF;
    v_action := CASE WHEN p_status='ACTIVE' THEN 'worker.registry.enabled' ELSE 'worker.registry.disabled' END;
    INSERT INTO crawler.audit_events(event_id,occurred_at,actor_kind,actor_id,action,outcome,worker_id)
    VALUES(p_event_id,clock_timestamp(),'operator',p_actor_id,v_action,'accepted',p_worker_id);
    RETURN p_status;
END $$;

REVOKE ALL ON TABLE crawler.worker_state_requests,crawler.project_version_pointers,
    crawler.workflows,crawler.workflow_step_runs,crawler.automation_workflow_audit
    FROM PUBLIC,crawler_migrator,crawler_gateway,crawler_relay,crawler_registry;
GRANT SELECT,INSERT ON TABLE crawler.worker_state_requests,crawler.project_version_pointers,
    crawler.workflows,crawler.workflow_step_runs,crawler.automation_workflow_audit
    TO crawler_management;
REVOKE ALL ON FUNCTION crawler.set_worker_registry_status(text,text,text,uuid)
    FROM PUBLIC,crawler_migrator,crawler_gateway,crawler_relay,crawler_registry;
GRANT EXECUTE ON FUNCTION crawler.set_worker_registry_status(text,text,text,uuid)
    TO crawler_management;
