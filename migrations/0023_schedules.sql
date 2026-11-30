-- Forward-only S5 append-only schedule definitions, state transitions, and trigger receipts.
-- Triggering a schedule still admits runs exclusively through commit_dispatch_admission.
CREATE TABLE crawler.schedules (
    schedule_id text PRIMARY KEY CHECK(schedule_id ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$'),
    template_id text NOT NULL CHECK(template_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    project_version_id text NOT NULL CHECK(length(project_version_id) BETWEEN 1 AND 256),
    worker_id text NOT NULL REFERENCES crawler.workers(worker_id),
    trigger_kind text NOT NULL CHECK(trigger_kind IN ('ONCE','INTERVAL','CRON')),
    cron_expr text CHECK(cron_expr IS NULL OR length(cron_expr) BETWEEN 9 AND 128),
    interval_seconds integer CHECK(interval_seconds IS NULL OR interval_seconds BETWEEN 10 AND 604800),
    once_at timestamptz,
    timezone text NOT NULL CHECK(timezone ~ '^[A-Za-z0-9_+./-]{1,64}$'),
    overlap_policy text NOT NULL CHECK(overlap_policy IN ('SKIP','ALLOW')),
    max_retries integer NOT NULL CHECK(max_retries BETWEEN 0 AND 10),
    initial_enabled boolean NOT NULL,
    initial_next_run_at timestamptz,
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256),
    CHECK((trigger_kind='ONCE' AND once_at IS NOT NULL AND interval_seconds IS NULL AND cron_expr IS NULL)
       OR (trigger_kind='INTERVAL' AND interval_seconds IS NOT NULL AND once_at IS NULL AND cron_expr IS NULL)
       OR (trigger_kind='CRON' AND cron_expr IS NOT NULL AND once_at IS NULL AND interval_seconds IS NULL)),
    CHECK((initial_enabled AND initial_next_run_at IS NOT NULL)
       OR (NOT initial_enabled AND initial_next_run_at IS NULL))
);

CREATE TABLE crawler.schedule_state_events (
    event_id uuid PRIMARY KEY,
    schedule_id text NOT NULL REFERENCES crawler.schedules(schedule_id),
    enabled boolean NOT NULL,
    next_run_at timestamptz,
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256),
    CHECK((enabled AND next_run_at IS NOT NULL) OR (NOT enabled AND next_run_at IS NULL))
);

CREATE TABLE crawler.schedule_triggers (
    trigger_id uuid PRIMARY KEY,
    schedule_id text NOT NULL REFERENCES crawler.schedules(schedule_id),
    trigger_source text NOT NULL CHECK(trigger_source IN ('MANUAL','DUE')),
    outcome text NOT NULL CHECK(outcome IN ('TRIGGERED','SKIPPED_OVERLAP')),
    scheduled_for timestamptz NOT NULL,
    next_run_at timestamptz,
    run_id uuid REFERENCES crawler.runs(run_id),
    attempt_id uuid,
    dispatch_id uuid REFERENCES crawler.dispatch_admissions(dispatch_id),
    worker_id text NOT NULL REFERENCES crawler.workers(worker_id),
    fencing_generation bigint CHECK(fencing_generation IS NULL OR fencing_generation > 0),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    triggered_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256),
    FOREIGN KEY(run_id,attempt_id,fencing_generation)
        REFERENCES crawler.run_attempts(run_id,attempt_id,fencing_generation),
    CHECK((outcome='TRIGGERED' AND run_id IS NOT NULL AND attempt_id IS NOT NULL
           AND dispatch_id IS NOT NULL AND fencing_generation IS NOT NULL)
       OR (outcome='SKIPPED_OVERLAP' AND run_id IS NULL AND attempt_id IS NULL
           AND dispatch_id IS NULL AND fencing_generation IS NULL))
);

CREATE TABLE crawler.schedule_audit (
    event_id uuid PRIMARY KEY,
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    action text NOT NULL CHECK(action IN (
        'schedule.created','schedule.replayed','schedule.enabled','schedule.paused',
        'schedule.state.replayed','schedule.triggered','schedule.trigger.skipped',
        'schedule.trigger.replayed')),
    schedule_id text NOT NULL REFERENCES crawler.schedules(schedule_id),
    trigger_id uuid REFERENCES crawler.schedule_triggers(trigger_id),
    run_id uuid REFERENCES crawler.runs(run_id),
    dispatch_id uuid REFERENCES crawler.dispatch_admissions(dispatch_id),
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TRIGGER guard_schedules BEFORE UPDATE OR DELETE ON crawler.schedules
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_schedule_state_events BEFORE UPDATE OR DELETE ON crawler.schedule_state_events
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_schedule_triggers BEFORE UPDATE OR DELETE ON crawler.schedule_triggers
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_schedule_audit BEFORE UPDATE OR DELETE ON crawler.schedule_audit
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();

REVOKE ALL ON TABLE crawler.schedules,crawler.schedule_state_events,
    crawler.schedule_triggers,crawler.schedule_audit
    FROM PUBLIC,crawler_migrator,crawler_gateway,crawler_relay,crawler_registry;
GRANT SELECT,INSERT ON TABLE crawler.schedules,crawler.schedule_state_events,
    crawler.schedule_triggers,crawler.schedule_audit TO crawler_management;
