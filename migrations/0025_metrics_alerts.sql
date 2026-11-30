-- Forward-only S5 append-only alert rules, rule state transitions, evaluated alert events, and acknowledgements.
CREATE TABLE crawler.alert_rules (
    rule_id text PRIMARY KEY CHECK(rule_id ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$'),
    name text NOT NULL CHECK(length(name) BETWEEN 1 AND 128),
    condition_kind text NOT NULL CHECK(condition_kind IN ('RUN_FAILED','RUN_TIMED_OUT','RUN_NO_DATA','WORKER_OFFLINE','LEASED_BACKLOG')),
    threshold integer NOT NULL CHECK(threshold BETWEEN 1 AND 10000),
    window_minutes integer NOT NULL CHECK(window_minutes BETWEEN 1 AND 10080),
    severity text NOT NULL CHECK(severity IN ('INFO','WARNING','CRITICAL')),
    worker_id text REFERENCES crawler.workers(worker_id),
    project_id text CHECK(project_id IS NULL OR project_id ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$'),
    initial_enabled boolean NOT NULL,
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);

CREATE TABLE crawler.alert_rule_state_events (
    event_id uuid PRIMARY KEY,
    rule_id text NOT NULL REFERENCES crawler.alert_rules(rule_id),
    enabled boolean NOT NULL,
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);

CREATE TABLE crawler.alert_events (
    alert_id uuid PRIMARY KEY,
    rule_id text NOT NULL REFERENCES crawler.alert_rules(rule_id),
    status text NOT NULL CHECK(status IN ('FIRING','OK')),
    severity text NOT NULL CHECK(severity IN ('INFO','WARNING','CRITICAL')),
    observed_value integer NOT NULL CHECK(observed_value >= 0),
    threshold integer NOT NULL CHECK(threshold BETWEEN 1 AND 10000),
    summary text NOT NULL CHECK(length(summary) BETWEEN 1 AND 512),
    sample_run_id uuid REFERENCES crawler.runs(run_id),
    sample_worker_id text REFERENCES crawler.workers(worker_id),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    evaluated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256),
    CHECK((status='FIRING' AND observed_value >= threshold)
       OR (status='OK' AND observed_value < threshold))
);

CREATE TABLE crawler.alert_acknowledgements (
    ack_id uuid PRIMARY KEY,
    alert_id uuid NOT NULL UNIQUE REFERENCES crawler.alert_events(alert_id),
    note text NOT NULL CHECK(length(note) BETWEEN 1 AND 256),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    acknowledged_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);

CREATE TABLE crawler.alert_audit (
    event_id uuid PRIMARY KEY,
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    action text NOT NULL CHECK(action IN (
        'alert.rule.created','alert.rule.replayed','alert.rule.enabled','alert.rule.disabled',
        'alert.rule.state.replayed','alert.evaluated','alert.evaluate.replayed',
        'alert.acknowledged','alert.ack.replayed')),
    rule_id text NOT NULL REFERENCES crawler.alert_rules(rule_id),
    alert_id uuid REFERENCES crawler.alert_events(alert_id),
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TRIGGER guard_alert_rules BEFORE UPDATE OR DELETE ON crawler.alert_rules
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_alert_rule_state_events BEFORE UPDATE OR DELETE ON crawler.alert_rule_state_events
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_alert_events BEFORE UPDATE OR DELETE ON crawler.alert_events
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_alert_acknowledgements BEFORE UPDATE OR DELETE ON crawler.alert_acknowledgements
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_alert_audit BEFORE UPDATE OR DELETE ON crawler.alert_audit
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();

REVOKE ALL ON TABLE crawler.alert_rules,crawler.alert_rule_state_events,
    crawler.alert_events,crawler.alert_acknowledgements,crawler.alert_audit
    FROM PUBLIC,crawler_migrator,crawler_gateway,crawler_relay,crawler_registry;
GRANT SELECT,INSERT ON TABLE crawler.alert_rules,crawler.alert_rule_state_events,
    crawler.alert_events,crawler.alert_acknowledgements,crawler.alert_audit TO crawler_management;
