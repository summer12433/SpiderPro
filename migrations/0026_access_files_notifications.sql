-- Forward-only S5 append-only resource ACL policies, isolated managed files, and notification channels/deliveries.
-- Never store plaintext tokens, passwords, or arbitrary host filesystem paths.
CREATE TABLE crawler.access_policies (
    policy_id text PRIMARY KEY CHECK(policy_id ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$'),
    subject_actor_id text NOT NULL CHECK(subject_actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    subject_role text NOT NULL CHECK(subject_role IN ('viewer','operator')),
    resource_kind text NOT NULL CHECK(resource_kind IN ('project','worker','runtime','schedule','file_namespace')),
    resource_id text NOT NULL CHECK(resource_id = '*' OR resource_id ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$'),
    permission text NOT NULL CHECK(permission IN ('read','execute','deploy','manage')),
    effect text NOT NULL CHECK(effect IN ('ALLOW','DENY')),
    initial_enabled boolean NOT NULL,
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256),
    CHECK(NOT (subject_role = 'viewer' AND effect = 'ALLOW' AND permission <> 'read'))
);

CREATE TABLE crawler.access_policy_state_events (
    event_id uuid PRIMARY KEY,
    policy_id text NOT NULL REFERENCES crawler.access_policies(policy_id),
    enabled boolean NOT NULL,
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);

CREATE TABLE crawler.managed_files (
    file_id uuid PRIMARY KEY,
    namespace text NOT NULL CHECK(namespace IN ('PROJECT_DATA','RUN_OUTPUT')),
    project_id text NOT NULL CHECK(project_id ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$'),
    run_id uuid REFERENCES crawler.runs(run_id),
    relative_path text NOT NULL CHECK(length(relative_path) BETWEEN 1 AND 256),
    content_type text NOT NULL CHECK(content_type IN ('text/plain','application/json','text/csv')),
    size_bytes integer NOT NULL CHECK(size_bytes BETWEEN 1 AND 65536),
    content_sha256 text NOT NULL CHECK(content_sha256 ~ '^[0-9a-f]{64}$'),
    content_text text NOT NULL CHECK(length(content_text) <= 65536),
    retention_days integer NOT NULL CHECK(retention_days BETWEEN 1 AND 365),
    initial_archived boolean NOT NULL DEFAULT false,
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256),
    CHECK((namespace='PROJECT_DATA' AND run_id IS NULL) OR (namespace='RUN_OUTPUT' AND run_id IS NOT NULL))
);

CREATE TABLE crawler.managed_file_state_events (
    event_id uuid PRIMARY KEY,
    file_id uuid NOT NULL REFERENCES crawler.managed_files(file_id),
    archived boolean NOT NULL,
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);

CREATE TABLE crawler.notification_channels (
    channel_id text PRIMARY KEY CHECK(channel_id ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$'),
    name text NOT NULL CHECK(length(name) BETWEEN 1 AND 128),
    channel_kind text NOT NULL CHECK(channel_kind IN ('WEBHOOK','WECOM','DINGTALK','FEISHU','SMTP')),
    target_ref text NOT NULL CHECK(length(target_ref) BETWEEN 1 AND 256),
    secret_ref text NOT NULL CHECK(secret_ref ~ '^secret://[A-Za-z0-9._/-]{1,120}$'),
    message_template text NOT NULL CHECK(length(message_template) BETWEEN 1 AND 512),
    max_retries integer NOT NULL CHECK(max_retries BETWEEN 0 AND 5),
    initial_enabled boolean NOT NULL,
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);

CREATE TABLE crawler.notification_channel_state_events (
    event_id uuid PRIMARY KEY,
    channel_id text NOT NULL REFERENCES crawler.notification_channels(channel_id),
    enabled boolean NOT NULL,
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);

CREATE TABLE crawler.notification_deliveries (
    delivery_id uuid PRIMARY KEY,
    channel_id text NOT NULL REFERENCES crawler.notification_channels(channel_id),
    alert_id uuid REFERENCES crawler.alert_events(alert_id),
    delivery_kind text NOT NULL CHECK(delivery_kind IN ('TEST','ALERT')),
    status text NOT NULL CHECK(status IN ('DELIVERED_LOCAL_SINK','SKIPPED_DISABLED')),
    attempts integer NOT NULL CHECK(attempts BETWEEN 1 AND 6),
    rendered_summary text NOT NULL CHECK(length(rendered_summary) BETWEEN 1 AND 512),
    payload_sha256 text NOT NULL CHECK(payload_sha256 ~ '^[0-9a-f]{64}$'),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    delivered_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);

CREATE TABLE crawler.platform_governance_audit (
    event_id uuid PRIMARY KEY,
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    domain text NOT NULL CHECK(domain IN ('access','files','notifications')),
    action text NOT NULL CHECK(length(action) BETWEEN 1 AND 64),
    resource_id text NOT NULL CHECK(length(resource_id) BETWEEN 1 AND 128),
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TRIGGER guard_access_policies BEFORE UPDATE OR DELETE ON crawler.access_policies
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_access_policy_state_events BEFORE UPDATE OR DELETE ON crawler.access_policy_state_events
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_managed_files BEFORE UPDATE OR DELETE ON crawler.managed_files
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_managed_file_state_events BEFORE UPDATE OR DELETE ON crawler.managed_file_state_events
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_notification_channels BEFORE UPDATE OR DELETE ON crawler.notification_channels
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_notification_channel_state_events BEFORE UPDATE OR DELETE ON crawler.notification_channel_state_events
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_notification_deliveries BEFORE UPDATE OR DELETE ON crawler.notification_deliveries
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_platform_governance_audit BEFORE UPDATE OR DELETE ON crawler.platform_governance_audit
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();

REVOKE ALL ON TABLE crawler.access_policies,crawler.access_policy_state_events,
    crawler.managed_files,crawler.managed_file_state_events,
    crawler.notification_channels,crawler.notification_channel_state_events,
    crawler.notification_deliveries,crawler.platform_governance_audit
    FROM PUBLIC,crawler_migrator,crawler_gateway,crawler_relay,crawler_registry;
GRANT SELECT,INSERT ON TABLE crawler.access_policies,crawler.access_policy_state_events,
    crawler.managed_files,crawler.managed_file_state_events,
    crawler.notification_channels,crawler.notification_channel_state_events,
    crawler.notification_deliveries,crawler.platform_governance_audit TO crawler_management;
