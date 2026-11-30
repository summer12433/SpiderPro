-- Forward-only S9 TaskPyro 100% full-parity ledgers:
-- 1) Env Web Shell & Admin/Proxy/Offline-Wheel revisions
-- 2) Git repository project configs & Python version installs
-- 3) Workflow external HTTP webhooks & Log retention cleanups
-- 4) AI Assistant configs/messages, Feishu/DingTalk/WeCom Bot configs, and SMTP email configs

CREATE TABLE crawler.platform_env_admin_revisions (
    revision_id uuid PRIMARY KEY,
    profile_id text NOT NULL REFERENCES crawler.runtime_profiles(profile_id),
    action text NOT NULL CHECK(action IN ('UPDATE','DELETE','OFFLINE_PKG')),
    display_note text NOT NULL DEFAULT '' CHECK(length(display_note) <= 256),
    http_proxy text NOT NULL DEFAULT '' CHECK(length(http_proxy) <= 256),
    offline_filename text NOT NULL DEFAULT '' CHECK(length(offline_filename) <= 256),
    offline_sha256 text NOT NULL DEFAULT '' CHECK(offline_sha256 = '' OR offline_sha256 ~ '^[0-9a-f]{64}$'),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);
CREATE INDEX idx_platform_env_admin_revisions_lookup
    ON crawler.platform_env_admin_revisions(profile_id, recorded_at DESC, revision_id DESC);

CREATE TABLE crawler.platform_env_shell_executions (
    exec_id uuid PRIMARY KEY,
    profile_id text NOT NULL REFERENCES crawler.runtime_profiles(profile_id),
    worker_id text NOT NULL CHECK(worker_id ~ '^[A-Za-z0-9._-]{1,128}$'),
    command_text text NOT NULL CHECK(length(command_text) BETWEEN 1 AND 512),
    exit_code integer NOT NULL,
    output_text text NOT NULL CHECK(length(output_text) <= 16384),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    executed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);

CREATE TABLE crawler.platform_git_project_configs (
    revision_id uuid PRIMARY KEY,
    project_id text NOT NULL CHECK(project_id ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$'),
    source_kind text NOT NULL CHECK(source_kind IN ('zip','git')),
    repo_url text NOT NULL DEFAULT '' CHECK(length(repo_url) <= 512),
    branch text NOT NULL DEFAULT 'main' CHECK(length(branch) BETWEEN 1 AND 128),
    workdir text NOT NULL DEFAULT '/' CHECK(length(workdir) BETWEEN 1 AND 128),
    description text NOT NULL DEFAULT '' CHECK(length(description) <= 512),
    tags_json jsonb NOT NULL DEFAULT '[]'::jsonb CHECK(jsonb_typeof(tags_json)='array'),
    auto_pull_enabled boolean NOT NULL DEFAULT false,
    pull_interval_minutes integer NOT NULL DEFAULT 60 CHECK(pull_interval_minutes BETWEEN 5 AND 10080),
    auth_username text NOT NULL DEFAULT '' CHECK(length(auth_username) <= 128),
    auth_secret text NOT NULL DEFAULT '' CHECK(length(auth_secret) <= 512),
    last_version_id text NOT NULL DEFAULT '' CHECK(length(last_version_id) <= 160),
    action text NOT NULL CHECK(action IN ('UPSERT','DELETE')),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);
CREATE INDEX idx_platform_git_project_configs_lookup
    ON crawler.platform_git_project_configs(project_id, recorded_at DESC, revision_id DESC);

CREATE TABLE crawler.platform_python_version_installs (
    install_id uuid PRIMARY KEY,
    version_spec text NOT NULL CHECK(version_spec ~ '^3\.[0-9]{1,2}(\.[0-9]{1,2})?$'),
    worker_id text NOT NULL CHECK(worker_id ~ '^[A-Za-z0-9._-]{1,128}$'),
    executable_path text NOT NULL CHECK(length(executable_path) BETWEEN 1 AND 512),
    is_default boolean NOT NULL DEFAULT false,
    status text NOT NULL CHECK(status IN ('READY','INSTALLING','REMOVED')),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);

CREATE TABLE crawler.platform_workflow_webhooks (
    hook_id uuid PRIMARY KEY,
    workflow_id text NOT NULL CHECK(workflow_id ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$'),
    enabled boolean NOT NULL DEFAULT true,
    token_sha256 text NOT NULL CHECK(token_sha256 ~ '^[0-9a-f]{64}$'),
    token_preview text NOT NULL CHECK(length(token_preview) <= 32),
    action text NOT NULL CHECK(action IN ('ROTATE','DISABLE','TRIGGER')),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);
CREATE INDEX idx_platform_workflow_webhooks_lookup
    ON crawler.platform_workflow_webhooks(workflow_id, recorded_at DESC, hook_id DESC);

CREATE TABLE crawler.platform_log_cleanups (
    cleanup_id uuid PRIMARY KEY,
    retention_days integer NOT NULL CHECK(retention_days BETWEEN 0 AND 3650),
    auto_clean_enabled boolean NOT NULL DEFAULT true,
    target_task text NOT NULL DEFAULT '' CHECK(length(target_task) <= 128),
    purged_before timestamptz NOT NULL DEFAULT clock_timestamp(),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);

CREATE TABLE crawler.platform_ai_configs (
    revision_id uuid PRIMARY KEY,
    provider text NOT NULL CHECK(provider IN ('deepseek','zhipu','openai')),
    model_name text NOT NULL CHECK(length(model_name) BETWEEN 1 AND 128),
    base_url text NOT NULL CHECK(length(base_url) BETWEEN 1 AND 512),
    api_key_secret text NOT NULL DEFAULT '' CHECK(length(api_key_secret) <= 512),
    thinking_mode boolean NOT NULL DEFAULT false,
    is_active boolean NOT NULL DEFAULT true,
    action text NOT NULL CHECK(action IN ('UPSERT','DELETE')),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);

CREATE TABLE crawler.platform_bot_configs (
    revision_id uuid PRIMARY KEY,
    platform text NOT NULL CHECK(platform IN ('feishu','dingtalk','wecom')),
    enabled boolean NOT NULL DEFAULT false,
    app_id text NOT NULL DEFAULT '' CHECK(length(app_id) <= 256),
    app_secret text NOT NULL DEFAULT '' CHECK(length(app_secret) <= 512),
    webhook_url text NOT NULL DEFAULT '' CHECK(length(webhook_url) <= 512),
    model_provider text NOT NULL DEFAULT 'deepseek' CHECK(model_provider IN ('deepseek','zhipu','openai')),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);

CREATE TABLE crawler.platform_ai_messages (
    message_id uuid PRIMARY KEY,
    session_id text NOT NULL CHECK(session_id ~ '^[A-Za-z0-9._-]{1,64}$'),
    role text NOT NULL CHECK(role IN ('user','assistant')),
    content text NOT NULL CHECK(length(content) BETWEEN 1 AND 16384),
    provider text NOT NULL DEFAULT 'builtin' CHECK(length(provider) <= 64),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX idx_platform_ai_messages_session
    ON crawler.platform_ai_messages(session_id, created_at ASC);

CREATE TABLE crawler.platform_smtp_configs (
    revision_id uuid PRIMARY KEY,
    enabled boolean NOT NULL DEFAULT false,
    smtp_host text NOT NULL DEFAULT '' CHECK(length(smtp_host) <= 256),
    smtp_port integer NOT NULL DEFAULT 465 CHECK(smtp_port BETWEEN 1 AND 65535),
    smtp_user text NOT NULL DEFAULT '' CHECK(length(smtp_user) <= 256),
    smtp_password text NOT NULL DEFAULT '' CHECK(length(smtp_password) <= 512),
    from_email text NOT NULL DEFAULT '' CHECK(length(from_email) <= 256),
    to_emails text NOT NULL DEFAULT '' CHECK(length(to_emails) <= 1024),
    use_tls boolean NOT NULL DEFAULT true,
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);

CREATE TRIGGER guard_platform_env_admin_revisions BEFORE UPDATE OR DELETE ON crawler.platform_env_admin_revisions
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_platform_env_shell_executions BEFORE UPDATE OR DELETE ON crawler.platform_env_shell_executions
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_platform_git_project_configs BEFORE UPDATE OR DELETE ON crawler.platform_git_project_configs
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_platform_python_version_installs BEFORE UPDATE OR DELETE ON crawler.platform_python_version_installs
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_platform_workflow_webhooks BEFORE UPDATE OR DELETE ON crawler.platform_workflow_webhooks
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_platform_log_cleanups BEFORE UPDATE OR DELETE ON crawler.platform_log_cleanups
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_platform_ai_configs BEFORE UPDATE OR DELETE ON crawler.platform_ai_configs
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_platform_bot_configs BEFORE UPDATE OR DELETE ON crawler.platform_bot_configs
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_platform_ai_messages BEFORE UPDATE OR DELETE ON crawler.platform_ai_messages
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_platform_smtp_configs BEFORE UPDATE OR DELETE ON crawler.platform_smtp_configs
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();

REVOKE ALL ON TABLE
    crawler.platform_env_admin_revisions,
    crawler.platform_env_shell_executions,
    crawler.platform_git_project_configs,
    crawler.platform_python_version_installs,
    crawler.platform_workflow_webhooks,
    crawler.platform_log_cleanups,
    crawler.platform_ai_configs,
    crawler.platform_bot_configs,
    crawler.platform_ai_messages,
    crawler.platform_smtp_configs
    FROM PUBLIC,crawler_migrator,crawler_gateway,crawler_relay,crawler_registry;

GRANT SELECT,INSERT ON TABLE
    crawler.platform_env_admin_revisions,
    crawler.platform_env_shell_executions,
    crawler.platform_git_project_configs,
    crawler.platform_python_version_installs,
    crawler.platform_workflow_webhooks,
    crawler.platform_log_cleanups,
    crawler.platform_ai_configs,
    crawler.platform_bot_configs,
    crawler.platform_ai_messages,
    crawler.platform_smtp_configs
    TO crawler_management;
