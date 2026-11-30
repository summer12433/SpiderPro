-- Forward-only S5 append-only Runtime/Browser profile registry, state events, and Worker probes.
-- Probe verification runs still admit tasks exclusively through commit_dispatch_admission.
CREATE TABLE crawler.browser_profiles (
    browser_id text PRIMARY KEY CHECK(browser_id ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$'),
    worker_id text NOT NULL REFERENCES crawler.workers(worker_id),
    platform text NOT NULL CHECK(platform IN ('linux','windows')),
    kind text NOT NULL CHECK(kind IN ('chrome','chromium','cloakbrowser','custom')),
    protocol text NOT NULL CHECK(protocol IN ('cdp','webdriver','custom')),
    binary_path text NOT NULL CHECK(length(binary_path) BETWEEN 1 AND 1024),
    version text NOT NULL CHECK(length(version) BETWEEN 1 AND 128),
    driver_path text CHECK(driver_path IS NULL OR length(driver_path) BETWEEN 1 AND 1024),
    driver_version text CHECK(driver_version IS NULL OR length(driver_version) BETWEEN 1 AND 128),
    headful boolean NOT NULL,
    labels jsonb NOT NULL CHECK(jsonb_typeof(labels)='array'),
    profile_json jsonb NOT NULL CHECK(jsonb_typeof(profile_json)='object'),
    profile_sha256 text NOT NULL CHECK(profile_sha256 ~ '^[0-9a-f]{64}$'),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256),
    CHECK(protocol<>'webdriver' OR (driver_path IS NOT NULL AND driver_version IS NOT NULL))
);

CREATE TABLE crawler.runtime_profiles (
    profile_id text PRIMARY KEY CHECK(profile_id ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$'),
    worker_id text NOT NULL REFERENCES crawler.workers(worker_id),
    os text NOT NULL CHECK(os IN ('linux','windows')),
    arch text NOT NULL CHECK(arch IN ('amd64','arm64')),
    python_version text CHECK(python_version IS NULL OR length(python_version) BETWEEN 1 AND 128),
    python_path text CHECK(python_path IS NULL OR length(python_path) BETWEEN 1 AND 1024),
    requirements_hash text CHECK(requirements_hash IS NULL OR requirements_hash ~ '^sha256:[0-9a-fA-F]{64}$'),
    node_version text CHECK(node_version IS NULL OR length(node_version) BETWEEN 1 AND 128),
    node_path text CHECK(node_path IS NULL OR length(node_path) BETWEEN 1 AND 1024),
    lock_hash text CHECK(lock_hash IS NULL OR lock_hash ~ '^sha256:[0-9a-fA-F]{64}$'),
    max_concurrency integer NOT NULL CHECK(max_concurrency BETWEEN 1 AND 100),
    browser_profiles jsonb NOT NULL CHECK(jsonb_typeof(browser_profiles)='array'),
    labels jsonb NOT NULL CHECK(jsonb_typeof(labels)='array'),
    profile_json jsonb NOT NULL CHECK(jsonb_typeof(profile_json)='object'),
    profile_sha256 text NOT NULL CHECK(profile_sha256 ~ '^[0-9a-f]{64}$'),
    initial_enabled boolean NOT NULL,
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256),
    CHECK((python_version IS NOT NULL AND python_path IS NOT NULL)
       OR (node_version IS NOT NULL AND node_path IS NOT NULL))
);

CREATE TABLE crawler.runtime_profile_state_events (
    event_id uuid PRIMARY KEY,
    profile_id text NOT NULL REFERENCES crawler.runtime_profiles(profile_id),
    enabled boolean NOT NULL,
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);

CREATE TABLE crawler.runtime_profile_probes (
    probe_id uuid PRIMARY KEY,
    profile_id text NOT NULL REFERENCES crawler.runtime_profiles(profile_id),
    worker_id text NOT NULL REFERENCES crawler.workers(worker_id),
    template_id text NOT NULL CHECK(template_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    run_id uuid NOT NULL REFERENCES crawler.runs(run_id),
    attempt_id uuid NOT NULL,
    dispatch_id uuid NOT NULL REFERENCES crawler.dispatch_admissions(dispatch_id),
    fencing_generation bigint NOT NULL CHECK(fencing_generation > 0),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    probed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256),
    FOREIGN KEY(run_id,attempt_id,fencing_generation)
        REFERENCES crawler.run_attempts(run_id,attempt_id,fencing_generation)
);

CREATE TABLE crawler.environment_audit (
    event_id uuid PRIMARY KEY,
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    action text NOT NULL CHECK(action IN (
        'browser.created','browser.replayed','runtime.created','runtime.replayed',
        'runtime.enabled','runtime.disabled','runtime.state.replayed',
        'runtime.probed','runtime.probe.replayed')),
    profile_id text NOT NULL CHECK(profile_id ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$'),
    worker_id text NOT NULL REFERENCES crawler.workers(worker_id),
    probe_id uuid REFERENCES crawler.runtime_profile_probes(probe_id),
    run_id uuid REFERENCES crawler.runs(run_id),
    dispatch_id uuid REFERENCES crawler.dispatch_admissions(dispatch_id),
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TRIGGER guard_browser_profiles BEFORE UPDATE OR DELETE ON crawler.browser_profiles
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_runtime_profiles BEFORE UPDATE OR DELETE ON crawler.runtime_profiles
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_runtime_profile_state_events BEFORE UPDATE OR DELETE ON crawler.runtime_profile_state_events
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_runtime_profile_probes BEFORE UPDATE OR DELETE ON crawler.runtime_profile_probes
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_environment_audit BEFORE UPDATE OR DELETE ON crawler.environment_audit
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();

REVOKE ALL ON TABLE crawler.browser_profiles,crawler.runtime_profiles,
    crawler.runtime_profile_state_events,crawler.runtime_profile_probes,
    crawler.environment_audit
    FROM PUBLIC,crawler_migrator,crawler_gateway,crawler_relay,crawler_registry;
GRANT SELECT,INSERT ON TABLE crawler.browser_profiles,crawler.runtime_profiles,
    crawler.runtime_profile_state_events,crawler.runtime_profile_probes,
    crawler.environment_audit TO crawler_management;
