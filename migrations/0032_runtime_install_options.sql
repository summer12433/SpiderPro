-- Forward-only install-source options and worker disk defaults. No installer bytes here.
CREATE TABLE crawler.worker_disk_reports (
    report_id uuid PRIMARY KEY,
    worker_id text NOT NULL REFERENCES crawler.workers(worker_id),
    os text NOT NULL CHECK(os IN ('linux','windows')),
    disks_json jsonb NOT NULL CHECK(jsonb_typeof(disks_json)='array' AND jsonb_array_length(disks_json) BETWEEN 1 AND 16),
    default_root text NOT NULL CHECK(length(default_root) BETWEEN 1 AND 256),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    reported_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);
CREATE TABLE crawler.runtime_install_options (
    option_id uuid PRIMARY KEY,
    worker_id text NOT NULL REFERENCES crawler.workers(worker_id),
    os text NOT NULL CHECK(os IN ('linux','windows')),
    source_mode text NOT NULL CHECK(source_mode IN ('MANUAL_SOURCE','MASTER_STAGE')),
    source_ref text NOT NULL CHECK(length(source_ref) BETWEEN 1 AND 256),
    install_root text NOT NULL CHECK(length(install_root) BETWEEN 1 AND 256),
    root_source text NOT NULL CHECK(root_source IN ('DEFAULT','OPERATOR')),
    download_status text NOT NULL CHECK(download_status IN ('SKIPPED_MANUAL','STAGED_PLAN_ONLY')),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);
CREATE TABLE crawler.runtime_install_audit (
    event_id uuid PRIMARY KEY,
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    action text NOT NULL CHECK(action IN (
        'worker.disks.reported','worker.disks.replayed',
        'runtime.install_option.created','runtime.install_option.replayed')),
    worker_id text NOT NULL REFERENCES crawler.workers(worker_id),
    option_id uuid REFERENCES crawler.runtime_install_options(option_id),
    report_id uuid REFERENCES crawler.worker_disk_reports(report_id),
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TRIGGER guard_worker_disk_reports BEFORE UPDATE OR DELETE ON crawler.worker_disk_reports
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_runtime_install_options BEFORE UPDATE OR DELETE ON crawler.runtime_install_options
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_runtime_install_audit BEFORE UPDATE OR DELETE ON crawler.runtime_install_audit
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
REVOKE ALL ON TABLE crawler.worker_disk_reports,crawler.runtime_install_options,crawler.runtime_install_audit
    FROM PUBLIC,crawler_migrator,crawler_gateway,crawler_relay,crawler_registry;
GRANT SELECT,INSERT ON TABLE crawler.worker_disk_reports,crawler.runtime_install_options,crawler.runtime_install_audit
    TO crawler_management;
