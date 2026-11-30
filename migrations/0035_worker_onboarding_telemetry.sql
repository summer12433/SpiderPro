-- Forward-only S5/S8 worker onboarding registration and real-time host hardware telemetry ledger.
CREATE TABLE crawler.worker_onboarding_records (
    onboarding_id uuid PRIMARY KEY,
    worker_id text NOT NULL REFERENCES crawler.workers(worker_id),
    os text NOT NULL CHECK(os IN ('linux','windows')),
    arch text NOT NULL CHECK(arch IN ('amd64','arm64')),
    host_label text NOT NULL CHECK(length(host_label) BETWEEN 1 AND 128),
    install_dir text NOT NULL CHECK(length(install_dir) BETWEEN 1 AND 256),
    certificate_sha256 text NOT NULL CHECK(certificate_sha256 ~ '^[0-9a-f]{64}$'),
    validity_days integer NOT NULL CHECK(validity_days BETWEEN 1 AND 825),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    onboarded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);

CREATE TABLE crawler.worker_host_telemetry (
    telemetry_id uuid PRIMARY KEY,
    worker_id text NOT NULL REFERENCES crawler.workers(worker_id),
    os text NOT NULL CHECK(os IN ('linux','windows')),
    cpu_percent numeric(5,2) NOT NULL CHECK(cpu_percent BETWEEN 0 AND 100),
    mem_used_mb integer NOT NULL CHECK(mem_used_mb >= 0),
    mem_total_mb integer NOT NULL CHECK(mem_total_mb > 0 AND mem_used_mb <= mem_total_mb),
    mem_percent numeric(5,2) NOT NULL CHECK(mem_percent BETWEEN 0 AND 100),
    disk_used_gb numeric(10,2) NOT NULL CHECK(disk_used_gb >= 0),
    disk_total_gb numeric(10,2) NOT NULL CHECK(disk_total_gb > 0 AND disk_used_gb <= disk_total_gb),
    disk_percent numeric(5,2) NOT NULL CHECK(disk_percent BETWEEN 0 AND 100),
    net_rx_kbps numeric(12,2) NOT NULL CHECK(net_rx_kbps >= 0),
    net_tx_kbps numeric(12,2) NOT NULL CHECK(net_tx_kbps >= 0),
    run_id uuid REFERENCES crawler.runs(run_id),
    actor_id text NOT NULL CHECK(actor_id ~ '^[A-Za-z0-9._:@/-]{1,128}$'),
    idempotency_key_sha256 text NOT NULL CHECK(idempotency_key_sha256 ~ '^[0-9a-f]{64}$'),
    request_sha256 text NOT NULL CHECK(request_sha256 ~ '^[0-9a-f]{64}$'),
    collected_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(actor_id,idempotency_key_sha256)
);

CREATE TRIGGER guard_worker_onboarding_records BEFORE UPDATE OR DELETE ON crawler.worker_onboarding_records
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();
CREATE TRIGGER guard_worker_host_telemetry BEFORE UPDATE OR DELETE ON crawler.worker_host_telemetry
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_management_append_only();

CREATE FUNCTION crawler.onboard_worker_node(
    p_worker_id text, p_certificate_sha256 text, p_validity_days integer,
    p_actor_id text, p_event_id uuid, p_cert_event_id uuid
) RETURNS text LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog,crawler AS $$
BEGIN
    IF p_worker_id IS NULL OR p_worker_id !~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$'
       OR p_certificate_sha256 IS NULL OR p_certificate_sha256 !~ '^[0-9a-f]{64}$'
       OR p_validity_days IS NULL OR p_validity_days NOT BETWEEN 1 AND 825
       OR p_actor_id IS NULL OR p_actor_id !~ '^[A-Za-z0-9._:@/-]{1,128}$'
       OR p_event_id IS NULL OR p_cert_event_id IS NULL THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='worker onboarding input invalid';
    END IF;
    INSERT INTO crawler.workers(worker_id,trust_domain,status,created_by,created_at,updated_at)
    VALUES(p_worker_id,'crawler.internal','ACTIVE',p_actor_id,clock_timestamp(),clock_timestamp())
    ON CONFLICT (worker_id) DO UPDATE
       SET status='ACTIVE', updated_at=clock_timestamp();
    INSERT INTO crawler.worker_certificates(certificate_sha256,worker_id,not_before,not_after,registered_by,registered_at)
    VALUES(p_certificate_sha256,p_worker_id,clock_timestamp() - interval '5 minutes',
           clock_timestamp() + make_interval(days => p_validity_days),p_actor_id,clock_timestamp())
    ON CONFLICT (certificate_sha256) DO NOTHING;
    INSERT INTO crawler.audit_events(event_id,occurred_at,actor_kind,actor_id,action,outcome,worker_id,certificate_sha256)
    VALUES(p_event_id,clock_timestamp(),'operator',p_actor_id,'worker.registry.created','accepted',p_worker_id,p_certificate_sha256);
    INSERT INTO crawler.audit_events(event_id,occurred_at,actor_kind,actor_id,action,outcome,worker_id,certificate_sha256)
    VALUES(p_cert_event_id,clock_timestamp(),'operator',p_actor_id,'worker.registry.certificate_added','accepted',p_worker_id,p_certificate_sha256);
    RETURN p_worker_id;
END $$;

REVOKE ALL ON TABLE crawler.worker_onboarding_records,crawler.worker_host_telemetry
    FROM PUBLIC,crawler_migrator,crawler_gateway,crawler_relay,crawler_registry;
GRANT SELECT,INSERT ON TABLE crawler.worker_onboarding_records,crawler.worker_host_telemetry
    TO crawler_management;
REVOKE ALL ON FUNCTION crawler.onboard_worker_node(text,text,integer,text,uuid,uuid)
    FROM PUBLIC,crawler_migrator,crawler_gateway,crawler_relay,crawler_registry;
GRANT EXECUTE ON FUNCTION crawler.onboard_worker_node(text,text,integer,text,uuid,uuid)
    TO crawler_management;
