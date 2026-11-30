-- Forward-only service roles. NOLOGIN groups only; passwords and LOGIN stay outside migrations.
-- Schema reinitialization in another database may encounter existing cluster
-- roles. Never silently adopt a LOGIN, privileged, or member-bearing role.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='crawler_migrator') THEN
        CREATE ROLE crawler_migrator NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION NOBYPASSRLS;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='crawler_gateway') THEN
        CREATE ROLE crawler_gateway NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION NOBYPASSRLS;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='crawler_relay') THEN
        CREATE ROLE crawler_relay NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION NOBYPASSRLS;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='crawler_registry') THEN
        CREATE ROLE crawler_registry NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION NOBYPASSRLS;
    END IF;
END $$;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname IN
        ('crawler_migrator','crawler_gateway','crawler_relay','crawler_registry')
        AND (rolcanlogin OR rolsuper OR rolcreatedb OR rolcreaterole OR rolinherit
             OR rolreplication OR rolbypassrls OR rolvaliduntil IS NOT NULL))
       OR EXISTS (SELECT 1 FROM pg_auth_members m JOIN pg_roles r ON r.oid=m.member
                  WHERE r.rolname IN ('crawler_migrator','crawler_gateway','crawler_relay','crawler_registry')) THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='service role is not an unprivileged NOLOGIN group';
    END IF;
END $$;

-- Row locks require UPDATE privileges in PG. Expose only these fixed-shape,
-- caller-transaction lock helpers instead of granting arbitrary state writes.
CREATE FUNCTION crawler.lock_worker_identity(p_worker text,p_domain text,p_fingerprint text)
RETURNS integer LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog,crawler AS $$
BEGIN
    PERFORM 1 FROM crawler.workers w JOIN crawler.worker_certificates c USING(worker_id)
    WHERE w.worker_id=p_worker AND w.trust_domain=p_domain AND w.status='ACTIVE'
      AND c.certificate_sha256=p_fingerprint AND c.revoked_at IS NULL
      AND c.not_before<=clock_timestamp() AND c.not_after>clock_timestamp()
    FOR SHARE OF w,c;
    IF NOT FOUND THEN RETURN 0; END IF;
    RETURN 1;
END $$;

CREATE FUNCTION crawler.lock_dispatch_assignment(p_dispatch uuid)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog,crawler AS $$
BEGIN
    PERFORM 1 FROM crawler.outbox_messages o
    JOIN crawler.run_attempts a ON a.attempt_id=o.attempt_id AND a.run_id=o.run_id
    JOIN crawler.runs r ON r.run_id=o.run_id
    WHERE o.dispatch_id=p_dispatch FOR UPDATE OF r,a;
END $$;

-- Its frozen body validates the run/attempt under a parent row lock. The
-- Gateway may only UPDATE accepted_at, not run state; trusted function owner
-- acquires the lock while the original invariants remain enforced.
ALTER FUNCTION crawler.guard_attempt() SECURITY DEFINER;

REVOKE ALL ON SCHEMA crawler FROM PUBLIC;
REVOKE ALL ON ALL TABLES IN SCHEMA crawler FROM PUBLIC;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA crawler FROM PUBLIC;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA crawler FROM PUBLIC;
REVOKE ALL ON ALL TABLES IN SCHEMA crawler FROM crawler_migrator, crawler_gateway, crawler_relay, crawler_registry;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA crawler FROM crawler_migrator, crawler_gateway, crawler_relay, crawler_registry;
REVOKE CREATE ON SCHEMA crawler FROM crawler_gateway, crawler_relay, crawler_registry;
REVOKE CREATE ON SCHEMA public FROM crawler_migrator, crawler_gateway, crawler_relay, crawler_registry;

GRANT USAGE ON SCHEMA crawler TO crawler_migrator, crawler_gateway, crawler_relay, crawler_registry;
GRANT USAGE ON SCHEMA crawler_meta TO crawler_migrator;
GRANT SELECT, INSERT ON TABLE crawler_meta.schema_migrations TO crawler_migrator;

GRANT SELECT ON TABLE crawler.workers, crawler.worker_certificates, crawler.runs,
    crawler.run_attempts, crawler.dispatch_resolutions, crawler.dispatch_inbox TO crawler_gateway;
GRANT SELECT (dispatch_id, message_id, run_id, attempt_id, worker_id,
    fencing_generation, lease_token_sha256, task_payload, created_at, published_at, publication_attempts)
    ON TABLE crawler.outbox_messages TO crawler_gateway;
GRANT SELECT, INSERT ON TABLE crawler.worker_sessions TO crawler_gateway;
GRANT INSERT ON TABLE crawler.dispatch_inbox, crawler.audit_events TO crawler_gateway;
GRANT UPDATE (accepted_at) ON TABLE crawler.run_attempts TO crawler_gateway;
GRANT EXECUTE ON FUNCTION crawler.load_active_fingerprints(text) TO crawler_gateway;
GRANT EXECUTE ON FUNCTION crawler.lock_worker_identity(text,text,text),
    crawler.lock_dispatch_assignment(uuid) TO crawler_gateway;

GRANT SELECT ON TABLE crawler.outbox_relay_claims, crawler.dispatch_resolutions TO crawler_relay;
GRANT SELECT (dispatch_id, message_id, run_id, attempt_id, worker_id,
    fencing_generation, task_payload, created_at, published_at, publication_attempts)
    ON TABLE crawler.outbox_messages TO crawler_relay;
GRANT INSERT, UPDATE, DELETE ON TABLE crawler.outbox_relay_claims TO crawler_relay;
GRANT UPDATE (publication_attempts, published_at) ON TABLE crawler.outbox_messages TO crawler_relay;

GRANT SELECT, INSERT, UPDATE ON TABLE crawler.workers TO crawler_registry;
GRANT SELECT, INSERT, UPDATE ON TABLE crawler.worker_certificates TO crawler_registry;
GRANT INSERT ON TABLE crawler.audit_events TO crawler_registry;

ALTER DEFAULT PRIVILEGES IN SCHEMA crawler REVOKE ALL ON TABLES FROM PUBLIC;
ALTER DEFAULT PRIVILEGES IN SCHEMA crawler REVOKE ALL ON SEQUENCES FROM PUBLIC;
ALTER DEFAULT PRIVILEGES IN SCHEMA crawler REVOKE ALL ON FUNCTIONS FROM PUBLIC;
