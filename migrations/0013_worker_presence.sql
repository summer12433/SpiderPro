-- Forward-only durable Worker presence.  The append-only worker_sessions
-- ledger remains the Hello audit; this one-row projection is mutable only by
-- fixed SECURITY DEFINER functions used by the Gateway role.

CREATE TABLE crawler.worker_presence (
    worker_id text PRIMARY KEY REFERENCES crawler.workers(worker_id),
    connection_id uuid NOT NULL,
    certificate_sha256 text NOT NULL
        REFERENCES crawler.worker_certificates(certificate_sha256),
    state text NOT NULL CHECK (state IN ('ONLINE','OFFLINE')),
    connected_at timestamptz NOT NULL CHECK (isfinite(connected_at)),
    last_heartbeat_at timestamptz NOT NULL CHECK (isfinite(last_heartbeat_at)),
    disconnected_at timestamptz,
    heartbeat_seq bigint NOT NULL CHECK (heartbeat_seq >= 0),
    CHECK ((state='ONLINE' AND disconnected_at IS NULL) OR
           (state='OFFLINE' AND disconnected_at IS NOT NULL))
);

CREATE INDEX worker_presence_last_heartbeat
    ON crawler.worker_presence(state, last_heartbeat_at);

CREATE FUNCTION crawler.mark_worker_online(p_worker text, p_connection uuid, p_certificate text)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog,crawler AS $$
BEGIN
    IF p_worker IS NULL OR p_worker !~ '^[A-Za-z0-9._-]{1,128}$' OR
       p_connection IS NULL OR p_certificate IS NULL OR
       p_certificate !~ '^[0-9a-f]{64}$' THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='worker presence input invalid';
    END IF;
    INSERT INTO crawler.worker_presence(worker_id,connection_id,certificate_sha256,state,
        connected_at,last_heartbeat_at,disconnected_at,heartbeat_seq)
    VALUES(p_worker,p_connection,p_certificate,'ONLINE',clock_timestamp(),clock_timestamp(),NULL,0)
    ON CONFLICT (worker_id) DO UPDATE SET
        connection_id=EXCLUDED.connection_id,
        certificate_sha256=EXCLUDED.certificate_sha256,
        state='ONLINE',
        connected_at=EXCLUDED.connected_at,
        last_heartbeat_at=EXCLUDED.last_heartbeat_at,
        disconnected_at=NULL,
        heartbeat_seq=0;
    RETURN true;
END $$;

CREATE FUNCTION crawler.mark_worker_heartbeat(p_worker text, p_connection uuid, p_seq bigint)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog,crawler AS $$
BEGIN
    IF p_worker IS NULL OR p_connection IS NULL OR p_seq IS NULL OR p_seq < 0 THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='worker heartbeat input invalid';
    END IF;
    UPDATE crawler.worker_presence
       SET last_heartbeat_at=clock_timestamp(), heartbeat_seq=p_seq
     WHERE worker_id=p_worker AND connection_id=p_connection AND state='ONLINE'
       AND p_seq >= heartbeat_seq;
    RETURN FOUND;
END $$;

CREATE FUNCTION crawler.mark_worker_offline(p_worker text, p_connection uuid)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog,crawler AS $$
BEGIN
    IF p_worker IS NULL OR p_connection IS NULL THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='worker offline input invalid';
    END IF;
    UPDATE crawler.worker_presence
       SET state='OFFLINE', disconnected_at=clock_timestamp()
     WHERE worker_id=p_worker AND connection_id=p_connection AND state='ONLINE';
    RETURN FOUND;
END $$;

CREATE FUNCTION crawler.mark_stale_workers_offline(p_max_age interval)
RETURNS integer LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog,crawler AS $$
DECLARE v_count integer;
BEGIN
    IF p_max_age IS NULL OR p_max_age <= interval '0 seconds' THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='worker stale age invalid';
    END IF;
    UPDATE crawler.worker_presence
       SET state='OFFLINE', disconnected_at=clock_timestamp()
     WHERE state='ONLINE' AND last_heartbeat_at < clock_timestamp()-p_max_age;
    GET DIAGNOSTICS v_count = ROW_COUNT;
    RETURN v_count;
END $$;

REVOKE ALL ON TABLE crawler.worker_presence FROM PUBLIC, crawler_migrator, crawler_gateway, crawler_relay, crawler_registry;
REVOKE ALL ON FUNCTION crawler.mark_worker_online(text,uuid,text),
    crawler.mark_worker_heartbeat(text,uuid,bigint),
    crawler.mark_worker_offline(text,uuid),
    crawler.mark_stale_workers_offline(interval)
    FROM PUBLIC, crawler_migrator, crawler_relay, crawler_registry;
GRANT EXECUTE ON FUNCTION crawler.mark_worker_online(text,uuid,text),
    crawler.mark_worker_heartbeat(text,uuid,bigint),
    crawler.mark_worker_offline(text,uuid),
    crawler.mark_stale_workers_offline(interval) TO crawler_gateway;

