-- Forward-only migration: expose a least-privilege SECURITY DEFINER reader so
-- crawler_gateway can scan active long-running attempts nearing lease expiry
-- without granting direct SELECT on crawler.worker_presence or core tables.
-- 0001-0044 stay byte-frozen.

CREATE FUNCTION crawler.find_leases_needing_renewal(p_within_secs integer, p_limit integer)
RETURNS TABLE(
    out_worker_id text,
    out_trust_domain text,
    out_certificate_sha256 text,
    out_dispatch_id text,
    out_lease_token_sha256 text,
    out_fencing_generation bigint,
    out_extend_sec integer
)
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path=pg_catalog,crawler AS $$
BEGIN
    IF p_within_secs IS NULL OR p_within_secs NOT BETWEEN 30 AND 3600
       OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 64 THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='auto lease renewal scan input invalid';
    END IF;
    RETURN QUERY
    SELECT a.worker_id,
           w.trust_domain,
           p.certificate_sha256,
           a.dispatch_id::text,
           a.lease_token_sha256,
           a.fencing_generation,
           GREATEST(120, LEAST(1800,
               CEIL(EXTRACT(EPOCH FROM (
                   COALESCE(a.started_at, a.created_at)
                   + make_interval(secs => LEAST(86400, GREATEST(120,
                       CASE WHEN (o.task_payload->>'timeout_sec') ~ '^[0-9]{1,6}$'
                            THEN (o.task_payload->>'timeout_sec')::int
                            ELSE 3600 END
                   )))
                   - clock_timestamp()
               )))::int + 60
           ))::int
    FROM crawler.run_attempts a
    JOIN crawler.runs r ON r.run_id = a.run_id AND r.active_attempt_id = a.attempt_id
    JOIN crawler.outbox_messages o ON o.dispatch_id = a.dispatch_id
    JOIN crawler.workers w ON w.worker_id = a.worker_id
    JOIN crawler.worker_presence p ON p.worker_id = a.worker_id
    JOIN crawler.worker_certificates c
      ON c.worker_id = p.worker_id AND c.certificate_sha256 = p.certificate_sha256
    WHERE a.state = 'RUNNING'
      AND r.state = 'RUNNING'
      AND r.cancel_requested_at IS NULL
      AND w.status = 'ACTIVE'
      AND p.state = 'ONLINE'
      AND p.last_heartbeat_at > clock_timestamp() - interval '60 seconds'
      AND c.revoked_at IS NULL
      AND c.not_before <= clock_timestamp()
      AND c.not_after > clock_timestamp()
      AND a.lease_expires_at > clock_timestamp()
      AND a.lease_expires_at <= clock_timestamp() + make_interval(secs => p_within_secs)
      AND COALESCE(a.started_at, a.created_at)
          + make_interval(secs => LEAST(86400, GREATEST(120,
              CASE WHEN (o.task_payload->>'timeout_sec') ~ '^[0-9]{1,6}$'
                   THEN (o.task_payload->>'timeout_sec')::int
                   ELSE 3600 END
          )))
          > clock_timestamp() + interval '30 seconds'
    ORDER BY a.lease_expires_at ASC
    LIMIT p_limit;
END $$;

REVOKE ALL ON FUNCTION crawler.find_leases_needing_renewal(integer, integer)
    FROM PUBLIC, crawler_migrator, crawler_relay, crawler_registry, crawler_management;
GRANT EXECUTE ON FUNCTION crawler.find_leases_needing_renewal(integer, integer)
    TO crawler_gateway;
