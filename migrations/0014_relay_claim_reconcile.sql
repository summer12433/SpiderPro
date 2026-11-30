-- Forward-only reconciliation for stale relay claims.
-- This migration does not create a replacement attempt and never reads or
-- returns task_payload/lease tokens.  Only claims proven to be garbage are
-- removable; live expired claims remain reclaimable by the normal RelayStore.

CREATE FUNCTION crawler.purge_stale_outbox_claims(p_limit integer)
RETURNS integer LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog,crawler AS $$
DECLARE v_count integer;
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 1024 THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='relay purge limit invalid';
    END IF;

    WITH doomed AS MATERIALIZED (
        SELECT c.dispatch_id, c.claim_id
        FROM crawler.outbox_relay_claims c
        JOIN crawler.outbox_messages o ON o.dispatch_id=c.dispatch_id
        LEFT JOIN crawler.dispatch_admissions ad ON ad.dispatch_id=o.dispatch_id
        WHERE c.lease_expires_at <= clock_timestamp()
          AND (
              o.published_at IS NOT NULL
              OR EXISTS (SELECT 1 FROM crawler.dispatch_resolutions d
                         WHERE d.dispatch_id=o.dispatch_id)
              OR ad.admission_id IS NULL
              OR ad.admission_source <> 'controlled'
              OR ad.run_id IS DISTINCT FROM o.run_id
              OR ad.attempt_id IS DISTINCT FROM o.attempt_id
              OR ad.worker_id IS DISTINCT FROM o.worker_id
              OR ad.fencing_generation IS DISTINCT FROM o.fencing_generation
              OR ad.payload_sha256 IS DISTINCT FROM
                 encode(sha256(convert_to(o.task_payload::text,'UTF8')),'hex')
          )
        ORDER BY c.claimed_at, c.dispatch_id
        LIMIT p_limit
        FOR UPDATE OF c SKIP LOCKED
    )
    DELETE FROM crawler.outbox_relay_claims c
    USING doomed d
    WHERE c.dispatch_id=d.dispatch_id AND c.claim_id=d.claim_id;
    GET DIAGNOSTICS v_count = ROW_COUNT;
    RETURN v_count;
END $$;

-- Candidate projection intentionally excludes task_payload and all token
-- digests.  started_at IS NULL is an observation boundary for a future,
-- explicitly authorized replacement driver; this view does not replace.
CREATE VIEW crawler.dispatch_replacement_candidates AS
SELECT o.dispatch_id, o.run_id, o.attempt_id, o.worker_id,
       o.fencing_generation, o.created_at, o.publication_attempts,
       a.lease_expires_at, a.started_at, r.state AS run_state,
       r.cancel_requested_at, p.state AS presence_state
FROM crawler.outbox_messages o
JOIN crawler.run_attempts a ON a.attempt_id=o.attempt_id AND a.run_id=o.run_id
JOIN crawler.runs r ON r.run_id=o.run_id
LEFT JOIN crawler.worker_presence p ON p.worker_id=o.worker_id
JOIN crawler.dispatch_admissions ad ON ad.dispatch_id=o.dispatch_id
    AND ad.run_id=o.run_id AND ad.attempt_id=o.attempt_id
    AND ad.worker_id=o.worker_id AND ad.fencing_generation=o.fencing_generation
    AND ad.payload_sha256=encode(sha256(convert_to(o.task_payload::text,'UTF8')),'hex')
    AND ad.admission_source='controlled'
WHERE o.published_at IS NULL
  AND r.active_attempt_id=a.attempt_id
  AND r.fencing_generation=a.fencing_generation
  AND r.state IN ('LEASED','RUNNING')
  AND a.state IN ('LEASED','RUNNING')
  AND a.lease_expires_at <= clock_timestamp()
  AND a.started_at IS NULL
  AND p.state='OFFLINE';

REVOKE ALL ON FUNCTION crawler.purge_stale_outbox_claims(integer)
    FROM PUBLIC, crawler_migrator, crawler_gateway, crawler_registry;
GRANT EXECUTE ON FUNCTION crawler.purge_stale_outbox_claims(integer) TO crawler_relay;
REVOKE ALL ON crawler.dispatch_replacement_candidates
    FROM PUBLIC, crawler_migrator, crawler_gateway, crawler_relay, crawler_registry;

