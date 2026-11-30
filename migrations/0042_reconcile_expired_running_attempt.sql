-- Forward-only migration: allow reconcile_expired_attempt to reclaim expired
-- RUNNING attempts whose lease has elapsed beyond p_min_expired_seconds
-- (for example after worker crash/restart/upgrade) via LOST terminal resolution.
-- 0001-0041 stay byte-frozen.

CREATE OR REPLACE FUNCTION crawler.reconcile_expired_attempt(
    p_dispatch uuid, p_message uuid, p_commit uuid, p_min_expired_seconds integer
) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog,crawler AS $$
DECLARE
    v_run uuid;
    v_attempt uuid;
    v_generation bigint;
    v_accepted timestamptz;
BEGIN
    IF p_dispatch IS NULL OR p_message IS NULL OR p_commit IS NULL
       OR p_min_expired_seconds IS NULL OR p_min_expired_seconds NOT BETWEEN 60 AND 86400 THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='expired attempt reconcile input invalid';
    END IF;
    SELECT r.run_id, a.attempt_id, a.fencing_generation, a.accepted_at
      INTO v_run, v_attempt, v_generation, v_accepted
    FROM crawler.runs r
    JOIN crawler.run_attempts a ON a.attempt_id=r.active_attempt_id AND a.run_id=r.run_id
    WHERE a.dispatch_id=p_dispatch
      AND r.state IN ('LEASED', 'RUNNING')
      AND a.state IN ('LEASED', 'RUNNING')
      AND (a.state = 'RUNNING' OR a.started_at IS NULL)
      AND a.finished_at IS NULL
      AND a.lease_expires_at <= clock_timestamp() - make_interval(secs => p_min_expired_seconds)
    FOR UPDATE OF r, a;
    IF NOT FOUND THEN
        RETURN false;
    END IF;
    IF v_accepted IS NOT NULL THEN
        PERFORM crawler.commit_terminal_resolution(p_dispatch, p_message, 'LOST', NULL, 'WORKER_LOST', p_commit);
    ELSE
        UPDATE crawler.run_attempts
           SET state='LOST', finished_at=clock_timestamp(),
               terminal_message_id=p_message, exit_code=NULL, failure_kind='WORKER_LOST'
         WHERE attempt_id=v_attempt AND state IN ('LEASED', 'RUNNING') AND finished_at IS NULL
           AND lease_expires_at <= clock_timestamp();
        UPDATE crawler.runs
           SET state='LOST', finished_at=clock_timestamp()
         WHERE run_id=v_run AND active_attempt_id=v_attempt
           AND fencing_generation=v_generation AND state IN ('LEASED', 'RUNNING');
        INSERT INTO crawler.dispatch_resolutions(
            dispatch_id, run_id, attempt_id, fencing_generation, commit_id, outcome, terminal_status)
        VALUES(p_dispatch, v_run, v_attempt, v_generation, p_commit, 'terminal', 'LOST');
    END IF;
    RETURN true;
END $$;

REVOKE ALL ON FUNCTION crawler.reconcile_expired_attempt(uuid,uuid,uuid,integer)
    FROM PUBLIC,crawler_migrator,crawler_gateway,crawler_relay,crawler_registry;
GRANT EXECUTE ON FUNCTION crawler.reconcile_expired_attempt(uuid,uuid,uuid,integer)
    TO crawler_management;
