-- Forward-only migration:
-- 1. Harden crawler.find_leases_needing_renewal to:
--    (a) stop blindly renewing orphaned/zombie RUNNING attempts once >=2 prior
--        lease_control_commands remain unacknowledged by the Worker;
--    (b) stop the final-10-minute 30s renewal storm once lease_expires_at
--        already covers task_deadline + 30s (extending once to task_deadline + 60s).
-- 2. Add crawler.decommission_worker_node to disable a deleted worker, revoke
--    its active mTLS certificates, mark presence OFFLINE, and write core audit.
-- 3. Expand crawler.operations_hub_audit.action check to include dedicated
--    worker lifecycle actions instead of overloading run.expired.reconciled.
-- 0001-0046 stay byte-frozen.

CREATE OR REPLACE FUNCTION crawler.find_leases_needing_renewal(p_within_secs integer, p_limit integer)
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
    WITH candidates AS (
        SELECT a.worker_id,
               w.trust_domain,
               p.certificate_sha256,
               a.dispatch_id,
               a.lease_token_sha256,
               a.fencing_generation,
               a.lease_expires_at,
               COALESCE(a.started_at, a.created_at)
                   + make_interval(secs => LEAST(86400, GREATEST(120,
                       CASE WHEN (o.task_payload->>'timeout_sec') ~ '^[0-9]{1,6}$'
                            THEN (o.task_payload->>'timeout_sec')::int
                            ELSE 3600 END
                   ))) AS task_deadline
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
    )
    SELECT c.worker_id,
           c.trust_domain,
           c.certificate_sha256,
           c.dispatch_id::text,
           c.lease_token_sha256,
           c.fencing_generation,
           GREATEST(120, LEAST(1800,
               CEIL(EXTRACT(EPOCH FROM ((c.task_deadline + interval '60 seconds') - clock_timestamp())))::int
           ))::int
    FROM candidates c
    WHERE c.task_deadline > clock_timestamp() + interval '30 seconds'
      AND c.lease_expires_at < (c.task_deadline + interval '30 seconds')
      AND (
          SELECT count(*)
          FROM crawler.lease_control_commands lc
          WHERE lc.dispatch_id = c.dispatch_id
            AND NOT EXISTS (
                SELECT 1
                FROM crawler.execution_control_receipts cr
                WHERE cr.control_message_id = lc.message_id
            )
      ) < 2
    ORDER BY c.lease_expires_at ASC
    LIMIT p_limit;
END $$;

REVOKE ALL ON FUNCTION crawler.find_leases_needing_renewal(integer, integer)
    FROM PUBLIC, crawler_migrator, crawler_relay, crawler_registry, crawler_management;
GRANT EXECUTE ON FUNCTION crawler.find_leases_needing_renewal(integer, integer)
    TO crawler_gateway;

CREATE FUNCTION crawler.decommission_worker_node(
    p_worker_id text, p_actor_id text, p_event_id uuid
) RETURNS integer LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog,crawler AS $$
DECLARE
    v_cert text;
    v_revoked integer := 0;
BEGIN
    IF p_worker_id IS NULL OR p_worker_id !~ '^[A-Za-z0-9._-]{1,128}$'
       OR p_actor_id IS NULL OR p_actor_id !~ '^[A-Za-z0-9._:@/-]{1,128}$'
       OR p_event_id IS NULL THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='worker decommission input invalid';
    END IF;
    UPDATE crawler.workers
       SET status='DISABLED', updated_at=clock_timestamp()
     WHERE worker_id=p_worker_id;
    IF NOT FOUND THEN
        RETURN 0;
    END IF;
    FOR v_cert IN
        SELECT certificate_sha256
          FROM crawler.worker_certificates
         WHERE worker_id=p_worker_id AND revoked_at IS NULL
         ORDER BY registered_at ASC, certificate_sha256 ASC
    LOOP
        UPDATE crawler.worker_certificates
           SET revoked_at=clock_timestamp()
         WHERE worker_id=p_worker_id AND certificate_sha256=v_cert AND revoked_at IS NULL;
        INSERT INTO crawler.audit_events(
            event_id,occurred_at,actor_kind,actor_id,action,outcome,worker_id,certificate_sha256
        ) VALUES (
            gen_random_uuid(),clock_timestamp(),'operator',p_actor_id,
            'worker.registry.certificate_revoked','accepted',p_worker_id,v_cert
        );
        v_revoked := v_revoked + 1;
    END LOOP;
    UPDATE crawler.worker_presence
       SET state='OFFLINE', disconnected_at=COALESCE(disconnected_at, clock_timestamp())
     WHERE worker_id=p_worker_id AND state='ONLINE';
    INSERT INTO crawler.audit_events(
        event_id,occurred_at,actor_kind,actor_id,action,outcome,worker_id
    ) VALUES (
        p_event_id,clock_timestamp(),'operator',p_actor_id,
        'worker.registry.disabled','accepted',p_worker_id
    );
    RETURN v_revoked;
END $$;

REVOKE ALL ON FUNCTION crawler.decommission_worker_node(text,text,uuid)
    FROM PUBLIC,crawler_migrator,crawler_gateway,crawler_relay,crawler_registry;
GRANT EXECUTE ON FUNCTION crawler.decommission_worker_node(text,text,uuid)
    TO crawler_management;

DO $$
DECLARE
    v_con text;
BEGIN
    SELECT c.conname INTO v_con
      FROM pg_constraint c
      JOIN pg_class t ON t.oid = c.conrelid
      JOIN pg_namespace n ON n.oid = t.relnamespace
     WHERE n.nspname = 'crawler'
       AND t.relname = 'operations_hub_audit'
       AND c.contype = 'c'
       AND pg_get_constraintdef(c.oid) LIKE '%run.expired.reconciled%'
     LIMIT 1;
    IF v_con IS NOT NULL THEN
        EXECUTE format('ALTER TABLE crawler.operations_hub_audit DROP CONSTRAINT %I', v_con);
    END IF;
    ALTER TABLE crawler.operations_hub_audit
        ADD CONSTRAINT operations_hub_audit_action_check
        CHECK (action IN (
            'template.catalog.created','template.catalog.replayed',
            'template.catalog.state_changed','template.catalog.state.replayed',
            'schedule.due.swept','schedule.due.replayed',
            'run.expired.reconciled','run.expired.replayed',
            'worker.bootstrap.completed','worker.journal.maintained','worker.decommissioned'
        ));
END $$;
