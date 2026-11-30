-- Forward-only operator/admin durable control audit shape.
-- Local operator identity is authenticated by the management transport (UDS
-- peer credentials); this migration only widens the immutable audit contract.

DO $$
DECLARE
    shape_name text;
    cert_name text;
BEGIN
    SELECT c.conname INTO shape_name FROM pg_constraint c
      JOIN pg_class t ON t.oid=c.conrelid JOIN pg_namespace n ON n.oid=t.relnamespace
    WHERE n.nspname='crawler' AND t.relname='audit_events' AND c.contype='c'
      AND pg_get_constraintdef(c.oid) LIKE '%actor_kind%' AND pg_get_constraintdef(c.oid) LIKE '%dispatch.cancel.requested%';
    SELECT c.conname INTO cert_name FROM pg_constraint c
      JOIN pg_class t ON t.oid=c.conrelid JOIN pg_namespace n ON n.oid=t.relnamespace
    WHERE n.nspname='crawler' AND t.relname='audit_events' AND c.contype='c'
      AND pg_get_constraintdef(c.oid) LIKE '%certificate_sha256 IS NOT NULL%';
    IF shape_name IS NULL OR cert_name IS NULL THEN
        RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='operator audit check identity is ambiguous';
    END IF;
    EXECUTE format('ALTER TABLE crawler.audit_events DROP CONSTRAINT %I', shape_name);
    EXECUTE format('ALTER TABLE crawler.audit_events ADD CONSTRAINT %I CHECK (%s)', shape_name,
        '(action LIKE ''worker.registry.%'' AND actor_kind=''operator'' AND worker_id IS NOT NULL) OR '
        '(action IN (''worker.identity.accepted'',''worker.hello.accepted'') AND actor_kind=''worker'' AND worker_id IS NOT NULL) OR '
        '(action=''worker.identity.snapshot_refreshed'' AND actor_kind=''system'') OR '
        '(action=''worker.identity.rejected'' AND outcome=''rejected'') OR '
        '(action IN (''dispatch.outbox.admitted'',''dispatch.task.started'',''dispatch.terminal.committed'') AND actor_kind=''worker'' AND worker_id IS NOT NULL AND run_id IS NOT NULL AND attempt_id IS NOT NULL AND dispatch_id IS NOT NULL AND fencing_generation IS NOT NULL AND payload_sha256 IS NOT NULL) OR '
        '(action IN (''dispatch.cancel.requested'',''dispatch.lease.renewed'') AND actor_kind IN (''worker'',''operator'') AND worker_id IS NOT NULL AND run_id IS NOT NULL AND attempt_id IS NOT NULL AND dispatch_id IS NOT NULL AND fencing_generation IS NOT NULL AND payload_sha256 IS NOT NULL) OR '
        '(action=''dispatch.attempt.superseded'' AND actor_kind=''system'' AND worker_id IS NOT NULL AND run_id IS NOT NULL AND attempt_id IS NOT NULL AND dispatch_id IS NOT NULL AND fencing_generation IS NOT NULL AND payload_sha256 IS NOT NULL) OR '
        '(action=''dispatch.outbox.replayed'' AND actor_kind=''worker'' AND worker_id IS NOT NULL AND dispatch_id IS NOT NULL) OR '
        '(action=''dispatch.outbox.rejected'' AND outcome=''rejected'')');
    EXECUTE format('ALTER TABLE crawler.audit_events DROP CONSTRAINT %I', cert_name);
    EXECUTE format('ALTER TABLE crawler.audit_events ADD CONSTRAINT %I CHECK (%s)', cert_name,
        'action NOT IN (''worker.registry.created'',''worker.registry.certificate_added'',''worker.registry.certificate_revoked'',''worker.hello.accepted'',''dispatch.task.started'',''dispatch.terminal.committed'') OR certificate_sha256 IS NOT NULL');
END $$;
