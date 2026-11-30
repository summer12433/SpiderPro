-- Explicit operator-only convergence for an already-applied migration 0022.
-- The caller owns a transaction, verifies the current ACL and retains rollback
-- material. No migration ledger edits, role changes, data writes or CASCADE.
-- REVOKE a table grant before reasserting the approved column grant: granting
-- columns alone does not remove an existing broader table-level permission.
REVOKE SELECT ON TABLE crawler.audit_events FROM crawler_management;
GRANT SELECT(occurred_at,actor_kind,actor_id,action,outcome,reason_code,worker_id,
    run_id,attempt_id,dispatch_id) ON TABLE crawler.audit_events
    TO crawler_management;
