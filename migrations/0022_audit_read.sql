-- Forward-only: the management role may read the append-only audit trail so
-- the Web UI can surface identity/dispatch events. Column-scoped grant:
-- fencing generation, payload digests and certificate fingerprints stay out.
GRANT SELECT(occurred_at,actor_kind,actor_id,action,outcome,reason_code,worker_id,
    run_id,attempt_id,dispatch_id) ON TABLE crawler.audit_events
    TO crawler_management;
