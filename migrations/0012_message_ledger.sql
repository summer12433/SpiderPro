-- Forward-only cross-frame message identity ledger.
-- A message id cannot be reused by another worker frame kind or binding.

CREATE TABLE crawler.message_ledger (
    message_id uuid PRIMARY KEY,
    message_kind text NOT NULL CHECK (message_kind IN ('task_accepted','task_started','data_batch','terminal_report')),
    run_id uuid NOT NULL,
    attempt_id uuid NOT NULL,
    dispatch_id uuid NOT NULL,
    worker_id text NOT NULL CHECK (length(worker_id) BETWEEN 1 AND 128),
    fencing_generation bigint NOT NULL CHECK (fencing_generation > 0),
    message_sha256 text NOT NULL CHECK (message_sha256 ~ '^[0-9a-f]{64}$'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK (isfinite(created_at))
);

CREATE FUNCTION crawler.guard_message_ledger() RETURNS trigger LANGUAGE plpgsql
SET search_path=pg_catalog AS $$
BEGIN
    RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='message ledger is append-only';
END $$;
CREATE TRIGGER guard_message_ledger BEFORE UPDATE OR DELETE ON crawler.message_ledger
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_message_ledger();

REVOKE ALL ON TABLE crawler.message_ledger FROM PUBLIC, crawler_migrator, crawler_gateway, crawler_relay, crawler_registry;
GRANT SELECT, INSERT ON TABLE crawler.message_ledger TO crawler_gateway;
REVOKE ALL ON FUNCTION crawler.guard_message_ledger() FROM PUBLIC;
