-- Forward-only DataBatch persistence and contiguous DurableAck support.
-- 0001-0007 stay byte-frozen. Records are append-only; Gateway receives no
-- UPDATE/DELETE privilege on the durable stream tables.

CREATE TABLE crawler.stream_batches (
    message_id uuid PRIMARY KEY,
    run_id uuid NOT NULL,
    attempt_id uuid NOT NULL,
    dispatch_id uuid NOT NULL,
    worker_id text NOT NULL,
    fencing_generation bigint NOT NULL CHECK (fencing_generation > 0),
    stream text NOT NULL CHECK (stream IN ('STDOUT','STDERR','EVENT')),
    batch_sha256 text NOT NULL CHECK (batch_sha256 ~ '^[0-9a-f]{64}$'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK (isfinite(created_at))
);

CREATE TABLE crawler.stream_records (
    run_id uuid NOT NULL,
    attempt_id uuid NOT NULL,
    dispatch_id uuid NOT NULL,
    worker_id text NOT NULL,
    fencing_generation bigint NOT NULL CHECK (fencing_generation > 0),
    stream text NOT NULL CHECK (stream IN ('STDOUT','STDERR','EVENT')),
    seq bigint NOT NULL CHECK (seq >= 0),
    data bytea NOT NULL,
    record_sha256 text NOT NULL CHECK (record_sha256 ~ '^[0-9a-f]{64}$'),
    event_id uuid,
    batch_message_id uuid NOT NULL REFERENCES crawler.stream_batches(message_id),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp() CHECK (isfinite(created_at)),
    PRIMARY KEY (run_id, attempt_id, stream, seq),
    UNIQUE (event_id)
);
CREATE INDEX stream_records_prefix ON crawler.stream_records(run_id, attempt_id, stream, seq);

CREATE FUNCTION crawler.guard_stream_append_only() RETURNS trigger LANGUAGE plpgsql
SET search_path=pg_catalog AS $$
BEGIN
    RAISE EXCEPTION USING ERRCODE='23514', MESSAGE='stream record is append-only';
END $$;
CREATE TRIGGER guard_stream_batches BEFORE UPDATE OR DELETE ON crawler.stream_batches
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_stream_append_only();
CREATE TRIGGER guard_stream_records BEFORE UPDATE OR DELETE ON crawler.stream_records
    FOR EACH ROW EXECUTE FUNCTION crawler.guard_stream_append_only();
REVOKE ALL ON FUNCTION crawler.guard_stream_append_only() FROM PUBLIC;

REVOKE ALL ON TABLE crawler.stream_batches, crawler.stream_records FROM PUBLIC;
REVOKE ALL ON TABLE crawler.stream_batches, crawler.stream_records FROM crawler_gateway;
GRANT SELECT, INSERT ON TABLE crawler.stream_batches, crawler.stream_records TO crawler_gateway;
