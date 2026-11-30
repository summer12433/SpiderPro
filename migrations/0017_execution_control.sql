-- Forward control receipts. delivered_at remains transport observation only.
CREATE TABLE crawler.lease_control_commands (
 message_id uuid PRIMARY KEY, dispatch_id uuid NOT NULL,
 run_id uuid NOT NULL, attempt_id uuid NOT NULL, worker_id text NOT NULL,
 fencing_generation bigint NOT NULL CHECK(fencing_generation>0),
 lease_seconds integer NOT NULL CHECK(lease_seconds BETWEEN 1 AND 3600),
 message_sha256 text NOT NULL CHECK(message_sha256 ~ '^[0-9a-f]{64}$'),
 created_at timestamptz NOT NULL CHECK(isfinite(created_at)),
 FOREIGN KEY(dispatch_id,run_id,attempt_id,worker_id,fencing_generation)
 REFERENCES crawler.outbox_messages(dispatch_id,run_id,attempt_id,worker_id,fencing_generation)
);
CREATE TABLE crawler.execution_control_receipts (
 control_message_id uuid PRIMARY KEY, commit_id uuid NOT NULL UNIQUE,
 dispatch_id uuid NOT NULL,run_id uuid NOT NULL,attempt_id uuid NOT NULL,worker_id text NOT NULL,
 fencing_generation bigint NOT NULL CHECK(fencing_generation>0),
 kind text NOT NULL CHECK(kind IN ('CANCEL','LEASE_RENEW')),
 status text NOT NULL CHECK(status IN ('APPLIED','REJECTED')),
 message_sha256 text NOT NULL CHECK(message_sha256 ~ '^[0-9a-f]{64}$'),
 receipt_sha256 text NOT NULL CHECK(receipt_sha256 ~ '^[0-9a-f]{64}$'),
 code text CHECK(code IS NULL OR code IN ('WORKER_CONTROL_EXECUTION_FAILED','WORKER_CONTROL_LEASE_EXPIRED','WORKER_CONTROL_LEASE_RESULT_INVALID')),
 lease_expires_at timestamptz CHECK(lease_expires_at IS NULL OR isfinite(lease_expires_at)),
 certificate_sha256 text NOT NULL CHECK(certificate_sha256 ~ '^[0-9a-f]{64}$'),
 committed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 CHECK((status='REJECTED' AND code IS NOT NULL AND lease_expires_at IS NULL) OR
       (status='APPLIED' AND code IS NULL AND ((kind='CANCEL' AND lease_expires_at IS NULL) OR (kind='LEASE_RENEW' AND lease_expires_at IS NOT NULL)))),
 FOREIGN KEY(dispatch_id,run_id,attempt_id,worker_id,fencing_generation)
 REFERENCES crawler.outbox_messages(dispatch_id,run_id,attempt_id,worker_id,fencing_generation)
);

CREATE FUNCTION crawler.persist_lease_control(p_dispatch uuid,p_message uuid,p_sha text,p_seconds integer,p_created timestamptz)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,crawler AS $$
DECLARE v crawler.outbox_messages%ROWTYPE; v_hash text;
BEGIN
 PERFORM crawler.lock_dispatch_assignment(p_dispatch);
 SELECT o.* INTO v FROM crawler.outbox_messages o JOIN crawler.run_attempts a USING(attempt_id)
 JOIN crawler.runs r ON r.run_id=a.run_id WHERE o.dispatch_id=p_dispatch
 AND r.active_attempt_id=a.attempt_id AND r.fencing_generation=a.fencing_generation
 AND a.state IN ('LEASED','RUNNING') AND a.accepted_at IS NOT NULL AND a.lease_expires_at>clock_timestamp();
 IF NOT FOUND OR p_sha !~ '^[0-9a-f]{64}$' OR p_seconds NOT BETWEEN 1 AND 3600 OR p_created IS DISTINCT FROM v.created_at THEN
  RAISE EXCEPTION USING ERRCODE='23514',MESSAGE='lease control binding invalid'; END IF;
 IF (SELECT count(*) FROM crawler.lease_control_commands c WHERE c.dispatch_id=p_dispatch AND NOT EXISTS
 (SELECT 1 FROM crawler.execution_control_receipts a WHERE a.control_message_id=c.message_id))>=31 THEN
  RAISE EXCEPTION USING ERRCODE='23514',MESSAGE='lease control pending quota'; END IF;
 INSERT INTO crawler.lease_control_commands VALUES(p_message,v.dispatch_id,v.run_id,v.attempt_id,v.worker_id,v.fencing_generation,p_seconds,p_sha,p_created)
 ON CONFLICT(message_id) DO NOTHING;
 SELECT message_sha256 INTO v_hash FROM crawler.lease_control_commands WHERE message_id=p_message AND dispatch_id=p_dispatch AND lease_seconds=p_seconds;
 IF v_hash IS DISTINCT FROM p_sha THEN RAISE EXCEPTION USING ERRCODE='23514',MESSAGE='lease control conflict'; END IF;
END $$;

CREATE FUNCTION crawler.commit_execution_control(
 p_message uuid,p_commit uuid,p_dispatch uuid,p_worker text,p_generation bigint,
 p_kind text,p_status text,p_message_sha text,p_receipt_sha text,p_code text,p_expires timestamptz,p_certificate text)
RETURNS TABLE(out_commit uuid,out_duplicate boolean)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,crawler AS $$
DECLARE v crawler.outbox_messages%ROWTYPE; v_receipt crawler.execution_control_receipts%ROWTYPE; v_expiry timestamptz;
BEGIN
 PERFORM crawler.lock_dispatch_assignment(p_dispatch);
 SELECT o.* INTO v FROM crawler.outbox_messages o
 JOIN crawler.run_attempts a USING(attempt_id) JOIN crawler.runs r ON r.run_id=a.run_id
 WHERE o.dispatch_id=p_dispatch AND o.worker_id=p_worker AND o.fencing_generation=p_generation
 AND r.active_attempt_id=a.attempt_id AND r.fencing_generation=a.fencing_generation AND a.accepted_at IS NOT NULL;
 IF NOT FOUND THEN RAISE EXCEPTION USING ERRCODE='23514',MESSAGE='control receipt fenced'; END IF;
 SELECT lease_expires_at INTO v_expiry FROM crawler.run_attempts WHERE attempt_id=v.attempt_id;
 SELECT * INTO v_receipt FROM crawler.execution_control_receipts WHERE control_message_id=p_message;
 IF FOUND THEN
  IF v_receipt.receipt_sha256 IS DISTINCT FROM p_receipt_sha OR v_receipt.dispatch_id<>p_dispatch THEN
   RAISE EXCEPTION USING ERRCODE='23514',MESSAGE='control receipt conflict'; END IF;
  RETURN QUERY SELECT v_receipt.commit_id,true; RETURN;
 END IF;
 IF p_kind='CANCEL' THEN
  IF NOT EXISTS(SELECT 1 FROM crawler.control_intents WHERE message_id=p_message AND dispatch_id=p_dispatch) THEN
   RAISE EXCEPTION USING ERRCODE='23514',MESSAGE='unknown cancel command'; END IF;
 ELSIF p_kind='LEASE_RENEW' THEN
  IF NOT EXISTS(SELECT 1 FROM crawler.lease_control_commands WHERE message_id=p_message AND dispatch_id=p_dispatch AND message_sha256=p_message_sha)
   OR (p_status='APPLIED' AND (p_expires IS NULL OR p_expires>v_expiry)) THEN
   RAISE EXCEPTION USING ERRCODE='23514',MESSAGE='unknown renewal authority'; END IF;
 ELSE RAISE EXCEPTION USING ERRCODE='23514',MESSAGE='unknown control kind'; END IF;
 INSERT INTO crawler.execution_control_receipts(control_message_id,commit_id,dispatch_id,run_id,attempt_id,worker_id,fencing_generation,
 kind,status,message_sha256,receipt_sha256,code,lease_expires_at,certificate_sha256)
 VALUES(p_message,p_commit,v.dispatch_id,v.run_id,v.attempt_id,v.worker_id,v.fencing_generation,p_kind,p_status,p_message_sha,p_receipt_sha,NULLIF(p_code,''),p_expires,p_certificate);
 RETURN QUERY SELECT p_commit,false;
END $$;

CREATE FUNCTION crawler.guard_execution_control_append_only() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,crawler AS $$
BEGIN RAISE EXCEPTION USING ERRCODE='23514',MESSAGE='execution control evidence is append-only';END $$;
CREATE TRIGGER guard_lease_control_commands BEFORE UPDATE OR DELETE ON crawler.lease_control_commands
FOR EACH ROW EXECUTE FUNCTION crawler.guard_execution_control_append_only();
CREATE TRIGGER guard_execution_control_receipts BEFORE UPDATE OR DELETE ON crawler.execution_control_receipts
FOR EACH ROW EXECUTE FUNCTION crawler.guard_execution_control_append_only();
REVOKE ALL ON FUNCTION crawler.guard_execution_control_append_only() FROM PUBLIC;

-- A sent-but-unconfirmed command is not terminal; it may later become stale.
ALTER TABLE crawler.control_intents DROP CONSTRAINT control_intent_terminal_shape;
CREATE OR REPLACE FUNCTION crawler.claim_control_intent(p_intent uuid,p_claim uuid,p_lease_seconds integer)
RETURNS TABLE(out_intent uuid,out_message uuid,out_run uuid,out_attempt uuid,out_dispatch uuid,out_worker text,
 out_generation bigint,out_reason text,out_claim uuid,out_attempt_count bigint)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,crawler AS $$
BEGIN
 IF p_intent IS NULL OR p_claim IS NULL OR p_lease_seconds NOT BETWEEN 5 AND 300 THEN
 RAISE EXCEPTION USING ERRCODE='23514',MESSAGE='control intent claim invalid'; END IF;
 RETURN QUERY UPDATE crawler.control_intents i SET claim_id=p_claim,claim_expires_at=clock_timestamp()+make_interval(secs=>p_lease_seconds),attempt_count=i.attempt_count+1
 WHERE i.intent_id=p_intent AND i.stale_at IS NULL AND i.available_at<=clock_timestamp()
 AND (i.claim_id IS NULL OR i.claim_expires_at<=clock_timestamp())
 AND NOT EXISTS(SELECT 1 FROM crawler.execution_control_receipts x WHERE x.control_message_id=i.message_id)
 RETURNING i.intent_id,i.message_id,i.run_id,i.attempt_id,i.dispatch_id,i.worker_id,i.fencing_generation,i.reason_code,i.claim_id,i.attempt_count;
END $$;
CREATE OR REPLACE FUNCTION crawler.claim_next_control_intent(p_claim uuid,p_lease_seconds integer)
RETURNS TABLE(out_intent uuid,out_message uuid,out_run uuid,out_attempt uuid,out_dispatch uuid,out_worker text,
 out_generation bigint,out_reason text,out_claim uuid,out_attempt_count bigint)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,crawler AS $$
DECLARE v_intent uuid;
BEGIN
 IF p_claim IS NULL OR p_lease_seconds NOT BETWEEN 5 AND 300 THEN RAISE EXCEPTION USING ERRCODE='23514',MESSAGE='control intent claim invalid'; END IF;
 SELECT i.intent_id INTO v_intent FROM crawler.control_intents i WHERE i.stale_at IS NULL AND i.available_at<=clock_timestamp()
 AND (i.claim_id IS NULL OR i.claim_expires_at<=clock_timestamp())
 AND NOT EXISTS(SELECT 1 FROM crawler.execution_control_receipts x WHERE x.control_message_id=i.message_id)
 ORDER BY i.available_at,i.intent_id LIMIT 1 FOR UPDATE SKIP LOCKED;
 IF v_intent IS NULL THEN RETURN; END IF;
 RETURN QUERY SELECT * FROM crawler.claim_control_intent(v_intent,p_claim,p_lease_seconds);
END $$;
CREATE OR REPLACE FUNCTION crawler.mark_control_intent_delivered(p_intent uuid,p_claim uuid)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,crawler AS $$
DECLARE n integer;
BEGIN
 UPDATE crawler.control_intents SET delivered_at=COALESCE(delivered_at,clock_timestamp()),available_at=clock_timestamp()+interval '5 seconds',claim_id=NULL,claim_expires_at=NULL,last_error_code=NULL
 WHERE intent_id=p_intent AND claim_id=p_claim AND stale_at IS NULL;
 GET DIAGNOSTICS n=ROW_COUNT;RETURN n=1;
END $$;
CREATE OR REPLACE FUNCTION crawler.release_control_intent(p_intent uuid,p_claim uuid,p_delay_seconds integer,p_error text)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,crawler AS $$
DECLARE n integer;
BEGIN
 IF p_delay_seconds NOT BETWEEN 0 AND 3600 OR p_error !~ '^[A-Z0-9_]{3,96}$' THEN RAISE EXCEPTION USING ERRCODE='23514',MESSAGE='control retry invalid';END IF;
 UPDATE crawler.control_intents SET claim_id=NULL,claim_expires_at=NULL,available_at=clock_timestamp()+make_interval(secs=>p_delay_seconds),last_error_code=p_error
 WHERE intent_id=p_intent AND claim_id=p_claim AND stale_at IS NULL;
 GET DIAGNOSTICS n=ROW_COUNT;RETURN n=1;
END $$;
CREATE OR REPLACE FUNCTION crawler.mark_control_intent_stale(p_intent uuid,p_claim uuid,p_error text)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,crawler AS $$
DECLARE n integer;
BEGIN
 IF p_error !~ '^[A-Z0-9_]{3,96}$' THEN RAISE EXCEPTION USING ERRCODE='23514',MESSAGE='control stale invalid';END IF;
 UPDATE crawler.control_intents SET stale_at=clock_timestamp(),claim_id=NULL,claim_expires_at=NULL,last_error_code=p_error
 WHERE intent_id=p_intent AND claim_id=p_claim AND stale_at IS NULL
 AND NOT EXISTS(SELECT 1 FROM crawler.execution_control_receipts x WHERE x.control_message_id=control_intents.message_id);
 GET DIAGNOSTICS n=ROW_COUNT;RETURN n=1;
END $$;

REVOKE ALL ON TABLE crawler.lease_control_commands,crawler.execution_control_receipts FROM PUBLIC,crawler_gateway,crawler_relay,crawler_registry,crawler_migrator;
CREATE VIEW crawler.control_intent_worker_projection WITH(security_barrier=true) AS
 SELECT message_id,dispatch_id,worker_id,reason_code,stale_at FROM crawler.control_intents;
REVOKE ALL ON TABLE crawler.control_intent_worker_projection FROM PUBLIC,crawler_relay,crawler_registry,crawler_migrator;
GRANT SELECT ON TABLE crawler.lease_control_commands,crawler.execution_control_receipts,crawler.control_intent_worker_projection TO crawler_gateway;
REVOKE ALL ON FUNCTION crawler.persist_lease_control(uuid,uuid,text,integer,timestamptz),
 crawler.commit_execution_control(uuid,uuid,uuid,text,bigint,text,text,text,text,text,timestamptz,text)
 FROM PUBLIC,crawler_relay,crawler_registry,crawler_migrator;
GRANT EXECUTE ON FUNCTION crawler.persist_lease_control(uuid,uuid,text,integer,timestamptz),
 crawler.commit_execution_control(uuid,uuid,uuid,text,bigint,text,text,text,text,text,timestamptz,text) TO crawler_gateway;
