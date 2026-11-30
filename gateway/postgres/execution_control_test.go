package postgres

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"crawler-platform/contracts/gateway/controlplane"
	"crawler-platform/contracts/gateway/identity"
	"crawler-platform/contracts/gateway/server"
	v2 "crawler-platform/contracts/gen/agent/v2"
	controlv1 "crawler-platform/contracts/gen/control/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type observedControlBackend struct {
	server.Backend
	confirmed     atomic.Int32
	confirmError  atomic.Value
	terminalError atomic.Value
}

func (b *observedControlBackend) BindExecution(ctx context.Context, p identity.Principal, r *controlv1.BindRequest) (*controlv1.BindResponse, error) {
	return b.Backend.(server.ExecutionControlBackend).BindExecution(ctx, p, r)
}
func (b *observedControlBackend) ConfirmControl(ctx context.Context, p identity.Principal, r *controlv1.ControlReceipt) (*controlv1.ControlCommitted, error) {
	response, err := b.Backend.(server.ExecutionControlBackend).ConfirmControl(ctx, p, r)
	if err == nil {
		b.confirmed.Add(1)
	} else {
		b.confirmError.Store(err.Error())
	}
	return response, err
}
func (b *observedControlBackend) CommitTerminal(ctx context.Context, p identity.Principal, m *v2.WorkerTaskMessage) (server.TerminalCommit, error) {
	response, err := b.Backend.CommitTerminal(ctx, p, m)
	if err != nil {
		b.terminalError.Store(err.Error())
	}
	return response, err
}

func TestNativeWorkerControlledRenewAndCancelOverMTLS(t *testing.T) {
	testNativeWorkerAgentScenario(t, false, false, false, true, false, false, true)
}

func checkNativeControlledWorker(t *testing.T, f *fixture, ctx context.Context, dir, dispatch, attempt, token string, bus *server.ControlBus, observed *observedControlBackend, deadline time.Time) {
	t.Helper()
	for {
		var state string
		var records int
		if err := f.pool.QueryRow(ctx, `SELECT state,(SELECT count(*) FROM crawler.stream_records WHERE dispatch_id=$1 AND data=convert_to('live-head','UTF8')) FROM crawler.run_attempts WHERE attempt_id=$2`, dispatch, attempt).Scan(&state, &records); err != nil {
			t.Fatal(err)
		}
		if state == "RUNNING" && records == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("controlled Python never started/live-committed")
		}
		time.Sleep(5 * time.Millisecond)
	}
	svc, err := controlplane.NewWithDownstream(f.backend, bus)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = svc.RenewLease(ctx, f.principal, dispatch, digest([]byte(token)), 1, 1200); err != nil {
		t.Fatal(err)
	}
	for observed.confirmed.Load() < 1 {
		if time.Now().After(deadline) {
			t.Fatal("renewal ControlAck not committed")
		}
		time.Sleep(5 * time.Millisecond)
	}
	op := controlplane.OperatorPrincipal{ID: "uid:1001", Role: controlplane.OperatorRole, UID: 1001}
	if _, err = f.backend.EnqueueOperatorCancelIntent(ctx, op, dispatch, "USER_CANCELLED"); err != nil {
		t.Fatal(err)
	}
	req := &controlv1.BindRequest{WorkerId: f.principal.WorkerID, RunId: "", AttemptId: attempt, DispatchId: dispatch, FencingGeneration: 1, TokenSha256: digest([]byte(token))}
	if err = f.pool.QueryRow(ctx, `SELECT run_id::text FROM crawler.run_attempts WHERE attempt_id=$1`, attempt).Scan(&req.RunId); err != nil {
		t.Fatal(err)
	}
	bound, err := f.backend.BindExecution(ctx, f.principal, req)
	if err != nil {
		t.Fatal(err)
	}
	var cancelFrame *v2.MasterTaskMessage
	for _, m := range bound.PendingControls {
		if m.GetCancelTask() != nil {
			cancelFrame = m
		}
	}
	if cancelFrame == nil {
		t.Fatal("durable cancel command missing")
	}
	if err = bus.SendTask(ctx, f.principal.WorkerID, cancelFrame); err != nil {
		t.Fatal(err)
	}
	for {
		var state string
		var resolutions, receipts int
		if err = f.pool.QueryRow(ctx, `SELECT state,(SELECT count(*) FROM crawler.dispatch_resolutions WHERE dispatch_id=$1 AND terminal_status='CANCELLED'),(SELECT count(*) FROM crawler.execution_control_receipts WHERE dispatch_id=$1 AND status='APPLIED') FROM crawler.run_attempts WHERE attempt_id=$2`, dispatch, attempt).Scan(&state, &resolutions, &receipts); err != nil {
			t.Fatal(err)
		}
		if state == "CANCELLED" && resolutions == 1 && receipts == 2 && observed.confirmed.Load() >= 2 {
			break
		}
		if time.Now().After(deadline) {
			raw, _ := readObservedJournal(filepath.Join(dir, "journal.json"))
			var image struct {
				Records map[string]struct {
					Phase        string `json:"phase"`
					TerminalSent bool   `json:"terminal_sent"`
				} `json:"records"`
			}
			_ = json.Unmarshal(raw, &image)
			ledger, _ := os.ReadFile(filepath.Join(dir, "controls.json"))
			var controlImage struct {
				Records map[string]struct {
					State string `json:"state"`
					Ack   struct {
						Status string `json:"status"`
						Code   string `json:"code"`
					} `json:"ack"`
				} `json:"records"`
			}
			_ = json.Unmarshal(ledger, &controlImage)
			t.Fatalf("controlled completion timeout: state=%s resolutions=%d receipts=%d local=%+v controls=%+v confirm_error=%v terminal_error=%v", state, resolutions, receipts, image.Records[dispatch], controlImage.Records, observed.confirmError.Load(), observed.terminalError.Load())
		}
		time.Sleep(5 * time.Millisecond)
	}
	// Re-delivery must replay FINAL/PG receipt without calling the executor.
	if err = bus.SendTask(ctx, f.principal.WorkerID, cancelFrame); err != nil {
		t.Fatal(err)
	}
	for observed.confirmed.Load() < 3 {
		if time.Now().After(deadline) {
			t.Fatal("duplicate cancel receipt not replayed")
		}
		time.Sleep(5 * time.Millisecond)
	}
	for {
		raw, readErr := readObservedJournal(filepath.Join(dir, "journal.json"))
		var image struct {
			Records map[string]struct {
				TerminalAck bool `json:"terminal_ack"`
			} `json:"records"`
		}
		if readErr == nil && json.Unmarshal(raw, &image) == nil && image.Records[dispatch].TerminalAck {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("cancel terminal receipt missing")
		}
		time.Sleep(5 * time.Millisecond)
	}
	count, err := os.ReadFile(filepath.Join(dir, "executions.txt"))
	if os.IsNotExist(err) {
		count, err = os.ReadFile(filepath.Join(dir, "runs", "attempt-"+attempt, "executions.txt"))
	}
	if err != nil || string(count) != "1" {
		t.Fatal("controlled task executed twice")
	}
}

func nativeControlRequest(o *v2.MasterTaskMessage) *controlv1.BindRequest {
	e := o.Envelope
	return &controlv1.BindRequest{WorkerId: e.WorkerId, RunId: e.RunId, AttemptId: e.AttemptId, DispatchId: e.DispatchId, FencingGeneration: e.GetFencingGeneration(), TokenSha256: digest([]byte(e.LeaseToken))}
}
func nativeControlReceipt(r *controlv1.BindRequest, m *v2.MasterTaskMessage) *controlv1.ControlReceipt {
	raw, _ := (proto.MarshalOptions{Deterministic: true}).Marshal(m)
	kind := controlv1.ControlKind_CANCEL
	if m.GetLeaseRenew() != nil {
		kind = controlv1.ControlKind_LEASE_RENEW
	}
	return &controlv1.ControlReceipt{Binding: proto.Clone(r).(*controlv1.BindRequest), ControlMessageId: m.Envelope.MessageId, MessageSha256: digest(raw), Kind: kind, Status: controlv1.ControlStatus_APPLIED}
}
func TestNativeExecutionControlCancelReceiptIsIdempotentAndStopsRetry(t *testing.T) {
	f := native(t)
	o := prepareStartedAttempt(t, f, "execution-control-cancel")
	ctx := context.Background()
	b, err := New(rolePool(t, f, "crawler_gateway"), f.source, f.backend.validate)
	if err != nil {
		t.Fatal(err)
	}
	op := controlplane.OperatorPrincipal{ID: "uid:1001", Role: controlplane.OperatorRole, UID: 1001}
	i, err := b.EnqueueOperatorCancelIntent(ctx, op, o.Envelope.DispatchId, "USER_CANCELLED")
	if err != nil {
		t.Fatal(err)
	}
	r := nativeControlRequest(o)
	bound, err := b.BindExecution(ctx, f.principal, r)
	if err != nil || len(bound.PendingControls) != 1 || bound.PendingControls[0].Envelope.MessageId != i.MessageID {
		t.Fatalf("authority/pending control: %v", err)
	}
	claim, _ := uuid()
	var message string
	if err = b.pool.QueryRow(ctx, `SELECT out_message::text FROM crawler.claim_control_intent($1,$2,30)`, i.IntentID, claim).Scan(&message); err != nil {
		t.Fatal(err)
	}
	if ok, err := b.MarkControlIntentDelivered(ctx, i.IntentID, claim); err != nil || !ok {
		t.Fatal("transport mark")
	}
	if _, err = f.pool.Exec(ctx, `UPDATE crawler.control_intents SET available_at=clock_timestamp() WHERE intent_id=$1`, i.IntentID); err != nil {
		t.Fatal(err)
	}
	claim2, _ := uuid()
	if err = b.pool.QueryRow(ctx, `SELECT out_message::text FROM crawler.claim_control_intent($1,$2,30)`, i.IntentID, claim2).Scan(&message); err != nil || message != i.MessageID {
		t.Fatal("sent-but-unconfirmed command stopped retry")
	}
	receipt := nativeControlReceipt(r, bound.PendingControls[0])
	first, err := b.ConfirmControl(ctx, f.principal, receipt)
	if err != nil {
		t.Fatal(err)
	}
	second, err := b.ConfirmControl(ctx, f.principal, receipt)
	if err != nil || !second.Duplicate || second.CommitId != first.CommitId {
		t.Fatal("control receipt replay not idempotent")
	}
	bad := proto.Clone(receipt).(*controlv1.ControlReceipt)
	bad.Status = controlv1.ControlStatus_REJECTED
	bad.Code = "WORKER_CONTROL_EXECUTION_FAILED"
	if _, err = b.ConfirmControl(ctx, f.principal, bad); err == nil {
		t.Fatal("conflicting control receipt overwritten")
	}
	if _, err = f.pool.Exec(ctx, `UPDATE crawler.control_intents SET claim_id=NULL,claim_expires_at=NULL,available_at=clock_timestamp() WHERE intent_id=$1`, i.IntentID); err != nil {
		t.Fatal(err)
	}
	claim3, _ := uuid()
	var count int
	if err = b.pool.QueryRow(ctx, `SELECT count(*) FROM crawler.claim_control_intent($1,$2,30)`, i.IntentID, claim3).Scan(&count); err != nil || count != 0 {
		t.Fatal("confirmed control retried")
	}
	var receipts int
	if err = f.pool.QueryRow(ctx, `SELECT count(*) FROM crawler.execution_control_receipts WHERE dispatch_id=$1`, o.Envelope.DispatchId).Scan(&receipts); err != nil || receipts != 1 {
		t.Fatal("receipt duplicated")
	}
}

func TestNativeExecutionControlBindingRejectsUnacceptedAndFenced(t *testing.T) {
	f := native(t)
	o := f.assignment(t, "execution-control-binding")
	r := nativeControlRequest(o)
	ctx := context.Background()
	if _, err := f.backend.BindExecution(ctx, f.principal, r); err == nil {
		t.Fatal("unaccepted attempt gained execution authority")
	}
	if _, err := f.backend.Accept(ctx, f.principal, acceptedMessage(o)); err != nil {
		t.Fatal(err)
	}
	if _, err := f.backend.BindExecution(ctx, f.principal, r); err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"worker", "generation", "hash", "run"} {
		bad := proto.Clone(r).(*controlv1.BindRequest)
		switch field {
		case "worker":
			bad.WorkerId = "other"
		case "generation":
			bad.FencingGeneration++
		case "hash":
			bad.TokenSha256 = digest([]byte("wrong"))
		case "run":
			bad.RunId, _ = uuid()
		}
		if response, err := f.backend.BindExecution(ctx, f.principal, bad); err == nil || response != nil {
			t.Fatalf("wrong %s gained authority", field)
		}
	}
}

func TestNativeExecutionControlRenewReceiptCannotExceedPGDeadline(t *testing.T) {
	f := native(t)
	o := prepareStartedAttempt(t, f, "execution-control-renew")
	ctx := context.Background()
	r := nativeControlRequest(o)
	b, err := New(rolePool(t, f, "crawler_gateway"), f.source, f.backend.validate)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = b.RenewLease(ctx, f.principal, o.Envelope.DispatchId, r.TokenSha256, int64(r.FencingGeneration), 1200); err != nil {
		t.Fatal(err)
	}
	bound, err := b.BindExecution(ctx, f.principal, r)
	if err != nil {
		t.Fatal(err)
	}
	e := proto.Clone(bound.Envelope).(*v2.TaskEnvelope)
	e.MessageId, _ = uuid()
	m := &v2.MasterTaskMessage{Envelope: e, Body: &v2.MasterTaskMessage_LeaseRenew{LeaseRenew: &v2.LeaseRenew{LeaseSeconds: 1200}}}
	receipt := nativeControlReceipt(r, m)
	receipt.LeaseExpiresAt = bound.LeaseExpiresAt
	if _, err = b.ConfirmControl(ctx, f.principal, receipt); err == nil {
		t.Fatal("unissued renewal confirmed")
	}
	if err = b.PersistLeaseControl(ctx, f.principal, m); err != nil {
		t.Fatal(err)
	}
	if _, err = b.ConfirmControl(ctx, f.principal, receipt); err != nil {
		t.Fatal(err)
	}
	e.MessageId, _ = uuid()
	if err = b.PersistLeaseControl(ctx, f.principal, m); err != nil {
		t.Fatal(err)
	}
	bad := nativeControlReceipt(r, m)
	bad.LeaseExpiresAt = timestamppb.New(bound.LeaseExpiresAt.AsTime().AddDate(1, 0, 0))
	if _, err = b.ConfirmControl(ctx, f.principal, bad); err == nil {
		t.Fatal("Worker invented lease deadline")
	}
}

func TestNativeExecutionControlReceiptTablesAreAppendOnlyAndRestricted(t *testing.T) {
	f := native(t)
	ctx := context.Background()
	for _, role := range []string{"crawler_gateway", "crawler_relay", "crawler_registry", "crawler_migrator"} {
		for _, table := range []string{"crawler.execution_control_receipts", "crawler.lease_control_commands"} {
			for _, privilege := range []string{"INSERT", "UPDATE", "DELETE", "TRUNCATE"} {
				var allowed bool
				if err := f.pool.QueryRow(ctx, `SELECT has_table_privilege($1,$2,$3)`, role, table, privilege).Scan(&allowed); err != nil || allowed {
					t.Fatalf("broad receipt mutation grant role=%s table=%s privilege=%s", role, table, privilege)
				}
			}
		}
		var allowed bool
		if err := f.pool.QueryRow(ctx, `SELECT has_function_privilege($1,'crawler.commit_execution_control(uuid,uuid,uuid,text,bigint,text,text,text,text,text,timestamp with time zone,text)','EXECUTE')`, role).Scan(&allowed); err != nil || allowed != (role == "crawler_gateway") {
			t.Fatalf("control definer wrong role grant: %s err=%v", role, err)
		}
	}
	o := prepareStartedAttempt(t, f, "control-append-only")
	op := controlplane.OperatorPrincipal{ID: "uid:1001", Role: controlplane.OperatorRole, UID: 1001}
	if _, err := f.backend.EnqueueOperatorCancelIntent(ctx, op, o.Envelope.DispatchId, "USER_CANCELLED"); err != nil {
		t.Fatal(err)
	}
	bound, err := f.backend.BindExecution(ctx, f.principal, nativeControlRequest(o))
	if err != nil {
		t.Fatal(err)
	}
	receipt := nativeControlReceipt(nativeControlRequest(o), bound.PendingControls[0])
	if _, err = f.backend.ConfirmControl(ctx, f.principal, receipt); err != nil {
		t.Fatal(err)
	}
	if _, err = f.pool.Exec(ctx, `UPDATE crawler.execution_control_receipts SET status='REJECTED',code='WORKER_CONTROL_EXECUTION_FAILED' WHERE control_message_id=$1`, receipt.ControlMessageId); err == nil {
		t.Fatal("receipt history rewritten by owner")
	}
	if _, err = f.pool.Exec(ctx, `DELETE FROM crawler.execution_control_receipts WHERE control_message_id=$1`, receipt.ControlMessageId); err == nil {
		t.Fatal("receipt history deleted by owner")
	}
}
