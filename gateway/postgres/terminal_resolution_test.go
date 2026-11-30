package postgres

import (
	"context"
	"testing"
	"time"

	"crawler-platform/contracts/gateway/controlplane"
	"crawler-platform/contracts/gateway/identity"
	redisstream "crawler-platform/contracts/gateway/redis"
	v2 "crawler-platform/contracts/gen/agent/v2"
	"google.golang.org/protobuf/proto"
)

func terminalMessage(base *v2.WorkerTaskMessage, report *v2.TerminalReport) *v2.WorkerTaskMessage {
	e := proto.Clone(base.Envelope).(*v2.TaskEnvelope)
	e.MessageId, _ = uuid()
	return &v2.WorkerTaskMessage{Envelope: e, Body: &v2.WorkerTaskMessage_TerminalReport{TerminalReport: report}}
}

func startRunning(t *testing.T, f *fixture, offer *v2.MasterTaskMessage) {
	t.Helper()
	ctx := context.Background()
	tx, err := f.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollback(tx)
	if _, err = tx.Exec(ctx, `UPDATE crawler.run_attempts SET state='RUNNING',started_at=clock_timestamp() WHERE attempt_id=$1`, offer.Envelope.AttemptId); err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec(ctx, `UPDATE crawler.runs SET state='RUNNING' WHERE run_id=$1`, offer.Envelope.RunId); err != nil {
		t.Fatal(err)
	}
	if tx.Commit(ctx) != nil {
		t.Fatal("start fixture failed")
	}
}

func TestNativeCommitTerminalPersistsThenAcksDelivery(t *testing.T) {
	f := native(t)
	offer := f.assignment(t, "terminal-success")
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if _, err := f.backend.Accept(ctx, f.principal, acceptedMessage(offer)); err != nil {
		t.Fatal(err)
	}
	startRunning(t, f, offer)
	source := &lifecycleSource{checker: f.backend.relayResolution()}
	f.backend.source = source
	var payloadHash string
	if err := f.pool.QueryRow(ctx, `SELECT encode(sha256(convert_to(task_payload::text,'UTF8')),'hex') FROM crawler.outbox_messages WHERE dispatch_id=$1`, offer.Envelope.DispatchId).Scan(&payloadHash); err != nil {
		t.Fatal(err)
	}
	delivery := redisstream.Delivery{StreamEntryID: "9-1", DispatchID: offer.Envelope.DispatchId, RunID: offer.Envelope.RunId,
		AttemptID: offer.Envelope.AttemptId, WorkerID: f.principal.WorkerID, FencingGeneration: int64(offer.Envelope.GetFencingGeneration()),
		PayloadSHA256: payloadHash, AdmissionID: admissionID(t, f, offer.Envelope.DispatchId)}
	if err := f.backend.rememberDelivery(delivery); err != nil {
		t.Fatal(err)
	}
	exitCode := int64(0)
	report := terminalMessage(acceptedMessage(offer), &v2.TerminalReport{Status: v2.TerminalStatus_SUCCEEDED, ExitCode: &exitCode})
	resolved, err := f.backend.CommitTerminal(ctx, f.principal, report)
	if err != nil || resolved.Duplicate || resolved.Status != v2.TerminalStatus_SUCCEEDED || resolved.CommitID == "" {
		t.Fatalf("resolution=%+v err=%v", resolved, err)
	}
	if len(f.backend.PendingDeliveries(offer.Envelope.DispatchId)) != 0 || len(source.acked) != 1 || source.acked[0].StreamEntryID != "9-1" {
		t.Fatalf("ack=%+v pending=%d", source.acked, len(f.backend.PendingDeliveries(offer.Envelope.DispatchId)))
	}
	var state, outcome string
	if err = f.pool.QueryRow(ctx, `SELECT r.state,d.outcome FROM crawler.runs r JOIN crawler.dispatch_resolutions d ON d.run_id=r.run_id WHERE d.dispatch_id=$1`, offer.Envelope.DispatchId).Scan(&state, &outcome); err != nil || state != "SUCCEEDED" || outcome != "terminal" {
		t.Fatalf("state=%s outcome=%s err=%v", state, outcome, err)
	}
	again, err := f.backend.CommitTerminal(ctx, f.principal, terminalMessage(report, report.GetTerminalReport()))
	if err != nil || !again.Duplicate || again.CommitID != resolved.CommitID {
		t.Fatalf("duplicate=%+v err=%v", again, err)
	}
	conflict := terminalMessage(report, &v2.TerminalReport{Status: v2.TerminalStatus_FAILED, Failure: v2.FailureKind_EXECUTION_FAILURE})
	if _, err = f.backend.CommitTerminal(ctx, f.principal, conflict); err == nil {
		t.Fatal("conflicting terminal committed")
	}
}

func TestNativeLateTerminalAfterFencingIsRejectedAndRetainsDelivery(t *testing.T) {
	f := native(t)
	old := f.assignment(t, "late-terminal-after-fencing")
	_, oldHash, _ := supersedeAssignment(t, f, old)
	ctx := context.Background()
	source := &lifecycleSource{}
	f.backend.source = source
	delivery := redisstream.Delivery{
		StreamEntryID:     "late-1",
		AdmissionID:       admissionID(t, f, old.Envelope.DispatchId),
		DispatchID:        old.Envelope.DispatchId,
		RunID:             old.Envelope.RunId,
		AttemptID:         old.Envelope.AttemptId,
		WorkerID:          f.principal.WorkerID,
		FencingGeneration: int64(old.Envelope.GetFencingGeneration()),
		PayloadSHA256:     oldHash,
	}
	if err := f.backend.rememberDelivery(delivery); err != nil {
		t.Fatal(err)
	}
	exitCode := int64(0)
	late := terminalMessage(acceptedMessage(old), &v2.TerminalReport{
		Status:   v2.TerminalStatus_SUCCEEDED,
		ExitCode: &exitCode,
	})
	_, err := f.backend.CommitTerminal(ctx, f.principal, late)
	expectCode(t, err, "PG_ASSIGNMENT_STALE")
	var resolutions int
	if err = f.pool.QueryRow(ctx, `SELECT count(*) FROM crawler.dispatch_resolutions WHERE dispatch_id=$1`, old.Envelope.DispatchId).Scan(&resolutions); err != nil {
		t.Fatal(err)
	}
	if resolutions != 0 || len(source.acked) != 0 || len(f.backend.PendingDeliveries(old.Envelope.DispatchId)) != 1 {
		t.Fatalf("late terminal changed durable state resolutions=%d acked=%d pending=%+v", resolutions, len(source.acked), f.backend.PendingDeliveries(old.Envelope.DispatchId))
	}
}

func TestNativeCommitTerminalDoesNotAckBeforeCommit(t *testing.T) {
	f := native(t)
	offer := f.assignment(t, "terminal-not-started")
	ctx := context.Background()
	if _, err := f.backend.Accept(ctx, f.principal, acceptedMessage(offer)); err != nil {
		t.Fatal(err)
	}
	source := &lifecycleSource{}
	f.backend.source = source
	delivery := redisstream.Delivery{StreamEntryID: "9-2", DispatchID: offer.Envelope.DispatchId, RunID: offer.Envelope.RunId,
		AttemptID: offer.Envelope.AttemptId, WorkerID: f.principal.WorkerID, FencingGeneration: 1,
		PayloadSHA256: digest([]byte(string(offer.GetTaskOffer().TaskJson))), AdmissionID: admissionID(t, f, offer.Envelope.DispatchId)}
	if err := f.backend.rememberDelivery(delivery); err != nil {
		t.Fatal(err)
	}
	exitCode := int64(0)
	_, err := f.backend.CommitTerminal(ctx, f.principal, terminalMessage(acceptedMessage(offer), &v2.TerminalReport{Status: v2.TerminalStatus_SUCCEEDED, ExitCode: &exitCode}))
	expectCode(t, err, "PG_TERMINAL_NOT_STARTED")
	if len(source.acked) != 0 || len(f.backend.PendingDeliveries(offer.Envelope.DispatchId)) != 1 {
		t.Fatal("uncommitted terminal acknowledged delivery")
	}
	var n int
	if f.pool.QueryRow(ctx, `SELECT count(*) FROM crawler.dispatch_resolutions WHERE dispatch_id=$1`, offer.Envelope.DispatchId).Scan(&n) != nil || n != 0 {
		t.Fatal("rejected terminal left resolution")
	}
}

func TestNativeCancelledRequiresPersistedIntentAndWorkerCannotReportLost(t *testing.T) {
	f := native(t)
	offer := f.assignment(t, "terminal-cancel-intent")
	ctx := context.Background()
	if _, err := f.backend.Accept(ctx, f.principal, acceptedMessage(offer)); err != nil {
		t.Fatal(err)
	}
	startRunning(t, f, offer)
	cancel := terminalMessage(acceptedMessage(offer), &v2.TerminalReport{Status: v2.TerminalStatus_CANCELLED, Failure: v2.FailureKind_TASK_CANCELLED})
	_, err := f.backend.CommitTerminal(ctx, f.principal, cancel)
	expectCode(t, err, "PG_CANCEL_NOT_REQUESTED")
	if _, err = f.pool.Exec(ctx, `UPDATE crawler.runs SET cancel_requested_at=clock_timestamp() WHERE run_id=$1`, offer.Envelope.RunId); err != nil {
		t.Fatal(err)
	}
	resolved, err := f.backend.CommitTerminal(ctx, f.principal, cancel)
	if err != nil || resolved.Status != v2.TerminalStatus_CANCELLED || resolved.CommitID == "" {
		t.Fatalf("cancel resolution=%+v err=%v", resolved, err)
	}

	f2 := native(t)
	offer2 := f2.assignment(t, "terminal-worker-lost-forbidden")
	if _, err := f2.backend.Accept(ctx, f2.principal, acceptedMessage(offer2)); err != nil {
		t.Fatal(err)
	}
	lost := terminalMessage(acceptedMessage(offer2), &v2.TerminalReport{Status: v2.TerminalStatus_LOST, Failure: v2.FailureKind_WORKER_LOST})
	_, err = f2.backend.CommitTerminal(ctx, f2.principal, lost)
	expectCode(t, err, "PG_WORKER_LOST_FORBIDDEN")
}

func TestNativeCancelRequestAndLeaseRenewAreDurableControlOperations(t *testing.T) {
	f := native(t)
	offer := f.assignment(t, "lifecycle-control")
	ctx := context.Background()
	if err := f.backend.RequestCancel(ctx, f.principal, offer.Envelope.DispatchId, "USER_CANCELLED"); err != nil {
		t.Fatalf("request cancel=%v", err)
	}
	var requested bool
	var reason string
	if err := f.pool.QueryRow(ctx, `SELECT cancel_requested_at IS NOT NULL,cancel_reason_code FROM crawler.runs WHERE run_id=$1`, offer.Envelope.RunId).Scan(&requested, &reason); err != nil || !requested || reason != "USER_CANCELLED" {
		t.Fatalf("cancel intent requested=%v reason=%s err=%v", requested, reason, err)
	}
	if binding, err := f.backend.ControlBinding(ctx, f.principal, offer.Envelope.DispatchId); err != nil || binding.WorkerID != f.principal.WorkerID || binding.LeaseToken != offer.Envelope.LeaseToken {
		t.Fatalf("cancel control binding=%+v err=%v", binding, err)
	}
	if _, err := f.backend.Accept(ctx, f.principal, acceptedMessage(offer)); err == nil {
		t.Fatal("cancelled assignment accepted")
	}

	f2 := native(t)
	offer2 := f2.assignment(t, "lifecycle-renew")
	tokenHash := digest([]byte(offer2.Envelope.LeaseToken))
	if expires, err := f2.backend.RenewLease(ctx, f2.principal, offer2.Envelope.DispatchId, tokenHash, 1, 60); err != nil || expires.IsZero() {
		t.Fatalf("renew expires=%v err=%v", expires, err)
	}
	if binding, err := f2.backend.ControlBinding(ctx, f2.principal, offer2.Envelope.DispatchId); err != nil || binding.FencingGeneration != 1 || binding.LeaseToken != offer2.Envelope.LeaseToken {
		t.Fatalf("renew control binding=%+v err=%v", binding, err)
	}
	if err := f2.backend.RequestCancel(ctx, f2.principal, offer2.Envelope.DispatchId, "USER_CANCELLED"); err != nil {
		t.Fatal(err)
	}
	if _, err := f2.backend.RenewLease(ctx, f2.principal, offer2.Envelope.DispatchId, tokenHash, 1, 60); err == nil {
		t.Fatal("cancelled lease renewed")
	}
}

func TestNativeOperatorCancelUsesIndependentAuditAndBinding(t *testing.T) {
	f := native(t)
	offer := f.assignment(t, "operator-cancel")
	ctx := context.Background()
	operator := controlplane.OperatorPrincipal{ID: "uid:1001", Role: controlplane.OperatorRole, UID: 1001, GID: 1001}
	if err := f.backend.RequestCancelOperator(ctx, operator, offer.Envelope.DispatchId, "USER_CANCELLED"); err != nil {
		t.Fatalf("operator cancel=%v", err)
	}
	binding, err := f.backend.ControlBindingOperator(ctx, operator, offer.Envelope.DispatchId)
	if err != nil || binding.WorkerID != f.principal.WorkerID || binding.LeaseToken != offer.Envelope.LeaseToken || binding.FencingGeneration != 1 {
		t.Fatalf("operator binding=%+v err=%v", binding, err)
	}
	var requested bool
	var actorKind, actorID, action, outcome string
	if err := f.pool.QueryRow(ctx, `SELECT actor_kind,actor_id,action,outcome
	FROM crawler.audit_events WHERE dispatch_id=$1 AND action='dispatch.cancel.requested'
	ORDER BY occurred_at DESC LIMIT 1`, offer.Envelope.DispatchId).Scan(&actorKind, &actorID, &action, &outcome); err != nil {
		t.Fatal(err)
	}
	if err := f.pool.QueryRow(ctx, `SELECT cancel_requested_at IS NOT NULL FROM crawler.runs WHERE run_id=$1`, offer.Envelope.RunId).Scan(&requested); err != nil {
		t.Fatal(err)
	}
	if !requested || actorKind != "operator" || actorID != operator.ID || action != "dispatch.cancel.requested" || outcome != "accepted" {
		t.Fatalf("operator audit requested=%v actor=%s/%s action=%s outcome=%s", requested, actorKind, actorID, action, outcome)
	}
	var certificate *string
	if err := f.pool.QueryRow(ctx, `SELECT certificate_sha256 FROM crawler.audit_events
 WHERE dispatch_id=$1 AND action='dispatch.cancel.requested' AND actor_id=$2
 ORDER BY occurred_at DESC LIMIT 1`, offer.Envelope.DispatchId, operator.ID).Scan(&certificate); err != nil {
		t.Fatal(err)
	}
	if certificate != nil {
		t.Fatalf("operator audit unexpectedly carried worker certificate: %q", *certificate)
	}
}

func TestNativeOperatorControlIntentIsDurableAndRetryable(t *testing.T) {
	f := native(t)
	offer := f.assignment(t, "operator-intent-retry")
	ctx := context.Background()
	operator := controlplane.OperatorPrincipal{ID: "uid:1001", Role: controlplane.OperatorRole, UID: 1001, GID: 1001}
	first, err := f.backend.EnqueueOperatorCancelIntent(ctx, operator, offer.Envelope.DispatchId, "USER_CANCELLED")
	if err != nil || first.IntentID == "" || first.MessageID == "" || first.DispatchID != offer.Envelope.DispatchId {
		t.Fatalf("enqueue intent=%+v err=%v", first, err)
	}
	second, err := f.backend.EnqueueOperatorCancelIntent(ctx, operator, offer.Envelope.DispatchId, "USER_CANCELLED")
	if err != nil || second.IntentID != first.IntentID || second.MessageID != first.MessageID {
		t.Fatalf("idempotent enqueue first=%+v second=%+v err=%v", first, second, err)
	}
	var n int
	if err := f.pool.QueryRow(ctx, `SELECT count(*) FROM crawler.control_intents WHERE intent_id=$1`, first.IntentID).Scan(&n); err != nil || n != 1 {
		t.Fatalf("intent count=%d err=%v", n, err)
	}
	claimed, ok, err := f.backend.ClaimNextControlIntent(ctx, mustUUID(t, "claim-1"), 30*time.Second)
	if err != nil || !ok || claimed.IntentID != first.IntentID || claimed.MessageID != first.MessageID || claimed.AttemptCount != 1 {
		t.Fatalf("first claim=%+v ok=%v err=%v", claimed, ok, err)
	}
	binding, err := f.backend.ControlBindingForIntent(ctx, claimed)
	if err != nil || binding.WorkerID != f.principal.WorkerID || binding.LeaseToken != offer.Envelope.LeaseToken {
		t.Fatalf("intent binding=%+v err=%v", binding, err)
	}
	if released, err := f.backend.ReleaseControlIntent(ctx, claimed.IntentID, claimed.ClaimID, 0, "CONTROL_DOWNSTREAM_SEND_FAILED"); err != nil || !released {
		t.Fatalf("release=%v err=%v", released, err)
	}
	retry, ok, err := f.backend.ClaimNextControlIntent(ctx, mustUUID(t, "claim-2"), 30*time.Second)
	if err != nil || !ok || retry.IntentID != first.IntentID || retry.MessageID != first.MessageID || retry.AttemptCount != 2 {
		t.Fatalf("retry claim=%+v ok=%v err=%v", retry, ok, err)
	}
	if delivered, err := f.backend.MarkControlIntentDelivered(ctx, retry.IntentID, retry.ClaimID); err != nil || !delivered {
		t.Fatalf("delivered=%v err=%v", delivered, err)
	}
	if _, ok, err := f.backend.ClaimNextControlIntent(ctx, mustUUID(t, "claim-3"), 30*time.Second); err != nil || ok {
		t.Fatalf("delivered intent was claimable ok=%v err=%v", ok, err)
	}
}

func mustUUID(t *testing.T, label string) string {
	t.Helper()
	id, err := uuid()
	if err != nil {
		t.Fatalf("%s uuid=%v", label, err)
	}
	return id
}

func TestNativeAcceptedPathDoesNotUseTerminalCommit(t *testing.T) {
	source := &lifecycleSource{}
	backend := lifecycleBackend(source)
	principal := identity.Principal{WorkerID: "worker-01"}
	if _, err := backend.CommitTerminal(context.Background(), principal, &v2.WorkerTaskMessage{Body: &v2.WorkerTaskMessage_TaskAccepted{TaskAccepted: &v2.TaskAccepted{WorkerId: "worker-01"}}}); err == nil {
		t.Fatal("TaskAccepted entered terminal commit")
	}
	if len(source.acked) != 0 {
		t.Fatal("TaskAccepted triggered XACK")
	}
}
