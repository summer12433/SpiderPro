package control

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	agentv2 "crawler-platform/contracts/gen/agent/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type fakeExecutor struct {
	cancelCalls int
	renewCalls  int
	err         error
}

func (f *fakeExecutor) Cancel(context.Context, Assignment, string) error {
	f.cancelCalls++
	return f.err
}

func (f *fakeExecutor) RenewLease(context.Context, Assignment, uint32) (time.Time, error) {
	f.renewCalls++
	if f.err != nil {
		return time.Time{}, f.err
	}
	return time.Now().Add(2 * time.Hour).UTC(), nil
}

func testAssignment() Assignment {
	return Assignment{
		RunID:             "11111111-1111-4111-8111-111111111111",
		AttemptID:         "22222222-2222-4222-8222-222222222222",
		DispatchID:        "33333333-3333-4333-8333-333333333333",
		WorkerID:          "worker-01",
		FencingGeneration: 7,
		LeaseToken:        "worker-control-token-1234",
		LeaseExpiresAt:    time.Now().Add(time.Hour).UTC(),
	}
}

func controlMessage(a Assignment, messageID string, body proto.Message) *agentv2.MasterTaskMessage {
	envelope := &agentv2.TaskEnvelope{
		ProtocolVersion:   protocolVersion,
		MessageId:         messageID,
		RunId:             a.RunID,
		AttemptId:         a.AttemptID,
		DispatchId:        a.DispatchID,
		WorkerId:          a.WorkerID,
		LeaseToken:        a.LeaseToken,
		FencingGeneration: proto.Uint64(a.FencingGeneration),
		CreatedAt:         timestamppb.New(time.Unix(100, 0).UTC()),
	}
	message := &agentv2.MasterTaskMessage{Envelope: envelope}
	switch value := body.(type) {
	case *agentv2.CancelTask:
		message.Body = &agentv2.MasterTaskMessage_CancelTask{CancelTask: value}
	case *agentv2.LeaseRenew:
		message.Body = &agentv2.MasterTaskMessage_LeaseRenew{LeaseRenew: value}
	default:
		panic("unsupported test body")
	}
	return message
}

func TestCancelIsIdempotentWithNonDurableMemoryStore(t *testing.T) {
	store := NewMemoryStore()
	reducer, err := NewReducer(store)
	if err != nil {
		t.Fatal(err)
	}
	assignment := testAssignment()
	message := controlMessage(assignment, "44444444-4444-4444-8444-444444444444", &agentv2.CancelTask{ReasonCode: "USER_CANCELLED"})
	executor := &fakeExecutor{}
	first, err := reducer.Handle(context.Background(), assignment, message, executor)
	if err != nil || first.Status != StatusApplied || first.Kind != KindCancel || executor.cancelCalls != 1 {
		t.Fatalf("first ack=%+v calls=%d err=%v", first, executor.cancelCalls, err)
	}
	second, err := reducer.Handle(context.Background(), assignment, proto.Clone(message).(*agentv2.MasterTaskMessage), executor)
	if err != nil || second.Status != StatusApplied || !second.Duplicate || executor.cancelCalls != 1 {
		t.Fatalf("duplicate ack=%+v calls=%d err=%v", second, executor.cancelCalls, err)
	}
	conflict := proto.Clone(message).(*agentv2.MasterTaskMessage)
	conflict.GetCancelTask().ReasonCode = "ADMIN_CANCELLED"
	third, err := reducer.Handle(context.Background(), assignment, conflict, executor)
	if err != nil || third.Status != StatusRejected || third.Code != "WORKER_CONTROL_MESSAGE_CONFLICT" || executor.cancelCalls != 1 {
		t.Fatalf("conflict ack=%+v calls=%d err=%v", third, executor.cancelCalls, err)
	}
}

func TestLeaseRenewUsesSameIdempotencyBoundary(t *testing.T) {
	store := NewMemoryStore()
	reducer, _ := NewReducer(store)
	assignment := testAssignment()
	message := controlMessage(assignment, "55555555-5555-4555-8555-555555555555", &agentv2.LeaseRenew{LeaseSeconds: 60})
	executor := &fakeExecutor{}
	ack, err := reducer.Handle(context.Background(), assignment, message, executor)
	if err != nil || ack.Status != StatusApplied || ack.Kind != KindLeaseRenew || ack.LeaseExpiresAt.IsZero() || executor.renewCalls != 1 {
		t.Fatalf("renew ack=%+v calls=%d err=%v", ack, executor.renewCalls, err)
	}
	replay, err := reducer.Handle(context.Background(), assignment, message, executor)
	if err != nil || replay.Status != StatusApplied || !replay.Duplicate || executor.renewCalls != 1 {
		t.Fatalf("renew replay=%+v calls=%d err=%v", replay, executor.renewCalls, err)
	}
}

func TestAssignmentAndShapeMismatchesAreRejectedBeforeExecutor(t *testing.T) {
	store := NewMemoryStore()
	reducer, _ := NewReducer(store)
	assignment := testAssignment()
	executor := &fakeExecutor{}
	message := controlMessage(assignment, "66666666-6666-4666-8666-666666666666", &agentv2.CancelTask{ReasonCode: "USER_CANCELLED"})
	wrong := testAssignment()
	wrong.FencingGeneration++
	ack, err := reducer.Handle(context.Background(), wrong, message, executor)
	if err != nil || ack.Status != StatusRejected || ack.Code != "WORKER_CONTROL_ASSIGNMENT_MISMATCH" || executor.cancelCalls != 0 {
		t.Fatalf("fencing mismatch ack=%+v calls=%d err=%v", ack, executor.cancelCalls, err)
	}
	bad := controlMessage(assignment, "77777777-7777-4777-8777-777777777777", &agentv2.CancelTask{ReasonCode: "bad-reason"})
	ack, err = reducer.Handle(context.Background(), assignment, bad, executor)
	if err != nil || ack.Status != StatusRejected || ack.Code != "WORKER_CONTROL_REASON_INVALID" || executor.cancelCalls != 0 {
		t.Fatalf("reason mismatch ack=%+v calls=%d err=%v", ack, executor.cancelCalls, err)
	}
}

func TestPendingRecordDoesNotRepeatUnknownExternalEffect(t *testing.T) {
	store := NewMemoryStore()
	assignment := testAssignment()
	message := controlMessage(assignment, "88888888-8888-4888-8888-888888888888", &agentv2.CancelTask{ReasonCode: "USER_CANCELLED"})
	digest, err := messageDigest(message)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.PutPending(context.Background(), message.Envelope.MessageId, LedgerRecord{
		Ack:       baseAck(message, KindCancel, digest, StatusPending, ""),
		State:     statePending,
		UpdatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	reducer, _ := NewReducer(store)
	executor := &fakeExecutor{}
	ack, err := reducer.Handle(context.Background(), assignment, message, executor)
	if err != nil || ack.Status != StatusRejected || ack.Code != "WORKER_CONTROL_EFFECT_UNKNOWN" || executor.cancelCalls != 0 {
		t.Fatalf("pending ack=%+v calls=%d err=%v", ack, executor.cancelCalls, err)
	}
}

func TestFileStorePersistsFinalAndNeverWritesLeaseToken(t *testing.T) {
	dir := ownedTempDir(t)
	path := filepath.Join(dir, "control-ledger.json")
	store, err := OpenFileStore(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	reducer, _ := NewReducer(store)
	assignment := testAssignment()
	message := controlMessage(assignment, "99999999-9999-4999-8999-999999999999", &agentv2.CancelTask{ReasonCode: "USER_CANCELLED"})
	if _, err := reducer.Handle(context.Background(), assignment, message, &fakeExecutor{}); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), assignment.LeaseToken) || strings.Contains(string(raw), "task_payload") {
		t.Fatalf("ledger leaked secret or payload: %s", raw)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenFileStore(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	reducer, _ = NewReducer(reopened)
	executor := &fakeExecutor{}
	ack, err := reducer.Handle(context.Background(), assignment, message, executor)
	if err != nil || ack.Status != StatusApplied || !ack.Duplicate || executor.cancelCalls != 0 {
		t.Fatalf("reopened ack=%+v calls=%d err=%v", ack, executor.cancelCalls, err)
	}
}

func TestUnknownFieldsAreRejected(t *testing.T) {
	store := NewMemoryStore()
	reducer, _ := NewReducer(store)
	assignment := testAssignment()
	message := controlMessage(assignment, "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa", &agentv2.CancelTask{ReasonCode: "USER_CANCELLED"})
	message.ProtoReflect().SetUnknown([]byte{0x98, 0x06, 1})
	ack, err := reducer.Handle(context.Background(), assignment, message, &fakeExecutor{})
	if err != nil || ack.Status != StatusRejected || ack.Code != "WORKER_CONTROL_UNKNOWN_FIELD" {
		t.Fatalf("unknown ack=%+v err=%v", ack, err)
	}
}

func TestFileStoreRequiresAbsolutePath(t *testing.T) {
	if _, err := OpenFileStore("relative/control-ledger.json"); err == nil {
		t.Fatal("relative path accepted")
	}
}
