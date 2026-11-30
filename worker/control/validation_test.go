package control

// This file is the shared validation/concurrency behaviour suite for the
// Worker-side control reducer. It targets the forward-looking API surface the
// parent slice is landing:
//
//   - Assignment.LeaseExpiresAt is a required future time.Time.
//   - Ack.Duplicate marks a replay; a rejected replay must stay REJECTED.
//
// It only uses the in-memory store, never writes an external temp ledger,
// never spawns a process and never touches a live environment.

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	agentv2 "crawler-platform/contracts/gen/agent/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func valFuture() time.Time { return time.Now().Add(time.Hour).UTC() }

func valPast() time.Time { return time.Now().Add(-time.Hour).UTC() }

func valID(seq int) string {
	return fmt.Sprintf("cafe00%02x-0000-4000-8000-000000000000", seq)
}

func valAssignment() Assignment {
	return Assignment{
		RunID:             "11111111-1111-4111-8111-111111111111",
		AttemptID:         "22222222-2222-4222-8222-222222222222",
		DispatchID:        "33333333-3333-4333-8333-333333333333",
		WorkerID:          "worker-01",
		FencingGeneration: 7,
		LeaseToken:        "worker-control-token-1234",
		LeaseExpiresAt:    valFuture(),
	}
}

func valMessage(a Assignment, messageID string, body proto.Message) *agentv2.MasterTaskMessage {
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

type valExecutor struct {
	cancelCalls int
	renewCalls  int
	cancelErr   error
	renewErr    error
	renewExpiry time.Time
}

func (e *valExecutor) Cancel(context.Context, Assignment, string) error {
	e.cancelCalls++
	return e.cancelErr
}

func (e *valExecutor) RenewLease(context.Context, Assignment, uint32) (time.Time, error) {
	e.renewCalls++
	if e.renewErr != nil {
		return time.Time{}, e.renewErr
	}
	return e.renewExpiry, nil
}

func newValReducer(t *testing.T) (*Reducer, *MemoryStore) {
	t.Helper()
	store := NewMemoryStore()
	reducer, err := NewReducer(store)
	if err != nil {
		t.Fatalf("new reducer: %v", err)
	}
	return reducer, store
}

// TestValFullFieldAssignmentMismatch drives every identity/fencing/token field
// on Assignment out of agreement with the envelope and requires a stable
// ASSIGNMENT_MISMATCH rejection that never reaches the executor.
func TestValFullFieldAssignmentMismatch(t *testing.T) {
	reducer, _ := newValReducer(t)
	base := valAssignment()
	message := valMessage(base, valID(1), &agentv2.CancelTask{ReasonCode: "USER_CANCELLED"})
	cases := []struct {
		name   string
		mutate func(*Assignment)
	}{
		{"worker", func(a *Assignment) { a.WorkerID = "worker-99" }},
		{"run", func(a *Assignment) { a.RunID = "9e9e9e9e-9e9e-4e9e-8e9e-9e9e9e9e9e9e" }},
		{"attempt", func(a *Assignment) { a.AttemptID = "9a9a9a9a-9a9a-4a9a-8a9a-9a9a9a9a9a9a" }},
		{"dispatch", func(a *Assignment) { a.DispatchID = "9b9b9b9b-9b9b-4b9b-8b9b-9b9b9b9b9b9b" }},
		{"generation", func(a *Assignment) { a.FencingGeneration++ }},
		{"token", func(a *Assignment) { a.LeaseToken = "another-lease-token-value-0000" }},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			assignment := base
			tc.mutate(&assignment)
			executor := &valExecutor{}
			ack, err := reducer.Handle(context.Background(), assignment, message, executor)
			if err != nil {
				t.Fatalf("handle error: %v", err)
			}
			if ack.Status != StatusRejected || ack.Code != "WORKER_CONTROL_ASSIGNMENT_MISMATCH" {
				t.Fatalf("mismatch ack=%+v", ack)
			}
			if ack.Duplicate {
				t.Fatalf("mismatch must not be flagged duplicate: %+v", ack)
			}
			if executor.cancelCalls != 0 {
				t.Fatalf("executor invoked on mismatch: %d", executor.cancelCalls)
			}
		})
	}
}

// TestValExpiredLeaseRenewIsRejected covers the required-future LeaseExpiresAt
// rule and the "expired lease renewal must be refused" rule together: a zero
// or past lease expiry on the assignment must block a LeaseRenew before the
// executor touches a real lease.
func TestValExpiredLeaseRenewIsRejected(t *testing.T) {
	reducer, _ := newValReducer(t)
	expiries := map[string]time.Time{"zero": {}, "past": valPast()}
	seq := 2
	for name, expiry := range expiries {
		name, expiry := name, expiry
		t.Run(name, func(t *testing.T) {
			assignment := valAssignment()
			assignment.LeaseExpiresAt = expiry
			message := valMessage(assignment, valID(seq), &agentv2.LeaseRenew{LeaseSeconds: 60})
			seq++
			executor := &valExecutor{renewExpiry: valFuture()}
			ack, err := reducer.Handle(context.Background(), assignment, message, executor)
			if err != nil {
				t.Fatalf("handle error: %v", err)
			}
			if ack.Status != StatusRejected {
				t.Fatalf("expired lease ack=%+v", ack)
			}
			if ack.Status == StatusApplied {
				t.Fatal("expired lease must never apply")
			}
			if executor.renewCalls != 0 {
				t.Fatalf("renew executed on expired lease: %d", executor.renewCalls)
			}
		})
	}
}

// TestValUnknownNestedFieldRejected injects an unknown field into the nested
// CancelTask body rather than the top-level message and requires rejection.
func TestValUnknownNestedFieldRejected(t *testing.T) {
	reducer, _ := newValReducer(t)
	assignment := valAssignment()
	message := valMessage(assignment, valID(3), &agentv2.CancelTask{ReasonCode: "USER_CANCELLED"})
	message.GetCancelTask().ProtoReflect().SetUnknown([]byte{0x10, 0x01})
	executor := &valExecutor{}
	ack, err := reducer.Handle(context.Background(), assignment, message, executor)
	if err != nil {
		t.Fatalf("handle error: %v", err)
	}
	if ack.Status != StatusRejected || ack.Code != "WORKER_CONTROL_UNKNOWN_FIELD" {
		t.Fatalf("nested unknown ack=%+v", ack)
	}
	if executor.cancelCalls != 0 {
		t.Fatalf("executor invoked on nested unknown: %d", executor.cancelCalls)
	}
}

// TestValReasonCodeRange checks the reason-code grammar at its boundaries and
// confirms a valid code is executed exactly once.
func TestValReasonCodeRange(t *testing.T) {
	reducer, _ := newValReducer(t)
	assignment := valAssignment()
	invalid := []string{"", "lower_case", "HAS SPACE", "BAD-DASH", strings.Repeat("A", 65)}
	for i, reason := range invalid {
		message := valMessage(assignment, valID(10+i), &agentv2.CancelTask{ReasonCode: reason})
		executor := &valExecutor{}
		ack, err := reducer.Handle(context.Background(), assignment, message, executor)
		if err != nil {
			t.Fatalf("handle error: %v", err)
		}
		if ack.Status != StatusRejected || ack.Code != "WORKER_CONTROL_REASON_INVALID" {
			t.Fatalf("invalid reason %q ack=%+v", reason, ack)
		}
		if executor.cancelCalls != 0 {
			t.Fatalf("executor invoked on invalid reason: %d", executor.cancelCalls)
		}
	}
	// 64 uppercase characters is the widest legal code and must apply.
	message := valMessage(assignment, valID(20), &agentv2.CancelTask{ReasonCode: strings.Repeat("A", 64)})
	executor := &valExecutor{}
	ack, err := reducer.Handle(context.Background(), assignment, message, executor)
	if err != nil {
		t.Fatalf("handle error: %v", err)
	}
	if ack.Status != StatusApplied || executor.cancelCalls != 1 {
		t.Fatalf("valid reason ack=%+v calls=%d", ack, executor.cancelCalls)
	}
}

// TestValLeaseSecondsRange checks LeaseSeconds bounds (1..3600) and that a
// boundary-valid renewal applies and echoes the executor expiry.
func TestValLeaseSecondsRange(t *testing.T) {
	reducer, _ := newValReducer(t)
	assignment := valAssignment()
	invalid := []uint32{0, 3601, 100000}
	for i, seconds := range invalid {
		message := valMessage(assignment, valID(30+i), &agentv2.LeaseRenew{LeaseSeconds: seconds})
		executor := &valExecutor{renewExpiry: valFuture()}
		ack, err := reducer.Handle(context.Background(), assignment, message, executor)
		if err != nil {
			t.Fatalf("handle error: %v", err)
		}
		if ack.Status != StatusRejected || ack.Code != "WORKER_CONTROL_LEASE_INVALID" {
			t.Fatalf("invalid lease seconds %d ack=%+v", seconds, ack)
		}
		if executor.renewCalls != 0 {
			t.Fatalf("renew executed on invalid seconds: %d", executor.renewCalls)
		}
	}
	valid := []uint32{1, 3600}
	for i, seconds := range valid {
		message := valMessage(assignment, valID(40+i), &agentv2.LeaseRenew{LeaseSeconds: seconds})
		expiry := valFuture()
		executor := &valExecutor{renewExpiry: expiry}
		ack, err := reducer.Handle(context.Background(), assignment, message, executor)
		if err != nil {
			t.Fatalf("handle error: %v", err)
		}
		if ack.Status != StatusApplied || executor.renewCalls != 1 {
			t.Fatalf("valid lease seconds %d ack=%+v calls=%d", seconds, ack, executor.renewCalls)
		}
		if !ack.LeaseExpiresAt.Equal(expiry) {
			t.Fatalf("renew expiry echo mismatch: ack=%v want=%v", ack.LeaseExpiresAt, expiry)
		}
	}
}

// TestValNilMessageAndEnvelopeRejected ensures nil inputs are rejected without
// a Go panic and without ever invoking the executor.
func TestValNilMessageAndEnvelopeRejected(t *testing.T) {
	reducer, _ := newValReducer(t)
	assignment := valAssignment()
	executor := &valExecutor{}

	nilAck, err := reducer.Handle(context.Background(), assignment, nil, executor)
	if err != nil {
		t.Fatalf("nil message returned error: %v", err)
	}
	if nilAck.Status != StatusRejected {
		t.Fatalf("nil message ack=%+v", nilAck)
	}

	noEnvelope := &agentv2.MasterTaskMessage{}
	envAck, err := reducer.Handle(context.Background(), assignment, noEnvelope, executor)
	if err != nil {
		t.Fatalf("nil envelope returned error: %v", err)
	}
	if envAck.Status != StatusRejected {
		t.Fatalf("nil envelope ack=%+v", envAck)
	}

	if executor.cancelCalls+executor.renewCalls != 0 {
		t.Fatalf("executor invoked for nil inputs: cancel=%d renew=%d", executor.cancelCalls, executor.renewCalls)
	}
}

// TestValExecutorErrorIsSanitized proves a raw executor error never leaks into
// the stable code on either the cancel or the renew path.
func TestValExecutorErrorIsSanitized(t *testing.T) {
	reducer, _ := newValReducer(t)
	assignment := valAssignment()

	cancelExecutor := &valExecutor{cancelErr: errors.New("dial tcp 10.0.0.5:5432 password=hunter2: auth failed")}
	cancelMessage := valMessage(assignment, valID(50), &agentv2.CancelTask{ReasonCode: "USER_CANCELLED"})
	cancelAck, err := reducer.Handle(context.Background(), assignment, cancelMessage, cancelExecutor)
	if err != nil {
		t.Fatalf("handle error: %v", err)
	}
	if cancelAck.Status != StatusRejected || cancelAck.Code != "WORKER_CONTROL_EXECUTION_FAILED" {
		t.Fatalf("cancel sanitization ack=%+v", cancelAck)
	}
	for _, leak := range []string{"hunter2", "5432", "tcp", "password"} {
		if strings.Contains(cancelAck.Code, leak) {
			t.Fatalf("cancel code leaked %q: %s", leak, cancelAck.Code)
		}
	}

	renewExecutor := &valExecutor{renewErr: errors.New("read tcp: unexpected EOF")}
	renewMessage := valMessage(assignment, valID(51), &agentv2.LeaseRenew{LeaseSeconds: 60})
	renewAck, err := reducer.Handle(context.Background(), assignment, renewMessage, renewExecutor)
	if err != nil {
		t.Fatalf("handle error: %v", err)
	}
	if renewAck.Status != StatusRejected || renewAck.Code != "WORKER_CONTROL_EXECUTION_FAILED" {
		t.Fatalf("renew sanitization ack=%+v", renewAck)
	}
}

// TestValRejectedReplayStaysRejected is the core idempotency guard: an
// executor-caused rejection is durable, and replaying the same message must
// keep it REJECTED (never promoted to success) while flagging Duplicate.
func TestValRejectedReplayStaysRejected(t *testing.T) {
	reducer, store := newValReducer(t)
	assignment := valAssignment()
	message := valMessage(assignment, valID(60), &agentv2.CancelTask{ReasonCode: "USER_CANCELLED"})
	executor := &valExecutor{cancelErr: errors.New("WORKER_CANCEL_TARGET_GONE")}

	first, err := reducer.Handle(context.Background(), assignment, proto.Clone(message).(*agentv2.MasterTaskMessage), executor)
	if err != nil {
		t.Fatalf("first handle error: %v", err)
	}
	// The reducer allowlists error codes; arbitrary callback text such as
	// WORKER_CANCEL_TARGET_GONE is sanitized to the fixed execution code.
	if first.Status != StatusRejected || first.Code != "WORKER_CONTROL_EXECUTION_FAILED" || executor.cancelCalls != 1 {
		t.Fatalf("first reject ack=%+v calls=%d", first, executor.cancelCalls)
	}

	replay, err := reducer.Handle(context.Background(), assignment, proto.Clone(message).(*agentv2.MasterTaskMessage), executor)
	if err != nil {
		t.Fatalf("replay handle error: %v", err)
	}
	if replay.Status != StatusRejected {
		t.Fatalf("rejected replay promoted to %s", replay.Status)
	}
	if !replay.Duplicate {
		t.Fatal("rejected replay must set Duplicate")
	}
	if executor.cancelCalls != 1 {
		t.Fatalf("rejected replay re-invoked executor: %d", executor.cancelCalls)
	}

	if record, ok, err := store.Get(context.Background(), valID(60)); err != nil || !ok || record.Ack.Status != StatusRejected {
		t.Fatalf("durable rejection missing: ok=%v ack=%+v err=%v", ok, record.Ack, err)
	}
}

// TestValAppliedReplayMarkedDuplicate confirms a successful action is not
// re-executed on replay and the replay is flagged Duplicate.
func TestValAppliedReplayMarkedDuplicate(t *testing.T) {
	reducer, _ := newValReducer(t)
	assignment := valAssignment()
	message := valMessage(assignment, valID(70), &agentv2.CancelTask{ReasonCode: "USER_CANCELLED"})
	executor := &valExecutor{}

	first, err := reducer.Handle(context.Background(), assignment, proto.Clone(message).(*agentv2.MasterTaskMessage), executor)
	if err != nil {
		t.Fatalf("first handle error: %v", err)
	}
	if first.Status != StatusApplied || executor.cancelCalls != 1 {
		t.Fatalf("first ack=%+v calls=%d", first, executor.cancelCalls)
	}

	replay, err := reducer.Handle(context.Background(), assignment, proto.Clone(message).(*agentv2.MasterTaskMessage), executor)
	if err != nil {
		t.Fatalf("replay handle error: %v", err)
	}
	if !replay.Duplicate {
		t.Fatal("applied replay must set Duplicate")
	}
	if executor.cancelCalls != 1 {
		t.Fatalf("applied replay re-invoked executor: %d", executor.cancelCalls)
	}
}

// TestValRenewInvalidExpiryRejected proves the reducer refuses a renewal whose
// executor-returned expiry is zero or in the past, even when the assignment
// lease is still valid.
func TestValRenewInvalidExpiryRejected(t *testing.T) {
	reducer, _ := newValReducer(t)
	assignment := valAssignment()
	invalid := map[string]time.Time{"zero": {}, "past": valPast()}
	seq := 80
	for name, expiry := range invalid {
		name, expiry := name, expiry
		t.Run(name, func(t *testing.T) {
			message := valMessage(assignment, valID(seq), &agentv2.LeaseRenew{LeaseSeconds: 60})
			seq++
			executor := &valExecutor{renewExpiry: expiry}
			ack, err := reducer.Handle(context.Background(), assignment, message, executor)
			if err != nil {
				t.Fatalf("handle error: %v", err)
			}
			if ack.Status != StatusRejected {
				t.Fatalf("invalid expiry ack=%+v", ack)
			}
			if ack.Status == StatusApplied {
				t.Fatal("invalid renew expiry must never apply")
			}
			if executor.renewCalls != 1 {
				t.Fatalf("renew executor should run to produce the rejected expiry: %d", executor.renewCalls)
			}
		})
	}
}
