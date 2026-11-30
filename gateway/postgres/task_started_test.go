package postgres

import (
	"context"
	"errors"
	"testing"

	v2 "crawler-platform/contracts/gen/agent/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func startedMessage(o *v2.MasterTaskMessage) *v2.WorkerTaskMessage {
	e := proto.Clone(o.Envelope).(*v2.TaskEnvelope)
	e.MessageId, _ = uuid()
	e.CreatedAt = timestamppb.Now()
	return &v2.WorkerTaskMessage{Envelope: e, Body: &v2.WorkerTaskMessage_TaskStarted{TaskStarted: &v2.TaskStarted{}}}
}

func TestNativeTaskStartedMovesAcceptedAttemptToRunningAndReplaysIdempotently(t *testing.T) {
	f := native(t)
	o := f.assignment(t, "native-started")
	accepted := acceptedMessage(o)
	if _, err := f.backend.Accept(context.Background(), f.principal, accepted); err != nil {
		t.Fatal("acceptance prerequisite failed")
	}
	started := startedMessage(o)
	if err := f.backend.CommitStarted(context.Background(), f.principal, started); err != nil {
		t.Fatalf("TaskStarted commit failed: %v", err)
	}
	var attemptState, runState string
	var startedAt, startedID bool
	if err := f.pool.QueryRow(context.Background(), `SELECT a.state,r.state,a.started_at IS NOT NULL,a.started_message_id=$1
 FROM crawler.run_attempts a JOIN crawler.runs r USING(run_id) WHERE a.attempt_id=$2`, started.Envelope.MessageId, started.Envelope.AttemptId).
		Scan(&attemptState, &runState, &startedAt, &startedID); err != nil {
		t.Fatal("started state query failed")
	}
	if attemptState != "RUNNING" || runState != "RUNNING" || !startedAt || !startedID {
		t.Fatalf("started state attempt=%s run=%s started_at=%v started_id=%v", attemptState, runState, startedAt, startedID)
	}
	if err := f.backend.CommitStarted(context.Background(), f.principal, started); err != nil {
		t.Fatalf("identical TaskStarted replay failed: %v", err)
	}
	conflict := proto.Clone(started).(*v2.WorkerTaskMessage)
	conflict.Envelope.MessageId, _ = uuid()
	expectCode(t, f.backend.CommitStarted(context.Background(), f.principal, conflict), "PG_STARTED_CONFLICT")
	var audits int
	if err := f.pool.QueryRow(context.Background(), `SELECT count(*) FROM crawler.audit_events WHERE dispatch_id=$1 AND action='dispatch.task.started'`, started.Envelope.DispatchId).Scan(&audits); err != nil || audits != 1 {
		t.Fatalf("started audit count=%d err=%v", audits, err)
	}
}

func TestNativeTaskStartedRequiresAcceptedLeasedCurrentAttempt(t *testing.T) {
	f := native(t)
	o := f.assignment(t, "native-started-before-accepted")
	err := f.backend.CommitStarted(context.Background(), f.principal, startedMessage(o))
	var own *Error
	if !errors.As(err, &own) || own.Code != "PG_STARTED_STATE_INVALID" {
		t.Fatalf("expected PG_STARTED_STATE_INVALID, got %T %v", err, err)
	}
	var attemptState, runState string
	if err := f.pool.QueryRow(context.Background(), `SELECT a.state,r.state FROM crawler.run_attempts a JOIN crawler.runs r USING(run_id) WHERE a.attempt_id=$1`, o.Envelope.AttemptId).
		Scan(&attemptState, &runState); err != nil {
		t.Fatal("state query failed")
	}
	if attemptState != "LEASED" || runState != "LEASED" {
		t.Fatalf("rejected TaskStarted changed state attempt=%s run=%s", attemptState, runState)
	}
}
