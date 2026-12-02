package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"testing"

	v2 "crawler-platform/contracts/gen/agent/v2"
	"google.golang.org/protobuf/proto"
)

func dataBatchMessage(o *v2.MasterTaskMessage, stream v2.StreamKind, seq uint64, data []byte, eventID *string) *v2.WorkerTaskMessage {
	e := proto.Clone(o.Envelope).(*v2.TaskEnvelope)
	e.MessageId, _ = uuid()
	sum := sha256.Sum256(data)
	return &v2.WorkerTaskMessage{Envelope: e, Body: &v2.WorkerTaskMessage_DataBatch{DataBatch: &v2.DataBatch{
		Stream: stream, Records: []*v2.StreamRecord{{Seq: &seq, Data: data, Sha256: hex.EncodeToString(sum[:]), EventId: eventID}},
	}}}
}

func prepareStartedAttempt(t *testing.T, f *fixture, project string) *v2.MasterTaskMessage {
	t.Helper()
	o := f.assignment(t, project)
	if _, err := f.backend.Accept(context.Background(), f.principal, acceptedMessage(o)); err != nil {
		t.Fatal("acceptance prerequisite failed")
	}
	if err := f.backend.CommitStarted(context.Background(), f.principal, startedMessage(o)); err != nil {
		t.Fatal("started prerequisite failed")
	}
	return o
}

func TestNativeDataBatchPersistsDigestAndReturnsContiguousAck(t *testing.T) {
	f := native(t)
	o := prepareStartedAttempt(t, f, "native-data-batch")
	message := dataBatchMessage(o, v2.StreamKind_STDOUT, 0, []byte("hello"), nil)
	first, err := f.backend.CommitDataBatch(context.Background(), f.principal, message)
	if err != nil || first.AckThrough == nil || *first.AckThrough != 0 || first.BoundarySHA256 != message.GetDataBatch().Records[0].Sha256 {
		t.Fatalf("first durable ack=%+v err=%v", first, err)
	}
	duplicate, err := f.backend.CommitDataBatch(context.Background(), f.principal, message)
	if err != nil || duplicate.AckThrough == nil || *duplicate.AckThrough != 0 {
		t.Fatalf("identical batch replay ack=%+v err=%v", duplicate, err)
	}
	conflict := proto.Clone(message).(*v2.WorkerTaskMessage)
	conflict.Envelope.MessageId, _ = uuid()
	conflict.GetDataBatch().Records[0].Data = []byte("changed")
	sum := sha256.Sum256(conflict.GetDataBatch().Records[0].Data)
	conflict.GetDataBatch().Records[0].Sha256 = hex.EncodeToString(sum[:])
	_, err = f.backend.CommitDataBatch(context.Background(), f.principal, conflict)
	expectCode(t, err, "PG_DIGEST_CONFLICT")
	var records, batches int
	if err := f.pool.QueryRow(context.Background(), `SELECT count(*) FROM crawler.stream_records WHERE attempt_id=$1`, o.Envelope.AttemptId).Scan(&records); err != nil {
		t.Fatal(err)
	}
	if err := f.pool.QueryRow(context.Background(), `SELECT count(*) FROM crawler.stream_batches WHERE run_id=$1`, o.Envelope.RunId).Scan(&batches); err != nil {
		t.Fatal(err)
	}
	if records != 1 || batches != 1 {
		t.Fatalf("duplicate changed durable rows records=%d batches=%d", records, batches)
	}
}

func TestNativeDataBatchHoleDoesNotFabricateAck(t *testing.T) {
	f := native(t)
	o := prepareStartedAttempt(t, f, "native-data-hole")
	message := dataBatchMessage(o, v2.StreamKind_STDERR, 1, []byte("late"), nil)
	commit, err := f.backend.CommitDataBatch(context.Background(), f.principal, message)
	if err != nil {
		t.Fatal(err)
	}
	if commit.AckThrough != nil || commit.BoundarySHA256 != "" {
		t.Fatalf("hole produced fabricated ack=%+v", commit)
	}
}

func TestNativeDataBatchContiguousPrefixHandlesGapAndBackfill(t *testing.T) {
	f := native(t)
	o := prepareStartedAttempt(t, f, "native-data-gap-backfill")
	m0 := dataBatchMessage(o, v2.StreamKind_STDOUT, 0, []byte("chunk-0"), nil)
	m1 := dataBatchMessage(o, v2.StreamKind_STDOUT, 1, []byte("chunk-1"), nil)
	m3 := dataBatchMessage(o, v2.StreamKind_STDOUT, 3, []byte("chunk-3"), nil)
	m2 := dataBatchMessage(o, v2.StreamKind_STDOUT, 2, []byte("chunk-2"), nil)

	c0, err := f.backend.CommitDataBatch(context.Background(), f.principal, m0)
	if err != nil || c0.AckThrough == nil || *c0.AckThrough != 0 || c0.BoundarySHA256 != m0.GetDataBatch().Records[0].Sha256 {
		t.Fatalf("seq0 commit=%+v err=%v", c0, err)
	}
	c1, err := f.backend.CommitDataBatch(context.Background(), f.principal, m1)
	if err != nil || c1.AckThrough == nil || *c1.AckThrough != 1 || c1.BoundarySHA256 != m1.GetDataBatch().Records[0].Sha256 {
		t.Fatalf("seq1 commit=%+v err=%v", c1, err)
	}
	// Introduce gap at seq=2; prefix must stay pinned at seq=1.
	c3, err := f.backend.CommitDataBatch(context.Background(), f.principal, m3)
	if err != nil || c3.AckThrough == nil || *c3.AckThrough != 1 || c3.BoundarySHA256 != m1.GetDataBatch().Records[0].Sha256 {
		t.Fatalf("gap commit=%+v err=%v", c3, err)
	}
	// Backfill seq=2; contiguous prefix must jump cleanly to seq=3.
	c2, err := f.backend.CommitDataBatch(context.Background(), f.principal, m2)
	if err != nil || c2.AckThrough == nil || *c2.AckThrough != 3 || c2.BoundarySHA256 != m3.GetDataBatch().Records[0].Sha256 {
		t.Fatalf("backfill commit=%+v err=%v", c2, err)
	}
}

func TestNativeEventBatchBindsEventIdentityAndRejectsConflict(t *testing.T) {
	f := native(t)
	o := prepareStartedAttempt(t, f, "native-event-batch")
	eventID, _ := uuid()
	data, _ := json.Marshal(map[string]any{"run_id": o.Envelope.RunId, "attempt_id": o.Envelope.AttemptId, "event_id": eventID, "seq": 0, "type": "item_succeeded"})
	message := dataBatchMessage(o, v2.StreamKind_EVENT, 0, data, &eventID)
	if commit, err := f.backend.CommitDataBatch(context.Background(), f.principal, message); err != nil || commit.AckThrough == nil || *commit.AckThrough != 0 {
		t.Fatalf("event durable ack=%+v err=%v", commit, err)
	}
	conflictID := eventID
	conflictData, _ := json.Marshal(map[string]any{"run_id": o.Envelope.RunId, "attempt_id": o.Envelope.AttemptId, "event_id": conflictID, "seq": 1, "type": "item_failed"})
	conflict := dataBatchMessage(o, v2.StreamKind_EVENT, 1, conflictData, &conflictID)
	_, err := f.backend.CommitDataBatch(context.Background(), f.principal, conflict)
	expectCode(t, err, "PG_EVENT_CONFLICT")
}
