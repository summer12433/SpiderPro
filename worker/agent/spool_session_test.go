package agent

import (
	"bytes"
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	v2 "crawler-platform/contracts/gen/agent/v2"
	gw "crawler-platform/contracts/gen/gateway/v1"
	recovery "crawler-platform/contracts/gen/recovery/v1"
	"google.golang.org/protobuf/proto"
)

func TestSpoolSessionPartialACKArchiveReopenOnlyMissingBlocks(t *testing.T) {
	j, path := openTestJournal(t)
	o := testOffer()
	journalAdmit(t, j, o)
	ctx := context.Background()
	if j.executing(ctx, o.Envelope.DispatchId) != nil {
		t.Fatal("reservation")
	}
	started, _ := workerMessage(o.Envelope, &v2.WorkerTaskMessage_TaskStarted{TaskStarted: &v2.TaskStarted{}})
	if j.started(ctx, o.Envelope.DispatchId, started) != nil {
		t.Fatal("started")
	}
	result := successResult()
	result.Stdout = bytes.Repeat([]byte{0xff, 0, 0x81}, maxSpoolChunkBytes)
	result.Stderr = bytes.Repeat([]byte("error"), maxSpoolChunkBytes/5+1)
	item := &attempt{offer: o}
	item.startedLocally.Store(true)
	a := &Agent{cfg: sessionConfig(), journal: j}
	if err := a.persistExecution(ctx, item, result); err != nil {
		t.Fatal(err)
	}
	r, _, _ := j.record(ctx, o.Envelope.DispatchId)
	if len(r.Data) != 5 || item.data != nil {
		t.Fatal("multi-block result/memory retention")
	}
	for _, d := range r.Data {
		m, _ := decodeJournalFrame(d.Wire)
		if j.recordSent(ctx, o.Envelope.DispatchId, m.Envelope.MessageId) != nil {
			t.Fatal("sent")
		}
	}
	first, _ := decodeJournalFrame(r.Data[0].Wire)
	ack := &v2.DurableAck{Stream: v2.StreamKind_STDOUT, AckThrough: proto.Uint64(0), BoundarySha256: first.GetDataBatch().Records[0].Sha256}
	if j.ackData(ctx, o.Envelope.DispatchId, ack) != nil {
		t.Fatal("partial ACK")
	}
	_ = j.Close()
	j, err := OpenJournal(path, "worker-01")
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	var calls atomic.Int32
	s := &archiveFakeSession{fakeSession: newFakeSession(), rebind: func(context.Context, *recovery.RebindRequest) (*recovery.RebindResponse, error) {
		return archiveResponse(o, item.terminal), nil
	}}
	a = &Agent{cfg: sessionConfig(), journal: j, handler: HandlerFunc(func(context.Context, *v2.MasterTaskMessage, func() error) (RunResult, error) {
		calls.Add(1)
		return RunResult{}, errors.New("must not execute")
	})}
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- a.session(runCtx, s) }()
	t.Cleanup(func() {
		cancel()
		_ = s.Close()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("spool session cleanup")
		}
	})
	_ = nextFrame(t, s.fakeSession)
	s.input <- &gw.MasterFrame{Body: &gw.MasterFrame_Hello{Hello: &gw.MasterHello{ProtocolVersion: gatewayProtocolVersion, WorkerId: "worker-01", ConnectionId: "55555555-5555-4555-8555-555555555555"}}}
	for _, d := range r.Data[1:] {
		expected, _ := hydrated(d.Wire, o.Envelope.LeaseToken)
		m := nextTask(t, s.fakeSession)
		if !proto.Equal(m, expected) {
			t.Fatal("replayed cropped block/changed stable frame")
		}
		b := m.GetDataBatch()
		e := proto.Clone(o.Envelope).(*v2.TaskEnvelope)
		e.MessageId, _ = newMessageID()
		s.input <- masterTask(&v2.MasterTaskMessage{Envelope: e, Body: &v2.MasterTaskMessage_DurableAck{DurableAck: &v2.DurableAck{Stream: b.Stream, AckThrough: b.Records[0].Seq, BoundarySha256: b.Records[0].Sha256}}})
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		requests, err := j.archiveRequests(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(requests) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("multi-block ACK/crop timeout")
		}
		time.Sleep(time.Millisecond)
	}
	if calls.Load() != 0 {
		t.Fatal("archive executed")
	}
	current, _, _ := j.record(ctx, o.Envelope.DispatchId)
	for _, d := range current.Data {
		m, _ := decodeJournalFrame(d.Wire)
		if !d.Acked || len(m.GetDataBatch().Records[0].Data) != 0 {
			t.Fatal("multi-block crop incomplete")
		}
	}
}

func TestSpoolNonDurableACKRejectsRegression(t *testing.T) {
	data, err := outputMessages(testOffer().Envelope, RunResult{Stdout: bytes.Repeat([]byte("a"), maxSpoolChunkBytes+1)})
	if err != nil {
		t.Fatal(err)
	}
	a := &attempt{data: data}
	last := data[1].GetDataBatch().Records[0]
	ack := &v2.DurableAck{Stream: v2.StreamKind_STDOUT, AckThrough: last.Seq, BoundarySha256: last.Sha256}
	if err = validateDataAck(a, ack); err != nil {
		t.Fatal(err)
	}
	if err = validateDataAck(a, ack); err != nil {
		t.Fatal("highest duplicate ACK")
	}
	first := data[0].GetDataBatch().Records[0]
	if validateDataAck(a, &v2.DurableAck{Stream: v2.StreamKind_STDOUT, AckThrough: first.Seq, BoundarySha256: first.Sha256}) == nil {
		t.Fatal("non-durable cursor regressed")
	}
}
