package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	v2 "crawler-platform/contracts/gen/agent/v2"
	gw "crawler-platform/contracts/gen/gateway/v1"
	"google.golang.org/protobuf/proto"
)

func TestSpoolSessionQuotaStopsBeforeAcceptedAndHandler(t *testing.T) {
	j, _ := openTestJournal(t)
	for i := 0; i < 5; i++ {
		o := testOffer()
		o.Envelope.DispatchId, _ = newMessageID()
		o.Envelope.RunId, _ = newMessageID()
		o.Envelope.AttemptId, _ = newMessageID()
		journalAdmit(t, j, o)
	}
	var calls atomic.Int32
	s := newFakeSession()
	a := &Agent{cfg: sessionConfig(), journal: j, handler: HandlerFunc(func(context.Context, *v2.MasterTaskMessage, func() error) (RunResult, error) {
		calls.Add(1)
		return RunResult{}, nil
	})}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.session(ctx, s) }()
	t.Cleanup(func() { cancel(); _ = s.Close() })
	_ = nextFrame(t, s)
	s.input <- &gw.MasterFrame{Body: &gw.MasterFrame_Hello{Hello: &gw.MasterHello{ProtocolVersion: gatewayProtocolVersion, WorkerId: "worker-01", ConnectionId: "55555555-5555-4555-8555-555555555555"}}}
	s.input <- masterTask(testOffer())
	select {
	case err := <-done:
		if err == nil || err.Error() != "WORKER_JOURNAL_QUOTA" {
			t.Fatalf("quota guard=%v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("quota session hung")
	}
	if calls.Load() != 0 {
		t.Fatal("quota rejection executed task")
	}
	for len(s.output) > 0 {
		if f := <-s.output; f.GetTask() != nil {
			t.Fatal("quota rejected after TaskAccepted")
		}
	}
}

func TestSpoolReservationHoldsMaximumResultAndMetadata(t *testing.T) {
	j, _ := openTestJournal(t)
	o := testOffer()
	o.Envelope.TraceId = strings.Repeat("t", 3000)
	journalAdmit(t, j, o)
	ctx := context.Background()
	if err := j.executing(ctx, o.Envelope.DispatchId); err != nil {
		t.Fatal(err)
	}
	started, _ := workerMessage(o.Envelope, &v2.WorkerTaskMessage_TaskStarted{TaskStarted: &v2.TaskStarted{}})
	if err := j.started(ctx, o.Envelope.DispatchId, started); err != nil {
		t.Fatal(err)
	}
	result := successResult()
	result.Stdout = bytes.Repeat([]byte{0xff}, maxSpoolStreamBytes)
	result.Stderr = bytes.Repeat([]byte{0x80}, maxSpoolStreamBytes)
	item := &attempt{offer: o}
	item.startedLocally.Store(true)
	a := &Agent{cfg: sessionConfig(), journal: j}
	if err := a.persistExecution(ctx, item, result); err != nil {
		t.Fatal(err)
	}
	r, _, _ := j.record(ctx, o.Envelope.DispatchId)
	if len(r.Data) != maxSpoolChunks {
		t.Fatal("maximum chunk count not persisted")
	}
	if len(item.data) != 0 {
		t.Fatal("durable result retained second memory copy")
	}
	tooLarge := proto.Clone(o).(*v2.MasterTaskMessage)
	tooLarge.Envelope.TraceId = strings.Repeat("x", 5000)
	if _, err := outputMessages(tooLarge.Envelope, result); err == nil {
		t.Fatal("metadata reserve unbounded")
	}
	if _, err := outputMessages(o.Envelope, RunResult{Stdout: make([]byte, maxSpoolStreamBytes+1)}); err == nil {
		t.Fatal("output quota silently truncated")
	}
	if messages, err := outputMessages(o.Envelope, RunResult{}); err != nil || len(messages) != 0 {
		t.Fatal("empty output created fake seq0")
	}
}

func TestSpoolReservationChargesStartedAgainstSameRecordBudget(t *testing.T) {
	r := journalRecord{Phase: "EXECUTING", Accepted: []byte("owned-shape-only")}
	before, _ := json.Marshal(r)
	image := journalImage{Records: map[string]journalRecord{"owned": r}}
	// A pure arithmetic boundary test, not a fabricated valid disk image.
	size := journalLimit - journalResultReserve + len(before)
	if !journalFits(image, size) || journalFits(image, size+1) {
		t.Fatal("reservation threshold incorrect")
	}
	r.Started = bytes.Repeat([]byte("s"), 1024)
	after, _ := json.Marshal(r)
	image.Records["owned"] = r
	if !journalFits(image, size+len(after)-len(before)) {
		t.Fatal("Started double-charged pending result reserve")
	}
}
