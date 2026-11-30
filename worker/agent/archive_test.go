package agent

import (
	"bytes"
	"context"
	"errors"
	"os"
	"sync/atomic"
	"testing"
	"time"

	v2 "crawler-platform/contracts/gen/agent/v2"
	gw "crawler-platform/contracts/gen/gateway/v1"
	recovery "crawler-platform/contracts/gen/recovery/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func archiveResponse(o *v2.MasterTaskMessage, terminal *v2.WorkerTaskMessage) *recovery.RebindResponse {
	e := proto.Clone(o.Envelope).(*v2.TaskEnvelope)
	e.MessageId, _ = newMessageID()
	e.CreatedAt = timestamppb.Now()
	return &recovery.RebindResponse{Envelope: e, TerminalCommitted: &v2.TerminalCommitted{ReportMessageId: terminal.Envelope.MessageId, Status: terminal.GetTerminalReport().Status}}
}

func TestArchiveRebindDurablyConfirmsOnlyTerminal(t *testing.T) {
	j, path := openTestJournal(t)
	o := testOffer()
	journalAdmit(t, j, o)
	data, terminal := journalResult(t, j, o)
	// Simulate a crash after TerminalReport Send but before the sent marker:
	// PG's independent terminal receipt may confirm it; it cannot ACK data.
	a := &Agent{cfg: sessionConfig(), journal: j}
	requests, err := j.archiveRequests(context.Background())
	if err != nil || len(requests) != 1 {
		t.Fatal("archive request missing")
	}
	item, err := a.bindArchive(context.Background(), requests[0], archiveResponse(o, terminal))
	if err != nil || item.phase != "COMMITTED" || item.offer.GetTaskOffer() != nil {
		t.Fatal("archive binding created execution authority")
	}
	r, _, _ := j.record(context.Background(), o.Envelope.DispatchId)
	if !r.TerminalAck || !r.TerminalSent || r.Data[0].Acked || r.Data[1].Acked {
		t.Fatal("terminal receipt trimmed logs")
	}
	for i, d := range r.Data {
		m, _ := decodeJournalFrame(d.Wire)
		if !bytes.Equal(m.GetDataBatch().Records[0].Data, data[i].GetDataBatch().Records[0].Data) {
			t.Fatal("spool lost before DurableAck")
		}
	}
	_ = j.Close()
	next, err := OpenJournal(path, "worker-01")
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close()
	r, _, _ = next.record(context.Background(), o.Envelope.DispatchId)
	if !r.TerminalAck || len(r.Data) != 2 {
		t.Fatal("archive terminal commit not durable")
	}
	raw, _ := os.ReadFile(path)
	if bytes.Contains(raw, []byte(o.Envelope.LeaseToken)) {
		t.Fatal("archive persisted token")
	}
}

func TestArchiveRejectsScopeDigestStatusAndNonResult(t *testing.T) {
	for _, field := range []string{"worker", "run", "attempt", "dispatch", "generation", "token", "terminal", "status", "missing"} {
		t.Run(field, func(t *testing.T) {
			j, _ := openTestJournal(t)
			o := testOffer()
			journalAdmit(t, j, o)
			_, terminal := journalResult(t, j, o)
			requests, _ := j.archiveRequests(context.Background())
			r := archiveResponse(o, terminal)
			switch field {
			case "worker":
				r.Envelope.WorkerId = "other"
			case "run":
				r.Envelope.RunId, _ = newMessageID()
			case "attempt":
				r.Envelope.AttemptId, _ = newMessageID()
			case "dispatch":
				r.Envelope.DispatchId, _ = newMessageID()
			case "generation":
				r.Envelope.FencingGeneration = proto.Uint64(2)
			case "token":
				r.Envelope.LeaseToken = "wrong-archive-token-only"
			case "terminal":
				r.TerminalCommitted.ReportMessageId, _ = newMessageID()
			case "status":
				r.TerminalCommitted.Status = v2.TerminalStatus_FAILED
			case "missing":
				r.Envelope = nil
			}
			a := &Agent{cfg: sessionConfig(), journal: j}
			if _, err := a.bindArchive(context.Background(), requests[0], r); err == nil {
				t.Fatal("invalid archive accepted")
			}
			record, _, _ := j.record(context.Background(), o.Envelope.DispatchId)
			if record.TerminalAck {
				t.Fatal("rejection modified journal")
			}
		})
	}
	j, _ := openTestJournal(t)
	o := testOffer()
	journalAdmit(t, j, o)
	requests, err := j.archiveRequests(context.Background())
	if err != nil || len(requests) != 0 {
		t.Fatal("ADMITTED was archived")
	}
	_ = j.executing(context.Background(), o.Envelope.DispatchId)
	requests, err = j.archiveRequests(context.Background())
	if err != nil || len(requests) != 0 {
		t.Fatal("EXECUTING was archived")
	}
}

type archiveFakeSession struct {
	*fakeSession
	rebind func(context.Context, *recovery.RebindRequest) (*recovery.RebindResponse, error)
}

func (s *archiveFakeSession) RebindArchive(ctx context.Context, r *recovery.RebindRequest) (*recovery.RebindResponse, error) {
	return s.rebind(ctx, r)
}

func TestArchiveSessionReplaysOnlyDataAndSurvivesReopen(t *testing.T) {
	testArchiveSession(t, false)
}

func TestArchiveSessionAfterTerminalACKKeepsMissingLogs(t *testing.T) {
	testArchiveSession(t, true)
}

func testArchiveSession(t *testing.T, terminalAck bool) {
	j, path := openTestJournal(t)
	o := testOffer()
	journalAdmit(t, j, o)
	data, terminal := journalResult(t, j, o)
	if terminalAck {
		if err := j.recordSent(context.Background(), o.Envelope.DispatchId, terminal.Envelope.MessageId); err != nil {
			t.Fatal(err)
		}
		if err := j.ackTerminal(context.Background(), o.Envelope.DispatchId, archiveResponse(o, terminal).TerminalCommitted); err != nil {
			t.Fatal(err)
		}
	}
	_ = j.Close()
	j, err := OpenJournal(path, "worker-01")
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	var calls, rpc atomic.Int32
	s := &archiveFakeSession{fakeSession: newFakeSession(), rebind: func(ctx context.Context, r *recovery.RebindRequest) (*recovery.RebindResponse, error) {
		rpc.Add(1)
		if r.TerminalMessageId != terminal.Envelope.MessageId || r.TokenSha256 != tokenHash(o.Envelope.LeaseToken) {
			return nil, errors.New("bad archive request")
		}
		return archiveResponse(o, terminal), nil
	}}
	a := &Agent{cfg: sessionConfig(), journal: j, handler: HandlerFunc(func(context.Context, *v2.MasterTaskMessage, func() error) (RunResult, error) {
		calls.Add(1)
		return RunResult{}, errors.New("archive must not execute")
	})}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.session(ctx, s) }()
	t.Cleanup(func() {
		cancel()
		_ = s.Close()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("archive session cleanup timeout")
		}
	})
	_ = nextFrame(t, s.fakeSession)
	s.input <- &gw.MasterFrame{Body: &gw.MasterFrame_Hello{Hello: &gw.MasterHello{ProtocolVersion: gatewayProtocolVersion, WorkerId: "worker-01", ConnectionId: "55555555-5555-4555-8555-555555555555"}}}
	for _, expected := range data {
		m := nextTask(t, s.fakeSession)
		if !proto.Equal(m, expected) {
			t.Fatal("archive changed stable message or replayed execution")
		}
		b := m.GetDataBatch()
		e := proto.Clone(o.Envelope).(*v2.TaskEnvelope)
		s.input <- masterTask(&v2.MasterTaskMessage{Envelope: e, Body: &v2.MasterTaskMessage_DurableAck{DurableAck: &v2.DurableAck{Stream: b.Stream, AckThrough: proto.Uint64(0), BoundarySha256: b.Records[0].Sha256}}})
	}
	deadline := time.Now().Add(time.Second)
	for {
		requests, _ := j.archiveRequests(ctx)
		if len(requests) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("archive spool not cropped")
		}
		time.Sleep(time.Millisecond)
	}
	if calls.Load() != 0 || rpc.Load() != 1 {
		t.Fatal("archive invoked handler or repeated RPC")
	}
	// No task may follow the two logs: heartbeats continue normally.
	if f := nextFrame(t, s.fakeSession); f.GetTask() != nil {
		t.Fatal("archive emitted execution/terminal frame")
	}
}

func TestArchiveUnavailableOrDeniedKeepsSpool(t *testing.T) {
	for _, code := range []codes.Code{codes.FailedPrecondition, codes.PermissionDenied, codes.Unimplemented, codes.Unavailable} {
		t.Run(code.String(), func(t *testing.T) {
			j, _ := openTestJournal(t)
			o := testOffer()
			journalAdmit(t, j, o)
			journalResult(t, j, o)
			s := &archiveFakeSession{fakeSession: newFakeSession(), rebind: func(context.Context, *recovery.RebindRequest) (*recovery.RebindResponse, error) {
				return nil, status.Error(code, "ARCHIVE_UNAVAILABLE")
			}}
			a := &Agent{cfg: sessionConfig(), journal: j}
			ch, err := a.archiveResults(context.Background(), s)
			if err != nil {
				t.Fatal(err)
			}
			for result := range ch {
				if result.response != nil {
					t.Fatal("invented archive ACK")
				}
			}
			r, _, _ := j.record(context.Background(), o.Envelope.DispatchId)
			if r.TerminalAck || r.Data[0].Acked || r.Data[1].Acked {
				t.Fatal("unavailable server deleted spool")
			}
		})
	}
}

func TestArchiveRPCDeadlineDoesNotBlockHeartbeat(t *testing.T) {
	j, _ := openTestJournal(t)
	o := testOffer()
	journalAdmit(t, j, o)
	journalResult(t, j, o)
	returned := make(chan struct{})
	s := &archiveFakeSession{fakeSession: newFakeSession(), rebind: func(ctx context.Context, _ *recovery.RebindRequest) (*recovery.RebindResponse, error) {
		<-ctx.Done()
		close(returned)
		return nil, ctx.Err()
	}}
	a := &Agent{cfg: sessionConfig(), journal: j}
	a.cfg.DialTimeout = 100 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.session(ctx, s) }()
	t.Cleanup(func() {
		cancel()
		_ = s.Close()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("archive cleanup timeout")
		}
	})
	_ = nextFrame(t, s.fakeSession)
	s.input <- &gw.MasterFrame{Body: &gw.MasterFrame_Hello{Hello: &gw.MasterHello{ProtocolVersion: gatewayProtocolVersion, WorkerId: "worker-01", ConnectionId: "55555555-5555-4555-8555-555555555555"}}}
	frame := nextFrame(t, s.fakeSession)
	if frame.GetHeartbeat() == nil {
		t.Fatal("archive RPC blocked session heartbeats")
	}
	select {
	case <-returned:
	case <-time.After(time.Second):
		t.Fatal("archive RPC ignored bounded deadline")
	}
	r, _, _ := j.record(ctx, o.Envelope.DispatchId)
	if r.TerminalAck || r.Data[0].Acked {
		t.Fatal("timed out archive cropped spool")
	}
}

func TestArchivePendingSelectionAndCommitFailure(t *testing.T) {
	j, _ := openTestJournal(t)
	o := testOffer()
	journalAdmit(t, j, o)
	data, terminal := journalResult(t, j, o)
	ctx := context.Background()
	for _, m := range append(data, terminal) {
		if err := j.recordSent(ctx, o.Envelope.DispatchId, m.Envelope.MessageId); err != nil {
			t.Fatal(err)
		}
	}
	if err := j.ackTerminal(ctx, o.Envelope.DispatchId, archiveResponse(o, terminal).TerminalCommitted); err != nil {
		t.Fatal(err)
	}
	b := data[0].GetDataBatch()
	if err := j.ackData(ctx, o.Envelope.DispatchId, &v2.DurableAck{Stream: b.Stream, AckThrough: proto.Uint64(0), BoundarySha256: b.Records[0].Sha256}); err != nil {
		t.Fatal(err)
	}
	requests, _ := j.archiveRequests(ctx)
	if len(requests) != 1 {
		t.Fatal("terminal ACK masked pending stderr")
	}
	before, _, _ := j.record(ctx, o.Envelope.DispatchId)
	j.persist = func(string, []byte) error { return errors.New("owned write failure") }
	a := &Agent{cfg: sessionConfig(), journal: j}
	if _, err := a.bindArchive(ctx, requests[0], archiveResponse(o, terminal)); err == nil {
		t.Fatal("archive commit failure ignored")
	}
	if !j.poisoned || !proto.Equal(mustDecodeArchive(t, before.Data[1].Wire), mustDecodeArchive(t, j.image.Records[o.Envelope.DispatchId].Data[1].Wire)) {
		t.Fatal("failed archive commit changed spool")
	}
}

func mustDecodeArchive(t *testing.T, raw []byte) *v2.WorkerTaskMessage {
	t.Helper()
	m, err := decodeJournalFrame(raw)
	if err != nil {
		t.Fatal(err)
	}
	return m
}
