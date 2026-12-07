package agent

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	v2 "crawler-platform/contracts/gen/agent/v2"
	gw "crawler-platform/contracts/gen/gateway/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func commitJournalOffer(t *testing.T, j *Journal, createdAt time.Time, runID string, gen uint64) *v2.MasterTaskMessage {
	t.Helper()
	o := testOffer()
	o.Envelope.DispatchId, _ = newMessageID()
	o.Envelope.AttemptId, _ = newMessageID()
	o.Envelope.MessageId, _ = newMessageID()
	if runID != "" {
		o.Envelope.RunId = runID
	} else {
		o.Envelope.RunId, _ = newMessageID()
	}
	o.Envelope.FencingGeneration = proto.Uint64(gen)
	o.Envelope.CreatedAt = timestamppb.New(createdAt)
	updateTask(t, o, func(d map[string]any) {
		d["run_id"] = o.Envelope.RunId
		d["attempt_id"] = o.Envelope.AttemptId
		d["dispatch_id"] = o.Envelope.DispatchId
		d["message_id"] = o.Envelope.DispatchId
		d["fencing_generation"] = gen
	})
	journalAdmit(t, j, o)
	ctx := context.Background()
	data, terminal := journalResult(t, j, o)
	for _, m := range data {
		if err := j.recordSent(ctx, o.Envelope.DispatchId, m.Envelope.MessageId); err != nil {
			t.Fatal(err)
		}
		b := m.GetDataBatch()
		ack := &v2.DurableAck{
			Stream:         b.Stream,
			AckThrough:     b.Records[len(b.Records)-1].Seq,
			BoundarySha256: b.Records[len(b.Records)-1].Sha256,
		}
		if err := j.ackData(ctx, o.Envelope.DispatchId, ack); err != nil {
			t.Fatal(err)
		}
	}
	if err := j.recordSent(ctx, o.Envelope.DispatchId, terminal.Envelope.MessageId); err != nil {
		t.Fatal(err)
	}
	if err := j.ackTerminal(ctx, o.Envelope.DispatchId, &v2.TerminalCommitted{
		ReportMessageId: terminal.Envelope.MessageId,
		Status:          terminal.GetTerminalReport().Status,
	}); err != nil {
		t.Fatal(err)
	}
	return o
}

func TestJournalAdmitCompactsOldestCommittedRecordsPastQuota(t *testing.T) {
	j, path := openTestJournal(t)
	base := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	var dispatches []string
	for i := 0; i < maxAttempts; i++ {
		o := commitJournalOffer(t, j, base.Add(time.Duration(i)*time.Second), "", 1)
		dispatches = append(dispatches, o.Envelope.DispatchId)
	}
	if len(j.image.Records) != maxAttempts {
		t.Fatalf("expected %d records before compaction, got %d", maxAttempts, len(j.image.Records))
	}
	// Task #65 and #66 must admit cleanly by evicting the two oldest committed records.
	o65 := commitJournalOffer(t, j, base.Add(time.Duration(maxAttempts)*time.Second), "", 1)
	o66 := commitJournalOffer(t, j, base.Add(time.Duration(maxAttempts+1)*time.Second), "", 1)
	if len(j.image.Records) != maxAttempts {
		t.Fatalf("expected %d records after compaction, got %d", maxAttempts, len(j.image.Records))
	}
	if _, found, _ := j.record(context.Background(), dispatches[0]); found {
		t.Fatal("oldest committed record #0 was not evicted")
	}
	if _, found, _ := j.record(context.Background(), dispatches[1]); found {
		t.Fatal("second oldest committed record #1 was not evicted")
	}
	if _, found, _ := j.record(context.Background(), dispatches[2]); !found {
		t.Fatal("newer committed record #2 was unexpectedly evicted")
	}
	if _, found, _ := j.record(context.Background(), o65.Envelope.DispatchId); !found {
		t.Fatal("admitted record #65 missing")
	}
	if _, found, _ := j.record(context.Background(), o66.Envelope.DispatchId); !found {
		t.Fatal("admitted record #66 missing")
	}
	// Reopen from disk to confirm compacted journal passes strict validateImage.
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenJournal(path, "worker-01")
	if err != nil {
		t.Fatalf("reopen compacted journal failed: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	if len(reopened.image.Records) != maxAttempts {
		t.Fatalf("reopened records=%d want %d", len(reopened.image.Records), maxAttempts)
	}
}

func TestJournalCompactionNeverEvictsUncommittedOrSameRunRecords(t *testing.T) {
	j, _ := openTestJournal(t)
	base := time.Date(2026, 12, 1, 1, 0, 0, 0, time.UTC)
	sharedRunID, _ := newMessageID()
	gen1 := commitJournalOffer(t, j, base, sharedRunID, 1)
	for i := 1; i < maxAttempts; i++ {
		commitJournalOffer(t, j, base.Add(time.Duration(i)*time.Second), "", 1)
	}
	// Re-admitting same run with same generation must still be fenced (not evicted).
	dup := proto.Clone(gen1).(*v2.MasterTaskMessage)
	dup.Envelope.DispatchId, _ = newMessageID()
	dup.Envelope.AttemptId, _ = newMessageID()
	dup.Envelope.MessageId, _ = newMessageID()
	accepted, _ := workerMessage(dup.Envelope, &v2.WorkerTaskMessage_TaskAccepted{TaskAccepted: &v2.TaskAccepted{WorkerId: "worker-01"}})
	if err := j.admit(context.Background(), dup, accepted); err == nil || err.Error() != "WORKER_AGENT_STALE_GENERATION" {
		t.Fatalf("same-run fencing broken: err=%v", err)
	}
	// Admitting generation 2 of sharedRunID must evict another run's committed record,
	// keeping gen1 of sharedRunID intact.
	gen2 := commitJournalOffer(t, j, base.Add(time.Duration(maxAttempts)*time.Second), sharedRunID, 2)
	if _, found, _ := j.record(context.Background(), gen1.Envelope.DispatchId); !found {
		t.Fatal("same-run gen1 record was evicted")
	}
	if _, found, _ := j.record(context.Background(), gen2.Envelope.DispatchId); !found {
		t.Fatal("same-run gen2 record missing")
	}

	// Separately verify uncommitted records are never evicted on quota.
	j2, _ := openTestJournal(t)
	for i := 0; i < maxAttempts; i++ {
		o := testOffer()
		o.Envelope.DispatchId, _ = newMessageID()
		o.Envelope.RunId, _ = newMessageID()
		o.Envelope.AttemptId, _ = newMessageID()
		o.Envelope.MessageId, _ = newMessageID()
		acc, _ := workerMessage(o.Envelope, &v2.WorkerTaskMessage_TaskAccepted{TaskAccepted: &v2.TaskAccepted{WorkerId: "worker-01"}})
		acc.Envelope.CreatedAt = o.Envelope.CreatedAt
		j2.image.Records[o.Envelope.DispatchId] = journalRecord{
			Digest:    "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			TokenHash: tokenHash(o.Envelope.LeaseToken),
			Phase:     "ADMITTED",
			Accepted:  redactedWire(acc),
		}
	}
	extra := testOffer()
	extra.Envelope.DispatchId, _ = newMessageID()
	extra.Envelope.RunId, _ = newMessageID()
	extra.Envelope.AttemptId, _ = newMessageID()
	accExtra, _ := workerMessage(extra.Envelope, &v2.WorkerTaskMessage_TaskAccepted{TaskAccepted: &v2.TaskAccepted{WorkerId: "worker-01"}})
	if err := j2.admit(context.Background(), extra, accExtra); err == nil || err.Error() != "WORKER_JOURNAL_QUOTA" {
		t.Fatalf("uncommitted quota should fail closed, got err=%v", err)
	}
}

func TestAgentIgnoresUnknownCancelControlWithoutDroppingSession(t *testing.T) {
	j, _ := openTestJournal(t)
	s := newFakeSession()
	var calls atomic.Int32
	cfg := sessionConfig()
	cfg.StreamingEnabled = false
	cfg.AcceptedTimeout = 2 * time.Second
	cfg.WriteTimeout = 5 * time.Second
	cfg.RecvTimeout = 5 * time.Second
	cfg.HeartbeatInterval = 50 * time.Millisecond
	a := &Agent{cfg: cfg, journal: j, handler: HandlerFunc(func(_ context.Context, _ *v2.MasterTaskMessage, started func() error) (RunResult, error) {
		calls.Add(1)
		if err := started(); err != nil {
			return RunResult{}, err
		}
		return successResult(), nil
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
		}
	})
	_ = nextFrame(t, s)
	s.input <- &gw.MasterFrame{Body: &gw.MasterFrame_Hello{Hello: &gw.MasterHello{WorkerId: "worker-01", ProtocolVersion: gatewayProtocolVersion, ConnectionId: "55555555-5555-4555-8555-555555555555"}}}

	// Send CancelTask for an unknown/unadmitted dispatch_id (e.g. cancelled while LEASED).
	unknownOffer := testOffer()
	unknownOffer.Envelope.DispatchId, _ = newMessageID()
	unknownOffer.Envelope.RunId, _ = newMessageID()
	unknownOffer.Envelope.AttemptId, _ = newMessageID()
	unknownOffer.Envelope.MessageId, _ = newMessageID()
	s.input <- masterTask(&v2.MasterTaskMessage{
		Envelope: unknownOffer.Envelope,
		Body:     &v2.MasterTaskMessage_CancelTask{CancelTask: &v2.CancelTask{ReasonCode: "OPERATOR_REQUEST"}},
	})

	// Follow immediately with a real Offer on the SAME session: Worker must stay connected and execute it.
	realOffer := testOffer()
	s.input <- masterTask(realOffer)
	accepted := nextTask(t, s)
	if accepted.GetTaskAccepted() == nil || accepted.Envelope.DispatchId != realOffer.Envelope.DispatchId {
		t.Fatalf("expected TaskAccepted after ignored unknown cancel, got %v", accepted)
	}
	s.input <- acceptReceipt(accepted)
	if nextTask(t, s).GetTaskStarted() == nil {
		t.Fatal("expected TaskStarted")
	}
	_ = nextTask(t, s) // stdout
	_ = nextTask(t, s) // stderr
	term := nextTask(t, s)
	if term.GetTerminalReport() == nil {
		t.Fatalf("expected TerminalReport, got %v", term)
	}
	s.input <- masterTask(&v2.MasterTaskMessage{
		Envelope: realOffer.Envelope,
		Body:     &v2.MasterTaskMessage_TerminalCommitted{TerminalCommitted: &v2.TerminalCommitted{ReportMessageId: term.Envelope.MessageId, Status: term.GetTerminalReport().Status}},
	})
	if calls.Load() != 1 {
		t.Fatalf("calls=%d want 1", calls.Load())
	}
}

func TestAgentSessionPrunesCommittedAttemptsPastQuotaInSingleSession(t *testing.T) {
	j, _ := openTestJournal(t)
	s := newFakeSession()
	var calls atomic.Int32
	cfg := sessionConfig()
	cfg.StreamingEnabled = false
	cfg.AcceptedTimeout = 2 * time.Second
	cfg.WriteTimeout = 5 * time.Second
	cfg.RecvTimeout = 5 * time.Second
	cfg.HeartbeatInterval = 50 * time.Millisecond
	a := &Agent{cfg: cfg, journal: j, handler: HandlerFunc(func(_ context.Context, _ *v2.MasterTaskMessage, started func() error) (RunResult, error) {
		calls.Add(1)
		if err := started(); err != nil {
			return RunResult{}, err
		}
		return RunResult{Status: v2.TerminalStatus_SUCCEEDED, ExitCode: proto.Int64(0)}, nil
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
		}
	})
	_ = nextFrame(t, s)
	s.input <- &gw.MasterFrame{Body: &gw.MasterFrame_Hello{Hello: &gw.MasterHello{WorkerId: "worker-01", ProtocolVersion: gatewayProtocolVersion, ConnectionId: "55555555-5555-4555-8555-555555555555"}}}

	base := time.Date(2026, 12, 1, 2, 0, 0, 0, time.UTC)
	const total = maxAttempts + 2
	for i := 0; i < total; i++ {
		o := testOffer()
		o.Envelope.DispatchId, _ = newMessageID()
		o.Envelope.RunId, _ = newMessageID()
		o.Envelope.AttemptId, _ = newMessageID()
		o.Envelope.MessageId, _ = newMessageID()
		o.Envelope.CreatedAt = timestamppb.New(base.Add(time.Duration(i) * time.Second))
		updateTask(t, o, func(d map[string]any) {
			d["run_id"] = o.Envelope.RunId
			d["attempt_id"] = o.Envelope.AttemptId
			d["dispatch_id"] = o.Envelope.DispatchId
			d["message_id"] = o.Envelope.DispatchId
		})
		s.input <- masterTask(o)
		acc := nextTask(t, s)
		if acc.GetTaskAccepted() == nil {
			t.Fatalf("iter %d: expected TaskAccepted", i)
		}
		s.input <- acceptReceipt(acc)
		if nextTask(t, s).GetTaskStarted() == nil {
			t.Fatalf("iter %d: expected TaskStarted", i)
		}
		term := nextTask(t, s)
		if term.GetTerminalReport() == nil {
			t.Fatalf("iter %d: expected TerminalReport", i)
		}
		s.input <- masterTask(&v2.MasterTaskMessage{
			Envelope: o.Envelope,
			Body:     &v2.MasterTaskMessage_TerminalCommitted{TerminalCommitted: &v2.TerminalCommitted{ReportMessageId: term.Envelope.MessageId, Status: term.GetTerminalReport().Status}},
		})
	}
	if calls.Load() != total {
		t.Fatalf("calls=%d want %d", calls.Load(), total)
	}
}

func TestJournalPrunesAndEvictsStaleExecutingOnlyAfterTTL(t *testing.T) {
	j, _ := openTestJournal(t)
	staleOffer := testOffer()
	staleOffer.Envelope.DispatchId, _ = newMessageID()
	staleOffer.Envelope.RunId, _ = newMessageID()
	staleOffer.Envelope.AttemptId, _ = newMessageID()
	staleOffer.Envelope.CreatedAt = timestamppb.New(time.Now().UTC().Add(-72 * time.Hour))
	staleAcc, _ := workerMessage(staleOffer.Envelope, &v2.WorkerTaskMessage_TaskAccepted{TaskAccepted: &v2.TaskAccepted{WorkerId: "worker-01"}})
	staleAcc.Envelope.CreatedAt = timestamppb.New(time.Now().UTC().Add(-72 * time.Hour))
	if err := j.admit(context.Background(), staleOffer, staleAcc); err != nil {
		t.Fatal(err)
	}
	if err := j.executing(context.Background(), staleOffer.Envelope.DispatchId); err != nil {
		t.Fatal(err)
	}

	freshOffer := testOffer()
	freshOffer.Envelope.DispatchId, _ = newMessageID()
	freshOffer.Envelope.RunId, _ = newMessageID()
	freshOffer.Envelope.AttemptId, _ = newMessageID()
	freshOffer.Envelope.CreatedAt = timestamppb.New(time.Now().UTC().Add(-2 * time.Hour))
	freshAcc, _ := workerMessage(freshOffer.Envelope, &v2.WorkerTaskMessage_TaskAccepted{TaskAccepted: &v2.TaskAccepted{WorkerId: "worker-01"}})
	if err := j.admit(context.Background(), freshOffer, freshAcc); err != nil {
		t.Fatal(err)
	}
	if err := j.executing(context.Background(), freshOffer.Envelope.DispatchId); err != nil {
		t.Fatal(err)
	}

	pruned, err := j.PruneStaleExecuting(context.Background(), 36*time.Hour)
	if err != nil || pruned != 1 {
		t.Fatalf("expected 1 stale EXECUTING pruned, got pruned=%d err=%v", pruned, err)
	}
	if _, found, _ := j.record(context.Background(), staleOffer.Envelope.DispatchId); found {
		t.Fatal("stale EXECUTING record survived startup prune")
	}
	if _, found, _ := j.record(context.Background(), freshOffer.Envelope.DispatchId); !found {
		t.Fatal("fresh EXECUTING record was wrongly pruned")
	}

	// Verify fallback eviction on journalFits reserve quota (5 * 4MiB + overhead fits 24MiB;
	// a 6th ADMITTED/EXECUTING exceeds 24MiB) evicts stale >48h EXECUTING zombies so the
	// worker never bricks, while fresh <48h EXECUTING records remain protected.
	j2, _ := openTestJournal(t)
	var staleID string
	for i := 0; i < 5; i++ {
		o := testOffer()
		o.Envelope.DispatchId, _ = newMessageID()
		o.Envelope.RunId, _ = newMessageID()
		o.Envelope.AttemptId, _ = newMessageID()
		o.Envelope.MessageId, _ = newMessageID()
		if i == 0 {
			o.Envelope.CreatedAt = timestamppb.New(time.Now().UTC().Add(-72 * time.Hour))
			staleID = o.Envelope.DispatchId
		} else {
			o.Envelope.CreatedAt = timestamppb.New(time.Now().UTC().Add(-1 * time.Hour))
		}
		acc, _ := workerMessage(o.Envelope, &v2.WorkerTaskMessage_TaskAccepted{TaskAccepted: &v2.TaskAccepted{WorkerId: "worker-01"}})
		acc.Envelope.CreatedAt = o.Envelope.CreatedAt
		j2.image.Records[o.Envelope.DispatchId] = journalRecord{
			Digest:    "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			TokenHash: tokenHash(o.Envelope.LeaseToken),
			Phase:     "EXECUTING",
			Accepted:  redactedWire(acc),
		}
	}
	nextOffer := testOffer()
	nextOffer.Envelope.DispatchId, _ = newMessageID()
	nextOffer.Envelope.RunId, _ = newMessageID()
	nextOffer.Envelope.AttemptId, _ = newMessageID()
	nextAcc, _ := workerMessage(nextOffer.Envelope, &v2.WorkerTaskMessage_TaskAccepted{TaskAccepted: &v2.TaskAccepted{WorkerId: "worker-01"}})
	if err := j2.admit(context.Background(), nextOffer, nextAcc); err != nil {
		t.Fatalf("expected stale >48h EXECUTING fallback eviction to admit new task, got err=%v", err)
	}
	if _, found, _ := j2.record(context.Background(), staleID); found {
		t.Fatal("stale >48h EXECUTING record was not evicted on quota")
	}
}
