package agent

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	v2 "crawler-platform/contracts/gen/agent/v2"
	gw "crawler-platform/contracts/gen/gateway/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func makeDistinctOffer(t *testing.T, runID string, createdAt time.Time) *v2.MasterTaskMessage {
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
	o.Envelope.CreatedAt = timestamppb.New(createdAt)
	updateTask(t, o, func(d map[string]any) {
		d["run_id"] = o.Envelope.RunId
		d["attempt_id"] = o.Envelope.AttemptId
		d["dispatch_id"] = o.Envelope.DispatchId
		d["message_id"] = o.Envelope.DispatchId
	})
	return o
}

type parallelStreamingHandler struct {
	fn func(context.Context, *v2.MasterTaskMessage, func() error, func(context.Context, v2.StreamKind, []byte) error) (RunResult, error)
}

func (h parallelStreamingHandler) Handle(ctx context.Context, m *v2.MasterTaskMessage, started func() error) (RunResult, error) {
	return h.fn(ctx, m, started, nil)
}

func (h parallelStreamingHandler) HandleStreaming(ctx context.Context, m *v2.MasterTaskMessage, started func() error, emit func(context.Context, v2.StreamKind, []byte) error) (RunResult, error) {
	return h.fn(ctx, m, started, emit)
}

func TestAgentExecutesMultipleTasksConcurrentlyWithLiveStreamingAndJournal(t *testing.T) {
	j, _ := openTestJournal(t)
	s := newFakeSession()
	cfg := sessionConfig()
	cfg.MaxConcurrentTasks = 2
	cfg.StreamingEnabled = true

	// Rendezvous barrier: both tasks MUST be inside HandleStreaming at the same instant to proceed.
	var inFlight atomic.Int32
	var maxSeen atomic.Int32
	bothRunning := make(chan struct{})
	var closeOnce sync.Once

	h := parallelStreamingHandler{fn: func(ctx context.Context, m *v2.MasterTaskMessage, started func() error, emit func(context.Context, v2.StreamKind, []byte) error) (RunResult, error) {
		if err := started(); err != nil {
			return RunResult{}, err
		}
		cur := inFlight.Add(1)
		defer inFlight.Add(-1)
		for {
			prev := maxSeen.Load()
			if cur <= prev || maxSeen.CompareAndSwap(prev, cur) {
				break
			}
		}
		if cur >= 2 {
			closeOnce.Do(func() { close(bothRunning) })
		}
		select {
		case <-bothRunning:
		case <-ctx.Done():
			return RunResult{}, ctx.Err()
		case <-time.After(3 * time.Second):
			return RunResult{Status: v2.TerminalStatus_FAILED, Failure: v2.FailureKind_EXECUTION_FAILURE, ExitCode: proto.Int64(9)}, nil
		}
		payload := []byte("并行中文日志-" + m.Envelope.DispatchId + "\n")
		if err := emit(ctx, v2.StreamKind_STDOUT, payload); err != nil {
			return RunResult{}, err
		}
		return RunResult{Status: v2.TerminalStatus_SUCCEEDED, ExitCode: proto.Int64(0)}, nil
	}}

	a := &Agent{cfg: cfg, journal: j, handler: h}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.session(ctx, s) }()
	t.Cleanup(func() {
		cancel()
		_ = s.Close()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
		}
	})

	_ = nextFrame(t, s)
	s.input <- &gw.MasterFrame{Body: &gw.MasterFrame_Hello{Hello: &gw.MasterHello{
		WorkerId: "worker-01", ProtocolVersion: gatewayProtocolVersion, ConnectionId: "55555555-5555-4555-8555-555555555555",
	}}}

	now := time.Now().UTC()
	o1 := makeDistinctOffer(t, "", now)
	o2 := makeDistinctOffer(t, "", now.Add(time.Second))

	s.input <- masterTask(o1)
	s.input <- masterTask(o2)

	acceptedSeen := map[string]*v2.WorkerTaskMessage{}
	startedSeen := map[string]bool{}
	stdoutSeen := map[string]string{}
	terminalSeen := map[string]*v2.WorkerTaskMessage{}

	deadline := time.Now().Add(8 * time.Second)
	for len(terminalSeen) < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for 2 concurrent tasks: accepted=%d started=%d stdout=%d terminal=%d",
				len(acceptedSeen), len(startedSeen), len(stdoutSeen), len(terminalSeen))
		}
		msg := nextTask(t, s)
		id := msg.Envelope.DispatchId
		switch {
		case msg.GetTaskAccepted() != nil:
			acceptedSeen[id] = msg
			s.input <- acceptReceipt(msg)
		case msg.GetTaskStarted() != nil:
			startedSeen[id] = true
		case msg.GetDataBatch() != nil:
			b := msg.GetDataBatch()
			for _, rec := range b.Records {
				stdoutSeen[id] += string(rec.Data)
			}
			last := b.Records[len(b.Records)-1]
			s.input <- masterTask(&v2.MasterTaskMessage{
				Envelope: proto.Clone(msg.Envelope).(*v2.TaskEnvelope),
				Body: &v2.MasterTaskMessage_DurableAck{DurableAck: &v2.DurableAck{
					Stream: b.Stream, AckThrough: last.Seq, BoundarySha256: last.Sha256,
				}},
			})
		case msg.GetTerminalReport() != nil:
			if msg.GetTerminalReport().Status != v2.TerminalStatus_SUCCEEDED {
				t.Fatalf("dispatch %s failed: %v", id, msg.GetTerminalReport())
			}
			terminalSeen[id] = msg
			s.input <- masterTask(&v2.MasterTaskMessage{
				Envelope: proto.Clone(msg.Envelope).(*v2.TaskEnvelope),
				Body: &v2.MasterTaskMessage_TerminalCommitted{TerminalCommitted: &v2.TerminalCommitted{
					ReportMessageId: msg.Envelope.MessageId, Status: msg.GetTerminalReport().Status,
				}},
			})
		}
	}

	if maxSeen.Load() < 2 {
		t.Fatalf("expected peak concurrency >= 2, got %d", maxSeen.Load())
	}
	for _, id := range []string{o1.Envelope.DispatchId, o2.Envelope.DispatchId} {
		if !strings.Contains(stdoutSeen[id], "并行中文日志-"+id) {
			t.Fatalf("dispatch %s stdout mismatch: %q", id, stdoutSeen[id])
		}
	}
}

func TestAgentRejectsThirdOfferOverConcurrencyLimitAndSameRunConcurrentOffer(t *testing.T) {
	runCase := func(t *testing.T, secondSameRun bool) {
		t.Helper()
		s := newFakeSession()
		cfg := sessionConfig()
		cfg.MaxConcurrentTasks = 2
		cfg.StreamingEnabled = false

		block := make(chan struct{})
		defer close(block)
		a := &Agent{cfg: cfg, handler: HandlerFunc(func(ctx context.Context, _ *v2.MasterTaskMessage, started func() error) (RunResult, error) {
			_ = started()
			select {
			case <-block:
			case <-ctx.Done():
				return RunResult{Status: v2.TerminalStatus_CANCELLED, Failure: v2.FailureKind_TASK_CANCELLED}, nil
			}
			return RunResult{Status: v2.TerminalStatus_SUCCEEDED, ExitCode: proto.Int64(0)}, nil
		})}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- a.session(ctx, s) }()
		defer func() {
			cancel()
			_ = s.Close()
		}()
		_ = nextFrame(t, s)
		s.input <- &gw.MasterFrame{Body: &gw.MasterFrame_Hello{Hello: &gw.MasterHello{
			WorkerId: "worker-01", ProtocolVersion: gatewayProtocolVersion, ConnectionId: "55555555-5555-4555-8555-555555555555",
		}}}

		now := time.Now().UTC()
		o1 := makeDistinctOffer(t, "", now)
		s.input <- masterTask(o1)
		acc1 := nextTask(t, s)
		s.input <- acceptReceipt(acc1)
		_ = nextTask(t, s) // TaskStarted

		if secondSameRun {
			// Same RunId, different DispatchId while o1 is active -> must reject with WORKER_AGENT_BUSY.
			oDupRun := makeDistinctOffer(t, o1.Envelope.RunId, now.Add(time.Second))
			oDupRun.Envelope.FencingGeneration = proto.Uint64(2)
			updateTask(t, oDupRun, func(d map[string]any) { d["fencing_generation"] = 2 })
			s.input <- masterTask(oDupRun)
		} else {
			o2 := makeDistinctOffer(t, "", now.Add(time.Second))
			s.input <- masterTask(o2)
			acc2 := nextTask(t, s)
			s.input <- acceptReceipt(acc2)
			_ = nextTask(t, s) // TaskStarted
			// 3rd offer exceeds MaxConcurrentTasks=2 -> must reject with WORKER_AGENT_BUSY.
			o3 := makeDistinctOffer(t, "", now.Add(2*time.Second))
			s.input <- masterTask(o3)
		}
		select {
		case err := <-done:
			if err == nil || err.Error() != "WORKER_AGENT_BUSY" {
				t.Fatalf("expected WORKER_AGENT_BUSY, got %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for WORKER_AGENT_BUSY")
		}
	}

	t.Run("third_offer_exceeds_limit", func(t *testing.T) { runCase(t, false) })
	t.Run("same_run_concurrent_rejected", func(t *testing.T) { runCase(t, true) })
}

func TestAgentExecutesConcurrentStreamingTasksPastOldFiveTaskJournalCap(t *testing.T) {
	// 1) Verify up to maxAllowedConcurrent (16) streaming tasks fit in the journal
	// without hitting WORKER_JOURNAL_QUOTA, and a single live EXECUTING record
	// exceeding 4 MiB serialized JSON during brief Gateway ACK lag stays valid.
	t.Run("journal_supports_16_streaming_and_large_live_buffer", func(t *testing.T) {
		j, _ := openTestJournal(t)
		j.SetStreaming(true)
		ctx := context.Background()
		now := time.Now().UTC()
		offers := make([]*v2.MasterTaskMessage, 0, maxAllowedConcurrent)
		for i := 0; i < maxAllowedConcurrent; i++ {
			o := makeDistinctOffer(t, "", now.Add(time.Duration(i)*time.Second))
			accepted, err := workerMessage(o.Envelope, &v2.WorkerTaskMessage_TaskAccepted{TaskAccepted: &v2.TaskAccepted{WorkerId: "worker-01"}})
			if err != nil {
				t.Fatal(err)
			}
			if err := j.admit(ctx, o, accepted); err != nil {
				t.Fatalf("streaming admit #%d failed: %v", i+1, err)
			}
			if err := j.executing(ctx, o.Envelope.DispatchId); err != nil {
				t.Fatalf("streaming executing #%d failed: %v", i+1, err)
			}
			started, err := workerMessage(o.Envelope, &v2.WorkerTaskMessage_TaskStarted{TaskStarted: &v2.TaskStarted{}})
			if err != nil {
				t.Fatal(err)
			}
			if err := j.started(ctx, o.Envelope.DispatchId, started); err != nil {
				t.Fatalf("streaming started #%d failed: %v", i+1, err)
			}
			offers = append(offers, o)
		}
		// Push >4 MiB serialized JSON (~50 * 64 KiB raw -> ~4.3 MiB base64 JSON) into
		// one live EXECUTING record while the other 15 remain EXECUTING, simulating
		// brief Gateway DurableAck lag. Previously spool.go:184 rejected >4 MiB.
		chunk := make([]byte, maxSpoolChunkBytes)
		for i := range chunk {
			chunk[i] = 'L'
		}
		for i := 0; i < 52; i++ {
			if _, err := j.appendLive(ctx, offers[0].Envelope, v2.StreamKind_STDOUT, chunk); err != nil {
				t.Fatalf("live append #%d past 4 MiB serialized record failed: %v", i+1, err)
			}
		}
		term, err := workerMessage(offers[0].Envelope, &v2.WorkerTaskMessage_TerminalReport{
			TerminalReport: &v2.TerminalReport{Status: v2.TerminalStatus_SUCCEEDED, ExitCode: proto.Int64(0)},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := j.finishLive(ctx, offers[0].Envelope.DispatchId, term); err != nil {
			t.Fatalf("finishLive after >4 MiB unacked live buffer failed: %v", err)
		}
	})

	// 2) Full session end-to-end: 8 concurrent streaming tasks (>5) hit a
	// rendezvous barrier simultaneously, stream stdout, receive DurableAck, and
	// complete without triggering WORKER_JOURNAL_QUOTA.
	t.Run("session_eight_concurrent_streaming_tasks", func(t *testing.T) {
		const conc = 8
		j, _ := openTestJournal(t)
		s := newFakeSession()
		cfg := sessionConfig()
		cfg.MaxConcurrentTasks = conc
		cfg.StreamingEnabled = true

		var inFlight atomic.Int32
		var maxSeen atomic.Int32
		allRunning := make(chan struct{})
		var closeOnce sync.Once

		h := parallelStreamingHandler{fn: func(ctx context.Context, m *v2.MasterTaskMessage, started func() error, emit func(context.Context, v2.StreamKind, []byte) error) (RunResult, error) {
			if err := started(); err != nil {
				return RunResult{}, err
			}
			cur := inFlight.Add(1)
			defer inFlight.Add(-1)
			for {
				prev := maxSeen.Load()
				if cur <= prev || maxSeen.CompareAndSwap(prev, cur) {
					break
				}
			}
			if cur >= conc {
				closeOnce.Do(func() { close(allRunning) })
			}
			select {
			case <-allRunning:
			case <-ctx.Done():
				return RunResult{}, ctx.Err()
			case <-time.After(5 * time.Second):
				return RunResult{Status: v2.TerminalStatus_FAILED, Failure: v2.FailureKind_EXECUTION_FAILURE, ExitCode: proto.Int64(9)}, nil
			}
			if err := emit(ctx, v2.StreamKind_STDOUT, []byte("stream-"+m.Envelope.DispatchId+"\n")); err != nil {
				return RunResult{}, err
			}
			return RunResult{Status: v2.TerminalStatus_SUCCEEDED, ExitCode: proto.Int64(0)}, nil
		}}

		a := &Agent{cfg: cfg, journal: j, handler: h}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- a.session(ctx, s) }()
		t.Cleanup(func() {
			cancel()
			_ = s.Close()
			select {
			case <-done:
			case <-time.After(3 * time.Second):
			}
		})

		_ = nextFrame(t, s)
		s.input <- &gw.MasterFrame{Body: &gw.MasterFrame_Hello{Hello: &gw.MasterHello{
			WorkerId: "worker-01", ProtocolVersion: gatewayProtocolVersion, ConnectionId: "55555555-5555-4555-8555-555555555555",
		}}}

		now := time.Now().UTC()
		offers := make([]*v2.MasterTaskMessage, 0, conc)
		for i := 0; i < conc; i++ {
			o := makeDistinctOffer(t, "", now.Add(time.Duration(i)*time.Second))
			offers = append(offers, o)
			s.input <- masterTask(o)
		}

		stdoutSeen := map[string]string{}
		terminalSeen := map[string]*v2.WorkerTaskMessage{}
		deadline := time.Now().Add(12 * time.Second)
		for len(terminalSeen) < conc {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %d concurrent streaming tasks (completed=%d)", conc, len(terminalSeen))
			}
			select {
			case err := <-done:
				t.Fatalf("session crashed before %d concurrent streaming tasks completed: %v", conc, err)
			default:
			}
			msg := nextTask(t, s)
			id := msg.Envelope.DispatchId
			switch {
			case msg.GetTaskAccepted() != nil:
				s.input <- acceptReceipt(msg)
			case msg.GetDataBatch() != nil:
				b := msg.GetDataBatch()
				for _, rec := range b.Records {
					stdoutSeen[id] += string(rec.Data)
				}
				last := b.Records[len(b.Records)-1]
				s.input <- masterTask(&v2.MasterTaskMessage{
					Envelope: proto.Clone(msg.Envelope).(*v2.TaskEnvelope),
					Body: &v2.MasterTaskMessage_DurableAck{DurableAck: &v2.DurableAck{
						Stream: b.Stream, AckThrough: last.Seq, BoundarySha256: last.Sha256,
					}},
				})
			case msg.GetTerminalReport() != nil:
				if msg.GetTerminalReport().Status != v2.TerminalStatus_SUCCEEDED {
					t.Fatalf("dispatch %s failed: %v", id, msg.GetTerminalReport())
				}
				terminalSeen[id] = msg
				s.input <- masterTask(&v2.MasterTaskMessage{
					Envelope: proto.Clone(msg.Envelope).(*v2.TaskEnvelope),
					Body: &v2.MasterTaskMessage_TerminalCommitted{TerminalCommitted: &v2.TerminalCommitted{
						ReportMessageId: msg.Envelope.MessageId, Status: msg.GetTerminalReport().Status,
					}},
				})
			}
		}

		if maxSeen.Load() < conc {
			t.Fatalf("expected peak concurrency >= %d, got %d", conc, maxSeen.Load())
		}
		for _, o := range offers {
			id := o.Envelope.DispatchId
			if !strings.Contains(stdoutSeen[id], "stream-"+id) {
				t.Fatalf("dispatch %s stdout mismatch: %q", id, stdoutSeen[id])
			}
		}
	})
}
