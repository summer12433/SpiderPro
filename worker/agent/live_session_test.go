package agent

import (
	"context"
	"errors"
	"os"
	osexec "os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	v2 "crawler-platform/contracts/gen/agent/v2"
	gw "crawler-platform/contracts/gen/gateway/v1"
	"google.golang.org/protobuf/proto"
)

type liveHandler struct {
	run func(context.Context, *v2.MasterTaskMessage, func() error, func(context.Context, v2.StreamKind, []byte) error) (RunResult, error)
}

func (h liveHandler) Handle(context.Context, *v2.MasterTaskMessage, func() error) (RunResult, error) {
	return RunResult{}, errors.New("live used completed path")
}
func (h liveHandler) HandleStreaming(ctx context.Context, m *v2.MasterTaskMessage, start func() error, emit func(context.Context, v2.StreamKind, []byte) error) (RunResult, error) {
	return h.run(ctx, m, start, emit)
}

func startLiveSession(t *testing.T, j *Journal, h liveHandler) (*Agent, *fakeSession, chan error, context.CancelFunc) {
	t.Helper()
	s := newFakeSession()
	cfg := sessionConfig()
	cfg.StreamingEnabled = true
	a := &Agent{cfg: cfg, journal: j, handler: h}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.session(ctx, s) }()
	t.Cleanup(func() {
		cancel()
		_ = s.Close()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("live session cleanup")
		}
	})
	if nextFrame(t, s).GetHello() == nil {
		t.Fatal("hello")
	}
	s.input <- &gw.MasterFrame{Body: &gw.MasterFrame_Hello{Hello: &gw.MasterHello{ProtocolVersion: gatewayProtocolVersion, WorkerId: "worker-01", ConnectionId: "55555555-5555-4555-8555-555555555555"}}}
	return a, s, done, cancel
}

func TestLiveSessionPersistsAndACKsBeforeHandlerExit(t *testing.T) {
	j, _ := openTestJournal(t)
	release := make(chan struct{})
	var exited atomic.Bool
	h := liveHandler{run: func(ctx context.Context, _ *v2.MasterTaskMessage, start func() error, emit func(context.Context, v2.StreamKind, []byte) error) (RunResult, error) {
		defer exited.Store(true)
		if err := start(); err != nil {
			return RunResult{}, err
		}
		if err := emit(ctx, v2.StreamKind_STDOUT, []byte("live-head")); err != nil {
			return RunResult{}, err
		}
		select {
		case <-release:
		case <-ctx.Done():
			return RunResult{}, ctx.Err()
		}
		if err := emit(ctx, v2.StreamKind_STDOUT, []byte("live-tail")); err != nil {
			return RunResult{}, err
		}
		return RunResult{Status: v2.TerminalStatus_SUCCEEDED, ExitCode: proto.Int64(0)}, nil
	}}
	_, s, _, _ := startLiveSession(t, j, h)
	o := testOffer()
	s.input <- masterTask(o)
	s.input <- acceptReceipt(nextTask(t, s))
	if nextTask(t, s).GetTaskStarted() == nil {
		t.Fatal("Started before live output")
	}
	m := nextTask(t, s)
	if m.GetDataBatch() == nil || exited.Load() {
		t.Fatal("not live before process exit")
	}
	r := spoolRecord(t, j, o.Envelope.DispatchId)
	if r.Phase != "EXECUTING" || !r.Live || len(r.Data) != 1 || string(spoolFrame(r.Data[0]).Records[0].Data) != "live-head" {
		t.Fatal("wire output preceded durable spool")
	}
	b := m.GetDataBatch()
	s.input <- masterTask(&v2.MasterTaskMessage{Envelope: proto.Clone(o.Envelope).(*v2.TaskEnvelope), Body: &v2.MasterTaskMessage_DurableAck{DurableAck: &v2.DurableAck{Stream: b.Stream, AckThrough: b.Records[0].Seq, BoundarySha256: b.Records[0].Sha256}}})
	deadline := time.Now().Add(time.Second)
	for !spoolRecord(t, j, o.Envelope.DispatchId).Data[0].Acked {
		if time.Now().After(deadline) {
			t.Fatal("live ACK timeout")
		}
		time.Sleep(time.Millisecond)
	}
	if exited.Load() {
		t.Fatal("handler exited before live ACK")
	}
	close(release)
	tail := nextTask(t, s)
	if tail.GetDataBatch() == nil || *tail.GetDataBatch().Records[0].Seq != 1 || string(tail.GetDataBatch().Records[0].Data) != "live-tail" {
		t.Fatal("live seq restart")
	}
	if nextTask(t, s).GetTerminalReport() == nil {
		t.Fatal("terminal missing")
	}
}

func TestLiveSessionWriteFailureStopsWithoutTerminal(t *testing.T) {
	j, _ := openTestJournal(t)
	stopped := make(chan struct{})
	h := liveHandler{run: func(ctx context.Context, _ *v2.MasterTaskMessage, start func() error, emit func(context.Context, v2.StreamKind, []byte) error) (RunResult, error) {
		defer close(stopped)
		if err := start(); err != nil {
			return RunResult{}, err
		}
		// Inject only at the first append, after admission/Started were durable.
		j.mu.Lock()
		j.persist = func(string, []byte) error { return os.ErrPermission }
		j.mu.Unlock()
		if err := emit(ctx, v2.StreamKind_STDERR, []byte("not-on-wire")); err != nil {
			return RunResult{}, err
		}
		return RunResult{Status: v2.TerminalStatus_SUCCEEDED, ExitCode: proto.Int64(0)}, nil
	}}
	_, s, done, _ := startLiveSession(t, j, h)
	s.input <- masterTask(testOffer())
	s.input <- acceptReceipt(nextTask(t, s))
	if nextTask(t, s).GetTaskStarted() == nil {
		t.Fatal("started")
	}
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("disk failure ignored")
		}
		done <- err
	case <-time.After(2 * time.Second):
		t.Fatal("live disk failure hung")
	}
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("handler not stopped")
	}
	for len(s.output) > 0 {
		if m := (<-s.output).GetTask(); m != nil {
			t.Fatal("failed append emitted log or terminal")
		}
	}
}

func TestLiveOwnedPartialCrashHelper(t *testing.T) {
	path := os.Getenv("CRAWLER_LIVE_CRASH_PATH")
	if path == "" {
		return
	}
	root, _ := filepath.Abs("../../.cache/s3-agent-tests")
	rel, err := filepath.Rel(root, path)
	if err != nil || rel == "." || strings.HasPrefix(rel, "..") || filepath.IsAbs(rel) {
		t.Fatal("owned helper path")
	}
	j, err := OpenJournal(path, "worker-01")
	if err != nil {
		t.Fatal(err)
	}
	o := testOffer()
	journalAdmit(t, j, o)
	ctx := context.Background()
	if j.executing(ctx, o.Envelope.DispatchId) != nil {
		t.Fatal("execute")
	}
	m, _ := workerMessage(o.Envelope, &v2.WorkerTaskMessage_TaskStarted{TaskStarted: &v2.TaskStarted{}})
	if j.started(ctx, o.Envelope.DispatchId, m) != nil {
		t.Fatal("start")
	}
	if _, err = j.appendLive(ctx, o.Envelope, v2.StreamKind_STDOUT, []byte("durable-before-kill")); err != nil {
		t.Fatal(err)
	}
	os.Exit(27)
}

func TestLiveOwnedCrashKeepsPartialOutputAndUnknownExecution(t *testing.T) {
	path := filepath.Join(journalTemp(t), "journal.json")
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	cmd := osexec.CommandContext(ctx, os.Args[0], "-test.run=^TestLiveOwnedPartialCrashHelper$", "-test.timeout=6s")
	cmd.Env = append(os.Environ(), "CRAWLER_LIVE_CRASH_PATH="+path)
	raw, err := cmd.CombinedOutput()
	var exit *osexec.ExitError
	if ctx.Err() != nil || !errors.As(err, &exit) || exit.ExitCode() != 27 {
		t.Fatalf("crash helper err=%v bytes=%d", err, len(raw))
	}
	j, err := OpenJournal(path, "worker-01")
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	o := testOffer()
	r := spoolRecord(t, j, o.Envelope.DispatchId)
	if !j.ambiguous() || !r.Live || r.Phase != "EXECUTING" || len(r.Data) != 1 || r.Data[0].Sent || string(spoolFrame(r.Data[0]).Records[0].Data) != "durable-before-kill" {
		t.Fatal("partial output/unknown lost")
	}
	a := &Agent{cfg: sessionConfig(), journal: j}
	if _, _, err = a.restore(context.Background(), o); err == nil {
		t.Fatal("unknown live process reran")
	}
}
