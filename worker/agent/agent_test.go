package agent

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	v2 "crawler-platform/contracts/gen/agent/v2"
	gw "crawler-platform/contracts/gen/gateway/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type fakeSession struct {
	input  chan *gw.MasterFrame
	output chan *gw.WorkerFrame
	closed chan struct{}
	once   sync.Once
}

func newFakeSession() *fakeSession {
	return &fakeSession{make(chan *gw.MasterFrame, 16), make(chan *gw.WorkerFrame, 64), make(chan struct{}), sync.Once{}}
}
func (s *fakeSession) Send(f *gw.WorkerFrame) error {
	select {
	case s.output <- proto.Clone(f).(*gw.WorkerFrame):
		return nil
	case <-s.closed:
		return io.EOF
	}
}
func (s *fakeSession) Recv() (*gw.MasterFrame, error) {
	select {
	case f := <-s.input:
		if f == nil {
			return nil, io.EOF
		}
		return f, nil
	case <-s.closed:
		return nil, io.EOF
	}
}
func (s *fakeSession) Close() error { s.once.Do(func() { close(s.closed) }); return nil }

func testOffer() *v2.MasterTaskMessage {
	e := &v2.TaskEnvelope{ProtocolVersion: taskProtocolVersion, MessageId: "11111111-1111-4111-8111-111111111111", RunId: "22222222-2222-4222-8222-222222222222", AttemptId: "33333333-3333-4333-8333-333333333333", DispatchId: "44444444-4444-4444-8444-444444444444", WorkerId: "worker-01", LeaseToken: "test-lease-token-1234", FencingGeneration: proto.Uint64(1), CreatedAt: timestamppb.Now()}
	cwd, _ := os.Getwd()
	doc := map[string]any{"schema": "crawler.task.v2", "run_id": e.RunId, "attempt_id": e.AttemptId, "dispatch_id": e.DispatchId, "message_id": e.DispatchId, "worker_id": e.WorkerId, "lease_token": e.LeaseToken, "fencing_generation": 1, "created_at": time.Now().UTC().Format(time.RFC3339Nano), "project_version_id": "test-v1", "timeout_sec": 2, "entrypoint": map[string]any{"mode": "argv", "argv": []string{os.Args[0]}, "workdir": cwd}}
	raw, _ := json.Marshal(doc)
	return &v2.MasterTaskMessage{Envelope: e, Body: &v2.MasterTaskMessage_TaskOffer{TaskOffer: &v2.TaskOffer{TaskJson: raw}}}
}
func sessionConfig() Config {
	return Config{WorkerID: "worker-01", DialTimeout: time.Second, WriteTimeout: time.Second, SendTimeout: time.Second, RecvTimeout: time.Second, AcceptedTimeout: 200 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond}
}
func startSession(t *testing.T, h TaskHandler) (*Agent, *fakeSession, context.CancelFunc, chan error) {
	t.Helper()
	s := newFakeSession()
	a := &Agent{cfg: sessionConfig(), handler: h}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.session(ctx, s) }()
	f := nextFrame(t, s)
	if f.GetHello() == nil {
		t.Fatal("Hello missing")
	}
	s.input <- &gw.MasterFrame{Body: &gw.MasterFrame_Hello{Hello: &gw.MasterHello{ProtocolVersion: gatewayProtocolVersion, WorkerId: "worker-01", ConnectionId: "55555555-5555-4555-8555-555555555555"}}}
	t.Cleanup(func() {
		cancel()
		_ = s.Close()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("session did not shut down")
		}
	})
	return a, s, cancel, done
}
func nextFrame(t *testing.T, s *fakeSession) *gw.WorkerFrame {
	t.Helper()
	select {
	case f := <-s.output:
		return f
	case <-time.After(3 * time.Second):
		t.Fatal("frame timeout")
		return nil
	}
}
func nextTask(t *testing.T, s *fakeSession) *v2.WorkerTaskMessage {
	t.Helper()
	for {
		f := nextFrame(t, s)
		if h := f.GetHeartbeat(); h != nil {
			s.input <- &gw.MasterFrame{Body: &gw.MasterFrame_HeartbeatAck{HeartbeatAck: &gw.HeartbeatAck{Seq: h.Seq}}}
			continue
		}
		if f.GetTask() == nil {
			t.Fatal("task expected")
		}
		return f.GetTask()
	}
}
func acceptReceipt(m *v2.WorkerTaskMessage) *gw.MasterFrame {
	e := m.Envelope
	return &gw.MasterFrame{Body: &gw.MasterFrame_AcceptedCommitted{AcceptedCommitted: &gw.AcceptedCommitted{ReportMessageId: e.MessageId, DispatchId: e.DispatchId, RunId: e.RunId, AttemptId: e.AttemptId, FencingGeneration: e.GetFencingGeneration()}}}
}
func masterTask(m *v2.MasterTaskMessage) *gw.MasterFrame {
	return &gw.MasterFrame{Body: &gw.MasterFrame_Task{Task: m}}
}
func successResult() RunResult {
	return RunResult{Status: v2.TerminalStatus_SUCCEEDED, ExitCode: proto.Int64(0), Stdout: []byte("out"), Stderr: []byte("err")}
}

func TestSessionLifecycleWaitsForMatchingCommitAndOSStart(t *testing.T) {
	var calls atomic.Int32
	_, s, _, _ := startSession(t, HandlerFunc(func(ctx context.Context, m *v2.MasterTaskMessage, started func() error) (RunResult, error) {
		calls.Add(1)
		if err := started(); err != nil {
			return RunResult{}, err
		}
		return successResult(), nil
	}))
	o := testOffer()
	s.input <- masterTask(o)
	accepted := nextTask(t, s)
	if accepted.GetTaskAccepted() == nil {
		t.Fatal("accept missing")
	}
	if calls.Load() != 0 {
		t.Fatal("executed before commit receipt")
	}
	s.input <- acceptReceipt(accepted)
	if nextTask(t, s).GetTaskStarted() == nil {
		t.Fatal("started missing")
	}
	for _, kind := range []v2.StreamKind{v2.StreamKind_STDOUT, v2.StreamKind_STDERR} {
		m := nextTask(t, s)
		b := m.GetDataBatch()
		if b == nil || b.Stream != kind || b.Records[0].Seq == nil || *b.Records[0].Seq != 0 {
			t.Fatal("stream record invalid")
		}
	}
	terminal := nextTask(t, s)
	if terminal.GetTerminalReport() == nil || terminal.GetTerminalReport().Status != v2.TerminalStatus_SUCCEEDED {
		t.Fatal("terminal missing")
	}
	// Same dispatch with a fresh Offer transport ID must replay the stable
	// Accepted/Data/Terminal frames, not call the OS executor a second time.
	dup := proto.Clone(o).(*v2.MasterTaskMessage)
	dup.Envelope.MessageId, _ = newMessageID()
	dup.Envelope.CreatedAt = timestamppb.Now()
	s.input <- masterTask(dup)
	if !proto.Equal(nextTask(t, s), accepted) {
		t.Fatal("accept replay changed")
	}
	_ = nextTask(t, s)
	_ = nextTask(t, s)
	if !proto.Equal(nextTask(t, s), terminal) {
		t.Fatal("terminal replay changed")
	}
	if calls.Load() != 1 {
		t.Fatal("duplicate executed")
	}
}
func TestAcceptedReceiptMessageIDMismatchNeverRuns(t *testing.T) {
	var calls atomic.Int32
	_, s, _, done := startSession(t, HandlerFunc(func(context.Context, *v2.MasterTaskMessage, func() error) (RunResult, error) {
		calls.Add(1)
		return successResult(), nil
	}))
	s.input <- masterTask(testOffer())
	m := nextTask(t, s)
	f := acceptReceipt(m)
	f.GetAcceptedCommitted().ReportMessageId = "66666666-6666-4666-8666-666666666666"
	s.input <- f
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("mismatch accepted")
		}
		done <- err
	case <-time.After(time.Second):
		t.Fatal("mismatch hung")
	}
	if calls.Load() != 0 {
		t.Fatal("uncommitted task executed")
	}
}
func TestAcceptedTimeoutActuallyInterruptsBlockedReceive(t *testing.T) {
	_, s, _, done := startSession(t, HandlerFunc(func(context.Context, *v2.MasterTaskMessage, func() error) (RunResult, error) {
		t.Error("must not execute")
		return RunResult{}, nil
	}))
	s.input <- masterTask(testOffer())
	_ = nextTask(t, s)
	select {
	case err := <-done:
		if err == nil || err.Error() != "WORKER_AGENT_ACCEPTED_TIMEOUT" {
			t.Fatalf("err=%v", err)
		}
		done <- err
	case <-time.After(2 * time.Second):
		t.Fatal("timeout did not interrupt receive")
	}
}
func TestDisconnectCancelsRunningHandlerAndRequiresRecovery(t *testing.T) {
	entered, stopped := make(chan struct{}), make(chan struct{})
	a, s, _, done := startSession(t, HandlerFunc(func(ctx context.Context, _ *v2.MasterTaskMessage, started func() error) (RunResult, error) {
		if err := started(); err != nil {
			return RunResult{}, err
		}
		close(entered)
		<-ctx.Done()
		close(stopped)
		return RunResult{}, ctx.Err()
	}))
	s.input <- masterTask(testOffer())
	s.input <- acceptReceipt(nextTask(t, s))
	<-entered
	_ = s.Close()
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("handler not canceled")
	}
	select {
	case err := <-done:
		done <- err
	case <-time.After(time.Second):
		t.Fatal("session hung")
	}
	if len(a.attempts) != 1 {
		t.Fatal("ambiguity ledger lost")
	}
}
func TestEnvelopeAndTaskRejectMalformedBindings(t *testing.T) {
	for name, mut := range map[string]func(*v2.MasterTaskMessage){"worker": func(m *v2.MasterTaskMessage) { m.Envelope.WorkerId = "other" }, "id": func(m *v2.MasterTaskMessage) { m.Envelope.RunId = "x" }, "token": func(m *v2.MasterTaskMessage) { m.Envelope.LeaseToken = "short" }, "generation": func(m *v2.MasterTaskMessage) { m.Envelope.FencingGeneration = nil }, "payload": func(m *v2.MasterTaskMessage) { m.GetTaskOffer().TaskJson = []byte(`{"schema":"crawler.task.v2"}`) }, "unknown": func(m *v2.MasterTaskMessage) { m.ProtoReflect().SetUnknown([]byte{0x98, 0x06, 0x01}) }} {
		t.Run(name, func(t *testing.T) {
			m := testOffer()
			mut(m)
			if validateOffer(m, "worker-01") == nil {
				t.Fatal("malformed offer accepted")
			}
		})
	}
}
func TestRunBackoffOnlyRetriesIdleConnectionFailures(t *testing.T) {
	cfg := sessionConfig()
	cfg.ReconnectBackoffInitial = time.Millisecond
	cfg.ReconnectBackoffMax = time.Millisecond
	cfg.MaxReconnects = 2
	var calls int
	a := &Agent{cfg: cfg, transport: TransportFunc(func(context.Context) (Session, error) { calls++; return nil, errors.New("fixture failure") })}
	if err := a.Run(context.Background()); err == nil || calls != 2 {
		t.Fatalf("calls=%d err=%v", calls, err)
	}
}

func TestRunResetsReconnectBackoffAfterHealthyHandshake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := sessionConfig()
		cfg.ReconnectBackoffInitial = time.Second
		cfg.ReconnectBackoffMax = 16 * time.Second
		cfg.MaxReconnects = 7
		cfg.DialTimeout = 5 * time.Second
		cfg.RecvTimeout = 5 * time.Second
		cfg.HeartbeatInterval = time.Second

		var dialTimes []time.Time
		calls := 0
		a := &Agent{
			cfg: cfg,
			transport: TransportFunc(func(context.Context) (Session, error) {
				calls++
				dialTimes = append(dialTimes, time.Now())
				if calls == 5 {
					s := newFakeSession()
					go func() {
						// Complete valid Hello handshake, then disconnect cleanly.
						select {
						case f := <-s.output:
							if f.GetHello() == nil {
								_ = s.Close()
								return
							}
						case <-s.closed:
							return
						}
						s.input <- &gw.MasterFrame{Body: &gw.MasterFrame_Hello{Hello: &gw.MasterHello{
							ProtocolVersion: gatewayProtocolVersion,
							WorkerId:        "worker-01",
							ConnectionId:    "55555555-5555-4555-8555-555555555555",
						}}}
						// Give session a moment to process MasterHello before simulating transient drop.
						time.Sleep(10 * time.Millisecond)
						_ = s.Close()
					}()
					return s, nil
				}
				return nil, errors.New("transient dial failure")
			}),
		}
		err := a.Run(context.Background())
		if err == nil || err.Error() != "WORKER_AGENT_RECONNECT_EXHAUSTED" {
			t.Fatalf("Run err=%v want WORKER_AGENT_RECONNECT_EXHAUSTED", err)
		}
		if len(dialTimes) != 7 {
			t.Fatalf("dial count=%d want 7", len(dialTimes))
		}
		// Gaps before healthy handshake: 1s, 2s, 4s, 8s.
		wantBefore := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second}
		for i, want := range wantBefore {
			if got := dialTimes[i+1].Sub(dialTimes[i]); got != want {
				t.Fatalf("gap[%d]=%v want %v", i, got, want)
			}
		}
		// Attempt 5 completed Hello handshake (+10ms before close) -> backoff reset to 1s (NOT 16s!).
		gapAfterHandshake := dialTimes[5].Sub(dialTimes[4])
		if gapAfterHandshake != time.Second+10*time.Millisecond {
			t.Fatalf("gap after healthy handshake=%v want %v (backoff did not reset!)", gapAfterHandshake, time.Second+10*time.Millisecond)
		}
		// Attempt 6 failed -> next backoff should be 2s.
		if got := dialTimes[6].Sub(dialTimes[5]); got != 2*time.Second {
			t.Fatalf("gap after reset failure=%v want 2s", got)
		}
	})
}

func TestMain(m *testing.M) {
	root, err := filepath.Abs("../../.cache/s3-agent-tests")
	if err != nil {
		os.Exit(2)
	}
	if os.MkdirAll(root, 0700) != nil {
		os.Exit(2)
	}
	_ = os.Setenv("TMP", root)
	_ = os.Setenv("TEMP", root)
	_ = os.Setenv("TMPDIR", root)
	os.Exit(m.Run())
}
