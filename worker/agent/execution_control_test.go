package agent

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	v2 "crawler-platform/contracts/gen/agent/v2"
	controlv1 "crawler-platform/contracts/gen/control/v1"
	gw "crawler-platform/contracts/gen/gateway/v1"
	localcontrol "crawler-platform/contracts/worker/control"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type controlledSession struct {
	*fakeSession
	bind    func(context.Context, *controlv1.BindRequest) (*controlv1.BindResponse, error)
	confirm func(context.Context, *controlv1.ControlReceipt) (*controlv1.ControlCommitted, error)
}

func (s *controlledSession) BindExecution(c context.Context, r *controlv1.BindRequest) (*controlv1.BindResponse, error) {
	return s.bind(c, r)
}
func (s *controlledSession) ConfirmControl(c context.Context, r *controlv1.ControlReceipt) (*controlv1.ControlCommitted, error) {
	return s.confirm(c, r)
}

func authorityResponse(o *v2.MasterTaskMessage, ttl time.Duration) *controlv1.BindResponse {
	now := time.Now().UTC()
	return &controlv1.BindResponse{Envelope: proto.Clone(o.Envelope).(*v2.TaskEnvelope), ServerTime: timestamppb.New(now), LeaseExpiresAt: timestamppb.New(now.Add(ttl))}
}
func controlFrame(o *v2.MasterTaskMessage, renew bool) *v2.MasterTaskMessage {
	e := proto.Clone(o.Envelope).(*v2.TaskEnvelope)
	e.MessageId = "66666666-6666-4666-8666-666666666666"
	m := &v2.MasterTaskMessage{Envelope: e}
	if renew {
		m.Body = &v2.MasterTaskMessage_LeaseRenew{LeaseRenew: &v2.LeaseRenew{LeaseSeconds: 3600}}
	} else {
		m.Body = &v2.MasterTaskMessage_CancelTask{CancelTask: &v2.CancelTask{ReasonCode: "USER_CANCELLED"}}
	}
	return m
}
func runControlledSession(t *testing.T, s *controlledSession, h TaskHandler) (*Agent, *localcontrol.FileStore, chan error) {
	t.Helper()
	j, _ := openTestJournal(t)
	store, err := localcontrol.OpenFileStore(filepath.Join(journalTemp(t), "controls.json"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	r, _ := localcontrol.NewReducer(store)
	cfg := sessionConfig()
	cfg.ControlsEnabled = true
	cfg.StreamingEnabled = false
	if capability, ok := h.(interface{ SupportsManagedProjects() bool }); ok {
		cfg.ManagedProjectsEnabled = capability.SupportsManagedProjects()
	}
	cfg.AcceptedTimeout = 3 * time.Second
	cfg.RecvTimeout = 3 * time.Second
	a := &Agent{cfg: cfg, journal: j, controls: &controlRuntime{reducer: r, store: store}, handler: h}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.session(ctx, s) }()
	t.Cleanup(func() {
		cancel()
		_ = s.Close()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("controlled session cleanup")
		}
	})
	if nextFrame(t, s.fakeSession).GetHello() == nil {
		t.Fatal("hello")
	}
	s.input <- &gw.MasterFrame{Body: &gw.MasterFrame_Hello{Hello: &gw.MasterHello{ProtocolVersion: gatewayProtocolVersion, WorkerId: "worker-01", ConnectionId: "55555555-5555-4555-8555-555555555555"}}}
	return a, store, done
}
func endControlled(t *testing.T, done chan error) error {
	t.Helper()
	select {
	case err := <-done:
		done <- err
		return err
	case <-time.After(3 * time.Second):
		t.Fatal("control did not fail closed")
		return nil
	}
}

type reapedHandler struct {
	reaped chan struct{}
	calls  atomic.Int32
}

func (h *reapedHandler) Handle(ctx context.Context, m *v2.MasterTaskMessage, started func() error) (RunResult, error) {
	h.calls.Add(1)
	defer close(h.reaped)
	return JSONProcessHandler{}.Handle(ctx, m, started)
}
func controlledPythonOffer(t *testing.T) *v2.MasterTaskMessage {
	t.Helper()
	o := testOffer()
	root, _ := filepath.Abs("../..")
	python := resolveTestPython(root)
	updateTask(t, o, func(d map[string]any) {
		d["timeout_sec"] = 10
		d["entrypoint"] = map[string]any{"mode": "argv", "argv": []string{python, "-c", "import time;time.sleep(30)"}, "workdir": t.TempDir()}
	})
	return o
}

func TestExecutionControlCancelConfirmsOnlyAfterReapAndDurableFinal(t *testing.T) {
	o := controlledPythonOffer(t)
	h := &reapedHandler{reaped: make(chan struct{})}
	confirmed := make(chan *controlv1.ControlReceipt, 4)
	s := &controlledSession{fakeSession: newFakeSession()}
	s.bind = func(context.Context, *controlv1.BindRequest) (*controlv1.BindResponse, error) {
		return authorityResponse(o, time.Minute), nil
	}
	var store *localcontrol.FileStore
	s.confirm = func(ctx context.Context, r *controlv1.ControlReceipt) (*controlv1.ControlCommitted, error) {
		select {
		case <-h.reaped:
		default:
			t.Error("ControlAck before process reap")
		}
		row, ok, err := store.Get(ctx, r.ControlMessageId)
		if err != nil || !ok || row.State != "FINAL" || row.Ack.Status != localcontrol.StatusApplied {
			t.Error("ControlAck before durable FINAL")
		}
		confirmed <- proto.Clone(r).(*controlv1.ControlReceipt)
		return &controlv1.ControlCommitted{ControlMessageId: r.ControlMessageId, CommitId: "77777777-7777-4777-8777-777777777777"}, nil
	}
	_, store, _ = runControlledSession(t, s, h)
	s.input <- masterTask(o)
	s.input <- acceptReceipt(nextTask(t, s.fakeSession))
	if nextTask(t, s.fakeSession).GetTaskStarted() == nil {
		t.Fatal("Started")
	}
	cancelFrame := controlFrame(o, false)
	s.input <- masterTask(cancelFrame)
	var terminal *v2.WorkerTaskMessage
	for terminal == nil {
		m := nextTask(t, s.fakeSession)
		if m.GetTerminalReport() != nil {
			terminal = m
		}
	}
	if terminal.GetTerminalReport().Status != v2.TerminalStatus_CANCELLED {
		t.Fatal("durable cancel did not stop actual Python")
	}
	select {
	case r := <-confirmed:
		if r.Status != controlv1.ControlStatus_APPLIED || r.Kind != controlv1.ControlKind_CANCEL {
			t.Fatal("control receipt shape")
		}
	case <-time.After(time.Second):
		t.Fatal("control commit missing")
	}
	s.input <- masterTask(proto.Clone(cancelFrame).(*v2.MasterTaskMessage))
	select {
	case <-confirmed:
	case <-time.After(time.Second):
		t.Fatal("lost control receipt did not replay")
	}
	if h.calls.Load() != 1 {
		t.Fatal("duplicate cancel re-executed handler")
	}
}

func TestExecutionControlMissingAuthorityNeverExecutes(t *testing.T) {
	o := testOffer()
	var calls atomic.Int32
	s := &controlledSession{fakeSession: newFakeSession(), bind: func(context.Context, *controlv1.BindRequest) (*controlv1.BindResponse, error) {
		return nil, errors.New("private network detail")
	}}
	_, _, done := runControlledSession(t, s, HandlerFunc(func(context.Context, *v2.MasterTaskMessage, func() error) (RunResult, error) {
		calls.Add(1)
		return successResult(), nil
	}))
	s.input <- masterTask(o)
	s.input <- acceptReceipt(nextTask(t, s.fakeSession))
	if err := endControlled(t, done); err == nil || calls.Load() != 0 {
		t.Fatal("missing PG lease authority granted execution")
	}
}

func TestExecutionControlBindDoesNotBlockHeartbeat(t *testing.T) {
	o := testOffer()
	release := make(chan struct{})
	var calls atomic.Int32
	s := &controlledSession{fakeSession: newFakeSession(), bind: func(ctx context.Context, _ *controlv1.BindRequest) (*controlv1.BindResponse, error) {
		select {
		case <-release:
			return authorityResponse(o, time.Minute), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}}
	_, _, _ = runControlledSession(t, s, HandlerFunc(func(_ context.Context, _ *v2.MasterTaskMessage, start func() error) (RunResult, error) {
		calls.Add(1)
		if err := start(); err != nil {
			return RunResult{}, err
		}
		return successResult(), nil
	}))
	s.input <- masterTask(o)
	s.input <- acceptReceipt(nextTask(t, s.fakeSession))
	f := nextFrame(t, s.fakeSession)
	if f.GetHeartbeat() == nil || calls.Load() != 0 {
		t.Fatal("lease Bind blocked heartbeat or ran early")
	}
	s.input <- &gw.MasterFrame{Body: &gw.MasterFrame_HeartbeatAck{HeartbeatAck: &gw.HeartbeatAck{Seq: f.GetHeartbeat().Seq}}}
	close(release)
	if nextTask(t, s.fakeSession).GetTaskStarted() == nil {
		t.Fatal("bind never granted old assignment execution")
	}
}

func TestExecutionControlLeaseExpiresWithoutTerminal(t *testing.T) {
	o := controlledPythonOffer(t)
	h := &reapedHandler{reaped: make(chan struct{})}
	s := &controlledSession{fakeSession: newFakeSession(), bind: func(context.Context, *controlv1.BindRequest) (*controlv1.BindResponse, error) {
		return authorityResponse(o, 400*time.Millisecond), nil
	}}
	_, _, done := runControlledSession(t, s, h)
	s.input <- masterTask(o)
	s.input <- acceptReceipt(nextTask(t, s.fakeSession))
	if nextTask(t, s.fakeSession).GetTaskStarted() == nil {
		t.Fatal("Started")
	}
	if err := endControlled(t, done); err == nil {
		t.Fatal("expired lease ignored")
	}
	select {
	case <-h.reaped:
	default:
		t.Fatal("expired lease did not reap")
	}
	for len(s.output) > 0 {
		if m := (<-s.output).GetTask(); m != nil && m.GetTerminalReport() != nil {
			t.Fatal("lease expiry invented Worker LOST/terminal")
		}
	}
}

func TestExecutionControlRenewReadsAuthorityNotDeliverySeconds(t *testing.T) {
	o := testOffer()
	var binds atomic.Int32
	s := &controlledSession{fakeSession: newFakeSession(), bind: func(context.Context, *controlv1.BindRequest) (*controlv1.BindResponse, error) {
		ttl := time.Second
		if binds.Add(1) > 1 {
			ttl = 3 * time.Second
		}
		return authorityResponse(o, ttl), nil
	}}
	confirmed := make(chan *controlv1.ControlReceipt, 1)
	s.confirm = func(_ context.Context, r *controlv1.ControlReceipt) (*controlv1.ControlCommitted, error) {
		confirmed <- r
		return &controlv1.ControlCommitted{ControlMessageId: r.ControlMessageId, CommitId: "77777777-7777-4777-8777-777777777777"}, nil
	}
	a, _, _ := runControlledSession(t, s, HandlerFunc(func(ctx context.Context, _ *v2.MasterTaskMessage, start func() error) (RunResult, error) {
		if err := start(); err != nil {
			return RunResult{}, err
		}
		<-ctx.Done()
		return RunResult{}, ctx.Err()
	}))
	s.input <- masterTask(o)
	s.input <- acceptReceipt(nextTask(t, s.fakeSession))
	_ = nextTask(t, s.fakeSession)
	s.input <- masterTask(controlFrame(o, true)) // requests 3600s, but PG grants only 3s
	select {
	case r := <-confirmed:
		if r.Status != controlv1.ControlStatus_APPLIED || r.LeaseExpiresAt == nil || time.Until(r.LeaseExpiresAt.AsTime()) > 4*time.Second {
			t.Fatal("renewal fabricated deadline from delivery seconds")
		}
	case <-time.After(time.Second):
		t.Fatal("renewal confirmation missing")
	}
	g := a.attempts[o.Envelope.DispatchId].controller
	g.mu.Lock()
	left := time.Until(g.deadline)
	g.mu.Unlock()
	if left <= time.Second || left > 3*time.Second || binds.Load() != 2 {
		t.Fatal("actual PG deadline not applied")
	}
}

func TestExecutionControlWrongGenerationRejectedBeforeLedger(t *testing.T) {
	o := testOffer()
	s := &controlledSession{fakeSession: newFakeSession(), bind: func(context.Context, *controlv1.BindRequest) (*controlv1.BindResponse, error) {
		return authorityResponse(o, time.Minute), nil
	}}
	_, store, done := runControlledSession(t, s, HandlerFunc(func(ctx context.Context, _ *v2.MasterTaskMessage, start func() error) (RunResult, error) {
		if err := start(); err != nil {
			return RunResult{}, err
		}
		<-ctx.Done()
		return RunResult{}, ctx.Err()
	}))
	s.input <- masterTask(o)
	s.input <- acceptReceipt(nextTask(t, s.fakeSession))
	_ = nextTask(t, s.fakeSession)
	m := controlFrame(o, false)
	m.Envelope.FencingGeneration = proto.Uint64(2)
	s.input <- masterTask(m)
	if err := endControlled(t, done); err == nil {
		t.Fatal("wrong generation accepted")
	}
	if _, ok, err := store.Get(context.Background(), m.Envelope.MessageId); err != nil || ok {
		t.Fatal("unbound control reached durable effect ledger")
	}
}

func TestExecutionControlPendingCancelPreventsSpawn(t *testing.T) {
	o := testOffer()
	var calls atomic.Int32
	confirmed := make(chan struct{}, 1)
	s := &controlledSession{fakeSession: newFakeSession()}
	s.bind = func(context.Context, *controlv1.BindRequest) (*controlv1.BindResponse, error) {
		r := authorityResponse(o, time.Minute)
		r.PendingControls = []*v2.MasterTaskMessage{controlFrame(o, false)}
		return r, nil
	}
	s.confirm = func(_ context.Context, r *controlv1.ControlReceipt) (*controlv1.ControlCommitted, error) {
		if r.Status != controlv1.ControlStatus_APPLIED {
			t.Error("pre-spawn cancel not applied")
		}
		confirmed <- struct{}{}
		return &controlv1.ControlCommitted{ControlMessageId: r.ControlMessageId, CommitId: "77777777-7777-4777-8777-777777777777"}, nil
	}
	_, _, _ = runControlledSession(t, s, HandlerFunc(func(context.Context, *v2.MasterTaskMessage, func() error) (RunResult, error) {
		calls.Add(1)
		return successResult(), nil
	}))
	s.input <- masterTask(o)
	s.input <- acceptReceipt(nextTask(t, s.fakeSession))
	m := nextTask(t, s.fakeSession)
	if m.GetTerminalReport() == nil || m.GetTerminalReport().Status != v2.TerminalStatus_CANCELLED || m.GetTerminalReport().ExitCode != nil || calls.Load() != 0 {
		t.Fatal("pending durable cancel spawned task or fabricated exit code")
	}
	select {
	case <-confirmed:
	default:
		t.Fatal("pre-spawn cancellation terminal overtook control FINAL/confirmation")
	}
}

func TestManagedLongScriptCancelCreatesWorkspaceAndStops(t *testing.T) {
	script, err := os.ReadFile(filepath.Join("..", "..", "projects", "ui7-acceptance", "python_long_sleep.py"))
	if err != nil {
		script = []byte("import time\nprint('long-task-start', flush=True)\ntime.sleep(45)\nprint('long-task-finished', flush=True)\n")
	}
	prepare, o, _, runs, _ := managedFixtureWithScript(t, string(script))
	codeRoot, _ := filepath.Abs("../..")
	python := resolveTestPython(codeRoot)
	updateTask(t, o, func(d map[string]any) {
		d["timeout_sec"] = 30
		d["entrypoint"] = map[string]any{"mode": "argv", "argv": []string{python, "main.py"}, "workdir": "."}
	})
	h := JSONProcessHandler{Prepare: prepare, AllowedExecutables: []string{python}}
	s := &controlledSession{fakeSession: newFakeSession()}
	s.bind = func(context.Context, *controlv1.BindRequest) (*controlv1.BindResponse, error) {
		return authorityResponse(o, time.Minute), nil
	}
	confirmed := make(chan struct{}, 1)
	s.confirm = func(context.Context, *controlv1.ControlReceipt) (*controlv1.ControlCommitted, error) {
		confirmed <- struct{}{}
		return &controlv1.ControlCommitted{ControlMessageId: "66666666-6666-4666-8666-666666666666", CommitId: "77777777-7777-4777-8777-777777777777"}, nil
	}
	_, _, done := runControlledSession(t, s, h)
	s.input <- masterTask(o)
	accepted := false
	acceptDeadline := time.After(8 * time.Second)
	for !accepted {
		select {
		case <-acceptDeadline:
			t.Fatal("managed long script was not accepted")
		case err := <-done:
			t.Fatal(err)
		case f := <-s.output:
			if h := f.GetHeartbeat(); h != nil {
				s.input <- &gw.MasterFrame{Body: &gw.MasterFrame_HeartbeatAck{HeartbeatAck: &gw.HeartbeatAck{Seq: h.Seq}}}
				continue
			}
			if f.GetTask().GetTaskAccepted() == nil {
				t.Fatal("managed long script accept missing")
			}
			s.input <- acceptReceipt(f.GetTask())
			accepted = true
		}
	}
	started := false
	startDeadline := time.After(8 * time.Second)
	for !started {
		select {
		case <-startDeadline:
			t.Fatal("managed long script did not start")
		case f := <-s.output:
			if h := f.GetHeartbeat(); h != nil {
				s.input <- &gw.MasterFrame{Body: &gw.MasterFrame_HeartbeatAck{HeartbeatAck: &gw.HeartbeatAck{Seq: h.Seq}}}
				continue
			}
			if f.GetTask().GetTaskStarted() == nil {
				t.Fatalf("managed long script first task=%T", f.GetTask().GetBody())
			}
			started = true
		}
	}
	workspace := filepath.Join(runs, "attempt-"+o.Envelope.AttemptId)
	if info, err := os.Stat(workspace); err != nil || !info.IsDir() {
		t.Fatal("managed long script did not create attempt workspace")
	}
	s.input <- masterTask(controlFrame(o, false))
	var terminal *v2.WorkerTaskMessage
	deadline := time.After(8 * time.Second)
	for terminal == nil {
		select {
		case <-deadline:
			t.Fatal("managed long script cancel did not finish")
		default:
		}
		m := nextTask(t, s.fakeSession)
		if m.GetTerminalReport() != nil {
			terminal = m
		}
	}
	if terminal.GetTerminalReport().Status != v2.TerminalStatus_CANCELLED || terminal.GetTerminalReport().ExitCode != nil {
		t.Fatalf("managed cancel status=%v exit=%v", terminal.GetTerminalReport().Status, terminal.GetTerminalReport().ExitCode)
	}
	select {
	case <-confirmed:
	case <-time.After(time.Second):
		t.Fatal("managed cancel was not durably confirmed")
	}
}
