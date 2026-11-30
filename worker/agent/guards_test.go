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
	gw "crawler-platform/contracts/gen/gateway/v1"
	"google.golang.org/protobuf/proto"
)

func TestOfferConflictDoesNotExecuteAgain(t *testing.T) {
	var calls atomic.Int32
	_, s, _, done := startSession(t, HandlerFunc(func(_ context.Context, _ *v2.MasterTaskMessage, started func() error) (RunResult, error) {
		calls.Add(1)
		if err := started(); err != nil {
			return RunResult{}, err
		}
		return successResult(), nil
	}))
	o := testOffer()
	s.input <- masterTask(o)
	s.input <- acceptReceipt(nextTask(t, s))
	for i := 0; i < 4; i++ {
		_ = nextTask(t, s)
	}
	updateTask(t, o, func(d map[string]any) { d["timeout_sec"] = 3 })
	s.input <- masterTask(o)
	select {
	case err := <-done:
		if err == nil || err.Error() != "WORKER_AGENT_OFFER_CONFLICT" {
			t.Fatalf("err=%v", err)
		}
		done <- err
	case <-time.After(time.Second):
		t.Fatal("conflict hung")
	}
	if calls.Load() != 1 {
		t.Fatal("conflicting offer executed")
	}
}

func TestMissingRuntimeReportsFailedWithoutTaskStarted(t *testing.T) {
	_, s, _, _ := startSession(t, JSONProcessHandler{})
	o := testOffer()
	updateTask(t, o, func(d map[string]any) {
		e := d["entrypoint"].(map[string]any)
		e["argv"] = []string{osMissingExecutable(t)}
	})
	s.input <- masterTask(o)
	s.input <- acceptReceipt(nextTask(t, s))
	m := nextTask(t, s)
	r := m.GetTerminalReport()
	if r == nil || r.Status != v2.TerminalStatus_FAILED || r.ExitCode != nil || r.Failure != v2.FailureKind_RUNTIME_UNAVAILABLE {
		t.Fatal("spawn failure fabricated Started or success")
	}
}
func osMissingExecutable(t *testing.T) string { return t.TempDir() + "/missing-executable" }

func TestManagedRuntimeDirAllowsIsolatedVenvAndNodeOnly(t *testing.T) {
	root := t.TempDir()
	venvBin := filepath.Join(root, "spider-venv", "bin")
	if err := os.MkdirAll(venvBin, 0o700); err != nil {
		t.Fatal(err)
	}
	pyPath := filepath.Join(venvBin, "python3")
	if err := os.WriteFile(pyPath, []byte("stub"), 0o700); err != nil {
		t.Fatal(err)
	}
	nodePath := filepath.Join(venvBin, "node")
	if err := os.WriteFile(nodePath, []byte("stub"), 0o700); err != nil {
		t.Fatal(err)
	}
	untrusted := filepath.Join(venvBin, "bash")
	if err := os.WriteFile(untrusted, []byte("stub"), 0o700); err != nil {
		t.Fatal(err)
	}
	if !isTrustedManagedInterpreter(root, pyPath) || !isTrustedManagedInterpreter(root, nodePath) {
		t.Fatal("expected python3 and node inside ManagedRuntimeDir to be trusted")
	}
	if isTrustedManagedInterpreter(root, untrusted) {
		t.Fatal("unexpected binary trusted inside ManagedRuntimeDir")
	}
	if isTrustedManagedInterpreter(root, filepath.Join(root, "..", "python3")) {
		t.Fatal("path traversal outside ManagedRuntimeDir must be rejected")
	}
}

type blockedSession struct{ *fakeSession }

func (s blockedSession) Send(*gw.WorkerFrame) error { <-s.closed; return errors.New("closed") }
func TestBlockedSendIsBoundedAndClosesTransport(t *testing.T) {
	s := blockedSession{newFakeSession()}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w := newSender(ctx, s, 25*time.Millisecond)
	err := w.send(&gw.WorkerFrame{Body: &gw.WorkerFrame_Hello{Hello: &gw.WorkerHello{}}})
	if err == nil || err.Error() != "WORKER_AGENT_SEND_TIMEOUT" {
		t.Fatalf("err=%v", err)
	}
	select {
	case <-w.done:
	case <-time.After(time.Second):
		t.Fatal("blocked writer leaked")
	}
}
func TestHeartbeatContinuesWhileHandlerRunsAndAckIsChecked(t *testing.T) {
	_, s, _, done := startSession(t, HandlerFunc(func(ctx context.Context, _ *v2.MasterTaskMessage, started func() error) (RunResult, error) {
		if err := started(); err != nil {
			return RunResult{}, err
		}
		<-ctx.Done()
		return RunResult{}, ctx.Err()
	}))
	s.input <- masterTask(testOffer())
	s.input <- acceptReceipt(nextTask(t, s))
	if nextTask(t, s).GetTaskStarted() == nil {
		t.Fatal("Started missing")
	}
	f := nextFrame(t, s)
	if f.GetHeartbeat() == nil {
		t.Fatal("running handler blocked heartbeats")
	}
	s.input <- &gw.MasterFrame{Body: &gw.MasterFrame_HeartbeatAck{HeartbeatAck: &gw.HeartbeatAck{Seq: proto.Uint64(99)}}}
	select {
	case err := <-done:
		if err == nil || err.Error() != "WORKER_AGENT_HEARTBEAT_ACK_INVALID" {
			t.Fatalf("err=%v", err)
		}
		done <- err
	case <-time.After(time.Second):
		t.Fatal("bad heartbeat ACK not rejected")
	}
}
func TestTerminalCommitNeverTrimsLogRecords(t *testing.T) {
	a, s, _, _ := startSession(t, HandlerFunc(func(ctx context.Context, _ *v2.MasterTaskMessage, started func() error) (RunResult, error) {
		if err := started(); err != nil {
			return RunResult{}, err
		}
		return successResult(), nil
	}))
	o := testOffer()
	s.input <- masterTask(o)
	s.input <- acceptReceipt(nextTask(t, s))
	for i := 0; i < 3; i++ {
		_ = nextTask(t, s)
	}
	terminal := nextTask(t, s)
	e := proto.Clone(o.Envelope).(*v2.TaskEnvelope)
	e.MessageId, _ = newMessageID()
	s.input <- masterTask(&v2.MasterTaskMessage{Envelope: e, Body: &v2.MasterTaskMessage_TerminalCommitted{TerminalCommitted: &v2.TerminalCommitted{ReportMessageId: terminal.Envelope.MessageId, Status: terminal.GetTerminalReport().Status}}})
	// Request a replay through the event loop as a barrier. It must still
	// return both log frames after the terminal receipt.
	s.input <- masterTask(o)
	_ = nextTask(t, s)
	if nextTask(t, s).GetDataBatch() == nil || nextTask(t, s).GetDataBatch() == nil {
		t.Fatal("terminal ACK trimmed log data")
	}
	_ = nextTask(t, s)
	_ = a // Ledger is deliberately memory-only, not a durable spool.
}
