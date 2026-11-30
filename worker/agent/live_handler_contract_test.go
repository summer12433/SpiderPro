package agent

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	v2 "crawler-platform/contracts/gen/agent/v2"
)

func liveHandlerPythonOffer(t *testing.T, timeout int) *v2.MasterTaskMessage {
	t.Helper()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	python := resolveTestPython(root)
	o := testOffer()
	updateTask(t, o, func(d map[string]any) {
		d["timeout_sec"] = timeout
		d["entrypoint"] = map[string]any{"mode": "argv", "argv": []string{python, "-c", "import sys,time;sys.stdout.write('head');sys.stdout.flush();time.sleep(30)"}, "workdir": t.TempDir()}
	})
	return o
}

func TestLiveHandlerSessionCancellationDoesNotMintTerminal(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var started, output bool
	r, err := (JSONProcessHandler{}).HandleStreaming(ctx, liveHandlerPythonOffer(t, 10), func() error {
		started = true
		return nil
	}, func(context.Context, v2.StreamKind, []byte) error {
		output = true
		cancel() // session loss, NOT an authenticated PG cancel intent
		return nil
	})
	if !started || !output || err == nil || err.Error() != "WORKER_AGENT_EXECUTION_INTERRUPTED" || r.Status != v2.TerminalStatus_TERMINAL_UNSPECIFIED || r.ExitCode != nil {
		t.Fatalf("session loss invented a task terminal: err=%v status=%v started=%t output=%t", err, r.Status, started, output)
	}
}

func TestLiveHandlerTaskTimeoutRemainsTerminal(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	r, err := (JSONProcessHandler{}).HandleStreaming(ctx, liveHandlerPythonOffer(t, 1), func() error { return nil }, func(context.Context, v2.StreamKind, []byte) error { return nil })
	if err != nil || ctx.Err() != nil || r.Status != v2.TerminalStatus_TIMED_OUT || r.Failure != v2.FailureKind_DEADLINE_EXCEEDED || r.ExitCode != nil {
		t.Fatalf("task deadline confused with session loss: err=%v status=%v", err, r.Status)
	}
}
