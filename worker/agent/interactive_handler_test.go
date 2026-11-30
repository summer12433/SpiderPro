package agent

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	v2 "crawler-platform/contracts/gen/agent/v2"
	workerexec "crawler-platform/contracts/worker/exec"
)

type interactiveExecFunc func(context.Context, workerexec.Request) (workerexec.Result, error)

func (f interactiveExecFunc) Run(c context.Context, r workerexec.Request) (workerexec.Result, error) {
	return f(c, r)
}
func headedOffer(t *testing.T) *v2.MasterTaskMessage {
	t.Helper()
	o := testOffer()
	updateTask(t, o, func(d map[string]any) {
		d["browser"] = map[string]any{"required": true, "mode": "headful", "session": "interactive"}
		d["worker_selector"] = map[string]any{"interactive": true}
	})
	return o
}
func selectorInteractiveOffer(t *testing.T) *v2.MasterTaskMessage {
	t.Helper()
	o := testOffer()
	updateTask(t, o, func(d map[string]any) {
		d["worker_selector"] = map[string]any{"interactive": true}
	})
	return o
}

func TestExplicitInteractiveSelectorRequiresWindowsAndRunner(t *testing.T) {
	for _, managed := range []bool{false, true} {
		for _, interactive := range []bool{false, true} {
			o := selectorInteractiveOffer(t)
			if managed {
				updateTask(t, o, func(d map[string]any) { d["entrypoint"].(map[string]any)["workdir"] = "." })
			}
			task, err := parseTaskWithCapabilities(o, interactive, managed)
			want := runtime.GOOS == "windows" && interactive
			if (err == nil) != want || task.headed != want {
				t.Fatalf("managed=%v interactive=%v: err=%v headed=%v", managed, interactive, err, task.headed)
			}
		}
	}
	// A configured Runner must not capture ordinary background argv tasks.
	task, err := parseTaskWithCapabilities(testOffer(), true, false)
	if err != nil || task.headed {
		t.Fatalf("ordinary task changed route: err=%v headed=%v", err, task.headed)
	}
}

func TestExplicitInteractiveSelectorDoesNotBypassUnsupportedFields(t *testing.T) {
	for name, change := range map[string]func(map[string]any){
		"runtime-profile": func(d map[string]any) { d["runtime_profile"] = "unresolved-runtime" },
		"browser-profile": func(d map[string]any) { d["browser_profile"] = "unresolved-browser" },
		"metrics":         func(d map[string]any) { d["metrics"] = map[string]any{"enabled": true} },
		"null-browser":    func(d map[string]any) { d["browser"] = nil },
		"empty-browser":   func(d map[string]any) { d["browser"] = map[string]any{} },
		"headless-browser": func(d map[string]any) {
			d["browser"] = map[string]any{"required": true, "mode": "headless", "session": "interactive"}
		},
		"unknown-browser-field": func(d map[string]any) {
			d["browser"] = map[string]any{"required": true, "mode": "headful", "session": "interactive", "credential": "unsupported"}
		},
		"browser-selector": func(d map[string]any) { d["worker_selector"].(map[string]any)["browser"] = "unresolved" },
		"labels":           func(d map[string]any) { d["worker_selector"].(map[string]any)["labels"] = []string{"unresolved"} },
	} {
		t.Run(name, func(t *testing.T) {
			o := selectorInteractiveOffer(t)
			updateTask(t, o, change)
			if _, err := parseTaskWithCapabilities(o, true, true); err == nil {
				t.Fatal("interactive selector bypassed unsupported fields")
			}
		})
	}
}

func TestSelectorInteractiveHandlerUsesRunnerHooksAndRequest(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("Interactive Runner requires Windows")
	}
	o := selectorInteractiveOffer(t)
	dir := t.TempDir()
	updateTask(t, o, func(d map[string]any) {
		d["entrypoint"] = map[string]any{"mode": "argv", "argv": []string{os.Args[0], "explicit-arg"}, "workdir": dir}
		d["env"] = map[string]string{"CRAWLER_EXPLICIT_INTERACTIVE_TEST": "trusted-template"}
	})
	calls, starts, outputs := 0, 0, 0
	h := JSONProcessHandler{AllowedExecutables: []string{os.Args[0]}, Interactive: interactiveExecFunc(func(ctx context.Context, req workerexec.Request) (workerexec.Result, error) {
		calls++
		if len(req.Argv) != 2 || req.Argv[0] != os.Args[0] || req.Argv[1] != "explicit-arg" || req.Dir != dir || req.Timeout != 2*time.Second || req.MaxOutputBytes != int64(maxLiveStreamBytes) {
			t.Fatal("Runner request changed argv/workdir/limits")
		}
		if !strings.Contains(strings.Join(req.Env, "\n"), "CRAWLER_EXPLICIT_INTERACTIVE_TEST=trusted-template") {
			t.Fatal("trusted task env missing from Runner request")
		}
		if req.OnStarted == nil || req.OnOutput == nil {
			t.Fatal("Runner hooks missing")
		}
		if err := req.OnStarted(123); err != nil {
			return workerexec.Result{}, err
		}
		for _, stream := range []workerexec.OutputStream{workerexec.OutputStdout, workerexec.OutputStderr} {
			if err := req.OnOutput(ctx, stream, []byte("runner-bytes")); err != nil {
				return workerexec.Result{}, err
			}
		}
		return workerexec.Result{Outcome: workerexec.OutcomeExited, ExitCodeValid: true, ExitCode: 0}, nil
	})}
	r, err := h.HandleStreaming(context.Background(), o, func() error { starts++; return nil }, func(_ context.Context, kind v2.StreamKind, data []byte) error {
		want := v2.StreamKind_STDOUT
		if outputs == 1 {
			want = v2.StreamKind_STDERR
		}
		if kind != want || string(data) != "runner-bytes" {
			t.Fatal("Runner output bytes/order changed")
		}
		outputs++
		return nil
	})
	if err != nil || r.Status != v2.TerminalStatus_SUCCEEDED || calls != 1 || starts != 1 || outputs != 2 {
		t.Fatalf("Runner lifecycle: err=%v status=%v calls=%d starts=%d outputs=%d", err, r.Status, calls, starts, outputs)
	}
}

func TestSelectorInteractiveNoRunnerOrNoSessionNeverStarts(t *testing.T) {
	var typedNil *nilInteractiveExecutor
	for _, h := range []JSONProcessHandler{{}, {Interactive: typedNil}} {
		starts := 0
		if _, err := h.Handle(context.Background(), selectorInteractiveOffer(t), func() error { starts++; return nil }); err == nil || starts != 0 {
			t.Fatal("missing Runner fell back to service-session execution")
		}
	}
	if runtime.GOOS != "windows" {
		return
	}
	calls, starts := 0, 0
	h := JSONProcessHandler{Interactive: interactiveExecFunc(func(context.Context, workerexec.Request) (workerexec.Result, error) {
		calls++
		return workerexec.Result{}, errors.New("RUNNER_NO_SESSION")
	})}
	r, err := h.Handle(context.Background(), selectorInteractiveOffer(t), func() error { starts++; return nil })
	if err != nil || r.Status != v2.TerminalStatus_FAILED || r.Failure != v2.FailureKind_RUNTIME_UNAVAILABLE || r.ExitCode != nil || starts != 0 || calls != 1 {
		t.Fatalf("no Session outcome: err=%v result=%+v calls=%d starts=%d", err, r, calls, starts)
	}
	// The runtime allowlist remains authoritative before calling the Runner.
	h.AllowedExecutables = []string{filepath.Join(t.TempDir(), "not-allowed.exe")}
	r, err = h.Handle(context.Background(), selectorInteractiveOffer(t), func() error { starts++; return nil })
	if err != nil || r.Status != v2.TerminalStatus_FAILED || r.Failure != v2.FailureKind_RUNTIME_UNAVAILABLE || r.ExitCode != nil || calls != 1 || starts != 0 {
		t.Fatal("interactive task bypassed executable allowlist")
	}
}

type nilInteractiveExecutor struct{}

func (*nilInteractiveExecutor) Run(context.Context, workerexec.Request) (workerexec.Result, error) {
	panic("typed nil executor must not be invoked")
}

func TestSelectorInteractiveCallbackFailuresRemainIncomplete(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("Interactive Runner requires Windows")
	}
	for _, failure := range []error{workerexec.ErrStartedCallback, workerexec.ErrOutputCallback, workerexec.ErrOutputLimit, workerexec.ErrContainment} {
		h := JSONProcessHandler{Interactive: interactiveExecFunc(func(context.Context, workerexec.Request) (workerexec.Result, error) {
			return workerexec.Result{}, failure
		})}
		if _, err := h.Handle(context.Background(), selectorInteractiveOffer(t), func() error { return nil }); err == nil || err.Error() != "WORKER_AGENT_EXECUTION_INCOMPLETE" {
			t.Fatalf("Runner failure %v incorrectly minted terminal: %v", failure, err)
		}
	}
}

func TestOrdinaryTaskDoesNotUseConfiguredRunner(t *testing.T) {
	o := testOffer()
	updateTask(t, o, func(d map[string]any) {
		d["entrypoint"] = map[string]any{"mode": "argv", "argv": []string{os.Args[0], "-test.run=^TestJSONHandlerOwnedHelper$"}, "workdir": t.TempDir()}
		d["env"] = map[string]string{"CRAWLER_AGENT_HANDLER_HELPER": "1"}
	})
	h := JSONProcessHandler{Interactive: interactiveExecFunc(func(context.Context, workerexec.Request) (workerexec.Result, error) {
		t.Fatal("ordinary task was misrouted to Interactive Runner")
		return workerexec.Result{}, nil
	})}
	starts := 0
	r, err := h.Handle(context.Background(), o, func() error { starts++; return nil })
	if err != nil || r.Status != v2.TerminalStatus_SUCCEEDED || starts != 1 || string(r.Stdout) != "handler-out" || string(r.Stderr) != "handler-err" {
		t.Fatalf("ordinary route changed: err=%v status=%v starts=%d", err, r.Status, starts)
	}
}
func TestInteractiveHandlerDoesNotFallBackToServiceSession(t *testing.T) {
	o := headedOffer(t)
	called := false
	if _, err := (JSONProcessHandler{}).Handle(context.Background(), o, func() error { called = true; return nil }); err == nil || called {
		t.Fatal("headful task silently executed in service session")
	}
	if runtime.GOOS != "windows" {
		return
	}
	h := JSONProcessHandler{Interactive: interactiveExecFunc(func(context.Context, workerexec.Request) (workerexec.Result, error) {
		return workerexec.Result{}, errors.New("RUNNER_NO_SESSION")
	})}
	if _, err := h.Handle(context.Background(), o, func() error { called = true; return nil }); err != nil || called {
		t.Fatal("no-session task spawned or lacked explicit failed outcome")
	}
}

func TestInteractiveSessionLossWithNoFinishedResultCannotMintFailedTerminal(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("headed tasks are Windows only")
	}
	ctx, cancel := context.WithCancel(context.Background())
	h := JSONProcessHandler{Interactive: interactiveExecFunc(func(context.Context, workerexec.Request) (workerexec.Result, error) {
		cancel()
		return workerexec.Result{Pid: 123}, errors.New("RUNNER_DELIVERY_FAILED")
	})}
	r, err := h.Handle(ctx, headedOffer(t), func() error { return nil })
	if err == nil || err.Error() != "WORKER_AGENT_EXECUTION_INTERRUPTED" || r.Status != v2.TerminalStatus_TERMINAL_UNSPECIFIED {
		t.Fatalf("lost final result minted terminal: err=%v status=%v", err, r.Status)
	}
}

func TestInteractiveLostFinalWithLiveContextDoesNotMintFailed(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("headed tasks are Windows only")
	}
	starts := 0
	h := JSONProcessHandler{Interactive: interactiveExecFunc(func(ctx context.Context, req workerexec.Request) (workerexec.Result, error) {
		if err := req.OnStarted(123); err != nil {
			return workerexec.Result{Pid: 123}, err
		}
		return workerexec.Result{Pid: 123}, errors.New("RUNNER_OUTPUT_DELIVERY_FAILED")
	})}
	r, err := h.Handle(context.Background(), headedOffer(t), func() error { starts++; return nil })
	if starts != 1 || err == nil || err.Error() != "WORKER_AGENT_EXECUTION_INTERRUPTED" || r.Status != v2.TerminalStatus_TERMINAL_UNSPECIFIED {
		t.Fatalf("lost final fabricated failed task: starts=%d result=%v err=%v", starts, r, err)
	}
}
func TestInteractiveHandlerUsesExplicitRunnerWithStartedAndOutput(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("headed tasks are Windows only")
	}
	o := headedOffer(t)
	started, outputs, calls := 0, 0, 0
	h := JSONProcessHandler{Interactive: interactiveExecFunc(func(ctx context.Context, r workerexec.Request) (workerexec.Result, error) {
		calls++
		if r.OnStarted == nil || r.OnOutput == nil {
			t.Fatal("Runner hooks missing")
		}
		if err := r.OnStarted(123); err != nil {
			return workerexec.Result{}, err
		}
		if err := r.OnOutput(ctx, workerexec.OutputStdout, []byte("headful-raw")); err != nil {
			return workerexec.Result{}, err
		}
		return workerexec.Result{Outcome: workerexec.OutcomeExited, ExitCodeValid: true, ExitCode: 0}, nil
	})}
	r, err := h.HandleStreaming(context.Background(), o, func() error { started++; return nil }, func(_ context.Context, k v2.StreamKind, p []byte) error {
		if k != v2.StreamKind_STDOUT || string(p) != "headful-raw" {
			t.Fatal("Runner stream changed")
		}
		outputs++
		return nil
	})
	if err != nil || r.Status != v2.TerminalStatus_SUCCEEDED || started != 1 || outputs != 1 || calls != 1 {
		t.Fatal("explicit Runner lifecycle disconnected")
	}
}
func TestInteractiveCapabilityRejectsUnknownBrowserFields(t *testing.T) {
	o := headedOffer(t)
	updateTask(t, o, func(d map[string]any) { d["browser"].(map[string]any)["session_password"] = "must-not-be-supported" })
	if _, err := parseTaskWithCapabilities(o, true, false); err == nil {
		t.Fatal("browser/session credential extension silently accepted")
	}
}
