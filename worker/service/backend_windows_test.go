//go:build windows

package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"golang.org/x/sys/windows/svc"
)

// These tests exercise only the pure mapping helpers and the guards in
// runBackendPlatform. Nothing here calls svc.Run or any SCM entry point, so no
// service is queried, registered, started, stopped, or removed.

func TestStateMappingMatchesSCM(t *testing.T) {
	t.Parallel()
	cases := map[State]svc.State{
		StateStartPending: svc.StartPending,
		StateRunning:      svc.Running,
		StateStopPending:  svc.StopPending,
		StateStopped:      svc.Stopped,
		State("BOGUS"):    svc.Stopped,
	}
	for got, want := range cases {
		if mapped := toState(got); mapped != want {
			t.Errorf("toState(%s) = %v want %v", got, mapped, want)
		}
	}
	// The four reported SCM states are exactly the contract.
	seen := map[svc.State]bool{}
	for _, s := range []State{StateStartPending, StateRunning, StateStopPending, StateStopped} {
		seen[toState(s)] = true
	}
	if len(seen) != 4 {
		t.Fatalf("state mapping collapsed: %v", seen)
	}
}

func TestAcceptMappingOnlyStopAndShutdown(t *testing.T) {
	t.Parallel()
	if got := toAccept(AcceptStop | AcceptShutdown); got != svc.AcceptStop|svc.AcceptShutdown {
		t.Fatalf("toAccept = %v", got)
	}
	if got := toAccept(0); got != 0 {
		t.Fatalf("empty accepts = %v", got)
	}
	// Pause/continue/session change are deliberately never advertised.
	forbidden := svc.AcceptPauseAndContinue | svc.AcceptSessionChange | svc.AcceptPowerEvent
	if toAccept(AcceptStop|AcceptShutdown)&forbidden != 0 {
		t.Fatal("advertised an accept the Worker cannot honour")
	}
}

func TestCommandMappingCoversShutdownVariants(t *testing.T) {
	t.Parallel()
	cases := []struct {
		cmd  svc.Cmd
		want Command
	}{
		{svc.Stop, CommandStop},
		{svc.Shutdown, CommandShutdown},
		{svc.PreShutdown, CommandShutdown},
		{svc.Interrogate, CommandInterrogate},
		{svc.Pause, CommandUnknown},
		{svc.Continue, CommandUnknown},
		{svc.ParamChange, CommandUnknown},
		{svc.SessionChange, CommandUnknown},
		{svc.PowerEvent, CommandUnknown},
		{svc.NetBindAdd, CommandUnknown},
		{svc.Cmd(0xffff), CommandUnknown},
	}
	for _, tc := range cases {
		if got := toCommand(svc.ChangeRequest{Cmd: tc.cmd}); got != tc.want {
			t.Errorf("toCommand(%v) = %s want %s", tc.cmd, got, tc.want)
		}
	}
}

func TestFromStatusClampsWaitHint(t *testing.T) {
	t.Parallel()
	if got := fromStatus(Status{State: StateRunning, WaitHint: -time.Second}).WaitHint; got != 0 {
		t.Fatalf("negative wait hint = %d", got)
	}
	huge := time.Duration(maxWaitHintMillis)*time.Millisecond + time.Minute
	if got := fromStatus(Status{State: StateStopPending, WaitHint: huge}).WaitHint; got != uint32(maxWaitHintMillis) {
		t.Fatalf("wait hint not clamped: %d", got)
	}
	st := fromStatus(Status{State: StateStopPending, CheckPoint: 7, WaitHint: 1500 * time.Millisecond})
	if st.CheckPoint != 7 || st.WaitHint != 1500 || st.State != svc.StopPending {
		t.Fatalf("status render = %+v", st)
	}
}

func TestRunBackendPlatformGuardsBeforeSCM(t *testing.T) {
	t.Parallel()
	c := newController(testOptions("svc"), func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() })
	if err := runBackendPlatform(nil, "svc", c); !errors.Is(err, ErrContextRequired) {
		t.Fatalf("nil ctx = %v", err)
	}
	if err := runBackendPlatform(context.Background(), "svc", nil); !errors.Is(err, ErrRunnerRequired) {
		t.Fatalf("nil handler = %v", err)
	}
	if err := runBackendPlatform(context.Background(), "-bad name", c); err == nil {
		t.Fatal("invalid service name accepted")
	}
}

func TestDetectBackendPlatformIsCallOnly(t *testing.T) {
	t.Parallel()
	// A normal test process is not an SCM service. The call must return false
	// with no error, and it must not create or modify anything.
	launched, err := detectBackendPlatform()
	if err != nil {
		t.Fatalf("detect error = %v", err)
	}
	if launched {
		t.Fatal("test process claims to be an SCM service")
	}
}
