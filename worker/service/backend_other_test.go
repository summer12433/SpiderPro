//go:build !windows

package service

import (
	"context"
	"errors"
	"syscall"
	"testing"
)

// On Linux the lifecycle is signal-driven. These assertions pin the only two
// signals a supervisor may use to stop the Worker, and prove nothing else is
// treated as a stop request.
func TestSignalRequestsOnlyStopAndShutdown(t *testing.T) {
	t.Parallel()
	cases := []struct {
		sig  syscall.Signal
		want Command
		ok   bool
	}{
		{syscall.SIGTERM, CommandStop, true},
		{syscall.SIGINT, CommandShutdown, true},
		{syscall.SIGHUP, CommandUnknown, false},
		{syscall.SIGQUIT, CommandUnknown, false},
		{syscall.SIGUSR1, CommandUnknown, false},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.sig.String(), func(t *testing.T) {
			got, ok := SignalRequests(tc.sig)
			if got != tc.want || ok != tc.ok {
				t.Fatalf("SignalRequests(%v) = %s,%v want %s,%v", tc.sig, got, ok, tc.want, tc.ok)
			}
		})
	}
}

// The Linux path must never claim an SCM is available: the backend hooks stay
// inert so nothing can register a service.
func TestLinuxBackendIsInert(t *testing.T) {
	t.Parallel()
	launched, err := detectBackendPlatform()
	if err != nil || launched {
		t.Fatalf("detect = %v, %v; Linux must report a plain process", launched, err)
	}
	err = runBackendPlatform(nil, "svc", nil)
	if !errors.Is(err, ErrBackendUnsupported) {
		t.Fatalf("runBackendPlatform = %v, want %v", err, ErrBackendUnsupported)
	}
}

// The non-SCM path never needs a registration: a plain run with no service name
// still settles the runner and reports nothing about a service.
func TestRunOnLinuxNeverNeedsRegistration(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := Run(ctx, Options{Name: "x"}, func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() })
	if err != nil {
		t.Fatalf("canceled plain run = %v, want a clean stop", err)
	}
}
