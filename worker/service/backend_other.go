//go:build !windows

package service

import (
	"context"
	"os"
	"syscall"
)

// detectBackendPlatform reports false on Linux: systemd supervises the process
// through signals and the unit file rather than an SCM handshake, so Run takes
// the foreground path and reuses the same cancellation and bounded wait.
func detectBackendPlatform() (bool, error) { return false, nil }

// runBackendPlatform is never reached on Linux because detection says false.
// Defining it keeps the boundary explicit: there is no SCM to talk to, so the
// package cannot install anything here.
func runBackendPlatform(_ context.Context, _ string, _ Handler) error {
	return ErrBackendUnsupported
}

// SignalRequests translates the signals a supervisor sends into lifecycle
// commands. The CLI owns signal capture, so this package installs no handlers of
// its own; the integration feeds the result to Handler.Serve.
//
//	SIGTERM -> STOP      (systemd stop / restart)
//	SIGINT  -> SHUTDOWN  (interactive Ctrl-C)
//	SIGHUP  -> nil       (reload is not implemented; the caller keeps running)
func SignalRequests(sig os.Signal) (Command, bool) {
	switch sig {
	case syscall.SIGTERM:
		return CommandStop, true
	case syscall.SIGINT:
		return CommandShutdown, true
	default:
		return CommandUnknown, false
	}
}
