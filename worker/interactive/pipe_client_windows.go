//go:build windows

package interactive

import (
	"context"
	"errors"
	"fmt"
	"time"

	"golang.org/x/sys/windows"
)

// dialFuncFor returns the Windows connector: it opens the local named pipe,
// then proves the server process on the far end is the trusted Runner before
// any protocol byte is sent. The proof is the anti-squatting anchor -- kernel
// GetNamedPipeServerProcessId -> live token SID must equal ExpectedRunnerSID,
// and that process must sit in an active or disconnected session.
func dialFuncFor(cfg ClientConfig) func(context.Context) (transportConn, uint32, error) {
	return func(ctx context.Context) (transportConn, uint32, error) {
		return dialRunnerPipe(ctx, cfg.PipeName, cfg.ExpectedRunnerSID)
	}
}

// dialRunnerPipe opens the pipe with bounded, cancellable waits, then verifies
// the server identity. It returns the transport plus the kernel server PID so
// dispatch can cross-check the PID the Runner self-reports in READY.
func dialRunnerPipe(ctx context.Context, pipeName, expectedSID string) (transportConn, uint32, error) {
	if err := validatePipeName(pipeName); err != nil {
		return nil, 0, err
	}
	utf, err := windows.UTF16PtrFromString(pipeName)
	if err != nil {
		return nil, 0, err
	}

	handle, err := openPipeWithRetry(ctx, utf)
	if err != nil {
		return nil, 0, err
	}
	// From here the handle is ours; every failure path must close it.

	var serverPID uint32
	if err := windows.GetNamedPipeServerProcessId(handle, &serverPID); err != nil {
		_ = windows.CloseHandle(handle)
		// A remote or non-pipe endpoint cannot report a local server PID.
		return nil, 0, ErrRemoteClient
	}
	sid, err := processTokenSID(serverPID)
	if err != nil {
		_ = windows.CloseHandle(handle)
		return nil, 0, err
	}
	if !equalSIDStrings(sid, expectedSID) {
		_ = windows.CloseHandle(handle)
		// The name was won by some other process: refuse before sending argv.
		return nil, 0, ErrCallerDenied
	}
	sessionID, err := processSessionID(serverPID)
	if err != nil {
		_ = windows.CloseHandle(handle)
		return nil, 0, err
	}
	if err := verifyRunnerSession(sessionID); err != nil {
		_ = windows.CloseHandle(handle)
		return nil, 0, err
	}

	conn, err := newPipeConn(handle, serverPID)
	if err != nil {
		_ = windows.CloseHandle(handle)
		return nil, 0, err
	}
	return conn, serverPID, nil
}

// openPipeWithRetry opens the pipe, treating PIPE_BUSY / FILE_NOT_FOUND as
// "the server instance is not connected yet". The Runner owns the persistent
// instance and is started before the Worker dials, so a short sleep-retry
// bounded only by ctx is sufficient; there is no hostile retry storm here and
// no WaitNamedPipe syscall is needed.
func openPipeWithRetry(ctx context.Context, utf *uint16) (windows.Handle, error) {
	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		handle, err := windows.CreateFile(utf,
			windows.GENERIC_READ|windows.GENERIC_WRITE,
			0, nil, windows.OPEN_EXISTING, windows.FILE_FLAG_OVERLAPPED, 0)
		switch {
		case err == nil:
			return handle, nil
		case errors.Is(err, windows.ERROR_PIPE_BUSY), errors.Is(err, windows.ERROR_FILE_NOT_FOUND):
			// No connected instance yet: sleep a short slice, re-check ctx.
			if err := sleepCtx(ctx, 10*time.Millisecond); err != nil {
				return 0, err
			}
		default:
			return 0, fmt.Errorf("RUNNER_PIPE_OPEN_FAILED: %w", err)
		}
	}
}

// sleepCtx waits d or until ctx is done, returning ctx's error when canceled.
func sleepCtx(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// verifyRunnerSession requires the server to live in a session WTS reports as
// Active or Disconnected. Locked/LogOff/Session-0 endpoints are refused so the
// Worker never hands interactive argv to a non-desktop Runner.
func verifyRunnerSession(sessionID uint32) error {
	sessions, err := enumerateSessions()
	if err != nil {
		return err
	}
	for _, s := range sessions {
		if s.SessionID != sessionID {
			continue
		}
		if s.State == SessionActive || s.State == SessionDisconnected {
			return nil
		}
		return ErrCallerDenied
	}
	return ErrNoSessionAvailable
}
