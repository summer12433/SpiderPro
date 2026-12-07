//go:build windows

package interactive

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"golang.org/x/sys/windows"
)

// Low-level pipe create/connect flags not all exported by x/sys are pinned to
// the exact kernel values here.
const (
	pipeBaseOpenMode               = uint32(windows.PIPE_ACCESS_DUPLEX) | 0x40000000
	pipeOpenMode                   = pipeBaseOpenMode | pipeFirstPipeInstance
	pipeMode                       = pipeTypeByte | pipeReadModeByte | pipeRejectRemoteClients
	pipeRejectRemoteClients        = uint32(0x00000008)
	pipeFirstPipeInstance          = uint32(0x00080000)
	pipeTypeByte                   = uint32(0)
	pipeReadModeByte               = uint32(0)
	processQueryLimitedInformation = uint32(0x1000)
	tokenQueryAccessConst          = uint32(0x0008)
	idlePipeWriteTimeout           = 30 * time.Second
)

// idlePipeReadTimeout bounds the initial handshake read before KindRequest is
// accepted; Runner.serve clears readTimeout once execution begins so quiet
// headed tasks are not killed after 60s of silence. Var for unit tests.
var idlePipeReadTimeout = time.Minute

// errOperationAborted is ERROR_OPERATION_ABORTED: a connect or overlapped I/O
// canceled through CancelIoEx, treated as context cancellation.
var errOperationAborted = windows.Errno(995)

type pipeSlot struct {
	handle    windows.Handle
	connectEv windows.Handle
}

// pipeServer is the Windows named-pipe listener for the Runner. It owns a
// fixed pool of persistent pipe instances (slot 0 created with
// FILE_FLAG_FIRST_PIPE_INSTANCE) so the name is never absent between
// connections and a hostile local process cannot squat it. Every accepted
// caller is verified from the kernel-reported client PID -> live process token
// SID, never from an impersonated token or any environment-derived identity.
type pipeServer struct {
	cfg       RunnerConfig
	slots     []*pipeSlot
	freeSlots chan *pipeSlot
	runnerSID string

	mu     sync.Mutex
	closed bool
}

// newPipeServer builds the DACL and creates the persistent instance pool
// (1..MaxConcurrentRuns, slot 0 pinned with FILE_FLAG_FIRST_PIPE_INSTANCE).
// Remote clients are rejected by the kernel at connect time, not by policy.
func newPipeServer(cfg RunnerConfig) (*pipeServer, error) {
	if err := validatePipeName(cfg.PipeName); err != nil {
		return nil, err
	}
	runnerSID, _, err := currentIdentity()
	if err != nil {
		return nil, err
	}
	maxInstances := cfg.MaxConcurrentRuns
	if maxInstances < 1 {
		maxInstances = pipeMaxInstances
	}
	// The DACL grants SYSTEM, the built-in admins, every explicit caller SID,
	// and the runner's own SID (so a supervised local operator on the same
	// account can connect). It never grants CREATOR OWNER or the network.
	daclSIDs := append([]string{runnerSID}, cfg.AllowedCallerSIDs...)
	sddl, err := callerPipeSDDL(daclSIDs)
	if err != nil {
		return nil, err
	}
	sd, err := securityDescriptorFromSDDL(sddl)
	if err != nil {
		return nil, err
	}
	defer sd.free()

	name, err := windows.UTF16PtrFromString(cfg.PipeName)
	if err != nil {
		return nil, err
	}
	slots := make([]*pipeSlot, 0, maxInstances)
	cleanup := func() {
		for _, s := range slots {
			_ = windows.DisconnectNamedPipe(s.handle)
			_ = windows.CloseHandle(s.connectEv)
			_ = windows.CloseHandle(s.handle)
		}
	}
	for i := 0; i < maxInstances; i++ {
		openMode := pipeBaseOpenMode
		if i == 0 {
			openMode = pipeOpenMode
		}
		handle, err := windows.CreateNamedPipe(name, openMode, pipeMode,
			uint32(maxInstances), pipeBufferBytes, pipeBufferBytes, 0, sd.attributes())
		if err != nil {
			cleanup()
			return nil, fmt.Errorf("RUNNER_PIPE_CREATE_FAILED: %w", err)
		}
		ev, err := windows.CreateEvent(nil, 1, 0, nil)
		if err != nil {
			_ = windows.CloseHandle(handle)
			cleanup()
			return nil, err
		}
		slots = append(slots, &pipeSlot{handle: handle, connectEv: ev})
	}
	freeSlots := make(chan *pipeSlot, maxInstances)
	for _, s := range slots {
		freeSlots <- s
	}
	return &pipeServer{cfg: cfg, slots: slots, freeSlots: freeSlots, runnerSID: runnerSID}, nil
}

func (p *pipeServer) releaseSlot(slot *pipeSlot) {
	if slot == nil {
		return
	}
	p.mu.Lock()
	closed := p.closed
	p.mu.Unlock()
	if closed {
		return
	}
	select {
	case p.freeSlots <- slot:
	default:
	}
}

// Accept blocks until a persistent pipe instance is available and one local
// caller connects and passes the kernel identity check, or ctx is canceled.
// The returned conn is persistent: serve() closes it with a disconnect and
// returns the slot to the pool, so the name stays reserved.
func (p *pipeServer) Accept(ctx context.Context) (transportConn, CallerIdentity, error) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, CallerIdentity{}, context.Canceled
	}
	p.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return nil, CallerIdentity{}, err
	}

	var slot *pipeSlot
	select {
	case slot = <-p.freeSlots:
	case <-ctx.Done():
		return nil, CallerIdentity{}, ctx.Err()
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, CallerIdentity{}, context.Canceled
	}
	handle, connectEv := slot.handle, slot.connectEv
	p.mu.Unlock()

	// Put the instance into the listening state. DisconnectNamedPipe returns
	// ERROR_PIPE_NOT_CONNECTED when there is no client, which is expected.
	if err := windows.ResetEvent(connectEv); err != nil {
		p.releaseSlot(slot)
		return nil, CallerIdentity{}, err
	}

	var ov windows.Overlapped
	ov.HEvent = connectEv
	err := windows.ConnectNamedPipe(handle, &ov)
	switch {
	case err == nil, errors.Is(err, errorPipeConnected):
		// A client already arrived before the connect completed.
	case errors.Is(err, errorIoPending):
		if waitErr := p.waitForConnect(ctx, handle, connectEv, &ov); waitErr != nil {
			_ = windows.DisconnectNamedPipe(handle)
			p.releaseSlot(slot)
			return nil, CallerIdentity{}, waitErr
		}
	default:
		_ = windows.DisconnectNamedPipe(handle)
		p.releaseSlot(slot)
		return nil, CallerIdentity{}, fmt.Errorf("RUNNER_CONNECT_FAILED: %w", err)
	}

	id, err := p.verifyCaller(handle)
	if err != nil {
		// A rejected caller must not hold the instance: disconnect so the next
		// legitimate caller can connect. The name remains reserved by us.
		_ = windows.DisconnectNamedPipe(handle)
		p.releaseSlot(slot)
		return nil, CallerIdentity{}, err
	}

	// The connected instance gets dedicated read/write events so overlapped
	// reads and writes never share a completion signal.
	rev, err := windows.CreateEvent(nil, 1, 0, nil)
	if err != nil {
		_ = windows.DisconnectNamedPipe(handle)
		p.releaseSlot(slot)
		return nil, CallerIdentity{}, err
	}
	wev, err := windows.CreateEvent(nil, 1, 0, nil)
	if err != nil {
		_ = windows.CloseHandle(rev)
		_ = windows.DisconnectNamedPipe(handle)
		p.releaseSlot(slot)
		return nil, CallerIdentity{}, err
	}
	conn := &pipeConn{
		handle:       handle,
		pid:          id.PID,
		readEv:       rev,
		writeEv:      wev,
		persistent:   true,
		readTimeout:  idlePipeReadTimeout,
		writeTimeout: idlePipeWriteTimeout,
		onClose:      func() { p.releaseSlot(slot) },
	}
	return conn, id, nil
}

// waitForConnect waits for the pending overlapped connect, arming a watchdog
// that cancels it through CancelIoEx when ctx ends so Accept never leaks.
func (p *pipeServer) waitForConnect(ctx context.Context, handle, ev windows.Handle, ov *windows.Overlapped) error {
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-ctx.Done():
			_ = windows.CancelIoEx(handle, ov)
		case <-done:
		}
	}()
	if ctx.Err() != nil {
		_ = windows.CancelIoEx(handle, ov)
	}
	wait, waitErr := windows.WaitForSingleObject(ev, pipeWaitInfinite)
	if waitErr != nil {
		_ = windows.CancelIoEx(handle, ov)
		return waitErr
	}
	if wait != windows.WAIT_OBJECT_0 {
		_ = windows.CancelIoEx(handle, ov)
		return context.DeadlineExceeded
	}
	var transferred uint32
	if err := windows.GetOverlappedResult(handle, ov, &transferred, true); err != nil {
		switch {
		case errors.Is(err, errOperationAborted):
			return context.Canceled
		case errors.Is(err, errorPipeConnected), err == nil:
			return nil
		default:
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			return fmt.Errorf("RUNNER_CONNECT_FAILED: %w", err)
		}
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	return nil
}

// verifyCaller resolves the connecting process from the kernel client PID and
// requires its live token SID to be on the allow list. A remote client never
// reaches here: the kernel rejected it at connect, and
// GetNamedPipeClientProcessId fails for any non-local caller, so Local is set
// only after every check succeeds.
func (p *pipeServer) verifyCaller(handle windows.Handle) (CallerIdentity, error) {
	var clientPID uint32
	if err := windows.GetNamedPipeClientProcessId(handle, &clientPID); err != nil {
		return CallerIdentity{}, ErrRemoteClient
	}
	sid, err := processTokenSID(clientPID)
	if err != nil {
		return CallerIdentity{}, err
	}
	if !p.callerAllowed(sid) {
		return CallerIdentity{}, ErrCallerDenied
	}
	sessionID, err := processSessionID(clientPID)
	if err != nil {
		return CallerIdentity{}, err
	}
	return CallerIdentity{
		PID:          clientPID,
		SessionID:    sessionID,
		SID:          sid,
		Local:        true,
		Impersonated: false,
	}, nil
}

func (p *pipeServer) callerAllowed(sid string) bool {
	if equalSIDStrings(p.runnerSID, sid) {
		return true
	}
	for _, want := range p.cfg.AllowedCallerSIDs {
		if looksLikeSID(want) && equalSIDStrings(want, sid) {
			return true
		}
	}
	return false
}

// processTokenSID opens the target process with query-limited rights and reads
// the primary token user SID. It is the authoritative identity source for both
// the server-side caller check and the client-side runner check.
func processTokenSID(pid uint32) (string, error) {
	proc, err := windows.OpenProcess(processQueryLimitedInformation, false, pid)
	if err != nil {
		return "", fmt.Errorf("RUNNER_PROCESS_OPEN_FAILED: %w", err)
	}
	defer windows.CloseHandle(proc)
	var token windows.Token
	if err := windows.OpenProcessToken(proc, tokenQueryAccessConst, &token); err != nil {
		return "", fmt.Errorf("RUNNER_TOKEN_OPEN_FAILED: %w", err)
	}
	defer token.Close()
	user, err := token.GetTokenUser()
	if err != nil {
		return "", fmt.Errorf("RUNNER_TOKEN_USER_FAILED: %w", err)
	}
	if user.User.Sid == nil {
		return "", errors.New("RUNNER_TOKEN_SID_MISSING")
	}
	return user.User.Sid.String(), nil
}

// Close tears down all persistent instances. CancelIoEx unblocks any pending Accept.
func (p *pipeServer) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	p.closed = true
	var firstErr error
	for _, slot := range p.slots {
		_ = windows.CancelIoEx(slot.handle, nil)
		_ = windows.DisconnectNamedPipe(slot.handle)
		_ = windows.CloseHandle(slot.connectEv)
		if err := windows.CloseHandle(slot.handle); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
