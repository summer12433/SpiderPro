//go:build windows

package interactive

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

const (
	pipePrefix         = `\\.\pipe\`
	pipeLocalPrefixLen = len(pipePrefix)
	pipeBufferBytes    = 64 << 10
	pipeMaxInstances   = 1
	pipeWaitInfinite   = uint32(0xFFFFFFFF)
	pipeWaitTimeout    = uint32(0x00000102)
)

var (
	advapi32Lazy       = windows.NewLazySystemDLL("advapi32.dll")
	kernel32Lazy       = windows.NewLazySystemDLL("kernel32.dll")
	procConvertSDDL    = advapi32Lazy.NewProc("ConvertStringSecurityDescriptorToSecurityDescriptorW")
	procWaitNamedPipeW = kernel32Lazy.NewProc("WaitNamedPipeW")

	errorNoData        = syscall.Errno(232)
	errorPipeBusy      = syscall.Errno(231)
	errorBrokenPipe    = syscall.Errno(109)
	errorIoPending     = syscall.Errno(997)
	errorPipeConnected = syscall.Errno(535)
	errorPipeListening = syscall.Errno(536)
)

// sddlSecurityDescriptor holds the Windows-allocated self-relative descriptor
// for exactly as long as handle creation needs it. x/sys returns a Go-heap
// copy whose embedded ACL pointer still references the freed source buffer, so
// this binds the raw API instead of reusing that copy.
type sddlSecurityDescriptor struct {
	ptr *windows.SECURITY_DESCRIPTOR
}

func securityDescriptorFromSDDL(sddl string) (*sddlSecurityDescriptor, error) {
	if sddl == "" || strings.ContainsRune(sddl, 0) {
		return nil, ErrCallerDenied
	}
	utf, err := windows.UTF16PtrFromString(sddl)
	if err != nil {
		return nil, err
	}
	var ptr *windows.SECURITY_DESCRIPTOR
	if err := procConvertSDDL.Find(); err != nil {
		return nil, err
	}
	r1, _, callErr := procConvertSDDL.Call(
		uintptr(unsafe.Pointer(utf)), 1,
		uintptr(unsafe.Pointer(&ptr)), 0)
	if r1 == 0 {
		if callErr != nil {
			return nil, callErr
		}
		return nil, ErrCallerDenied
	}
	if ptr == nil {
		return nil, ErrCallerDenied
	}
	return &sddlSecurityDescriptor{ptr: ptr}, nil
}

func (s *sddlSecurityDescriptor) attributes() *windows.SecurityAttributes {
	if s == nil || s.ptr == nil {
		return nil
	}
	return &windows.SecurityAttributes{
		Length:             uint32(unsafe.Sizeof(windows.SecurityAttributes{})),
		SecurityDescriptor: s.ptr,
	}
}

func (s *sddlSecurityDescriptor) free() {
	if s != nil && s.ptr != nil {
		_, _ = windows.LocalFree(windows.Handle(unsafe.Pointer(s.ptr)))
		s.ptr = nil
	}
}

// callerPipeSDDL grants read/write on the pipe to the listed SIDs plus SYSTEM
// and the built-in administrators group, and to nobody else. The DACL is
// protected (D:P) so inheritance cannot widen it.
func callerPipeSDDL(callerSIDs []string) (string, error) {
	if len(callerSIDs) == 0 {
		return "", ErrCallerDenied
	}
	var b strings.Builder
	b.WriteString("D:P(A;;GRGW;;;SY)")
	for _, raw := range callerSIDs {
		sid, err := windows.StringToSid(strings.TrimSpace(raw))
		if err != nil {
			return "", fmt.Errorf("%w: malformed caller SID", ErrCallerDenied)
		}
		canonical := sid.String()
		b.WriteString("(A;;GRGW;;;")
		b.WriteString(canonical)
		b.WriteString(")")
	}
	return b.String(), nil
}

// validatePipeName pins the transport to this machine. A path that does not
// start with the local server component is a remote pipe and is refused.
func validatePipeName(name string) error {
	if len(name) <= pipeLocalPrefixLen || !strings.HasPrefix(name, pipePrefix) {
		return ErrRemoteClient
	}
	if strings.Contains(name[pipeLocalPrefixLen:], `\`) {
		return ErrRemoteClient
	}
	if len(name) > 256 || strings.ContainsRune(name, 0) {
		return ErrProtocol
	}
	return nil
}

// pipeConn is one connected pipe instance with overlapped I/O, so a dead or
// slow caller can never wedge the Runner or its children forever.
type pipeConn struct {
	handle  windows.Handle
	pid     uint32
	readEv  windows.Handle
	writeEv windows.Handle
	mu      sync.Mutex
	readMu  sync.Mutex
	writeMu sync.Mutex
	dead    bool
	// persistent marks a server-side instance whose handle and events are
	// reused across connections: Close only disconnects it, so the pipe never
	// briefly disappears and a hostile local process cannot squat the name.
	persistent bool
	// readTimeout/writeTimeout bound one overlapped wait. Zero means wait
	// indefinitely (used by a client); the server applies an idle timeout so a
	// wedged caller cannot block an output copier forever.
	readTimeout  time.Duration
	writeTimeout time.Duration
	onClose      func()
}

func newPipeConn(handle windows.Handle, pid uint32) (*pipeConn, error) {
	rev, err := windows.CreateEvent(nil, 1, 0, nil)
	if err != nil {
		return nil, err
	}
	wev, err := windows.CreateEvent(nil, 1, 0, nil)
	if err != nil {
		_ = windows.CloseHandle(rev)
		return nil, err
	}
	return &pipeConn{handle: handle, pid: pid, readEv: rev, writeEv: wev}, nil
}

func (c *pipeConn) SetReadTimeout(timeout time.Duration) {
	c.mu.Lock()
	c.readTimeout = timeout
	c.mu.Unlock()
}

func (c *pipeConn) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	c.readMu.Lock()
	defer c.readMu.Unlock()
	c.mu.Lock()
	if c.dead {
		c.mu.Unlock()
		return 0, io.EOF
	}
	timeout := c.readTimeout
	var done uint32
	var ov windows.Overlapped
	ov.HEvent = c.readEv
	// The events are manual-reset and reused, so clear any stale signal
	// before issuing a new request; otherwise the wait below would return for
	// the previous operation.
	if err := windows.ResetEvent(c.readEv); err != nil {
		c.mu.Unlock()
		return 0, err
	}
	err := windows.ReadFile(c.handle, p, &done, &ov)
	c.mu.Unlock()
	switch {
	case err == nil:
		return int(done), nil
	case errors.Is(err, errorIoPending):
	case errors.Is(err, errorBrokenPipe), errors.Is(err, errorNoData), errors.Is(err, windows.ERROR_HANDLE_EOF):
		return 0, io.EOF
	default:
		return 0, err
	}
	for {
		event, waitErr := windows.WaitForSingleObject(c.readEv, c.waitMilliseconds(timeout))
		if waitErr != nil {
			_ = windows.CancelIoEx(c.handle, &ov)
			_ = windows.GetOverlappedResult(c.handle, &ov, &done, true)
			return 0, waitErr
		}
		if event == windows.WAIT_OBJECT_0 {
			break
		}
		if event == pipeWaitTimeout {
			// Re-check readTimeout in case the caller disabled idle read timeouts
			// (e.g. after accepting KindRequest) while this Read was already pending.
			c.mu.Lock()
			dead := c.dead
			nextTimeout := c.readTimeout
			c.mu.Unlock()
			if dead {
				_ = windows.CancelIoEx(c.handle, &ov)
				_ = windows.GetOverlappedResult(c.handle, &ov, &done, true)
				return 0, io.EOF
			}
			if nextTimeout <= 0 {
				timeout = 0
				continue
			}
		}
		_ = windows.CancelIoEx(c.handle, &ov)
		_ = windows.GetOverlappedResult(c.handle, &ov, &done, true)
		return 0, context.DeadlineExceeded
	}
	if err := windows.GetOverlappedResult(c.handle, &ov, &done, false); err != nil {
		if errors.Is(err, errorBrokenPipe) || errors.Is(err, errorNoData) || errors.Is(err, windows.ERROR_HANDLE_EOF) {
			return 0, io.EOF
		}
		return 0, err
	}
	return int(done), nil
}

func (c *pipeConn) Write(p []byte) (int, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	c.mu.Lock()
	if c.dead {
		c.mu.Unlock()
		return 0, io.ErrClosedPipe
	}
	if len(p) == 0 {
		c.mu.Unlock()
		return 0, nil
	}
	writeTimeout := c.writeTimeout
	var done uint32
	var ov windows.Overlapped
	ov.HEvent = c.writeEv
	if err := windows.ResetEvent(c.writeEv); err != nil {
		c.mu.Unlock()
		return 0, err
	}
	err := windows.WriteFile(c.handle, p, &done, &ov)
	c.mu.Unlock()
	switch {
	case err == nil:
		return int(done), nil
	case errors.Is(err, errorIoPending):
	case errors.Is(err, errorBrokenPipe), errors.Is(err, errorNoData):
		return 0, io.ErrClosedPipe
	default:
		return 0, err
	}
	event, waitErr := windows.WaitForSingleObject(c.writeEv, c.waitMilliseconds(writeTimeout))
	if waitErr != nil {
		_ = windows.CancelIoEx(c.handle, &ov)
		_ = windows.GetOverlappedResult(c.handle, &ov, &done, true)
		return 0, waitErr
	}
	if event != windows.WAIT_OBJECT_0 {
		_ = windows.CancelIoEx(c.handle, &ov)
		_ = windows.GetOverlappedResult(c.handle, &ov, &done, true)
		return 0, context.DeadlineExceeded
	}
	if err := windows.GetOverlappedResult(c.handle, &ov, &done, false); err != nil {
		if errors.Is(err, errorBrokenPipe) || errors.Is(err, errorNoData) {
			return 0, io.ErrClosedPipe
		}
		return 0, err
	}
	return int(done), nil
}

// waitMilliseconds converts a bounded timeout to the WaitForSingleObject unit.
// Zero means the caller wants an infinite wait.
func (c *pipeConn) waitMilliseconds(timeout time.Duration) uint32 {
	if timeout <= 0 {
		return pipeWaitInfinite
	}
	ms := timeout / time.Millisecond
	if ms <= 0 {
		ms = 1
	}
	if ms > time.Duration(pipeWaitInfinite-1) {
		return pipeWaitInfinite - 1
	}
	return uint32(ms)
}

func (c *pipeConn) Close() error {
	c.mu.Lock()
	if c.dead {
		c.mu.Unlock()
		return nil
	}
	c.dead = true
	_ = windows.CancelIoEx(c.handle, nil)
	_ = windows.DisconnectNamedPipe(c.handle)
	c.mu.Unlock()
	c.readMu.Lock()
	defer c.readMu.Unlock()
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	_ = windows.CloseHandle(c.readEv)
	_ = windows.CloseHandle(c.writeEv)
	if c.persistent {
		if c.onClose != nil {
			c.onClose()
		}
		return nil
	}
	err := windows.CloseHandle(c.handle)
	if c.onClose != nil {
		c.onClose()
	}
	return err
}

// abortIO cancels every pending overlapped operation on this connection so a
// blocked Read or Write returns promptly. The client uses it when its context is
// canceled and the runner has not sent FINISHED within the bounded wait.
func (c *pipeConn) abortIO() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.dead {
		return
	}
	_ = windows.CancelIoEx(c.handle, nil)
}
