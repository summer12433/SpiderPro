// Package exec executes structured argv, bounds output and contains descendants.
// Job/process-group containment is cleanup, not a malicious-code sandbox.
package exec

import (
	"context"
	"errors"
	"fmt"
	"os"
	osexec "os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const DefaultMaxOutputBytes int64 = 1 << 20
const MaxAllowedOutputBytes int64 = 64 << 20
const MaxAllowedStreamingOutputBytes int64 = 1 << 30
const MaxStdinBytes = 8 << 20

var (
	ErrContextRequired = errors.New("WORKER_EXEC_CONTEXT_REQUIRED")
	ErrInvalidArgv     = errors.New("WORKER_EXEC_ARGV_INVALID")
	ErrInvalidCwd      = errors.New("WORKER_EXEC_CWD_INVALID")
	ErrInvalidEnv      = errors.New("WORKER_EXEC_ENV_INVALID")
	ErrInvalidLimit    = errors.New("WORKER_EXEC_LIMIT_INVALID")
	ErrStartFailed     = errors.New("WORKER_EXEC_START_FAILED")
	ErrWaitFailed      = errors.New("WORKER_EXEC_WAIT_FAILED")
	ErrTimeout         = errors.New("WORKER_EXEC_TIMEOUT")
	ErrCanceled        = errors.New("WORKER_EXEC_CANCELED")
	ErrOutputLimit     = errors.New("WORKER_EXEC_OUTPUT_LIMIT")
	ErrStartedCallback = errors.New("WORKER_EXEC_STARTED_CALLBACK_FAILED")
	ErrContainment     = errors.New("WORKER_EXEC_CONTAINMENT_FAILED")
	ErrOutputCallback  = errors.New("WORKER_EXEC_OUTPUT_CALLBACK_FAILED")
)

type OutputStream string

const (
	OutputStdout OutputStream = "STDOUT"
	OutputStderr OutputStream = "STDERR"
)

type Outcome string

const (
	OutcomeNotStarted Outcome = "NOT_STARTED"
	OutcomeExited     Outcome = "EXITED"
	OutcomeSignaled   Outcome = "SIGNALED"
	OutcomeStopped    Outcome = "STOPPED"
	OutcomeAbnormal   Outcome = "ABNORMAL"
	OutcomeUnknown    Outcome = "UNKNOWN"
)

type Request struct {
	Argv           []string
	Dir            string
	Env            []string // nil inherits; non-nil replaces
	Stdin          []byte
	MaxOutputBytes   int64 // zero means DefaultMaxOutputBytes
	DropExcessOutput bool  // when true, excess output is drained without failing the process with ErrOutputLimit
	Timeout          time.Duration
	OnStarted      func(int) error // after OS spawn + containment, before Run waits
	// OnOutput, when non-nil, switches Run to synchronous streaming mode:
	// every stdout/stderr byte is delivered to at most one callback and
	// Result never keeps a second full copy (Stdout/Stderr stay nil; only
	// byte counts and truncation survive). Each pipe Write is split into
	// chunks of at most 64 KiB. The callback context is the run context so
	// timeout/cancel reaches the callback. The two streams may be delivered
	// concurrently, but chunks within one stream stay in order because one
	// Write must return before the next pipe bytes are copied. The data
	// slice is owned only for the callback; retainers must copy it
	// synchronously. No callback runs before OnStarted returns nil and
	// containment succeeds; if OnStarted fails the gate opens without ever
	// invoking the hook and Run returns ErrStartedCallback. A hook error
	// while the run context is still live fails the Write, cancels the run,
	// kills the contained process tree and yields ErrOutputCallback.
	OnOutput func(context.Context, OutputStream, []byte) error
}
type Result struct {
	Pid                              int
	Outcome                          Outcome
	ExitCode                         uint32
	ExitCodeValid                    bool
	Signal                           string
	SignalNo                         int
	CoreDumped                       bool
	Terminated                       bool
	Stdout, Stderr                   []byte
	StdoutTruncated, StderrTruncated bool
	// StdoutBytes and StderrBytes report the exact bytes handed to a
	// successful OnOutput callback. They are only non-zero in synchronous
	// streaming mode, where Stdout/Stderr intentionally stay nil so no
	// second copy of the log body is retained.
	StdoutBytes, StderrBytes int64
	// The OS may have exited with code 0 before a Started/output callback
	// fails. That observed exit code is retained, but it is not Run success.
	CallbackFailed        bool
	TimedOut, Canceled    bool
	StdinError            error
	StartedAt, FinishedAt time.Time
}

func (r Result) Success() bool {
	return r.Outcome == OutcomeExited && r.ExitCodeValid && r.ExitCode == 0 && !r.CallbackFailed && !r.TimedOut && !r.Canceled && !r.StdoutTruncated && !r.StderrTruncated
}
func (r Result) String() string {
	return fmt.Sprintf("Result{pid=%d outcome=%s exit=%d valid=%t out=%d err=%d timeout=%t canceled=%t}", r.Pid, r.Outcome, r.ExitCode, r.ExitCodeValid, len(r.Stdout), len(r.Stderr), r.TimedOut, r.Canceled)
}
func (r Request) Format(s fmt.State, _ rune) {
	_, _ = fmt.Fprintf(s, "Request{args=%d cwd=%t env=%d}", len(r.Argv), r.Dir != "", len(r.Env))
}
func (r Request) validate() error {
	if len(r.Argv) == 0 || r.Argv[0] == "" || !filepath.IsAbs(r.Argv[0]) {
		return ErrInvalidArgv
	}
	for _, v := range r.Argv {
		if strings.ContainsRune(v, 0) {
			return ErrInvalidArgv
		}
	}
	if !filepath.IsAbs(r.Dir) {
		return ErrInvalidCwd
	}
	info, err := os.Stat(r.Dir)
	if err != nil || !info.IsDir() {
		return ErrInvalidCwd
	}
	for _, v := range r.Env {
		k, _, ok := strings.Cut(v, "=")
		if !ok || k == "" || strings.ContainsRune(v, 0) {
			return ErrInvalidEnv
		}
	}
	maxAllowed := MaxAllowedOutputBytes
	if r.OnOutput != nil {
		maxAllowed = MaxAllowedStreamingOutputBytes
	}
	if r.MaxOutputBytes < 0 || r.MaxOutputBytes > maxAllowed || len(r.Stdin) > MaxStdinBytes || r.Timeout < 0 {
		return ErrInvalidLimit
	}
	return nil
}
func Run(ctx context.Context, req Request) (Result, error) {
	r := Result{Outcome: OutcomeNotStarted}
	if ctx == nil {
		return r, ErrContextRequired
	}
	if err := req.validate(); err != nil {
		return r, err
	}
	if ctx.Err() != nil {
		r.Canceled = true
		return r, ErrCanceled
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	if req.Timeout > 0 {
		var c context.CancelFunc
		runCtx, c = context.WithTimeout(runCtx, req.Timeout)
		defer c()
	}
	cmd := osexec.Command(req.Argv[0], req.Argv[1:]...)
	cmd.Dir = req.Dir
	cmd.Env = req.Env
	cmd.Stdin = strings.NewReader(string(req.Stdin))
	cmd.WaitDelay = time.Second
	limit := req.MaxOutputBytes
	if limit == 0 {
		limit = DefaultMaxOutputBytes
	}
	var outputErr atomic.Bool
	var outputAllowed atomic.Bool
	outputGate := make(chan struct{})
	var gateOnce sync.Once
	type outputCapture interface {
		Write([]byte) (int, error)
		snapshot() ([]byte, bool)
	}
	var out outputCapture = &capture{limit: limit}
	var stderr outputCapture = &capture{limit: limit}
	var streamOut, streamErr *streamCapture
	if req.OnOutput != nil {
		streamOut = newStreamCapture(runCtx, outputGate, &outputAllowed, OutputStdout, req.OnOutput, limit, &outputErr, cancel)
		streamErr = newStreamCapture(runCtx, outputGate, &outputAllowed, OutputStderr, req.OnOutput, limit, &outputErr, cancel)
		out, stderr = streamOut, streamErr
	}
	cmd.Stdout = out
	cmd.Stderr = stderr
	guard, err := prepareProcess(cmd)
	if err != nil {
		return r, ErrContainment
	}
	defer guard.close()
	if err = cmd.Start(); err != nil {
		return r, ErrStartFailed
	}
	r.Pid = cmd.Process.Pid
	r.StartedAt = time.Now().UTC()
	if err = guard.attach(cmd.Process); err != nil {
		// Containment failed before delivery authority ever existed. Open the
		// gate without granting it, otherwise a pipe copier already blocked in
		// Write would hang cmd.Wait() forever.
		gateOnce.Do(func() { close(outputGate) })
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return r, ErrContainment
	}
	monitor := guard.monitor(cmd.Process)
	wait := make(chan error, 1)
	go func() { wait <- cmd.Wait() }()
	var lifecycle sync.Mutex
	finished := false
	timedOut := false
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		<-runCtx.Done()
		lifecycle.Lock()
		defer lifecycle.Unlock()
		if !finished {
			r.Terminated = true
			if errors.Is(runCtx.Err(), context.DeadlineExceeded) {
				timedOut = true
			}
			_ = guard.kill(cmd.Process)
		}
	}()
	var callbackErr error
	if req.OnStarted != nil {
		if err = req.OnStarted(r.Pid); err != nil {
			callbackErr = ErrStartedCallback
			cancel()
			gateOnce.Do(func() { close(outputGate) })
		} else {
			outputAllowed.Store(true)
			gateOnce.Do(func() { close(outputGate) })
		}
	} else {
		outputAllowed.Store(true)
		gateOnce.Do(func() { close(outputGate) })
	}
	waitErr := <-wait
	lifecycle.Lock()
	finished = true
	if !timedOut && errors.Is(runCtx.Err(), context.DeadlineExceeded) {
		timedOut = true
	}
	_ = guard.kill(cmd.Process)
	lifecycle.Unlock() // normal exit still kills remaining descendants
	cancel()
	<-stopped
	<-monitor
	r.FinishedAt = time.Now().UTC()
	r.Stdout, r.StdoutTruncated = out.snapshot()
	r.Stderr, r.StderrTruncated = stderr.snapshot()
	if streamOut != nil {
		r.StdoutBytes, r.StderrBytes = streamOut.total.Load(), streamErr.total.Load()
	}
	if cmd.ProcessState != nil {
		status := classify(cmd.ProcessState)
		r.Outcome, r.ExitCode, r.ExitCodeValid = status.Outcome, status.ExitCode, status.Valid
		r.Signal, r.SignalNo, r.CoreDumped = status.Signal, status.SignalNo, status.CoreDump
	}
	r.CallbackFailed = callbackErr != nil || outputErr.Load()
	if callbackErr != nil {
		return r, callbackErr
	}
	if outputErr.Load() {
		return r, ErrOutputCallback
	}
	if ctx.Err() != nil {
		r.Canceled = true
		r.TimedOut = errors.Is(ctx.Err(), context.DeadlineExceeded)
		if r.TimedOut {
			return r, ErrTimeout
		}
		return r, ErrCanceled
	}
	// runCtx was canceled above; use the pre-cancel timeout observation rather
	// than comparing FinishedAt (which includes teardown latency) against deadline.
	if timedOut {
		r.TimedOut = true
		r.Canceled = true
		return r, ErrTimeout
	}
	if !req.DropExcessOutput && (r.StdoutTruncated || r.StderrTruncated) {
		return r, ErrOutputLimit
	}
	if waitErr != nil {
		var exit *osexec.ExitError
		if !errors.As(waitErr, &exit) {
			if errors.Is(waitErr, osexec.ErrWaitDelay) && r.Outcome == OutcomeExited {
				return r, nil
			}
			return r, ErrWaitFailed
		}
	}
	return r, nil
}

type streamCapture struct {
	ctx       context.Context
	gate      <-chan struct{}
	allowed   *atomic.Bool
	stream    OutputStream
	callback  func(context.Context, OutputStream, []byte) error
	limit     int64
	total     atomic.Int64
	truncated atomic.Bool
	failed    *atomic.Bool
	cancel    context.CancelFunc
}

func newStreamCapture(ctx context.Context, gate <-chan struct{}, allowed *atomic.Bool, stream OutputStream, callback func(context.Context, OutputStream, []byte) error, limit int64, failed *atomic.Bool, cancel context.CancelFunc) *streamCapture {
	return &streamCapture{ctx: ctx, gate: gate, allowed: allowed, stream: stream, callback: callback, limit: limit, failed: failed, cancel: cancel}
}

func (c *streamCapture) Write(data []byte) (int, error) {
	original := len(data)
	// A resolved gate wins over cancellation so bytes produced before a
	// cancel are still classified by the delivery contract; an unresolved
	// gate never blocks longer than the run context.
	select {
	case <-c.gate:
	default:
		select {
		case <-c.gate:
		case <-c.ctx.Done():
			return original, c.ctx.Err()
		}
	}
	if !c.allowed.Load() {
		// OnStarted failed: the gate opened without delivery authority.
		// Drain the pipe so the child is never blocked by a dead hook path,
		// and never invoke the hook.
		return original, nil
	}
	const chunk = 64 << 10
	for len(data) > 0 {
		n := len(data)
		if n > chunk {
			n = chunk
		}
		part := data[:n]
		data = data[n:]
		// Count across Writes: the limit is a byte budget, not a per-Write cap.
		remain := c.limit - c.total.Load()
		if remain <= 0 {
			c.truncated.Store(true)
			continue
		}
		if int64(len(part)) > remain {
			part = part[:remain]
			c.truncated.Store(true)
		}
		if len(part) == 0 {
			continue
		}
		// Never invoke the hook on a dead context: a hook error there would
		// masquerade as a delivery failure and swallow timeout/cancel.
		if err := c.ctx.Err(); err != nil {
			return original, err
		}
		if err := c.callback(c.ctx, c.stream, part); err != nil {
			// A hook error while the run context is still live is a delivery
			// failure. Once the context is already done the same error is
			// cancellation, never a fabricated WORKER_EXEC_OUTPUT_CALLBACK_FAILED.
			if c.ctx.Err() != nil {
				return original, c.ctx.Err()
			}
			c.failed.Store(true)
			c.cancel()
			return original, ErrOutputCallback
		}
		c.total.Add(int64(len(part)))
	}
	return original, nil
}

func (c *streamCapture) snapshot() ([]byte, bool) { return nil, c.truncated.Load() }

type capture struct {
	mu        sync.Mutex
	data      []byte
	limit     int64
	truncated bool
}

func (c *capture) Write(b []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := len(b)
	remain := int(c.limit) - len(c.data)
	if remain < n {
		c.truncated = true
		if remain > 0 {
			c.data = append(c.data, b[:remain]...)
		}
	} else {
		c.data = append(c.data, b...)
	}
	return n, nil
}
func (c *capture) snapshot() ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]byte(nil), c.data...), c.truncated
}
