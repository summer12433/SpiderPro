package agent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	v2 "crawler-platform/contracts/gen/agent/v2"
	workerexec "crawler-platform/contracts/worker/exec"
)

type TaskPreparer func(context.Context, *v2.MasterTaskMessage) (*v2.MasterTaskMessage, error)
type InteractiveExecutor interface {
	Run(context.Context, workerexec.Request) (workerexec.Result, error)
}
type JSONProcessHandler struct {
	Prepare            TaskPreparer
	Interactive        InteractiveExecutor
	AllowedExecutables []string
	ManagedRuntimeDir  string
}

func isTrustedManagedInterpreter(managedDir, candidate string) bool {
	if managedDir == "" || candidate == "" || !filepath.IsAbs(managedDir) || !filepath.IsAbs(candidate) {
		return false
	}
	root := filepath.Clean(managedDir)
	target := filepath.Clean(candidate)
	if runtime.GOOS == "windows" {
		root, target = strings.ToLower(root), strings.ToLower(target)
	}
	rel, err := filepath.Rel(root, target)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return false
	}
	base := strings.ToLower(filepath.Base(candidate))
	switch base {
	case "python", "python3", "python.exe", "node", "node.exe", "npm", "npm.cmd":
		info, statErr := os.Stat(candidate)
		return statErr == nil && info.Mode().IsRegular()
	default:
		return false
	}
}

func (h JSONProcessHandler) SupportsInteractive() bool     { return !nilLike(h.Interactive) }
func (h JSONProcessHandler) SupportsManagedProjects() bool { return h.Prepare != nil }

func (h JSONProcessHandler) Handle(ctx context.Context, m *v2.MasterTaskMessage, started func() error) (RunResult, error) {
	return h.handleProcess(ctx, m, started, nil)
}

// StreamingTaskHandler emits exact pipe bytes synchronously. Returning from
// emit means durable admission to the local spool AND successful wire Send,
// not a PG durable ACK. Failure must stop/reap the process before returning.
type StreamingTaskHandler interface {
	HandleStreaming(context.Context, *v2.MasterTaskMessage, func() error, func(context.Context, v2.StreamKind, []byte) error) (RunResult, error)
}

func (h JSONProcessHandler) HandleStreaming(ctx context.Context, m *v2.MasterTaskMessage, started func() error, emit func(context.Context, v2.StreamKind, []byte) error) (RunResult, error) {
	if emit == nil {
		return RunResult{}, errors.New("WORKER_LIVE_CALLBACK_REQUIRED")
	}
	return h.handleProcess(ctx, m, started, emit)
}

type liveCoalescer struct {
	mu              sync.Mutex
	emit            func(context.Context, v2.StreamKind, []byte) error
	bufs            map[v2.StreamKind][]byte
	lastFlush       map[v2.StreamKind]time.Time
	seenFirst       map[v2.StreamKind]bool
	emittedBytes    map[v2.StreamKind]int64
	emittedChunks   map[v2.StreamKind]uint64
	muted           map[v2.StreamKind]bool
	flushBytes      int
	flushWindow     time.Duration
	steadyWindow    time.Duration
	steadyThreshold uint64
	maxBytes        int64
	maxChunks       uint64
	err             error
	stopCh          chan struct{}
	doneCh          chan struct{}
	stopOnce        sync.Once
}

var liveQuotaNotice = []byte("\n[SpiderPro] 实时日志输出达到单次流式上限，后续输出自动省略并继续执行直至任务正常结束\n")

func newLiveCoalescer(emit func(context.Context, v2.StreamKind, []byte) error) *liveCoalescer {
	return &liveCoalescer{
		emit:            emit,
		bufs:            map[v2.StreamKind][]byte{},
		lastFlush:       map[v2.StreamKind]time.Time{},
		seenFirst:       map[v2.StreamKind]bool{},
		emittedBytes:    map[v2.StreamKind]int64{},
		emittedChunks:   map[v2.StreamKind]uint64{},
		muted:           map[v2.StreamKind]bool{},
		flushBytes:      32 << 10,
		flushWindow:     400 * time.Millisecond,
		steadyWindow:    1 * time.Second,
		steadyThreshold: 32,
		maxBytes:        maxLiveStreamBytes - (128 << 10),
		maxChunks:       maxLiveStreamRecords - 4,
	}
}

// utf8IncompleteTailLen returns the number of trailing bytes (0..3) at the end
// of p that form an incomplete multi-byte UTF-8 rune prefix. Complete runes,
// ASCII bytes, and invalid non-UTF-8 byte sequences return 0 so binary output
// never stalls indefinitely.
func utf8IncompleteTailLen(p []byte) int {
	n := len(p)
	if n == 0 || p[n-1] < 0x80 {
		return 0
	}
	maxBack := 3
	if n < maxBack {
		maxBack = n
	}
	for back := 1; back <= maxBack; back++ {
		b := p[n-back]
		if (b & 0xc0) == 0x80 {
			continue
		}
		var need int
		switch {
		case b >= 0xc2 && b <= 0xdf:
			need = 2
		case b >= 0xe0 && b <= 0xef:
			need = 3
		case b >= 0xf0 && b <= 0xf4:
			need = 4
		default:
			return 0
		}
		if back < need {
			return back
		}
		return 0
	}
	return 0
}

func utf8SafeSplitLen(buf []byte, limit int) int {
	if limit > len(buf) {
		limit = len(buf)
	}
	if limit <= 0 {
		return 0
	}
	cut := limit - utf8IncompleteTailLen(buf[:limit])
	if cut < 0 {
		return 0
	}
	return cut
}

func (c *liveCoalescer) currentWindowLocked(kind v2.StreamKind) time.Duration {
	if c.steadyWindow > 0 && c.emittedChunks[kind] >= c.steadyThreshold {
		return c.steadyWindow
	}
	return c.flushWindow
}

func (c *liveCoalescer) tickInterval() time.Duration {
	d := c.flushWindow / 2
	if d <= 0 {
		d = 200 * time.Millisecond
	}
	if d < 10*time.Millisecond {
		d = 10 * time.Millisecond
	}
	if d > 200*time.Millisecond {
		d = 200 * time.Millisecond
	}
	return d
}

func (c *liveCoalescer) startTicker(ctx context.Context, onError func(error)) {
	c.mu.Lock()
	if c.stopCh != nil {
		c.mu.Unlock()
		return
	}
	stopCh := make(chan struct{})
	doneCh := make(chan struct{})
	c.stopCh = stopCh
	c.doneCh = doneCh
	interval := c.tickInterval()
	c.mu.Unlock()

	go func() {
		defer close(doneCh)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-stopCh:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := c.flushDue(ctx); err != nil {
					if onError != nil {
						onError(err)
					}
					return
				}
			}
		}
	}()
}

func (c *liveCoalescer) stop() {
	c.mu.Lock()
	stopCh := c.stopCh
	doneCh := c.doneCh
	c.mu.Unlock()
	if stopCh == nil {
		return
	}
	c.stopOnce.Do(func() { close(stopCh) })
	<-doneCh
}

func (c *liveCoalescer) stickyErr() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}

func (c *liveCoalescer) flushDue(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return c.err
	}
	now := time.Now()
	for _, kind := range []v2.StreamKind{v2.StreamKind_STDOUT, v2.StreamKind_STDERR} {
		if c.muted[kind] || len(c.bufs[kind]) == 0 {
			continue
		}
		if !c.seenFirst[kind] || now.Sub(c.lastFlush[kind]) >= c.currentWindowLocked(kind) {
			if err := c.emitChunkedLocked(ctx, kind, false); err != nil {
				if ctx.Err() == nil && c.err == nil {
					c.err = err
				}
				return err
			}
		}
	}
	return nil
}

func (c *liveCoalescer) emitChunkedLocked(ctx context.Context, kind v2.StreamKind, final bool) error {
	if c.muted[kind] {
		c.bufs[kind] = nil
		return nil
	}
	buf := c.bufs[kind]
	if len(buf) == 0 {
		return nil
	}
	c.bufs[kind] = nil
	emittedAny := false
	for len(buf) > 0 {
		if c.emittedChunks[kind] >= c.maxChunks || c.emittedBytes[kind] >= c.maxBytes {
			c.muted[kind] = true
			if c.emittedChunks[kind] < maxLiveStreamRecords-1 && c.emittedBytes[kind]+int64(len(liveQuotaNotice)) <= maxLiveStreamBytes {
				if err := c.emit(ctx, kind, liveQuotaNotice); err != nil {
					return err
				}
				c.emittedChunks[kind]++
				c.emittedBytes[kind] += int64(len(liveQuotaNotice))
				emittedAny = true
			}
			buf = nil
			break
		}
		n := len(buf)
		if n > maxSpoolChunkBytes {
			n = maxSpoolChunkBytes
		}
		remain := c.maxBytes - c.emittedBytes[kind]
		quotaCut := false
		if int64(n) > remain {
			n = int(remain)
			quotaCut = true
		}
		if !final || n < len(buf) {
			n = utf8SafeSplitLen(buf, n)
		}
		if n == 0 {
			if quotaCut {
				c.muted[kind] = true
				if c.emittedChunks[kind] < maxLiveStreamRecords-1 && c.emittedBytes[kind]+int64(len(liveQuotaNotice)) <= maxLiveStreamBytes {
					if err := c.emit(ctx, kind, liveQuotaNotice); err != nil {
						return err
					}
					c.emittedChunks[kind]++
					c.emittedBytes[kind] += int64(len(liveQuotaNotice))
					emittedAny = true
				}
				buf = nil
				break
			}
			// Hold back 1-3 trailing incomplete UTF-8 bytes until more data arrives or final flushAll.
			c.bufs[kind] = append([]byte(nil), buf...)
			break
		}
		chunk := make([]byte, n)
		copy(chunk, buf[:n])
		if err := c.emit(ctx, kind, chunk); err != nil {
			if ctx.Err() != nil {
				c.bufs[kind] = append([]byte(nil), buf...)
			}
			return err
		}
		buf = buf[n:]
		c.emittedChunks[kind]++
		c.emittedBytes[kind] += int64(n)
		emittedAny = true
	}
	if emittedAny {
		c.lastFlush[kind] = time.Now()
		c.seenFirst[kind] = true
	}
	return nil
}

func (c *liveCoalescer) write(ctx context.Context, kind v2.StreamKind, data []byte) error {
	if len(data) == 0 {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return c.err
	}
	if c.muted[kind] {
		return nil
	}
	c.bufs[kind] = append(c.bufs[kind], data...)
	if !c.seenFirst[kind] || len(c.bufs[kind]) >= c.flushBytes || time.Since(c.lastFlush[kind]) >= c.currentWindowLocked(kind) {
		err := c.emitChunkedLocked(ctx, kind, false)
		if err != nil && ctx.Err() == nil && c.err == nil {
			c.err = err
		}
		return err
	}
	return nil
}

func (c *liveCoalescer) flushAll(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, kind := range []v2.StreamKind{v2.StreamKind_STDOUT, v2.StreamKind_STDERR} {
		if err := c.emitChunkedLocked(ctx, kind, true); err != nil {
			return err
		}
	}
	return nil
}

func sanitizePrepareErrorCode(err error) string {
	if err != nil && projectSyncStableCode.MatchString(err.Error()) {
		return err.Error()
	}
	return "WORKER_PROJECT_PREPARE_FAILED"
}

func sanitizeLogDispatchID(m *v2.MasterTaskMessage) string {
	if m != nil && m.Envelope != nil && uuidPattern.MatchString(m.Envelope.DispatchId) {
		return m.Envelope.DispatchId
	}
	return "unknown"
}

func (h JSONProcessHandler) handleProcess(ctx context.Context, m *v2.MasterTaskMessage, started func() error, emit func(context.Context, v2.StreamKind, []byte) error) (RunResult, error) {
	if m != nil && m.Envelope != nil {
		releaseAttempt := registerActiveAttempt(m.Envelope.AttemptId)
		defer releaseAttempt()
	}
	dispatchID := sanitizeLogDispatchID(m)
	if h.Prepare != nil {
		prepared, err := h.Prepare(ctx, m)
		if err != nil {
			// Preparation has no execution authority: no child has been
			// spawned. A definite local rejection must become a durable FAILED
			// result, not strand an EXECUTING reservation on reconnect. Never
			// include the original path/payload-bearing error in the report.
			if ctx.Err() == nil {
				log.Printf("WORKER_AGENT_PREPARE_REJECTED dispatch=%s code=%s", dispatchID, sanitizePrepareErrorCode(err))
			}
			return prestartFailure(ctx, v2.FailureKind_EXECUTION_FAILURE)
		}
		m = prepared
	}
	task, err := parseTaskWithCapabilities(m, h.SupportsInteractive(), false)
	if err != nil {
		return RunResult{}, err
	}
	if started == nil {
		return RunResult{}, errors.New("WORKER_AGENT_START_CALLBACK_REQUIRED")
	}
	if len(h.AllowedExecutables) > 0 || h.ManagedRuntimeDir != "" {
		matched := false
		for _, program := range h.AllowedExecutables {
			left, right := filepath.Clean(program), filepath.Clean(task.Entrypoint.Argv[0])
			if runtime.GOOS == "windows" {
				left, right = strings.ToLower(left), strings.ToLower(right)
			}
			if left == right {
				matched = true
				break
			}
		}
		if !matched && h.ManagedRuntimeDir != "" {
			matched = isTrustedManagedInterpreter(h.ManagedRuntimeDir, task.Entrypoint.Argv[0])
		}
		if !matched {
			if ctx.Err() == nil {
				log.Printf("WORKER_AGENT_PRESTART_REJECTED dispatch=%s code=WORKER_RUNTIME_NOT_ALLOWED", dispatchID)
			}
			return prestartFailure(ctx, v2.FailureKind_RUNTIME_UNAVAILABLE)
		}
	}
	// Inherit only runtime essentials, never arbitrary service env secrets.
	env := map[string]string{}
	canonical := func(k string) string {
		if runtime.GOOS == "windows" {
			return strings.ToUpper(k)
		}
		return k
	}
	// Preserve the worker's configured timezone just like its locale. Containers
	// may set TZ while /etc/localtime remains UTC. An explicit task.Env TZ wins below.
	allowedEnv := []string{"PATH", "SystemRoot", "WINDIR", "COMSPEC", "PATHEXT", "TEMP", "TMP", "HOME", "USERPROFILE", "LANG", "LC_ALL", "TZ"}
	if runtime.GOOS == "windows" {
		allowedEnv = append(allowedEnv,
			"LOCALAPPDATA",
			"APPDATA",
			"SYSTEMDRIVE",
			"PROGRAMDATA",
			"PROGRAMFILES",
			"PROGRAMFILES(X86)",
			"HOMEDRIVE",
			"HOMEPATH",
			"PROCESSOR_ARCHITECTURE",
			"NUMBER_OF_PROCESSORS",
		)
	}
	for _, key := range allowedEnv {
		if value, ok := os.LookupEnv(key); ok {
			env[canonical(key)] = value
		}
	}
	for k, v := range task.Env {
		env[canonical(k)] = v
	}
	keys := make([]string, 0, len(env))
	for k := range env {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	items := make([]string, 0, len(env))
	for _, k := range keys {
		items = append(items, k+"="+env[k])
	}
	maxOut := int64(1 << 20)
	if emit != nil {
		maxOut = int64(maxLiveStreamBytes)
	}
	req := workerexec.Request{
		Argv:             task.Entrypoint.Argv,
		Dir:              task.Entrypoint.Workdir,
		Env:              items,
		Timeout:          time.Duration(task.TimeoutSec) * time.Second,
		MaxOutputBytes:   maxOut,
		DropExcessOutput: emit != nil,
		OnStarted:        func(int) error { return started() },
	}
	var coalescer *liveCoalescer
	execCtx, cancelExec := context.WithCancel(ctx)
	defer cancelExec()
	if emit != nil {
		coalescer = newLiveCoalescer(emit)
		req.OnOutput = func(outputCtx context.Context, stream workerexec.OutputStream, data []byte) error {
			kind := v2.StreamKind_STDOUT
			if stream == workerexec.OutputStderr {
				kind = v2.StreamKind_STDERR
			} else if stream != workerexec.OutputStdout {
				return errors.New("WORKER_LIVE_STREAM_INVALID")
			}
			return coalescer.write(outputCtx, kind, data)
		}
		coalescer.startTicker(execCtx, func(error) {
			cancelExec()
		})
		defer coalescer.stop()
	}
	var r workerexec.Result
	var runErr error
	if task.headed {
		r, runErr = h.Interactive.Run(execCtx, req)
	} else {
		r, runErr = workerexec.Run(execCtx, req)
	}
	if coalescer != nil {
		// Stop and wait for the background flush ticker before final flushAll
		// so there are no concurrent emit calls or goroutine leaks.
		coalescer.stop()
		if coalescer.stickyErr() != nil && ctx.Err() == nil {
			runErr = workerexec.ErrOutputCallback
		}
	}
	// A task's own deadline kills/reaps its process, not the live session.
	// Flush bytes already accepted by the coalescer before allowing its
	// timeout terminal through. Never resume delivery after authority loss.
	reapedTaskTimeout := ctx.Err() == nil && r.TimedOut && !r.FinishedAt.IsZero() && errors.Is(runErr, workerexec.ErrTimeout)
	if coalescer != nil && (runErr == nil || reapedTaskTimeout) {
		if flushErr := coalescer.flushAll(ctx); flushErr != nil {
			runErr = workerexec.ErrOutputCallback
		}
	}
	// A disconnected Runner can return a transport error before its cancel
	// branch wins the select. That is not a confirmed task failure. A missing
	// FinishedAt means no final Runner result was received and reaped; preserve
	// the unknown/interrupted state rather than manufacturing a PG terminal.
	if !r.Canceled && runErr != nil && r.FinishedAt.IsZero() &&
		(ctx.Err() != nil || r.Pid != 0 || !r.StartedAt.IsZero()) {
		return RunResult{}, errors.New("WORKER_AGENT_EXECUTION_INTERRUPTED")
	}
	if r.Canceled && ctx.Err() != nil {
		if errors.Is(context.Cause(ctx), errAuthorizedCancel) {
			return RunResult{Status: v2.TerminalStatus_CANCELLED, Failure: v2.FailureKind_TASK_CANCELLED}, nil
		}
		// Losing the session (or stopping the Agent) is not a durable operator
		// cancel intent. Keep interrupted execution unknown, not a fabricated
		// CANCELLED terminal that PostgreSQL cannot lawfully commit. A task's
		// own deadline leaves this parent context live and still yields
		// TIMED_OUT below. A result already completed before context loss is
		// retained because Run did not classify it as canceled.
		return RunResult{}, errors.New("WORKER_AGENT_EXECUTION_INTERRUPTED")
	}
	if errors.Is(runErr, workerexec.ErrOutputCallback) || errors.Is(runErr, workerexec.ErrOutputLimit) || errors.Is(runErr, workerexec.ErrStartedCallback) || errors.Is(runErr, workerexec.ErrContainment) {
		return RunResult{}, errors.New("WORKER_AGENT_EXECUTION_INCOMPLETE")
	}
	out := RunResult{ExitCode: exitCode(r), Stdout: r.Stdout, Stderr: r.Stderr}
	switch {
	case r.TimedOut:
		out.Status = v2.TerminalStatus_TIMED_OUT
		out.Failure = v2.FailureKind_DEADLINE_EXCEEDED
		out.ExitCode = nil
	case r.Canceled:
		out.Status = v2.TerminalStatus_CANCELLED
		out.Failure = v2.FailureKind_TASK_CANCELLED
		out.ExitCode = nil
	case runErr != nil:
		out.Status = v2.TerminalStatus_FAILED
		out.Failure = v2.FailureKind_RUNTIME_UNAVAILABLE
		if !r.StartedAt.IsZero() {
			out.Failure = v2.FailureKind_EXECUTION_FAILURE
		}
		if out.ExitCode != nil && *out.ExitCode == 0 {
			out.ExitCode = nil
		}
	case r.Success() || (req.DropExcessOutput && r.Outcome == workerexec.OutcomeExited && r.ExitCodeValid && r.ExitCode == 0 && !r.CallbackFailed && !r.TimedOut && !r.Canceled):
		out.Status = v2.TerminalStatus_SUCCEEDED
	default:
		out.Status = v2.TerminalStatus_FAILED
		out.Failure = v2.FailureKind_EXECUTION_FAILURE
		if out.ExitCode != nil && *out.ExitCode == 0 {
			out.ExitCode = nil
		}
	}
	return out, nil
}

// Only callers that have definitively not spawned a process may use this.
// Loss of network/lease authority is still unknown, never an operator cancel.
func prestartFailure(ctx context.Context, failure v2.FailureKind) (RunResult, error) {
	if ctx.Err() != nil {
		if errors.Is(context.Cause(ctx), errAuthorizedCancel) {
			return RunResult{Status: v2.TerminalStatus_CANCELLED, Failure: v2.FailureKind_TASK_CANCELLED}, nil
		}
		return RunResult{}, errors.New("WORKER_AGENT_EXECUTION_INTERRUPTED")
	}
	return RunResult{Status: v2.TerminalStatus_FAILED, Failure: failure}, nil
}

func exitCode(r workerexec.Result) *int64 {
	if r.SignalNo > 0 {
		n := -int64(r.SignalNo)
		return &n
	}
	if !r.ExitCodeValid {
		return nil
	}
	n := int64(r.ExitCode)
	return &n
}
func streamRecord(kind v2.StreamKind, data []byte) *v2.DataBatch {
	digest := sha256.Sum256(data)
	seq := uint64(0)
	return &v2.DataBatch{Stream: kind, Records: []*v2.StreamRecord{{Seq: &seq, Data: append([]byte(nil), data...), Sha256: hex.EncodeToString(digest[:])}}}
}

func streamEventRecord(data []byte, eventID string, seq uint64) *v2.DataBatch {
	digest := sha256.Sum256(data)
	id := eventID
	return &v2.DataBatch{Stream: v2.StreamKind_EVENT, Records: []*v2.StreamRecord{{Seq: &seq, Data: append([]byte(nil), data...), Sha256: hex.EncodeToString(digest[:]), EventId: &id}}}
}
func validateRunResult(r RunResult) error {
	bad := func() error { return errors.New("WORKER_AGENT_HANDLER_RESULT_INVALID") }
	if r.ExitCode != nil && (*r.ExitCode < math.MinInt32 || *r.ExitCode > math.MaxUint32) {
		return bad()
	}
	switch r.Status {
	case v2.TerminalStatus_SUCCEEDED:
		if r.ExitCode == nil || *r.ExitCode != 0 || r.Failure != v2.FailureKind_FAILURE_UNSPECIFIED {
			return bad()
		}
	case v2.TerminalStatus_FAILED:
		if r.Failure != v2.FailureKind_EXECUTION_FAILURE && r.Failure != v2.FailureKind_RUNTIME_UNAVAILABLE {
			return bad()
		}
		if r.ExitCode != nil && *r.ExitCode == 0 {
			return bad()
		}
	case v2.TerminalStatus_CANCELLED:
		if r.Failure != v2.FailureKind_TASK_CANCELLED || r.ExitCode != nil {
			return bad()
		}
	case v2.TerminalStatus_TIMED_OUT:
		if r.Failure != v2.FailureKind_DEADLINE_EXCEEDED || r.ExitCode != nil {
			return bad()
		}
	default:
		return bad()
	}
	return nil
}
