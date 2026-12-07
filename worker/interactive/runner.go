package interactive

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"path/filepath"
	"sync"
	"time"

	workerexec "crawler-platform/contracts/worker/exec"
)

type transportConn interface {
	io.Reader
	io.WriteCloser
}
type CallerIdentity struct {
	PID, SessionID      uint32
	SID                 string
	Local, Impersonated bool
	RemoteClientName    string
}
type RunnerConfig struct {
	PipeName, RunnerID                 string
	Policy                             SessionPolicy
	AllowedCallerSIDs                  []string
	MaxConcurrentRuns                  int
	HandshakeTimeout, IdleWriteTimeout time.Duration
	Listen                             func(context.Context) (transportConn, CallerIdentity, error)
}
type Runner struct {
	cfg     RunnerConfig
	current SessionInfo
	sid     string
	runMu   sync.Mutex
}

const maxAllowedConcurrentRuns = 16

func (r *Runner) maxConcurrentRuns() int {
	if r.cfg.MaxConcurrentRuns <= 0 {
		return 1
	}
	return r.cfg.MaxConcurrentRuns
}

func New(cfg RunnerConfig) (*Runner, error) {
	if err := validateClientPipeName(cfg.PipeName); err != nil {
		return nil, err
	}
	if cfg.Policy.validate() != nil || len(cfg.AllowedCallerSIDs) == 0 {
		return nil, ErrCallerDenied
	}
	for _, sid := range cfg.AllowedCallerSIDs {
		if !looksLikeSID(sid) {
			return nil, ErrCallerDenied
		}
	}
	if cfg.MaxConcurrentRuns < 0 || cfg.MaxConcurrentRuns > maxAllowedConcurrentRuns {
		return nil, ErrRequestDenied
	}
	if cfg.HandshakeTimeout < 0 || cfg.HandshakeTimeout > time.Minute || cfg.IdleWriteTimeout < 0 || cfg.IdleWriteTimeout > time.Minute {
		return nil, ErrProtocol
	}
	sid, id, err := currentIdentity()
	if err != nil {
		return nil, err
	}
	sessions, err := enumerateSessions()
	if err != nil {
		return nil, err
	}
	selected, err := selectSession(sessions, cfg.Policy, id, sid)
	if err != nil {
		return nil, err
	}
	cfg.AllowedCallerSIDs = append([]string(nil), cfg.AllowedCallerSIDs...)
	cfg.Policy = cfg.Policy.clone()
	return &Runner{cfg: cfg, current: selected, sid: sid}, nil
}
func (r *Runner) Session() SessionInfo { return r.current }
func (r *Runner) Run(ctx context.Context) error {
	if ctx == nil {
		return ErrProtocol
	}
	if !r.runMu.TryLock() {
		return ErrRequestDenied
	}
	defer r.runMu.Unlock()
	listen := r.cfg.Listen
	if listen == nil {
		server, err := newPipeServer(r.cfg)
		if err != nil {
			return err
		}
		defer server.Close()
		listen = server.Accept
	}
	maxRuns := r.maxConcurrentRuns()
	if maxRuns == 1 {
		for {
			conn, id, err := listen(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if errors.Is(err, ErrCallerDenied) {
					continue
				}
				timer := time.NewTimer(10 * time.Millisecond)
				select {
				case <-timer.C:
				case <-ctx.Done():
					timer.Stop()
					return ctx.Err()
				}
				continue
			}
			err = r.serve(ctx, conn, id)
			if errors.Is(err, errRunnerReapTimeout) {
				return err
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
		}
	}
	runCtx, cancelRuns := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() {
		cancelRuns()
		wg.Wait()
	}()
	sem := make(chan struct{}, maxRuns)
	fatal := make(chan error, 1)
	for {
		select {
		case err := <-fatal:
			return err
		case sem <- struct{}{}:
		case <-runCtx.Done():
			select {
			case err := <-fatal:
				return err
			default:
				return ctx.Err()
			}
		}
		conn, id, err := listen(runCtx)
		if err != nil {
			<-sem
			select {
			case ferr := <-fatal:
				return ferr
			default:
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if errors.Is(err, ErrCallerDenied) {
				continue
			}
			timer := time.NewTimer(10 * time.Millisecond)
			select {
			case <-timer.C:
			case ferr := <-fatal:
				timer.Stop()
				return ferr
			case <-runCtx.Done():
				timer.Stop()
				select {
				case ferr := <-fatal:
					return ferr
				default:
					return ctx.Err()
				}
			}
			continue
		}
		wg.Add(1)
		go func(c transportConn, cid CallerIdentity) {
			defer func() {
				<-sem
				wg.Done()
			}()
			if err := r.serve(runCtx, c, cid); errors.Is(err, errRunnerReapTimeout) {
				select {
				case fatal <- err:
				default:
				}
				cancelRuns()
			}
		}(conn, id)
	}
}

var errRunnerReapTimeout = errors.New("RUNNER_REAP_TIMEOUT")

type runnerEvent struct {
	kind string
	body []byte
	err  error
}

func readRunnerEvents(ctx context.Context, conn transportConn) <-chan runnerEvent {
	out := make(chan runnerEvent, 1)
	go func() {
		defer close(out)
		for {
			k, b, err := ReadFrame(conn)
			select {
			case out <- runnerEvent{k, b, err}:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	return out
}
func (r *Runner) serve(ctx context.Context, conn transportConn, id CallerIdentity) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer conn.Close()
	watcher := make(chan struct{})
	defer close(watcher)
	go func() {
		select {
		case <-ctx.Done():
			_ = conn.Close()
		case <-watcher:
		}
	}()
	if !id.Local || id.RemoteClientName != "" || id.Impersonated {
		return ErrCallerDenied
	}
	allowed := false
	for _, sid := range r.cfg.AllowedCallerSIDs {
		if equalSIDStrings(sid, id.SID) {
			allowed = true
		}
	}
	if !allowed {
		return ErrCallerDenied
	}
	events := readRunnerEvents(ctx, conn)
	next := func(timeout time.Duration) (runnerEvent, error) {
		select {
		case e, ok := <-events:
			if !ok {
				return e, io.EOF
			}
			return e, e.err
		case <-time.After(timeout):
			return runnerEvent{}, ErrProtocol
		case <-ctx.Done():
			return runnerEvent{}, ctx.Err()
		}
	}
	first, err := next(positive(r.cfg.HandshakeTimeout, 5*time.Second))
	if err != nil || first.kind != KindHello {
		return ErrProtocol
	}
	var hello HelloFrame
	if DecodeBody(first.body, &hello) != nil || hello.ProtocolVersion != ProtocolVersion || !validNonce(hello.Nonce) {
		return ErrProtocol
	}
	ready := ReadyFrame{ProtocolVersion: ProtocolVersion, Nonce: hello.Nonce, SessionID: r.current.SessionID, RunnerPID: currentPID(), SessionInteractive: true, MaxMessageBytes: MaxMessageBytes, MaxConcurrentRuns: uint32(r.maxConcurrentRuns()), AcceptedInteractive: true}
	if err = writeFrame(conn, KindReady, ready); err != nil {
		return err
	}
	event, err := next(positive(r.cfg.HandshakeTimeout, 5*time.Second))
	if err != nil || event.kind != KindRequest {
		return ErrProtocol
	}
	var request RequestFrame
	if DecodeBody(event.body, &request) != nil || validateRequest(request, r.current.SessionID) != nil {
		_ = writeFrame(conn, KindReject, RejectFrame{RequestID: request.RequestID, Code: "RUNNER_REQUEST_POLICY_DENIED"})
		return ErrRequestDenied
	}
	// Handshake is complete: disable the server idle read timeout so silent
	// headed runs rely on ctx, process Timeout, and deliver's IdleWriteTimeout
	// rather than killing quiet children after idlePipeReadTimeout (60s).
	if rt, ok := conn.(interface{ SetReadTimeout(time.Duration) }); ok {
		rt.SetReadTimeout(0)
	}
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	ack := make(chan DeliveryAckFrame, 1)
	finished := make(chan struct{})
	var result workerexec.Result
	var runErr error
	var delivery sync.Mutex
	var seq uint64
	deliver := func(kind string, body any, number uint64) error {
		if err := writeFrame(conn, kind, body); err != nil {
			return err
		}
		timer := time.NewTimer(positive(r.cfg.IdleWriteTimeout, 15*time.Second))
		defer timer.Stop()
		select {
		case a := <-ack:
			if a.RequestID != request.RequestID || a.Kind != kind || a.Seq != number {
				return ErrProtocol
			}
			return nil
		case <-timer.C:
			return ErrDeliveryFailed
		case <-runCtx.Done():
			return runCtx.Err()
		}
	}
	req := workerexec.Request{Argv: request.Argv, Dir: request.Dir, Env: request.Env, Stdin: request.Stdin, Timeout: time.Duration(request.TimeoutMS) * time.Millisecond, MaxOutputBytes: request.MaxOutput, DropExcessOutput: request.DropExcessOutput}
	req.OnStarted = func(pid int) error {
		delivery.Lock()
		defer delivery.Unlock()
		return deliver(KindStarted, StartedFrame{RequestID: request.RequestID, PID: uint32(pid)}, 0)
	}
	// Even completed-output callers use bounded per-frame IPC delivery.
	req.OnOutput = func(_ context.Context, stream workerexec.OutputStream, data []byte) error {
		delivery.Lock()
		defer delivery.Unlock()
		seq++
		if seq > MaxChunksPerRun {
			return ErrFrameBudget
		}
		return deliver(KindChunk, ChunkFrame{RequestID: request.RequestID, Seq: seq, Stream: string(stream), Data: append([]byte(nil), data...)}, seq)
	}
	go func() { result, runErr = workerexec.Run(runCtx, req); close(finished) }()
	defer func() {
		stop()
		_ = conn.Close()
		select {
		case <-finished:
		case <-time.After(5 * time.Second):
		}
	}()
	for {
		select {
		case <-finished:
			j := ResultToJSON(result)
			if err := writeFrame(conn, KindFinished, FinishedFrame{RequestID: request.RequestID, Error: execCode(runErr), Result: &j}); err != nil {
				return err
			}
			// DisconnectNamedPipe discards unread buffered bytes. A completed
			// Write is not proof that the client consumed RUN_FINISHED. Keep
			// the connection until its bound final ACK (or peer close/timeout).
			// This uses the existing DELIVERY_ACK frame, not task/PG authority.
			// A legacy client closes after reading FINISHED; EOF is not an ACK,
			// but still releases this already-reaped run without re-execution.
			finalWait := time.NewTimer(positive(r.cfg.IdleWriteTimeout, 15*time.Second))
			defer finalWait.Stop()
			for {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-finalWait.C:
					return ErrDeliveryFailed
				case e, ok := <-events:
					if !ok || e.err != nil {
						return ErrDeliveryFailed
					}
					if e.kind == KindCancel {
						var c CancelFrame
						if DecodeBody(e.body, &c) != nil || c.RequestID != request.RequestID {
							return ErrProtocol
						}
						// A racing late cancel cannot change a reaped result.
						continue
					}
					var a DeliveryAckFrame
					if e.kind != KindDeliveryAck || DecodeBody(e.body, &a) != nil ||
						a.RequestID != request.RequestID || a.Kind != KindFinished || a.Seq != 0 {
						return ErrProtocol
					}
					return nil
				}
			}
		case e, ok := <-events:
			if !ok || e.err != nil {
				stop()
				select {
				case <-finished:
					return ErrDeliveryFailed
				case <-time.After(5 * time.Second):
					return errRunnerReapTimeout
				}
			}
			switch e.kind {
			case KindDeliveryAck:
				var a DeliveryAckFrame
				if DecodeBody(e.body, &a) != nil || a.RequestID != request.RequestID {
					return ErrProtocol
				}
				select {
				case ack <- a:
				default:
					return ErrProtocol
				}
			case KindCancel:
				var c CancelFrame
				if DecodeBody(e.body, &c) != nil || c.RequestID != request.RequestID {
					return ErrProtocol
				}
				stop()
			default:
				return ErrProtocol
			}
		case <-ctx.Done():
			stop()
			select {
			case <-finished:
				return ctx.Err()
			case <-time.After(5 * time.Second):
				return errRunnerReapTimeout
			}
		}
	}
}

func validateRequest(r RequestFrame, _ uint32) error {
	maxOut := workerexec.MaxAllowedOutputBytes
	if r.Streaming {
		maxOut = workerexec.MaxAllowedStreamingOutputBytes
	}
	if r.RequestID < MinRequestID || r.RequestID > MaxRequestID || !r.Interactive || r.Session != "interactive" || len(r.Argv) == 0 || len(r.Argv) > MaxArgvCount || !filepath.IsAbs(r.Argv[0]) || !filepath.IsAbs(r.Dir) || len(r.Env) > MaxEnvCount || len(r.Stdin) > MaxStdinFrameBytes || r.TimeoutMS <= 0 || r.TimeoutMS > 86400000 || r.MaxOutput < 0 || r.MaxOutput > maxOut {
		return ErrRequestDenied
	}
	for _, s := range r.Argv {
		if len(s) > MaxArgLength {
			return ErrRequestDenied
		}
	}
	for _, s := range r.Env {
		if len(s) > MaxEnvPairLength {
			return ErrRequestDenied
		}
	}
	return nil
}
func writeFrame(conn transportConn, kind string, body any) error {
	raw, err := MarshalFrame(kind, body)
	if err != nil {
		return err
	}
	for len(raw) > 0 {
		n, e := conn.Write(raw)
		if e != nil {
			return e
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		raw = raw[n:]
	}
	return nil
}
func newNonce() (string, error) {
	var p [16]byte
	if _, err := rand.Read(p[:]); err != nil {
		return "", ErrProtocol
	}
	return hex.EncodeToString(p[:]), nil
}
func validNonce(s string) bool {
	if len(s) != 32 {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}
func positive(d, fallback time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return fallback
}
func ResultToJSON(r workerexec.Result) ResultJSON {
	return ResultJSON{PID: uint32(r.Pid), Outcome: string(r.Outcome), ExitCode: r.ExitCode, ExitCodeValid: r.ExitCodeValid, Signal: r.Signal, SignalNo: r.SignalNo, CoreDumped: r.CoreDumped, Terminated: r.Terminated, Stdout: r.Stdout, Stderr: r.Stderr, StdoutTruncated: r.StdoutTruncated, StderrTruncated: r.StderrTruncated, StdoutBytes: r.StdoutBytes, StderrBytes: r.StderrBytes, CallbackFailed: r.CallbackFailed, TimedOut: r.TimedOut, Canceled: r.Canceled, StartedAt: FormatTime(r.StartedAt), FinishedAt: FormatTime(r.FinishedAt)}
}
func ResultFromJSON(j ResultJSON) (workerexec.Result, error) {
	start, err := ParseTime(j.StartedAt)
	if err != nil {
		return workerexec.Result{}, err
	}
	finish, err := ParseTime(j.FinishedAt)
	if err != nil {
		return workerexec.Result{}, err
	}
	return workerexec.Result{Pid: int(j.PID), Outcome: workerexec.Outcome(j.Outcome), ExitCode: j.ExitCode, ExitCodeValid: j.ExitCodeValid, Signal: j.Signal, SignalNo: j.SignalNo, CoreDumped: j.CoreDumped, Terminated: j.Terminated, Stdout: j.Stdout, Stderr: j.Stderr, StdoutTruncated: j.StdoutTruncated, StderrTruncated: j.StderrTruncated, StdoutBytes: j.StdoutBytes, StderrBytes: j.StderrBytes, CallbackFailed: j.CallbackFailed, TimedOut: j.TimedOut, Canceled: j.Canceled, StartedAt: start, FinishedAt: finish}, nil
}
func execCode(err error) string {
	if err == nil {
		return ""
	}
	for _, known := range []error{workerexec.ErrTimeout, workerexec.ErrCanceled, workerexec.ErrOutputCallback, workerexec.ErrStartedCallback, workerexec.ErrOutputLimit, workerexec.ErrContainment, workerexec.ErrStartFailed, workerexec.ErrWaitFailed} {
		if errors.Is(err, known) {
			return known.Error()
		}
	}
	return "RUNNER_EXEC_FAILED"
}
