//go:build windows

package interactive

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	workerexec "crawler-platform/contracts/worker/exec"
)

func TestMain(m *testing.M) {
	root, _ := filepath.Abs("../../.cache/s3-interactive-tests")
	if os.MkdirAll(root, 0700) != nil {
		os.Exit(2)
	}
	_ = os.Setenv("TMP", root)
	_ = os.Setenv("TEMP", root)
	_ = os.Setenv("TMPDIR", root)
	os.Exit(m.Run())
}
func TestOwnedRunnerChild(t *testing.T) {
	switch os.Getenv("CRAWLER_RUNNER_HELPER") {
	case "output":
		fmt.Fprint(os.Stdout, "runner-out")
		fmt.Fprint(os.Stderr, "runner-err")
		os.Exit(7)
	case "sleep":
		fmt.Fprint(os.Stdout, "runner-head")
		time.Sleep(30 * time.Second)
		os.Exit(0)
	case "quiet":
		time.Sleep(350 * time.Millisecond)
		fmt.Fprint(os.Stdout, "quiet-ok")
		os.Exit(0)
	}
}
func runnerRequest(t *testing.T, mode string) workerexec.Request {
	t.Helper()
	return workerexec.Request{Argv: []string{os.Args[0], "-test.run=^TestOwnedRunnerChild$"}, Dir: t.TempDir(), Env: append(os.Environ(), "CRAWLER_RUNNER_HELPER="+mode), Timeout: 5 * time.Second, MaxOutputBytes: 1 << 20}
}
func memoryRunnerClient(t *testing.T) (*Client, <-chan error) {
	t.Helper()
	sid, _, err := currentIdentity()
	if err != nil {
		t.Fatal(err)
	}
	serverConn, clientConn := net.Pipe()
	r := &Runner{cfg: RunnerConfig{AllowedCallerSIDs: []string{sid}, IdleWriteTimeout: time.Second}, current: SessionInfo{SessionID: 1, State: SessionActive, Interactive: true}}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.serve(ctx, serverConn, CallerIdentity{SID: sid, Local: true}) }()
	t.Cleanup(func() {
		cancel()
		_ = clientConn.Close()
		_ = serverConn.Close()
		select {
		case e := <-done:
			done <- e
		case <-time.After(3 * time.Second):
			t.Error("runner cleanup hung")
		}
	})
	c, err := NewClient(ClientConfig{PipeName: `\\.\pipe\crawler-test`, ExpectedRunnerSID: sid, CancelWaitTimeout: time.Second, Dial: func(context.Context) (transportConn, uint32, error) { return clientConn, 0, nil }})
	if err != nil {
		t.Fatal(err)
	}
	return c, done
}
func TestRunnerClientRawStreamsAndRealExit(t *testing.T) {
	c, _ := memoryRunnerClient(t)
	started := 0
	req := runnerRequest(t, "output")
	req.OnStarted = func(int) error { started++; return nil }
	r, err := c.Run(context.Background(), req)
	if err != nil || r.ExitCode != 7 || !r.ExitCodeValid || string(r.Stdout) != "runner-out" || string(r.Stderr) != "runner-err" || started != 1 {
		t.Fatalf("Runner result err=%v status=%s out=%q stderr=%q", err, r, r.Stdout, r.Stderr)
	}
}
func TestRunnerStartedFailureNeverDeliversOutput(t *testing.T) {
	c, _ := memoryRunnerClient(t)
	req := runnerRequest(t, "sleep")
	var output atomic.Int32
	req.OnStarted = func(int) error { return errors.New("private callback failure") }
	req.OnOutput = func(context.Context, workerexec.OutputStream, []byte) error { output.Add(1); return nil }
	r, err := c.Run(context.Background(), req)
	if !errors.Is(err, workerexec.ErrStartedCallback) || output.Load() != 0 || !r.CallbackFailed || r.Success() {
		t.Fatalf("started gate err=%v output=%d result=%s", err, output.Load(), r)
	}
}
func TestRunnerOutputFailureReapsBeforeReturn(t *testing.T) {
	c, _ := memoryRunnerClient(t)
	req := runnerRequest(t, "sleep")
	req.OnOutput = func(context.Context, workerexec.OutputStream, []byte) error { return errors.New("disk failure") }
	start := time.Now()
	r, err := c.Run(context.Background(), req)
	if !errors.Is(err, workerexec.ErrOutputCallback) || !r.CallbackFailed || time.Since(start) > 3*time.Second || r.FinishedAt.IsZero() {
		t.Fatalf("output failure did not reap: %v result=%s", err, r)
	}
}
func TestRunnerCancellationWaitsForReap(t *testing.T) {
	c, _ := memoryRunnerClient(t)
	req := runnerRequest(t, "sleep")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req.OnOutput = func(context.Context, workerexec.OutputStream, []byte) error { cancel(); return nil }
	r, err := c.Run(ctx, req)
	if !errors.Is(err, workerexec.ErrCanceled) || !r.Canceled || r.FinishedAt.IsZero() {
		t.Fatalf("cancel returned before finished/reap: %v %s", err, r)
	}
}
func TestRunnerDeliveryBackpressureWaitsForCallback(t *testing.T) {
	c, _ := memoryRunnerClient(t)
	req := runnerRequest(t, "output")
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	finished := make(chan struct{})
	req.OnOutput = func(ctx context.Context, _ workerexec.OutputStream, _ []byte) error {
		select {
		case entered <- struct{}{}:
		default:
		}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	var r workerexec.Result
	var err error
	go func() { r, err = c.Run(context.Background(), req); close(finished) }()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("output did not enter callback")
	}
	select {
	case <-finished:
		t.Fatal("Runner passed unfinished delivery callback")
	case <-time.After(40 * time.Millisecond):
	}
	close(release)
	select {
	case <-finished:
	case <-time.After(2 * time.Second):
		t.Fatal("Runner did not finish after ACK")
	}
	if err != nil || r.Stdout != nil || r.Stderr != nil || r.StdoutBytes != 10 || r.StderrBytes != 10 {
		t.Fatalf("stream counts/body duplicated: %v %s counts=%d/%d", err, r, r.StdoutBytes, r.StderrBytes)
	}
}
func TestRunnerSessionPolicyRejectsAbsentAndSessionZero(t *testing.T) {
	p := SessionPolicy{AllowedSessionIDs: []uint32{0, 2}, AllowedUserSIDs: []string{"S-1-5-18"}, AllowDisconnected: true}
	if _, err := selectSession(nil, p, 2, "S-1-5-18"); !errors.Is(err, ErrNoSessionAvailable) {
		t.Fatal("absent session allowed")
	}
	if _, err := selectSession([]SessionInfo{{SessionID: 0, State: SessionActive, Interactive: true}}, p, 0, "S-1-5-18"); err == nil {
		t.Fatal("Session0 allowed as interactive")
	}
	if _, err := selectSession([]SessionInfo{{SessionID: 2, State: SessionDisconnected, Interactive: true}}, p, 2, "S-1-5-18"); err != nil {
		t.Fatal("explicit existing disconnected Session rejected")
	}
	if selected, err := selectSession([]SessionInfo{{SessionID: 2, State: SessionDisconnected, WinStation: "", Interactive: false}}, p, 2, "S-1-5-18"); err != nil || selected.SessionID != 2 {
		t.Fatalf("current explicitly allowed disconnected Session with empty WTS station rejected: %+v %v", selected, err)
	}
	if _, err := selectSession([]SessionInfo{{SessionID: 2, State: SessionDisconnected, WinStation: "Service-0x0", Interactive: false}}, p, 2, "S-1-5-18"); !errors.Is(err, ErrNoSessionAvailable) {
		t.Fatal("non-empty non-interactive station allowed")
	}
	if _, err := selectSession([]SessionInfo{{SessionID: 2, State: SessionActive}}, p, 2, "S-1-5-18"); !errors.Is(err, ErrNoSessionAvailable) {
		t.Fatal("active unnamed station allowed")
	}
	dynamic := p.clone()
	dynamic.AllowedSessionIDs = nil
	if _, err := selectSession([]SessionInfo{{SessionID: 2, State: SessionDisconnected}}, dynamic, 2, "S-1-5-18"); !errors.Is(err, ErrNoSessionAvailable) {
		t.Fatal("unnamed disconnected session accepted without explicit ID")
	}
}
func TestRunnerProtocolRejectsUnknownDuplicateAndOversize(t *testing.T) {
	if DecodeBody([]byte(`{"request_id":1,"request_id":2}`), new(CancelFrame)) == nil || DecodeBody([]byte(`{"request_id":1,"secret":true}`), new(CancelFrame)) == nil {
		t.Fatal("unknown/duplicate local frame accepted")
	}
	if _, _, err := ReadFrame(bytes.NewReader([]byte{0xff, 0xff, 0xff, 0xff})); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatal("oversize allocated body")
	}
	if _, err := NewClient(ClientConfig{PipeName: `\\remote\pipe\crawler-test`, ExpectedRunnerSID: "S-1-5-18"}); err == nil {
		t.Fatal("remote Runner accepted")
	}
}
func TestRunnerNativePipeIdentityAndExecution(t *testing.T) {
	sid, session, err := currentIdentity()
	if err != nil {
		t.Fatal(err)
	}
	if session == 0 {
		t.Skip("no existing user Session; native Runner must refuse Session0")
	}
	nonce, err := newNonce()
	if err != nil {
		t.Fatal(err)
	}
	cfg := RunnerConfig{PipeName: `\\.\pipe\crawler-owned-` + nonce, Policy: SessionPolicy{AllowedSessionIDs: []uint32{session}, AllowedUserSIDs: []string{sid}, AllowDisconnected: true}, AllowedCallerSIDs: []string{sid}}
	r, err := New(cfg)
	if err != nil {
		t.Fatalf("existing Session Runner initialization: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("native pipe Runner did not stop")
		}
	}()
	c, err := NewClient(ClientConfig{PipeName: cfg.PipeName, ExpectedRunnerSID: sid, ConnectTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	result, err := c.Run(context.Background(), runnerRequest(t, "output"))
	if err != nil || result.ExitCode != 7 || string(result.Stdout) != "runner-out" {
		t.Fatalf("actual Windows pipe execution: %v %s", err, result)
	}
	bad, err := NewClient(ClientConfig{PipeName: cfg.PipeName, ExpectedRunnerSID: "S-1-5-19", ConnectTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = bad.Run(context.Background(), runnerRequest(t, "output")); err == nil {
		t.Fatal("wrong RunnerSID was not rejected")
	}
}

func TestRunnerKeepsFinishedConnectionUntilFinalAck(t *testing.T) {
	sid, _, err := currentIdentity()
	if err != nil {
		t.Fatal(err)
	}
	serverConn, clientConn := net.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	defer clientConn.Close()
	r := &Runner{cfg: RunnerConfig{AllowedCallerSIDs: []string{sid}, IdleWriteTimeout: time.Second}, current: SessionInfo{SessionID: 1, Interactive: true}}
	done := make(chan error, 1)
	go func() { done <- r.serve(ctx, serverConn, CallerIdentity{SID: sid, Local: true}) }()
	defer serverConn.Close()
	nonce, err := newNonce()
	if err != nil {
		t.Fatal(err)
	}
	if err := writeFrame(clientConn, KindHello, HelloFrame{ProtocolVersion: ProtocolVersion, Nonce: nonce}); err != nil {
		t.Fatal(err)
	}
	if kind, _, err := ReadFrame(clientConn); err != nil || kind != KindReady {
		t.Fatalf("ready kind=%s err=%v", kind, err)
	}
	req := runnerRequest(t, "output")
	if err := writeFrame(clientConn, KindRequest, RequestFrame{RequestID: 1, Argv: req.Argv, Dir: req.Dir, Env: req.Env,
		TimeoutMS: req.Timeout.Milliseconds(), MaxOutput: req.MaxOutputBytes, Interactive: true, Session: "interactive"}); err != nil {
		t.Fatal(err)
	}
	for {
		kind, raw, err := ReadFrame(clientConn)
		if err != nil {
			t.Fatal(err)
		}
		if kind == KindFinished {
			var final FinishedFrame
			if DecodeBody(raw, &final) != nil || final.Result == nil || final.Result.ExitCode != 7 {
				t.Fatal("real child result missing")
			}
			// Force the vulnerable scheduling window: the child is reaped and
			// FINISHED was written, but its consumer hasn't confirmed it yet.
			select {
			case err := <-done:
				t.Fatalf("Runner disconnected before final delivery ACK: %v", err)
			case <-time.After(50 * time.Millisecond):
			}
			if err := writeFrame(clientConn, KindDeliveryAck, DeliveryAckFrame{RequestID: 1, Kind: KindFinished}); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(time.Second):
				t.Fatal("final ACK did not release Runner")
			}
			return
		}
		ack := DeliveryAckFrame{RequestID: 1, Kind: kind}
		if kind == KindChunk {
			var chunk ChunkFrame
			if DecodeBody(raw, &chunk) != nil {
				t.Fatal("chunk decode")
			}
			ack.Seq = chunk.Seq
		} else if kind != KindStarted {
			t.Fatalf("unexpected frame %s", kind)
		}
		if err := writeFrame(clientConn, KindDeliveryAck, ack); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRunnerStreamingHighCapAndDropExcessOutput(t *testing.T) {
	dir := t.TempDir()
	nonStreamFrame := RequestFrame{
		RequestID: 1, Argv: []string{os.Args[0]}, Dir: dir, TimeoutMS: 5000,
		MaxOutput: workerexec.MaxAllowedOutputBytes + 1, Interactive: true, Session: "interactive", Streaming: false,
	}
	if err := validateRequest(nonStreamFrame, 1); !errors.Is(err, ErrRequestDenied) {
		t.Fatalf("non-streaming oversize frame err=%v want ErrRequestDenied", err)
	}
	streamFrame := nonStreamFrame
	streamFrame.Streaming = true
	streamFrame.MaxOutput = 512 << 20
	streamFrame.DropExcessOutput = true
	if err := validateRequest(streamFrame, 1); err != nil {
		t.Fatalf("streaming high-cap frame rejected: %v", err)
	}

	c, _ := memoryRunnerClient(t)
	req := runnerRequest(t, "output")
	req.MaxOutputBytes = 4
	req.DropExcessOutput = true
	var got []byte
	req.OnOutput = func(_ context.Context, stream workerexec.OutputStream, data []byte) error {
		if stream == workerexec.OutputStdout {
			got = append(got, data...)
		}
		return nil
	}
	r, err := c.Run(context.Background(), req)
	if err != nil || !r.StdoutTruncated || r.ExitCode != 7 || !r.ExitCodeValid || string(got) != "runn" {
		t.Fatalf("runner drop-excess err=%v result=%s got=%q", err, r, got)
	}
}

func TestRunnerClientIgnoresLateChunkAfterCancelWithoutCallbackError(t *testing.T) {
	sid, _, err := currentIdentity()
	if err != nil {
		t.Fatal(err)
	}
	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()

	serverErr := make(chan error, 1)
	go func() {
		kind, body, err := ReadFrame(serverConn)
		if err != nil || kind != KindHello {
			serverErr <- fmt.Errorf("hello kind=%s err=%v", kind, err)
			return
		}
		var hello HelloFrame
		if err := DecodeBody(body, &hello); err != nil {
			serverErr <- err
			return
		}
		if err := writeFrame(serverConn, KindReady, ReadyFrame{
			ProtocolVersion: ProtocolVersion, Nonce: hello.Nonce, SessionID: 1, RunnerPID: currentPID(),
			SessionInteractive: true, MaxMessageBytes: MaxMessageBytes, MaxConcurrentRuns: 1, AcceptedInteractive: true,
		}); err != nil {
			serverErr <- err
			return
		}
		kind, body, err = ReadFrame(serverConn)
		if err != nil || kind != KindRequest {
			serverErr <- fmt.Errorf("request kind=%s err=%v", kind, err)
			return
		}
		var req RequestFrame
		if err := DecodeBody(body, &req); err != nil {
			serverErr <- err
			return
		}
		if err := writeFrame(serverConn, KindStarted, StartedFrame{RequestID: req.RequestID, PID: 4242}); err != nil {
			serverErr <- err
			return
		}
		if kind, _, err = ReadFrame(serverConn); err != nil || kind != KindDeliveryAck {
			serverErr <- fmt.Errorf("started ack kind=%s err=%v", kind, err)
			return
		}
		if err := writeFrame(serverConn, KindChunk, ChunkFrame{RequestID: req.RequestID, Seq: 1, Stream: "STDOUT", Data: []byte("before-cancel")}); err != nil {
			serverErr <- err
			return
		}
		if kind, _, err = ReadFrame(serverConn); err != nil || kind != KindDeliveryAck {
			serverErr <- fmt.Errorf("chunk1 ack kind=%s err=%v", kind, err)
			return
		}
		if kind, _, err = ReadFrame(serverConn); err != nil || kind != KindCancel {
			serverErr <- fmt.Errorf("cancel kind=%s err=%v", kind, err)
			return
		}
		// Simulate a racing chunk emitted by the runner after client already sent KindCancel.
		if err := writeFrame(serverConn, KindChunk, ChunkFrame{RequestID: req.RequestID, Seq: 2, Stream: "STDOUT", Data: []byte("late-after-cancel")}); err != nil {
			serverErr <- err
			return
		}
		now := time.Now().UTC()
		resJSON := ResultToJSON(workerexec.Result{
			Pid: 4242, Outcome: workerexec.OutcomeExited, Canceled: true,
			StartedAt: now.Add(-100 * time.Millisecond), FinishedAt: now,
		})
		if err := writeFrame(serverConn, KindFinished, FinishedFrame{RequestID: req.RequestID, Error: workerexec.ErrCanceled.Error(), Result: &resJSON}); err != nil {
			serverErr <- err
			return
		}
		_, _, _ = ReadFrame(serverConn)
		serverErr <- nil
	}()

	c, err := NewClient(ClientConfig{
		PipeName: `\\.\pipe\crawler-cancel-chunk-test`, ExpectedRunnerSID: sid, CancelWaitTimeout: time.Second,
		Dial: func(context.Context) (transportConn, uint32, error) { return clientConn, 0, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var callsAfterCancel atomic.Int32
	req := runnerRequest(t, "sleep")
	req.OnOutput = func(outCtx context.Context, _ workerexec.OutputStream, data []byte) error {
		if outCtx.Err() != nil {
			callsAfterCancel.Add(1)
			return outCtx.Err()
		}
		if string(data) == "before-cancel" {
			cancel()
		}
		return nil
	}
	r, err := c.Run(ctx, req)
	if !errors.Is(err, workerexec.ErrCanceled) || !r.Canceled || r.CallbackFailed {
		t.Fatalf("late chunk after cancel misclassified: err=%v result=%+v", err, r)
	}
	if callsAfterCancel.Load() != 0 {
		t.Fatalf("OnOutput invoked %d times with canceled context", callsAfterCancel.Load())
	}
	if sErr := <-serverErr; sErr != nil {
		t.Fatalf("mock runner protocol error: %v", sErr)
	}
}

func TestRunnerNativePipeQuietTaskSurvivesPastIdleReadTimeout(t *testing.T) {
	sid, session, err := currentIdentity()
	if err != nil {
		t.Fatal(err)
	}
	if session == 0 {
		t.Skip("no existing user Session; native Runner must refuse Session0")
	}
	prevTimeout := idlePipeReadTimeout
	idlePipeReadTimeout = 100 * time.Millisecond
	t.Cleanup(func() { idlePipeReadTimeout = prevTimeout })

	nonce, err := newNonce()
	if err != nil {
		t.Fatal(err)
	}
	cfg := RunnerConfig{
		PipeName:          `\\.\pipe\crawler-quiet-` + nonce,
		Policy:            SessionPolicy{AllowedSessionIDs: []uint32{session}, AllowedUserSIDs: []string{sid}, AllowDisconnected: true},
		AllowedCallerSIDs: []string{sid},
		HandshakeTimeout:  2 * time.Second,
		IdleWriteTimeout:  2 * time.Second,
	}
	r, err := New(cfg)
	if err != nil {
		t.Fatalf("Runner initialization: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("native pipe Runner did not stop")
		}
	}()
	c, err := NewClient(ClientConfig{PipeName: cfg.PipeName, ExpectedRunnerSID: sid, ConnectTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	// The "quiet" helper emits nothing for 350ms (>3x idlePipeReadTimeout=100ms),
	// verifying that clearing readTimeout after KindRequest keeps quiet headed runs alive.
	req := runnerRequest(t, "quiet")
	req.Timeout = 5 * time.Second
	result, err := c.Run(context.Background(), req)
	if err != nil || !result.Success() || string(result.Stdout) != "quiet-ok" {
		t.Fatalf("quiet headed task killed or failed past idle read timeout: err=%v res=%s stdout=%q stderr=%q",
			err, result, result.Stdout, result.Stderr)
	}
}
