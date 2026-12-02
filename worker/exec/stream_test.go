package exec

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func streamingRequest(t *testing.T, script string) Request {
	t.Helper()
	root, _ := filepath.Abs("../..")
	python := resolveTestPython(root)
	return Request{Argv: []string{python, "-X", "utf8", "-c", script}, Dir: t.TempDir(),
		Env:            []string{"PATH=" + os.Getenv("PATH"), "TEMP=" + os.Getenv("TEMP"), "TMP=" + os.Getenv("TMP")},
		MaxOutputBytes: 1 << 20, Timeout: 10 * time.Second}
}

func TestStreamingOutputArrivesBeforeProcessExitAndPreservesOrder(t *testing.T) {
	head := make(chan struct{}, 1)
	var mu sync.Mutex
	var stdout, stderr []byte
	// A file handshake, not a sleep or a post-exit assertion, proves that the
	// callback delivered the head while the child was still waiting to exit.
	req := streamingRequest(t, "import os,sys,time;sys.stdout.buffer.write(b'head');sys.stdout.flush();sys.stderr.buffer.write(b'err');sys.stderr.flush();\nwhile not os.path.exists('release'): time.sleep(0.005)\nsys.stdout.buffer.write(b'tail');sys.stdout.flush()")
	req.OnStarted = func(int) error { return nil }
	req.OnOutput = func(_ context.Context, stream OutputStream, data []byte) error {
		mu.Lock()
		defer mu.Unlock()
		if stream == OutputStdout {
			stdout = append(stdout, data...)
		} else {
			stderr = append(stderr, data...)
		}
		if bytes.Equal(stdout, []byte("head")) {
			select {
			case head <- struct{}{}:
			default:
			}
		}
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	finished := make(chan struct{})
	var r Result
	var err error
	go func() { r, err = Run(ctx, req); close(finished) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-finished:
		case <-time.After(5 * time.Second):
			t.Error("stream child cleanup timed out")
		}
	})
	select {
	case <-head:
	case <-finished:
		t.Fatalf("child exited before head/release: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("live head callback never arrived")
	}
	select {
	case <-finished:
		t.Fatal("child exited before release handshake")
	default:
	}
	if err := os.WriteFile(filepath.Join(req.Dir, "release"), []byte("release"), 0600); err != nil {
		t.Fatal(err)
	}
	select {
	case <-finished:
	case <-time.After(5 * time.Second):
		t.Fatal("child did not finish after release")
	}
	if err != nil || !r.Success() {
		t.Fatalf("stream run err=%v result=%s", err, r)
	}
	mu.Lock()
	out, errout := append([]byte(nil), stdout...), append([]byte(nil), stderr...)
	mu.Unlock()
	if !bytes.Equal(out, []byte("headtail")) || !bytes.Equal(errout, []byte("err")) || r.StdoutBytes != 8 || r.StderrBytes != 3 || r.Stdout != nil || r.Stderr != nil {
		t.Fatalf("raw stream mismatch stdout=%q stderr=%q", out, errout)
	}
}

func TestStreamingCallbackFailureIsStableAndTerminates(t *testing.T) {
	terminated := make(chan struct{})
	req := streamingRequest(t, "import sys,time;sys.stdout.write('boom');sys.stdout.flush();time.sleep(30)")
	req.OnOutput = func(context.Context, OutputStream, []byte) error {
		close(terminated)
		return errors.New("private callback secret")
	}
	started := time.Now()
	r, err := Run(context.Background(), req)
	if !errors.Is(err, ErrOutputCallback) || r.Success() {
		t.Fatalf("callback error err=%v result=%s", err, r)
	}
	select {
	case <-terminated:
	case <-time.After(time.Second):
		t.Fatal("callback was not invoked")
	}
	if time.Since(started) > 5*time.Second {
		t.Fatal("callback failure did not terminate child promptly")
	}
}

func TestStreamingLimitIsNotSuccessAndDoesNotRetainSecondCopy(t *testing.T) {
	var total int
	req := streamingRequest(t, "import sys;sys.stdout.write('x'*8192)")
	req.MaxOutputBytes = 128
	req.OnOutput = func(_ context.Context, _ OutputStream, data []byte) error { total += len(data); return nil }
	r, err := Run(context.Background(), req)
	if !errors.Is(err, ErrOutputLimit) || r.Success() || !r.StdoutTruncated || r.Stdout != nil || total != 128 || r.StdoutBytes != 128 {
		t.Fatalf("stream limit err=%v result=%s total=%d", err, r, total)
	}
}

func TestStreamingOnStartedFailureNeverCallsOutput(t *testing.T) {
	var output int
	req := streamingRequest(t, "import sys;sys.stdout.write('must-not-stream');sys.stdout.flush()")
	req.OnStarted = func(int) error { return errors.New("private started secret") }
	req.OnOutput = func(context.Context, OutputStream, []byte) error { output++; return nil }
	r, err := Run(context.Background(), req)
	if !errors.Is(err, ErrStartedCallback) || output != 0 || !r.CallbackFailed || r.Success() {
		t.Fatalf("started gate err=%v output=%d", err, output)
	}
}

func TestStreamingAllowsHighOutputCapAndDropExcessOutputDoesNotFail(t *testing.T) {
	nonStream := streamingRequest(t, "import sys;sys.stdout.write('ok')")
	nonStream.MaxOutputBytes = MaxAllowedOutputBytes + 1
	if _, err := Run(context.Background(), nonStream); !errors.Is(err, ErrInvalidLimit) {
		t.Fatalf("non-streaming above MaxAllowedOutputBytes err=%v want ErrInvalidLimit", err)
	}

	var got []byte
	req := streamingRequest(t, "import sys;sys.stdout.write('ok')")
	req.MaxOutputBytes = 512 << 20
	req.OnOutput = func(_ context.Context, stream OutputStream, data []byte) error {
		if stream == OutputStdout {
			got = append(got, data...)
		}
		return nil
	}
	r, err := Run(context.Background(), req)
	if err != nil || !r.Success() || string(got) != "ok" {
		t.Fatalf("high streaming cap err=%v result=%s got=%q", err, r, got)
	}

	var streamed int
	dropReq := streamingRequest(t, "import sys;sys.stdout.write('a'*4096)")
	dropReq.MaxOutputBytes = 128
	dropReq.DropExcessOutput = true
	dropReq.OnOutput = func(_ context.Context, _ OutputStream, data []byte) error {
		streamed += len(data)
		return nil
	}
	dr, err := Run(context.Background(), dropReq)
	if err != nil || dr.ExitCode != 0 || !dr.ExitCodeValid || !dr.StdoutTruncated || streamed != 128 {
		t.Fatalf("drop excess output err=%v result=%s streamed=%d", err, dr, streamed)
	}
}
