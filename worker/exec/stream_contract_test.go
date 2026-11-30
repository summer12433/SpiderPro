package exec

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// These deterministic Writer-level contracts cover the already-open gate path
// as well as the waiting path. A fast child alone does not exercise both.
func TestStreamingCaptureResolvedGateDeniesOutput(t *testing.T) {
	for _, canceled := range []bool{false, true} {
		ctx, cancel := context.WithCancel(context.Background())
		if canceled {
			cancel()
		}
		gate := make(chan struct{})
		close(gate)
		var allowed, failed atomic.Bool
		var calls atomic.Int32
		c := newStreamCapture(ctx, gate, &allowed, OutputStdout, func(context.Context, OutputStream, []byte) error {
			calls.Add(1)
			return nil
		}, 1<<20, &failed, cancel)
		n, err := c.Write([]byte("must-not-deliver"))
		cancel()
		if n != 16 || err != nil || calls.Load() != 0 || failed.Load() || c.total.Load() != 0 {
			t.Fatalf("resolved denied gate delivered: n=%d err=%v calls=%d", n, err, calls.Load())
		}
	}
}

func TestStreamingCaptureUnresolvedGateCancelIsBounded(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	gate := make(chan struct{})
	var allowed, failed atomic.Bool
	var calls atomic.Int32
	c := newStreamCapture(ctx, gate, &allowed, OutputStdout, func(context.Context, OutputStream, []byte) error {
		calls.Add(1)
		return nil
	}, 1<<20, &failed, cancel)
	done := make(chan error, 1)
	go func() { _, err := c.Write([]byte("pending")); done <- err }()
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) || calls.Load() != 0 || failed.Load() {
			t.Fatalf("unresolved gate err=%v calls=%d", err, calls.Load())
		}
	case <-time.After(time.Second):
		t.Fatal("unresolved gate blocked after cancellation")
	}
}

func TestStreamingCaptureChunksAndCountsAcrossWrites(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	gate := make(chan struct{})
	close(gate)
	var allowed, failed atomic.Bool
	allowed.Store(true)
	var lengths []int
	c := newStreamCapture(ctx, gate, &allowed, OutputStderr, func(_ context.Context, stream OutputStream, p []byte) error {
		if stream != OutputStderr {
			t.Fatal("stream identity lost")
		}
		lengths = append(lengths, len(p))
		return nil
	}, (128<<10)+5, &failed, cancel)
	for _, size := range []int{100 << 10, 40 << 10} {
		if n, err := c.Write(make([]byte, size)); n != size || err != nil {
			t.Fatalf("write n=%d err=%v", n, err)
		}
	}
	if len(lengths) != 3 || lengths[0] != 64<<10 || lengths[1] != 36<<10 || lengths[2] != (28<<10)+5 || c.total.Load() != (128<<10)+5 || !c.truncated.Load() || failed.Load() {
		t.Fatalf("chunk/total contract lengths=%v total=%d truncated=%t", lengths, c.total.Load(), c.truncated.Load())
	}
}

func TestStreamingCaptureCallbackFailureStopsFutureWrites(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	gate := make(chan struct{})
	close(gate)
	var allowed, failed atomic.Bool
	allowed.Store(true)
	var calls int
	c := newStreamCapture(ctx, gate, &allowed, OutputStdout, func(context.Context, OutputStream, []byte) error {
		calls++
		return errors.New("private error must not escape")
	}, 1<<20, &failed, cancel)
	if _, err := c.Write(make([]byte, 128<<10)); !errors.Is(err, ErrOutputCallback) {
		t.Fatalf("callback error not stable: %v", err)
	}
	_, _ = c.Write([]byte("later"))
	if calls != 1 || c.total.Load() != 0 || !failed.Load() || ctx.Err() == nil {
		t.Fatalf("failed callback continued: calls=%d total=%d", calls, c.total.Load())
	}
}

func TestStreamingCaptureCanceledHookIsNotDeliveryFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	gate := make(chan struct{})
	close(gate)
	var allowed, failed atomic.Bool
	allowed.Store(true)
	c := newStreamCapture(ctx, gate, &allowed, OutputStdout, func(context.Context, OutputStream, []byte) error {
		cancel()
		return context.Canceled
	}, 1<<20, &failed, cancel)
	if _, err := c.Write([]byte("canceled")); !errors.Is(err, context.Canceled) || failed.Load() || c.total.Load() != 0 {
		t.Fatalf("cancellation mislabeled as delivery failure: %v", err)
	}
}

func TestStreamingCallbackDeadlinePreservesTimeout(t *testing.T) {
	req := streamingRequest(t, "import sys,time;sys.stdout.write('head');sys.stdout.flush();time.sleep(30)")
	req.Timeout = 750 * time.Millisecond
	req.OnOutput = func(ctx context.Context, _ OutputStream, _ []byte) error {
		<-ctx.Done()
		return ctx.Err()
	}
	r, err := Run(context.Background(), req)
	if !errors.Is(err, ErrTimeout) || !r.TimedOut || !r.Canceled || r.Success() {
		t.Fatalf("deadline swallowed by callback: err=%v result=%s", err, r)
	}
}

func TestStreamingResultRejectsCallbackFailure(t *testing.T) {
	r := Result{Outcome: OutcomeExited, ExitCode: 0, ExitCodeValid: true}
	if !r.Success() {
		t.Fatal("ordinary successful exit changed")
	}
	r.CallbackFailed = true
	if r.Success() {
		t.Fatal("callback failure promoted OS exit 0 to successful execution")
	}
}
