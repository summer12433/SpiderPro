package exec

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestRunPreStartCanceledSetsCanceledFlag(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r, err := Run(ctx, helperRequest("hello"))
	if !errors.Is(err, ErrCanceled) {
		t.Fatalf("err=%v want ErrCanceled", err)
	}
	if !r.Canceled || r.Outcome != OutcomeNotStarted {
		t.Fatalf("expected Canceled=true and OutcomeNotStarted, got %+v", r)
	}
}

func TestRunCleanExitBeforeTimeoutDoesNotReportFalseTimeout(t *testing.T) {
	req := helperRequest("hello")
	req.Timeout = 10 * time.Second
	r, err := Run(context.Background(), req)
	if err != nil || !r.Success() || r.TimedOut || r.Canceled {
		t.Fatalf("clean exit misclassified: err=%v result=%s", err, r)
	}
}
