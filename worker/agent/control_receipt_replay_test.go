package agent

import (
	"context"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	v2 "crawler-platform/contracts/gen/agent/v2"
	controlv1 "crawler-platform/contracts/gen/control/v1"
	localcontrol "crawler-platform/contracts/worker/control"
)

type receiptOnlyExecutor struct{ calls int }

func TestExecutionControlRPCSerializationAndCanceledAdmission(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var binds atomic.Int32
	s := &controlledSession{bind: func(context.Context, *controlv1.BindRequest) (*controlv1.BindResponse, error) {
		binds.Add(1)
		return nil, nil
	}, confirm: func(ctx context.Context, _ *controlv1.ControlReceipt) (*controlv1.ControlCommitted, error) {
		close(entered)
		select {
		case <-release:
			return nil, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}}
	client := newSerializedControlSession(s)
	done := make(chan struct{})
	go func() { _, _ = client.ConfirmControl(context.Background(), &controlv1.ControlReceipt{}); close(done) }()
	<-entered
	ctx, stop := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer stop()
	if _, err := client.BindExecution(ctx, &controlv1.BindRequest{}); err == nil || binds.Load() != 0 {
		t.Fatal("authority RPC bypassed per-Worker budget/cancel")
	}
	close(release)
	<-done
	if _, err := client.BindExecution(context.Background(), &controlv1.BindRequest{}); err != nil || binds.Load() != 1 {
		t.Fatal("control RPC slot leaked")
	}
}

func (e *receiptOnlyExecutor) Cancel(context.Context, localcontrol.Assignment, string) error {
	e.calls++
	return nil
}
func (e *receiptOnlyExecutor) RenewLease(context.Context, localcontrol.Assignment, uint32) (time.Time, error) {
	panic("unused")
}

func TestExecutionControlReconnectConfirmsDurableFinalWithoutOfferOrEffect(t *testing.T) {
	j, _ := openTestJournal(t)
	o := testOffer()
	journalAdmit(t, j, o)
	path := filepath.Join(journalTemp(t), "control.json")
	store, err := localcontrol.OpenFileStore(path)
	if err != nil {
		t.Fatal(err)
	}
	r, _ := localcontrol.NewReducer(store)
	e := o.Envelope
	effect := &receiptOnlyExecutor{}
	_, err = r.Handle(context.Background(), localcontrol.Assignment{RunID: e.RunId, AttemptID: e.AttemptId, DispatchID: e.DispatchId, WorkerID: e.WorkerId, LeaseToken: e.LeaseToken, FencingGeneration: e.GetFencingGeneration(), LeaseExpiresAt: time.Now().Add(time.Minute)}, controlFrame(o, false), effect)
	if err != nil || effect.calls != 1 {
		t.Fatal("initial local effect fixture")
	}
	if err = store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = localcontrol.OpenFileStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	r, _ = localcontrol.NewReducer(store)
	confirmed := make(chan *controlv1.ControlReceipt, 1)
	s := &controlledSession{fakeSession: newFakeSession(), confirm: func(_ context.Context, r *controlv1.ControlReceipt) (*controlv1.ControlCommitted, error) {
		confirmed <- r
		return &controlv1.ControlCommitted{ControlMessageId: r.ControlMessageId, CommitId: "77777777-7777-4777-8777-777777777777", Duplicate: true}, nil
	}}
	cfg := sessionConfig()
	cfg.ControlsEnabled = true
	a := &Agent{cfg: cfg, journal: j, controls: &controlRuntime{reducer: r, store: store}, handler: HandlerFunc(func(context.Context, *v2.MasterTaskMessage, func() error) (RunResult, error) {
		t.Error("receipt recovery invoked handler")
		return RunResult{}, nil
	})}
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	done := make(chan error, 1)
	go func() { done <- a.session(ctx, s) }()
	t.Cleanup(func() {
		stop()
		_ = s.Close()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("receipt session cleanup")
		}
	})
	_ = nextFrame(t, s.fakeSession) // no Offer ever supplied
	select {
	case receipt := <-confirmed:
		if receipt.Binding.TokenSha256 != tokenHash(e.LeaseToken) || receipt.ControlMessageId != controlFrame(o, false).Envelope.MessageId || receipt.Status != controlv1.ControlStatus_APPLIED {
			t.Fatal("recovered receipt changed scope/outcome")
		}
	case <-time.After(time.Second):
		t.Fatal("durable FINAL confirmation required a TaskOffer")
	}
	if effect.calls != 1 {
		t.Fatal("receipt replay repeated external effect")
	}
}
