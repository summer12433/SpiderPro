package postgres

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"crawler-platform/contracts/gateway/controlplane"
	agentv2 "crawler-platform/contracts/gen/agent/v2"
	workercontrol "crawler-platform/contracts/worker/control"
	"google.golang.org/protobuf/proto"
)

type reducerDownstream struct {
	r        *workercontrol.Reducer
	a        workercontrol.Assignment
	callback *countedCancel
	last     workercontrol.Ack
	wire     *agentv2.MasterTaskMessage
}

func (d *reducerDownstream) SendTask(ctx context.Context, worker string, message *agentv2.MasterTaskMessage) error {
	if worker != d.a.WorkerID {
		return fail("WORKER_BINDING_MISMATCH")
	}
	d.wire = proto.Clone(message).(*agentv2.MasterTaskMessage)
	var err error
	d.last, err = d.r.Handle(ctx, d.a, message, d.callback)
	return err // Only a local test adapter; no Worker ACK is put on the wire.
}

type countedCancel struct{ calls int }

func (e *countedCancel) Cancel(context.Context, workercontrol.Assignment, string) error {
	e.calls++
	return nil
}
func (*countedCancel) RenewLease(context.Context, workercontrol.Assignment, uint32) (time.Time, error) {
	panic("unused")
}

// Real native PG17 under crawler_gateway -> stable durable intent -> local
// reducer+FileStore. The direct downstream callback is fake transport/execution,
// explicitly not a daemon/Redis/Agent network end-to-end test.
func TestNativeControlIntentFeedsWorkerLocalFileLedger(t *testing.T) {
	f := native(t)
	offer := f.assignment(t, "worker-control-ledger")
	ctx := context.Background()
	backend, err := New(rolePool(t, f, "crawler_gateway"), f.source, f.backend.validate)
	if err != nil {
		t.Fatal(err)
	}
	cache, err := filepath.Abs("../../.cache/worker-control-pg")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(cache, 0o700); err != nil {
		t.Fatal(err)
	}
	dir, err := os.MkdirTemp(cache, "owned-")
	if err != nil {
		t.Fatal(err)
	}
	rel, err := filepath.Rel(cache, dir)
	if err != nil || rel == "." || strings.HasPrefix(rel, "..") || filepath.IsAbs(rel) {
		t.Fatal("unsafe test cleanup")
	}
	t.Cleanup(func() {
		var err error
		for i := 0; i < 10; i++ {
			err = os.RemoveAll(dir)
			if err == nil {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Error(err)
	})
	path := filepath.Join(dir, "ledger.json")
	store, err := workercontrol.OpenFileStore(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	r, _ := workercontrol.NewReducer(store)
	d := &reducerDownstream{r: r, callback: &countedCancel{}, a: workercontrol.Assignment{
		RunID: offer.Envelope.RunId, AttemptID: offer.Envelope.AttemptId, DispatchID: offer.Envelope.DispatchId,
		WorkerID: offer.Envelope.WorkerId, LeaseToken: offer.Envelope.LeaseToken,
		FencingGeneration: offer.Envelope.GetFencingGeneration(), LeaseExpiresAt: time.Now().Add(time.Hour)}}
	op := controlplane.OperatorPrincipal{ID: "uid:1001", Role: controlplane.OperatorRole, UID: 1001, GID: 1001}
	intent, err := backend.EnqueueOperatorCancelIntent(ctx, op, offer.Envelope.DispatchId, "USER_CANCELLED")
	if err != nil {
		t.Fatal(err)
	}
	service, err := controlplane.NewWithDownstream(backend, d)
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := service.RetryOnce(ctx, 30*time.Second, time.Second)
	if err != nil || !claimed || d.callback.calls != 1 || d.last.Status != workercontrol.StatusApplied || d.wire.Envelope.MessageId != intent.MessageID {
		t.Fatalf("claimed=%v local_ack=%+v callbacks=%d err=%v", claimed, d.last, d.callback.calls, err)
	}
	var delivered bool
	if err := f.pool.QueryRow(ctx, `SELECT delivered_at IS NOT NULL FROM crawler.control_intents WHERE intent_id=$1`, intent.IntentID).Scan(&delivered); err != nil || !delivered {
		t.Fatal("intent transport mark missing")
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := workercontrol.OpenFileStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	r, _ = workercontrol.NewReducer(reopened)
	ack, err := r.Handle(ctx, d.a, d.wire, d.callback)
	if err != nil || !ack.Duplicate || ack.Status != workercontrol.StatusApplied || d.callback.calls != 1 {
		t.Fatal("reopened Worker ledger repeated callback")
	}
}
