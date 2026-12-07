package postgres

import (
	"context"
	"testing"

	"crawler-platform/contracts/gateway/identity"
	redisstream "crawler-platform/contracts/gateway/redis"
)

type zeroAckSource struct {
	*lifecycleSource
	calls int
}

func (s *zeroAckSource) AckResolvedForWorker(ctx context.Context, worker string, delivery redisstream.Delivery, checker redisstream.ResolutionChecker) (bool, error) {
	s.calls++
	if worker != delivery.WorkerID {
		return false, fail("PG_DELIVERY_WORKER_MISMATCH")
	}
	resolved, err := checker.IsResolved(ctx, delivery)
	if err != nil {
		return false, err
	}
	if !resolved {
		return false, fail("REDIS_RESOLUTION_NOT_COMMITTED")
	}
	// Simulate Redis XACK returning (0, nil) when PEL entry was already cleared.
	return false, nil
}

func TestAckResolvedDeliveryIdempotentWhenXAckReturnsZero(t *testing.T) {
	src := &zeroAckSource{lifecycleSource: &lifecycleSource{}}
	backend := lifecycleBackend(src.lifecycleSource)
	backend.source = src
	delivery := lifecycleDelivery("20-0")
	if err := backend.rememberDelivery(delivery); err != nil {
		t.Fatal(err)
	}

	checker := &lifecycleChecker{resolved: true}
	principal := identity.Principal{WorkerID: "worker-01"}
	acked, err := backend.AckResolvedDelivery(context.Background(), principal, delivery.DispatchID, checker)
	if err != nil || !acked {
		t.Fatalf("expected idempotent success on XACK=0 for resolved delivery, got acked=%v err=%v", acked, err)
	}
	if len(backend.PendingDeliveries(delivery.DispatchID)) != 0 {
		t.Fatalf("stale handle was not removed from b.deliveries: %+v", backend.PendingDeliveries(delivery.DispatchID))
	}
}

type selectiveResolutionChecker struct {
	resolved map[string]bool
}

func (c selectiveResolutionChecker) IsResolved(_ context.Context, d redisstream.Delivery) (bool, error) {
	return c.resolved[d.DispatchID], nil
}

func TestAckWorkerResolvedAndClearWorkerDeliveries(t *testing.T) {
	src := &lifecycleSource{}
	backend := lifecycleBackend(src)

	resolvedDisp := "00000000-0000-4000-8000-000000000101"
	activeDisp := "00000000-0000-4000-8000-000000000102"
	otherWorkerDisp := "00000000-0000-4000-8000-000000000103"

	dResolved := lifecycleDelivery("30-0")
	dResolved.DispatchID = resolvedDisp
	dActive := lifecycleDelivery("30-1")
	dActive.DispatchID = activeDisp
	dOther := lifecycleDelivery("30-2")
	dOther.DispatchID = otherWorkerDisp
	dOther.WorkerID = "worker-02"

	for _, d := range []redisstream.Delivery{dResolved, dActive, dOther} {
		if err := backend.rememberDelivery(d); err != nil {
			t.Fatal(err)
		}
	}

	checker := selectiveResolutionChecker{resolved: map[string]bool{resolvedDisp: true, otherWorkerDisp: true}}
	count, err := backend.ackWorkerResolvedWithChecker(context.Background(), identity.Principal{WorkerID: "worker-01"}, checker)
	if err != nil || count != 1 {
		t.Fatalf("ackWorkerResolvedWithChecker count=%d err=%v want 1", count, err)
	}
	if len(backend.PendingDeliveries(resolvedDisp)) != 0 {
		t.Fatal("resolved delivery remained in b.deliveries")
	}
	if len(backend.PendingDeliveries(activeDisp)) != 1 {
		t.Fatal("active unresolved delivery was wrongly acked")
	}
	if len(backend.PendingDeliveries(otherWorkerDisp)) != 1 {
		t.Fatal("other worker's delivery was wrongly touched")
	}

	// Simulate worker-01 going offline: only worker-01's entries are pruned.
	backend.clearWorkerDeliveries("worker-01")
	if len(backend.PendingDeliveries(activeDisp)) != 0 {
		t.Fatal("worker-01 delivery survived clearWorkerDeliveries")
	}
	if len(backend.PendingDeliveries(otherWorkerDisp)) != 1 {
		t.Fatal("worker-02 delivery was wrongly cleared by worker-01 offline")
	}
}
