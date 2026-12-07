package server

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"testing"
	"time"

	"crawler-platform/contracts/gateway/identity"
	agentv2 "crawler-platform/contracts/gen/agent/v2"
	gw "crawler-platform/contracts/gen/gateway/v1"
)

type emptyOfferBackend struct {
	*fixtureBackend
}

func (e *emptyOfferBackend) NextOffer(context.Context, identity.Principal) (*agentv2.MasterTaskMessage, error) {
	return nil, errSourceEmpty
}

func TestPacedOfferLoopCancelDoesNotDeadlockOnExpiredTimer(t *testing.T) {
	// Reproduce the Go 1.26 synchronous timer.Stop() deadlock window repeatedly:
	// cancel ctx right around the 10ms idle backoff boundary and confirm the
	// goroutine terminates cleanly without hanging.
	backend := &emptyOfferBackend{fixtureBackend: newBackend()}
	principal := identity.Principal{WorkerID: "worker-01"}

	before := runtime.NumGoroutine()
	for i := 0; i < 30; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		_ = pacedOfferLoop(ctx, backend, principal, nil)
		// Hit around the 10ms timer expiry window.
		time.Sleep(time.Duration(8+i%5) * time.Millisecond)
		cancel()
	}
	// Allow goroutines to unwind.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= before+4 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("pacedOfferLoop leaked goroutines: before=%d after=%d", before, runtime.NumGoroutine())
}

func TestOutboundWriterSendAndWaitNeverHangsOnConcurrentDisconnect(t *testing.T) {
	// Hammer SendAndWait concurrently with run() cancellation and send failures
	// to prove there is no lost-wakeup race.
	for iter := 0; iter < 100; iter++ {
		sendErr := errors.New("broken stream")
		ctx, cancel := context.WithCancel(context.Background())
		w := newOutboundWriter(func(*gw.MasterFrame) error {
			if iter%2 == 0 {
				return sendErr
			}
			time.Sleep(time.Millisecond)
			return nil
		})
		go w.run(ctx)

		var wg sync.WaitGroup
		const callers = 8
		errs := make(chan error, callers)
		for c := 0; c < callers; c++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				// Deliberately pass context.Background() so any lost wakeup would
				// hang forever instead of hitting a caller deadline.
				err := w.SendAndWait(context.Background(), &gw.MasterFrame{})
				errs <- err
			}()
		}
		if iter%2 == 1 {
			cancel()
		}
		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			cancel()
			t.Fatalf("iter %d: SendAndWait hung on concurrent disconnect", iter)
		}
		cancel()
		close(errs)
	}
}
