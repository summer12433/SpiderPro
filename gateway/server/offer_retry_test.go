package server

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"crawler-platform/contracts/gateway/identity"
	agentv2 "crawler-platform/contracts/gen/agent/v2"
)

type idleThenOffer struct {
	empty int
	calls int
	offer *agentv2.MasterTaskMessage
}

func (b *idleThenOffer) NextOffer(context.Context, identity.Principal) (*agentv2.MasterTaskMessage, error) {
	b.calls++
	if b.calls <= b.empty {
		return nil, errSourceEmpty
	}
	return b.offer, nil
}
func (b *idleThenOffer) RecordHello(context.Context, identity.Principal, string, string) error {
	return nil
}
func (b *idleThenOffer) Accept(context.Context, identity.Principal, *agentv2.WorkerTaskMessage) (Acceptance, error) {
	return 0, errors.New("not used")
}
func (b *idleThenOffer) CommitStarted(context.Context, identity.Principal, *agentv2.WorkerTaskMessage) error {
	return errors.New("not used")
}
func (b *idleThenOffer) CommitDataBatch(context.Context, identity.Principal, *agentv2.WorkerTaskMessage) (DataCommit, error) {
	return DataCommit{}, errors.New("not used")
}
func (b *idleThenOffer) CommitTerminal(context.Context, identity.Principal, *agentv2.WorkerTaskMessage) (TerminalCommit, error) {
	return TerminalCommit{}, errors.New("not used")
}

func TestOfferLoopRetriesEmptyReadThenDelivers(t *testing.T) {
	backend := &idleThenOffer{empty: 2, offer: &agentv2.MasterTaskMessage{}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	offers := offerLoop(ctx, backend, identity.Principal{WorkerID: "worker-01"})
	select {
	case got := <-offers:
		if got.err != nil || got.message != backend.offer || backend.calls < 3 {
			t.Fatalf("frame=%+v calls=%d", got, backend.calls)
		}
	case <-time.After(time.Second):
		t.Fatal("offer loop stopped on empty read")
	}
	if errors.Is(errSourceEmpty, io.EOF) {
		t.Fatal("empty read collapsed into EOF")
	}
}
