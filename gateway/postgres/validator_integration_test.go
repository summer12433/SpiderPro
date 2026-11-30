package postgres

import (
	"context"
	"testing"

	taskvalidator "crawler-platform/contracts/gateway/validator"
)

func fixtureProfiles(t *testing.T) *taskvalidator.Snapshot {
	t.Helper()
	snapshot, err := taskvalidator.NewSnapshot(
		[]taskvalidator.RuntimeProfile{{ProfileID: "windows-2016-py311-node20-chrome", OS: "windows", Arch: "amd64", MaxConcurrency: 2, Labels: []string{"windows", "interactive"}}},
		[]taskvalidator.BrowserProfile{},
	)
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func TestNativePGNextOfferUsesFullTaskAndProfileValidator(t *testing.T) {
	f := native(t)
	o := f.assignment(t, "native-full-validator")
	snapshot := fixtureProfiles(t)
	backend, err := New(f.pool, f.source, snapshot.Validate)
	if err != nil {
		t.Fatal(err)
	}
	f.source.queue <- o.Envelope.DispatchId
	offer, err := backend.NextOffer(context.Background(), f.principal)
	if err != nil || offer == nil || offer.GetTaskOffer() == nil || offer.Envelope.DispatchId != o.Envelope.DispatchId {
		t.Fatalf("full validator offer=%v err=%v", offer, err)
	}
}
