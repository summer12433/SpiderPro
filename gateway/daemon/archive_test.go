package daemon

import (
	"context"
	"testing"

	"crawler-platform/contracts/gateway/identity"
	"crawler-platform/contracts/gateway/server"
	recovery "crawler-platform/contracts/gen/recovery/v1"
)

type archiveForwardBackend struct {
	*recordingBackend
	calls    int
	request  *recovery.RebindRequest
	response *recovery.RebindResponse
}

func (b *archiveForwardBackend) RebindArchive(_ context.Context, _ identity.Principal, r *recovery.RebindRequest) (*recovery.RebindResponse, error) {
	b.calls++
	b.request = r
	return b.response, nil
}
func TestArchiveRecoveryWrapperForwardsOnlyExplicitCapability(t *testing.T) {
	inner := &archiveForwardBackend{recordingBackend: &recordingBackend{}, response: &recovery.RebindResponse{}}
	wrapper, err := newRecoveryBackend(inner, &recordingGroup{}, &scriptedRecovery{})
	if err != nil {
		t.Fatal(err)
	}
	r := &recovery.RebindRequest{DispatchId: "test-explicit"}
	var capability server.ArchiveBackend = wrapper
	response, err := capability.RebindArchive(context.Background(), identity.Principal{}, r)
	if err != nil || response != inner.response || inner.calls != 1 || inner.request != r {
		t.Fatal("archive capability lost through daemon wrapper")
	}
	missing, err := newRecoveryBackend(&recordingBackend{}, &recordingGroup{}, &scriptedRecovery{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = missing.RebindArchive(context.Background(), identity.Principal{}, r); err == nil {
		t.Fatal("wrapper invented archive capability")
	}
}
