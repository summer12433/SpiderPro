package server

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"crawler-platform/contracts/gateway/identity"
	v2 "crawler-platform/contracts/gen/agent/v2"
	recovery "crawler-platform/contracts/gen/recovery/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type archiveFixture struct {
	*fixtureBackend
	response *recovery.RebindResponse
	calls    atomic.Int32
	gate     <-chan struct{}
}

func (b *archiveFixture) RebindArchive(ctx context.Context, _ identity.Principal, _ *recovery.RebindRequest) (*recovery.RebindResponse, error) {
	b.calls.Add(1)
	if b.gate != nil {
		select {
		case <-b.gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return b.response, nil
}
func archiveServerFixture(t *testing.T) (*archiveFixture, *recovery.RebindRequest) {
	t.Helper()
	o := offer(t, "worker-01")
	terminal, _ := newUUID()
	return &archiveFixture{fixtureBackend: newBackend(), response: &recovery.RebindResponse{Envelope: o.Envelope, TerminalCommitted: &v2.TerminalCommitted{ReportMessageId: terminal, Status: v2.TerminalStatus_SUCCEEDED}}},
		&recovery.RebindRequest{WorkerId: "worker-01", RunId: o.Envelope.RunId, AttemptId: o.Envelope.AttemptId, DispatchId: o.Envelope.DispatchId, FencingGeneration: o.Envelope.GetFencingGeneration(), TokenSha256: "0123456789012345678901234567890123456789012345678901234567890123", TerminalMessageId: terminal}
}
func TestArchiveMTLSIdentityAndStrictResponse(t *testing.T) {
	b, r := archiveServerFixture(t)
	h := newHarness(t, b, testLimits())
	client := recovery.NewArchiveRecoveryClient(h.connections["worker-01"])
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if result, err := client.Rebind(ctx, r); err != nil || !proto.Equal(result, b.response) {
		t.Fatalf("mTLS archive=%v", err)
	}
	wrong := proto.Clone(r).(*recovery.RebindRequest)
	wrong.WorkerId = "worker-02"
	if _, err := client.Rebind(ctx, wrong); status.Code(err) != codes.PermissionDenied {
		t.Fatal("wrong Worker authorized")
	}
	if b.calls.Load() != 1 {
		t.Fatal("wrong identity reached backend")
	}
	bad := proto.Clone(r).(*recovery.RebindRequest)
	bad.ProtoReflect().SetUnknown([]byte{0x78, 0x01})
	if _, err := client.Rebind(ctx, bad); status.Code(err) != codes.InvalidArgument {
		t.Fatal("unknown request accepted")
	}
	// Malformed backend response must not reach the client as authority.
	b.response = nil
	if _, err := client.Rebind(ctx, r); status.Code(err) != codes.Internal {
		t.Fatal("nil archive response authorized")
	}
}
func TestArchiveConcurrencyBudgetAndRelease(t *testing.T) {
	s := &Gateway{limits: Limits{MaxSessions: 2}}
	if !s.acquireRebind("a") || s.acquireRebind("a") || !s.acquireRebind("b") || s.acquireRebind("c") {
		t.Fatal("archive concurrency limit")
	}
	s.releaseRebind("a")
	if !s.acquireRebind("c") {
		t.Fatal("archive slot leaked")
	}
	s.releaseRebind("b")
	s.releaseRebind("c")
	s.releaseRebind("c")
	if s.rebindTotal != 0 || len(s.rebinds) != 0 {
		t.Fatal("archive release leaked")
	}
}
func TestArchiveOptionalRegistrationAndErrorSanitization(t *testing.T) {
	h := newHarness(t, newBackend(), testLimits())
	if _, ok := h.server.GetServiceInfo()["crawler.recovery.v1.ArchiveRecovery"]; ok {
		t.Fatal("missing archive backend registered")
	}
	code, text := archiveError(errors.New("private backend details must not leak"))
	if code != codes.Unknown || text != "GATEWAY_ARCHIVE_FAILED" {
		t.Fatal("archive leaked private error")
	}
	code, _ = archiveError(context.DeadlineExceeded)
	if code != codes.DeadlineExceeded {
		t.Fatal("archive deadline misclassified")
	}
}
