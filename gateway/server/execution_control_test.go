package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"sync/atomic"
	"testing"
	"time"

	"crawler-platform/contracts/gateway/identity"
	v2 "crawler-platform/contracts/gen/agent/v2"
	controlv1 "crawler-platform/contracts/gen/control/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type executionControlFixture struct {
	*fixtureBackend
	response *controlv1.BindResponse
	calls    atomic.Int32
}

func (b *executionControlFixture) BindExecution(context.Context, identity.Principal, *controlv1.BindRequest) (*controlv1.BindResponse, error) {
	b.calls.Add(1)
	return b.response, nil
}
func (b *executionControlFixture) ConfirmControl(_ context.Context, _ identity.Principal, r *controlv1.ControlReceipt) (*controlv1.ControlCommitted, error) {
	b.calls.Add(1)
	return &controlv1.ControlCommitted{ControlMessageId: r.ControlMessageId, CommitId: "77777777-7777-4777-8777-777777777777"}, nil
}
func newExecutionControlFixture(t *testing.T) (*executionControlFixture, *controlv1.BindRequest) {
	t.Helper()
	o := offer(t, "worker-01")
	h := sha256.Sum256([]byte(o.Envelope.LeaseToken))
	now := time.Now()
	return &executionControlFixture{fixtureBackend: newBackend(), response: &controlv1.BindResponse{Envelope: o.Envelope, ServerTime: timestamppb.New(now), LeaseExpiresAt: timestamppb.New(now.Add(time.Minute))}}, &controlv1.BindRequest{WorkerId: "worker-01", RunId: o.Envelope.RunId, AttemptId: o.Envelope.AttemptId, DispatchId: o.Envelope.DispatchId, FencingGeneration: o.Envelope.GetFencingGeneration(), TokenSha256: hex.EncodeToString(h[:])}
}
func TestExecutionControlMTLSBindingAndReceiptSeparate(t *testing.T) {
	b, r := newExecutionControlFixture(t)
	h := newHarness(t, b, testLimits())
	client := controlv1.NewExecutionControlClient(h.connections["worker-01"])
	ctx, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	if result, err := client.Bind(ctx, r); err != nil || !proto.Equal(result, b.response) {
		t.Fatalf("control bind: %v", err)
	}
	message := "66666666-6666-4666-8666-666666666666"
	if result, err := client.Confirm(ctx, &controlv1.ControlReceipt{Binding: r, ControlMessageId: message, MessageSha256: r.TokenSha256, Kind: controlv1.ControlKind_CANCEL, Status: controlv1.ControlStatus_APPLIED}); err != nil || result.ControlMessageId != message {
		t.Fatalf("independent control receipt failed: %v", err)
	}
	wrong := proto.Clone(r).(*controlv1.BindRequest)
	wrong.WorkerId = "worker-02"
	if _, err := client.Bind(ctx, wrong); status.Code(err) != codes.PermissionDenied {
		t.Fatal("wrong Worker reached control backend")
	}
	if _, err := client.Confirm(ctx, &controlv1.ControlReceipt{Binding: wrong}); status.Code(err) != codes.PermissionDenied {
		t.Fatal("wrong Worker receipt authorized")
	}
	if b.calls.Load() != 2 {
		t.Fatal("unauthenticated scope reached backend")
	}
}
func TestExecutionControlRejectsOfferPayloadAndWrongAuthority(t *testing.T) {
	b, r := newExecutionControlFixture(t)
	h := newHarness(t, b, testLimits())
	client := controlv1.NewExecutionControlClient(h.connections["worker-01"])
	ctx, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	b.response.PendingControls = []*v2.MasterTaskMessage{offer(t, "worker-01")}
	if _, err := client.Bind(ctx, r); status.Code(err) != codes.Internal {
		t.Fatal("control Bind leaked TaskOffer")
	}
	b.response.PendingControls = nil
	b.response.Envelope.LeaseToken = "another-valid-token-only"
	if _, err := client.Bind(ctx, r); status.Code(err) != codes.Internal {
		t.Fatal("wrong authority token accepted")
	}
	bad := proto.Clone(r).(*controlv1.BindRequest)
	bad.ProtoReflect().SetUnknown([]byte{0x78, 0x01})
	if _, err := client.Bind(ctx, bad); status.Code(err) != codes.InvalidArgument {
		t.Fatal("unknown control request accepted")
	}
}
func TestExecutionControlIsNotRegisteredWithoutBackend(t *testing.T) {
	h := newHarness(t, newBackend(), testLimits())
	if _, ok := h.server.GetServiceInfo()["crawler.control.v1.ExecutionControl"]; ok {
		t.Fatal("insecure/default control backend registered")
	}
}
