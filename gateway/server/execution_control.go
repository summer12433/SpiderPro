package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"time"

	"crawler-platform/contracts/gateway/identity"
	controlv1 "crawler-platform/contracts/gen/control/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/protobuf/proto"
)

type ExecutionControlBackend interface {
	BindExecution(context.Context, identity.Principal, *controlv1.BindRequest) (*controlv1.BindResponse, error)
	ConfirmControl(context.Context, identity.Principal, *controlv1.ControlReceipt) (*controlv1.ControlCommitted, error)
}

func (s *Gateway) controlPrincipal(ctx context.Context, worker string) (identity.Principal, error) {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return identity.Principal{}, rpcError(codes.Unauthenticated, "GATEWAY_TLS_REQUIRED")
	}
	tls, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok {
		return identity.Principal{}, rpcError(codes.Unauthenticated, "GATEWAY_TLS_REQUIRED")
	}
	principal, err := s.auth.AuthenticateTLSState(tls.State)
	if err != nil {
		return principal, rpcError(codes.Unauthenticated, "GATEWAY_IDENTITY_REJECTED")
	}
	if principal.WorkerID != worker {
		return principal, rpcError(codes.PermissionDenied, "GATEWAY_WORKER_MISMATCH")
	}
	return principal, nil
}

func (s *Gateway) Bind(ctx context.Context, req *controlv1.BindRequest) (*controlv1.BindResponse, error) {
	b, ok := s.backend.(ExecutionControlBackend)
	if !ok || isNil(b) {
		return nil, rpcError(codes.Unimplemented, "GATEWAY_EXECUTION_CONTROL_UNAVAILABLE")
	}
	if req == nil || unknown(req) || proto.Size(req) > 4096 {
		return nil, rpcError(codes.InvalidArgument, "GATEWAY_CONTROL_REQUEST_INVALID")
	}
	p, err := s.controlPrincipal(ctx, req.WorkerId)
	if err != nil {
		return nil, err
	}
	if !s.acquireRebind("control/" + p.WorkerID) {
		return nil, rpcError(codes.ResourceExhausted, "GATEWAY_CONTROL_CONCURRENCY_LIMIT")
	}
	defer s.releaseRebind("control/" + p.WorkerID)
	call, stop := context.WithTimeout(ctx, 10*time.Second)
	defer stop()
	r, err := b.BindExecution(call, p, req)
	if err != nil {
		return nil, rpcError(codes.FailedPrecondition, "GATEWAY_CONTROL_BIND_REJECTED")
	}
	if r == nil || unknown(r) || proto.Size(r) > 64<<10 || ValidateEnvelope(r.Envelope, p.WorkerID) != nil || r.ServerTime == nil || r.ServerTime.CheckValid() != nil || r.LeaseExpiresAt == nil || r.LeaseExpiresAt.CheckValid() != nil || len(r.PendingControls) > 32 {
		return nil, rpcError(codes.Internal, "GATEWAY_CONTROL_RESPONSE_INVALID")
	}
	e := r.Envelope
	h := sha256.Sum256([]byte(e.LeaseToken))
	if e.RunId != req.RunId || e.AttemptId != req.AttemptId || e.DispatchId != req.DispatchId || e.GetFencingGeneration() != req.FencingGeneration || hex.EncodeToString(h[:]) != req.TokenSha256 || !r.LeaseExpiresAt.AsTime().After(r.ServerTime.AsTime()) {
		return nil, rpcError(codes.Internal, "GATEWAY_CONTROL_RESPONSE_INVALID")
	}
	for _, m := range r.PendingControls {
		if m == nil || ValidateEnvelope(m.Envelope, p.WorkerID) != nil || m.Envelope.RunId != e.RunId || m.Envelope.AttemptId != e.AttemptId || m.Envelope.DispatchId != e.DispatchId || m.Envelope.GetFencingGeneration() != e.GetFencingGeneration() || m.Envelope.LeaseToken != e.LeaseToken || (m.GetCancelTask() == nil && m.GetLeaseRenew() == nil) {
			return nil, rpcError(codes.Internal, "GATEWAY_CONTROL_RESPONSE_INVALID")
		}
	}
	return r, nil
}

func (s *Gateway) Confirm(ctx context.Context, req *controlv1.ControlReceipt) (*controlv1.ControlCommitted, error) {
	b, ok := s.backend.(ExecutionControlBackend)
	if !ok || isNil(b) {
		return nil, rpcError(codes.Unimplemented, "GATEWAY_EXECUTION_CONTROL_UNAVAILABLE")
	}
	if req == nil || req.Binding == nil || unknown(req) || proto.Size(req) > 8192 {
		return nil, rpcError(codes.InvalidArgument, "GATEWAY_CONTROL_RECEIPT_INVALID")
	}
	p, err := s.controlPrincipal(ctx, req.Binding.WorkerId)
	if err != nil {
		return nil, err
	}
	if !s.acquireRebind("control/" + p.WorkerID) {
		return nil, rpcError(codes.ResourceExhausted, "GATEWAY_CONTROL_CONCURRENCY_LIMIT")
	}
	defer s.releaseRebind("control/" + p.WorkerID)
	call, stop := context.WithTimeout(ctx, 10*time.Second)
	defer stop()
	r, err := b.ConfirmControl(call, p, req)
	if err != nil {
		return nil, rpcError(codes.FailedPrecondition, "GATEWAY_CONTROL_RECEIPT_REJECTED")
	}
	if r == nil || unknown(r) || proto.Size(r) > 1024 || r.ControlMessageId != req.ControlMessageId || !uuidPattern.MatchString(r.CommitId) {
		return nil, rpcError(codes.Internal, "GATEWAY_CONTROL_COMMIT_INVALID")
	}
	return r, nil
}
