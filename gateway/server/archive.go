// Package server: archive recovery is the terminal-only rebind surface. It
// grants NO execution authority: no TaskOffer, no payload, no run/lease/attempt
// mutation, and no queue ACK ever leave this handler.
package server

import (
	"context"
	"errors"
	"time"

	"crawler-platform/contracts/gateway/identity"
	recoveryv1 "crawler-platform/contracts/gen/recovery/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/protobuf/proto"
)

// ArchiveBackend is the optional durable recovery surface. A Backend that does
// not implement it never registers the service, so callers cannot fall back to
// an in-memory stub that hands out envelopes.
type ArchiveBackend interface {
	RebindArchive(context.Context, identity.Principal, *recoveryv1.RebindRequest) (*recoveryv1.RebindResponse, error)
}

// RebindTimeout bounds one unary recovery call. Concurrency is bounded by the
// same session ceiling that governs long-lived connections; requests beyond it
// are rejected rather than queued without limit.
const RebindTimeout = 10 * time.Second

// Rebind authenticates the peer from the verified TLS state on this very
// connection, independently of any Hello session, then delegates every
// assignment/terminal/window check to the trusted backend.
func (s *Gateway) Rebind(ctx context.Context, request *recoveryv1.RebindRequest) (*recoveryv1.RebindResponse, error) {
	backend, ok := s.backend.(ArchiveBackend)
	if !ok || isNil(backend) {
		return nil, rpcError(codes.Unimplemented, "GATEWAY_ARCHIVE_RECOVERY_UNAVAILABLE")
	}
	if request == nil || unknown(request) || proto.Size(request) > 4096 {
		return nil, rpcError(codes.InvalidArgument, "GATEWAY_ARCHIVE_REQUEST_INVALID")
	}
	p, ok := peer.FromContext(ctx)
	if !ok {
		return nil, rpcError(codes.Unauthenticated, "GATEWAY_TLS_REQUIRED")
	}
	tlsPeer, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok {
		return nil, rpcError(codes.Unauthenticated, "GATEWAY_TLS_REQUIRED")
	}
	principal, err := s.auth.AuthenticateTLSState(tlsPeer.State)
	if err != nil {
		return nil, rpcError(codes.Unauthenticated, "GATEWAY_IDENTITY_REJECTED")
	}
	if request.GetWorkerId() != principal.WorkerID {
		return nil, rpcError(codes.PermissionDenied, "GATEWAY_WORKER_MISMATCH")
	}
	if !s.acquireRebind(principal.WorkerID) {
		return nil, rpcError(codes.ResourceExhausted, "GATEWAY_ARCHIVE_CONCURRENCY_LIMIT")
	}
	defer s.releaseRebind(principal.WorkerID)
	callCtx, cancel := context.WithTimeout(ctx, RebindTimeout)
	defer cancel()
	response, err := backend.RebindArchive(callCtx, principal, request)
	if err != nil {
		code, reason := archiveError(err)
		return nil, rpcError(code, reason)
	}
	// A response that leaked a payload or a second body is a backend bug and is
	// never forwarded to the Worker.
	if response == nil || response.GetEnvelope() == nil || response.GetTerminalCommitted() == nil ||
		len(response.ProtoReflect().GetUnknown()) != 0 ||
		unknown(response) {
		return nil, rpcError(codes.Internal, "GATEWAY_ARCHIVE_RESPONSE_INVALID")
	}
	e := response.GetEnvelope()
	ack := response.GetTerminalCommitted()
	if ValidateEnvelope(e, principal.WorkerID) != nil || proto.Size(response) > 16*1024 ||
		e.RunId != request.RunId || e.AttemptId != request.AttemptId || e.DispatchId != request.DispatchId || e.GetFencingGeneration() != request.FencingGeneration ||
		ack.ReportMessageId != request.TerminalMessageId || ack.Status < 1 || ack.Status > 5 {
		return nil, rpcError(codes.Internal, "GATEWAY_ARCHIVE_RESPONSE_INVALID")
	}
	return response, nil
}

// acquireRebind keeps the recovery surface inside the same bounded session
// budget as Connect, so a Worker cannot fan out unbounded unary rebinds.
func (s *Gateway) acquireRebind(worker string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.rebinds == nil {
		s.rebinds = make(map[string]int)
	}
	if s.rebinds[worker] >= rebindPerWorker {
		return false
	}
	if s.rebindTotal >= s.limits.MaxSessions {
		return false
	}
	s.rebinds[worker]++
	s.rebindTotal++
	return true
}

func (s *Gateway) releaseRebind(worker string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.rebinds[worker] == 0 {
		return
	}
	s.rebinds[worker]--
	if s.rebinds[worker] <= 0 {
		delete(s.rebinds, worker)
	}
	s.rebindTotal--
}

const rebindPerWorker = 1

func archiveError(err error) (codes.Code, string) {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return codes.DeadlineExceeded, "GATEWAY_ARCHIVE_TIMEOUT"
	case errors.Is(err, context.Canceled):
		return codes.Canceled, "GATEWAY_ARCHIVE_CANCELED"
	}
	reason := stableCode(err)
	switch reason {
	case "PG_WORKER_UNAUTHORIZED":
		return codes.Unauthenticated, reason
	case "PG_ARCHIVE_IDENTITY_MISMATCH":
		return codes.PermissionDenied, reason
	case "PG_ARCHIVE_REQUEST_INVALID", "PG_ARCHIVE_MESSAGE_CONFLICT":
		return codes.InvalidArgument, reason
	case "PG_ARCHIVE_NOT_FOUND", "PG_ARCHIVE_NOT_TERMINAL", "PG_ARCHIVE_WINDOW_EXPIRED":
		return codes.FailedPrecondition, reason
	case "PG_BACKEND_FAILED", "PG_ARCHIVE_AUDIT_FAILED", "PG_ARCHIVE_COMMIT_ID_FAILED":
		return codes.Unavailable, reason
	default:
		return codes.Unknown, "GATEWAY_ARCHIVE_FAILED"
	}
}

func stableCode(err error) string {
	if coded, ok := err.(interface{ ProtocolCode() string }); ok {
		return coded.ProtocolCode()
	}
	if coded, ok := err.(interface{ Error() string }); ok {
		return coded.Error()
	}
	return ""
}

var _ recoveryv1.ArchiveRecoveryServer = (*Gateway)(nil)
