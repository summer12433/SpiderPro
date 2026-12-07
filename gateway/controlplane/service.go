// Package controlplane exposes the small set of durable dispatch controls that
// the Gateway runtime is allowed to call.  It deliberately contains no HTTP,
// UI, scheduler, or credential storage; callers must supply an authenticated
// identity and the PostgreSQL backend remains the authority.
package controlplane

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"crawler-platform/contracts/gateway/identity"
	agentv2 "crawler-platform/contracts/gen/agent/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// ReplacementCommit is the durable result of replacing an expired attempt.
// The transaction has already fenced the old attempt before this is returned.
type ReplacementCommit struct {
	Generation int64
	DispatchID string
}

// AssignmentBinding is a PG-authoritative envelope projection used only to
// construct a downstream control frame after the durable operation commits.
// The lease token is never logged; it is sent only to the already authenticated
// Worker session selected by WorkerID.
type AssignmentBinding struct {
	RunID             string
	AttemptID         string
	DispatchID        string
	WorkerID          string
	LeaseToken        string
	FencingGeneration uint64
	CreatedAt         time.Time
}

// ControlIntent is the durable retry projection. It intentionally contains
// no lease token or task payload; the sender re-reads the assignment binding
// immediately before each downstream attempt.
type ControlIntent struct {
	IntentID          string
	MessageID         string
	RunID             string
	AttemptID         string
	DispatchID        string
	WorkerID          string
	FencingGeneration int64
	ReasonCode        string
	ClaimID           string
	AttemptCount      int64
}

// OperatorPrincipal is an independently authenticated local control identity.
// Its authority comes from the local management transport (currently Linux
// UDS peer credentials), not from a Worker mTLS certificate.
type OperatorPrincipal struct {
	ID   string
	Role string
	UID  uint32
	GID  uint32
}

const (
	OperatorRole = "operator"
	AdminRole    = "admin"
)

// Backend is the narrow control-plane surface implemented by the PostgreSQL
// Gateway backend.  Keeping it separate from the task stream Backend prevents
// a worker frame from accidentally becoming an operator/control operation.
type Backend interface {
	RequestCancel(context.Context, identity.Principal, string, string) error
	RenewLease(context.Context, identity.Principal, string, string, int64, int) (time.Time, error)
	ReplaceExpiredDispatch(context.Context, identity.Principal, string, string, string, string, string, string, string, string, int, []byte) (ReplacementCommit, error)
}

// OperatorBackend is deliberately separate from Backend. Worker control calls
// must continue to require a registered Worker certificate; local operator
// calls use an explicit, independently audited principal instead.
type OperatorBackend interface {
	RequestCancelOperator(context.Context, OperatorPrincipal, string, string) error
}

type BindingProvider interface {
	ControlBinding(context.Context, identity.Principal, string) (AssignmentBinding, error)
}

type OperatorBindingProvider interface {
	ControlBindingOperator(context.Context, OperatorPrincipal, string) (AssignmentBinding, error)
}

// IntentStore is the durable control retry ledger. Implementations must make
// claim/release/deliver transitions atomic in PostgreSQL.
type IntentStore interface {
	EnqueueOperatorCancelIntent(context.Context, OperatorPrincipal, string, string) (ControlIntent, error)
	ClaimNextControlIntent(context.Context, string, time.Duration) (ControlIntent, bool, error)
	ReleaseControlIntent(context.Context, string, string, time.Duration, string) (bool, error)
	MarkControlIntentDelivered(context.Context, string, string) (bool, error)
	MarkControlIntentStale(context.Context, string, string, string) (bool, error)
	ControlBindingForIntent(context.Context, ControlIntent) (AssignmentBinding, error)
}

type Downstream interface {
	SendTask(context.Context, string, *agentv2.MasterTaskMessage) error
}

// Service is the explicit Gateway/daemon control-plane adapter.  It adds no
// authority of its own; all validation, locking, fencing, and audit writes
// remain in Backend's transaction.
type Service struct {
	backend    Backend
	downstream Downstream
}

func New(backend Backend) (*Service, error) {
	return NewWithDownstream(backend, nil)
}

func NewWithDownstream(backend Backend, downstream Downstream) (*Service, error) {
	if backend == nil {
		return nil, errors.New("controlplane backend is required")
	}
	return &Service{backend: backend, downstream: downstream}, nil
}

func (s *Service) RequestCancel(ctx context.Context, principal identity.Principal, dispatchID, reason string) error {
	if s == nil || s.backend == nil {
		return errors.New("controlplane is unavailable")
	}
	if err := s.backend.RequestCancel(ctx, principal, dispatchID, reason); err != nil {
		return err
	}
	return s.sendCancel(ctx, principal, dispatchID, reason)
}

const maxCancelDeliveryDrain = 32

// RequestCancelOperator persists an operator/admin cancellation intent first,
// then sends the same bound downstream CancelTask when a Worker session is
// available. A downstream failure never rolls back the durable intent.
func (s *Service) RequestCancelOperator(ctx context.Context, principal OperatorPrincipal, dispatchID, reason string) error {
	if s == nil || s.backend == nil {
		return errors.New("controlplane is unavailable")
	}
	if store, ok := s.backend.(IntentStore); ok {
		intent, err := store.EnqueueOperatorCancelIntent(ctx, principal, dispatchID, reason)
		if err != nil {
			return err
		}
		return s.deliverEnqueuedIntent(ctx, store, intent, 30*time.Second, 5*time.Second)
	}
	backend, ok := s.backend.(OperatorBackend)
	if !ok {
		return errors.New("operator control is unavailable")
	}
	if err := validateOperatorPrincipal(principal); err != nil {
		return err
	}
	if err := backend.RequestCancelOperator(ctx, principal, dispatchID, reason); err != nil {
		return err
	}
	return s.sendCancelOperator(ctx, principal, dispatchID, reason)
}

func (s *Service) deliverEnqueuedIntent(ctx context.Context, store IntentStore, target ControlIntent, lease, retryDelay time.Duration) error {
	if s.downstream == nil {
		return nil
	}
	seen := make(map[string]struct{}, 4)
	for i := 0; i < maxCancelDeliveryDrain; i++ {
		if ctx != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		intent, claimed, err := s.retryOnceIntent(ctx, store, lease, retryDelay)
		if !claimed {
			return err
		}
		if target.IntentID == "" || intent.IntentID == target.IntentID {
			return err
		}
		if err != nil && err.Error() != "CONTROL_DOWNSTREAM_SEND_FAILED" {
			return err
		}
		if _, dup := seen[intent.IntentID]; dup {
			break
		}
		seen[intent.IntentID] = struct{}{}
	}
	// If other ready intents filled the bounded drain budget ahead of target,
	// deliver target directly with its stable MessageID so an online worker
	// cancels immediately while the background relay reconciles idempotently.
	return s.sendIntentDirect(ctx, store, target)
}

func (s *Service) sendIntentDirect(ctx context.Context, store IntentStore, intent ControlIntent) error {
	binding, err := store.ControlBindingForIntent(ctx, intent)
	if err != nil {
		return nil
	}
	task, err := controlMessageWithID(binding, &agentv2.MasterTaskMessage_CancelTask{
		CancelTask: &agentv2.CancelTask{ReasonCode: intent.ReasonCode},
	}, intent.MessageID)
	if err != nil {
		return err
	}
	if err := s.downstream.SendTask(ctx, binding.WorkerID, task); err != nil {
		return errors.New("CONTROL_DOWNSTREAM_SEND_FAILED")
	}
	return nil
}

// RetryOnce claims one durable operator intent and attempts its downstream
// delivery. The stable intent MessageID is reused on every retry, so a send
// that races a database mark remains idempotent at the Worker protocol layer.
// A stale assignment is terminal for the intent; transport failure releases
// it for a later retry.
func (s *Service) RetryOnce(ctx context.Context, lease, retryDelay time.Duration) (bool, error) {
	if s == nil || s.backend == nil {
		return false, errors.New("controlplane is unavailable")
	}
	store, ok := s.backend.(IntentStore)
	if !ok || s.downstream == nil {
		return false, nil
	}
	_, claimed, err := s.retryOnceIntent(ctx, store, lease, retryDelay)
	return claimed, err
}

func (s *Service) retryOnceIntent(ctx context.Context, store IntentStore, lease, retryDelay time.Duration) (ControlIntent, bool, error) {
	claimID, err := controlUUID()
	if err != nil {
		return ControlIntent{}, false, errors.New("CONTROL_CLAIM_ID_FAILED")
	}
	intent, claimed, err := store.ClaimNextControlIntent(ctx, claimID, lease)
	if err != nil || !claimed {
		return intent, claimed, err
	}
	binding, err := store.ControlBindingForIntent(ctx, intent)
	if err != nil {
		_, markErr := store.MarkControlIntentStale(ctx, intent.IntentID, intent.ClaimID, stableOperatorError(err))
		if markErr != nil {
			return intent, true, markErr
		}
		return intent, true, nil
	}
	task, err := controlMessageWithID(binding, &agentv2.MasterTaskMessage_CancelTask{
		CancelTask: &agentv2.CancelTask{ReasonCode: intent.ReasonCode},
	}, intent.MessageID)
	if err != nil {
		return intent, true, err
	}
	if err := s.downstream.SendTask(ctx, binding.WorkerID, task); err != nil {
		delay := controlRetryDelay(retryDelay, intent.AttemptCount)
		_, releaseErr := store.ReleaseControlIntent(ctx, intent.IntentID, intent.ClaimID, delay, "CONTROL_DOWNSTREAM_SEND_FAILED")
		if releaseErr != nil {
			return intent, true, releaseErr
		}
		return intent, true, errors.New("CONTROL_DOWNSTREAM_SEND_FAILED")
	}
	if _, err := store.MarkControlIntentDelivered(ctx, intent.IntentID, intent.ClaimID); err != nil {
		return intent, true, err
	}
	return intent, true, nil
}

// controlRetryDelay applies bounded exponential backoff on repeated downstream
// control send failures while preserving exact base retryDelay on the first
// attempt (or when retryDelay <= 0).
func controlRetryDelay(base time.Duration, attemptCount int64) time.Duration {
	if base <= 0 || attemptCount <= 1 {
		return base
	}
	maxDelay := 60 * time.Second
	if base > maxDelay {
		maxDelay = base
	}
	delay := base
	for step := int64(1); step < attemptCount && delay < maxDelay; step++ {
		if delay > maxDelay/2 {
			delay = maxDelay
			break
		}
		delay *= 2
	}
	return delay
}

func (s *Service) RenewLease(ctx context.Context, principal identity.Principal, dispatchID, tokenSHA256 string, generation int64, seconds int) (time.Time, error) {
	if s == nil || s.backend == nil {
		return time.Time{}, errors.New("controlplane is unavailable")
	}
	expires, err := s.backend.RenewLease(ctx, principal, dispatchID, tokenSHA256, generation, seconds)
	if err != nil {
		return time.Time{}, err
	}
	if err = s.sendRenew(ctx, principal, dispatchID, seconds); err != nil {
		return expires, err
	}
	return expires, nil
}

func (s *Service) ReplaceExpiredDispatch(ctx context.Context, principal identity.Principal, oldDispatch, lossMessage,
	newAdmission, newAttempt, newDispatch, newMessage, idempotencyKey, leaseToken string,
	leaseSeconds int, taskPayload []byte) (ReplacementCommit, error) {
	if s == nil || s.backend == nil {
		return ReplacementCommit{}, errors.New("controlplane is unavailable")
	}
	return s.backend.ReplaceExpiredDispatch(ctx, principal, oldDispatch, lossMessage, newAdmission,
		newAttempt, newDispatch, newMessage, idempotencyKey, leaseToken, leaseSeconds, taskPayload)
}

func (s *Service) binding(ctx context.Context, principal identity.Principal, dispatchID string) (AssignmentBinding, error) {
	provider, ok := s.backend.(BindingProvider)
	if !ok {
		return AssignmentBinding{}, errors.New("controlplane binding provider is required")
	}
	return provider.ControlBinding(ctx, principal, dispatchID)
}

func (s *Service) operatorBinding(ctx context.Context, principal OperatorPrincipal, dispatchID string) (AssignmentBinding, error) {
	provider, ok := s.backend.(OperatorBindingProvider)
	if !ok {
		return AssignmentBinding{}, errors.New("operator control binding provider is required")
	}
	return provider.ControlBindingOperator(ctx, principal, dispatchID)
}

func (s *Service) sendCancel(ctx context.Context, principal identity.Principal, dispatchID, reason string) error {
	if s.downstream == nil {
		return nil
	}
	binding, err := s.binding(ctx, principal, dispatchID)
	if err != nil {
		return err
	}
	task, err := controlMessage(binding, &agentv2.MasterTaskMessage_CancelTask{CancelTask: &agentv2.CancelTask{ReasonCode: reason}})
	if err != nil {
		return err
	}
	if err := s.downstream.SendTask(ctx, binding.WorkerID, task); err != nil {
		return errors.New("CONTROL_DOWNSTREAM_SEND_FAILED")
	}
	return nil
}

func (s *Service) sendCancelOperator(ctx context.Context, principal OperatorPrincipal, dispatchID, reason string) error {
	if s.downstream == nil {
		return nil
	}
	binding, err := s.operatorBinding(ctx, principal, dispatchID)
	if err != nil {
		return err
	}
	task, err := controlMessage(binding, &agentv2.MasterTaskMessage_CancelTask{CancelTask: &agentv2.CancelTask{ReasonCode: reason}})
	if err != nil {
		return err
	}
	if err := s.downstream.SendTask(ctx, binding.WorkerID, task); err != nil {
		return errors.New("CONTROL_DOWNSTREAM_SEND_FAILED")
	}
	return nil
}

func validateOperatorPrincipal(principal OperatorPrincipal) error {
	if principal.ID == "" || (principal.Role != OperatorRole && principal.Role != AdminRole) ||
		principal.ID != fmt.Sprintf("uid:%d", principal.UID) {
		return errors.New("CONTROL_OPERATOR_IDENTITY_INVALID")
	}
	return nil
}

// ValidateOperatorPrincipal is shared by local transports and durable
// adapters. It rejects hand-built identities that are not derived from a
// peer UID, while keeping the actual UID/GID allow-list at the transport.
func ValidateOperatorPrincipal(principal OperatorPrincipal) error {
	return validateOperatorPrincipal(principal)
}

// PeerCredentials is the small OS-neutral credential projection used by the
// local control transport. Linux fills it from SO_PEERCRED; Windows Named
// Pipe support is intentionally a separate slice.
type PeerCredentials struct {
	PID uint32
	UID uint32
	GID uint32
}

// OperatorPolicy maps explicitly approved local UIDs/GIDs to operator or
// admin authority. There is no implicit root or current-user grant.
type OperatorPolicy struct {
	OperatorUIDs []uint32
	AdminUIDs    []uint32
	OperatorGIDs []uint32
	AdminGIDs    []uint32
}

func (p OperatorPolicy) Principal(credentials PeerCredentials) (OperatorPrincipal, error) {
	role := ""
	if containsUint32(p.OperatorGIDs, credentials.GID) || containsUint32(p.OperatorUIDs, credentials.UID) {
		role = OperatorRole
	}
	if containsUint32(p.AdminGIDs, credentials.GID) || containsUint32(p.AdminUIDs, credentials.UID) {
		role = AdminRole
	}
	if role == "" {
		return OperatorPrincipal{}, errors.New("CONTROL_OPERATOR_UNAUTHORIZED")
	}
	principal := OperatorPrincipal{ID: "uid:" + strconv.FormatUint(uint64(credentials.UID), 10), Role: role,
		UID: credentials.UID, GID: credentials.GID}
	if err := ValidateOperatorPrincipal(principal); err != nil {
		return OperatorPrincipal{}, err
	}
	return principal, nil
}

func containsUint32(values []uint32, value uint32) bool {
	for _, candidate := range values {
		if candidate == value {
			return true
		}
	}
	return false
}

func stableOperatorError(err error) string {
	if err == nil {
		return ""
	}
	value := err.Error()
	if strings.HasPrefix(value, "CONTROL_") || strings.HasPrefix(value, "PG_") || strings.HasPrefix(value, "GATEWAY_") {
		return value
	}
	return "CONTROL_OPERATOR_FAILED"
}

func (s *Service) sendRenew(ctx context.Context, principal identity.Principal, dispatchID string, seconds int) error {
	if s.downstream == nil {
		return nil
	}
	binding, err := s.binding(ctx, principal, dispatchID)
	if err != nil {
		return err
	}
	task, err := controlMessage(binding, &agentv2.MasterTaskMessage_LeaseRenew{LeaseRenew: &agentv2.LeaseRenew{LeaseSeconds: uint32(seconds)}})
	if err != nil {
		return err
	}
	if durable, ok := s.backend.(interface {
		PersistLeaseControl(context.Context, identity.Principal, *agentv2.MasterTaskMessage) error
	}); ok {
		if err := durable.PersistLeaseControl(ctx, principal, task); err != nil {
			return err
		}
	}
	if err := s.downstream.SendTask(ctx, binding.WorkerID, task); err != nil {
		return errors.New("CONTROL_DOWNSTREAM_SEND_FAILED")
	}
	return nil
}

func controlMessage(binding AssignmentBinding, body any) (*agentv2.MasterTaskMessage, error) {
	messageID, err := controlUUID()
	if err != nil {
		return nil, errors.New("CONTROL_MESSAGE_ID_FAILED")
	}
	return controlMessageWithID(binding, body, messageID)
}

func controlMessageWithID(binding AssignmentBinding, body any, messageID string) (*agentv2.MasterTaskMessage, error) {
	if binding.RunID == "" || binding.AttemptID == "" || binding.DispatchID == "" || binding.WorkerID == "" ||
		len(binding.LeaseToken) < 16 || binding.FencingGeneration == 0 || binding.CreatedAt.IsZero() ||
		!uuidPattern.MatchString(messageID) {
		return nil, errors.New("CONTROL_BINDING_INVALID")
	}
	envelope := &agentv2.TaskEnvelope{ProtocolVersion: "crawler.agent.v2", MessageId: messageID,
		RunId: binding.RunID, AttemptId: binding.AttemptID, DispatchId: binding.DispatchID,
		WorkerId: binding.WorkerID, LeaseToken: binding.LeaseToken,
		FencingGeneration: proto.Uint64(binding.FencingGeneration), CreatedAt: timestamppb.New(binding.CreatedAt)}
	if envelope.CreatedAt.CheckValid() != nil {
		return nil, errors.New("CONTROL_BINDING_INVALID")
	}
	message := &agentv2.MasterTaskMessage{Envelope: envelope}
	switch value := body.(type) {
	case *agentv2.MasterTaskMessage_CancelTask:
		message.Body = value
	case *agentv2.MasterTaskMessage_LeaseRenew:
		message.Body = value
	default:
		return nil, errors.New("CONTROL_BODY_INVALID")
	}
	return message, nil
}

var uuidPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

func controlUUID() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	raw[6] = (raw[6] & 0x0f) | 0x40
	raw[8] = (raw[8] & 0x3f) | 0x80
	text := hex.EncodeToString(raw[:])
	return text[:8] + "-" + text[8:12] + "-" + text[12:16] + "-" + text[16:20] + "-" + text[20:], nil
}
