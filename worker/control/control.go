// Package control reduces authenticated Master v2 controls against an explicit
// Worker-local assignment. It is not a network client, OS executor or wire ACK.
package control

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"reflect"
	"regexp"
	"time"
	"unicode/utf8"

	agentv2 "crawler-platform/contracts/gen/agent/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const protocolVersion = "crawler.agent.v2"

var (
	uuidPattern   = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
	reasonPattern = regexp.MustCompile(`^[A-Z0-9_]{1,64}$`)
	workerPattern = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)
	digestPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

type Kind string

const (
	KindCancel     Kind = "CANCEL"
	KindLeaseRenew Kind = "LEASE_RENEW"
)

type Status string

const (
	StatusPending  Status = "PENDING"
	StatusApplied  Status = "APPLIED"
	StatusRejected Status = "REJECTED"
)

// Assignment comes from the authenticated Agent's current authority, not from
// the incoming control. Tokens never enter the ledger or formatted diagnostics.
type Assignment struct {
	RunID, AttemptID, DispatchID, WorkerID string
	FencingGeneration                      uint64
	LeaseToken                             string `json:"-"`
	LeaseExpiresAt                         time.Time
}

func (a Assignment) Format(s fmt.State, _ rune) {
	_, _ = fmt.Fprintf(s, "Assignment{worker=%s generation=%d token=[REDACTED]}", a.WorkerID, a.FencingGeneration)
}

// Ack is a local result ONLY. It is neither v2 DurableAck (log/event prefix)
// nor a Worker-to-Master ControlAck. Duplicate preserves APPLIED/REJECTED.
type Ack struct {
	MessageID         string    `json:"message_id"`
	DispatchID        string    `json:"dispatch_id"`
	RunID             string    `json:"run_id"`
	AttemptID         string    `json:"attempt_id"`
	WorkerID          string    `json:"worker_id"`
	FencingGeneration uint64    `json:"fencing_generation"`
	Kind              Kind      `json:"kind"`
	Status            Status    `json:"status"`
	Duplicate         bool      `json:"duplicate,omitempty"`
	Code              string    `json:"code,omitempty"`
	MessageDigest     string    `json:"message_digest"`
	LeaseExpiresAt    time.Time `json:"lease_expires_at,omitempty"`
}
type LedgerRecord struct {
	Ack       Ack       `json:"ack"`
	State     string    `json:"state"`
	UpdatedAt time.Time `json:"updated_at"`
	Confirmed bool      `json:"confirmed,omitempty"`
}

const (
	statePending = "PENDING"
	stateFinal   = "FINAL"
)

// PutPending is atomic insert-if-absent. Only true grants execution. PutFinal
// requires matching PENDING and never rewrites a different FINAL outcome.
type Store interface {
	Get(context.Context, string) (LedgerRecord, bool, error)
	PutPending(context.Context, string, LedgerRecord) (bool, error)
	PutFinal(context.Context, string, LedgerRecord) error
}
type Executor interface {
	// A callback's success is not proof of an actual OS process cancellation.
	Cancel(context.Context, Assignment, string) error
	// Return the actual applied local deadline, not a fabricated success time.
	RenewLease(context.Context, Assignment, uint32) (time.Time, error)
}
type Reducer struct{ store Store }

func NewReducer(store Store) (*Reducer, error) {
	if nilLike(store) {
		return nil, errors.New("WORKER_CONTROL_STORE_REQUIRED")
	}
	return &Reducer{store: store}, nil
}

// Handle requires prior Master authentication by its caller. PENDING is
// committed before the callback, FINAL before success. Ambiguous PENDING replay
// never automatically repeats an effect. Real Agent/recovery wiring is separate.
func (r *Reducer) Handle(ctx context.Context, a Assignment, message *agentv2.MasterTaskMessage, executor Executor) (Ack, error) {
	if r == nil || nilLike(r.store) {
		return Ack{}, errors.New("WORKER_CONTROL_STORE_REQUIRED")
	}
	if ctx == nil {
		return Ack{}, errors.New("WORKER_CONTROL_CONTEXT_REQUIRED")
	}
	if err := ctx.Err(); err != nil {
		return Ack{}, err
	}
	kind, err := validateMessage(a, message)
	if err != nil {
		return rejectedAck(kind, err), nil
	}
	message = proto.Clone(message).(*agentv2.MasterTaskMessage)
	digest, err := messageDigest(message)
	if err != nil {
		return Ack{}, err
	}
	id := message.Envelope.MessageId
	if old, ok, err := r.store.Get(ctx, id); err != nil {
		return Ack{}, err
	} else if ok {
		return replayResult(message, kind, digest, old), nil
	}
	if nilLike(executor) {
		// Missing runtime wiring is not a durable business rejection. A later
		// correctly wired caller must still be able to handle this message.
		return Ack{}, errors.New("WORKER_CONTROL_EXECUTOR_REQUIRED")
	}
	if a.LeaseExpiresAt.IsZero() || !time.Now().Before(a.LeaseExpiresAt) {
		return baseAck(message, kind, digest, StatusRejected, "WORKER_CONTROL_LEASE_EXPIRED"), nil
	}
	ack := baseAck(message, kind, digest, StatusPending, "")
	inserted, err := r.store.PutPending(ctx, id, LedgerRecord{Ack: ack, State: statePending, UpdatedAt: time.Now().UTC()})
	if err != nil {
		return Ack{}, err
	}
	if !inserted {
		old, ok, err := r.store.Get(ctx, id)
		if err != nil {
			return Ack{}, err
		}
		if !ok {
			return Ack{}, errors.New("WORKER_CONTROL_STORE_CORRUPT")
		}
		return replayResult(message, kind, digest, old), nil
	}
	if err := ctx.Err(); err != nil {
		// Reservation may already be durable, but cancelled work must not run.
		// PENDING remains conservative until a recovery policy reconciles it.
		return Ack{}, err
	}
	// Slow disk writes must not revive authority that expired during fsync.
	if !time.Now().Before(a.LeaseExpiresAt) {
		ack.Status, ack.Code = StatusRejected, "WORKER_CONTROL_LEASE_EXPIRED"
	} else {
		if kind == KindCancel {
			err = executor.Cancel(ctx, a, message.GetCancelTask().ReasonCode)
		} else {
			ack.LeaseExpiresAt, err = executor.RenewLease(ctx, a, message.GetLeaseRenew().LeaseSeconds)
			ack.LeaseExpiresAt = ack.LeaseExpiresAt.UTC().Round(0)
		}
		ack.Status = StatusApplied
		if err != nil {
			ack.Status, ack.Code, ack.LeaseExpiresAt = StatusRejected, "WORKER_CONTROL_EXECUTION_FAILED", time.Time{}
		} else if kind == KindLeaseRenew && (ack.LeaseExpiresAt.IsZero() || !time.Now().Before(ack.LeaseExpiresAt) || ack.LeaseExpiresAt.Before(a.LeaseExpiresAt)) {
			ack.Status, ack.Code, ack.LeaseExpiresAt = StatusRejected, "WORKER_CONTROL_LEASE_RESULT_INVALID", time.Time{}
		}
	}
	if err := r.store.PutFinal(ctx, id, LedgerRecord{Ack: ack, State: stateFinal, UpdatedAt: time.Now().UTC()}); err != nil {
		return Ack{}, err
	}
	return ack, nil
}
func replayResult(message *agentv2.MasterTaskMessage, kind Kind, digest string, old LedgerRecord) Ack {
	if old.Ack.MessageDigest != digest || old.Ack.Kind != kind {
		return baseAck(message, kind, digest, StatusRejected, "WORKER_CONTROL_MESSAGE_CONFLICT")
	}
	if old.State != stateFinal {
		ack := baseAck(message, kind, digest, StatusRejected, "WORKER_CONTROL_EFFECT_UNKNOWN")
		ack.Duplicate = true
		return ack
	}
	old.Ack.Duplicate = true
	return old.Ack
}
func validateMessage(a Assignment, message *agentv2.MasterTaskMessage) (Kind, error) {
	if message == nil || message.Envelope == nil {
		return "", errors.New("WORKER_CONTROL_ENVELOPE_REQUIRED")
	}
	if proto.Size(message) > 8192 {
		return "", errors.New("WORKER_CONTROL_FRAME_TOO_LARGE")
	}
	e := message.Envelope
	if e.ProtocolVersion != protocolVersion {
		return "", errors.New("WORKER_CONTROL_VERSION_INVALID")
	}
	if !uuidPattern.MatchString(e.MessageId) || !uuidPattern.MatchString(e.RunId) || !uuidPattern.MatchString(e.AttemptId) || !uuidPattern.MatchString(e.DispatchId) {
		return "", errors.New("WORKER_CONTROL_ID_INVALID")
	}
	if e.WorkerId != a.WorkerID || e.RunId != a.RunID || e.AttemptId != a.AttemptID || e.DispatchId != a.DispatchID || e.GetFencingGeneration() != a.FencingGeneration || e.LeaseToken != a.LeaseToken {
		return "", errors.New("WORKER_CONTROL_ASSIGNMENT_MISMATCH")
	}
	if !workerPattern.MatchString(e.WorkerId) || e.FencingGeneration == nil || e.GetFencingGeneration() == 0 || e.GetFencingGeneration() > math.MaxInt64 || !utf8.ValidString(e.LeaseToken) || utf8.RuneCountInString(e.LeaseToken) < 16 || utf8.RuneCountInString(e.LeaseToken) > 256 || e.CreatedAt == nil || e.CreatedAt.CheckValid() != nil {
		return "", errors.New("WORKER_CONTROL_ENVELOPE_INVALID")
	}
	if unknown(message) {
		return "", errors.New("WORKER_CONTROL_UNKNOWN_FIELD")
	}
	switch {
	case message.GetCancelTask() != nil:
		if !reasonPattern.MatchString(message.GetCancelTask().ReasonCode) {
			return KindCancel, errors.New("WORKER_CONTROL_REASON_INVALID")
		}
		return KindCancel, nil
	case message.GetLeaseRenew() != nil:
		if message.GetLeaseRenew().LeaseSeconds < 1 || message.GetLeaseRenew().LeaseSeconds > 3600 {
			return KindLeaseRenew, errors.New("WORKER_CONTROL_LEASE_INVALID")
		}
		return KindLeaseRenew, nil
	default:
		return "", errors.New("WORKER_CONTROL_BODY_INVALID")
	}
}
func baseAck(message *agentv2.MasterTaskMessage, kind Kind, digest string, status Status, code string) Ack {
	e := message.Envelope
	return Ack{MessageID: e.MessageId, DispatchID: e.DispatchId, RunID: e.RunId, AttemptID: e.AttemptId, WorkerID: e.WorkerId, FencingGeneration: e.GetFencingGeneration(), Kind: kind, Status: status, Code: code, MessageDigest: digest}
}
func rejectedAck(kind Kind, err error) Ack {
	return Ack{Kind: kind, Status: StatusRejected, Code: stableErrorCode(err)}
}
func messageDigest(message proto.Message) (string, error) {
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(message)
	if err != nil {
		return "", errors.New("WORKER_CONTROL_DIGEST_FAILED")
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}
func stableErrorCode(err error) string {
	if err == nil {
		return ""
	}
	// Arbitrary uppercase callback text is not an allowlisted error code.
	switch err.Error() {
	case "WORKER_CONTROL_ENVELOPE_REQUIRED", "WORKER_CONTROL_VERSION_INVALID", "WORKER_CONTROL_ID_INVALID", "WORKER_CONTROL_ASSIGNMENT_MISMATCH", "WORKER_CONTROL_ENVELOPE_INVALID", "WORKER_CONTROL_UNKNOWN_FIELD", "WORKER_CONTROL_REASON_INVALID", "WORKER_CONTROL_LEASE_INVALID", "WORKER_CONTROL_BODY_INVALID", "WORKER_CONTROL_FRAME_TOO_LARGE", "WORKER_CONTROL_LEASE_EXPIRED", "WORKER_CONTROL_LEASE_RESULT_INVALID":
		return err.Error()
	default:
		return "WORKER_CONTROL_EXECUTION_FAILED"
	}
}
func nilLike(v any) bool {
	if v == nil {
		return true
	}
	r := reflect.ValueOf(v)
	switch r.Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Func, reflect.Map, reflect.Slice, reflect.Chan:
		return r.IsNil()
	}
	return false
}
func unknown(message proto.Message) bool {
	return message == nil || !message.ProtoReflect().IsValid() || unknownFields(message.ProtoReflect())
}
func unknownFields(message protoreflect.Message) bool {
	if len(message.GetUnknown()) > 0 {
		return true
	}
	found := false
	message.Range(func(f protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		if f.Kind() != protoreflect.MessageKind {
			return true
		}
		if f.IsList() {
			for i := 0; i < v.List().Len(); i++ {
				if unknownFields(v.List().Get(i).Message()) {
					found = true
					break
				}
			}
		} else {
			found = unknownFields(v.Message())
		}
		return !found
	})
	return found
}
