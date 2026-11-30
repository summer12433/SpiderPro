package postgres

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"math"
	"time"

	"crawler-platform/contracts/gateway/identity"
	"crawler-platform/contracts/gateway/server"
	v2 "crawler-platform/contracts/gen/agent/v2"
	controlv1 "crawler-platform/contracts/gen/control/v1"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func controlRequestValid(r *controlv1.BindRequest, p identity.Principal) bool {
	return r != nil && len(r.ProtoReflect().GetUnknown()) == 0 && r.WorkerId == p.WorkerID && canonicalUUID.MatchString(r.RunId) && canonicalUUID.MatchString(r.AttemptId) && canonicalUUID.MatchString(r.DispatchId) && r.FencingGeneration > 0 && r.FencingGeneration <= math.MaxInt64 && fingerprint.MatchString(r.TokenSha256)
}
func controlAssignment(ctx context.Context, tx pgx.Tx, p identity.Principal, r *controlv1.BindRequest) (authorization, error) {
	var none authorization
	if !controlRequestValid(r, p) {
		return none, fail("PG_CONTROL_BINDING_INVALID")
	}
	if err := checkPrincipal(ctx, tx, p); err != nil {
		return none, err
	}
	a, err := load(ctx, tx, r.DispatchId)
	if err != nil {
		return none, err
	}
	if a.run != r.RunId || a.attempt != r.AttemptId || a.worker != r.WorkerId || uint64(a.generation) != r.FencingGeneration || a.activeAttempt != a.attempt || a.generation != a.runGeneration || a.accepted == nil || subtle.ConstantTimeCompare([]byte(a.tokenHash), []byte(r.TokenSha256)) != 1 {
		return none, fail("PG_CONTROL_BINDING_STALE")
	}
	return a, nil
}
func controlEnvelope(a authorization, dispatch, id string) (*v2.TaskEnvelope, error) {
	var payload struct {
		LeaseToken string `json:"lease_token"`
	}
	if json.Unmarshal([]byte(a.payload), &payload) != nil || digest([]byte(payload.LeaseToken)) != a.tokenHash {
		return nil, fail("PG_CONTROL_BINDING_INVALID")
	}
	e := &v2.TaskEnvelope{ProtocolVersion: "crawler.agent.v2", MessageId: id, RunId: a.run, AttemptId: a.attempt, DispatchId: dispatch, WorkerId: a.worker, FencingGeneration: proto.Uint64(uint64(a.generation)), LeaseToken: payload.LeaseToken, CreatedAt: timestamppb.New(a.created)}
	if server.ValidateEnvelope(e, a.worker) != nil {
		return nil, fail("PG_CONTROL_BINDING_INVALID")
	}
	return e, nil
}

func (b *Backend) BindExecution(ctx context.Context, p identity.Principal, r *controlv1.BindRequest) (*controlv1.BindResponse, error) {
	tx, err := b.begin(ctx)
	if err != nil {
		return nil, err
	}
	defer rollback(tx)
	a, err := controlAssignment(ctx, tx, p, r)
	if err != nil {
		return nil, err
	}
	if !a.live || !a.unresolved || (a.attemptState != "LEASED" && a.attemptState != "RUNNING") || (a.runState != "LEASED" && a.runState != "RUNNING") {
		return nil, fail("PG_CONTROL_BINDING_STALE")
	}
	id, err := uuid()
	if err != nil {
		return nil, fail("PG_CONTROL_ID_FAILED")
	}
	e, err := controlEnvelope(a, r.DispatchId, id)
	if err != nil {
		return nil, err
	}
	response := &controlv1.BindResponse{Envelope: e}
	rows, err := tx.Query(ctx, `SELECT i.message_id::text,i.reason_code FROM crawler.control_intent_worker_projection i WHERE i.dispatch_id=$1 AND i.worker_id=$2 AND i.stale_at IS NULL AND NOT EXISTS(SELECT 1 FROM crawler.execution_control_receipts x WHERE x.control_message_id=i.message_id) ORDER BY i.message_id`, r.DispatchId, p.WorkerID)
	if err != nil {
		return nil, safe(err)
	}
	for rows.Next() {
		var message, reason string
		if rows.Scan(&message, &reason) != nil {
			rows.Close()
			return nil, fail("PG_CONTROL_PENDING_INVALID")
		}
		env, eErr := controlEnvelope(a, r.DispatchId, message)
		if eErr != nil {
			rows.Close()
			return nil, eErr
		}
		response.PendingControls = append(response.PendingControls, &v2.MasterTaskMessage{Envelope: env, Body: &v2.MasterTaskMessage_CancelTask{CancelTask: &v2.CancelTask{ReasonCode: reason}}})
	}
	rows.Close()
	if rows.Err() != nil {
		return nil, safe(rows.Err())
	}
	rows, err = tx.Query(ctx, `SELECT c.message_id::text,c.lease_seconds FROM crawler.lease_control_commands c WHERE c.dispatch_id=$1 AND c.worker_id=$2 AND NOT EXISTS(SELECT 1 FROM crawler.execution_control_receipts x WHERE x.control_message_id=c.message_id) ORDER BY c.created_at,c.message_id`, r.DispatchId, p.WorkerID)
	if err != nil {
		return nil, safe(err)
	}
	for rows.Next() {
		var message string
		var seconds uint32
		if rows.Scan(&message, &seconds) != nil {
			rows.Close()
			return nil, fail("PG_CONTROL_PENDING_INVALID")
		}
		env, eErr := controlEnvelope(a, r.DispatchId, message)
		if eErr != nil {
			rows.Close()
			return nil, eErr
		}
		response.PendingControls = append(response.PendingControls, &v2.MasterTaskMessage{Envelope: env, Body: &v2.MasterTaskMessage_LeaseRenew{LeaseRenew: &v2.LeaseRenew{LeaseSeconds: seconds}}})
	}
	rows.Close()
	if rows.Err() != nil {
		return nil, safe(rows.Err())
	}
	if len(response.PendingControls) > 32 {
		return nil, fail("PG_CONTROL_PENDING_QUOTA")
	}
	var now, expires time.Time
	if err = tx.QueryRow(ctx, `SELECT clock_timestamp(),lease_expires_at FROM crawler.run_attempts WHERE attempt_id=$1`, a.attempt).Scan(&now, &expires); err != nil {
		return nil, safe(err)
	}
	if !expires.After(now) {
		return nil, fail("PG_CONTROL_BINDING_STALE")
	}
	if err = checkPrincipal(ctx, tx, p); err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, safe(err)
	}
	response.ServerTime, response.LeaseExpiresAt = timestamppb.New(now), timestamppb.New(expires)
	return response, nil
}

func (b *Backend) PersistLeaseControl(ctx context.Context, p identity.Principal, m *v2.MasterTaskMessage) error {
	if m == nil || m.GetLeaseRenew() == nil || server.ValidateEnvelope(m.Envelope, p.WorkerID) != nil || len(m.ProtoReflect().GetUnknown()) != 0 || len(m.GetLeaseRenew().ProtoReflect().GetUnknown()) != 0 || proto.Size(m) > 8192 {
		return fail("PG_CONTROL_COMMAND_INVALID")
	}
	e := m.Envelope
	r := &controlv1.BindRequest{WorkerId: e.WorkerId, RunId: e.RunId, AttemptId: e.AttemptId, DispatchId: e.DispatchId, FencingGeneration: e.GetFencingGeneration(), TokenSha256: digest([]byte(e.LeaseToken))}
	tx, err := b.begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	a, err := controlAssignment(ctx, tx, p, r)
	if err != nil {
		return err
	}
	if !a.live || !e.CreatedAt.AsTime().Equal(a.created) {
		return fail("PG_CONTROL_COMMAND_INVALID")
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(m)
	if err != nil {
		return fail("PG_CONTROL_COMMAND_INVALID")
	}
	if _, err = tx.Exec(ctx, `SELECT crawler.persist_lease_control($1,$2,$3,$4,$5)`, e.DispatchId, e.MessageId, digest(raw), m.GetLeaseRenew().LeaseSeconds, e.CreatedAt.AsTime()); err != nil {
		return safe(err)
	}
	if err = tx.Commit(ctx); err != nil {
		return safe(err)
	}
	return nil
}

func (b *Backend) ConfirmControl(ctx context.Context, p identity.Principal, r *controlv1.ControlReceipt) (*controlv1.ControlCommitted, error) {
	if r == nil || !controlRequestValid(r.Binding, p) || len(r.ProtoReflect().GetUnknown()) != 0 || !canonicalUUID.MatchString(r.ControlMessageId) || !fingerprint.MatchString(r.MessageSha256) || proto.Size(r) > 8192 {
		return nil, fail("PG_CONTROL_RECEIPT_INVALID")
	}
	kind, statusName := "", ""
	switch r.Kind {
	case controlv1.ControlKind_CANCEL:
		kind = "CANCEL"
	case controlv1.ControlKind_LEASE_RENEW:
		kind = "LEASE_RENEW"
	default:
		return nil, fail("PG_CONTROL_RECEIPT_INVALID")
	}
	var expiry any
	switch r.Status {
	case controlv1.ControlStatus_APPLIED:
		statusName = "APPLIED"
		if r.Code != "" {
			return nil, fail("PG_CONTROL_RECEIPT_INVALID")
		}
		if kind == "LEASE_RENEW" {
			if r.LeaseExpiresAt == nil || r.LeaseExpiresAt.CheckValid() != nil {
				return nil, fail("PG_CONTROL_RECEIPT_INVALID")
			}
			expiry = r.LeaseExpiresAt.AsTime()
		} else if r.LeaseExpiresAt != nil {
			return nil, fail("PG_CONTROL_RECEIPT_INVALID")
		}
	case controlv1.ControlStatus_REJECTED:
		statusName = "REJECTED"
		if r.LeaseExpiresAt != nil || (r.Code != "WORKER_CONTROL_EXECUTION_FAILED" && r.Code != "WORKER_CONTROL_LEASE_EXPIRED" && r.Code != "WORKER_CONTROL_LEASE_RESULT_INVALID") {
			return nil, fail("PG_CONTROL_RECEIPT_INVALID")
		}
	default:
		return nil, fail("PG_CONTROL_RECEIPT_INVALID")
	}
	tx, err := b.begin(ctx)
	if err != nil {
		return nil, err
	}
	defer rollback(tx)
	a, err := controlAssignment(ctx, tx, p, r.Binding)
	if err != nil {
		return nil, err
	}
	if kind == "CANCEL" {
		var reason string
		if err = tx.QueryRow(ctx, `SELECT reason_code FROM crawler.control_intent_worker_projection WHERE message_id=$1 AND dispatch_id=$2`, r.ControlMessageId, r.Binding.DispatchId).Scan(&reason); err != nil {
			return nil, fail("PG_CONTROL_COMMAND_UNKNOWN")
		}
		e, eErr := controlEnvelope(a, r.Binding.DispatchId, r.ControlMessageId)
		if eErr != nil {
			return nil, eErr
		}
		m := &v2.MasterTaskMessage{Envelope: e, Body: &v2.MasterTaskMessage_CancelTask{CancelTask: &v2.CancelTask{ReasonCode: reason}}}
		raw, _ := (proto.MarshalOptions{Deterministic: true}).Marshal(m)
		if digest(raw) != r.MessageSha256 {
			return nil, fail("PG_CONTROL_DIGEST_CONFLICT")
		}
	} else {
		var expected string
		if err = tx.QueryRow(ctx, `SELECT message_sha256 FROM crawler.lease_control_commands WHERE message_id=$1 AND dispatch_id=$2`, r.ControlMessageId, r.Binding.DispatchId).Scan(&expected); err != nil || expected != r.MessageSha256 {
			return nil, fail("PG_CONTROL_COMMAND_UNKNOWN")
		}
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(r)
	if err != nil {
		return nil, fail("PG_CONTROL_RECEIPT_INVALID")
	}
	id, err := uuid()
	if err != nil {
		return nil, fail("PG_CONTROL_ID_FAILED")
	}
	response := &controlv1.ControlCommitted{ControlMessageId: r.ControlMessageId}
	err = tx.QueryRow(ctx, `SELECT out_commit::text,out_duplicate FROM crawler.commit_execution_control($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`, r.ControlMessageId, id, r.Binding.DispatchId, p.WorkerID, r.Binding.FencingGeneration, kind, statusName, r.MessageSha256, digest(raw), r.Code, expiry, p.CertificateSHA256).Scan(&response.CommitId, &response.Duplicate)
	if err != nil {
		return nil, safe(err)
	}
	if err = checkPrincipal(ctx, tx, p); err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, safe(err)
	}
	return response, nil
}

var _ server.ExecutionControlBackend = (*Backend)(nil)
