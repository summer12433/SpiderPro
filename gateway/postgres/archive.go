package postgres

import (
	"context"
	"crypto/subtle"
	"math"
	"time"

	"crawler-platform/contracts/gateway/identity"
	"crawler-platform/contracts/gateway/server"
	v2 "crawler-platform/contracts/gen/agent/v2"
	recovery "crawler-platform/contracts/gen/recovery/v1"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const archiveWindow = 24 * time.Hour

// RebindArchive never returns an Offer or mutates task state/leases.
// It lets the original authenticated Worker recover a terminal RESULT's
// archive binding and best-effort ACKs any retained resolved delivery handle
// after commit. Existing DataBatch handling remains original-attempt scoped.
func (b *Backend) RebindArchive(ctx context.Context, p identity.Principal, request *recovery.RebindRequest) (*recovery.RebindResponse, error) {
	if request == nil || len(request.ProtoReflect().GetUnknown()) != 0 || proto.Size(request) > 4096 ||
		!canonicalUUID.MatchString(request.RunId) || !canonicalUUID.MatchString(request.AttemptId) || !canonicalUUID.MatchString(request.DispatchId) ||
		!canonicalUUID.MatchString(request.TerminalMessageId) || !fingerprint.MatchString(request.TokenSha256) ||
		request.FencingGeneration == 0 || request.FencingGeneration > math.MaxInt64 {
		return nil, fail("PG_ARCHIVE_REQUEST_INVALID")
	}
	if request.WorkerId != p.WorkerID {
		return nil, fail("PG_ARCHIVE_IDENTITY_MISMATCH")
	}
	tx, err := b.begin(ctx)
	if err != nil {
		return nil, err
	}
	defer rollback(tx)
	if err = checkPrincipal(ctx, tx, p); err != nil {
		return nil, err
	}
	a, err := load(ctx, tx, request.DispatchId)
	if err != nil {
		return nil, err
	}
	if a.worker != p.WorkerID || a.run != request.RunId || a.attempt != request.AttemptId || uint64(a.generation) != request.FencingGeneration ||
		subtle.ConstantTimeCompare([]byte(a.tokenHash), []byte(request.TokenSha256)) != 1 {
		return nil, fail("PG_ARCHIVE_IDENTITY_MISMATCH")
	}
	var outcome, statusName string
	var originalMessage *string
	var inWindow bool
	err = tx.QueryRow(ctx, `SELECT d.outcome,d.terminal_status,a.terminal_message_id::text,
 d.committed_at<=clock_timestamp() AND d.committed_at>clock_timestamp()-($2::bigint*interval '1 second')
 FROM crawler.dispatch_resolutions d JOIN crawler.run_attempts a ON a.attempt_id=d.attempt_id
 WHERE d.dispatch_id=$1 AND d.outcome='terminal'`, request.DispatchId, int64(archiveWindow/time.Second)).Scan(&outcome, &statusName, &originalMessage, &inWindow)
	if err == pgx.ErrNoRows {
		return nil, fail("PG_ARCHIVE_NOT_TERMINAL")
	}
	if err != nil {
		return nil, safe(err)
	}
	if !inWindow {
		return nil, fail("PG_ARCHIVE_WINDOW_EXPIRED")
	}
	if a.accepted == nil || originalMessage == nil || *originalMessage != request.TerminalMessageId || outcome != "terminal" || a.attemptState != statusName || terminalStatus(statusName) == v2.TerminalStatus_TERMINAL_UNSPECIFIED {
		return nil, fail("PG_ARCHIVE_MESSAGE_CONFLICT")
	}
	var token string
	if err = tx.QueryRow(ctx, `SELECT task_payload->>'lease_token' FROM crawler.outbox_messages WHERE dispatch_id=$1`, request.DispatchId).Scan(&token); err != nil {
		return nil, safe(err)
	}
	if subtle.ConstantTimeCompare([]byte(digest([]byte(token))), []byte(a.tokenHash)) != 1 {
		return nil, fail("PG_ARCHIVE_IDENTITY_MISMATCH")
	}
	id, err := uuid()
	if err != nil {
		return nil, fail("PG_ARCHIVE_COMMIT_ID_FAILED")
	}
	envelope := &v2.TaskEnvelope{ProtocolVersion: "crawler.agent.v2", MessageId: id, RunId: a.run, AttemptId: a.attempt, DispatchId: request.DispatchId,
		WorkerId: a.worker, LeaseToken: token, FencingGeneration: proto.Uint64(uint64(a.generation)), CreatedAt: timestamppb.Now()}
	if server.ValidateEnvelope(envelope, p.WorkerID) != nil {
		return nil, fail("PG_ARCHIVE_REQUEST_INVALID")
	}
	// Rebinding is a replay of the original Outbox binding, not a new terminal
	// event or execution admission. Existing immutable audit vocabulary suffices.
	if _, err = tx.Exec(ctx, `INSERT INTO crawler.audit_events(event_id,occurred_at,actor_kind,actor_id,action,outcome,
 worker_id,run_id,attempt_id,dispatch_id,fencing_generation,payload_sha256,certificate_sha256)
 VALUES($1,clock_timestamp(),'worker',$2,'dispatch.outbox.replayed','duplicate',$2,$3,$4,$5,$6,$7,$8)`, id, p.WorkerID, a.run, a.attempt, request.DispatchId, a.generation, a.payloadHash, p.CertificateSHA256); err != nil {
		return nil, safe(err)
	}
	if err = checkPrincipal(ctx, tx, p); err != nil {
		return nil, err
	}
	// Recheck database wall clock after lock/IO waits, before releasing token.
	if err = tx.QueryRow(ctx, `SELECT committed_at<=clock_timestamp() AND committed_at>clock_timestamp()-($2::bigint*interval '1 second') FROM crawler.dispatch_resolutions WHERE dispatch_id=$1`, request.DispatchId, int64(archiveWindow/time.Second)).Scan(&inWindow); err != nil {
		return nil, safe(err)
	}
	if !inWindow {
		return nil, fail("PG_ARCHIVE_WINDOW_EXPIRED")
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, safe(err)
	}
	if _, ok := b.source.(DeliveryAcker); ok {
		_, _ = b.AckResolvedDelivery(ctx, p, request.DispatchId, b.relayResolution())
	}
	return &recovery.RebindResponse{Envelope: envelope, TerminalCommitted: &v2.TerminalCommitted{ReportMessageId: *originalMessage, Status: terminalStatus(statusName)}}, nil
}

var _ server.ArchiveBackend = (*Backend)(nil)
