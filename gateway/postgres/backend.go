// Package postgres implements Gateway authorization/acceptance over real PG17.
// The caller supplies an existing pool, a durable dispatch source, and a full
// Task/Profile validator. No DSN/environment lookup, queue ACK, or default mock.
package postgres

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"regexp"
	"sort"
	"sync"
	"time"
	"unicode/utf8"

	"crawler-platform/contracts/gateway/controlplane"
	"crawler-platform/contracts/gateway/identity"
	redisstream "crawler-platform/contracts/gateway/redis"
	"crawler-platform/contracts/gateway/server"
	v2 "crawler-platform/contracts/gen/agent/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type DispatchSource interface {
	Next(context.Context, string) (string, error)
}

// DeliverySource is the optional transport-aware source. It preserves the
// Redis stream entry handle without putting that transport identifier on the
// Worker protocol or in PostgreSQL business tables.
type DeliverySource interface {
	NextDelivery(context.Context, string) (redisstream.Delivery, error)
}
type DeliveryAcker interface {
	AckResolvedForWorker(context.Context, string, redisstream.Delivery, redisstream.ResolutionChecker) (bool, error)
}
type PendingDeliverySource interface {
	RecoverPending(context.Context, string, string) (string, []redisstream.Delivery, error)
}
// StaleDeliveryDiscarder is the optional transport-only XACK for a reclaimed
// delivery that can never reach the AckResolved path. Used to stop an orphaned
// dispatch from being reclaimed on every reconnect and tearing down the live
// Worker gRPC session (a head-of-line block). It never implies a business
// resolution or terminal state.
type StaleDeliveryDiscarder interface {
	DiscardStale(context.Context, string, string) error
}
type Validator func(context.Context, []byte, *v2.TaskEnvelope) error
type Backend struct {
	pool              *pgxpool.Pool
	source            DispatchSource
	validate          Validator
	authorizeRecovery func(context.Context, identity.Principal, redisstream.Delivery) (bool, error)
	refreshMu         sync.Mutex
	identityHashMu    sync.Mutex
	lastIdentityHash  map[string]string
	deliveryMu        sync.Mutex
	ackMu             sync.Mutex
	deliveries        map[string][]redisstream.Delivery
}
type Error struct {
	Code     string
	SQLState string
}

func (e *Error) Error() string { return e.Code }

// ProtocolCode exposes only the already allowlisted stable backend code to
// the wire-error mapper; it never exposes SQL text, DSNs, payloads, or tokens.
func (e *Error) ProtocolCode() string { return e.Code }
func fail(code string) error          { return &Error{Code: code} }

// ErrSourceEmpty is retryable idle. It is distinct from io.EOF, which means
// the source is closed and the offer loop may stop.
var ErrSourceEmpty = errors.New("PG_SOURCE_EMPTY")

func safe(err error) error {
	var own *Error
	if errors.As(err, &own) {
		return own
	}
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		if pg.Code == "23505" {
			return &Error{Code: "PG_ACCEPTANCE_CONFLICT", SQLState: pg.Code}
		}
		return &Error{Code: "PG_BACKEND_FAILED", SQLState: pg.Code}
	}
	return fail("PG_BACKEND_FAILED")
}
func New(pool *pgxpool.Pool, source DispatchSource, validate Validator) (*Backend, error) {
	if pool == nil || source == nil || nilLike(source) || validate == nil {
		return nil, fail("PG_BACKEND_CONFIG_INVALID")
	}
	return &Backend{pool: pool, source: source, validate: validate, deliveries: make(map[string][]redisstream.Delivery)}, nil
}
func nilLike(value any) bool {
	v := reflect.ValueOf(value)
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Map, reflect.Func, reflect.Slice, reflect.Chan:
		return v.IsNil()
	}
	return false
}

var canonicalUUID = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
var fingerprint = regexp.MustCompile(`^[0-9a-f]{64}$`)
var lifecycleReason = regexp.MustCompile(`^[A-Z0-9_]{1,64}$`)
var admissionKey = regexp.MustCompile(`^[A-Za-z0-9._:@/-]{1,128}$`)

func (b *Backend) begin(ctx context.Context) (pgx.Tx, error) {
	tx, err := b.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted, AccessMode: pgx.ReadWrite})
	if err != nil {
		return nil, safe(err)
	}
	_, err = tx.Exec(ctx, "SET LOCAL lock_timeout='5s'; SET LOCAL statement_timeout='10s'; SET LOCAL synchronous_commit=on")
	if err != nil {
		rollback(tx)
		return nil, safe(err)
	}
	return tx, nil
}
func rollback(tx pgx.Tx) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = tx.Rollback(ctx)
}

// recordMessage provides one cross-frame identity boundary. The existing
// Inbox/started/batch/terminal tables remain their domain indexes, while this
// ledger prevents one Envelope.message_id from changing kind or assignment.
func recordMessage(ctx context.Context, tx pgx.Tx, e *v2.TaskEnvelope, kind, messageDigest string) (bool, error) {
	if e == nil || !canonicalUUID.MatchString(e.MessageId) || !fingerprint.MatchString(messageDigest) {
		return false, fail("PG_MESSAGE_INVALID")
	}
	var existingKind, existingRun, existingAttempt, existingDispatch, existingWorker, existingDigest string
	var existingGeneration int64
	err := tx.QueryRow(ctx, `SELECT message_kind,run_id::text,attempt_id::text,dispatch_id::text,worker_id,
 fencing_generation,message_sha256 FROM crawler.message_ledger WHERE message_id=$1`, e.MessageId).
		Scan(&existingKind, &existingRun, &existingAttempt, &existingDispatch, &existingWorker, &existingGeneration, &existingDigest)
	if err == nil {
		if existingKind != kind || existingRun != e.RunId || existingAttempt != e.AttemptId || existingDispatch != e.DispatchId ||
			existingWorker != e.WorkerId || existingGeneration != int64(e.GetFencingGeneration()) || existingDigest != messageDigest {
			return false, fail("PG_MESSAGE_CONFLICT")
		}
		return true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return false, safe(err)
	}
	if _, err = tx.Exec(ctx, `INSERT INTO crawler.message_ledger(message_id,message_kind,run_id,attempt_id,dispatch_id,worker_id,fencing_generation,message_sha256)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8)`, e.MessageId, kind, e.RunId, e.AttemptId, e.DispatchId, e.WorkerId, e.GetFencingGeneration(), messageDigest); err != nil {
		var pg *pgconn.PgError
		if errors.As(err, &pg) && pg.Code == "23505" {
			return false, fail("PG_MESSAGE_CONFLICT")
		}
		return false, safe(err)
	}
	return false, nil
}
func checkPrincipal(ctx context.Context, tx pgx.Tx, p identity.Principal) error {
	if p.WorkerID == "" || !fingerprint.MatchString(p.CertificateSHA256) {
		return fail("PG_WORKER_UNAUTHORIZED")
	}
	var allowed int
	err := tx.QueryRow(ctx, `SELECT crawler.lock_worker_identity($1,$2,$3)`, p.WorkerID, p.TrustDomain, p.CertificateSHA256).Scan(&allowed)
	if errors.Is(err, pgx.ErrNoRows) {
		return fail("PG_WORKER_UNAUTHORIZED")
	}
	if err != nil {
		return safe(err)
	}
	if allowed != 1 {
		return fail("PG_WORKER_UNAUTHORIZED")
	}
	// Re-evaluate wall-clock validity AFTER acquiring the row locks. A SELECT
	// projection evaluated before a lock wait must not authorize expired peers.
	var current bool
	err = tx.QueryRow(ctx, `SELECT not_before<=clock_timestamp() AND not_after>clock_timestamp()
 FROM crawler.worker_certificates WHERE certificate_sha256=$1`, p.CertificateSHA256).Scan(&current)
	if err != nil {
		return safe(err)
	}
	if !current {
		return fail("PG_WORKER_UNAUTHORIZED")
	}
	return nil
}

type authorization struct {
	admission, run, attempt, worker, message, tokenHash, payload, payloadHash, activeAttempt, runState, attemptState string
	generation, runGeneration                                                                                        int64
	created                                                                                                          time.Time
	live, notCancelled, unresolved                                                                                   bool
	accepted                                                                                                         *time.Time
	startedMessage                                                                                                   *string
}

func load(ctx context.Context, tx pgx.Tx, dispatch string) (authorization, error) {
	var a authorization
	if _, err := tx.Exec(ctx, `SELECT crawler.lock_dispatch_assignment($1)`, dispatch); err != nil {
		return a, safe(err)
	}
	err := tx.QueryRow(ctx, `SELECT ad.admission_id::text,o.run_id::text,o.attempt_id::text,o.worker_id,o.message_id::text,
 o.fencing_generation,o.lease_token_sha256,o.task_payload::text,
 encode(sha256(convert_to(o.task_payload::text,'UTF8')),'hex'),o.created_at,
 r.active_attempt_id::text,r.fencing_generation,r.state,a.state,
 a.lease_expires_at>clock_timestamp(),r.cancel_requested_at IS NULL,
  NOT EXISTS(SELECT 1 FROM crawler.dispatch_resolutions d WHERE d.dispatch_id=o.dispatch_id),a.accepted_at,a.started_message_id
 FROM crawler.outbox_messages o
 JOIN crawler.dispatch_admissions ad ON ad.dispatch_id=o.dispatch_id
  AND ad.run_id=o.run_id AND ad.attempt_id=o.attempt_id
  AND ad.worker_id=o.worker_id AND ad.fencing_generation=o.fencing_generation
  AND ad.lease_token_sha256=o.lease_token_sha256
  AND ad.payload_sha256=encode(sha256(convert_to(o.task_payload::text,'UTF8')),'hex')
  AND ad.admission_source='controlled'
 JOIN crawler.run_attempts a ON a.attempt_id=o.attempt_id AND a.run_id=o.run_id
 JOIN crawler.runs r ON r.run_id=o.run_id WHERE o.dispatch_id=$1`, dispatch).Scan(
		&a.admission, &a.run, &a.attempt, &a.worker, &a.message, &a.generation, &a.tokenHash, &a.payload, &a.payloadHash, &a.created,
		&a.activeAttempt, &a.runGeneration, &a.runState, &a.attemptState, &a.live, &a.notCancelled, &a.unresolved, &a.accepted, &a.startedMessage)
	if errors.Is(err, pgx.ErrNoRows) {
		return a, fail("PG_DISPATCH_NOT_ADMITTED")
	}
	if err != nil {
		return a, safe(err)
	}
	if !canonicalUUID.MatchString(a.admission) {
		return a, fail("PG_DISPATCH_NOT_ADMITTED")
	}
	a.live, err = liveLease(ctx, tx, a.attempt)
	if err != nil {
		return a, err
	}
	return a, nil
}

func liveLease(ctx context.Context, tx pgx.Tx, attempt string) (bool, error) {
	var live bool
	err := tx.QueryRow(ctx, `SELECT lease_expires_at>clock_timestamp() FROM crawler.run_attempts WHERE attempt_id=$1`, attempt).Scan(&live)
	if err != nil {
		return false, safe(err)
	}
	return live, nil
}
func (a authorization) current() bool {
	return a.active() && a.runState == "LEASED" && a.attemptState == "LEASED"
}
func (a authorization) active() bool {
	return a.activeAttempt == a.attempt && a.generation == a.runGeneration &&
		(a.runState == "LEASED" || a.runState == "RUNNING") && (a.attemptState == "LEASED" || a.attemptState == "RUNNING") &&
		a.live && a.notCancelled && a.unresolved
}

// Accept returns only after PostgreSQL COMMIT succeeds. All error paths roll
// back; neither a queue ACK nor a successful RPC receipt is produced here.
func terminalShape(report *v2.TerminalReport) (status, failure string, exitCode *int64, ok bool) {
	if report == nil || len(report.ProtoReflect().GetUnknown()) != 0 {
		return "", "", nil, false
	}
	switch report.Status {
	case v2.TerminalStatus_SUCCEEDED:
		if report.Failure != v2.FailureKind_FAILURE_UNSPECIFIED || report.ExitCode == nil || *report.ExitCode != 0 {
			return "", "", nil, false
		}
		value := *report.ExitCode
		return "SUCCEEDED", "", &value, true
	case v2.TerminalStatus_FAILED:
		if report.Failure == v2.FailureKind_EXECUTION_FAILURE {
			failure = "EXECUTION_FAILURE"
		} else if report.Failure == v2.FailureKind_RUNTIME_UNAVAILABLE {
			failure = "RUNTIME_UNAVAILABLE"
		} else {
			return "", "", nil, false
		}
		if report.ExitCode != nil {
			if *report.ExitCode == 0 || *report.ExitCode < -2147483648 || *report.ExitCode > 4294967295 {
				return "", "", nil, false
			}
			value := *report.ExitCode
			exitCode = &value
		}
		return "FAILED", failure, exitCode, true
	case v2.TerminalStatus_CANCELLED:
		if report.Failure != v2.FailureKind_TASK_CANCELLED || report.ExitCode != nil {
			return "", "", nil, false
		}
		return "CANCELLED", "TASK_CANCELLED", nil, true
	case v2.TerminalStatus_TIMED_OUT:
		if report.Failure != v2.FailureKind_DEADLINE_EXCEEDED || report.ExitCode != nil {
			return "", "", nil, false
		}
		return "TIMED_OUT", "DEADLINE_EXCEEDED", nil, true
	case v2.TerminalStatus_LOST:
		if report.Failure != v2.FailureKind_WORKER_LOST || report.ExitCode != nil {
			return "", "", nil, false
		}
		return "LOST", "WORKER_LOST", nil, true
	default:
		return "", "", nil, false
	}
}

// CommitTerminal persists one current terminal resolution and, only after that
// transaction commits, asks the transport to XACK its retained delivery. A
// TaskAccepted path never reaches this method. An ACK failure leaves the PG
// resolution committed and the in-memory handle available for retry.
func (b *Backend) CommitTerminal(ctx context.Context, p identity.Principal, m *v2.WorkerTaskMessage) (server.TerminalCommit, error) {
	var none server.TerminalCommit
	report := (*v2.TerminalReport)(nil)
	if m != nil {
		report = m.GetTerminalReport()
	}
	statusName, failure, exitCode, ok := terminalShape(report)
	if !ok || m == nil || m.GetTaskAccepted() != nil || len(m.ProtoReflect().GetUnknown()) != 0 ||
		proto.Size(m) > server.MaxFrameBytes || server.ValidateEnvelope(m.Envelope, p.WorkerID) != nil ||
		len(m.Envelope.ProtoReflect().GetUnknown()) != 0 ||
		(m.Envelope.CreatedAt != nil && len(m.Envelope.CreatedAt.ProtoReflect().GetUnknown()) != 0) {
		return none, fail("PG_TERMINAL_INVALID")
	}
	if statusName == "LOST" {
		return none, fail("PG_WORKER_LOST_FORBIDDEN")
	}
	terminalWire, err := (proto.MarshalOptions{Deterministic: true}).Marshal(m)
	if err != nil {
		return none, fail("PG_TERMINAL_INVALID")
	}
	terminalDigest := digest(terminalWire)
	tx, err := b.begin(ctx)
	if err != nil {
		return none, err
	}
	defer rollback(tx)
	if err = checkPrincipal(ctx, tx, p); err != nil {
		return none, err
	}
	e := m.Envelope
	a, err := load(ctx, tx, e.DispatchId)
	if err != nil {
		return none, err
	}
	if a.run != e.RunId || a.attempt != e.AttemptId || a.worker != p.WorkerID || a.generation != int64(e.GetFencingGeneration()) ||
		a.message == e.MessageId || subtle.ConstantTimeCompare([]byte(a.tokenHash), []byte(digest([]byte(e.LeaseToken)))) != 1 {
		return none, fail("PG_ASSIGNMENT_MISMATCH")
	}
	if _, err = recordMessage(ctx, tx, e, "terminal_report", terminalDigest); err != nil {
		return none, err
	}
	var previousCommit, previousStatus string
	err = tx.QueryRow(ctx, `SELECT commit_id::text,terminal_status FROM crawler.dispatch_resolutions
 WHERE dispatch_id=$1 AND outcome='terminal'`, e.DispatchId).Scan(&previousCommit, &previousStatus)
	if err == nil {
		if previousStatus != statusName {
			return none, fail("PG_TERMINAL_CONFLICT")
		}
		if err = tx.Commit(ctx); err != nil {
			return none, safe(err)
		}
		if _, ackErr := b.AckResolvedDelivery(ctx, p, e.DispatchId, b.relayResolution()); ackErr != nil && !errors.Is(ackErr, errNoTrackedDelivery) {
			return server.TerminalCommit{CommitID: previousCommit, Status: terminalStatus(previousStatus), Duplicate: true}, ackErr
		}
		return server.TerminalCommit{CommitID: previousCommit, Status: terminalStatus(previousStatus), Duplicate: true}, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return none, safe(err)
	}
	if statusName == "CANCELLED" {
		if a.activeAttempt != a.attempt || a.generation != a.runGeneration || !a.unresolved || a.accepted == nil ||
			(a.attemptState != "LEASED" && a.attemptState != "RUNNING") || !a.live {
			return none, fail("PG_ASSIGNMENT_STALE")
		}
		if a.notCancelled {
			return none, fail("PG_CANCEL_NOT_REQUESTED")
		}
	} else if !a.active() || a.accepted == nil || (a.attemptState != "LEASED" && a.attemptState != "RUNNING") {
		return none, fail("PG_ASSIGNMENT_STALE")
	}
	if statusName == "SUCCEEDED" && a.attemptState != "RUNNING" {
		return none, fail("PG_TERMINAL_NOT_STARTED")
	}
	var used bool
	if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM crawler.outbox_messages WHERE message_id=$1)
 OR EXISTS(SELECT 1 FROM crawler.dispatch_inbox WHERE message_id=$1)
 OR EXISTS(SELECT 1 FROM crawler.run_attempts WHERE terminal_message_id=$1)`, e.MessageId).Scan(&used); err != nil {
		return none, safe(err)
	}
	if used {
		return none, fail("PG_TERMINAL_CONFLICT")
	}
	commitID, err := uuid()
	if err != nil {
		return none, fail("PG_TERMINAL_COMMIT_ID_FAILED")
	}
	if _, err = tx.Exec(ctx, `SELECT crawler.commit_terminal_resolution($1,$2,$3,$4,$5,$6)`,
		e.DispatchId, e.MessageId, statusName, exitCode, failure, commitID); err != nil {
		var pg *pgconn.PgError
		if errors.As(err, &pg) && pg.Code == "23514" {
			return none, fail("PG_ASSIGNMENT_STALE")
		}
		return none, safe(err)
	}
	eventID, err := uuid()
	if err != nil {
		return none, fail("PG_AUDIT_FAILED")
	}
	if _, err = tx.Exec(ctx, `INSERT INTO crawler.audit_events(event_id,occurred_at,actor_kind,actor_id,action,outcome,
 worker_id,run_id,attempt_id,dispatch_id,fencing_generation,payload_sha256,certificate_sha256)
 VALUES($1,clock_timestamp(),'worker',$2,'dispatch.terminal.committed','accepted',$2,$3,$4,$5,$6,$7,$8)`,
		eventID, p.WorkerID, e.RunId, e.AttemptId, e.DispatchId, a.generation, a.payloadHash, p.CertificateSHA256); err != nil {
		return none, safe(err)
	}
	if err = checkPrincipal(ctx, tx, p); err != nil {
		return none, err
	}
	if statusName != "LOST" {
		live, err := liveLease(ctx, tx, a.attempt)
		if err != nil {
			return none, err
		}
		if !live {
			return none, fail("PG_ASSIGNMENT_STALE")
		}
	}
	if err = tx.Commit(ctx); err != nil {
		return none, safe(err)
	}
	if _, ackErr := b.AckResolvedDelivery(ctx, p, e.DispatchId, b.relayResolution()); ackErr != nil && !errors.Is(ackErr, errNoTrackedDelivery) {
		return server.TerminalCommit{CommitID: commitID, Status: terminalStatus(statusName)}, ackErr
	}
	return server.TerminalCommit{CommitID: commitID, Status: terminalStatus(statusName)}, nil
}

func terminalStatus(name string) v2.TerminalStatus {
	switch name {
	case "SUCCEEDED":
		return v2.TerminalStatus_SUCCEEDED
	case "FAILED":
		return v2.TerminalStatus_FAILED
	case "CANCELLED":
		return v2.TerminalStatus_CANCELLED
	case "TIMED_OUT":
		return v2.TerminalStatus_TIMED_OUT
	case "LOST":
		return v2.TerminalStatus_LOST
	default:
		return v2.TerminalStatus_TERMINAL_UNSPECIFIED
	}
}

func (b *Backend) relayResolution() redisstream.ResolutionChecker {
	store, err := NewRelayStore(b.pool)
	if err != nil {
		return failingResolution{err}
	}
	return store
}

type failingResolution struct{ err error }

func (f failingResolution) IsResolved(context.Context, redisstream.Delivery) (bool, error) {
	return false, f.err
}

var errNoTrackedDelivery = &Error{Code: "PG_DELIVERY_NOT_TRACKED"}

func (b *Backend) Accept(ctx context.Context, p identity.Principal, m *v2.WorkerTaskMessage) (server.Acceptance, error) {
	if m == nil || m.GetTaskAccepted() == nil || len(m.ProtoReflect().GetUnknown()) != 0 ||
		len(m.GetTaskAccepted().ProtoReflect().GetUnknown()) != 0 || proto.Size(m) > server.MaxFrameBytes ||
		server.ValidateEnvelope(m.Envelope, p.WorkerID) != nil || len(m.Envelope.ProtoReflect().GetUnknown()) != 0 ||
		(m.Envelope.CreatedAt != nil && len(m.Envelope.CreatedAt.ProtoReflect().GetUnknown()) != 0) ||
		m.GetTaskAccepted().WorkerId != p.WorkerID {
		return 0, fail("PG_ACCEPTANCE_INVALID")
	}
	wire, err := (proto.MarshalOptions{Deterministic: true}).Marshal(m)
	if err != nil {
		return 0, fail("PG_ACCEPTANCE_INVALID")
	}
	messageHash := digest(wire)
	tx, err := b.begin(ctx)
	if err != nil {
		return 0, err
	}
	defer rollback(tx)
	if err = checkPrincipal(ctx, tx, p); err != nil {
		return 0, err
	}
	a, err := load(ctx, tx, m.Envelope.DispatchId)
	if err != nil {
		return 0, err
	}
	e := m.Envelope
	if a.run != e.RunId || a.attempt != e.AttemptId || a.worker != p.WorkerID || a.generation != int64(e.GetFencingGeneration()) ||
		a.message == e.MessageId || subtle.ConstantTimeCompare([]byte(a.tokenHash), []byte(digest([]byte(e.LeaseToken)))) != 1 {
		return 0, fail("PG_ASSIGNMENT_MISMATCH")
	}
	if _, err = recordMessage(ctx, tx, e, "task_accepted", messageHash); err != nil {
		var own *Error
		if errors.As(err, &own) && own.Code == "PG_MESSAGE_CONFLICT" {
			return 0, fail("PG_ACCEPTANCE_CONFLICT")
		}
		return 0, err
	}
	if !a.active() {
		return 0, fail("PG_ASSIGNMENT_STALE")
	}
	var usedByOffer bool
	err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM crawler.outbox_messages WHERE message_id=$1)`, e.MessageId).Scan(&usedByOffer)
	if err != nil {
		return 0, safe(err)
	}
	if usedByOffer {
		return 0, fail("PG_ACCEPTANCE_CONFLICT")
	}
	var previousID string
	var previousHash *string
	err = tx.QueryRow(ctx, `SELECT message_id::text,message_sha256 FROM crawler.dispatch_inbox WHERE dispatch_id=$1`, e.DispatchId).Scan(&previousID, &previousHash)
	outcome := server.Accepted
	action := "dispatch.outbox.admitted"
	auditOutcome := "accepted"
	switch {
	case err == nil:
		if previousHash == nil {
			return 0, fail("PG_LEGACY_REPLAY_UNVERIFIABLE")
		}
		if a.accepted == nil {
			return 0, fail("PG_ACCEPTANCE_STATE_INVALID")
		}
		if previousID != e.MessageId || subtle.ConstantTimeCompare([]byte(*previousHash), []byte(messageHash)) != 1 {
			return 0, fail("PG_ACCEPTANCE_CONFLICT")
		}
		outcome = server.Duplicate
		action = "dispatch.outbox.replayed"
		auditOutcome = "duplicate"
	case errors.Is(err, pgx.ErrNoRows):
		if !a.current() {
			return 0, fail("PG_ASSIGNMENT_STALE")
		}
		if a.accepted != nil {
			return 0, fail("PG_ACCEPTANCE_STATE_INVALID")
		}
		_, err = tx.Exec(ctx, `INSERT INTO crawler.dispatch_inbox(dispatch_id,message_id,run_id,attempt_id,worker_id,
 fencing_generation,payload_sha256,certificate_sha256,message_sha256) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)`,
			e.DispatchId, e.MessageId, e.RunId, e.AttemptId, p.WorkerID, a.generation, a.payloadHash, p.CertificateSHA256, messageHash)
		if err != nil {
			return 0, safe(err)
		}
		var tag pgconn.CommandTag
		tag, err = tx.Exec(ctx, `UPDATE crawler.run_attempts SET accepted_at=clock_timestamp() WHERE attempt_id=$1 AND
 run_id=$2 AND worker_id=$3 AND fencing_generation=$4 AND state='LEASED' AND accepted_at IS NULL
 AND lease_expires_at>clock_timestamp()`, e.AttemptId, e.RunId, p.WorkerID, a.generation)
		if err != nil {
			return 0, safe(err)
		}
		if tag.RowsAffected() != 1 {
			return 0, fail("PG_ASSIGNMENT_STALE")
		}
	default:
		return 0, safe(err)
	}
	eventID, err := uuid()
	if err != nil {
		return 0, fail("PG_AUDIT_FAILED")
	}
	_, err = tx.Exec(ctx, `INSERT INTO crawler.audit_events(event_id,occurred_at,actor_kind,actor_id,action,outcome,
 worker_id,run_id,attempt_id,dispatch_id,fencing_generation,payload_sha256,certificate_sha256)
 VALUES($1,clock_timestamp(),'worker',$2,$3,$4,$2,$5,$6,$7,$8,$9,$10)`, eventID, p.WorkerID, action, auditOutcome,
		e.RunId, e.AttemptId, e.DispatchId, a.generation, a.payloadHash, p.CertificateSHA256)
	if err != nil {
		return 0, safe(err)
	}
	if err = checkPrincipal(ctx, tx, p); err != nil {
		return 0, err
	}
	live, err := liveLease(ctx, tx, a.attempt)
	if err != nil {
		return 0, err
	}
	if !live {
		return 0, fail("PG_ASSIGNMENT_STALE")
	}
	if err = tx.Commit(ctx); err != nil {
		return 0, safe(err)
	}
	return outcome, nil
}

// CommitStarted atomically moves an accepted current attempt from LEASED to
// RUNNING. The TaskStarted message id is durable so an identical replay is a
// no-op while a different replay is a conflict. This method never ACKs Redis
// and has no wire receipt; its return is the commit boundary for the caller.
func (b *Backend) CommitStarted(ctx context.Context, p identity.Principal, m *v2.WorkerTaskMessage) error {
	if m == nil || m.GetTaskStarted() == nil || len(m.ProtoReflect().GetUnknown()) != 0 ||
		len(m.GetTaskStarted().ProtoReflect().GetUnknown()) != 0 || proto.Size(m) > server.MaxFrameBytes ||
		server.ValidateEnvelope(m.Envelope, p.WorkerID) != nil || len(m.Envelope.ProtoReflect().GetUnknown()) != 0 ||
		(m.Envelope.CreatedAt != nil && len(m.Envelope.CreatedAt.ProtoReflect().GetUnknown()) != 0) {
		return fail("PG_STARTED_INVALID")
	}
	tx, err := b.begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	if err = checkPrincipal(ctx, tx, p); err != nil {
		return err
	}
	e := m.Envelope
	a, err := load(ctx, tx, e.DispatchId)
	if err != nil {
		return err
	}
	if a.run != e.RunId || a.attempt != e.AttemptId || a.worker != p.WorkerID || a.generation != int64(e.GetFencingGeneration()) ||
		a.message == e.MessageId || subtle.ConstantTimeCompare([]byte(a.tokenHash), []byte(digest([]byte(e.LeaseToken)))) != 1 {
		return fail("PG_ASSIGNMENT_MISMATCH")
	}
	startedWire, err := (proto.MarshalOptions{Deterministic: true}).Marshal(m)
	if err != nil {
		return fail("PG_STARTED_INVALID")
	}
	startedDigest := digest(startedWire)
	if _, err = recordMessage(ctx, tx, e, "task_started", startedDigest); err != nil {
		return err
	}
	if a.startedMessage != nil {
		if *a.startedMessage != e.MessageId {
			return fail("PG_STARTED_CONFLICT")
		}
		if err = tx.Commit(ctx); err != nil {
			return safe(err)
		}
		return nil
	}
	if !a.active() || a.runState != "LEASED" || a.attemptState != "LEASED" || a.accepted == nil {
		return fail("PG_STARTED_STATE_INVALID")
	}
	var used bool
	if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM crawler.outbox_messages WHERE message_id=$1)
 OR EXISTS(SELECT 1 FROM crawler.dispatch_inbox WHERE message_id=$1)
 OR EXISTS(SELECT 1 FROM crawler.run_attempts WHERE terminal_message_id=$1)
 OR EXISTS(SELECT 1 FROM crawler.run_attempts WHERE started_message_id=$1)`, e.MessageId).Scan(&used); err != nil {
		return safe(err)
	}
	if used {
		return fail("PG_STARTED_CONFLICT")
	}
	if _, err = tx.Exec(ctx, `SELECT crawler.commit_task_started($1,$2)`, e.DispatchId, e.MessageId); err != nil {
		var pg *pgconn.PgError
		if errors.As(err, &pg) && pg.Code == "23514" {
			return fail("PG_STARTED_STATE_INVALID")
		}
		return safe(err)
	}
	eventID, err := uuid()
	if err != nil {
		return fail("PG_AUDIT_FAILED")
	}
	if _, err = tx.Exec(ctx, `INSERT INTO crawler.audit_events(event_id,occurred_at,actor_kind,actor_id,action,outcome,
 worker_id,run_id,attempt_id,dispatch_id,fencing_generation,payload_sha256,certificate_sha256)
 VALUES($1,clock_timestamp(),'worker',$2,'dispatch.task.started','accepted',$2,$3,$4,$5,$6,$7,$8)`,
		eventID, p.WorkerID, e.RunId, e.AttemptId, e.DispatchId, a.generation, a.payloadHash, p.CertificateSHA256); err != nil {
		return safe(err)
	}
	if err = checkPrincipal(ctx, tx, p); err != nil {
		return err
	}
	if err = tx.Commit(ctx); err != nil {
		return safe(err)
	}
	return nil
}

// RequestCancel persists the cancellation intent before any worker-side
// cancellation command is sent. It is a control-plane operation, not a wire
// receipt and never ACKs Redis.
func (b *Backend) RequestCancel(ctx context.Context, p identity.Principal, dispatchID, reason string) error {
	if !canonicalUUID.MatchString(dispatchID) || p.WorkerID == "" || !lifecycleReason.MatchString(reason) {
		return fail("PG_CANCEL_REQUEST_INVALID")
	}
	tx, err := b.begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	if err = checkPrincipal(ctx, tx, p); err != nil {
		return err
	}
	a, err := load(ctx, tx, dispatchID)
	if err != nil {
		return err
	}
	if a.worker != p.WorkerID {
		return fail("PG_ASSIGNMENT_MISMATCH")
	}
	if _, err = tx.Exec(ctx, `SELECT crawler.request_cancel($1::uuid,$2::text)`, dispatchID, reason); err != nil {
		return safe(err)
	}
	eventID, err := uuid()
	if err != nil {
		return fail("PG_AUDIT_FAILED")
	}
	if _, err = tx.Exec(ctx, `INSERT INTO crawler.audit_events(event_id,occurred_at,actor_kind,actor_id,action,outcome,
 worker_id,run_id,attempt_id,dispatch_id,fencing_generation,payload_sha256,certificate_sha256)
 VALUES($1,clock_timestamp(),'worker',$2,'dispatch.cancel.requested','accepted',$2,$3,$4,$5,$6,$7,$8)`,
		eventID, p.WorkerID, a.run, a.attempt, dispatchID, a.generation, a.payloadHash, p.CertificateSHA256); err != nil {
		return safe(err)
	}
	if err = tx.Commit(ctx); err != nil {
		return safe(err)
	}
	return nil
}

// RequestCancelOperator persists an operator/admin cancellation intent. The
// local transport authenticates the operator independently; this transaction
// records that principal in the immutable audit row and never requires a
// Worker certificate.
func (b *Backend) RequestCancelOperator(ctx context.Context, p controlplane.OperatorPrincipal, dispatchID, reason string) error {
	if err := controlplane.ValidateOperatorPrincipal(p); err != nil || !canonicalUUID.MatchString(dispatchID) || !lifecycleReason.MatchString(reason) {
		return fail("PG_OPERATOR_CONTROL_INVALID")
	}
	tx, err := b.begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	a, err := load(ctx, tx, dispatchID)
	if err != nil {
		return err
	}
	if !bindingCurrent(a, "") {
		return fail("PG_ASSIGNMENT_STALE")
	}
	if _, err = tx.Exec(ctx, `SELECT crawler.request_cancel($1::uuid,$2::text)`, dispatchID, reason); err != nil {
		return safe(err)
	}
	eventID, err := uuid()
	if err != nil {
		return fail("PG_AUDIT_FAILED")
	}
	if _, err = tx.Exec(ctx, `INSERT INTO crawler.audit_events(event_id,occurred_at,actor_kind,actor_id,action,outcome,
 worker_id,run_id,attempt_id,dispatch_id,fencing_generation,payload_sha256)
 VALUES($1,clock_timestamp(),'operator',$2,'dispatch.cancel.requested','accepted',$3,$4,$5,$6,$7,$8)`,
		eventID, p.ID, a.worker, a.run, a.attempt, dispatchID, a.generation, a.payloadHash); err != nil {
		return safe(err)
	}
	if err = tx.Commit(ctx); err != nil {
		return safe(err)
	}
	return nil
}

// EnqueueOperatorCancelIntent durably records the stable control message
// identity and assignment snapshot. It deliberately does not store the
// lease token; each retry re-reads the current binding before sending.
func (b *Backend) EnqueueOperatorCancelIntent(ctx context.Context, p controlplane.OperatorPrincipal, dispatchID, reason string) (controlplane.ControlIntent, error) {
	var intent controlplane.ControlIntent
	if err := controlplane.ValidateOperatorPrincipal(p); err != nil || !canonicalUUID.MatchString(dispatchID) || !lifecycleReason.MatchString(reason) {
		return intent, fail("PG_OPERATOR_CONTROL_INVALID")
	}
	intentID, err := uuid()
	if err != nil {
		return intent, fail("PG_CONTROL_INTENT_ID_FAILED")
	}
	messageID, err := uuid()
	if err != nil {
		return intent, fail("PG_CONTROL_MESSAGE_ID_FAILED")
	}
	var existing controlplane.ControlIntent
	err = b.pool.QueryRow(ctx, `SELECT out_intent,out_message,out_run,out_attempt,out_dispatch,out_worker,out_generation,out_reason
 FROM crawler.enqueue_operator_cancel_intent($1::uuid,$2::text,$3::uuid,$4::uuid,$5::text)`, dispatchID, p.ID, intentID, messageID, reason).
		Scan(&existing.IntentID, &existing.MessageID, &existing.RunID, &existing.AttemptID, &existing.DispatchID,
			&existing.WorkerID, &existing.FencingGeneration, &existing.ReasonCode)
	if err != nil {
		return intent, safe(err)
	}
	return existing, nil
}

// ClaimNextControlIntent atomically leases one ready intent. The returned
// claim ID is the only authority to release or mark that intent delivered.
func (b *Backend) ClaimNextControlIntent(ctx context.Context, claimID string, lease time.Duration) (controlplane.ControlIntent, bool, error) {
	var intent controlplane.ControlIntent
	if !canonicalUUID.MatchString(claimID) || lease < 5*time.Second || lease > 5*time.Minute {
		return intent, false, fail("PG_CONTROL_INTENT_CLAIM_INVALID")
	}
	seconds := int64(lease / time.Second)
	err := b.pool.QueryRow(ctx, `SELECT out_intent,out_message,out_run,out_attempt,out_dispatch,out_worker,out_generation,out_reason,out_claim,out_attempt_count
 FROM crawler.claim_next_control_intent($1::uuid,$2::integer)`, claimID, seconds).
		Scan(&intent.IntentID, &intent.MessageID, &intent.RunID, &intent.AttemptID, &intent.DispatchID,
			&intent.WorkerID, &intent.FencingGeneration, &intent.ReasonCode, &intent.ClaimID, &intent.AttemptCount)
	if errors.Is(err, pgx.ErrNoRows) {
		return intent, false, nil
	}
	if err != nil {
		return intent, false, safe(err)
	}
	return intent, true, nil
}

func (b *Backend) ReleaseControlIntent(ctx context.Context, intentID, claimID string, delay time.Duration, code string) (bool, error) {
	if !canonicalUUID.MatchString(intentID) || !canonicalUUID.MatchString(claimID) || delay < 0 || delay > time.Hour || !stableControlError(code) {
		return false, fail("PG_CONTROL_INTENT_RELEASE_INVALID")
	}
	var released bool
	if err := b.pool.QueryRow(ctx, `SELECT crawler.release_control_intent($1::uuid,$2::uuid,$3::integer,$4::text)`,
		intentID, claimID, int64(delay/time.Second), code).Scan(&released); err != nil {
		return false, safe(err)
	}
	return released, nil
}

func (b *Backend) MarkControlIntentDelivered(ctx context.Context, intentID, claimID string) (bool, error) {
	if !canonicalUUID.MatchString(intentID) || !canonicalUUID.MatchString(claimID) {
		return false, fail("PG_CONTROL_INTENT_MARK_INVALID")
	}
	var marked bool
	if err := b.pool.QueryRow(ctx, `SELECT crawler.mark_control_intent_delivered($1::uuid,$2::uuid)`, intentID, claimID).Scan(&marked); err != nil {
		return false, safe(err)
	}
	return marked, nil
}

func (b *Backend) MarkControlIntentStale(ctx context.Context, intentID, claimID, code string) (bool, error) {
	if !canonicalUUID.MatchString(intentID) || !canonicalUUID.MatchString(claimID) || !stableControlError(code) {
		return false, fail("PG_CONTROL_INTENT_MARK_INVALID")
	}
	var marked bool
	if err := b.pool.QueryRow(ctx, `SELECT crawler.mark_control_intent_stale($1::uuid,$2::uuid,$3::text)`, intentID, claimID, code).Scan(&marked); err != nil {
		return false, safe(err)
	}
	return marked, nil
}

func stableControlError(value string) bool {
	if len(value) < 3 || len(value) > 96 || value[0] < 'A' || value[0] > 'Z' {
		return false
	}
	for _, ch := range value {
		if (ch < 'A' || ch > 'Z') && (ch < '0' || ch > '9') && ch != '_' {
			return false
		}
	}
	return true
}

// ControlBindingForIntent revalidates the immutable assignment snapshot
// against the current fencing owner before a retry can send a frame.
func (b *Backend) ControlBindingForIntent(ctx context.Context, intent controlplane.ControlIntent) (controlplane.AssignmentBinding, error) {
	var none controlplane.AssignmentBinding
	if !canonicalUUID.MatchString(intent.IntentID) || !canonicalUUID.MatchString(intent.MessageID) ||
		!canonicalUUID.MatchString(intent.RunID) || !canonicalUUID.MatchString(intent.AttemptID) ||
		!canonicalUUID.MatchString(intent.DispatchID) || intent.WorkerID == "" || intent.FencingGeneration < 1 {
		return none, fail("PG_CONTROL_INTENT_INVALID")
	}
	tx, err := b.begin(ctx)
	if err != nil {
		return none, err
	}
	defer rollback(tx)
	a, err := load(ctx, tx, intent.DispatchID)
	if err != nil {
		return none, err
	}
	if a.run != intent.RunID || a.attempt != intent.AttemptID || a.worker != intent.WorkerID ||
		a.generation != intent.FencingGeneration || !bindingCurrent(a, "") {
		return none, fail("PG_CONTROL_INTENT_STALE")
	}
	return b.controlBindingFromAuthorization(ctx, tx, a, intent.DispatchID)
}

// RenewLease extends the current assignment using only the token digest. It
// cannot revive an expired, cancelled, fenced, or non-current attempt.
func (b *Backend) RenewLease(ctx context.Context, p identity.Principal, dispatchID, tokenSHA256 string, generation int64, seconds int) (time.Time, error) {
	if !canonicalUUID.MatchString(dispatchID) || p.WorkerID == "" || !fingerprint.MatchString(tokenSHA256) || generation < 1 || seconds < 1 || seconds > 3600 {
		return time.Time{}, fail("PG_LEASE_RENEW_INVALID")
	}
	tx, err := b.begin(ctx)
	if err != nil {
		return time.Time{}, err
	}
	defer rollback(tx)
	if err = checkPrincipal(ctx, tx, p); err != nil {
		return time.Time{}, err
	}
	a, err := load(ctx, tx, dispatchID)
	if err != nil {
		return time.Time{}, err
	}
	if a.worker != p.WorkerID || a.generation != generation || a.tokenHash != tokenSHA256 {
		return time.Time{}, fail("PG_ASSIGNMENT_MISMATCH")
	}
	var expires time.Time
	if err = tx.QueryRow(ctx, `SELECT crawler.renew_lease($1::uuid,$2::text,$3::text,$4::bigint,$5::integer)`, dispatchID, p.WorkerID, tokenSHA256, generation, seconds).Scan(&expires); err != nil {
		return time.Time{}, safe(err)
	}
	eventID, err := uuid()
	if err != nil {
		return time.Time{}, fail("PG_AUDIT_FAILED")
	}
	if _, err = tx.Exec(ctx, `INSERT INTO crawler.audit_events(event_id,occurred_at,actor_kind,actor_id,action,outcome,
 worker_id,run_id,attempt_id,dispatch_id,fencing_generation,payload_sha256,certificate_sha256)
 VALUES($1,clock_timestamp(),'worker',$2,'dispatch.lease.renewed','accepted',$2,$3,$4,$5,$6,$7,$8)`,
		eventID, p.WorkerID, a.run, a.attempt, dispatchID, a.generation, a.payloadHash, p.CertificateSHA256); err != nil {
		return time.Time{}, safe(err)
	}
	if err = tx.Commit(ctx); err != nil {
		return time.Time{}, safe(err)
	}
	return expires, nil
}

// AutoLeaseCandidate describes an active long-running attempt whose lease is
// approaching expiry while still within its task timeout_sec and worker heartbeat.
type AutoLeaseCandidate struct {
	Principal     identity.Principal
	DispatchID    string
	TokenSHA256   string
	Generation    int64
	ExtendSeconds int
}

// FindLeasesNeedingRenewal returns active RUNNING attempts eligible for
// automatic lease extension (worker online, not cancelled, within timeout_sec).
func (b *Backend) FindLeasesNeedingRenewal(ctx context.Context, within time.Duration, limit int) ([]AutoLeaseCandidate, error) {
	if within < 30*time.Second {
		within = 30 * time.Second
	}
	if limit < 1 || limit > 64 {
		limit = 16
	}
	tx, err := b.begin(ctx)
	if err != nil {
		return nil, err
	}
	defer rollback(tx)
	rows, err := tx.Query(ctx, `
SELECT out_worker_id, out_trust_domain, out_certificate_sha256,
       out_dispatch_id, out_lease_token_sha256, out_fencing_generation, out_extend_sec
FROM crawler.find_leases_needing_renewal($1, $2)`, int(within/time.Second), limit)
	if err != nil {
		return nil, safe(err)
	}
	defer rows.Close()
	var out []AutoLeaseCandidate
	for rows.Next() {
		var wid, domain, cert, disp, tok string
		var gen int64
		var ext int
		if err = rows.Scan(&wid, &domain, &cert, &disp, &tok, &gen, &ext); err != nil {
			return nil, safe(err)
		}
		if cert == "" || ext < 120 || ext > 3600 {
			continue
		}
		out = append(out, AutoLeaseCandidate{
			Principal: identity.Principal{
				WorkerID:          wid,
				TrustDomain:       domain,
				CertificateSHA256: cert,
			},
			DispatchID:    disp,
			TokenSHA256:   tok,
			Generation:    gen,
			ExtendSeconds: ext,
		})
	}
	if err = rows.Err(); err != nil {
		return nil, safe(err)
	}
	return out, nil
}

type ReplacementCommit = controlplane.ReplacementCommit

// ControlBinding returns only the current PG-authoritative envelope fields
// needed for a downstream CancelTask/LeaseRenew frame. It never returns the
// lease token to logs or callers other than the authenticated control adapter.
func (b *Backend) ControlBinding(ctx context.Context, p identity.Principal, dispatchID string) (controlplane.AssignmentBinding, error) {
	var none controlplane.AssignmentBinding
	if !canonicalUUID.MatchString(dispatchID) || p.WorkerID == "" {
		return none, fail("PG_CONTROL_BINDING_INVALID")
	}
	tx, err := b.begin(ctx)
	if err != nil {
		return none, err
	}
	defer rollback(tx)
	if err = checkPrincipal(ctx, tx, p); err != nil {
		return none, err
	}
	a, err := load(ctx, tx, dispatchID)
	if err != nil {
		return none, err
	}
	if !bindingCurrent(a, p.WorkerID) {
		return none, fail("PG_ASSIGNMENT_STALE")
	}
	return b.controlBindingFromAuthorization(ctx, tx, a, dispatchID)
}

// ControlBindingOperator reads the same current assignment projection without
// treating a local operator as a Worker. It is called only after UDS peer
// credentials have produced an OperatorPrincipal.
func (b *Backend) ControlBindingOperator(ctx context.Context, p controlplane.OperatorPrincipal, dispatchID string) (controlplane.AssignmentBinding, error) {
	var none controlplane.AssignmentBinding
	if err := controlplane.ValidateOperatorPrincipal(p); err != nil || !canonicalUUID.MatchString(dispatchID) {
		return none, fail("PG_OPERATOR_CONTROL_INVALID")
	}
	tx, err := b.begin(ctx)
	if err != nil {
		return none, err
	}
	defer rollback(tx)
	a, err := load(ctx, tx, dispatchID)
	if err != nil {
		return none, err
	}
	if !bindingCurrent(a, "") {
		return none, fail("PG_ASSIGNMENT_STALE")
	}
	return b.controlBindingFromAuthorization(ctx, tx, a, dispatchID)
}

func bindingCurrent(a authorization, worker string) bool {
	return (worker == "" || a.worker == worker) && a.activeAttempt == a.attempt && a.generation == a.runGeneration &&
		(a.runState == "LEASED" || a.runState == "RUNNING") &&
		(a.attemptState == "LEASED" || a.attemptState == "RUNNING") && a.live && a.unresolved
}

func (b *Backend) controlBindingFromAuthorization(ctx context.Context, tx pgx.Tx, a authorization, dispatchID string) (controlplane.AssignmentBinding, error) {
	var none controlplane.AssignmentBinding
	var payload struct {
		LeaseToken string `json:"lease_token"`
	}
	if err := json.Unmarshal([]byte(a.payload), &payload); err != nil || len(payload.LeaseToken) < 16 || len(payload.LeaseToken) > 256 {
		return none, fail("PG_CONTROL_BINDING_INVALID")
	}
	if err := tx.Commit(ctx); err != nil {
		return none, safe(err)
	}
	return controlplane.AssignmentBinding{RunID: a.run, AttemptID: a.attempt, DispatchID: dispatchID,
		WorkerID: a.worker, LeaseToken: payload.LeaseToken, FencingGeneration: uint64(a.generation), CreatedAt: a.created}, nil
}

// ReplaceExpiredDispatch exposes the fixed replacement transaction to the
// control plane. It does not create a new attempt in Go; PostgreSQL atomically
// fences the old attempt, creates the replacement assignment and writes the
// superseded resolution before returning.
func (b *Backend) ReplaceExpiredDispatch(ctx context.Context, p identity.Principal, oldDispatch, lossMessage,
	newAdmission, newAttempt, newDispatch, newMessage, idempotencyKey, leaseToken string,
	leaseSeconds int, taskPayload []byte) (ReplacementCommit, error) {
	var none ReplacementCommit
	ids := []string{oldDispatch, lossMessage, newAdmission, newAttempt, newDispatch, newMessage}
	for _, id := range ids {
		if !canonicalUUID.MatchString(id) {
			return none, fail("PG_REPLACEMENT_ID_INVALID")
		}
	}
	if p.WorkerID == "" || !admissionKey.MatchString(idempotencyKey) || len(leaseToken) < 16 || len(leaseToken) > 256 || leaseSeconds < 1 || leaseSeconds > 3600 ||
		len(taskPayload) == 0 || len(taskPayload) > 1024*1024 || !json.Valid(taskPayload) {
		return none, fail("PG_REPLACEMENT_INVALID")
	}
	tx, err := b.begin(ctx)
	if err != nil {
		return none, err
	}
	defer rollback(tx)
	if err = checkPrincipal(ctx, tx, p); err != nil {
		return none, err
	}
	a, err := load(ctx, tx, oldDispatch)
	if err != nil {
		return none, err
	}
	if a.worker != p.WorkerID {
		return none, fail("PG_ASSIGNMENT_MISMATCH")
	}
	commitID, err := uuid()
	if err != nil {
		return none, fail("PG_REPLACEMENT_ID_FAILED")
	}
	eventID, err := uuid()
	if err != nil {
		return none, fail("PG_AUDIT_FAILED")
	}
	var generation int64
	var dispatch string
	if err = tx.QueryRow(ctx, `SELECT out_new_generation,out_new_dispatch FROM crawler.replace_expired_dispatch(
 $1::uuid,$2::uuid,$3::uuid,$4::uuid,$5::uuid,$6::uuid,$7::text,$8::text,$9::text,$10::integer,$11::jsonb,$12::uuid,$13::uuid)`,
		oldDispatch, lossMessage, newAdmission, newAttempt, newDispatch, newMessage, p.WorkerID, idempotencyKey, leaseToken,
		leaseSeconds, string(taskPayload), commitID, eventID).Scan(&generation, &dispatch); err != nil {
		return none, safe(err)
	}
	if err = tx.Commit(ctx); err != nil {
		return none, safe(err)
	}
	return ReplacementCommit{Generation: generation, DispatchID: dispatch}, nil
}

type dataRecord struct {
	seq     int64
	data    []byte
	digest  string
	eventID *string
}

func streamName(stream v2.StreamKind) (string, error) {
	switch stream {
	case v2.StreamKind_STDOUT:
		return "STDOUT", nil
	case v2.StreamKind_STDERR:
		return "STDERR", nil
	case v2.StreamKind_EVENT:
		return "EVENT", nil
	default:
		return "", fail("PG_STREAM_INVALID")
	}
}

func validateEventData(data []byte, run, attempt, eventID string, seq uint64) error {
	if !utf8.Valid(data) || !json.Valid(data) {
		return fail("PG_RECORD_INVALID")
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(data, &object); err != nil {
		return fail("PG_RECORD_INVALID")
	}
	var gotRun, gotAttempt, gotEvent string
	var gotSeq uint64
	for name, target := range map[string]any{"run_id": &gotRun, "attempt_id": &gotAttempt, "event_id": &gotEvent, "seq": &gotSeq} {
		raw, ok := object[name]
		if !ok || json.Unmarshal(raw, target) != nil {
			return fail("PG_EVENT_CONFLICT")
		}
	}
	if gotRun != run || gotAttempt != attempt || gotEvent != eventID || gotSeq != seq {
		return fail("PG_EVENT_CONFLICT")
	}
	return nil
}

func validateDataBatch(m *v2.WorkerTaskMessage) (string, string, []dataRecord, error) {
	if m == nil || m.GetDataBatch() == nil || len(m.ProtoReflect().GetUnknown()) != 0 ||
		len(m.GetDataBatch().ProtoReflect().GetUnknown()) != 0 || len(m.GetDataBatch().Records) < 1 || len(m.GetDataBatch().Records) > 256 {
		return "", "", nil, fail("PG_RECORD_INVALID")
	}
	name, err := streamName(m.GetDataBatch().Stream)
	if err != nil {
		return "", "", nil, err
	}
	var total int
	var previous uint64
	result := make([]dataRecord, 0, len(m.GetDataBatch().Records))
	for i, record := range m.GetDataBatch().Records {
		if record == nil || record.Seq == nil || record.GetSeq() > math.MaxInt64 ||
			(i > 0 && record.GetSeq() != previous+1) || !fingerprint.MatchString(record.GetSha256()) {
			return "", "", nil, fail("PG_SEQUENCE_INVALID")
		}
		previous = record.GetSeq()
		total += len(record.Data)
		if total > 1024*1024 {
			return "", "", nil, fail("PG_RECORD_INVALID")
		}
		sum := sha256.Sum256(record.Data)
		if hex.EncodeToString(sum[:]) != record.GetSha256() {
			return "", "", nil, fail("PG_DIGEST_CONFLICT")
		}
		var eventID *string
		if m.GetDataBatch().Stream == v2.StreamKind_EVENT {
			if record.EventId == nil || !canonicalUUID.MatchString(record.GetEventId()) {
				return "", "", nil, fail("PG_EVENT_CONFLICT")
			}
			value := record.GetEventId()
			if err := validateEventData(record.Data, m.Envelope.RunId, m.Envelope.AttemptId, value, record.GetSeq()); err != nil {
				return "", "", nil, err
			}
			eventID = &value
		} else if record.EventId != nil {
			return "", "", nil, fail("PG_RECORD_INVALID")
		}
		result = append(result, dataRecord{seq: int64(record.GetSeq()), data: append([]byte(nil), record.Data...), digest: record.GetSha256(), eventID: eventID})
	}
	wire, err := (proto.MarshalOptions{Deterministic: true}).Marshal(m)
	if err != nil {
		return "", "", nil, fail("PG_RECORD_INVALID")
	}
	sum := sha256.Sum256(wire)
	return name, hex.EncodeToString(sum[:]), result, nil
}

// CommitDataBatch stores an authenticated DataBatch before calculating the
// contiguous committed prefix. A hole yields a successful commit with no
// AckThrough, so the server emits no false DurableAck.
func (b *Backend) CommitDataBatch(ctx context.Context, p identity.Principal, m *v2.WorkerTaskMessage) (server.DataCommit, error) {
	var none server.DataCommit
	if m == nil || server.ValidateEnvelope(m.Envelope, p.WorkerID) != nil ||
		len(m.Envelope.ProtoReflect().GetUnknown()) != 0 || (m.Envelope.CreatedAt != nil && len(m.Envelope.CreatedAt.ProtoReflect().GetUnknown()) != 0) {
		return none, fail("PG_DATA_ENVELOPE_INVALID")
	}
	stream, batchDigest, records, err := validateDataBatch(m)
	if err != nil {
		return none, err
	}
	tx, err := b.begin(ctx)
	if err != nil {
		return none, err
	}
	defer rollback(tx)
	if err = checkPrincipal(ctx, tx, p); err != nil {
		return none, err
	}
	e := m.Envelope
	a, err := load(ctx, tx, e.DispatchId)
	if err != nil {
		return none, err
	}
	if a.run != e.RunId || a.attempt != e.AttemptId || a.worker != p.WorkerID || a.generation != int64(e.GetFencingGeneration()) ||
		a.message == e.MessageId || subtle.ConstantTimeCompare([]byte(a.tokenHash), []byte(digest([]byte(e.LeaseToken)))) != 1 {
		return none, fail("PG_ASSIGNMENT_MISMATCH")
	}
	if a.accepted == nil || a.attemptState == "LEASED" {
		return none, fail("PG_DATA_NOT_STARTED")
	}
	if _, err = recordMessage(ctx, tx, e, "data_batch", batchDigest); err != nil {
		return none, err
	}
	var existingRun, existingAttempt, existingDispatch, existingWorker, existingStream, existingDigest string
	var existingGeneration int64
	err = tx.QueryRow(ctx, `SELECT run_id::text,attempt_id::text,dispatch_id::text,worker_id,fencing_generation,stream,batch_sha256
 FROM crawler.stream_batches WHERE message_id=$1`, e.MessageId).Scan(&existingRun, &existingAttempt, &existingDispatch, &existingWorker, &existingGeneration, &existingStream, &existingDigest)
	duplicate := false
	switch {
	case err == nil:
		if existingRun != e.RunId || existingAttempt != e.AttemptId || existingDispatch != e.DispatchId || existingWorker != p.WorkerID ||
			existingGeneration != int64(e.GetFencingGeneration()) || existingStream != stream || existingDigest != batchDigest {
			return none, fail("PG_MESSAGE_CONFLICT")
		}
		duplicate = true
	case errors.Is(err, pgx.ErrNoRows):
		if _, err = tx.Exec(ctx, `INSERT INTO crawler.stream_batches(message_id,run_id,attempt_id,dispatch_id,worker_id,fencing_generation,stream,batch_sha256)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8)`, e.MessageId, e.RunId, e.AttemptId, e.DispatchId, p.WorkerID, e.GetFencingGeneration(), stream, batchDigest); err != nil {
			return none, safe(err)
		}
	default:
		return none, safe(err)
	}
	if !duplicate {
		for _, record := range records {
			if record.eventID != nil {
				var erun, eattempt, estream, edigest string
				var eseq int64
				var edata []byte
				err = tx.QueryRow(ctx, `SELECT run_id::text,attempt_id::text,stream,seq,data,record_sha256 FROM crawler.stream_records WHERE event_id=$1`, *record.eventID).
					Scan(&erun, &eattempt, &estream, &eseq, &edata, &edigest)
				if err == nil {
					if erun != e.RunId || eattempt != e.AttemptId || estream != stream || eseq != record.seq || edigest != record.digest || !bytes.Equal(edata, record.data) {
						return none, fail("PG_EVENT_CONFLICT")
					}
					continue
				}
				if !errors.Is(err, pgx.ErrNoRows) {
					return none, safe(err)
				}
			}
			if _, err = tx.Exec(ctx, `INSERT INTO crawler.stream_records(run_id,attempt_id,dispatch_id,worker_id,fencing_generation,stream,seq,data,record_sha256,event_id,batch_message_id)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) ON CONFLICT (run_id,attempt_id,stream,seq) DO NOTHING`,
				e.RunId, e.AttemptId, e.DispatchId, p.WorkerID, e.GetFencingGeneration(), stream, record.seq, record.data, record.digest, record.eventID, e.MessageId); err != nil {
				var pg *pgconn.PgError
				if errors.As(err, &pg) && pg.Code == "23505" {
					return none, fail("PG_EVENT_CONFLICT")
				}
				return none, safe(err)
			}
			var existingData []byte
			var existingEvent *string
			var existingRecordDigest string
			if err = tx.QueryRow(ctx, `SELECT data,record_sha256,event_id::text FROM crawler.stream_records
 WHERE run_id=$1 AND attempt_id=$2 AND stream=$3 AND seq=$4`, e.RunId, e.AttemptId, stream, record.seq).Scan(&existingData, &existingRecordDigest, &existingEvent); err != nil {
				return none, safe(err)
			}
			if existingRecordDigest != record.digest || !bytes.Equal(existingData, record.data) || !sameOptional(existingEvent, record.eventID) {
				return none, fail("PG_DIGEST_CONFLICT")
			}
		}
	}
	var cnt, minSeq, maxSeq int64
	if err = tx.QueryRow(ctx, `SELECT COUNT(*), COALESCE(MIN(seq), -1), COALESCE(MAX(seq), -1) FROM crawler.stream_records WHERE run_id=$1 AND attempt_id=$2 AND stream=$3`, e.RunId, e.AttemptId, stream).Scan(&cnt, &minSeq, &maxSeq); err != nil {
		return none, safe(err)
	}
	through := int64(-1)
	boundary := ""
	switch {
	case cnt == 0 || minSeq > 0:
		// No contiguous prefix starting at seq=0 yet.
	case minSeq == 0 && maxSeq < math.MaxInt64 && cnt == maxSeq+1:
		// Contiguous 0..maxSeq with no gaps (PK enforces unique non-negative seq).
		if err = tx.QueryRow(ctx, `SELECT record_sha256 FROM crawler.stream_records WHERE run_id=$1 AND attempt_id=$2 AND stream=$3 AND seq=$4`, e.RunId, e.AttemptId, stream, maxSeq).Scan(&boundary); err != nil {
			return none, safe(err)
		}
		through = maxSeq
	default:
		// Gap exists after seq=0: compute the highest contiguous prefix in SQL
		// so long-running high-volume streams never stream O(N) rows to Go.
		err = tx.QueryRow(ctx, `SELECT seq, record_sha256 FROM (
 SELECT seq, record_sha256, ROW_NUMBER() OVER (ORDER BY seq) - 1 AS expected
 FROM crawler.stream_records
 WHERE run_id=$1 AND attempt_id=$2 AND stream=$3
) t WHERE seq = expected ORDER BY seq DESC LIMIT 1`, e.RunId, e.AttemptId, stream).Scan(&through, &boundary)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return none, safe(err)
		}
		if errors.Is(err, pgx.ErrNoRows) {
			through = -1
			boundary = ""
		}
	}
	commitID, err := uuid()
	if err != nil {
		return none, fail("PG_DATA_COMMIT_ID_FAILED")
	}
	if err = tx.Commit(ctx); err != nil {
		return none, safe(err)
	}
	result := server.DataCommit{CommitID: commitID, Stream: m.GetDataBatch().Stream, BoundarySHA256: boundary}
	if through >= 0 {
		result.AckThrough = proto.Uint64(uint64(through))
	}
	return result, nil
}

func sameOptional(left, right *string) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	return *left == *right
}

// NextOffer consumes ONLY a dispatch identifier, then loads the authoritative
// Outbox content from PG. Source still owns redelivery; this does not XACK.
func (b *Backend) NextOffer(ctx context.Context, p identity.Principal) (*v2.MasterTaskMessage, error) {
	var delivery *redisstream.Delivery
	var dispatch string
	var err error
	if source, ok := b.source.(DeliverySource); ok {
		var value redisstream.Delivery
		value, err = source.NextDelivery(ctx, p.WorkerID)
		if err == nil {
			if value.WorkerID != p.WorkerID || value.DispatchID == "" {
				return nil, fail("PG_DELIVERY_BINDING_INVALID")
			}
			delivery = &value
			dispatch = value.DispatchID
		}
	} else {
		dispatch, err = b.source.Next(ctx, p.WorkerID)
	}
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, err
		}
		var coded interface{ Error() string }
		if errors.As(err, &coded) && coded.Error() == "REDIS_SOURCE_EMPTY" {
			return nil, ErrSourceEmpty
		}
		return nil, err
	}
	if !canonicalUUID.MatchString(dispatch) {
		return nil, fail("PG_DISPATCH_ID_INVALID")
	}
	tx, err := b.begin(ctx)
	if err != nil {
		return nil, err
	}
	defer rollback(tx)
	if err = checkPrincipal(ctx, tx, p); err != nil {
		return nil, err
	}
	a, err := load(ctx, tx, dispatch)
	if err != nil {
		return nil, err
	}
	// A still-authorized RUNNING assignment may be re-offered so a Worker
	// can rebind its durable RESULT journal. This grants no new attempt or
	// generation; an EXECUTING/unknown Worker journal must never re-execute.
	if a.worker != p.WorkerID || !a.active() {
		// The reclaimed entry can never be resolved by this Worker (expired
		// lease or superseded generation). Discard its PEL handle and report
		// idle so the offer loop keeps the session alive; returning a hard
		// error here previously tore down the whole Worker connection.
		return nil, b.discardStaleAndIdle(ctx, p.WorkerID, delivery)
	}
	if delivery != nil && delivery.AdmissionID != a.admission {
		return nil, fail("PG_DELIVERY_BINDING_INVALID")
	}
	// Outbox binding is DB-constrained, but full task/Profile admission remains
	// a mandatory injected control-plane validator. There is no permissive default.
	var token string
	err = tx.QueryRow(ctx, `SELECT task_payload->>'lease_token' FROM crawler.outbox_messages WHERE dispatch_id=$1`, dispatch).Scan(&token)
	if err != nil {
		return nil, safe(err)
	}
	e := &v2.TaskEnvelope{ProtocolVersion: "crawler.agent.v2", MessageId: a.message, RunId: a.run, AttemptId: a.attempt,
		DispatchId: dispatch, WorkerId: a.worker, LeaseToken: token, FencingGeneration: proto.Uint64(uint64(a.generation)), CreatedAt: timestamppb.New(a.created)}
	if server.ValidateEnvelope(e, p.WorkerID) != nil || len(a.payload) > 1024*1024 {
		return nil, fail("PG_OUTBOX_INVALID")
	}
	if err = b.validate(ctx, []byte(a.payload), e); err != nil {
		return nil, fail("PG_TASK_ADMISSION_REJECTED")
	}
	if err = checkPrincipal(ctx, tx, p); err != nil {
		return nil, err
	}
	live, err := liveLease(ctx, tx, a.attempt)
	if err != nil {
		return nil, err
	}
	if !live {
		return nil, b.discardStaleAndIdle(ctx, p.WorkerID, delivery)
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, safe(err)
	}
	if delivery != nil {
		if err := b.rememberDelivery(*delivery); err != nil {
			return nil, err
		}
	}
	return &v2.MasterTaskMessage{Envelope: e, Body: &v2.MasterTaskMessage_TaskOffer{TaskOffer: &v2.TaskOffer{TaskJson: []byte(a.payload)}}}, nil
}

// discardStaleAndIdle best-effort clears a reclaimed transport entry whose PG
// assignment is not executable, then yields the retryable idle sentinel. A
// discard transport error must never tear down the live Worker session, so it is
// deliberately swallowed here; the reclaim path retries the idempotent XACK on
// the next pass.
func (b *Backend) discardStaleAndIdle(ctx context.Context, workerID string, delivery *redisstream.Delivery) error {
	if delivery != nil && delivery.StreamEntryID != "" {
		if discarder, ok := b.source.(StaleDeliveryDiscarder); ok {
			_ = discarder.DiscardStale(ctx, workerID, delivery.StreamEntryID)
		}
	}
	return ErrSourceEmpty
}

func (b *Backend) rememberDelivery(delivery redisstream.Delivery) error {
	_, err := b.rememberDeliveryOnce(delivery)
	return err
}

func (b *Backend) rememberDeliveryOnce(delivery redisstream.Delivery) (bool, error) {
	if !canonicalUUID.MatchString(delivery.AdmissionID) || !canonicalUUID.MatchString(delivery.DispatchID) || !canonicalUUID.MatchString(delivery.RunID) ||
		!canonicalUUID.MatchString(delivery.AttemptID) || delivery.StreamEntryID == "" || delivery.WorkerID == "" ||
		delivery.FencingGeneration < 1 || !fingerprint.MatchString(delivery.PayloadSHA256) {
		return false, fail("PG_DELIVERY_BINDING_INVALID")
	}
	b.deliveryMu.Lock()
	defer b.deliveryMu.Unlock()
	if b.deliveries == nil {
		b.deliveries = make(map[string][]redisstream.Delivery)
	}
	for _, existing := range b.deliveries[delivery.DispatchID] {
		if existing.StreamEntryID != delivery.StreamEntryID {
			continue
		}
		// XAUTOCLAIM and a reconnect can surface the same entry again. The
		// handle is idempotent only when the complete binding is identical;
		// reusing an entry ID for a different assignment is corruption.
		if existing != delivery {
			return false, fail("PG_DELIVERY_BINDING_CONFLICT")
		}
		return false, nil
	}
	b.deliveries[delivery.DispatchID] = append(b.deliveries[delivery.DispatchID], delivery)
	return true, nil
}

// PendingDeliveries returns a copy of transport handles retained for one
// dispatch. It is intentionally not persisted and never exposed on the wire.
func (b *Backend) PendingDeliveries(dispatchID string) []redisstream.Delivery {
	b.deliveryMu.Lock()
	defer b.deliveryMu.Unlock()
	return append([]redisstream.Delivery(nil), b.deliveries[dispatchID]...)
}

// AckResolvedDelivery is an explicit post-resolution hook. TaskAccepted and
// AcceptedCommitted must not call it. A caller supplies the durable PG
// ResolutionChecker after committing the terminal/superseded resolution;
// failed or partial XACK leaves the remaining handles for retry.
func (b *Backend) AckResolvedDelivery(ctx context.Context, p identity.Principal, dispatchID string, checker redisstream.ResolutionChecker) (bool, error) {
	if !canonicalUUID.MatchString(dispatchID) || p.WorkerID == "" || checker == nil || nilLike(checker) {
		return false, fail("PG_DELIVERY_ACK_ARGUMENT_INVALID")
	}
	b.ackMu.Lock()
	defer b.ackMu.Unlock()
	b.deliveryMu.Lock()
	pending := append([]redisstream.Delivery(nil), b.deliveries[dispatchID]...)
	b.deliveryMu.Unlock()
	if len(pending) == 0 {
		return false, errNoTrackedDelivery
	}
	for _, delivery := range pending {
		if delivery.DispatchID != dispatchID {
			return false, fail("PG_DELIVERY_BINDING_INVALID")
		}
		if delivery.WorkerID != p.WorkerID {
			return false, fail("PG_DELIVERY_WORKER_MISMATCH")
		}
	}
	acker, ok := b.source.(DeliveryAcker)
	if !ok {
		return false, fail("PG_DELIVERY_ACK_UNAVAILABLE")
	}
	for _, delivery := range pending {
		acked, err := acker.AckResolvedForWorker(ctx, p.WorkerID, delivery, checker)
		if err != nil {
			return false, err
		}
		if !acked {
			// When Redis XACK returns (0, nil), the PEL entry was already
			// cleared (e.g. prior XACK or Redis restart without AOF).
			// Re-verify durable resolution before idempotently clearing the
			// local delivery handle so CommitTerminal is never permanently poisoned.
			resolved, rErr := checker.IsResolved(ctx, delivery)
			if rErr != nil {
				return false, rErr
			}
			if !resolved {
				return false, fail("PG_DELIVERY_NOT_ACKED")
			}
		}
		b.deliveryMu.Lock()
		list := b.deliveries[dispatchID]
		for i, candidate := range list {
			if candidate.StreamEntryID == delivery.StreamEntryID {
				list = append(list[:i], list[i+1:]...)
				break
			}
		}
		if len(list) == 0 {
			delete(b.deliveries, dispatchID)
		} else {
			b.deliveries[dispatchID] = list
		}
		b.deliveryMu.Unlock()
	}
	return true, nil
}

// AckWorkerResolvedDeliveries XACKs and clears tracked deliveries for
// p.WorkerID whose dispatch_resolutions row is already committed in PostgreSQL
// (post-commit XACK losses and resolved superseded dispatches). Unresolved
// active deliveries are left untouched.
func (b *Backend) AckWorkerResolvedDeliveries(ctx context.Context, p identity.Principal) (int, error) {
	if p.WorkerID == "" || b.pool == nil {
		return 0, nil
	}
	if _, ok := b.source.(DeliveryAcker); !ok {
		return 0, nil
	}
	return b.ackWorkerResolvedWithChecker(ctx, p, b.relayResolution())
}

func (b *Backend) ackWorkerResolvedWithChecker(ctx context.Context, p identity.Principal, checker redisstream.ResolutionChecker) (int, error) {
	if p.WorkerID == "" || checker == nil {
		return 0, nil
	}
	if _, ok := b.source.(DeliveryAcker); !ok {
		return 0, nil
	}
	b.deliveryMu.Lock()
	type candidate struct {
		dispatchID string
		deliveries []redisstream.Delivery
	}
	var candidates []candidate
	for dispatchID, list := range b.deliveries {
		var owned []redisstream.Delivery
		for _, d := range list {
			if d.WorkerID == p.WorkerID {
				owned = append(owned, d)
			}
		}
		if len(owned) > 0 {
			candidates = append(candidates, candidate{dispatchID: dispatchID, deliveries: owned})
		}
	}
	b.deliveryMu.Unlock()
	ackedCount := 0
	var firstErr error
	for _, c := range candidates {
		allResolved := true
		for _, d := range c.deliveries {
			resolved, err := checker.IsResolved(ctx, d)
			if err != nil {
				if firstErr == nil {
					firstErr = err
				}
				allResolved = false
				break
			}
			if !resolved {
				allResolved = false
				break
			}
		}
		if !allResolved {
			continue
		}
		acked, err := b.AckResolvedDelivery(ctx, p, c.dispatchID, checker)
		if err != nil && !errors.Is(err, errNoTrackedDelivery) {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if acked {
			ackedCount++
		}
	}
	return ackedCount, firstErr
}

func (b *Backend) clearWorkerDeliveries(workerID string) {
	if workerID == "" {
		return
	}
	b.deliveryMu.Lock()
	defer b.deliveryMu.Unlock()
	for dispatchID, list := range b.deliveries {
		kept := list[:0]
		for _, item := range list {
			if item.WorkerID != workerID {
				kept = append(kept, item)
			}
		}
		if len(kept) == 0 {
			delete(b.deliveries, dispatchID)
		} else {
			b.deliveries[dispatchID] = kept
		}
	}
}

// RecoverPendingDeliveries rehydrates transport handles after a Gateway
// reconnect. Every recovered entry is re-bound to the authoritative PG
// Outbox assignment before it is retained. Provably unrecoverable entries
// (purged/deleted from PG outbox, or already terminal with an expired lease
// and no committed resolution) are discarded from the Redis PEL via
// StaleDeliveryDiscarder so they cannot permanently head-of-line-block
// Worker reconnect handshakes. Security mismatches and unresolved stale
// generations continue to fail closed without discarding.
func (b *Backend) RecoverPendingDeliveries(ctx context.Context, p identity.Principal, start string) (string, int, error) {
	source, ok := b.source.(PendingDeliverySource)
	if !ok {
		return start, 0, fail("PG_DELIVERY_RECOVERY_UNAVAILABLE")
	}
	next, deliveries, err := source.RecoverPending(ctx, p.WorkerID, start)
	if err != nil {
		return start, 0, err
	}
	authorizer := b.authorizeRecovery
	if authorizer == nil {
		authorizer = b.authorizeRecoveredDelivery
	}
	count := 0
	var firstErr error
	for _, delivery := range deliveries {
		discard, err := authorizer(ctx, p, delivery)
		if discard {
			if discardErr := b.discardRecoveredDelivery(ctx, p.WorkerID, delivery); discardErr != nil && firstErr == nil {
				firstErr = discardErr
			}
			continue
		}
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		added, err := b.rememberDeliveryOnce(delivery)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if added {
			count++
		}
	}
	return next, count, firstErr
}

func (b *Backend) discardRecoveredDelivery(ctx context.Context, workerID string, delivery redisstream.Delivery) error {
	if delivery.StreamEntryID == "" {
		return nil
	}
	discarder, ok := b.source.(StaleDeliveryDiscarder)
	if !ok {
		return fail("PG_DISPATCH_NOT_ADMITTED")
	}
	return discarder.DiscardStale(ctx, workerID, delivery.StreamEntryID)
}

func isTerminalRunState(state string) bool {
	switch state {
	case "SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT", "LOST":
		return true
	default:
		return false
	}
}

func classifyRecoveredAuthorization(a authorization, delivery redisstream.Delivery, resolvedSuperseded bool) (bool, error) {
	if a.admission != delivery.AdmissionID || a.run != delivery.RunID || a.attempt != delivery.AttemptID || a.worker != delivery.WorkerID ||
		a.generation != delivery.FencingGeneration || a.payloadHash != delivery.PayloadSHA256 {
		return false, fail("PG_DELIVERY_BINDING_INVALID")
	}
	current := a.activeAttempt == delivery.AttemptID && a.runGeneration == delivery.FencingGeneration
	if !current {
		if !resolvedSuperseded {
			return false, fail("PG_DELIVERY_BINDING_STALE")
		}
		return false, nil
	}
	// An expired terminal attempt with no dispatch_resolutions row can never be
	// re-executed or cleared through AckResolvedDelivery. Discard its PEL entry
	// so reconnect recovery does not retain dead history forever.
	if !a.live && a.unresolved && (isTerminalRunState(a.runState) || isTerminalRunState(a.attemptState)) {
		return true, nil
	}
	return false, nil
}

func (b *Backend) authorizeRecoveredDelivery(ctx context.Context, p identity.Principal, delivery redisstream.Delivery) (bool, error) {
	if delivery.WorkerID != p.WorkerID {
		return false, fail("PG_DELIVERY_WORKER_MISMATCH")
	}
	tx, err := b.begin(ctx)
	if err != nil {
		return false, err
	}
	defer rollback(tx)
	if err = checkPrincipal(ctx, tx, p); err != nil {
		return false, err
	}
	a, err := load(ctx, tx, delivery.DispatchID)
	if err != nil {
		var own *Error
		if errors.As(err, &own) && own.Code == "PG_DISPATCH_NOT_ADMITTED" {
			var outboxExists bool
			if qErr := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM crawler.outbox_messages WHERE dispatch_id=$1)`, delivery.DispatchID).Scan(&outboxExists); qErr != nil {
				return false, safe(qErr)
			}
			if !outboxExists {
				// Purged/deleted outbox row: this Redis PEL entry can never be
				// admitted or resolved in PG again. Self-heal by discarding it.
				return true, nil
			}
		}
		return false, err
	}
	current := a.activeAttempt == delivery.AttemptID && a.runGeneration == delivery.FencingGeneration
	resolvedSuperseded := false
	if !current {
		err = tx.QueryRow(ctx, `SELECT EXISTS(
 SELECT 1 FROM crawler.dispatch_resolutions
 WHERE dispatch_id=$1 AND run_id=$2 AND attempt_id=$3 AND fencing_generation=$4)`,
			delivery.DispatchID, delivery.RunID, delivery.AttemptID, delivery.FencingGeneration).Scan(&resolvedSuperseded)
		if err != nil {
			return false, safe(err)
		}
	}
	discard, err := classifyRecoveredAuthorization(a, delivery, resolvedSuperseded)
	if err != nil {
		return false, err
	}
	if err = tx.Commit(ctx); err != nil {
		return false, safe(err)
	}
	return discard, nil
}

// RecordHello persists authorized Hello admission. Rejections/COMMIT failures
// leave no session row; an RPC send failure after COMMIT may leave admission.
func (b *Backend) RecordHello(ctx context.Context, p identity.Principal, connectionID, protocol string) error {
	if !canonicalUUID.MatchString(connectionID) || protocol != server.ProtocolVersion ||
		p.WorkerID == "" || p.TrustDomain == "" || !fingerprint.MatchString(p.CertificateSHA256) {
		return fail("PG_HELLO_INVALID")
	}
	tx, err := b.begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	if err = checkPrincipal(ctx, tx, p); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `INSERT INTO crawler.worker_sessions(connection_id,worker_id,trust_domain,certificate_sha256,protocol_version,snapshot_observed_at)
 SELECT $1,w.worker_id,w.trust_domain,c.certificate_sha256,'crawler.gateway.v1',clock_timestamp()
 FROM crawler.workers w JOIN crawler.worker_certificates c USING(worker_id)
 WHERE w.worker_id=$2 AND w.trust_domain=$3 AND w.status='ACTIVE' AND c.certificate_sha256=$4
 AND c.revoked_at IS NULL AND c.not_before<=clock_timestamp() AND c.not_after>clock_timestamp()`,
		connectionID, p.WorkerID, p.TrustDomain, p.CertificateSHA256)
	if err != nil {
		return safe(err)
	}
	if tag.RowsAffected() != 1 {
		return fail("PG_WORKER_UNAUTHORIZED")
	}
	var online bool
	if err = tx.QueryRow(ctx, `SELECT crawler.mark_worker_online($1::text,$2::uuid,$3::text)`,
		p.WorkerID, connectionID, p.CertificateSHA256).Scan(&online); err != nil || !online {
		return fail("PG_PRESENCE_FAILED")
	}
	eventID, err := uuid()
	if err != nil {
		return fail("PG_AUDIT_FAILED")
	}
	_, err = tx.Exec(ctx, `INSERT INTO crawler.audit_events(event_id,occurred_at,actor_kind,actor_id,action,outcome,worker_id,certificate_sha256)
 VALUES($1,clock_timestamp(),'worker',$2,'worker.hello.accepted','accepted',$2,$3)`, eventID, p.WorkerID, p.CertificateSHA256)
	if err != nil {
		return safe(err)
	}
	if err = checkPrincipal(ctx, tx, p); err != nil {
		return err
	}
	if err = tx.Commit(ctx); err != nil {
		return safe(err)
	}
	return nil
}

// MarkWorkerHeartbeat durably advances the presence projection only for the
// current connection.  A stale connection cannot refresh a newer session.
func (b *Backend) MarkWorkerHeartbeat(ctx context.Context, p identity.Principal, connectionID string, seq uint64) error {
	if p.WorkerID == "" || !canonicalUUID.MatchString(connectionID) || seq > math.MaxInt64 {
		return fail("PG_PRESENCE_INVALID")
	}
	tx, err := b.begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	if err = checkPrincipal(ctx, tx, p); err != nil {
		return err
	}
	var updated bool
	if err = tx.QueryRow(ctx, `SELECT crawler.mark_worker_heartbeat($1::text,$2::uuid,$3::bigint)`,
		p.WorkerID, connectionID, int64(seq)).Scan(&updated); err != nil {
		return safe(err)
	}
	if !updated {
		return fail("PG_PRESENCE_STALE")
	}
	if err = tx.Commit(ctx); err != nil {
		return safe(err)
	}
	return nil
}

// MarkWorkerOffline is connection fenced and intentionally does not require a
// fresh certificate check: a revoked/expired peer must still be able to close
// its already-recorded connection during deferred stream cleanup.
func (b *Backend) MarkWorkerOffline(ctx context.Context, workerID, connectionID string) error {
	if workerID == "" || !canonicalUUID.MatchString(connectionID) {
		return fail("PG_PRESENCE_INVALID")
	}
	tx, err := b.begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	var markedOffline bool
	if err = tx.QueryRow(ctx, `SELECT crawler.mark_worker_offline($1::text,$2::uuid)`, workerID, connectionID).Scan(&markedOffline); err != nil {
		return safe(err)
	}
	if err = tx.Commit(ctx); err != nil {
		return safe(err)
	}
	if markedOffline {
		b.clearWorkerDeliveries(workerID)
	}
	return nil
}

// ReapStaleWorkersOffline is called by the daemon's periodic maintenance
// loop.  It closes rows left ONLINE by a process/network failure when no
// heartbeat has arrived within the configured stale window.
func (b *Backend) ReapStaleWorkersOffline(ctx context.Context, maxAge time.Duration) (int, error) {
	if maxAge <= 0 {
		return 0, fail("PG_PRESENCE_INVALID")
	}
	tx, err := b.begin(ctx)
	if err != nil {
		return 0, err
	}
	defer rollback(tx)
	var count int
	if err = tx.QueryRow(ctx, `SELECT crawler.mark_stale_workers_offline($1::double precision * interval '1 millisecond')`, maxAge.Milliseconds()).Scan(&count); err != nil {
		return 0, safe(err)
	}
	if err = tx.Commit(ctx); err != nil {
		return 0, safe(err)
	}
	return count, nil
}

func identitySnapshotDigest(trustDomain string, snap map[string][]string) string {
	h := sha256.New()
	h.Write([]byte(trustDomain))
	h.Write([]byte{0})
	workers := make([]string, 0, len(snap))
	for w := range snap {
		workers = append(workers, w)
	}
	sort.Strings(workers)
	for _, w := range workers {
		h.Write([]byte(w))
		h.Write([]byte{'='})
		fps := append([]string(nil), snap[w]...)
		sort.Strings(fps)
		for _, fp := range fps {
			h.Write([]byte(fp))
			h.Write([]byte{','})
		}
		h.Write([]byte{'\n'})
	}
	return hex.EncodeToString(h.Sum(nil))
}

// RefreshIdentitySnapshot reads the active fingerprint set and writes one
// credential-free audit row when the validated snapshot initializes or changes.
// Unchanged periodic polls skip duplicate audit rows to prevent unbounded
// crawler.audit_events table bloat while still returning the live PG snapshot.
func (b *Backend) RefreshIdentitySnapshot(ctx context.Context, trustDomain string) (map[string][]string, error) {
	validation, validateErr := identity.NewAuthenticator(trustDomain, map[string][]string{})
	if validateErr != nil || validation.TrustDomain() != trustDomain {
		return nil, fail("PG_IDENTITY_SNAPSHOT_INVALID")
	}
	tx, err := b.begin(ctx)
	if err != nil {
		return nil, err
	}
	defer rollback(tx)
	rows, err := tx.Query(ctx, `SELECT worker_id,certificate_sha256 FROM crawler.load_active_fingerprints($1)`, trustDomain)
	if err != nil {
		return nil, safe(err)
	}
	defer rows.Close()
	out := map[string][]string{}
	for rows.Next() {
		var worker, digestValue string
		if err = rows.Scan(&worker, &digestValue); err != nil {
			return nil, safe(err)
		}
		if worker == "" || !fingerprint.MatchString(digestValue) {
			return nil, fail("PG_IDENTITY_SNAPSHOT_INVALID")
		}
		out[worker] = append(out[worker], digestValue)
	}
	if err = rows.Err(); err != nil {
		return nil, safe(err)
	}
	if _, err = identity.NewAuthenticator(trustDomain, out); err != nil {
		return nil, fail("PG_IDENTITY_SNAPSHOT_INVALID")
	}
	snapDigest := identitySnapshotDigest(trustDomain, out)
	b.identityHashMu.Lock()
	unchanged := b.lastIdentityHash != nil && b.lastIdentityHash[trustDomain] == snapDigest
	b.identityHashMu.Unlock()
	if !unchanged {
		eventID, err := uuid()
		if err != nil {
			return nil, fail("PG_AUDIT_FAILED")
		}
		_, err = tx.Exec(ctx, `INSERT INTO crawler.audit_events(event_id,occurred_at,actor_kind,actor_id,action,outcome)
 VALUES($1,clock_timestamp(),'system','gateway','worker.identity.snapshot_refreshed','accepted')`, eventID)
		if err != nil {
			return nil, safe(err)
		}
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, safe(err)
	}
	if !unchanged {
		b.identityHashMu.Lock()
		if b.lastIdentityHash == nil {
			b.lastIdentityHash = map[string]string{}
		}
		b.lastIdentityHash[trustDomain] = snapDigest
		b.identityHashMu.Unlock()
	}
	return out, nil
}

// RefreshAuthenticator installs only a validated, committed PG snapshot into
// the live authenticator. This explicit call has no timer/background service.
// Calls on this Backend serialize so a slower refresh cannot overwrite a newer
// one. Already-established sessions are still rechecked by RecordHello/Accept.
func (b *Backend) RefreshAuthenticator(ctx context.Context, auth *identity.Authenticator) error {
	if auth == nil {
		return fail("PG_IDENTITY_SNAPSHOT_INVALID")
	}
	b.refreshMu.Lock()
	defer b.refreshMu.Unlock()
	registry, err := b.RefreshIdentitySnapshot(ctx, auth.TrustDomain())
	if err != nil {
		return err
	}
	if err = auth.ReplaceRegistry(registry); err != nil {
		return fail("PG_IDENTITY_SNAPSHOT_INVALID")
	}
	return nil
}

func digest(value []byte) string { sum := sha256.Sum256(value); return hex.EncodeToString(sum[:]) }
func uuid() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = (b[6] & 15) | 64
	b[8] = (b[8] & 63) | 128
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:]), nil
}

var _ server.Backend = (*Backend)(nil)
