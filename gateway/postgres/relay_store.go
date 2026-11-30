package postgres

import (
	"context"
	"encoding/json"
	"regexp"
	"time"

	redisstream "crawler-platform/contracts/gateway/redis"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var relayUUID = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
var relaySHA = regexp.MustCompile(`^[0-9a-f]{64}$`)

// RelayStore is the PostgreSQL half of the transactional Outbox relay. It is
// deliberately separate from Backend: Claim commits before Redis XADD, and
// publishing never shares the Gateway's request transaction.
type RelayStore struct{ pool *pgxpool.Pool }

func NewRelayStore(pool *pgxpool.Pool) (*RelayStore, error) {
	if pool == nil || nilLike(pool) {
		return nil, fail("PG_RELAY_CONFIG_INVALID")
	}
	return &RelayStore{pool: pool}, nil
}

func (s *RelayStore) Claim(ctx context.Context, batch int, lease time.Duration) ([]redisstream.RelayMessage, error) {
	if batch < 1 || batch > 256 {
		return nil, fail("PG_RELAY_BATCH_INVALID")
	}
	seconds := int64(lease / time.Second)
	if lease < 5*time.Second || lease > 10*time.Minute || seconds < 5 {
		return nil, fail("PG_RELAY_LEASE_INVALID")
	}
	claimID, err := uuid()
	if err != nil {
		return nil, fail("PG_RELAY_CLAIM_ID_FAILED")
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted, AccessMode: pgx.ReadWrite})
	if err != nil {
		return nil, safe(err)
	}
	defer rollback(tx)
	rows, err := tx.Query(ctx, `WITH candidates AS MATERIALIZED (
    SELECT o.dispatch_id FROM crawler.outbox_messages o
    JOIN crawler.dispatch_admissions ad ON ad.dispatch_id=o.dispatch_id
        AND ad.run_id=o.run_id AND ad.attempt_id=o.attempt_id
        AND ad.worker_id=o.worker_id AND ad.fencing_generation=o.fencing_generation
        AND ad.payload_sha256=encode(sha256(convert_to(o.task_payload::text,'UTF8')),'hex')
        AND ad.admission_source='controlled'
    JOIN crawler.run_attempts a ON a.attempt_id=o.attempt_id AND a.run_id=o.run_id
    JOIN crawler.runs r ON r.run_id=o.run_id
    LEFT JOIN crawler.outbox_relay_claims c ON c.dispatch_id=o.dispatch_id
    WHERE o.published_at IS NULL
      AND r.active_attempt_id=a.attempt_id AND r.fencing_generation=a.fencing_generation
      AND r.state IN ('LEASED','RUNNING') AND r.cancel_requested_at IS NULL
      AND a.state IN ('LEASED','RUNNING') AND a.lease_expires_at>clock_timestamp()
      AND (c.dispatch_id IS NULL OR c.lease_expires_at <= clock_timestamp())
      AND NOT EXISTS (SELECT 1 FROM crawler.dispatch_resolutions d WHERE d.dispatch_id=o.dispatch_id)
    ORDER BY o.created_at,o.dispatch_id
    LIMIT $1 FOR UPDATE OF o SKIP LOCKED
), renewed AS (
    INSERT INTO crawler.outbox_relay_claims(dispatch_id,claim_id,claimed_at,lease_expires_at)
    SELECT dispatch_id,$2::uuid,clock_timestamp(),clock_timestamp()+make_interval(secs => $3)
    FROM candidates
    ON CONFLICT (dispatch_id) DO UPDATE SET claim_id=EXCLUDED.claim_id,
        claimed_at=EXCLUDED.claimed_at,lease_expires_at=EXCLUDED.lease_expires_at
    WHERE crawler.outbox_relay_claims.lease_expires_at <= clock_timestamp()
    RETURNING dispatch_id
), attempted AS (
    UPDATE crawler.outbox_messages o SET publication_attempts=o.publication_attempts+1
    FROM renewed r WHERE r.dispatch_id=o.dispatch_id
    RETURNING o.dispatch_id::text,o.message_id::text,o.run_id::text,o.attempt_id::text,
        o.worker_id,o.fencing_generation,o.publication_attempts,o.task_payload::text,
        encode(sha256(convert_to(o.task_payload::text,'UTF8')),'hex') AS payload_sha256,
        (SELECT ad.admission_id::text FROM crawler.dispatch_admissions ad
         WHERE ad.dispatch_id=o.dispatch_id AND ad.run_id=o.run_id
           AND ad.attempt_id=o.attempt_id AND ad.worker_id=o.worker_id
           AND ad.fencing_generation=o.fencing_generation
           AND ad.payload_sha256=encode(sha256(convert_to(o.task_payload::text,'UTF8')),'hex')
           AND ad.admission_source='controlled') AS admission_id
)
SELECT * FROM attempted ORDER BY dispatch_id`, batch, claimID, seconds)
	if err != nil {
		return nil, safe(err)
	}
	defer rows.Close()
	result := make([]redisstream.RelayMessage, 0, batch)
	for rows.Next() {
		var admission, dispatch, message, run, attempt, worker, payload, digest string
		var generation, attempts int64
		if err := rows.Scan(&dispatch, &message, &run, &attempt, &worker, &generation, &attempts, &payload, &digest, &admission); err != nil {
			return nil, safe(err)
		}
		if !relayUUID.MatchString(admission) || !relayUUID.MatchString(dispatch) || !relayUUID.MatchString(message) || !relayUUID.MatchString(run) ||
			!relayUUID.MatchString(attempt) || worker == "" || generation < 1 || attempts < 1 ||
			!relaySHA.MatchString(digest) || len(payload) == 0 || !json.Valid([]byte(payload)) {
			return nil, fail("PG_RELAY_MESSAGE_INVALID")
		}
		result = append(result, redisstream.RelayMessage{ClaimID: claimID, AdmissionID: admission, DispatchID: dispatch, MessageID: message,
			RunID: run, AttemptID: attempt, WorkerID: worker, FencingGeneration: generation,
			PayloadSHA256: digest, PublicationAttempts: attempts, Payload: []byte(payload)})
	}
	if err := rows.Err(); err != nil {
		return nil, safe(err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, safe(err)
	}
	return result, nil
}

func (s *RelayStore) MarkPublished(ctx context.Context, dispatchID, claimID string) (bool, error) {
	if !relayUUID.MatchString(dispatchID) || !relayUUID.MatchString(claimID) {
		return false, fail("PG_RELAY_ID_INVALID")
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted, AccessMode: pgx.ReadWrite})
	if err != nil {
		return false, safe(err)
	}
	defer rollback(tx)
	var updated string
	err = tx.QueryRow(ctx, `UPDATE crawler.outbox_messages o SET published_at=clock_timestamp()
 WHERE o.dispatch_id=$1 AND o.published_at IS NULL AND EXISTS
 (SELECT 1 FROM crawler.outbox_relay_claims c WHERE c.dispatch_id=o.dispatch_id AND c.claim_id=$2)
 AND EXISTS (SELECT 1 FROM crawler.dispatch_admissions ad
             WHERE ad.dispatch_id=o.dispatch_id AND ad.run_id=o.run_id
               AND ad.attempt_id=o.attempt_id AND ad.worker_id=o.worker_id
               AND ad.fencing_generation=o.fencing_generation
               AND ad.payload_sha256=encode(sha256(convert_to(o.task_payload::text,'UTF8')),'hex')
               AND ad.admission_source='controlled')
 RETURNING o.dispatch_id::text`, dispatchID, claimID).Scan(&updated)
	if err == nil {
		if _, err = tx.Exec(ctx, `DELETE FROM crawler.outbox_relay_claims WHERE dispatch_id=$1 AND claim_id=$2`, dispatchID, claimID); err != nil {
			return false, safe(err)
		}
	} else if err == pgx.ErrNoRows {
		var published bool
		if queryErr := tx.QueryRow(ctx, `SELECT o.published_at IS NOT NULL AND EXISTS(
  SELECT 1 FROM crawler.dispatch_admissions ad
  WHERE ad.dispatch_id=o.dispatch_id AND ad.run_id=o.run_id
    AND ad.attempt_id=o.attempt_id AND ad.worker_id=o.worker_id
    AND ad.fencing_generation=o.fencing_generation
    AND ad.payload_sha256=encode(sha256(convert_to(o.task_payload::text,'UTF8')),'hex')
    AND ad.admission_source='controlled')
 FROM crawler.outbox_messages o WHERE o.dispatch_id=$1`, dispatchID).Scan(&published); queryErr != nil {
			return false, safe(queryErr)
		}
		if err = tx.Commit(ctx); err != nil {
			return false, safe(err)
		}
		return published, nil
	} else {
		return false, safe(err)
	}
	if err = tx.Commit(ctx); err != nil {
		return false, safe(err)
	}
	return updated != "", nil
}

func (s *RelayStore) ReleaseClaim(ctx context.Context, dispatchID, claimID string) (bool, error) {
	if !relayUUID.MatchString(dispatchID) || !relayUUID.MatchString(claimID) {
		return false, fail("PG_RELAY_ID_INVALID")
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted, AccessMode: pgx.ReadWrite})
	if err != nil {
		return false, safe(err)
	}
	defer rollback(tx)
	var deleted string
	err = tx.QueryRow(ctx, `DELETE FROM crawler.outbox_relay_claims c USING crawler.outbox_messages o
 WHERE c.dispatch_id=o.dispatch_id AND c.dispatch_id=$1 AND c.claim_id=$2 AND o.published_at IS NULL
   AND EXISTS (SELECT 1 FROM crawler.dispatch_admissions ad
               WHERE ad.dispatch_id=o.dispatch_id AND ad.run_id=o.run_id
                 AND ad.attempt_id=o.attempt_id AND ad.worker_id=o.worker_id
                 AND ad.fencing_generation=o.fencing_generation
                 AND ad.payload_sha256=encode(sha256(convert_to(o.task_payload::text,'UTF8')),'hex')
                 AND ad.admission_source='controlled')
 RETURNING c.dispatch_id::text`, dispatchID, claimID).Scan(&deleted)
	if err == pgx.ErrNoRows {
		if err = tx.Commit(ctx); err != nil {
			return false, safe(err)
		}
		return false, nil
	}
	if err != nil {
		return false, safe(err)
	}
	if err = tx.Commit(ctx); err != nil {
		return false, safe(err)
	}
	return deleted != "", nil
}

// PurgeStaleClaims removes only claims that the forward migration proves are
// garbage (already resolved/published or no longer admission-bound). Live
// expired claims remain available to Claim for normal at-least-once recovery.
func (s *RelayStore) PurgeStaleClaims(ctx context.Context, limit int) (int, error) {
	if limit < 1 || limit > 1024 {
		return 0, fail("PG_RELAY_PURGE_LIMIT_INVALID")
	}
	var count int
	if err := s.pool.QueryRow(ctx, `SELECT crawler.purge_stale_outbox_claims($1::integer)`, limit).Scan(&count); err != nil {
		return 0, safe(err)
	}
	return count, nil
}

// IsResolved implements the Redis resolution gate. It checks the complete
// delivery binding against the durable PG resolution and the original Outbox
// payload projection; a dispatch UUID by itself is not sufficient because a
// stale/reclaimed entry must never acknowledge a different assignment.
func (s *RelayStore) IsResolved(ctx context.Context, delivery redisstream.Delivery) (bool, error) {
	if !relayUUID.MatchString(delivery.AdmissionID) || !relayUUID.MatchString(delivery.DispatchID) || !relayUUID.MatchString(delivery.RunID) ||
		!relayUUID.MatchString(delivery.AttemptID) || delivery.WorkerID == "" || delivery.FencingGeneration < 1 ||
		!relaySHA.MatchString(delivery.PayloadSHA256) {
		return false, fail("PG_RELAY_RESOLUTION_ARGUMENT_INVALID")
	}
	var resolved bool
	err := s.pool.QueryRow(ctx, `SELECT EXISTS (
    SELECT 1
    FROM crawler.dispatch_resolutions d
    JOIN crawler.dispatch_admissions ad ON ad.admission_id=$7
        AND ad.dispatch_id=d.dispatch_id
        AND ad.run_id=d.run_id AND ad.attempt_id=d.attempt_id
        AND ad.fencing_generation=d.fencing_generation
        AND ad.admission_source='controlled'
    JOIN crawler.outbox_messages o ON o.dispatch_id=d.dispatch_id
        AND o.run_id=d.run_id AND o.attempt_id=d.attempt_id
        AND o.fencing_generation=d.fencing_generation
    WHERE d.dispatch_id=$1 AND d.run_id=$2 AND d.attempt_id=$3
      AND d.fencing_generation=$4 AND o.worker_id=$5
      AND encode(sha256(convert_to(o.task_payload::text,'UTF8')),'hex')=$6
)`, delivery.DispatchID, delivery.RunID, delivery.AttemptID, delivery.FencingGeneration,
		delivery.WorkerID, delivery.PayloadSHA256, delivery.AdmissionID).Scan(&resolved)
	if err != nil {
		return false, safe(err)
	}
	return resolved, nil
}

var _ redisstream.ClaimStore = (*RelayStore)(nil)
var _ redisstream.ResolutionChecker = (*RelayStore)(nil)
