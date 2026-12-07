package redisstream

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"regexp"
	"strconv"
	"time"
)

const (
	FieldDispatchID        = "dispatch_id"
	FieldAdmissionID       = "admission_id"
	FieldMessageID         = "message_id"
	FieldRunID             = "run_id"
	FieldAttemptID         = "attempt_id"
	FieldWorkerID          = "worker_id"
	FieldFencingGeneration = "fencing_generation"
	FieldPayloadSHA256     = "payload_sha256"
	FieldTaskPayload       = "task_payload"
)

var uuidPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
var shaPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)
var workerPattern = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)

// ErrEmptyRead is a transient idle result. It is not io.EOF: the consumer
// group remains open and the caller must retry on the same source.
var ErrEmptyRead = errors.New("REDIS_SOURCE_EMPTY")

// RelayMessage is the PG-claimed, committed Outbox projection. Payload is
// treated as opaque JSON here and is never logged.
type RelayMessage struct {
	ClaimID             string
	AdmissionID         string
	DispatchID          string
	MessageID           string
	RunID               string
	AttemptID           string
	WorkerID            string
	FencingGeneration   int64
	PayloadSHA256       string
	PublicationAttempts int64
	Payload             []byte
}

// String deliberately omits Payload because task JSON can contain a lease
// token. Callers should log only stable identifiers and counters.
func (m RelayMessage) String() string {
	return "RelayMessage{dispatch_id=" + m.DispatchID + ",worker_id=" + m.WorkerID +
		",fencing_generation=" + strconv.FormatInt(m.FencingGeneration, 10) + "}"
}

// ClaimStore must commit Claim before returning. MarkPublished and
// ReleaseClaim must be transactional with PostgreSQL's Outbox claim rows.
type ClaimStore interface {
	Claim(context.Context, int, time.Duration) ([]RelayMessage, error)
	MarkPublished(context.Context, string, string) (bool, error)
	ReleaseClaim(context.Context, string, string) (bool, error)
}

type Publisher struct {
	Store      ClaimStore
	Stream     Client
	StreamName string
	BatchSize  int
	Lease      time.Duration
}

type PublishReport struct {
	Claimed   int
	Published int
	Released  int
}

func NewPublisher(store ClaimStore, stream Client, streamName string, batchSize int, lease time.Duration) (*Publisher, error) {
	if store == nil || nilLike(store) || stream == nil || nilLike(stream) || streamName == "" || batchSize < 1 || batchSize > 256 || lease < 5*time.Second || lease > 10*time.Minute {
		return nil, fail("REDIS_RELAY_CONFIG_INVALID")
	}
	return &Publisher{Store: store, Stream: stream, StreamName: streamName, BatchSize: batchSize, Lease: lease}, nil
}

// Publish performs PG claim -> Redis XADD -> PG published mark. Per-item
// payload/digest validation errors release only that item and continue
// publishing remaining valid messages in the batch. On Redis/PG batch abort,
// all remaining unprocessed claims (i+1..N-1) are released immediately instead
// of waiting for relay_lease_seconds. If the final mark fails, item i stays
// intentionally at-least-once in Redis; a stable dispatch ID makes redelivery
// safe and no false published bit is written.
func (p *Publisher) Publish(ctx context.Context) (PublishReport, error) {
	messages, err := p.Store.Claim(ctx, p.BatchSize, p.Lease)
	if err != nil {
		return PublishReport{}, err
	}
	report := PublishReport{Claimed: len(messages)}
	releaseRemaining := func(from int) {
		for j := from; j < len(messages); j++ {
			if released, releaseErr := p.Store.ReleaseClaim(ctx, messages[j].DispatchID, messages[j].ClaimID); releaseErr == nil && released {
				report.Released++
			}
		}
	}
	var firstItemErr error
	for i, message := range messages {
		values, err := streamValues(message)
		if err != nil {
			if released, releaseErr := p.Store.ReleaseClaim(ctx, message.DispatchID, message.ClaimID); releaseErr == nil && released {
				report.Released++
			}
			if firstItemErr == nil {
				firstItemErr = err
			}
			continue
		}
		if _, err = p.Stream.XAdd(ctx, workerStream(p.StreamName, message.WorkerID), values); err != nil {
			releaseRemaining(i)
			return report, err
		}
		marked, err := p.Store.MarkPublished(ctx, message.DispatchID, message.ClaimID)
		if err != nil {
			releaseRemaining(i + 1)
			return report, err
		}
		if !marked {
			releaseRemaining(i + 1)
			return report, fail("REDIS_RELAY_MARK_NOT_APPLIED")
		}
		report.Published++
	}
	return report, firstItemErr
}

func streamValues(message RelayMessage) (map[string]string, error) {
	if !uuidPattern.MatchString(message.ClaimID) || !uuidPattern.MatchString(message.DispatchID) ||
		!uuidPattern.MatchString(message.AdmissionID) ||
		!uuidPattern.MatchString(message.MessageID) || !uuidPattern.MatchString(message.RunID) ||
		!uuidPattern.MatchString(message.AttemptID) || !workerPattern.MatchString(message.WorkerID) || message.FencingGeneration < 1 ||
		message.PublicationAttempts < 1 || !shaPattern.MatchString(message.PayloadSHA256) || len(message.Payload) == 0 || !json.Valid(message.Payload) {
		return nil, fail("REDIS_RELAY_MESSAGE_INVALID")
	}
	digest := sha256.Sum256(message.Payload)
	if hex.EncodeToString(digest[:]) != message.PayloadSHA256 {
		return nil, fail("REDIS_RELAY_DIGEST_MISMATCH")
	}
	return map[string]string{
		FieldDispatchID:        message.DispatchID,
		FieldAdmissionID:       message.AdmissionID,
		FieldMessageID:         message.MessageID,
		FieldRunID:             message.RunID,
		FieldAttemptID:         message.AttemptID,
		FieldWorkerID:          message.WorkerID,
		FieldFencingGeneration: formatInt(message.FencingGeneration),
		FieldPayloadSHA256:     message.PayloadSHA256,
		FieldTaskPayload:       string(message.Payload),
	}, nil
}

func formatInt(value int64) string {
	return strconv.FormatInt(value, 10)
}

type Delivery struct {
	StreamEntryID     string
	AdmissionID       string
	DispatchID        string
	RunID             string
	AttemptID         string
	WorkerID          string
	FencingGeneration int64
	PayloadSHA256     string
}

type ResolutionChecker interface {
	IsResolved(context.Context, Delivery) (bool, error)
}

type Source struct {
	Stream     Client
	StreamName string
	Group      string
	Consumer   string
	Count      int
	Block      time.Duration
	MinIdle    time.Duration
}

func NewSource(stream Client, streamName, group, consumer string, count int, block, minIdle time.Duration) (*Source, error) {
	if stream == nil || nilLike(stream) || streamName == "" || group == "" || consumer == "" || count < 1 || count > 256 || block < 0 || minIdle < 0 {
		return nil, fail("REDIS_SOURCE_CONFIG_INVALID")
	}
	return &Source{Stream: stream, StreamName: streamName, Group: group, Consumer: consumer, Count: count, Block: block, MinIdle: minIdle}, nil
}

// EnsureGroup creates the group on the worker-routed stream. A worker is
// required because Redis Streams cannot filter by a hash field before placing
// an entry in a consumer PEL. The variadic form keeps old call sites
// source-compatible while refusing the unsafe shared-stream form.
func (s *Source) EnsureGroup(ctx context.Context, workerID ...string) error {
	if len(workerID) != 1 {
		return fail("REDIS_SOURCE_WORKER_REQUIRED")
	}
	if workerID[0] == "" {
		return fail("REDIS_SOURCE_WORKER_INVALID")
	}
	return s.Stream.XGroupCreate(ctx, workerStream(s.StreamName, workerID[0]), s.Group, PendingStart, true)
}

// DiscardStale is a transport-only XACK for a reclaimed delivery whose
// PostgreSQL assignment is provably no longer executable (expired lease,
// superseded fencing generation, or a terminal run). Such an entry can never
// reach the AckResolved path, so leaving it in the consumer PEL makes every
// reconnect reclaim it again. That previously surfaced as a hard stale error
// which tore down the live Worker gRPC session, letting one orphaned dispatch
// head-of-line-block the Worker stream forever. This clears only the PEL entry;
// it never implies a business resolution or terminal state.
func (s *Source) DiscardStale(ctx context.Context, workerID, streamEntryID string) error {
	if !workerPattern.MatchString(workerID) || streamEntryID == "" {
		return fail("REDIS_SOURCE_DISCARD_ARGUMENT_INVALID")
	}
	streamKey := workerStream(s.StreamName, workerID)
	if _, err := s.Stream.XAck(ctx, streamKey, s.Group, streamEntryID); err != nil {
		return err
	}
	// Best-effort cleanup of the stale stream entry so dispatch streams do not
	// retain historical payloads unboundedly; XDEL errors never undo XACK.
	_, _ = s.Stream.XDel(ctx, streamKey, streamEntryID)
	return nil
}

func (s *Source) Next(ctx context.Context, workerID string) (string, error) {
	delivery, err := s.NextDelivery(ctx, workerID)
	if err != nil {
		return "", err
	}
	return delivery.DispatchID, nil
}

func (s *Source) NextDelivery(ctx context.Context, workerID string) (Delivery, error) {
	if !workerPattern.MatchString(workerID) {
		return Delivery{}, fail("REDIS_SOURCE_WORKER_INVALID")
	}
	// A shared stream can interleave workers. The client must filter by
	// worker before a foreign entry enters this consumer's PEL. COUNT stays
	// within the configured source limit; recovery remains explicit.
	// Backend.Next returns one dispatch and currently cannot carry a batch of
	// entry IDs. COUNT=1 prevents additional deliveries entering the PEL and
	// becoming unacknowledgeable by this request path.
	entries, err := s.Stream.XReadGroup(ctx, s.Group, workerConsumer(s.Consumer, workerID), workerStream(s.StreamName, workerID), 1, s.Block)
	if err != nil {
		return Delivery{}, err
	}
	return selectDelivery(entries, workerID)
}

func workerConsumer(base, workerID string) string {
	return base + ":" + workerID
}

func workerStream(base, workerID string) string {
	return base + ":" + workerID
}

func (s *Source) RecoverPending(ctx context.Context, workerID string, start string) (string, []Delivery, error) {
	if !workerPattern.MatchString(workerID) {
		return start, nil, fail("REDIS_SOURCE_WORKER_INVALID")
	}
	if start == "" {
		start = PendingStart
	}
	next, entries, err := s.Stream.XAutoClaim(ctx, workerStream(s.StreamName, workerID), s.Group, workerConsumer(s.Consumer, workerID), s.MinIdle, start, s.Count)
	if err != nil {
		return start, nil, err
	}
	result := make([]Delivery, 0, len(entries))
	seen := make(map[string]struct{}, len(entries))
	for _, entry := range entries {
		delivery, err := validateDelivery(entry, workerID)
		if err != nil {
			// A malformed or foreign entry must not block the rest of the
			// XAUTOCLAIM page. It stays in the PEL and is never converted
			// into a handle that could later be acknowledged.
			continue
		}
		if _, duplicate := seen[delivery.StreamEntryID]; duplicate {
			continue
		}
		seen[delivery.StreamEntryID] = struct{}{}
		result = append(result, delivery)
	}
	return next, result, nil
}

// AckResolved is the only XACK path. The caller must supply the exact stream
// entry ID retained from Delivery; durable PostgreSQL resolution is checked
// immediately before XACK. TaskAccepted alone cannot call this method.
func (s *Source) AckResolved(ctx context.Context, delivery Delivery, checker ResolutionChecker) (bool, error) {
	return s.ackResolved(ctx, delivery.WorkerID, delivery, checker)
}

// AckResolvedForWorker is the identity-bound form used by a Gateway session.
// It prevents a caller handling worker A from selecting worker B's routed
// stream merely by editing Delivery.WorkerID.
func (s *Source) AckResolvedForWorker(ctx context.Context, workerID string, delivery Delivery, checker ResolutionChecker) (bool, error) {
	return s.ackResolved(ctx, workerID, delivery, checker)
}

func (s *Source) ackResolved(ctx context.Context, expectedWorker string, delivery Delivery, checker ResolutionChecker) (bool, error) {
	if checker == nil || nilLike(checker) || delivery.StreamEntryID == "" ||
		!uuidPattern.MatchString(delivery.AdmissionID) || !uuidPattern.MatchString(delivery.DispatchID) {
		return false, fail("REDIS_ACK_ARGUMENT_INVALID")
	}
	if !workerPattern.MatchString(expectedWorker) || expectedWorker != delivery.WorkerID ||
		!workerPattern.MatchString(delivery.WorkerID) || delivery.RunID == "" || delivery.AttemptID == "" ||
		delivery.FencingGeneration < 1 || !shaPattern.MatchString(delivery.PayloadSHA256) {
		return false, fail("REDIS_ACK_ARGUMENT_INVALID")
	}
	resolved, err := checker.IsResolved(ctx, delivery)
	if err != nil {
		return false, err
	}
	if !resolved {
		return false, fail("REDIS_RESOLUTION_NOT_COMMITTED")
	}
	streamKey := workerStream(s.StreamName, delivery.WorkerID)
	n, err := s.Stream.XAck(ctx, streamKey, s.Group, delivery.StreamEntryID)
	if err != nil {
		return false, err
	}
	// Best-effort cleanup after confirmed resolution so resolved payloads do
	// not accumulate unboundedly in Redis RAM/AOF even when the PEL entry was
	// already cleared (n == 0). XDEL never undoes XACK.
	_, _ = s.Stream.XDel(ctx, streamKey, delivery.StreamEntryID)
	return n == 1, nil
}

func selectDelivery(entries []StreamEntry, workerID string) (Delivery, error) {
	for _, entry := range entries {
		delivery, err := validateDelivery(entry, workerID)
		if err == nil {
			return delivery, nil
		}
		return Delivery{}, err
	}
	return Delivery{}, ErrEmptyRead
}

func validateDelivery(entry StreamEntry, workerID string) (Delivery, error) {
	if entry.ID == "" {
		return Delivery{}, fail("REDIS_STREAM_ENTRY_INVALID")
	}
	dispatch := entry.Values[FieldDispatchID]
	admission := entry.Values[FieldAdmissionID]
	run := entry.Values[FieldRunID]
	attempt := entry.Values[FieldAttemptID]
	worker := entry.Values[FieldWorkerID]
	generation, _ := strconv.ParseInt(entry.Values[FieldFencingGeneration], 10, 64)
	digest := entry.Values[FieldPayloadSHA256]
	if !uuidPattern.MatchString(dispatch) || !uuidPattern.MatchString(admission) ||
		!uuidPattern.MatchString(run) || !uuidPattern.MatchString(attempt) || !workerPattern.MatchString(worker) ||
		generation < 1 || !shaPattern.MatchString(digest) {
		return Delivery{}, fail("REDIS_STREAM_ENTRY_INVALID")
	}
	if worker != workerID {
		return Delivery{}, fail("REDIS_STREAM_WORKER_MISMATCH")
	}
	return Delivery{StreamEntryID: entry.ID, AdmissionID: admission, DispatchID: dispatch, RunID: run, AttemptID: attempt,
		WorkerID: worker, FencingGeneration: generation, PayloadSHA256: digest}, nil
}
