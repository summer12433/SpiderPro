package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"crawler-platform/contracts/gateway/identity"
	redisstream "crawler-platform/contracts/gateway/redis"
	v2 "crawler-platform/contracts/gen/agent/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	lifecycleAdmission = "00000000-0000-4000-8000-000000000001"
	lifecycleDispatch  = "00000000-0000-4000-8000-000000000002"
	lifecycleRun       = "00000000-0000-4000-8000-000000000004"
	lifecycleAttempt   = "00000000-0000-4000-8000-000000000005"
	lifecycleDigest    = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
)

type lifecycleSource struct {
	ackErr        error
	ackFailEntry  string
	ackFailures   int
	expectedEntry string
	checker       redisstream.ResolutionChecker
	acked         []redisstream.Delivery
	mu            sync.Mutex
}

func (s *lifecycleSource) Next(context.Context, string) (string, error) {
	return "", errors.New("legacy next must not be used")
}
func (s *lifecycleSource) NextDelivery(context.Context, string) (redisstream.Delivery, error) {
	return lifecycleDelivery("1-0"), nil
}
func (s *lifecycleSource) AckResolvedForWorker(_ context.Context, worker string, delivery redisstream.Delivery, checker redisstream.ResolutionChecker) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if worker != delivery.WorkerID || delivery.StreamEntryID == "" || (s.expectedEntry != "" && delivery.StreamEntryID != s.expectedEntry) {
		return false, errors.New("entry mismatch")
	}
	if s.ackErr != nil && (s.ackFailEntry == "" || s.ackFailEntry == delivery.StreamEntryID) {
		if s.ackFailures > 0 {
			s.ackFailures--
			return false, s.ackErr
		}
		if s.ackFailEntry == "" {
			return false, s.ackErr
		}
	}
	if s.checker != nil {
		checker = s.checker
	}
	resolved, err := checker.IsResolved(context.Background(), delivery)
	if err != nil || !resolved {
		return false, errors.New("resolution not committed")
	}
	s.acked = append(s.acked, delivery)
	return true, nil
}

type lifecycleChecker struct {
	resolved bool
	got      []redisstream.Delivery
}

func (c *lifecycleChecker) IsResolved(_ context.Context, delivery redisstream.Delivery) (bool, error) {
	c.got = append(c.got, delivery)
	return c.resolved, nil
}

func lifecycleBackend(source *lifecycleSource) *Backend {
	return &Backend{source: source, deliveries: map[string][]redisstream.Delivery{}}
}

type pendingRecoverySource struct {
	*lifecycleSource
	next       string
	deliveries []redisstream.Delivery
	calls      int
	worker     string
	start      string
}

func (s *pendingRecoverySource) RecoverPending(_ context.Context, worker, start string) (string, []redisstream.Delivery, error) {
	s.calls++
	s.worker = worker
	s.start = start
	return s.next, append([]redisstream.Delivery(nil), s.deliveries...), nil
}

func TestDeliveryHandleSurvivesResolutionAndXAckFailure(t *testing.T) {
	source := &lifecycleSource{}
	backend := lifecycleBackend(source)
	delivery := lifecycleDelivery("1-0")
	if err := backend.rememberDelivery(delivery); err != nil {
		t.Fatal(err)
	}
	checker := &lifecycleChecker{}
	principal := identity.Principal{WorkerID: "worker-01"}

	if got := backend.PendingDeliveries(delivery.DispatchID); len(got) != 1 || got[0] != delivery {
		t.Fatalf("initial handle=%+v", got)
	}
	if acked, err := backend.AckResolvedDelivery(context.Background(), principal, delivery.DispatchID, checker); err == nil || acked {
		t.Fatalf("unresolved acked=%v err=%v", acked, err)
	}
	if len(backend.PendingDeliveries(delivery.DispatchID)) != 1 {
		t.Fatal("unresolved resolution dropped handle")
	}

	checker.resolved = true
	source.ackErr = errors.New("transport")
	if acked, err := backend.AckResolvedDelivery(context.Background(), principal, delivery.DispatchID, checker); err == nil || acked {
		t.Fatalf("transport acked=%v err=%v", acked, err)
	}
	if len(backend.PendingDeliveries(delivery.DispatchID)) != 1 {
		t.Fatal("failed XACK dropped handle")
	}

	source.ackErr = nil
	if acked, err := backend.AckResolvedDelivery(context.Background(), principal, delivery.DispatchID, checker); err != nil || !acked {
		t.Fatalf("resolved acked=%v err=%v", acked, err)
	}
	if len(backend.PendingDeliveries(delivery.DispatchID)) != 0 || len(source.acked) != 1 || len(checker.got) != 2 {
		t.Fatalf("handle cleanup pending=%+v acked=%d checks=%d", backend.PendingDeliveries(delivery.DispatchID), len(source.acked), len(checker.got))
	}
}

func TestDeliveryHandleRejectsWrongWorkerWithoutXAck(t *testing.T) {
	source := &lifecycleSource{}
	backend := lifecycleBackend(source)
	delivery := lifecycleDelivery("1-1")
	if err := backend.rememberDelivery(delivery); err != nil {
		t.Fatal(err)
	}
	checker := &lifecycleChecker{resolved: true}
	wrong := identity.Principal{WorkerID: "worker-02"}
	if acked, err := backend.AckResolvedDelivery(context.Background(), wrong, delivery.DispatchID, checker); err == nil || acked {
		t.Fatalf("cross-worker acked=%v err=%v", acked, err)
	}
	if len(backend.PendingDeliveries(delivery.DispatchID)) != 1 || len(source.acked) != 0 {
		t.Fatal("cross-worker attempt changed handle")
	}
}

func TestDeliveryHandleRejectsEntryMismatchWithoutCleanup(t *testing.T) {
	source := &lifecycleSource{expectedEntry: "1-0"}
	backend := lifecycleBackend(source)
	mismatched := lifecycleDelivery("9-9")
	if err := backend.rememberDelivery(mismatched); err != nil {
		t.Fatal(err)
	}
	checker := &lifecycleChecker{resolved: true}
	principal := identity.Principal{WorkerID: "worker-01"}
	if acked, err := backend.AckResolvedDelivery(context.Background(), principal, mismatched.DispatchID, checker); err == nil || acked {
		t.Fatalf("entry mismatch acked=%v err=%v", acked, err)
	}
	retained := backend.PendingDeliveries(mismatched.DispatchID)
	if len(retained) != 1 || retained[0].StreamEntryID != "9-9" || len(source.acked) != 0 {
		t.Fatalf("entry mismatch changed handle: %+v acked=%d", retained, len(source.acked))
	}
}

func TestDuplicateDeliveryHandlesClearOnlyAfterOneResolution(t *testing.T) {
	source := &lifecycleSource{}
	backend := lifecycleBackend(source)
	first, second := lifecycleDelivery("2-0"), lifecycleDelivery("2-1")
	if err := backend.rememberDelivery(first); err != nil {
		t.Fatal(err)
	}
	if err := backend.rememberDelivery(second); err != nil {
		t.Fatal(err)
	}
	checker := &lifecycleChecker{resolved: true}
	if acked, err := backend.AckResolvedDelivery(context.Background(), identity.Principal{WorkerID: "worker-01"}, first.DispatchID, checker); err != nil || !acked {
		t.Fatalf("duplicate handle acked=%v err=%v", acked, err)
	}
	if len(source.acked) != 2 || len(backend.PendingDeliveries(first.DispatchID)) != 0 {
		t.Fatalf("duplicate handles not cleared acked=%d pending=%+v", len(source.acked), backend.PendingDeliveries(first.DispatchID))
	}
}

func TestDuplicateEntryReRegistrationIsIdempotent(t *testing.T) {
	source := &lifecycleSource{}
	backend := lifecycleBackend(source)
	delivery := lifecycleDelivery("3-0")
	if err := backend.rememberDelivery(delivery); err != nil {
		t.Fatal(err)
	}
	if added, err := backend.rememberDeliveryOnce(delivery); err != nil || added {
		t.Fatal("identical duplicate entry was rejected")
	}
	if got := backend.PendingDeliveries(delivery.DispatchID); len(got) != 1 || got[0] != delivery {
		t.Fatalf("duplicate entry created extra handle: %+v", got)
	}
	checker := &lifecycleChecker{resolved: true}
	if acked, err := backend.AckResolvedDelivery(context.Background(), identity.Principal{WorkerID: "worker-01"}, delivery.DispatchID, checker); err != nil || !acked {
		t.Fatalf("duplicate entry ack=%v err=%v", acked, err)
	}
	if len(source.acked) != 1 || len(backend.PendingDeliveries(delivery.DispatchID)) != 0 {
		t.Fatalf("duplicate entry ack count=%d pending=%+v", len(source.acked), backend.PendingDeliveries(delivery.DispatchID))
	}
}

func TestDuplicateEntryWithDifferentBindingIsRejected(t *testing.T) {
	backend := lifecycleBackend(&lifecycleSource{})
	delivery := lifecycleDelivery("4-0")
	if err := backend.rememberDelivery(delivery); err != nil {
		t.Fatal(err)
	}
	conflict := delivery
	conflict.FencingGeneration++
	err := backend.rememberDelivery(conflict)
	if err == nil || err.Error() != "PG_DELIVERY_BINDING_CONFLICT" {
		t.Fatalf("conflicting duplicate err=%v", err)
	}
	if got := backend.PendingDeliveries(delivery.DispatchID); len(got) != 1 || got[0] != delivery {
		t.Fatalf("conflicting duplicate changed handle: %+v", got)
	}
}

func TestPartialXAckFailureRetainsOnlyUnackedHandle(t *testing.T) {
	source := &lifecycleSource{ackErr: errors.New("transport"), ackFailEntry: "7-1", ackFailures: 1}
	backend := lifecycleBackend(source)
	first, second := lifecycleDelivery("7-0"), lifecycleDelivery("7-1")
	if err := backend.rememberDelivery(first); err != nil {
		t.Fatal(err)
	}
	if err := backend.rememberDelivery(second); err != nil {
		t.Fatal(err)
	}
	checker := &lifecycleChecker{resolved: true}
	principal := identity.Principal{WorkerID: "worker-01"}
	if acked, err := backend.AckResolvedDelivery(context.Background(), principal, first.DispatchID, checker); err == nil || acked {
		t.Fatalf("partial ack=%v err=%v", acked, err)
	}
	retained := backend.PendingDeliveries(first.DispatchID)
	if len(source.acked) != 1 || source.acked[0] != first || len(retained) != 1 || retained[0] != second {
		t.Fatalf("partial ack source=%+v retained=%+v", source.acked, retained)
	}
	if acked, err := backend.AckResolvedDelivery(context.Background(), principal, first.DispatchID, checker); err != nil || !acked {
		t.Fatalf("retry ack=%v err=%v", acked, err)
	}
	if len(source.acked) != 2 || source.acked[1] != second || len(backend.PendingDeliveries(first.DispatchID)) != 0 {
		t.Fatalf("retry source=%+v pending=%+v", source.acked, backend.PendingDeliveries(first.DispatchID))
	}
}

func TestRecoveryRejectsWrongWorkerBeforeRegistration(t *testing.T) {
	wrong := lifecycleDelivery("8-0")
	wrong.WorkerID = "worker-02"
	source := &pendingRecoverySource{lifecycleSource: &lifecycleSource{}, next: "8-1",
		deliveries: []redisstream.Delivery{wrong}}
	backend := lifecycleBackend(source.lifecycleSource)
	backend.source = source
	next, count, err := backend.RecoverPendingDeliveries(context.Background(),
		identity.Principal{WorkerID: "worker-01"}, redisstream.PendingStart)
	expectCode(t, err, "PG_DELIVERY_WORKER_MISMATCH")
	if next != "8-1" || count != 0 || len(backend.PendingDeliveries(wrong.DispatchID)) != 0 {
		t.Fatalf("next=%s count=%d pending=%+v", next, count, backend.PendingDeliveries(wrong.DispatchID))
	}
}

func TestRecoveryRequiresExplicitPendingSource(t *testing.T) {
	backend := lifecycleBackend(&lifecycleSource{})
	next, count, err := backend.RecoverPendingDeliveries(context.Background(), identity.Principal{WorkerID: "worker-01"}, redisstream.PendingStart)
	if err == nil || next != redisstream.PendingStart || count != 0 {
		t.Fatalf("recovery next=%s count=%d err=%v", next, count, err)
	}
}

func TestNativeRecoveryRejectsStaleGenerationAndDoesNotCreateAttempt(t *testing.T) {
	f := native(t)
	ctx := context.Background()
	old := f.assignment(t, "native-recovery-stale")
	replacement, oldHash, newHash := supersedeAssignment(t, f, old)
	oldDelivery := redisstream.Delivery{StreamEntryID: "5-0", AdmissionID: admissionID(t, f, old.Envelope.DispatchId),
		DispatchID: old.Envelope.DispatchId,
		RunID:      old.Envelope.RunId, AttemptID: old.Envelope.AttemptId, WorkerID: f.principal.WorkerID,
		FencingGeneration: int64(old.Envelope.GetFencingGeneration()), PayloadSHA256: oldHash}
	newDelivery := redisstream.Delivery{StreamEntryID: "5-1", AdmissionID: admissionID(t, f, replacement.Envelope.DispatchId),
		DispatchID: replacement.Envelope.DispatchId,
		RunID:      replacement.Envelope.RunId, AttemptID: replacement.Envelope.AttemptId, WorkerID: f.principal.WorkerID,
		FencingGeneration: int64(replacement.Envelope.GetFencingGeneration()), PayloadSHA256: newHash}
	foreign := newDelivery
	foreign.StreamEntryID = "5-2"
	foreign.WorkerID = "worker-02"
	source := &pendingRecoverySource{lifecycleSource: &lifecycleSource{}, next: "5-9",
		deliveries: []redisstream.Delivery{oldDelivery, newDelivery, newDelivery, foreign}}
	f.backend.source = source
	before := attemptCount(t, f, old.Envelope.RunId)
	next, count, err := f.backend.RecoverPendingDeliveries(ctx, f.principal, "5-0")
	expectCode(t, err, "PG_DELIVERY_BINDING_STALE")
	if next != "5-9" || count != 1 || source.calls != 1 || source.worker != f.principal.WorkerID || source.start != "5-0" {
		t.Fatalf("next=%s count=%d calls=%d worker=%s start=%s", next, count, source.calls, source.worker, source.start)
	}
	if len(f.backend.PendingDeliveries(old.Envelope.DispatchId)) != 0 ||
		len(f.backend.PendingDeliveries(replacement.Envelope.DispatchId)) != 1 ||
		f.backend.PendingDeliveries(replacement.Envelope.DispatchId)[0] != newDelivery {
		t.Fatalf("old=%+v new=%+v", f.backend.PendingDeliveries(old.Envelope.DispatchId),
			f.backend.PendingDeliveries(replacement.Envelope.DispatchId))
	}
	if len(source.acked) != 0 {
		t.Fatal("recovery acknowledged an entry")
	}
	if after := attemptCount(t, f, old.Envelope.RunId); after != before {
		t.Fatalf("recovery created attempt: before=%d after=%d", before, after)
	}
}

func TestNativeRecoveryAllowsCommittedSupersededCleanup(t *testing.T) {
	f := native(t)
	ctx := context.Background()
	old := f.assignment(t, "native-recovery-superseded")
	replacement, oldHash, _ := supersedeAssignment(t, f, old)
	commitID, err := uuid()
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.pool.Exec(ctx, `INSERT INTO crawler.dispatch_resolutions(dispatch_id,run_id,attempt_id,
 fencing_generation,commit_id,outcome,replacement_attempt_id,replacement_generation)
 VALUES($1,$2,$3,$4,$5,'superseded',$6,$7)`, old.Envelope.DispatchId, old.Envelope.RunId,
		old.Envelope.AttemptId, old.Envelope.GetFencingGeneration(), commitID,
		replacement.Envelope.AttemptId, replacement.Envelope.GetFencingGeneration())
	if err != nil {
		t.Fatalf("superseded resolution fixture failed: %v", err)
	}
	delivery := redisstream.Delivery{StreamEntryID: "6-0", AdmissionID: admissionID(t, f, old.Envelope.DispatchId),
		DispatchID: old.Envelope.DispatchId,
		RunID:      old.Envelope.RunId, AttemptID: old.Envelope.AttemptId, WorkerID: f.principal.WorkerID,
		FencingGeneration: int64(old.Envelope.GetFencingGeneration()), PayloadSHA256: oldHash}
	source := &pendingRecoverySource{lifecycleSource: &lifecycleSource{}, next: "6-1",
		deliveries: []redisstream.Delivery{delivery}}
	f.backend.source = source
	before := attemptCount(t, f, old.Envelope.RunId)
	next, count, err := f.backend.RecoverPendingDeliveries(ctx, f.principal, redisstream.PendingStart)
	if err != nil || next != "6-1" || count != 1 {
		t.Fatalf("recover next=%s count=%d err=%v", next, count, err)
	}
	next, count, err = f.backend.RecoverPendingDeliveries(ctx, f.principal, redisstream.PendingStart)
	if err != nil || next != "6-1" || count != 0 || len(f.backend.PendingDeliveries(old.Envelope.DispatchId)) != 1 {
		t.Fatalf("redelivery next=%s count=%d err=%v pending=%+v", next, count, err,
			f.backend.PendingDeliveries(old.Envelope.DispatchId))
	}
	acked, err := f.backend.AckResolvedDelivery(ctx, f.principal, old.Envelope.DispatchId, f.backend.relayResolution())
	if err != nil || !acked || len(source.acked) != 1 || len(f.backend.PendingDeliveries(old.Envelope.DispatchId)) != 0 {
		t.Fatalf("ack=%v err=%v source=%+v pending=%+v", acked, err, source.acked,
			f.backend.PendingDeliveries(old.Envelope.DispatchId))
	}
	if after := attemptCount(t, f, old.Envelope.RunId); after != before {
		t.Fatalf("cleanup created attempt: before=%d after=%d", before, after)
	}
}

func TestNativeExpiredReplacementAtomicallyFencesOldAttempt(t *testing.T) {
	f := native(t)
	ctx := context.Background()
	old := expiredAssignment(t, f, "native-replacement-function")
	newAttempt, _ := uuid()
	newDispatch, _ := uuid()
	newMessage, _ := uuid()
	newAdmission, _ := uuid()
	lossMessage, _ := uuid()
	commitID, _ := uuid()
	eventID, _ := uuid()
	token := "synthetic-replacement-function-token"
	var body map[string]any
	if json.Unmarshal(old.GetTaskOffer().TaskJson, &body) != nil {
		t.Fatal("replacement task JSON failed")
	}
	body["attempt_id"] = newAttempt
	body["dispatch_id"] = newDispatch
	body["message_id"] = newDispatch
	body["lease_token"] = token
	encoded, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	var generation int64
	var dispatch string
	if err = f.pool.QueryRow(ctx, `SELECT out_new_generation,out_new_dispatch FROM crawler.replace_expired_dispatch(
 $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11::jsonb,$12,$13)`, old.Envelope.DispatchId, lossMessage, newAdmission,
		newAttempt, newDispatch, newMessage, f.principal.WorkerID, "replace:"+newDispatch, token, 60, string(encoded), commitID, eventID).
		Scan(&generation, &dispatch); err != nil {
		t.Fatal(err)
	}
	if generation != 2 || dispatch != newDispatch {
		t.Fatalf("replacement generation=%d dispatch=%s", generation, dispatch)
	}
	var oldState, newState, runState, outcome string
	if err = f.pool.QueryRow(ctx, `SELECT old.state,new.state,r.state,d.outcome
 FROM crawler.run_attempts old JOIN crawler.run_attempts new ON new.attempt_id=$2
 JOIN crawler.runs r ON r.run_id=old.run_id JOIN crawler.dispatch_resolutions d ON d.dispatch_id=old.dispatch_id
 WHERE old.attempt_id=$1`, old.Envelope.AttemptId, newAttempt).Scan(&oldState, &newState, &runState, &outcome); err != nil {
		t.Fatal(err)
	}
	if oldState != "LOST" || newState != "LEASED" || runState != "LEASED" || outcome != "superseded" {
		t.Fatalf("old=%s new=%s run=%s outcome=%s", oldState, newState, runState, outcome)
	}
}

func expiredAssignment(t *testing.T, f *fixture, project string) *v2.MasterTaskMessage {
	t.Helper()
	run, _ := uuid()
	attempt, _ := uuid()
	dispatch, _ := uuid()
	message, _ := uuid()
	token := "synthetic-expired-replacement-token"
	raw, err := os.ReadFile("../../../schemas/fixtures/task.valid.json")
	if err != nil {
		t.Fatal(err)
	}
	var body map[string]any
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatal(err)
	}
	body["schema"] = "crawler.task.v2"
	body["run_id"] = run
	body["attempt_id"] = attempt
	body["dispatch_id"] = dispatch
	body["message_id"] = dispatch
	body["worker_id"] = f.principal.WorkerID
	body["fencing_generation"] = 1
	body["lease_token"] = token
	if selector, ok := body["worker_selector"].(map[string]any); ok {
		selector["worker_id"] = f.principal.WorkerID
	}
	tx, err := f.pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	admitForTest(t, tx, run, project, attempt, dispatch, message, f.principal.WorkerID, token, 1, body)
	if err := tx.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1200 * time.Millisecond)
	generation := uint64(1)
	envelope := &v2.TaskEnvelope{ProtocolVersion: "crawler.agent.v2", MessageId: message, RunId: run,
		AttemptId: attempt, DispatchId: dispatch, WorkerId: f.principal.WorkerID, LeaseToken: token,
		FencingGeneration: &generation, CreatedAt: timestamppb.Now()}
	encoded, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	return &v2.MasterTaskMessage{Envelope: envelope, Body: &v2.MasterTaskMessage_TaskOffer{TaskOffer: &v2.TaskOffer{TaskJson: encoded}}}
}

func supersedeAssignment(t *testing.T, f *fixture, old *v2.MasterTaskMessage) (*v2.MasterTaskMessage, string, string) {
	t.Helper()
	ctx := context.Background()
	attempt, _ := uuid()
	dispatch, _ := uuid()
	message, _ := uuid()
	terminal, _ := uuid()
	token := "synthetic-recovery-replacement-token"
	generation := old.Envelope.GetFencingGeneration() + 1
	var projectVersion string
	if err := f.pool.QueryRow(ctx, `SELECT project_version_id FROM crawler.runs WHERE run_id=$1`, old.Envelope.RunId).Scan(&projectVersion); err != nil {
		t.Fatal("replacement project version lookup failed")
	}
	var body map[string]any
	if json.Unmarshal(old.GetTaskOffer().TaskJson, &body) != nil {
		t.Fatal("replacement fixture JSON failed")
	}
	body["attempt_id"] = attempt
	body["dispatch_id"] = dispatch
	body["message_id"] = dispatch
	tx, err := f.pool.Begin(ctx)
	if err != nil {
		t.Fatal("replacement transaction failed")
	}
	defer rollback(tx)
	if _, err = tx.Exec(ctx, `UPDATE crawler.run_attempts SET state='LOST',finished_at=clock_timestamp(),
 terminal_message_id=$1,failure_kind='WORKER_LOST' WHERE attempt_id=$2`, terminal, old.Envelope.AttemptId); err != nil {
		t.Fatalf("replacement terminal fixture failed: %v", err)
	}
	actualGeneration, stored := admitForTest(t, tx, old.Envelope.RunId, projectVersion, attempt,
		dispatch, message, f.principal.WorkerID, token, 600, body)
	if actualGeneration != int64(generation) {
		t.Fatalf("replacement generation=%d expected=%d", actualGeneration, generation)
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal("replacement fixture commit failed")
	}
	envelope := proto.Clone(old.Envelope).(*v2.TaskEnvelope)
	envelope.MessageId, envelope.AttemptId, envelope.DispatchId = message, attempt, dispatch
	envelope.LeaseToken = token
	envelope.FencingGeneration = proto.Uint64(generation)
	offer := &v2.MasterTaskMessage{Envelope: envelope,
		Body: &v2.MasterTaskMessage_TaskOffer{TaskOffer: &v2.TaskOffer{TaskJson: []byte(stored)}}}
	return offer, payloadHash(t, f, old.Envelope.DispatchId), payloadHash(t, f, dispatch)
}

func payloadHash(t *testing.T, f *fixture, dispatch string) string {
	t.Helper()
	var hash string
	if err := f.pool.QueryRow(context.Background(), `SELECT encode(sha256(convert_to(task_payload::text,'UTF8')),'hex')
 FROM crawler.outbox_messages WHERE dispatch_id=$1`, dispatch).Scan(&hash); err != nil {
		t.Fatalf("payload hash lookup failed: %v", err)
	}
	return hash
}

func admissionID(t *testing.T, f *fixture, dispatch string) string {
	t.Helper()
	var id string
	if err := f.pool.QueryRow(context.Background(), `SELECT admission_id::text
 FROM crawler.dispatch_admissions WHERE dispatch_id=$1`, dispatch).Scan(&id); err != nil {
		t.Fatalf("admission lookup failed: %v", err)
	}
	return id
}

func attemptCount(t *testing.T, f *fixture, run string) int {
	t.Helper()
	var count int
	if err := f.pool.QueryRow(context.Background(), `SELECT count(*) FROM crawler.run_attempts WHERE run_id=$1`, run).Scan(&count); err != nil {
		t.Fatalf("attempt count failed: %v", err)
	}
	return count
}

func lifecycleDelivery(entry string) redisstream.Delivery {
	return redisstream.Delivery{StreamEntryID: entry, AdmissionID: lifecycleAdmission, DispatchID: lifecycleDispatch, RunID: lifecycleRun,
		AttemptID: lifecycleAttempt, WorkerID: "worker-01", FencingGeneration: 1, PayloadSHA256: lifecycleDigest}
}

type discardingRecoverySource struct {
	*pendingRecoverySource
	discardErr error
	discarded  []string
}

func (s *discardingRecoverySource) DiscardStale(_ context.Context, worker, entryID string) error {
	if s.discardErr != nil {
		return s.discardErr
	}
	s.discarded = append(s.discarded, worker+":"+entryID)
	return nil
}

func TestRecoveryDiscardsOrphanedAndExpiredTerminalDeliveriesWhileRetainingActive(t *testing.T) {
	orphan := lifecycleDelivery("10-0")
	orphan.DispatchID = "00000000-0000-4000-8000-000000000099"
	active := lifecycleDelivery("10-1")

	src := &discardingRecoverySource{
		pendingRecoverySource: &pendingRecoverySource{
			lifecycleSource: &lifecycleSource{},
			next:            "0-0",
			deliveries:      []redisstream.Delivery{orphan, active},
		},
	}
	backend := lifecycleBackend(src.lifecycleSource)
	backend.source = src
	backend.authorizeRecovery = func(_ context.Context, _ identity.Principal, d redisstream.Delivery) (bool, error) {
		if d.StreamEntryID == orphan.StreamEntryID {
			return true, nil
		}
		return false, nil
	}

	next, count, err := backend.RecoverPendingDeliveries(context.Background(), identity.Principal{WorkerID: "worker-01"}, "0-0")
	if err != nil || next != "0-0" || count != 1 {
		t.Fatalf("next=%s count=%d err=%v", next, count, err)
	}
	if len(src.discarded) != 1 || src.discarded[0] != "worker-01:10-0" {
		t.Fatalf("expected orphan discarded, got %+v", src.discarded)
	}
	if len(backend.PendingDeliveries(orphan.DispatchID)) != 0 {
		t.Fatalf("orphan handle should not be retained: %+v", backend.PendingDeliveries(orphan.DispatchID))
	}
	if got := backend.PendingDeliveries(active.DispatchID); len(got) != 1 || got[0] != active {
		t.Fatalf("active handle missing: %+v", got)
	}

	// Transport failure during DiscardStale must fail closed.
	src.discardErr = errors.New("REDIS_XACK_FAILED")
	_, _, err = backend.RecoverPendingDeliveries(context.Background(), identity.Principal{WorkerID: "worker-01"}, "0-0")
	if err == nil || err.Error() != "REDIS_XACK_FAILED" {
		t.Fatalf("expected discard failure to propagate, got %v", err)
	}

	// Source without StaleDeliveryDiscarder must fail closed rather than silently dropping.
	noDiscarder := &pendingRecoverySource{
		lifecycleSource: &lifecycleSource{},
		next:            "0-0",
		deliveries:      []redisstream.Delivery{orphan},
	}
	backend.source = noDiscarder
	_, _, err = backend.RecoverPendingDeliveries(context.Background(), identity.Principal{WorkerID: "worker-01"}, "0-0")
	expectCode(t, err, "PG_DISPATCH_NOT_ADMITTED")
}

func TestClassifyRecoveredAuthorizationDistinguishesDiscardVsRetainVsFailClosed(t *testing.T) {
	delivery := lifecycleDelivery("11-0")
	baseAuth := authorization{
		admission:     delivery.AdmissionID,
		run:           delivery.RunID,
		attempt:       delivery.AttemptID,
		worker:        delivery.WorkerID,
		generation:    delivery.FencingGeneration,
		payloadHash:   delivery.PayloadSHA256,
		activeAttempt: delivery.AttemptID,
		runGeneration: delivery.FencingGeneration,
		runState:      "RUNNING",
		attemptState:  "RUNNING",
		live:          true,
		unresolved:    true,
	}

	// 1. Live active attempt -> retain (discard=false, err=nil)
	if discard, err := classifyRecoveredAuthorization(baseAuth, delivery, false); discard || err != nil {
		t.Fatalf("active attempt: discard=%v err=%v", discard, err)
	}

	// 2. Expired + unresolved + terminal (e.g. CANCELLED/FAILED/LOST) -> discard=true, err=nil
	for _, st := range []string{"CANCELLED", "FAILED", "LOST", "TIMED_OUT", "SUCCEEDED"} {
		dead := baseAuth
		dead.live = false
		dead.unresolved = true
		dead.runState = st
		dead.attemptState = st
		if discard, err := classifyRecoveredAuthorization(dead, delivery, false); !discard || err != nil {
			t.Fatalf("expired unresolved terminal %s: discard=%v err=%v", st, discard, err)
		}
	}

	// 3. Committed resolved (S4 post-commit XACK loss) -> retain for AckResolvedDelivery (discard=false, err=nil)
	resolved := baseAuth
	resolved.live = false
	resolved.unresolved = false
	resolved.runState = "SUCCEEDED"
	resolved.attemptState = "SUCCEEDED"
	if discard, err := classifyRecoveredAuthorization(resolved, delivery, false); discard || err != nil {
		t.Fatalf("committed resolved must be retained: discard=%v err=%v", discard, err)
	}

	// 4. Stale superseded generation without resolution -> fail closed (PG_DELIVERY_BINDING_STALE)
	stale := baseAuth
	stale.runGeneration = delivery.FencingGeneration + 1
	if discard, err := classifyRecoveredAuthorization(stale, delivery, false); discard || err == nil || err.Error() != "PG_DELIVERY_BINDING_STALE" {
		t.Fatalf("stale unresolved generation: discard=%v err=%v", discard, err)
	}

	// 5. Committed superseded generation -> retain for explicit AckResolvedDelivery
	if discard, err := classifyRecoveredAuthorization(stale, delivery, true); discard || err != nil {
		t.Fatalf("committed superseded generation: discard=%v err=%v", discard, err)
	}

	// 6. Binding digest mismatch -> fail closed (PG_DELIVERY_BINDING_INVALID)
	tampered := baseAuth
	tampered.payloadHash = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	if discard, err := classifyRecoveredAuthorization(tampered, delivery, false); discard || err == nil || err.Error() != "PG_DELIVERY_BINDING_INVALID" {
		t.Fatalf("tampered digest: discard=%v err=%v", discard, err)
	}
}
