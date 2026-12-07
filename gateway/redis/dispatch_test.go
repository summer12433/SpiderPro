package redisstream

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"reflect"
	"testing"
	"time"
)

const (
	uuid1 = "00000000-0000-4000-8000-000000000001"
	uuid2 = "00000000-0000-4000-8000-000000000002"
	uuid3 = "00000000-0000-4000-8000-000000000003"
	uuid4 = "00000000-0000-4000-8000-000000000004"
	uuid5 = "00000000-0000-4000-8000-000000000005"
	uuid6 = "00000000-0000-4000-8000-000000000006"
)

type fakeStore struct {
	messages []RelayMessage
	marked   []string
	released []string
	markErr  error
}

func (f *fakeStore) Claim(context.Context, int, time.Duration) ([]RelayMessage, error) {
	return append([]RelayMessage(nil), f.messages...), nil
}
func (f *fakeStore) MarkPublished(_ context.Context, dispatch, claim string) (bool, error) {
	if f.markErr != nil {
		return false, f.markErr
	}
	f.marked = append(f.marked, dispatch+":"+claim)
	return true, nil
}
func (f *fakeStore) ReleaseClaim(_ context.Context, dispatch, claim string) (bool, error) {
	f.released = append(f.released, dispatch+":"+claim)
	return true, nil
}

type fakeStream struct {
	added        []map[string]string
	addedStreams []string
	addErr       error
	addErrAt     int // 1-based call index to fail XAdd (0 = use addErr on every call)
	addCalls     int
	entries      []StreamEntry
	pending      []StreamEntry
	acked        []string
	deleted      []string
	readCounts   []int
	groupCalls   int
	ackErr       error
	ackZero      bool
	delErr       error
	delZero      bool
	nextPending  string
}

func (f *fakeStream) XGroupCreate(context.Context, string, string, string, bool) error {
	f.groupCalls++
	return nil
}
func (f *fakeStream) XAdd(_ context.Context, stream string, values map[string]string) (string, error) {
	f.addCalls++
	if f.addErr != nil && (f.addErrAt == 0 || f.addCalls == f.addErrAt) {
		return "", f.addErr
	}
	f.added = append(f.added, values)
	f.addedStreams = append(f.addedStreams, stream)
	return "1700000000000-0", nil
}
func (f *fakeStream) XReadGroup(_ context.Context, _ string, _ string, _ string, count int, _ time.Duration) ([]StreamEntry, error) {
	f.readCounts = append(f.readCounts, count)
	return f.entries, nil
}
func (f *fakeStream) XAutoClaim(context.Context, string, string, string, time.Duration, string, int) (string, []StreamEntry, error) {
	return f.nextPending, f.pending, nil
}
func (f *fakeStream) XAck(_ context.Context, _ string, _ string, ids ...string) (int64, error) {
	if f.ackErr != nil {
		return 0, f.ackErr
	}
	if f.ackZero {
		return 0, nil
	}
	f.acked = append(f.acked, ids...)
	return int64(len(ids)), nil
}
func (f *fakeStream) XDel(_ context.Context, _ string, ids ...string) (int64, error) {
	if f.delErr != nil {
		return 0, f.delErr
	}
	if f.delZero {
		return 0, nil
	}
	f.deleted = append(f.deleted, ids...)
	return int64(len(ids)), nil
}

type fakeResolution struct{ resolved bool }

func (f fakeResolution) IsResolved(context.Context, Delivery) (bool, error) { return f.resolved, nil }

type captureResolution struct {
	got      Delivery
	resolved bool
}

func (f *captureResolution) IsResolved(_ context.Context, delivery Delivery) (bool, error) {
	f.got = delivery
	return f.resolved, nil
}

func relayMessage(payload string) RelayMessage {
	sum := sha256.Sum256([]byte(payload))
	return RelayMessage{ClaimID: uuid1, AdmissionID: uuid6, DispatchID: uuid2, MessageID: uuid3, RunID: uuid4, AttemptID: uuid5,
		WorkerID: "worker-01", FencingGeneration: 1, PayloadSHA256: hex.EncodeToString(sum[:]), PublicationAttempts: 1, Payload: []byte(payload)}
}

func TestPublisherCommitsClaimBeforeMarkAndPublishesStableFields(t *testing.T) {
	store := &fakeStore{messages: []RelayMessage{relayMessage(`{"schema":"crawler.task.v2"}`)}}
	stream := &fakeStream{}
	publisher, err := NewPublisher(store, stream, DefaultStream, 8, 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	report, err := publisher.Publish(context.Background())
	if err != nil || report.Claimed != 1 || report.Published != 1 || len(store.marked) != 1 || len(stream.added) != 1 {
		t.Fatalf("publish report=%+v err=%v marked=%v added=%v", report, err, store.marked, stream.added)
	}
	for _, key := range []string{FieldAdmissionID, FieldDispatchID, FieldMessageID, FieldRunID, FieldAttemptID, FieldWorkerID, FieldFencingGeneration, FieldPayloadSHA256, FieldTaskPayload} {
		if stream.added[0][key] == "" {
			t.Fatalf("missing stable field %q", key)
		}
	}
	if stream.added[0][FieldDispatchID] != uuid2 {
		t.Fatal("dispatch identity changed")
	}
	if stream.addedStreams[0] != DefaultStream+":worker-01" {
		t.Fatalf("publisher used shared stream: %q", stream.addedStreams[0])
	}
}

func TestPublisherReleasesClaimWhenXAddFailsAndNeverMarksPublished(t *testing.T) {
	store := &fakeStore{messages: []RelayMessage{relayMessage(`{"schema":"crawler.task.v2"}`)}}
	stream := &fakeStream{addErr: errors.New("transport failed")}
	publisher, _ := NewPublisher(store, stream, DefaultStream, 1, 30*time.Second)
	report, err := publisher.Publish(context.Background())
	if err == nil || report.Released != 1 || len(store.marked) != 0 || len(store.released) != 1 {
		t.Fatalf("report=%+v err=%v marked=%v released=%v", report, err, store.marked, store.released)
	}
}

func TestPublisherRejectsDigestMismatchBeforeRedis(t *testing.T) {
	message := relayMessage(`{"schema":"crawler.task.v2"}`)
	message.PayloadSHA256 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	store := &fakeStore{messages: []RelayMessage{message}}
	stream := &fakeStream{}
	publisher, _ := NewPublisher(store, stream, DefaultStream, 1, 30*time.Second)
	_, err := publisher.Publish(context.Background())
	if err == nil || len(stream.added) != 0 || len(store.released) != 1 {
		t.Fatalf("err=%v added=%v released=%v", err, stream.added, store.released)
	}
}

func TestSourceNextDoesNotAckAndPendingRecoveryRetainsEntryID(t *testing.T) {
	stream := &fakeStream{entries: []StreamEntry{entry("1700000000000-1", "worker-01", uuid2)},
		pending: []StreamEntry{entry("1700000000000-2", "worker-01", uuid3)}, nextPending: "1700000000000-3"}
	source, err := NewSource(stream, DefaultStream, DefaultGroup, "gateway-01", 8, time.Second, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	delivery, err := source.NextDelivery(context.Background(), "worker-01")
	if err != nil || delivery.DispatchID != uuid2 || delivery.StreamEntryID != "1700000000000-1" || len(stream.acked) != 0 {
		t.Fatalf("delivery=%+v err=%v acked=%v", delivery, err, stream.acked)
	}
	if !reflect.DeepEqual(stream.readCounts, []int{1}) {
		t.Fatalf("source did not use configured count: %v", stream.readCounts)
	}
	next, recovered, err := source.RecoverPending(context.Background(), "worker-01", PendingStart)
	if err != nil || next != "1700000000000-3" || len(recovered) != 1 || recovered[0].StreamEntryID != "1700000000000-2" {
		t.Fatalf("next=%s recovered=%+v err=%v", next, recovered, err)
	}
	if stream.groupCalls != 0 {
		t.Fatal("group was created unexpectedly")
	}
}

func TestPendingRecoverySkipsInvalidForeignAndDuplicateEntries(t *testing.T) {
	valid := entry("1700000000000-4", "worker-01", uuid2)
	stream := &fakeStream{
		pending: []StreamEntry{
			entry("1700000000000-1", "worker-01", "not-a-uuid"),
			entry("1700000000000-2", "worker-02", uuid3),
			valid,
			valid,
		},
		nextPending: "1700000000000-5",
	}
	source, err := NewSource(stream, DefaultStream, DefaultGroup, "gateway-01", 8, 0, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	next, recovered, err := source.RecoverPending(context.Background(), "worker-01", PendingStart)
	if err != nil || next != "1700000000000-5" || len(recovered) != 1 || recovered[0] != validDelivery(valid) {
		t.Fatalf("next=%s recovered=%+v err=%v", next, recovered, err)
	}
}

func TestSourceOnlyAcksAfterDurableResolution(t *testing.T) {
	stream := &fakeStream{}
	source, _ := NewSource(stream, DefaultStream, DefaultGroup, "gateway-01", 1, 0, 0)
	delivery := Delivery{StreamEntryID: "1700000000000-1", AdmissionID: uuid6, DispatchID: uuid2, RunID: uuid4, AttemptID: uuid5,
		WorkerID: "worker-01", FencingGeneration: 1, PayloadSHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}
	if acked, err := source.AckResolved(context.Background(), delivery, fakeResolution{}); err == nil || acked || len(stream.acked) != 0 {
		t.Fatalf("unresolved acked=%v err=%v", acked, err)
	}
	acked, err := source.AckResolved(context.Background(), delivery, fakeResolution{resolved: true})
	if err != nil || !acked || !reflect.DeepEqual(stream.acked, []string{"1700000000000-1"}) {
		t.Fatalf("acked=%v err=%v stream=%v", acked, err, stream.acked)
	}
}

func TestSourceDoesNotReportXAckZeroAsSuccess(t *testing.T) {
	stream := &fakeStream{ackZero: true}
	source, _ := NewSource(stream, DefaultStream, DefaultGroup, "gateway-01", 1, 0, 0)
	delivery := Delivery{StreamEntryID: "1700000000000-1", AdmissionID: uuid6, DispatchID: uuid2, RunID: uuid4, AttemptID: uuid5,
		WorkerID: "worker-01", FencingGeneration: 1, PayloadSHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}
	acked, err := source.AckResolved(context.Background(), delivery, fakeResolution{resolved: true})
	if err != nil || acked || len(stream.acked) != 0 {
		t.Fatalf("zero XACK acked=%v err=%v stream=%v", acked, err, stream.acked)
	}
}

func TestAckResolutionChecksCompleteDeliveryBinding(t *testing.T) {
	stream := &fakeStream{}
	source, _ := NewSource(stream, DefaultStream, DefaultGroup, "gateway-01", 1, 0, 0)
	delivery := Delivery{StreamEntryID: "1700000000000-1", AdmissionID: uuid6, DispatchID: uuid2, RunID: uuid4, AttemptID: uuid5,
		WorkerID: "worker-01", FencingGeneration: 7, PayloadSHA256: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}
	checker := &captureResolution{resolved: true}
	acked, err := source.AckResolved(context.Background(), delivery, checker)
	if err != nil || !acked || checker.got != delivery {
		t.Fatalf("acked=%v err=%v got=%+v want=%+v", acked, err, checker.got, delivery)
	}
	if acked, err := source.AckResolvedForWorker(context.Background(), "worker-02", delivery, checker); err == nil || acked {
		t.Fatalf("cross-worker ack accepted=%v err=%v", acked, err)
	}
}

func TestAckResolutionRequiresAdmissionIdentity(t *testing.T) {
	stream := &fakeStream{}
	source, _ := NewSource(stream, DefaultStream, DefaultGroup, "gateway-01", 1, 0, 0)
	delivery := Delivery{StreamEntryID: "1700000000000-1", DispatchID: uuid2, RunID: uuid4, AttemptID: uuid5,
		WorkerID: "worker-01", FencingGeneration: 1, PayloadSHA256: "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"}
	checker := &captureResolution{resolved: true}
	if acked, err := source.AckResolved(context.Background(), delivery, checker); err == nil || acked || len(stream.acked) != 0 {
		t.Fatalf("missing admission acked=%v err=%v stream=%v", acked, err, stream.acked)
	}
	delivery.AdmissionID = uuid6
	if acked, err := source.AckResolved(context.Background(), delivery, checker); err != nil || !acked || checker.got != delivery {
		t.Fatalf("valid admission acked=%v err=%v got=%+v", acked, err, checker.got)
	}
}

func TestSourceRejectsWrongWorkerAndEmptyReadIsEOF(t *testing.T) {
	stream := &fakeStream{entries: []StreamEntry{entry("1700000000000-1", "other", uuid2)}}
	source, _ := NewSource(stream, DefaultStream, DefaultGroup, "gateway-01", 1, 0, 0)
	if _, err := source.Next(context.Background(), "worker-01"); err == nil {
		t.Fatal("worker mismatch accepted")
	}
	stream.entries = nil
	if _, err := source.Next(context.Background(), "worker-01"); !errors.Is(err, ErrEmptyRead) || errors.Is(err, io.EOF) {
		t.Fatalf("empty read err=%v", err)
	}
}

func validDelivery(e StreamEntry) Delivery {
	return Delivery{StreamEntryID: e.ID, AdmissionID: e.Values[FieldAdmissionID],
		DispatchID: e.Values[FieldDispatchID], RunID: e.Values[FieldRunID],
		AttemptID: e.Values[FieldAttemptID], WorkerID: e.Values[FieldWorkerID], FencingGeneration: 1,
		PayloadSHA256: e.Values[FieldPayloadSHA256]}
}

func TestSourceDiscardStale(t *testing.T) {
	stream := &fakeStream{}
	source, err := NewSource(stream, "crawler:dispatch:v1", "crawler-gateway-v1", "master-207", 8, time.Second, 30*time.Second)
	if err != nil {
		t.Fatalf("source: %v", err)
	}
	if err := source.DiscardStale(context.Background(), "worker-01", "1700000000000-1"); err != nil {
		t.Fatalf("discard: %v", err)
	}
	if !reflect.DeepEqual(stream.acked, []string{"1700000000000-1"}) {
		t.Fatalf("acked=%v", stream.acked)
	}
	for _, bad := range [][2]string{{"bad worker", "1-1"}, {"worker-01", ""}, {"", "1-1"}} {
		if err := source.DiscardStale(context.Background(), bad[0], bad[1]); err == nil {
			t.Fatalf("accepted invalid discard %q/%q", bad[0], bad[1])
		}
	}
}

func TestPublisherContinuesAfterInvalidItemAndReleasesRemainingOnAbort(t *testing.T) {
	t.Run("per_item_stream_values_error_skips_and_publishes_valid_rest", func(t *testing.T) {
		bad := relayMessage(`{"schema":"crawler.task.v2","id":"bad"}`)
		bad.DispatchID = uuid1
		bad.ClaimID = uuid1
		bad.PayloadSHA256 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

		good1 := relayMessage(`{"schema":"crawler.task.v2","id":"good1"}`)
		good1.DispatchID = uuid2
		good1.ClaimID = uuid2

		good2 := relayMessage(`{"schema":"crawler.task.v2","id":"good2"}`)
		good2.DispatchID = uuid3
		good2.ClaimID = uuid3

		store := &fakeStore{messages: []RelayMessage{bad, good1, good2}}
		stream := &fakeStream{}
		pub, err := NewPublisher(store, stream, DefaultStream, 8, 30*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		report, pubErr := pub.Publish(context.Background())
		if pubErr == nil {
			t.Fatal("expected first per-item validation error to be surfaced")
		}
		if report.Claimed != 3 || report.Published != 2 || report.Released != 1 {
			t.Fatalf("report=%+v want Claimed=3 Published=2 Released=1", report)
		}
		if !reflect.DeepEqual(store.released, []string{uuid1 + ":" + uuid1}) {
			t.Fatalf("released=%v want only bad item", store.released)
		}
		if !reflect.DeepEqual(store.marked, []string{uuid2 + ":" + uuid2, uuid3 + ":" + uuid3}) {
			t.Fatalf("marked=%v want both valid items", store.marked)
		}
	})

	t.Run("xadd_abort_releases_failing_and_all_remaining_claims", func(t *testing.T) {
		m1 := relayMessage(`{"schema":"crawler.task.v2","id":"m1"}`)
		m1.DispatchID, m1.ClaimID = uuid1, uuid1
		m2 := relayMessage(`{"schema":"crawler.task.v2","id":"m2"}`)
		m2.DispatchID, m2.ClaimID = uuid2, uuid2
		m3 := relayMessage(`{"schema":"crawler.task.v2","id":"m3"}`)
		m3.DispatchID, m3.ClaimID = uuid3, uuid3

		store := &fakeStore{messages: []RelayMessage{m1, m2, m3}}
		stream := &fakeStream{addErr: errors.New("redis down"), addErrAt: 2}
		pub, _ := NewPublisher(store, stream, DefaultStream, 8, 30*time.Second)
		report, err := pub.Publish(context.Background())
		if err == nil {
			t.Fatal("expected XAdd failure")
		}
		if report.Claimed != 3 || report.Published != 1 || report.Released != 2 {
			t.Fatalf("report=%+v want Claimed=3 Published=1 Released=2", report)
		}
		if !reflect.DeepEqual(store.released, []string{uuid2 + ":" + uuid2, uuid3 + ":" + uuid3}) {
			t.Fatalf("unprocessed remaining claims not released: %v", store.released)
		}
	})

	t.Run("mark_published_abort_releases_unprocessed_remaining_claims_only", func(t *testing.T) {
		m1 := relayMessage(`{"schema":"crawler.task.v2","id":"m1"}`)
		m1.DispatchID, m1.ClaimID = uuid1, uuid1
		m2 := relayMessage(`{"schema":"crawler.task.v2","id":"m2"}`)
		m2.DispatchID, m2.ClaimID = uuid2, uuid2
		m3 := relayMessage(`{"schema":"crawler.task.v2","id":"m3"}`)
		m3.DispatchID, m3.ClaimID = uuid3, uuid3

		store := &fakeStore{messages: []RelayMessage{m1, m2, m3}, markErr: errors.New("pg down")}
		stream := &fakeStream{}
		pub, _ := NewPublisher(store, stream, DefaultStream, 8, 30*time.Second)
		report, err := pub.Publish(context.Background())
		if err == nil {
			t.Fatal("expected MarkPublished failure")
		}
		if report.Claimed != 3 || report.Published != 0 || report.Released != 2 {
			t.Fatalf("report=%+v want Claimed=3 Published=0 Released=2", report)
		}
		if !reflect.DeepEqual(store.released, []string{uuid2 + ":" + uuid2, uuid3 + ":" + uuid3}) {
			t.Fatalf("remaining unprocessed claims not released (item 0 must stay at-least-once): %v", store.released)
		}
	})
}

func TestSourceAckResolvedAndDiscardStaleCallBestEffortXDel(t *testing.T) {
	delivery := Delivery{
		StreamEntryID: "1700000000000-1", AdmissionID: uuid6, DispatchID: uuid2,
		RunID: uuid4, AttemptID: uuid5, WorkerID: "worker-01",
		FencingGeneration: 1, PayloadSHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
	}

	t.Run("ack_resolved_calls_xdel_and_ignores_xdel_errors", func(t *testing.T) {
		stream := &fakeStream{}
		source, _ := NewSource(stream, DefaultStream, DefaultGroup, "gateway-01", 1, 0, 0)
		acked, err := source.AckResolved(context.Background(), delivery, fakeResolution{resolved: true})
		if err != nil || !acked {
			t.Fatalf("acked=%v err=%v", acked, err)
		}
		if !reflect.DeepEqual(stream.deleted, []string{"1700000000000-1"}) {
			t.Fatalf("expected XDel after XAck, deleted=%v", stream.deleted)
		}

		// XDel error or zero return must never undo a committed XAck.
		for _, tc := range []struct {
			name    string
			delErr  error
			delZero bool
		}{
			{"xdel_err", errors.New("xdel transient"), false},
			{"xdel_zero", nil, true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				s2 := &fakeStream{delErr: tc.delErr, delZero: tc.delZero}
				src2, _ := NewSource(s2, DefaultStream, DefaultGroup, "gateway-01", 1, 0, 0)
				ok, e := src2.AckResolved(context.Background(), delivery, fakeResolution{resolved: true})
				if e != nil || !ok {
					t.Fatalf("best-effort XDel broke AckResolved: ok=%v err=%v", ok, e)
				}
			})
		}
	})

	t.Run("discard_stale_calls_xdel_and_ignores_xdel_errors", func(t *testing.T) {
		stream := &fakeStream{}
		source, _ := NewSource(stream, DefaultStream, DefaultGroup, "gateway-01", 1, 0, 0)
		if err := source.DiscardStale(context.Background(), "worker-01", "1700000000000-9"); err != nil {
			t.Fatalf("discard err=%v", err)
		}
		if !reflect.DeepEqual(stream.deleted, []string{"1700000000000-9"}) {
			t.Fatalf("expected XDel after DiscardStale XAck, deleted=%v", stream.deleted)
		}

		streamErr := &fakeStream{delErr: errors.New("xdel failed")}
		srcErr, _ := NewSource(streamErr, DefaultStream, DefaultGroup, "gateway-01", 1, 0, 0)
		if err := srcErr.DiscardStale(context.Background(), "worker-01", "1700000000000-10"); err != nil {
			t.Fatalf("best-effort XDel broke DiscardStale: %v", err)
		}
	})
}
