package redisstream

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"
)

// routedStream is an in-memory consumer-group projection. It filters by the
// worker_id field before an entry is delivered, so one worker's read cannot
// place another worker's message into its PEL. Empty reads stay retryable.
type routedStream struct {
	mu        sync.Mutex
	pending   []StreamEntry
	cursors   map[string]int
	reads     map[string]int
	delivered map[string][]string
}

func newRoutedStream(entries ...StreamEntry) *routedStream {
	return &routedStream{pending: entries, cursors: map[string]int{}, reads: map[string]int{}, delivered: map[string][]string{}}
}

func (r *routedStream) XGroupCreate(context.Context, string, string, string, bool) error { return nil }
func (r *routedStream) XAdd(context.Context, string, map[string]string) (string, error) {
	return "", errors.New("not used")
}
func (r *routedStream) XAutoClaim(context.Context, string, string, string, time.Duration, string, int) (string, []StreamEntry, error) {
	return PendingStart, nil, nil
}
func (r *routedStream) XAck(context.Context, string, string, ...string) (int64, error) { return 0, nil }
func (r *routedStream) XDel(context.Context, string, ...string) (int64, error)          { return 0, nil }

func (r *routedStream) XReadGroup(_ context.Context, group, consumer, stream string, count int, _ time.Duration) ([]StreamEntry, error) {
	if group == "" || consumer == "" || stream == "" || count < 1 {
		return nil, fail("REDIS_XREAD_ARGUMENT_INVALID")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reads[consumer]++
	prefix := "gateway-01:"
	if len(consumer) <= len(prefix) || consumer[:len(prefix)] != prefix {
		return nil, fail("REDIS_XREAD_ARGUMENT_INVALID")
	}
	worker := consumer[len(prefix):]
	if stream != workerStream(DefaultStream, worker) {
		return nil, fail("REDIS_XREAD_UNROUTED_STREAM")
	}
	var matched []StreamEntry
	index := r.cursors[consumer]
	for index < len(r.pending) && len(matched) < count {
		entry := r.pending[index]
		index++
		if entry.Values[FieldWorkerID] != worker {
			continue
		}
		matched = append(matched, entry)
		r.delivered[consumer] = append(r.delivered[consumer], entry.ID)
		r.cursors[consumer] = index
		break
	}
	if len(matched) == 0 {
		r.cursors[consumer] = len(r.pending)
	}
	return matched, nil
}

func (r *routedStream) append(entry StreamEntry) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.pending = append(r.pending, entry)
}

func entry(id, worker, dispatch string) StreamEntry {
	return StreamEntry{ID: id, Values: map[string]string{
		FieldAdmissionID: uuid6, FieldDispatchID: dispatch, FieldRunID: uuid4, FieldAttemptID: uuid5,
		FieldWorkerID: worker, FieldFencingGeneration: "1",
		FieldPayloadSHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
	}}
}

func TestMultiWorkerRoutingDoesNotCrossDeliver(t *testing.T) {
	stream := newRoutedStream(
		entry("1-0", "worker-02", uuid3),
		entry("1-1", "worker-01", uuid2),
		entry("1-2", "worker-02", uuid4),
	)
	one, err := NewSource(stream, DefaultStream, DefaultGroup, "gateway-01", 8, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	two, err := NewSource(stream, DefaultStream, DefaultGroup, "gateway-01", 8, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	gotOne, err := one.Next(context.Background(), "worker-01")
	if err != nil || gotOne != uuid2 {
		t.Fatalf("worker-01 got %s err=%v", gotOne, err)
	}
	gotTwo, err := two.Next(context.Background(), "worker-02")
	if err != nil || gotTwo != uuid3 {
		t.Fatalf("worker-02 first got %s err=%v", gotTwo, err)
	}
	again, err := two.Next(context.Background(), "worker-02")
	if err != nil || again != uuid4 {
		t.Fatalf("worker-02 second got %s err=%v", again, err)
	}
	if _, err = one.Next(context.Background(), "worker-01"); !errors.Is(err, ErrEmptyRead) || errors.Is(err, io.EOF) {
		t.Fatalf("worker-01 idle err=%v", err)
	}
	if len(stream.delivered["gateway-01:worker-01"]) != 1 || stream.delivered["gateway-01:worker-01"][0] != "1-1" {
		t.Fatalf("worker-01 PEL=%v", stream.delivered["gateway-01:worker-01"])
	}
}

func TestEmptyReadRetriesWhenLaterEntryArrives(t *testing.T) {
	stream := newRoutedStream()
	source, err := NewSource(stream, DefaultStream, DefaultGroup, "gateway-01", 1, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = source.Next(context.Background(), "worker-01"); !errors.Is(err, ErrEmptyRead) {
		t.Fatalf("first idle err=%v", err)
	}
	stream.append(entry("2-0", "worker-02", uuid3))
	if _, err = source.Next(context.Background(), "worker-01"); !errors.Is(err, ErrEmptyRead) {
		t.Fatalf("foreign-only idle err=%v", err)
	}
	stream.append(entry("2-1", "worker-01", uuid2))
	got, err := source.Next(context.Background(), "worker-01")
	if err != nil || got != uuid2 {
		t.Fatalf("retry got %s err=%v", got, err)
	}
	if stream.reads["gateway-01:worker-01"] != 3 {
		t.Fatalf("reads=%d", stream.reads["gateway-01:worker-01"])
	}
}
