package control

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	agentv2 "crawler-platform/contracts/gen/agent/v2"
)

func TestFileStoreMarkConfirmedFiltersFinalReceiptsAndPersists(t *testing.T) {
	s, path := openTestStore(t)
	ctx := context.Background()
	a := testAssignment()

	id1 := "11111111-1111-4111-8111-111111111111"
	id2 := "22222222-2222-4222-8222-222222222222"
	r, err := NewReducer(s)
	if err != nil {
		t.Fatal(err)
	}
	e := &fakeExecutor{}
	for _, id := range []string{id1, id2} {
		m := controlMessage(a, id, &agentv2.CancelTask{ReasonCode: "USER_CANCELLED"})
		if _, err := r.Handle(ctx, a, m, e); err != nil {
			t.Fatalf("handle %s: %v", id, err)
		}
	}

	acks, err := s.FinalReceipts(ctx, a.WorkerID)
	if err != nil || len(acks) != 2 {
		t.Fatalf("initial FinalReceipts len=%d err=%v want 2", len(acks), err)
	}

	if err := s.MarkConfirmed(ctx, id1); err != nil {
		t.Fatalf("MarkConfirmed: %v", err)
	}
	acks, err = s.FinalReceipts(ctx, a.WorkerID)
	if err != nil || len(acks) != 1 || acks[0].MessageID != id2 {
		t.Fatalf("after MarkConfirmed FinalReceipts=%+v err=%v want only %s", acks, err, id2)
	}

	// Verify persistence across Close + reopen.
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenFileStore(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()

	rec1, ok, err := reopened.Get(ctx, id1)
	if err != nil || !ok || !rec1.Confirmed {
		t.Fatalf("reopened id1 confirmed=%v ok=%v err=%v", rec1.Confirmed, ok, err)
	}
	acks, err = reopened.FinalReceipts(ctx, a.WorkerID)
	if err != nil || len(acks) != 1 || acks[0].MessageID != id2 {
		t.Fatalf("reopened FinalReceipts=%+v err=%v want only %s", acks, err, id2)
	}
}

func TestFileStoreBackwardCompatibleWithoutConfirmedField(t *testing.T) {
	s, path := openTestStore(t)
	ctx := context.Background()
	a := testAssignment()
	id := "33333333-3333-4333-8333-333333333333"
	r, _ := NewReducer(s)
	m := controlMessage(a, id, &agentv2.CancelTask{ReasonCode: "USER_CANCELLED"})
	if _, err := r.Handle(ctx, a, m, &fakeExecutor{}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// Verify on-disk JSON omits "confirmed" when false (omitempty) and reopens cleanly.
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var img map[string]any
	if err := json.Unmarshal(raw, &img); err != nil {
		t.Fatal(err)
	}
	records := img["records"].(map[string]any)
	entry := records[id].(map[string]any)
	if _, exists := entry["confirmed"]; exists {
		t.Fatalf("expected unconfirmed record to omit 'confirmed' key, got %v", entry)
	}
	// Simulate legacy file with explicit timestamp and no confirmed key.
	entry["updated_at"] = time.Now().UTC().Format(time.RFC3339Nano)
	legacy, _ := json.Marshal(img)
	if err := os.WriteFile(path, legacy, 0600); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenFileStore(path)
	if err != nil {
		t.Fatalf("legacy reopen failed: %v", err)
	}
	defer reopened.Close()
	acks, err := reopened.FinalReceipts(ctx, a.WorkerID)
	if err != nil || len(acks) != 1 || acks[0].MessageID != id {
		t.Fatalf("legacy FinalReceipts=%+v err=%v", acks, err)
	}
}
