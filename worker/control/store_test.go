package control

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	agentv2 "crawler-platform/contracts/gen/agent/v2"
)

const storageTestMessage = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"

func pendingRecord(t *testing.T) LedgerRecord {
	t.Helper()
	m := controlMessage(testAssignment(), storageTestMessage, &agentv2.CancelTask{ReasonCode: "USER_CANCELLED"})
	digest, err := messageDigest(m)
	if err != nil {
		t.Fatal(err)
	}
	return LedgerRecord{Ack: baseAck(m, KindCancel, digest, StatusPending, ""), State: statePending, UpdatedAt: time.Now().UTC()}
}
func openTestStore(t *testing.T) (*FileStore, string) {
	t.Helper()
	path := filepath.Join(ownedTempDir(t), "ledger.json")
	s, err := OpenFileStore(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return s, path
}

func TestFileStoreCommitFailureHasNoSpeculativeSuccess(t *testing.T) {
	for _, phase := range []string{"pending", "final"} {
		t.Run(phase, func(t *testing.T) {
			s, path := openTestStore(t)
			a := testAssignment()
			m := controlMessage(a, storageTestMessage, &agentv2.CancelTask{ReasonCode: "USER_CANCELLED"})
			calls := 0
			persist := s.persist
			s.persist = func(path string, data []byte) error {
				calls++
				if (phase == "pending" && calls == 1) || (phase == "final" && calls == 2) {
					return errors.New("synthetic disk failure")
				}
				return persist(path, data)
			}
			r, _ := NewReducer(s)
			e := &fakeExecutor{}
			ack, err := r.Handle(context.Background(), a, m, e)
			if err == nil || ack.Status == StatusApplied {
				t.Fatalf("failed commit returned success: %+v err=%v", ack, err)
			}
			if phase == "pending" && e.cancelCalls != 0 {
				t.Fatal("effect invoked without durable reservation")
			}
			if phase == "final" && e.cancelCalls != 1 {
				t.Fatal("final injection did not follow the effect")
			}
			if _, _, err := s.Get(context.Background(), storageTestMessage); err == nil {
				t.Fatal("ambiguous store did not fail closed")
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			reopened, err := OpenFileStore(path)
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			record, ok, err := reopened.Get(context.Background(), storageTestMessage)
			if err != nil {
				t.Fatal(err)
			}
			if phase == "pending" && ok {
				t.Fatal("failed pending was written to disk")
			}
			if phase == "final" {
				if !ok || record.State != statePending {
					t.Fatal("failed final must retain PENDING on disk")
				}
				r, _ = NewReducer(reopened)
				ack, err = r.Handle(context.Background(), a, m, e)
				if err != nil || ack.Code != "WORKER_CONTROL_EFFECT_UNKNOWN" || e.cancelCalls != 1 {
					t.Fatal("ambiguous effect was executed again")
				}
			}
		})
	}
}

func TestFileStoreAmbiguousPostReplaceFailureDoesNotIssueSuccess(t *testing.T) {
	s, path := openTestStore(t)
	persist := s.persist
	s.persist = func(path string, data []byte) error {
		if err := persist(path, data); err != nil {
			return err
		}
		return errors.New("synthetic error after replace")
	}
	inserted, err := s.PutPending(context.Background(), storageTestMessage, pendingRecord(t))
	if err == nil || inserted {
		t.Fatal("ambiguous write returned execution permission")
	}
	_ = s.Close()
	reopened, err := OpenFileStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	r, _ := NewReducer(reopened)
	a := testAssignment()
	e := &fakeExecutor{}
	ack, err := r.Handle(context.Background(), a, controlMessage(a, storageTestMessage, &agentv2.CancelTask{ReasonCode: "USER_CANCELLED"}), e)
	if err != nil || ack.Code != "WORKER_CONTROL_EFFECT_UNKNOWN" || e.cancelCalls != 0 {
		t.Fatal("ambiguous post-replace reservation reran")
	}
}

type countingExecutor struct{ calls atomic.Int64 }

func (e *countingExecutor) Cancel(context.Context, Assignment, string) error {
	e.calls.Add(1)
	return nil
}
func (e *countingExecutor) RenewLease(context.Context, Assignment, uint32) (time.Time, error) {
	panic("unused")
}
func TestTwoReducersSharingStoreExecuteOnce(t *testing.T) {
	for _, mode := range []string{"memory_fake", "file_windows_or_linux"} {
		t.Run(mode, func(t *testing.T) {
			var s Store = NewMemoryStore()
			if mode != "memory_fake" {
				file, _ := openTestStore(t)
				s = file
			}
			r1, _ := NewReducer(s)
			r2, _ := NewReducer(s)
			a := testAssignment()
			m := controlMessage(a, storageTestMessage, &agentv2.CancelTask{ReasonCode: "USER_CANCELLED"})
			e := &countingExecutor{}
			start := make(chan struct{})
			var wg sync.WaitGroup
			for i := 0; i < 32; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					<-start
					r := r1
					if i%2 != 0 {
						r = r2
					}
					if _, err := r.Handle(context.Background(), a, m, e); err != nil {
						t.Error(err)
					}
				}(i)
			}
			close(start)
			wg.Wait()
			if e.calls.Load() != 1 {
				t.Fatalf("callbacks=%d", e.calls.Load())
			}
		})
	}
}

func TestFileStoreFinalIsImmutableAndPendingCannotOverwrite(t *testing.T) {
	s, _ := openTestStore(t)
	p := pendingRecord(t)
	if ok, err := s.PutPending(context.Background(), storageTestMessage, p); err != nil || !ok {
		t.Fatal("initial pending failed")
	}
	f := p
	f.State, f.Ack.Status = stateFinal, StatusApplied
	if err := s.PutFinal(context.Background(), storageTestMessage, f); err != nil {
		t.Fatal(err)
	}
	if ok, err := s.PutPending(context.Background(), storageTestMessage, p); err != nil || ok {
		t.Fatal("FINAL was replaced by PENDING")
	}
	mutated := f
	mutated.Ack.Status, mutated.Ack.Code = StatusRejected, "WORKER_CONTROL_EXECUTION_FAILED"
	if err := s.PutFinal(context.Background(), storageTestMessage, mutated); err == nil {
		t.Fatal("FINAL outcome was overwritten")
	}
}

func TestMissingExecutorDoesNotPoisonFutureWiring(t *testing.T) {
	s := NewMemoryStore()
	r, _ := NewReducer(s)
	a := testAssignment()
	m := controlMessage(a, storageTestMessage, &agentv2.CancelTask{ReasonCode: "USER_CANCELLED"})
	ack, err := r.Handle(context.Background(), a, m, nil)
	if err == nil || ack.Status == StatusApplied {
		t.Fatal("missing executor did not fail")
	}
	if _, ok, err := s.Get(context.Background(), storageTestMessage); err != nil || ok {
		t.Fatal("missing wiring consumed the control")
	}
	e := &fakeExecutor{}
	ack, err = r.Handle(context.Background(), a, m, e)
	if err != nil || ack.Status != StatusApplied || e.cancelCalls != 1 {
		t.Fatal("later correct wiring was blocked")
	}
}

func TestFinalLeaseDeadlineUsesSemanticTimeEquality(t *testing.T) {
	s, path := openTestStore(t)
	a := testAssignment()
	m := controlMessage(a, storageTestMessage, &agentv2.LeaseRenew{LeaseSeconds: 60})
	digest, _ := messageDigest(m)
	p := LedgerRecord{Ack: baseAck(m, KindLeaseRenew, digest, StatusPending, ""), State: statePending, UpdatedAt: time.Now().UTC()}
	if _, err := s.PutPending(context.Background(), storageTestMessage, p); err != nil {
		t.Fatal(err)
	}
	f := p
	f.State = stateFinal
	f.Ack.Status = StatusApplied
	f.Ack.LeaseExpiresAt = time.Now().Add(2 * time.Hour)
	if err := s.PutFinal(context.Background(), storageTestMessage, f); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenFileStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if err := reopened.PutFinal(context.Background(), storageTestMessage, f); err != nil {
		t.Fatalf("same instant with monotonic metadata rejected: %v", err)
	}
}

func TestFileStoreRejectsCorruptionUnknownStateAndOversize(t *testing.T) {
	for _, mode := range []string{"broken_json", "trailing_json", "unknown_field", "unknown_state", "oversize", "mismatched_id"} {
		t.Run(mode, func(t *testing.T) {
			path := filepath.Join(ownedTempDir(t), "ledger.json")
			record := pendingRecord(t)
			if mode == "unknown_state" {
				record.State = "MADE_UP"
			}
			if mode == "mismatched_id" {
				record.Ack.MessageID = "cccccccc-cccc-4ccc-8ccc-cccccccccccc"
			}
			raw, _ := json.Marshal(fileImage{Version: 1, Records: map[string]LedgerRecord{storageTestMessage: record}})
			switch mode {
			case "broken_json":
				raw = []byte("{")
			case "trailing_json":
				raw = append(raw, []byte(" {}")...)
			case "unknown_field":
				raw = []byte(`{"version":1,"records":{},"unknown":true}`)
			case "oversize":
				raw = []byte(strings.Repeat("x", maxLedgerBytes+1))
			}
			if err := os.WriteFile(path, raw, 0o600); err != nil {
				t.Fatal(err)
			}
			if s, err := OpenFileStore(path); err == nil {
				_ = s.Close()
				t.Fatal("corrupt ledger accepted")
			}
		})
	}
}

func TestFileStoreQuotaRejectsNewControlWithoutExecution(t *testing.T) {
	s, _ := openTestStore(t)
	for i := 0; i < maxLedgerRecords; i++ {
		s.records[string(rune(i))] = LedgerRecord{}
	}
	r, _ := NewReducer(s)
	a := testAssignment()
	e := &fakeExecutor{}
	ack, err := r.Handle(context.Background(), a, controlMessage(a, storageTestMessage, &agentv2.CancelTask{ReasonCode: "USER_CANCELLED"}), e)
	if err == nil || ack.Status == StatusApplied || e.cancelCalls != 0 {
		t.Fatal("quota allowed an unrecorded effect")
	}
}

// Helper modes are only executed by a bounded, owned child test process.
func TestOwnedControlLedgerHelper(t *testing.T) {
	mode := os.Getenv("CRAWLER_CONTROL_TEST_HELPER")
	if mode == "" {
		return
	}
	path := os.Getenv("CRAWLER_CONTROL_TEST_PATH")
	s, err := OpenFileStore(path)
	if mode == "locked" {
		if err == nil {
			_ = s.Close()
			t.Fatal("second process took lock")
		}
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.PutPending(context.Background(), storageTestMessage, pendingRecord(t)); err != nil {
		t.Fatal(err)
	}
	// Real abrupt child exit after reservation. No FINAL and no fake success.
	os.Exit(27)
}
func runOwnedHelper(t *testing.T, mode, path string) ([]byte, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestOwnedControlLedgerHelper$", "-test.timeout=8s")
	cmd.Env = append(os.Environ(), "CRAWLER_CONTROL_TEST_HELPER="+mode, "CRAWLER_CONTROL_TEST_PATH="+path)
	return cmd.CombinedOutput()
}
func TestFileStoreCrossProcessLockAndAbruptPendingRecovery(t *testing.T) {
	s, path := openTestStore(t)
	if output, err := runOwnedHelper(t, "locked", path); err != nil {
		t.Fatalf("lock helper failed: %v %s", err, output)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	output, err := runOwnedHelper(t, "pending_exit", path)
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 27 {
		t.Fatalf("unexpected helper exit: %v %s", err, output)
	}
	reopened, err := OpenFileStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	r, _ := NewReducer(reopened)
	a := testAssignment()
	e := &fakeExecutor{}
	ack, err := r.Handle(context.Background(), a, controlMessage(a, storageTestMessage, &agentv2.CancelTask{ReasonCode: "USER_CANCELLED"}), e)
	if err != nil || ack.Code != "WORKER_CONTROL_EFFECT_UNKNOWN" || e.cancelCalls != 0 {
		t.Fatal("child PENDING automatically repeated effect")
	}
}

func TestFileStoreEvictsOldestFinalRecordsOnQuota(t *testing.T) {
	s, _ := openTestStore(t)
	base := time.Now().UTC().Add(-time.Hour)
	a := testAssignment()
	mOld := controlMessage(a, "11111111-1111-4111-8111-000000000000", &agentv2.CancelTask{ReasonCode: "USER_CANCELLED"})
	digOld, _ := messageDigest(mOld)
	// Populate maxLedgerRecords completed FINAL records from older dispatches.
	for i := 0; i < maxLedgerRecords; i++ {
		id := strings.Replace(storageTestMessage, "bbbbbbbbbbbb", strings.Repeat("0", 12-len(strconvItoa(i)))+strconvItoa(i), 1)
		rec := LedgerRecord{
			Ack: Ack{
				MessageID:         id,
				RunID:             a.RunID,
				AttemptID:         a.AttemptID,
				DispatchID:        "99999999-9999-4999-8999-999999999999",
				WorkerID:          a.WorkerID,
				FencingGeneration: 1,
				Kind:              KindCancel,
				Status:            StatusApplied,
				MessageDigest:     digOld,
			},
			State:     stateFinal,
			UpdatedAt: base.Add(time.Duration(i) * time.Millisecond),
		}
		s.records[id] = rec
	}
	oldestID := strings.Replace(storageTestMessage, "bbbbbbbbbbbb", "000000000000", 1)
	newestOldID := strings.Replace(storageTestMessage, "bbbbbbbbbbbb", "000000004095", 1)

	r, _ := NewReducer(s)
	e := &fakeExecutor{}
	ack, err := r.Handle(context.Background(), a, controlMessage(a, storageTestMessage, &agentv2.CancelTask{ReasonCode: "USER_CANCELLED"}), e)
	if err != nil || ack.Status != StatusApplied || e.cancelCalls != 1 {
		t.Fatalf("expected oldest FINAL eviction to succeed, got ack=%+v err=%v calls=%d", ack, err, e.cancelCalls)
	}
	if _, ok, _ := s.Get(context.Background(), oldestID); ok {
		t.Fatal("oldest FINAL record was not evicted on quota")
	}
	if _, ok, _ := s.Get(context.Background(), newestOldID); !ok {
		t.Fatal("newest FINAL record was unexpectedly evicted")
	}
	if _, ok, _ := s.Get(context.Background(), storageTestMessage); !ok {
		t.Fatal("newly inserted record missing after eviction")
	}
}

func strconvItoa(v int) string {
	if v == 0 {
		return "0"
	}
	var digits [20]byte
	i := len(digits)
	for v > 0 {
		i--
		digits[i] = byte('0' + v%10)
		v /= 10
	}
	return string(digits[i:])
}
