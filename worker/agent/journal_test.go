package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	osexec "os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	v2 "crawler-platform/contracts/gen/agent/v2"
	gw "crawler-platform/contracts/gen/gateway/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func journalTemp(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs("../../.cache/s3-agent-tests")
	if err != nil {
		t.Fatal(err)
	}
	dir, err := os.MkdirTemp(root, "journal-")
	if err != nil {
		t.Fatal(err)
	}
	rel, err := filepath.Rel(root, dir)
	if err != nil || rel == "." || strings.HasPrefix(rel, "..") || filepath.IsAbs(rel) {
		t.Fatal("owned path invalid")
	}
	t.Cleanup(func() {
		var err error
		for i := 0; i < 20; i++ {
			err = os.RemoveAll(dir)
			if err == nil {
				return
			}
			time.Sleep(25 * time.Millisecond)
		}
		t.Error(err)
	})
	return dir
}
func openTestJournal(t *testing.T) (*Journal, string) {
	t.Helper()
	path := filepath.Join(journalTemp(t), "journal.json")
	j, err := OpenJournal(path, "worker-01")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = j.Close() })
	return j, path
}

func TestOwnedJournalCrashHelper(t *testing.T) {
	mode := os.Getenv("CRAWLER_JOURNAL_HELPER")
	if mode == "" {
		return
	}
	path := os.Getenv("CRAWLER_JOURNAL_HELPER_PATH")
	root, _ := filepath.Abs("../../.cache/s3-agent-tests")
	rel, err := filepath.Rel(root, path)
	if err != nil || rel == "." || strings.HasPrefix(rel, "..") || filepath.IsAbs(rel) {
		t.Fatal("helper path invalid")
	}
	j, err := OpenJournal(path, "worker-01")
	if mode == "locked" {
		if err == nil {
			_ = j.Close()
			t.Fatal("lock lost")
		}
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	o := testOffer()
	journalAdmit(t, j, o)
	if mode == "executing" {
		if j.executing(context.Background(), o.Envelope.DispatchId) != nil {
			t.Fatal("reservation failed")
		}
	} else if mode == "result" {
		_, _ = journalResult(t, j, o)
	} else {
		t.Fatal("mode invalid")
	}
	os.Exit(27) // real abrupt exit: no Close/defer, OS must release the lock
}
func runJournalHelper(t *testing.T, mode, path string) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	cmd := osexec.CommandContext(ctx, os.Args[0], "-test.run=^TestOwnedJournalCrashHelper$", "-test.timeout=6s")
	cmd.Env = append(os.Environ(), "CRAWLER_JOURNAL_HELPER="+mode, "CRAWLER_JOURNAL_HELPER_PATH="+path)
	raw, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatal("owned helper timed out")
	}
	if mode == "locked" && err != nil {
		t.Fatalf("helper failed err=%v bytes=%d", err, len(raw))
	}
	return err
}
func TestJournalCrossProcessLockAndAbruptRecovery(t *testing.T) {
	j, path := openTestJournal(t)
	if err := runJournalHelper(t, "locked", path); err != nil {
		t.Fatal(err)
	}
	_ = j.Close()
	for _, mode := range []string{"executing", "result"} {
		t.Run(mode, func(t *testing.T) {
			path := filepath.Join(journalTemp(t), "journal.json")
			err := runJournalHelper(t, mode, path)
			var exit *osexec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != 27 {
				t.Fatalf("expected abrupt27 got %v", err)
			}
			next, err := OpenJournal(path, "worker-01")
			if err != nil {
				t.Fatal(err)
			}
			defer next.Close()
			r, ok, err := next.record(context.Background(), "44444444-4444-4444-8444-444444444444")
			if err != nil || !ok {
				t.Fatal("child record lost")
			}
			if mode == "executing" {
				if !next.ambiguous() {
					t.Fatal("unknown child reauthorized")
				}
			} else if r.Phase != "RESULT" || len(r.Data) != 2 {
				t.Fatal("child durable result lost")
			}
		})
	}
}
func journalAdmit(t *testing.T, j *Journal, o *v2.MasterTaskMessage) *v2.WorkerTaskMessage {
	t.Helper()
	m, err := workerMessage(o.Envelope, &v2.WorkerTaskMessage_TaskAccepted{TaskAccepted: &v2.TaskAccepted{WorkerId: "worker-01"}})
	if err != nil {
		t.Fatal(err)
	}
	if err = j.admit(context.Background(), o, m); err != nil {
		t.Fatal(err)
	}
	return m
}
func journalResult(t *testing.T, j *Journal, o *v2.MasterTaskMessage) ([]*v2.WorkerTaskMessage, *v2.WorkerTaskMessage) {
	t.Helper()
	ctx := context.Background()
	if j.executing(ctx, o.Envelope.DispatchId) != nil {
		t.Fatal("reserve failed")
	}
	started, _ := workerMessage(o.Envelope, &v2.WorkerTaskMessage_TaskStarted{TaskStarted: &v2.TaskStarted{}})
	if err := j.started(ctx, o.Envelope.DispatchId, started); err != nil {
		t.Fatal(err)
	}
	var data []*v2.WorkerTaskMessage
	for _, kind := range []v2.StreamKind{v2.StreamKind_STDOUT, v2.StreamKind_STDERR} {
		m, _ := workerMessage(o.Envelope, &v2.WorkerTaskMessage_DataBatch{DataBatch: streamRecord(kind, []byte("private-log-bytes-"+kind.String()))})
		data = append(data, m)
	}
	terminal, _ := workerMessage(o.Envelope, &v2.WorkerTaskMessage_TerminalReport{TerminalReport: &v2.TerminalReport{Status: v2.TerminalStatus_SUCCEEDED, ExitCode: proto.Int64(0)}})
	if err := j.result(ctx, o.Envelope.DispatchId, data, terminal); err != nil {
		t.Fatal(err)
	}
	return data, terminal
}
func TestJournalRejectsSecondWriterAndCorruption(t *testing.T) {
	j, path := openTestJournal(t)
	if other, err := OpenJournal(path, "worker-01"); err == nil {
		_ = other.Close()
		t.Fatal("second writer admitted")
	}
	_ = j.Close()
	for _, raw := range []string{`{}`, `{"version":1,"version":1}`, `{"version":99,"worker":"worker-01","records":{}}`, `{"version":1,"worker":"other","records":{}}`} {
		if os.WriteFile(path, []byte(raw), 0600) != nil {
			t.Fatal("write")
		}
		if other, err := OpenJournal(path, "worker-01"); err == nil {
			_ = other.Close()
			t.Fatal("corruption accepted")
		}
	}
}
func TestJournalDoesNotPersistLeaseOrTaskPayload(t *testing.T) {
	j, path := openTestJournal(t)
	o := testOffer()
	updateTask(t, o, func(d map[string]any) { d["env"] = map[string]string{"SECRET_ENV": "not-for-journal"} })
	journalAdmit(t, j, o)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte(o.Envelope.LeaseToken)) || bytes.Contains(raw, []byte("not-for-journal")) {
		t.Fatal("secret payload persisted")
	}
	var image journalImage
	if json.Unmarshal(raw, &image) != nil {
		t.Fatal("decode")
	}
	m, err := decodeJournalFrame(image.Records[o.Envelope.DispatchId].Accepted)
	if err != nil || m.Envelope.LeaseToken != "" {
		t.Fatal("token persisted in encoded frame")
	}
	_ = j.Close()
	restored, err := OpenJournal(path, "worker-01")
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	a := &Agent{cfg: sessionConfig(), journal: restored}
	item, found, err := a.restore(context.Background(), o)
	if err != nil || !found || item.accepted.Envelope.LeaseToken != o.Envelope.LeaseToken {
		t.Fatal("authenticated binding not rehydrated")
	}
	wrong := proto.Clone(o).(*v2.MasterTaskMessage)
	wrong.Envelope.LeaseToken = "different-token-12345"
	if _, _, err = a.restore(context.Background(), wrong); err == nil {
		t.Fatal("different token rehydrated")
	}
}
func TestJournalExecutingAfterReopenNeverGrantsExecution(t *testing.T) {
	j, path := openTestJournal(t)
	o := testOffer()
	journalAdmit(t, j, o)
	if err := j.executing(context.Background(), o.Envelope.DispatchId); err != nil {
		t.Fatal(err)
	}
	_ = j.Close()
	next, err := OpenJournal(path, "worker-01")
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close()
	a := &Agent{cfg: sessionConfig(), journal: next}
	if _, found, err := a.restore(context.Background(), o); !found || err == nil || err.Error() != "WORKER_AGENT_EFFECT_UNKNOWN" {
		t.Fatalf("found=%v err=%v", found, err)
	}
	s := newFakeSession()
	calls := atomic.Int32{}
	a.transport = TransportFunc(func(context.Context) (Session, error) { calls.Add(1); return s, nil })
	a.cfg.MaxReconnects = 1
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		time.Sleep(20 * time.Millisecond)
		s.input <- &gw.MasterFrame{Body: &gw.MasterFrame_Hello{Hello: &gw.MasterHello{WorkerId: "worker-01", ProtocolVersion: gatewayProtocolVersion, ConnectionId: "55555555-5555-4555-8555-555555555555"}}}
		s.input <- masterTask(o)
	}()
	if err := a.Run(ctx); !errors.Is(err, errEffectUnknown) || calls.Load() != 1 {
		t.Fatalf("ambiguous old attempt should reconnect/read the authoritative Master Offer only: calls=%d err=%v", calls.Load(), err)
	}
}
func TestJournalACKAndTerminalAreIndependentAndAtomic(t *testing.T) {
	j, path := openTestJournal(t)
	o := testOffer()
	journalAdmit(t, j, o)
	data, terminal := journalResult(t, j, o)
	ctx := context.Background()
	ack := &v2.DurableAck{Stream: v2.StreamKind_STDOUT, AckThrough: proto.Uint64(0), BoundarySha256: data[0].GetDataBatch().Records[0].Sha256}
	if err := j.ackData(ctx, o.Envelope.DispatchId, ack); err == nil {
		t.Fatal("unsent record ACK accepted")
	}
	for _, m := range append(data, terminal) {
		if err := j.recordSent(ctx, o.Envelope.DispatchId, m.Envelope.MessageId); err != nil {
			t.Fatal(err)
		}
	}
	if err := j.ackTerminal(ctx, o.Envelope.DispatchId, &v2.TerminalCommitted{ReportMessageId: terminal.Envelope.MessageId, Status: v2.TerminalStatus_SUCCEEDED}); err != nil {
		t.Fatal(err)
	}
	r, _, _ := j.record(ctx, o.Envelope.DispatchId)
	if r.Data[0].Acked || r.Data[1].Acked {
		t.Fatal("terminal pruned logs")
	}
	if err := j.ackData(ctx, o.Envelope.DispatchId, ack); err != nil {
		t.Fatal(err)
	}
	if err := j.ackData(ctx, o.Envelope.DispatchId, ack); err != nil {
		t.Fatal("idempotent ACK rejected")
	}
	_ = j.Close()
	next, err := OpenJournal(path, "worker-01")
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close()
	r, _, _ = next.record(ctx, o.Envelope.DispatchId)
	m, _ := decodeJournalFrame(r.Data[0].Wire)
	if len(m.GetDataBatch().Records[0].Data) != 0 || !r.TerminalAck || !r.Data[0].Acked || r.Data[1].Acked {
		t.Fatal("ACK/crop not durable independent state")
	}
	a := &Agent{cfg: sessionConfig(), journal: next}
	item, _, err := a.restore(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	s := newFakeSession()
	wctx, cancel := context.WithCancel(ctx)
	w := newSender(wctx, s, time.Second)
	if err = a.replay(wctx, w, item); err != nil {
		t.Fatal(err)
	}
	f := nextTask(t, s)
	if f.GetDataBatch() == nil || f.GetDataBatch().Stream != v2.StreamKind_STDERR {
		t.Fatal("replayed ACKed data or terminal")
	}
	cancel()
	_ = s.Close()
	w.close()
}
func TestJournalCommitFailurePoisonsWithoutSpeculativeACK(t *testing.T) {
	j, path := openTestJournal(t)
	o := testOffer()
	journalAdmit(t, j, o)
	data, _ := journalResult(t, j, o)
	ctx := context.Background()
	for _, m := range data {
		_ = j.recordSent(ctx, o.Envelope.DispatchId, m.Envelope.MessageId)
	}
	j.persist = func(string, []byte) error { return errors.New("synthetic write failure contains secrets") }
	err := j.ackData(ctx, o.Envelope.DispatchId, &v2.DurableAck{Stream: v2.StreamKind_STDOUT, AckThrough: proto.Uint64(0), BoundarySha256: data[0].GetDataBatch().Records[0].Sha256})
	if err == nil || err.Error() != "WORKER_JOURNAL_COMMIT_FAILED" {
		t.Fatal("failure not sanitized")
	}
	if _, _, err = j.record(ctx, o.Envelope.DispatchId); err == nil {
		t.Fatal("poisoned handle usable")
	}
	_ = j.Close()
	next, err := OpenJournal(path, "worker-01")
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close()
	r, _, _ := next.record(ctx, o.Envelope.DispatchId)
	if r.Data[0].Acked {
		t.Fatal("failed ACK became visible")
	}
}
func TestJournalResultRestartReplaysStableIDsWithoutHandler(t *testing.T) {
	j, path := openTestJournal(t)
	o := testOffer()
	_ = journalAdmit(t, j, o)
	_, terminal := journalResult(t, j, o)
	_ = j.Close()
	next, err := OpenJournal(path, "worker-01")
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close()
	s := newFakeSession()
	cfg := sessionConfig()
	a := &Agent{cfg: cfg, journal: next, handler: HandlerFunc(func(context.Context, *v2.MasterTaskMessage, func() error) (RunResult, error) {
		t.Error("result restart executed")
		return RunResult{}, nil
	})}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.session(ctx, s) }()
	_ = nextFrame(t, s)
	s.input <- &gw.MasterFrame{Body: &gw.MasterFrame_Hello{Hello: &gw.MasterHello{WorkerId: "worker-01", ProtocolVersion: gatewayProtocolVersion, ConnectionId: "55555555-5555-4555-8555-555555555555"}}}
	s.input <- masterTask(o)
	if nextTask(t, s).GetTaskStarted() == nil {
		t.Fatal("started missing")
	}
	_ = nextTask(t, s)
	_ = nextTask(t, s)
	if !proto.Equal(nextTask(t, s), terminal) {
		t.Fatal("terminal ID changed")
	}
	cancel()
	_ = s.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("cleanup timeout")
	}
}
func TestJournalRunningReservationPrecedesHandler(t *testing.T) {
	j, _ := openTestJournal(t)
	var calls atomic.Int32
	s := newFakeSession()
	a := &Agent{cfg: sessionConfig(), journal: j, handler: HandlerFunc(func(ctx context.Context, m *v2.MasterTaskMessage, started func() error) (RunResult, error) {
		r, ok, err := j.record(ctx, m.Envelope.DispatchId)
		if err != nil || !ok || r.Phase != "EXECUTING" {
			t.Error("executed before reservation")
		}
		calls.Add(1)
		if err := started(); err != nil {
			return RunResult{}, err
		}
		return successResult(), nil
	})}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.session(ctx, s) }()
	_ = nextFrame(t, s)
	s.input <- &gw.MasterFrame{Body: &gw.MasterFrame_Hello{Hello: &gw.MasterHello{WorkerId: "worker-01", ProtocolVersion: gatewayProtocolVersion, ConnectionId: "55555555-5555-4555-8555-555555555555"}}}
	o := testOffer()
	s.input <- masterTask(o)
	s.input <- acceptReceipt(nextTask(t, s))
	for i := 0; i < 4; i++ {
		_ = nextTask(t, s)
	}
	if calls.Load() != 1 {
		t.Fatal("handler calls")
	}
	r, _, err := j.record(ctx, o.Envelope.DispatchId)
	if err != nil || r.Phase != "RESULT" {
		t.Fatal("result not durable before send")
	}
	cancel()
	_ = s.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("cleanup timeout")
	}
}

func TestJournalAmbiguousPostReplaceFailureKeepsCommittedFact(t *testing.T) {
	j, path := openTestJournal(t)
	o := testOffer()
	journalAdmit(t, j, o)
	data, _ := journalResult(t, j, o)
	ctx := context.Background()
	for _, m := range data {
		_ = j.recordSent(ctx, o.Envelope.DispatchId, m.Envelope.MessageId)
	}
	j.persist = func(path string, raw []byte) error {
		if err := persistJournal(path, raw); err != nil {
			return err
		}
		return errors.New("synthetic failure after replacement")
	}
	err := j.ackData(ctx, o.Envelope.DispatchId, &v2.DurableAck{Stream: v2.StreamKind_STDOUT, AckThrough: proto.Uint64(0), BoundarySha256: data[0].GetDataBatch().Records[0].Sha256})
	if err == nil {
		t.Fatal("ambiguous commit returned success")
	}
	_ = j.Close()
	next, err := OpenJournal(path, "worker-01")
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close()
	r, _, _ := next.record(ctx, o.Envelope.DispatchId)
	if !r.Data[0].Acked {
		t.Fatal("reopen lost actually committed cursor")
	}
}
func TestJournalFencingAndQuotaFailClosed(t *testing.T) {
	j, _ := openTestJournal(t)
	o := testOffer()
	journalAdmit(t, j, o)
	other := proto.Clone(o).(*v2.MasterTaskMessage)
	other.Envelope.DispatchId = "66666666-6666-4666-8666-666666666666"
	other.Envelope.AttemptId = "77777777-7777-4777-8777-777777777777"
	accepted, _ := workerMessage(other.Envelope, &v2.WorkerTaskMessage_TaskAccepted{TaskAccepted: &v2.TaskAccepted{WorkerId: "worker-01"}})
	if j.admit(context.Background(), other, accepted) == nil {
		t.Fatal("same generation reauthorized")
	}
	other.Envelope.FencingGeneration = proto.Uint64(2)
	accepted, _ = workerMessage(other.Envelope, &v2.WorkerTaskMessage_TaskAccepted{TaskAccepted: &v2.TaskAccepted{WorkerId: "worker-01"}})
	if err := j.admit(context.Background(), other, accepted); err != nil {
		t.Fatal(err)
	}
	a := &Agent{cfg: sessionConfig(), journal: j}
	if _, _, err := a.restore(context.Background(), o); err == nil {
		t.Fatal("old durable generation replayed")
	}
	// Quota is insert-rejection, never eviction of dedup tombstones.
	for i := len(j.image.Records); i < maxAttempts; i++ {
		j.image.Records[string(rune(i))] = journalRecord{}
	}
	o.Envelope.DispatchId = "88888888-8888-4888-8888-888888888888"
	o.Envelope.RunId = "99999999-9999-4999-8999-999999999999"
	accepted, _ = workerMessage(o.Envelope, &v2.WorkerTaskMessage_TaskAccepted{TaskAccepted: &v2.TaskAccepted{WorkerId: "worker-01"}})
	// Use change directly: the size check precedes validation/persistence.
	if err := j.change(context.Background(), o.Envelope.DispatchId, func(r *journalRecord) error { *r = journalRecord{}; return nil }); err == nil || err.Error() != "WORKER_JOURNAL_QUOTA" {
		t.Fatalf("quota err=%v", err)
	}
}
func TestHigherAuthenticatedGenerationSupersedesUnknownExecution(t *testing.T) {
	j, _ := openTestJournal(t)
	old := testOffer()
	journalAdmit(t, j, old)
	if err := j.executing(context.Background(), old.Envelope.DispatchId); err != nil {
		t.Fatal(err)
	}
	newOffer := proto.Clone(old).(*v2.MasterTaskMessage)
	newOffer.Envelope.AttemptId = "77777777-7777-4777-8777-777777777777"
	newOffer.Envelope.DispatchId = "88888888-8888-4888-8888-888888888888"
	newOffer.Envelope.MessageId = "99999999-9999-4999-8999-999999999999"
	newOffer.Envelope.LeaseToken = "synthetic-higher-generation-token"
	newOffer.Envelope.FencingGeneration = proto.Uint64(2)
	newOffer.Envelope.CreatedAt = timestamppb.Now()
	updateTask(t, newOffer, func(d map[string]any) {
		d["attempt_id"] = newOffer.Envelope.AttemptId
		d["dispatch_id"] = newOffer.Envelope.DispatchId
		d["message_id"] = newOffer.Envelope.DispatchId
		d["lease_token"] = newOffer.Envelope.LeaseToken
		d["fencing_generation"] = 2
	})
	// Supersession only happens through the Agent's authenticated Offer path.
	s := newFakeSession()
	var calls atomic.Int32
	a := &Agent{cfg: sessionConfig(), journal: j, handler: HandlerFunc(func(_ context.Context, _ *v2.MasterTaskMessage, started func() error) (RunResult, error) {
		calls.Add(1)
		if err := started(); err != nil {
			return RunResult{}, err
		}
		return successResult(), nil
	})}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.session(ctx, s) }()
	_ = nextFrame(t, s)
	s.input <- &gw.MasterFrame{Body: &gw.MasterFrame_Hello{Hello: &gw.MasterHello{WorkerId: "worker-01", ProtocolVersion: gatewayProtocolVersion, ConnectionId: "55555555-5555-4555-8555-555555555555"}}}
	s.input <- masterTask(newOffer)
	accepted := nextTask(t, s)
	if accepted.GetTaskAccepted() == nil || accepted.Envelope.DispatchId != newOffer.Envelope.DispatchId {
		t.Fatal("higher generation not admitted")
	}
	s.input <- acceptReceipt(accepted)
	if nextTask(t, s).GetTaskStarted() == nil {
		t.Fatal("higher generation not started")
	}
	_ = nextTask(t, s)
	_ = nextTask(t, s)
	_ = nextTask(t, s)
	oldRecord, _, _ := j.record(context.Background(), old.Envelope.DispatchId)
	if oldRecord.Phase != "SUPERSEDED" {
		t.Fatal("old unknown effect not fenced")
	}
	if _, found, err := (&Agent{cfg: sessionConfig(), journal: j}).restore(context.Background(), old); !found || err == nil || err.Error() != "WORKER_AGENT_STALE_GENERATION" {
		t.Fatalf("old dispatch restored found=%v err=%v", found, err)
	}
	newRecord, _, _ := j.record(context.Background(), newOffer.Envelope.DispatchId)
	if newRecord.Phase != "RESULT" || calls.Load() != 1 {
		t.Fatal("higher attempt not completed once")
	}
	cancel()
	_ = s.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("session cleanup")
	}
}

func TestHigherGenerationCannotSupersedeLiveLocalExecution(t *testing.T) {
	j, _ := openTestJournal(t)
	o := testOffer()
	started := make(chan struct{})
	stopped := make(chan struct{})
	s := newFakeSession()
	a := &Agent{cfg: sessionConfig(), journal: j, handler: HandlerFunc(func(ctx context.Context, _ *v2.MasterTaskMessage, start func() error) (RunResult, error) {
		if err := start(); err != nil {
			return RunResult{}, err
		}
		close(started)
		<-ctx.Done()
		close(stopped)
		return RunResult{}, ctx.Err()
	})}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.session(ctx, s) }()
	_ = nextFrame(t, s)
	s.input <- &gw.MasterFrame{Body: &gw.MasterFrame_Hello{Hello: &gw.MasterHello{WorkerId: "worker-01", ProtocolVersion: gatewayProtocolVersion, ConnectionId: "55555555-5555-4555-8555-555555555555"}}}
	s.input <- masterTask(o)
	s.input <- acceptReceipt(nextTask(t, s))
	<-started
	higher := proto.Clone(o).(*v2.MasterTaskMessage)
	higher.Envelope.AttemptId = "77777777-7777-4777-8777-777777777777"
	higher.Envelope.DispatchId = "88888888-8888-4888-8888-888888888888"
	higher.Envelope.MessageId = "99999999-9999-4999-8999-999999999999"
	higher.Envelope.LeaseToken = "synthetic-higher-generation-token"
	higher.Envelope.FencingGeneration = proto.Uint64(2)
	updateTask(t, higher, func(d map[string]any) {
		d["attempt_id"] = higher.Envelope.AttemptId
		d["dispatch_id"] = higher.Envelope.DispatchId
		d["message_id"] = higher.Envelope.DispatchId
		d["lease_token"] = higher.Envelope.LeaseToken
		d["fencing_generation"] = 2
	})
	s.input <- masterTask(higher)
	select {
	case err := <-done:
		if err == nil || err.Error() != "WORKER_AGENT_BUSY" {
			t.Fatalf("higher while live err=%v", err)
		}
		done <- err
	case <-time.After(time.Second):
		t.Fatal("higher-generation gate hung")
	}
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("live process context not canceled")
	}
	r, _, _ := j.record(context.Background(), o.Envelope.DispatchId)
	if r.Phase != "EXECUTING" {
		t.Fatal("live execution was prematurely superseded")
	}
	cancel()
	_ = s.Close()
}
func TestJournalRejectsWrongDigestGapAndMissingACKPresence(t *testing.T) {
	j, _ := openTestJournal(t)
	o := testOffer()
	journalAdmit(t, j, o)
	data, _ := journalResult(t, j, o)
	ctx := context.Background()
	for _, m := range data {
		_ = j.recordSent(ctx, o.Envelope.DispatchId, m.Envelope.MessageId)
	}
	for _, ack := range []*v2.DurableAck{{Stream: v2.StreamKind_STDOUT}, {Stream: v2.StreamKind_STDOUT, AckThrough: proto.Uint64(1), BoundarySha256: data[0].GetDataBatch().Records[0].Sha256}, {Stream: v2.StreamKind_STDOUT, AckThrough: proto.Uint64(0), BoundarySha256: strings.Repeat("0", 64)}, {Stream: v2.StreamKind_EVENT, AckThrough: proto.Uint64(0), BoundarySha256: data[0].GetDataBatch().Records[0].Sha256}} {
		if j.ackData(ctx, o.Envelope.DispatchId, ack) == nil {
			t.Fatal("invalid ACK pruned record")
		}
	}
	r, _, _ := j.record(ctx, o.Envelope.DispatchId)
	if r.Data[0].Acked || r.Data[1].Acked {
		t.Fatal("rejected ACK changed cursor")
	}
}
