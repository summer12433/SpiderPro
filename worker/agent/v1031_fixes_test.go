package agent

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	v2 "crawler-platform/contracts/gen/agent/v2"
	controlv1 "crawler-platform/contracts/gen/control/v1"
	localcontrol "crawler-platform/contracts/worker/control"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestJournalPrunesAndEvictsStaleAdmittedAndSupersededWhileProtectingFresh(t *testing.T) {
	j, _ := openTestJournal(t)
	ctx := context.Background()

	makeRecord := func(phase string, age time.Duration) string {
		o := testOffer()
		o.Envelope.DispatchId, _ = newMessageID()
		o.Envelope.RunId, _ = newMessageID()
		o.Envelope.AttemptId, _ = newMessageID()
		o.Envelope.MessageId, _ = newMessageID()
		ts := timestamppb.New(time.Now().UTC().Add(-age))
		o.Envelope.CreatedAt = ts
		acc, _ := workerMessage(o.Envelope, &v2.WorkerTaskMessage_TaskAccepted{TaskAccepted: &v2.TaskAccepted{WorkerId: "worker-01"}})
		acc.Envelope.CreatedAt = ts
		j.image.Records[o.Envelope.DispatchId] = journalRecord{
			Digest:    "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			TokenHash: tokenHash(o.Envelope.LeaseToken),
			Phase:     phase,
			Accepted:  redactedWire(acc),
		}
		return o.Envelope.DispatchId
	}

	staleAdmitted := makeRecord("ADMITTED", 72*time.Hour)
	staleSuperseded := makeRecord("SUPERSEDED", 72*time.Hour)
	freshAdmitted := makeRecord("ADMITTED", 2*time.Hour)
	freshSuperseded := makeRecord("SUPERSEDED", 2*time.Hour)

	pruned, err := j.PruneStaleExecuting(ctx, 48*time.Hour)
	if err != nil || pruned != 2 {
		t.Fatalf("PruneStaleExecuting pruned=%d err=%v want 2", pruned, err)
	}
	for _, id := range []string{staleAdmitted, staleSuperseded} {
		if _, found, _ := j.record(ctx, id); found {
			t.Fatalf("stale record %s survived PruneStaleExecuting", id)
		}
	}
	for _, id := range []string{freshAdmitted, freshSuperseded} {
		if _, found, _ := j.record(ctx, id); !found {
			t.Fatalf("fresh record %s was wrongly pruned", id)
		}
	}

	// Fallback eviction under 24MiB quota: 5 stale ADMITTED entries must yield
	// to a new admission rather than bricking the worker with WORKER_JOURNAL_QUOTA.
	j2, _ := openTestJournal(t)
	var staleIDs []string
	for i := 0; i < 5; i++ {
		o := testOffer()
		o.Envelope.DispatchId, _ = newMessageID()
		o.Envelope.RunId, _ = newMessageID()
		o.Envelope.AttemptId, _ = newMessageID()
		o.Envelope.MessageId, _ = newMessageID()
		ts := timestamppb.New(time.Now().UTC().Add(-72 * time.Hour))
		o.Envelope.CreatedAt = ts
		acc, _ := workerMessage(o.Envelope, &v2.WorkerTaskMessage_TaskAccepted{TaskAccepted: &v2.TaskAccepted{WorkerId: "worker-01"}})
		acc.Envelope.CreatedAt = ts
		j2.image.Records[o.Envelope.DispatchId] = journalRecord{
			Digest:    "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			TokenHash: tokenHash(o.Envelope.LeaseToken),
			Phase:     "ADMITTED",
			Accepted:  redactedWire(acc),
		}
		staleIDs = append(staleIDs, o.Envelope.DispatchId)
	}
	nextOffer := testOffer()
	nextOffer.Envelope.DispatchId, _ = newMessageID()
	nextOffer.Envelope.RunId, _ = newMessageID()
	nextOffer.Envelope.AttemptId, _ = newMessageID()
	nextAcc, _ := workerMessage(nextOffer.Envelope, &v2.WorkerTaskMessage_TaskAccepted{TaskAccepted: &v2.TaskAccepted{WorkerId: "worker-01"}})
	if err := j2.admit(ctx, nextOffer, nextAcc); err != nil {
		t.Fatalf("stale ADMITTED fallback eviction failed: %v", err)
	}
	evicted := 0
	for _, id := range staleIDs {
		if _, found, _ := j2.record(ctx, id); !found {
			evicted++
		}
	}
	if evicted == 0 {
		t.Fatal("expected at least one stale ADMITTED record to be evicted")
	}
}

func TestControlLoopSkipsConfirmedAndTerminalAckAndPrioritizesLiveQueue(t *testing.T) {
	j, _ := openTestJournal(t)
	ctx := context.Background()
	store, err := localcontrol.OpenFileStore(filepath.Join(journalTemp(t), "controls.json"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	reducer, err := localcontrol.NewReducer(store)
	if err != nil {
		t.Fatal(err)
	}

	// Create 2 offers:
	// - oDone: RESULT with TerminalAck=true (receipt must be skipped on replay)
	// - oLive: EXECUTING with unconfirmed FINAL receipt (should replay, but NOT starve live queue)
	oDone := testOffer()
	oDone.Envelope.DispatchId, _ = newMessageID()
	oDone.Envelope.RunId, _ = newMessageID()
	oDone.Envelope.AttemptId, _ = newMessageID()
	accDone, _ := workerMessage(oDone.Envelope, &v2.WorkerTaskMessage_TaskAccepted{TaskAccepted: &v2.TaskAccepted{WorkerId: "worker-01"}})
	if err := j.admit(ctx, oDone, accDone); err != nil {
		t.Fatal(err)
	}
	if err := j.executing(ctx, oDone.Envelope.DispatchId); err != nil {
		t.Fatal(err)
	}
	stDone, _ := workerMessage(oDone.Envelope, &v2.WorkerTaskMessage_TaskStarted{TaskStarted: &v2.TaskStarted{}})
	if err := j.started(ctx, oDone.Envelope.DispatchId, stDone); err != nil {
		t.Fatal(err)
	}
	termDone, _ := workerMessage(oDone.Envelope, &v2.WorkerTaskMessage_TerminalReport{TerminalReport: &v2.TerminalReport{Status: v2.TerminalStatus_SUCCEEDED, ExitCode: proto.Int64(0)}})
	if err := j.result(ctx, oDone.Envelope.DispatchId, nil, termDone); err != nil {
		t.Fatal(err)
	}
	if err := j.recordSent(ctx, oDone.Envelope.DispatchId, termDone.Envelope.MessageId); err != nil {
		t.Fatal(err)
	}
	if err := j.ackTerminal(ctx, oDone.Envelope.DispatchId, &v2.TerminalCommitted{ReportMessageId: termDone.Envelope.MessageId, Status: v2.TerminalStatus_SUCCEEDED}); err != nil {
		t.Fatal(err)
	}

	oLive := testOffer()
	oLive.Envelope.DispatchId, _ = newMessageID()
	oLive.Envelope.RunId, _ = newMessageID()
	oLive.Envelope.AttemptId, _ = newMessageID()
	accLive, _ := workerMessage(oLive.Envelope, &v2.WorkerTaskMessage_TaskAccepted{TaskAccepted: &v2.TaskAccepted{WorkerId: "worker-01"}})
	if err := j.admit(ctx, oLive, accLive); err != nil {
		t.Fatal(err)
	}
	if err := j.executing(ctx, oLive.Envelope.DispatchId); err != nil {
		t.Fatal(err)
	}

	// Put FINAL receipts in store for both dispatches (plus a confirmed one for oLive).
	seedReceipt := func(o *v2.MasterTaskMessage, msgID string, confirmed bool) {
		e := o.Envelope
		assign := localcontrol.Assignment{
			RunID: e.RunId, AttemptID: e.AttemptId, DispatchID: e.DispatchId,
			WorkerID: e.WorkerId, FencingGeneration: e.GetFencingGeneration(),
			LeaseToken: e.LeaseToken, LeaseExpiresAt: time.Now().Add(time.Minute),
		}
		frame := controlFrame(o, false)
		frame.Envelope.MessageId = msgID
		_, err := reducer.Handle(ctx, assign, frame, fakeLocalExecutor{})
		if err != nil {
			t.Fatalf("seed receipt %s: %v", msgID, err)
		}
		if confirmed {
			if err := store.MarkConfirmed(ctx, msgID); err != nil {
				t.Fatal(err)
			}
		}
	}
	doneMsgID, _ := newMessageID()
	confirmedMsgID, _ := newMessageID()
	replayMsgID, _ := newMessageID()
	seedReceipt(oDone, doneMsgID, false)
	seedReceipt(oLive, confirmedMsgID, true)
	seedReceipt(oLive, replayMsgID, false)

	var seenIDs []string
	confirmDone := make(chan string, 4)
	s := &controlledSession{
		fakeSession: newFakeSession(),
		confirm: func(_ context.Context, r *controlv1.ControlReceipt) (*controlv1.ControlCommitted, error) {
			confirmDone <- r.ControlMessageId
			return &controlv1.ControlCommitted{ControlMessageId: r.ControlMessageId, CommitId: "77777777-7777-4777-8777-777777777777"}, nil
		},
	}
	cfg := sessionConfig()
	cfg.ControlsEnabled = true
	a := &Agent{cfg: cfg, journal: j, controls: &controlRuntime{reducer: reducer, store: store}}

	loopCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	queue := make(chan controlWork, 4)
	failed := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		a.controlLoop(loopCtx, s, queue, failed)
	}()

	select {
	case id := <-confirmDone:
		seenIDs = append(seenIDs, id)
	case <-time.After(2 * time.Second):
		t.Fatal("expected unconfirmed active receipt to replay")
	}
	// Give brief window to verify neither doneMsgID nor confirmedMsgID is replayed.
	select {
	case extra := <-confirmDone:
		t.Fatalf("unexpected extra receipt replayed: %s", extra)
	case <-time.After(80 * time.Millisecond):
	}
	if len(seenIDs) != 1 || seenIDs[0] != replayMsgID {
		t.Fatalf("replayed=%v want [%s]", seenIDs, replayMsgID)
	}
	cancel()
	<-done

	// Verify replayMsgID was durably marked Confirmed so a 2nd reconnect replays 0 items.
	remaining, err := store.FinalReceipts(ctx, "worker-01")
	if err != nil {
		t.Fatal(err)
	}
	for _, ack := range remaining {
		if ack.MessageID == replayMsgID {
			t.Fatal("replayed receipt was not marked confirmed after ControlCommitted")
		}
	}
}

type fakeLocalExecutor struct{}

func (fakeLocalExecutor) Cancel(context.Context, localcontrol.Assignment, string) error { return nil }
func (fakeLocalExecutor) RenewLease(context.Context, localcontrol.Assignment, uint32) (time.Time, error) {
	return time.Now().Add(time.Minute), nil
}

func TestInitializeControlExitsPromptlyOnSessionCancel(t *testing.T) {
	o := testOffer()
	s := &controlledSession{
		fakeSession: newFakeSession(),
		bind: func(context.Context, *controlv1.BindRequest) (*controlv1.BindResponse, error) {
			r := authorityResponse(o, time.Minute)
			r.PendingControls = []*v2.MasterTaskMessage{controlFrame(o, false)}
			return r, nil
		},
	}
	cfg := sessionConfig()
	cfg.WriteTimeout = 10 * time.Second // long write timeout to prove ctx.Done() breaks out immediately
	a := &Agent{cfg: cfg}
	sessionCtx, cancelSession := context.WithCancel(context.Background())
	runCtx, cancelRun := context.WithCancelCause(sessionCtx)
	defer cancelRun(nil)
	item := &attempt{
		offer:      o,
		controller: newExecutionGuard(runCtx, cancelRun, o.Envelope, s, time.Second),
	}
	// Queue with buffer 1 and NO consumer so work.done is never written.
	queue := make(chan controlWork, 1)
	go func() {
		time.Sleep(40 * time.Millisecond)
		cancelSession()
	}()
	start := time.Now()
	err := a.initializeControl(sessionCtx, runCtx, item, queue)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err=%v want context.Canceled", err)
	}
	if time.Since(start) > time.Second {
		t.Fatalf("initializeControl stalled for %v instead of honoring ctx.Done()", time.Since(start))
	}
}

func TestPrematureTerminalCommittedRejectedWithoutRace(t *testing.T) {
	o := testOffer()
	started := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	_, s, _, done := startSession(t, HandlerFunc(func(ctx context.Context, _ *v2.MasterTaskMessage, onStart func() error) (RunResult, error) {
		if err := onStart(); err != nil {
			return RunResult{}, err
		}
		close(started)
		select {
		case <-release:
			return successResult(), nil
		case <-ctx.Done():
			return RunResult{}, ctx.Err()
		}
	}))
	s.input <- masterTask(o)
	s.input <- acceptReceipt(nextTask(t, s))
	if nextTask(t, s).GetTaskStarted() == nil {
		t.Fatal("expected TaskStarted")
	}
	<-started
	// Send premature TerminalCommitted while attempt is still RUNNING.
	s.input <- masterTask(&v2.MasterTaskMessage{
		Envelope: o.Envelope,
		Body: &v2.MasterTaskMessage_TerminalCommitted{TerminalCommitted: &v2.TerminalCommitted{
			ReportMessageId: "99999999-9999-4999-8999-999999999999",
			Status:          v2.TerminalStatus_SUCCEEDED,
		}},
	})
	select {
	case err := <-done:
		done <- err // allow startSession t.Cleanup to observe completion
		if err == nil || err.Error() != "WORKER_AGENT_TERMINAL_RECEIPT_MISMATCH" {
			t.Fatalf("premature TerminalCommitted err=%v want WORKER_AGENT_TERMINAL_RECEIPT_MISMATCH", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("session did not reject premature TerminalCommitted")
	}
}

func TestConfigValidateRejectsHeartbeatAtOrAboveRecvTimeout(t *testing.T) {
	dir := t.TempDir()
	ca := filepath.Join(dir, "ca.pem")
	cert := filepath.Join(dir, "cert.pem")
	key := filepath.Join(dir, "key.pem")
	for _, p := range []string{ca, cert, key} {
		if err := os.WriteFile(p, []byte("dummy"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	base := Config{
		WorkerID:       "worker-01",
		GatewayAddress: "127.0.0.1:8443",
		ServerName:     "gateway.internal",
		CATLSCertFile:  ca,
		ClientCertFile: cert,
		ClientKeyFile:  key,
		RecvTimeout:    60 * time.Second,
	}
	bad := base
	bad.HeartbeatInterval = 60 * time.Second
	if err := bad.Validate(); err == nil || err.Error() != "WORKER_AGENT_HEARTBEAT_INTERVAL_INVALID" {
		t.Fatalf("HeartbeatInterval==RecvTimeout err=%v want WORKER_AGENT_HEARTBEAT_INTERVAL_INVALID", err)
	}
	tooSlow := base
	tooSlow.HeartbeatInterval = 120 * time.Second
	if err := tooSlow.Validate(); err == nil || err.Error() != "WORKER_AGENT_HEARTBEAT_INTERVAL_INVALID" {
		t.Fatalf("HeartbeatInterval>RecvTimeout err=%v want WORKER_AGENT_HEARTBEAT_INTERVAL_INVALID", err)
	}
	good := base
	good.HeartbeatInterval = 30 * time.Second
	if err := good.Validate(); err != nil {
		t.Fatalf("valid HeartbeatInterval<RecvTimeout rejected: %v", err)
	}
}

func TestInstallProjectCleansTmpStagingAndEvictsUnreferencedNewestOnQuota(t *testing.T) {
	f := newProjectInstallFixture(t)
	versions := filepath.Join(f.projectRoot, "versions")
	if err := os.MkdirAll(versions, 0700); err != nil {
		t.Fatal(err)
	}
	secureManagedFixture(t, versions)

	// 1) Crash-leftover .tmp-publish-* staging dir must be cleaned up under lock.
	tmpStag := filepath.Join(versions, ".tmp-publish-deadbeef0123")
	if err := os.Mkdir(tmpStag, 0700); err != nil {
		t.Fatal(err)
	}
	// 2) An unreferenced newest digest dir (e.g. from failed ManifestSHA256)
	// must be evicted by keep=0 emergency fallback even with MaxVersions=1.
	unreferenced := filepath.Join(versions, strings.Repeat("b", 64))
	if err := os.Mkdir(unreferenced, 0700); err != nil {
		t.Fatal(err)
	}
	secureManagedFixture(t, unreferenced)

	opts := f.options()
	opts.MaxVersions = 1
	res, err := InstallProject(context.Background(), opts)
	if err != nil || res.Status != "INSTALLED_AND_REPORTED" {
		t.Fatalf("expected tmp staging + unreferenced newest cleanup to allow install, got res=%+v err=%v", res, err)
	}
	if _, err := os.Lstat(tmpStag); !os.IsNotExist(err) {
		t.Fatalf("stale .tmp-publish-* dir was not removed: %v", err)
	}
	if _, err := os.Lstat(unreferenced); !os.IsNotExist(err) {
		t.Fatalf("unreferenced newest digest dir was not evicted: %v", err)
	}
}

func TestManagedProjectPreparerPreservesLargeIntegerFencingGeneration(t *testing.T) {
	prepare, o, _, _, _ := managedFixtureWithScript(t, "print('ok')\n")
	// 2^53 + 1 = 9007199254740993 loses precision if decoded as float64.
	const bigGen uint64 = 9007199254740993
	o.Envelope.FencingGeneration = proto.Uint64(bigGen)
	var doc map[string]any
	if err := json.Unmarshal(o.GetTaskOffer().TaskJson, &doc); err != nil {
		t.Fatal(err)
	}
	doc["fencing_generation"] = json.Number("9007199254740993")
	raw, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	o.GetTaskOffer().TaskJson = raw

	prepared, err := prepare(context.Background(), o)
	if err != nil {
		t.Fatalf("prepare failed: %v", err)
	}
	if _, err := parseTaskWithCapabilities(prepared, false, true); err != nil {
		t.Fatalf("prepared task failed parseTaskWithCapabilities (precision lost): %v", err)
	}
}

func TestAcquireProjectLockConcurrentStaleRecoveryNoDoubleAcquire(t *testing.T) {
	dir := journalTemp(t)
	lease := filepath.Join(dir, ".project-install.lock")
	// Write a stale legacy empty lockfile older than projectInstallLockStaleAge.
	if err := os.WriteFile(lease, nil, 0600); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-30 * time.Minute)
	if err := os.Chtimes(lease, old, old); err != nil {
		t.Fatal(err)
	}

	var won atomic.Int32
	done := make(chan struct{}, 2)
	for i := 0; i < 2; i++ {
		go func() {
			if err := acquireProjectLock(lease, "BUSY", "FAIL"); err == nil {
				won.Add(1)
			}
			done <- struct{}{}
		}()
	}
	<-done
	<-done
	if won.Load() != 1 {
		t.Fatalf("expected exactly 1 winner recovering stale lock, got %d", won.Load())
	}
	if _, err := os.Lstat(lease + ".recover"); !os.IsNotExist(err) {
		t.Fatalf("recovery guard file leaked: %v", err)
	}
}

func TestHandlerPreStartAuthorizedCancelReturnsCancelled(t *testing.T) {
	o := testOffer()
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(errAuthorizedCancel)
	res, err := (JSONProcessHandler{}).Handle(ctx, o, func() error { return nil })
	if err != nil {
		t.Fatalf("pre-start authorized cancel returned error: %v", err)
	}
	if res.Status != v2.TerminalStatus_CANCELLED || res.Failure != v2.FailureKind_TASK_CANCELLED || res.ExitCode != nil {
		t.Fatalf("unexpected pre-start cancel result: %+v", res)
	}
	if err := validateRunResult(res); err != nil {
		t.Fatalf("validateRunResult failed: %v", err)
	}
}

