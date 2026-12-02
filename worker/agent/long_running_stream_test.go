package agent

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	v2 "crawler-platform/contracts/gen/agent/v2"
	workerexec "crawler-platform/contracts/worker/exec"
)

func TestLiveJournalCompactsAckedPrefixBeyondLegacyChunkLimit(t *testing.T) {
	j, path := openTestJournal(t)
	o := testOffer()
	id := o.Envelope.DispatchId
	ctx := context.Background()
	journalAdmit(t, j, o)
	liveStart(t, j, o)

	// Keep disk writes fast during the 2,500-chunk soak, then flush the final
	// durable image to disk and reopen through OpenJournal to verify full
	// persistence and validation invariants.
	var lastImage []byte
	j.persist = func(_ string, raw []byte) error {
		lastImage = append(lastImage[:0], raw...)
		return nil
	}

	const totalChunks = 2500 // well above legacy 1024-per-stream ceiling
	payload := []byte("2026-12-01 16:50:52 | INFO | demo_runner | ok | item=ITEM-001 | count=5\n")
	var lastFrame *v2.WorkerTaskMessage
	var midFrame *v2.WorkerTaskMessage
	for i := 0; i < totalChunks; i++ {
		f := liveAppend(t, j, o, v2.StreamKind_STDOUT, payload)
		gotSeq := f.GetDataBatch().GetRecords()[0].GetSeq()
		if gotSeq != uint64(i) {
			t.Fatalf("chunk %d got seq=%d", i, gotSeq)
		}
		if err := j.recordSent(ctx, id, f.Envelope.GetMessageId()); err != nil {
			t.Fatalf("recordSent %d: %v", i, err)
		}
		rec := f.GetDataBatch().GetRecords()[0]
		if err := j.ackData(ctx, id, liveAck(v2.StreamKind_STDOUT, rec.GetSeq(), rec.GetSha256())); err != nil {
			t.Fatalf("ackData %d: %v", i, err)
		}
		if i == 100 {
			midFrame = f
		}
		lastFrame = f
	}

	if len(lastImage) > 32<<10 {
		t.Fatalf("compacted journal grew too large: %d bytes (want <= 32 KiB)", len(lastImage))
	}
	r := spoolRecord(t, j, id)
	if len(r.Data) != liveAckRetainWindow {
		t.Fatalf("retained ack window=%d want %d", len(r.Data), liveAckRetainWindow)
	}
	wm := r.Compacted["STDOUT"]
	wantCompacted := uint64(totalChunks - liveAckRetainWindow)
	if wm.AckedCount != wantCompacted || wm.AckedBytes != int64(wantCompacted)*int64(len(payload)) {
		t.Fatalf("compacted watermark=%+v want count=%d bytes=%d", wm, wantCompacted, int64(wantCompacted)*int64(len(payload)))
	}

	// Regression ACK pointing into the compacted prefix must be rejected.
	midRec := midFrame.GetDataBatch().GetRecords()[0]
	if err := j.ackData(ctx, id, liveAck(v2.StreamKind_STDOUT, midRec.GetSeq(), midRec.GetSha256())); err == nil || err.Error() != "WORKER_AGENT_ACK_REGRESSION" {
		t.Fatalf("compacted regression ack err=%v want WORKER_AGENT_ACK_REGRESSION", err)
	}
	// Duplicate ACK at the exact boundary is idempotent; wrong digest fails closed.
	lastRec := lastFrame.GetDataBatch().GetRecords()[0]
	if err := j.ackData(ctx, id, liveAck(v2.StreamKind_STDOUT, lastRec.GetSeq(), lastRec.GetSha256())); err != nil {
		t.Fatalf("duplicate boundary ack failed: %v", err)
	}
	if err := j.ackData(ctx, id, liveAck(v2.StreamKind_STDOUT, lastRec.GetSeq(), strings.Repeat("0", 64))); err == nil || err.Error() != "WORKER_AGENT_ACK_CONFLICT" {
		t.Fatalf("conflicting boundary ack err=%v want WORKER_AGENT_ACK_CONFLICT", err)
	}

	// Write final image to disk, close, reopen and confirm seamless continuation.
	if err := persistJournal(path, lastImage); err != nil {
		t.Fatalf("flush journal: %v", err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := spoolReopen(t, path)
	if err != nil {
		t.Fatalf("reopen compacted journal: %v", err)
	}
	next := liveAppend(t, reopened, o, v2.StreamKind_STDOUT, []byte("after-reopen\n"))
	if got := next.GetDataBatch().GetRecords()[0].GetSeq(); got != totalChunks {
		t.Fatalf("next seq after reopen=%d want %d", got, totalChunks)
	}

	// Corrupt compacted watermark must fail closed on OpenJournal.
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
	var img journalImage
	if err := json.Unmarshal(lastImage, &img); err != nil {
		t.Fatal(err)
	}
	badRec := img.Records[id]
	badWM := badRec.Compacted["STDOUT"]
	badWM.AckedBytes = int64(badWM.AckedCount)*int64(maxSpoolChunkBytes) + 1
	badRec.Compacted["STDOUT"] = badWM
	img.Records[id] = badRec
	badPath := filepath.Join(journalTemp(t), "corrupt-watermark.json")
	rawBad, err := json.Marshal(img)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(badPath, rawBad, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenJournal(badPath, "worker-01"); err == nil || err.Error() != "WORKER_JOURNAL_CORRUPT" {
		t.Fatalf("corrupt watermark open err=%v want WORKER_JOURNAL_CORRUPT", err)
	}
}

type fakeTruncatedInteractive struct {
	gotReq workerexec.Request
}

func (f *fakeTruncatedInteractive) Run(_ context.Context, req workerexec.Request) (workerexec.Result, error) {
	f.gotReq = req
	if req.OnStarted != nil {
		if err := req.OnStarted(4242); err != nil {
			return workerexec.Result{CallbackFailed: true}, workerexec.ErrStartedCallback
		}
	}
	return workerexec.Result{
		Pid:             4242,
		Outcome:         workerexec.OutcomeExited,
		ExitCode:        0,
		ExitCodeValid:   true,
		StdoutTruncated: true,
		StdoutBytes:     req.MaxOutputBytes,
	}, nil
}

func TestJSONProcessHandlerDropExcessOutputStillSucceedsOnZeroExit(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("Interactive Runner requires Windows")
	}
	dir := t.TempDir()
	fake := &fakeTruncatedInteractive{}
	h := JSONProcessHandler{Interactive: fake}
	offer := headedOffer(t)
	updateTask(t, offer, func(d map[string]any) {
		ep := d["entrypoint"].(map[string]any)
		ep["argv"] = []string{os.Args[0], "arg"}
		ep["workdir"] = dir
	})
	started := false
	res, err := h.HandleStreaming(
		context.Background(),
		offer,
		func() error { started = true; return nil },
		func(context.Context, v2.StreamKind, []byte) error { return nil },
	)
	if err != nil {
		t.Fatalf("HandleStreaming err=%v", err)
	}
	if !started || !fake.gotReq.DropExcessOutput || fake.gotReq.MaxOutputBytes != int64(maxLiveStreamBytes) {
		t.Fatalf("unexpected interactive request started=%v drop=%v maxOut=%d", started, fake.gotReq.DropExcessOutput, fake.gotReq.MaxOutputBytes)
	}
	if res.Status != v2.TerminalStatus_SUCCEEDED || res.ExitCode == nil || *res.ExitCode != 0 {
		t.Fatalf("truncated zero-exit with DropExcessOutput got status=%v exit=%v want SUCCEEDED/0", res.Status, res.ExitCode)
	}
}
