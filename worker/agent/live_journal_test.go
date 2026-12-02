package agent

import (
	"context"
	"errors"
	"os"
	"testing"

	v2 "crawler-platform/contracts/gen/agent/v2"
	"google.golang.org/protobuf/proto"
)

// liveStart moves a durable record into EXECUTING with a persisted Started,
// which is the only state appendLive is allowed to extend.
func liveStart(t *testing.T, j *Journal, o *v2.MasterTaskMessage) {
	t.Helper()
	ctx := context.Background()
	if err := j.executing(ctx, o.Envelope.DispatchId); err != nil {
		t.Fatal(err)
	}
	started, err := workerMessage(o.Envelope, &v2.WorkerTaskMessage_TaskStarted{TaskStarted: &v2.TaskStarted{}})
	if err != nil {
		t.Fatal(err)
	}
	if err = j.started(ctx, o.Envelope.DispatchId, started); err != nil {
		t.Fatal(err)
	}
}

func liveAppend(t *testing.T, j *Journal, o *v2.MasterTaskMessage, kind v2.StreamKind, data []byte) *v2.WorkerTaskMessage {
	t.Helper()
	m, err := j.appendLive(context.Background(), o.Envelope, kind, data)
	if err != nil {
		t.Fatalf("appendLive kind=%v bytes=%d err=%v", kind, len(data), err)
	}
	return m
}

func liveErrAppend(j *Journal, o *v2.MasterTaskMessage, kind v2.StreamKind, data []byte) string {
	_, err := j.appendLive(context.Background(), o.Envelope, kind, data)
	if err == nil {
		return "<nil>"
	}
	return err.Error()
}

func liveTerminalMessage(t *testing.T, o *v2.MasterTaskMessage) *v2.WorkerTaskMessage {
	t.Helper()
	m, err := workerMessage(o.Envelope, &v2.WorkerTaskMessage_TerminalReport{TerminalReport: &v2.TerminalReport{Status: v2.TerminalStatus_SUCCEEDED, ExitCode: proto.Int64(0)}})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func liveAck(stream v2.StreamKind, through uint64, boundary string) *v2.DurableAck {
	return &v2.DurableAck{Stream: stream, AckThrough: proto.Uint64(through), BoundarySha256: boundary}
}

func liveErrAck(j *Journal, id string, ack *v2.DurableAck) string {
	err := j.ackData(context.Background(), id, ack)
	if err == nil {
		return "<nil>"
	}
	return err.Error()
}

// TestLiveAppendRequiresStartedAndPersistsUnsentFrame pins the state gate and
// the durability contract: a live frame is only legal on a started EXECUTING
// record, and appendLive must not hand back a frame the image has not committed.
func TestLiveAppendRequiresStartedAndPersistsUnsentFrame(t *testing.T) {
	j, path := openTestJournal(t)
	o := testOffer()
	id := o.Envelope.DispatchId
	ctx := context.Background()
	journalAdmit(t, j, o)

	// ADMITTED has no execution authority, so nothing may be spooled yet.
	if got := liveErrAppend(j, o, v2.StreamKind_STDOUT, []byte("early")); got != "WORKER_LIVE_STATE_INVALID" {
		t.Fatalf("append on ADMITTED err=%s", got)
	}

	if err := j.executing(ctx, id); err != nil {
		t.Fatal(err)
	}
	// EXECUTING without a persisted Started must never accept output.
	if got := liveErrAppend(j, o, v2.StreamKind_STDOUT, []byte("no-start")); got != "WORKER_LIVE_STATE_INVALID" {
		t.Fatalf("append before Started err=%s", got)
	}

	started, err := workerMessage(o.Envelope, &v2.WorkerTaskMessage_TaskStarted{TaskStarted: &v2.TaskStarted{}})
	if err != nil {
		t.Fatal(err)
	}
	if err = j.started(ctx, id, started); err != nil {
		t.Fatal(err)
	}

	// Frame shape is validated before the journal is touched at all.
	for _, bad := range []struct {
		name string
		err  string
	}{
		{"empty", "WORKER_LIVE_RECORD_INVALID"},
		{"oversize", "WORKER_LIVE_RECORD_INVALID"},
		{"stream", "WORKER_LIVE_RECORD_INVALID"},
	} {
		switch bad.name {
		case "empty":
			if got := liveErrAppend(j, o, v2.StreamKind_STDOUT, nil); got != bad.err {
				t.Fatalf("mode=%s err=%s", bad.name, got)
			}
		case "oversize":
			if got := liveErrAppend(j, o, v2.StreamKind_STDOUT, make([]byte, maxSpoolChunkBytes+1)); got != bad.err {
				t.Fatalf("mode=%s err=%s", bad.name, got)
			}
		case "stream":
			if got := liveErrAppend(j, o, v2.StreamKind(999), []byte("x")); got != bad.err {
				t.Fatalf("mode=%s err=%s", bad.name, got)
			}
		}
	}

	chunk := []byte("live-line-one")
	first := liveAppend(t, j, o, v2.StreamKind_STDOUT, chunk)
	record := first.GetDataBatch().Records[0]
	if record.GetSeq() != 0 || record.GetSha256() != streamRecord(v2.StreamKind_STDOUT, chunk).Records[0].GetSha256() {
		t.Fatalf("live frame identity wrong: seq=%d sha=%s", record.GetSeq(), record.GetSha256())
	}
	if first.Envelope.GetLeaseToken() != o.Envelope.GetLeaseToken() {
		t.Fatal("appendLive must return a sendable frame carrying the live lease token")
	}

	r := spoolRecord(t, j, id)
	if !r.Live || !r.Chunked || r.Phase != "EXECUTING" {
		t.Fatalf("live state not durable: %#v", r)
	}
	if len(r.Data) != 1 || r.Data[0].Sent || r.Data[0].Acked || r.Data[0].Bytes != len(chunk) {
		t.Fatalf("frame must be durable, unsent and keep its original length: %#v", r.Data)
	}
	if stored := spoolFrame(r.Data[0]); stored.GetStream() != v2.StreamKind_STDOUT || string(stored.GetRecords()[0].GetData()) != string(chunk) {
		t.Fatalf("stored payload drifted: %#v", stored)
	}
	if len(r.Terminal) != 0 || r.TerminalSent || r.TerminalAck {
		t.Fatal("appendLive must not fabricate a terminal")
	}

	// A second append on the same stream continues the seq; another stream
	// keeps its own counter starting at zero.
	if got := liveAppend(t, j, o, v2.StreamKind_STDOUT, []byte("live-line-two")).GetDataBatch().Records[0].GetSeq(); got != 1 {
		t.Fatalf("stdout seq after crop-free append=%d", got)
	}
	if got := liveAppend(t, j, o, v2.StreamKind_STDERR, []byte("err-line")).GetDataBatch().Records[0].GetSeq(); got != 0 {
		t.Fatalf("stderr seq must be independent, got %d", got)
	}
	if ambiguous := j.ambiguous(); !ambiguous {
		t.Fatal("EXECUTING must stay ambiguous while output is live")
	}

	// The frames survived because they are on disk, not in memory only.
	_ = j.Close()
	next, err := spoolReopen(t, path)
	if err != nil {
		t.Fatalf("reopen live image: %v", err)
	}
	reopened := spoolRecord(t, next, id)
	if !reopened.Live || reopened.Phase != "EXECUTING" || len(reopened.Data) != 3 {
		t.Fatalf("live partial output lost: %#v", reopened)
	}
	for i, d := range reopened.Data {
		if d.Sent || d.Acked || d.Bytes <= 0 {
			t.Fatalf("frame %d lost unsent/original-length state: %#v", i, d)
		}
	}
	if spoolReadImage(t, path).Version != journalVersion {
		t.Fatalf("live image must persist v%d", journalVersion)
	}
}

// TestLiveAckCropsSentPrefixDuringExecutingAndKeepsCumulativeBytes proves ACK is
// available before the process exits, only prunes a sent contiguous prefix, and
// that cropping never resets the seq counter or erases the accumulated length.
func TestLiveAckCropsSentPrefixDuringExecutingAndKeepsCumulativeBytes(t *testing.T) {
	j, _ := openTestJournal(t)
	o := testOffer()
	id := o.Envelope.DispatchId
	ctx := context.Background()
	journalAdmit(t, j, o)
	liveStart(t, j, o)

	var frames []*v2.WorkerTaskMessage
	chunk := []byte("0123456789abcdef")
	for i := 0; i < 4; i++ {
		frames = append(frames, liveAppend(t, j, o, v2.StreamKind_STDOUT, chunk))
	}
	errText := liveErrAck(j, id, liveAck(v2.StreamKind_STDOUT, 1, frames[1].GetDataBatch().Records[0].GetSha256()))
	if errText != "WORKER_AGENT_ACK_CONFLICT" {
		t.Fatalf("ack of unsent prefix must fail, got %s", errText)
	}
	if r := spoolRecord(t, j, id); len(r.Data) != 4 || r.Data[0].Acked {
		t.Fatalf("rejected ack still mutated the ledger: %#v", r.Data)
	}

	spoolMarkSent(t, j, id, frames[:2])
	if err := j.ackData(ctx, id, liveAck(v2.StreamKind_STDOUT, 1, frames[1].GetDataBatch().Records[0].GetSha256())); err != nil {
		t.Fatalf("ack during EXECUTING must be accepted: %v", err)
	}
	cropped := spoolRecord(t, j, id)
	if cropped.Phase != "EXECUTING" || !cropped.Live {
		t.Fatalf("data ack must not advance the phase: %#v", cropped)
	}
	if !cropped.Data[0].Acked || !cropped.Data[1].Acked || cropped.Data[2].Acked || cropped.Data[3].Acked {
		t.Fatalf("ack did not crop exactly the sent prefix: %#v", cropped.Data)
	}
	for _, i := range []int{0, 1} {
		if cropped.Data[i].Bytes != len(chunk) {
			t.Fatalf("crop erased the accumulated byte count at %d: %#v", i, cropped.Data[i])
		}
		m, err := decodeJournalFrame(cropped.Data[i].Wire)
		if err != nil {
			t.Fatal(err)
		}
		rec := m.GetDataBatch().Records[0]
		if len(rec.GetData()) != 0 || rec.GetSeq() != uint64(i) || rec.GetSha256() != frames[i].GetDataBatch().Records[0].GetSha256() {
			t.Fatalf("cropped frame lost its stable seq/digest identity: %#v", rec)
		}
	}

	// Appending continues from the original frame count, never from the
	// surviving tail, and keeps its own message id.
	next := liveAppend(t, j, o, v2.StreamKind_STDOUT, chunk)
	if got := next.GetDataBatch().Records[0].GetSeq(); got != 4 {
		t.Fatalf("seq reset after crop: %d", got)
	}
	if next.Envelope.GetMessageId() == frames[3].Envelope.GetMessageId() {
		t.Fatal("live frames must have distinct message ids")
	}
	after := spoolRecord(t, j, id)
	if len(after.Data) != 5 || after.Data[4].Bytes != len(chunk) {
		t.Fatalf("ledger must keep every original frame: %#v", after.Data)
	}

	// Regression and cross-stream isolation still hold mid-execution.
	if err := liveErrAck(j, id, liveAck(v2.StreamKind_STDOUT, 0, frames[0].GetDataBatch().Records[0].GetSha256())); err != "WORKER_AGENT_ACK_REGRESSION" {
		t.Fatalf("cursor regression err=%s", err)
	}
	if err := liveErrAck(j, id, liveAck(v2.StreamKind_STDERR, 0, "deadbeef")); err == "<nil>" {
		t.Fatal("ack for a stream with no frames must fail")
	}
}

// TestLiveFinishKeepsDurableFramesAndTerminalStaysIndependent pins that
// finishLive converts the record without regenerating or resequencing output,
// and that the terminal receipt is confirmed separately from data ACKs.
func TestLiveFinishKeepsDurableFramesAndTerminalStaysIndependent(t *testing.T) {
	j, path := openTestJournal(t)
	o := testOffer()
	id := o.Envelope.DispatchId
	ctx := context.Background()
	journalAdmit(t, j, o)
	liveStart(t, j, o)

	out := liveAppend(t, j, o, v2.StreamKind_STDOUT, []byte("first"))
	errFrame := liveAppend(t, j, o, v2.StreamKind_STDERR, []byte("boom"))
	spoolMarkSent(t, j, id, []*v2.WorkerTaskMessage{out})
	if err := j.ackData(ctx, id, liveAck(v2.StreamKind_STDOUT, 0, out.GetDataBatch().Records[0].GetSha256())); err != nil {
		t.Fatal(err)
	}
	before := spoolRecord(t, j, id)

	if err := j.finishLive(ctx, id, nil); err == nil || err.Error() != "WORKER_LIVE_STATE_INVALID" {
		t.Fatalf("finish without terminal err=%v", err)
	}
	if err := j.finishLive(ctx, "55555555-5555-4555-8555-555555555555", liveTerminalMessage(t, o)); err == nil {
		t.Fatal("finish for an unknown dispatch accepted")
	}
	foreign := liveTerminalMessage(t, o)
	foreign.Envelope.AttemptId = "99999999-9999-4999-8999-999999999999"
	if err := j.finishLive(ctx, id, foreign); err == nil || err.Error() != "WORKER_LIVE_STATE_INVALID" {
		t.Fatalf("finish with a mismatched assignment err=%v", err)
	}

	terminal := liveTerminalMessage(t, o)
	if err := j.finishLive(ctx, id, terminal); err != nil {
		t.Fatalf("finishLive: %v", err)
	}
	after := spoolRecord(t, j, id)
	if after.Phase != "RESULT" || !after.Live || !after.Chunked {
		t.Fatalf("finish must land RESULT while keeping live output: %#v", after)
	}
	if len(after.Data) != len(before.Data) {
		t.Fatalf("finishLive regenerated the output ledger: %d -> %d", len(before.Data), len(after.Data))
	}
	for i := range before.Data {
		if string(before.Data[i].Wire) != string(after.Data[i].Wire) {
			t.Fatalf("frame %d rewritten by finishLive", i)
		}
	}
	if after.Data[0].Bytes != len("first") || !after.Data[0].Acked {
		t.Fatalf("cropped prefix lost through finish: %#v", after.Data[0])
	}
	if after.Data[1].Acked || after.Data[1].Bytes != len("boom") {
		t.Fatalf("stderr must survive unchanged: %#v", after.Data[1])
	}
	if string(after.Terminal) == "" || after.TerminalSent || after.TerminalAck {
		t.Fatalf("terminal must be durable but unconfirmed: %#v", after)
	}
	storedTerminal, err := decodeJournalFrame(after.Terminal)
	if err != nil || storedTerminal.Envelope.GetMessageId() != terminal.Envelope.GetMessageId() {
		t.Fatalf("terminal identity lost: %v", err)
	}
	if storedTerminal.Envelope.GetLeaseToken() != "" {
		t.Fatal("journal must not store the lease token")
	}
	// Output is already durable, so no further live append is legal.
	if got := liveErrAppend(j, o, v2.StreamKind_STDOUT, []byte("late")); got != "WORKER_LIVE_STATE_INVALID" {
		t.Fatalf("append after RESULT err=%s", got)
	}
	if err := j.finishLive(ctx, id, terminal); err == nil || err.Error() != "WORKER_LIVE_STATE_INVALID" {
		t.Fatalf("second finish err=%v", err)
	}

	// The data ACK already landed without any terminal receipt, and the terminal
	// receipt stays an independent commit.
	if err := j.ackTerminal(ctx, id, &v2.TerminalCommitted{ReportMessageId: terminal.Envelope.GetMessageId(), Status: v2.TerminalStatus_SUCCEEDED}); err == nil || err.Error() != "WORKER_AGENT_TERMINAL_RECEIPT_MISMATCH" {
		t.Fatalf("terminal receipt before send err=%v", err)
	}
	if err := j.recordSent(ctx, id, errFrame.Envelope.GetMessageId()); err != nil {
		t.Fatal(err)
	}
	if err := j.recordSent(ctx, id, terminal.Envelope.GetMessageId()); err != nil {
		t.Fatal(err)
	}
	if err := j.ackTerminal(ctx, id, &v2.TerminalCommitted{ReportMessageId: terminal.Envelope.GetMessageId(), Status: v2.TerminalStatus_FAILED}); err == nil {
		t.Fatal("status-mismatched receipt accepted")
	}
	if err := j.ackTerminal(ctx, id, &v2.TerminalCommitted{ReportMessageId: terminal.Envelope.GetMessageId(), Status: v2.TerminalStatus_SUCCEEDED}); err != nil {
		t.Fatal(err)
	}
	acked := spoolRecord(t, j, id)
	if !acked.TerminalAck || acked.Data[1].Acked {
		t.Fatalf("terminal ACK and data ACK are not independent: %#v", acked)
	}
	if j.ambiguous() {
		t.Fatal("finished record must no longer be ambiguous")
	}
	_ = j.Close()
	if next, err := spoolReopen(t, path); err != nil || len(spoolRecord(t, next, id).Data) != 2 {
		t.Fatalf("reopened finished live record lost: err=%v", err)
	}
}

// TestLiveQuotaAndLegacyImagesFailClosed pins the 64-per-stream / 128-total /
// 1 MiB-per-stream ceilings, including the fact that cropped frames still count,
// and that a live record can never be smuggled into a v1 or v2 image.
func TestLiveQuotaAndLegacyImagesFailClosed(t *testing.T) {
	t.Run("stream record quota", func(t *testing.T) {
		j, _ := openTestJournal(t)
		o := testOffer()
		journalAdmit(t, j, o)
		liveStart(t, j, o)
		for i := 0; i < maxLiveRecords/2; i++ {
			liveAppend(t, j, o, v2.StreamKind_STDOUT, []byte{byte(i)})
		}
		if got := liveErrAppend(j, o, v2.StreamKind_STDOUT, []byte("over")); got != "WORKER_LIVE_QUOTA" {
			t.Fatalf("per-stream record quota err=%s", got)
		}
		// The other stream is unaffected until the total ledger is full.
		for i := 0; i < maxLiveRecords/2; i++ {
			liveAppend(t, j, o, v2.StreamKind_STDERR, []byte{byte(i)})
		}
		if r := spoolRecord(t, j, o.Envelope.DispatchId); len(r.Data) != maxLiveRecords {
			t.Fatalf("total records=%d want %d", len(r.Data), maxLiveRecords)
		}
		if got := liveErrAppend(j, o, v2.StreamKind_STDERR, []byte("over")); got != "WORKER_LIVE_QUOTA" {
			t.Fatalf("after a full ledger err=%s", got)
		}
	})

	t.Run("stream byte quota counts cropped frames", func(t *testing.T) {
		j, _ := openTestJournal(t)
		const testByteCap int64 = 4 << 20
		j.liveStreamByteLimit = testByteCap
		o := testOffer()
		id := o.Envelope.DispatchId
		ctx := context.Background()
		journalAdmit(t, j, o)
		liveStart(t, j, o)
		block := make([]byte, maxSpoolChunkBytes)
		for i := range block {
			block[i] = 0x41
		}
		var frames []*v2.WorkerTaskMessage
		totalBlocks := int(testByteCap / maxSpoolChunkBytes)
		for i := 0; i < totalBlocks; i++ {
			f := liveAppend(t, j, o, v2.StreamKind_STDOUT, block)
			frames = append(frames, f)
			if len(frames)%16 == 0 || i == totalBlocks-1 {
				batchStart := len(frames) - 16
				if i == totalBlocks-1 && len(frames)%16 != 0 {
					batchStart = len(frames) - (len(frames) % 16)
				}
				if batchStart < 0 {
					batchStart = 0
				}
				spoolMarkSent(t, j, id, frames[batchStart:])
				lastRec := f.GetDataBatch().Records[0]
				if err := j.ackData(ctx, id, liveAck(v2.StreamKind_STDOUT, lastRec.GetSeq(), lastRec.GetSha256())); err != nil {
					t.Fatal(err)
				}
			}
		}
		if got := liveErrAppend(j, o, v2.StreamKind_STDOUT, []byte("one more")); got != "WORKER_LIVE_QUOTA" {
			t.Fatalf("live stream ceiling err=%s", got)
		}
		cropped := spoolRecord(t, j, id)
		accumulated := cropped.Compacted["STDOUT"].AckedBytes
		for _, d := range cropped.Data {
			if !d.Acked || len(spoolFrame(d).GetRecords()[0].GetData()) != 0 || d.Bytes != maxSpoolChunkBytes {
				t.Fatalf("cropped frame kept the wrong accounting: %#v", d)
			}
			accumulated += int64(d.Bytes)
		}
		if accumulated != testByteCap {
			t.Fatalf("accumulated=%d want %d", accumulated, testByteCap)
		}
		// Cropping/compaction frees payload bytes but must never re-open stream capacity.
		if got := liveErrAppend(j, o, v2.StreamKind_STDOUT, []byte("free again")); got != "WORKER_LIVE_QUOTA" {
			t.Fatalf("quota reclaimed by cropping err=%s", got)
		}
		if got := liveErrAppend(j, o, v2.StreamKind_STDERR, []byte("other stream")); got != "<nil>" {
			t.Fatalf("the other stream must stay writable, got %s", got)
		}
	})

	t.Run("live fields require version 3", func(t *testing.T) {
		j, path := openTestJournal(t)
		o := testOffer()
		journalAdmit(t, j, o)
		liveStart(t, j, o)
		liveAppend(t, j, o, v2.StreamKind_STDOUT, []byte("live"))
		_ = j.Close()

		for version := 1; version <= 2; version++ {
			image := spoolReadImage(t, path)
			image.Version = version
			spoolWriteImage(t, path, image)
			if _, err := OpenJournal(path, "worker-01"); err == nil || err.Error() != "WORKER_JOURNAL_CORRUPT" {
				t.Fatalf("version %d accepted a live record: %v", version, err)
			}
		}

		// A live EXECUTING record with no Started is corruption, not a
		// re-authorisation to run.
		image := spoolReadImage(t, path)
		image.Version = journalVersion
		for id, r := range image.Records {
			r.Started = nil
			image.Records[id] = r
		}
		spoolWriteImage(t, path, image)
		if _, err := OpenJournal(path, "worker-01"); err == nil || err.Error() != "WORKER_JOURNAL_CORRUPT" {
			t.Fatalf("live record without Started accepted: %v", err)
		}
	})
}

// TestLiveCommitFailureAndSupersedeKeepPartialOutputUnknown pins that a failed
// durable commit poisons the handle without publishing the frame, that a reopened
// partial EXECUTING record still refuses to re-execute, and that superseding an
// unknown attempt preserves its output but closes live append for good.
func TestLiveCommitFailureAndSupersedeKeepPartialOutputUnknown(t *testing.T) {
	j, path := openTestJournal(t)
	o := testOffer()
	id := o.Envelope.DispatchId
	ctx := context.Background()
	journalAdmit(t, j, o)
	liveStart(t, j, o)
	liveAppend(t, j, o, v2.StreamKind_STDOUT, []byte("committed"))

	good := j.persist
	j.persist = func(string, []byte) error { return os.ErrPermission }
	m, err := j.appendLive(ctx, o.Envelope, v2.StreamKind_STDOUT, []byte("lost"))
	if err == nil || err.Error() != "WORKER_JOURNAL_COMMIT_FAILED" {
		t.Fatalf("failed commit err=%v", err)
	}
	if m != nil {
		t.Fatal("a frame the image never committed must not be handed to the writer")
	}
	j.persist = good
	if _, _, err := j.record(ctx, id); err == nil || err.Error() != "WORKER_JOURNAL_REOPEN_REQUIRED" {
		t.Fatalf("poisoned handle must require a reopen, got %v", err)
	}
	if r := spoolReadImage(t, path); len(r.Records[id].Data) != 1 {
		t.Fatalf("failed commit still published a frame: %#v", r.Records[id].Data)
	}
	_ = j.Close()

	next, err := spoolReopen(t, path)
	if err != nil {
		t.Fatal(err)
	}
	reopened := spoolRecord(t, next, id)
	if reopened.Phase != "EXECUTING" || !reopened.Live || len(reopened.Data) != 1 || !next.ambiguous() {
		t.Fatalf("partial output lost on reopen: %#v", reopened)
	}
	a := &Agent{cfg: sessionConfig(), journal: next}
	if _, found, err := a.restore(ctx, o); !found || !errors.Is(err, errEffectUnknown) {
		t.Fatalf("partial EXECUTING must never re-authorize execution: found=%v err=%v", found, err)
	}

	if err = next.supersedeOlder(ctx, o.Envelope.GetRunId(), 2); err != nil {
		t.Fatalf("supersede partial live record: %v", err)
	}
	after := spoolRecord(t, next, id)
	if after.Phase != "SUPERSEDED" || !after.Live || len(after.Data) != 1 || after.Data[0].Bytes != len("committed") {
		t.Fatalf("supersede must preserve the partial output evidence: %#v", after)
	}
	if got := liveErrAppend(next, o, v2.StreamKind_STDOUT, []byte("resumed")); got != "WORKER_LIVE_STATE_INVALID" {
		t.Fatalf("append after supersede err=%s", got)
	}
	if err = next.finishLive(ctx, id, liveTerminalMessage(t, o)); err == nil {
		t.Fatal("a superseded attempt must not publish a terminal")
	}
	_ = next.Close()
	_ = next.Close()
	if _, err := spoolReopen(t, path); err != nil {
		t.Fatalf("superseded live image unreadable: %v", err)
	}
}
