package agent

import (
	"bytes"
	"context"
	"errors"
	"testing"

	v2 "crawler-platform/contracts/gen/agent/v2"
)

// Acknowledged output may release bytes from the journal image, but it must
// not restore the per-stream lifetime quota after a Worker restart. Otherwise
// the same attempt could exceed its bounded output budget by cycling ACK/crop.
func TestSpoolAckCropDoesNotRestoreLiveStreamQuotaAfterRestart(t *testing.T) {
	j, path := openTestJournal(t)
	o := testOffer()
	id := o.Envelope.DispatchId
	ctx := context.Background()
	journalAdmit(t, j, o)
	liveStart(t, j, o)

	chunk := make([]byte, maxSpoolChunkBytes)
	const testByteCap int64 = 4 << 20
	j.liveStreamByteLimit = testByteCap
	totalBlocks := int(testByteCap / maxSpoolChunkBytes)
	frames := make([]*v2.WorkerTaskMessage, 0, totalBlocks)
	for i := 0; i < totalBlocks; i++ {
		f := liveAppend(t, j, o, v2.StreamKind_STDOUT, chunk)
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
			last := f.GetDataBatch().GetRecords()[0]
			if err := j.ackData(ctx, id, liveAck(v2.StreamKind_STDOUT, last.GetSeq(), last.GetSha256())); err != nil {
				t.Fatal(err)
			}
		}
	}

	beforeRestart := spoolRecord(t, j, id)
	wm := beforeRestart.Compacted["STDOUT"]
	if len(beforeRestart.Data) != liveAckRetainWindow {
		t.Fatalf("compacted journal should retain exactly %d tail acks, got %d", liveAckRetainWindow, len(beforeRestart.Data))
	}
	if wm.AckedCount != uint64(totalBlocks-liveAckRetainWindow) || wm.AckedBytes != int64(totalBlocks-liveAckRetainWindow)*maxSpoolChunkBytes {
		t.Fatalf("unexpected compacted watermark: %+v", wm)
	}
	for i, d := range beforeRestart.Data {
		origIdx := totalBlocks - liveAckRetainWindow + i
		stored := spoolFrame(d).GetRecords()[0]
		if !d.Acked || len(stored.GetData()) != 0 || stored.GetSeq() != uint64(origIdx) || d.Bytes != maxSpoolChunkBytes {
			t.Fatalf("crop lost stable identity or lifetime accounting at %d: %#v", origIdx, d)
		}
		if stored.GetSha256() != frames[origIdx].GetDataBatch().GetRecords()[0].GetSha256() ||
			beforeRestart.Data[i].Wire == nil {
			t.Fatalf("crop lost digest/frame at %d", origIdx)
		}
	}

	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	next, err := spoolReopen(t, path)
	if err != nil {
		t.Fatalf("reopen cropped journal: %v", err)
	}
	next.liveStreamByteLimit = testByteCap
	reopened := spoolRecord(t, next, id)
	if len(reopened.Data) != liveAckRetainWindow || reopened.Compacted["STDOUT"] != wm {
		t.Fatalf("restart changed retained window or watermark: data=%d wm=%+v want=%+v", len(reopened.Data), reopened.Compacted["STDOUT"], wm)
	}
	for i, d := range reopened.Data {
		origIdx := totalBlocks - liveAckRetainWindow + i
		stored := spoolFrame(d).GetRecords()[0]
		if !d.Acked || d.Bytes != maxSpoolChunkBytes || stored.GetSeq() != uint64(origIdx) ||
			stored.GetSha256() != frames[origIdx].GetDataBatch().GetRecords()[0].GetSha256() {
			t.Fatalf("restart lost ACK cursor, digest, or quota at %d: %#v", origIdx, d)
		}
	}
	if got := liveErrAppend(next, o, v2.StreamKind_STDOUT, []byte("must stay capped")); got != "WORKER_LIVE_QUOTA" {
		t.Fatalf("restart restored stdout quota after crop: %s", got)
	}
	// Quotas are independent per stream; exhausting stdout cannot block stderr.
	other := liveAppend(t, next, o, v2.StreamKind_STDERR, []byte("other stream"))
	if other.GetDataBatch().GetRecords()[0].GetSeq() != 0 {
		t.Fatal("stderr sequence should remain independent")
	}
}

// ACK cropping is a durable transaction: a pre-replace failure keeps every
// pending byte, while a failure after atomic replace must be resolved from the
// reopened image rather than guessed from the RPC error.
func TestSpoolAckCropCommitFailureRecoversExactDurableState(t *testing.T) {
	for _, tc := range []struct {
		name        string
		persist     func(string, []byte) error
		wantCropped bool
	}{
		{
			name: "before replace",
			persist: func(string, []byte) error {
				return errors.New("synthetic disk write failure")
			},
		},
		{
			name: "after atomic replace",
			persist: func(path string, raw []byte) error {
				if err := persistJournal(path, raw); err != nil {
					return err
				}
				return errors.New("synthetic lost commit result")
			},
			wantCropped: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			j, path := openTestJournal(t)
			o := testOffer()
			id := o.Envelope.DispatchId
			ctx := context.Background()
			journalAdmit(t, j, o)
			liveStart(t, j, o)
			first := liveAppend(t, j, o, v2.StreamKind_STDOUT, []byte("prefix"))
			tail := liveAppend(t, j, o, v2.StreamKind_STDOUT, []byte("tail"))
			stderr := liveAppend(t, j, o, v2.StreamKind_STDERR, []byte("keep stderr"))
			spoolMarkSent(t, j, id, []*v2.WorkerTaskMessage{first, tail, stderr})

			j.persist = tc.persist
			err := j.ackData(ctx, id, liveAck(v2.StreamKind_STDOUT, 0, first.GetDataBatch().GetRecords()[0].GetSha256()))
			if err == nil || err.Error() != "WORKER_JOURNAL_COMMIT_FAILED" {
				t.Fatalf("ambiguous/failing ACK commit err=%v", err)
			}
			if !j.poisoned {
				t.Fatal("failed commit left the old journal handle usable")
			}
			if err = j.Close(); err != nil {
				t.Fatal(err)
			}
			next, err := spoolReopen(t, path)
			if err != nil {
				t.Fatalf("reopen after failed ACK commit: %v", err)
			}
			r := spoolRecord(t, next, id)
			if len(r.Data) != 3 {
				t.Fatalf("ACK crop removed stable records: %d", len(r.Data))
			}
			for i, original := range []*v2.WorkerTaskMessage{first, tail, stderr} {
				stored, err := decodeJournalFrame(r.Data[i].Wire)
				if err != nil {
					t.Fatal(err)
				}
				if stored.Envelope.GetMessageId() != original.Envelope.GetMessageId() {
					t.Fatalf("ACK failure changed stable frame ID at %d", i)
				}
			}
			cropped := r.Data[0]
			prefix := spoolFrame(cropped).GetRecords()[0]
			wantPrefix := []byte("prefix")
			if tc.wantCropped {
				wantPrefix = nil
			}
			if cropped.Acked != tc.wantCropped || !bytes.Equal(prefix.GetData(), wantPrefix) {
				t.Fatalf("reopen did not reflect the committed cursor exactly: cropped=%v body=%q", cropped.Acked, prefix.GetData())
			}
			if got := string(spoolFrame(r.Data[1]).GetRecords()[0].GetData()); got != "tail" || r.Data[1].Acked {
				t.Fatalf("unacknowledged stdout tail was lost: acked=%v body=%q", r.Data[1].Acked, got)
			}
			if got := string(spoolFrame(r.Data[2]).GetRecords()[0].GetData()); got != "keep stderr" || r.Data[2].Acked {
				t.Fatalf("independent stderr was changed: acked=%v body=%q", r.Data[2].Acked, got)
			}
			if !tc.wantCropped {
				// A failure before replace must leave the ACK retryable and must
				// not discard its payload while the server may still need it.
				if err := next.ackData(ctx, id, liveAck(v2.StreamKind_STDOUT, 0, first.GetDataBatch().GetRecords()[0].GetSha256())); err != nil {
					t.Fatalf("retry ACK after pre-replace failure: %v", err)
				}
				if retried := spoolRecord(t, next, id).Data[0]; !retried.Acked || len(spoolFrame(retried).GetRecords()[0].GetData()) != 0 {
					t.Fatal("retry ACK did not atomically crop the durable prefix")
				}
			}
		})
	}
}
