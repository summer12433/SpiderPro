package agent

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"

	v2 "crawler-platform/contracts/gen/agent/v2"
	"google.golang.org/protobuf/proto"
)

// spoolDurableResult commits a real multi-block RESULT through the Journal,
// exactly as persistExecution does, and returns the durable frames in order.
func spoolDurableResult(t *testing.T, j *Journal, o *v2.MasterTaskMessage, result RunResult) []*v2.WorkerTaskMessage {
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
	data, err := outputMessages(o.Envelope, result)
	if err != nil {
		t.Fatal(err)
	}
	terminal, err := workerMessage(o.Envelope, &v2.WorkerTaskMessage_TerminalReport{TerminalReport: &v2.TerminalReport{Status: v2.TerminalStatus_SUCCEEDED, ExitCode: proto.Int64(0)}})
	if err != nil {
		t.Fatal(err)
	}
	if err = j.result(ctx, o.Envelope.DispatchId, data, terminal); err != nil {
		t.Fatal(err)
	}
	return data
}

func spoolMarkSent(t *testing.T, j *Journal, id string, messages []*v2.WorkerTaskMessage) {
	t.Helper()
	for _, m := range messages {
		if err := j.recordSent(context.Background(), id, m.Envelope.MessageId); err != nil {
			t.Fatal(err)
		}
	}
}

func spoolRecord(t *testing.T, j *Journal, id string) journalRecord {
	t.Helper()
	r, ok, err := j.record(context.Background(), id)
	if err != nil || !ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	return r
}

func spoolFrame(d journalData) *v2.DataBatch {
	m, err := decodeJournalFrame(d.Wire)
	if err != nil {
		panic(err)
	}
	return m.GetDataBatch()
}

// spoolRewire replaces one durable frame's record fields without touching the
// envelope, so a corruption is attributable to the mutated block only.
func spoolRewire(d journalData, seq *uint64, data []byte) journalData {
	m, err := decodeJournalFrame(d.Wire)
	if err != nil {
		panic(err)
	}
	r := m.GetDataBatch().Records[0]
	if seq != nil {
		r.Seq = proto.Uint64(*seq)
	}
	if data != nil {
		r.Data = append([]byte(nil), data...)
		digest := sha256.Sum256(r.Data)
		r.Sha256 = hex.EncodeToString(digest[:])
	}
	d.Wire = redactedWire(m)
	return d
}

func spoolFrameAt(t *testing.T, j *Journal, id string, stream v2.StreamKind, seq uint64, data []byte) journalData {
	t.Helper()
	batch := streamRecord(stream, data)
	batch.Records[0].Seq = proto.Uint64(seq)
	m, err := workerMessage(testOffer().Envelope, &v2.WorkerTaskMessage_DataBatch{DataBatch: batch})
	if err != nil {
		t.Fatal(err)
	}
	return journalData{Wire: redactedWire(m), Sent: true}
}

func spoolReadImage(t *testing.T, path string) journalImage {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	var image journalImage
	if d.Decode(&image) != nil {
		t.Fatal("image unreadable")
	}
	return image
}

func spoolWriteImage(t *testing.T, path string, image journalImage) {
	t.Helper()
	raw, err := json.Marshal(image)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
}

// spoolDowngrade rewrites the current image as a pre-spool v1 ledger: version 1
// and every RESULT marked non-chunked, keeping whatever frames it already has.
func spoolDowngrade(t *testing.T, path string) journalImage {
	t.Helper()
	image := spoolReadImage(t, path)
	image.Version = 1
	for id, r := range image.Records {
		r.Chunked = false
		image.Records[id] = r
	}
	spoolWriteImage(t, path, image)
	return image
}

func spoolReopen(t *testing.T, path string) (*Journal, error) {
	t.Helper()
	next, err := OpenJournal(path, "worker-01")
	if err == nil {
		t.Cleanup(func() { _ = next.Close() })
	}
	return next, err
}

// TestSpoolLegacyV1ReopensAndFirstMutationWritesV2 proves an old seq0-only
// ledger is readable without migration, and only the first durable mutation
// bumps the image to version 2. Legacy frames are never rewritten in bulk.
func TestSpoolLegacyV1ReopensAndFirstMutationWritesV2(t *testing.T) {
	j, path := openTestJournal(t)
	o := testOffer()
	journalAdmit(t, j, o)
	data, _ := journalResult(t, j, o)
	spoolMarkSent(t, j, o.Envelope.DispatchId, data)
	_ = j.Close()

	legacy := spoolDowngrade(t, path)
	for _, r := range legacy.Records {
		if r.Phase != "RESULT" || r.Chunked || len(r.Data) != 2 {
			t.Fatalf("fixture not legacy: %#v", r)
		}
	}
	next, err := spoolReopen(t, path)
	if err != nil {
		t.Fatalf("legacy v1 image rejected: %v", err)
	}
	if got := spoolReadImage(t, path).Version; got != 1 {
		t.Fatalf("open rewrote the image eagerly: version=%d", got)
	}
	before := spoolRecord(t, next, o.Envelope.DispatchId)
	if before.Chunked || before.Data[0].Acked {
		t.Fatal("legacy cursor wrong on read")
	}

	stdout := spoolFrame(before.Data[0])
	if err = next.ackData(context.Background(), o.Envelope.DispatchId, &v2.DurableAck{Stream: v2.StreamKind_STDOUT, AckThrough: proto.Uint64(*stdout.Records[0].Seq), BoundarySha256: stdout.Records[0].Sha256}); err != nil {
		t.Fatal(err)
	}
	after := spoolReadImage(t, path)
	if after.Version != journalVersion {
		t.Fatalf("first mutation did not persist version 2: %d", after.Version)
	}
	record := after.Records[o.Envelope.DispatchId]
	if record.Chunked {
		t.Fatal("legacy record silently re-chunked")
	}
	if !record.Data[0].Acked || len(spoolFrame(record.Data[0]).Records[0].Data) != 0 {
		t.Fatal("legacy crop lost")
	}
	if record.Data[1].Acked || len(spoolFrame(record.Data[1]).Records[0].Data) == 0 {
		t.Fatal("legacy crop touched the other stream")
	}
}

// TestSpoolLegacyV1RejectsMultiChunkAcceptsOneMegabyte pins the compatibility
// boundary: a v1/non-chunked ledger may hold one seq0 frame per stream of up to
// 1MiB, but never a multi-block sequence.
func TestSpoolLegacyV1RejectsMultiChunkAcceptsOneMegabyte(t *testing.T) {
	big := bytes.Repeat([]byte{0x7f}, maxSpoolStreamBytes)
	oversize := append(append([]byte(nil), big...), 0x00)
	for _, mode := range []string{"chunked-in-v1", "multi-block-legacy", "oversized-legacy", "single-megabyte-legacy"} {
		t.Run(mode, func(t *testing.T) {
			j, path := openTestJournal(t)
			o := testOffer()
			journalAdmit(t, j, o)
			result := successResult()
			result.Stdout = bytes.Repeat([]byte{0x7f}, maxSpoolChunkBytes+1)
			result.Stderr = nil
			spoolDurableResult(t, j, o, result)
			_ = j.Close()
			image := spoolDowngrade(t, path)
			record := image.Records[o.Envelope.DispatchId]
			switch mode {
			case "single-megabyte-legacy":
				// Pre-spool Workers wrote the whole stream as one seq0 frame.
				record.Data = []journalData{spoolFrameAt(t, j, o.Envelope.DispatchId, v2.StreamKind_STDOUT, 0, big)}
			case "chunked-in-v1":
				record.Chunked = true
			case "oversized-legacy":
				record.Data[0] = spoolRewire(record.Data[0], proto.Uint64(0), oversize)
			}
			image.Records[o.Envelope.DispatchId] = record
			spoolWriteImage(t, path, image)
			next, err := spoolReopen(t, path)
			if mode == "single-megabyte-legacy" {
				if err != nil {
					t.Fatalf("valid legacy 1MiB frame rejected: %v", err)
				}
				frame := spoolFrame(spoolRecord(t, next, o.Envelope.DispatchId).Data[0])
				if *frame.Records[0].Seq != 0 || len(frame.Records[0].Data) != maxSpoolStreamBytes {
					t.Fatal("legacy frame rewritten on read")
				}
				return
			}
			if err == nil {
				t.Fatalf("%s accepted", mode)
			}
		})
	}
}

// TestSpoolAckCropsContiguousPrefixOnly proves one DurableAck prunes exactly the
// sent contiguous prefix, keeps seq and digest for replay, is idempotent at the
// highest cursor, refuses regression and never leaks into the other stream.
func TestSpoolAckCropsContiguousPrefixOnly(t *testing.T) {
	j, _ := openTestJournal(t)
	o := testOffer()
	journalAdmit(t, j, o)
	result := successResult()
	result.Stdout = bytes.Repeat([]byte{0xab}, 2*maxSpoolChunkBytes+5)
	result.Stderr = bytes.Repeat([]byte{0xcd}, 9)
	data := spoolDurableResult(t, j, o, result)
	if len(data) != 4 {
		t.Fatalf("frames=%d want 3 stdout + 1 stderr", len(data))
	}
	ctx := context.Background()
	id := o.Envelope.DispatchId
	last := data[2].GetDataBatch().Records[0]
	// Only seq0/seq1 are sent: an ack through the unsent seq2 must be refused.
	spoolMarkSent(t, j, id, data[:2])
	if err := j.ackData(ctx, id, &v2.DurableAck{Stream: v2.StreamKind_STDOUT, AckThrough: last.Seq, BoundarySha256: last.Sha256}); err == nil || err.Error() != "WORKER_AGENT_ACK_CONFLICT" {
		t.Fatalf("unsent block ack=%v", err)
	}
	if r := spoolRecord(t, j, id); r.Data[0].Acked || r.Data[3].Acked {
		t.Fatal("refused ack cropped anything")
	}
	spoolMarkSent(t, j, id, data[2:])

	if err := j.ackData(ctx, id, &v2.DurableAck{Stream: v2.StreamKind_STDOUT, AckThrough: last.Seq, BoundarySha256: strings.Repeat("0", 64)}); err == nil || err.Error() != "WORKER_AGENT_ACK_CONFLICT" {
		t.Fatalf("bad boundary ack=%v", err)
	}
	if err := j.ackData(ctx, id, &v2.DurableAck{Stream: v2.StreamKind_STDOUT, AckThrough: proto.Uint64(*last.Seq + 1), BoundarySha256: last.Sha256}); err == nil {
		t.Fatal("ack past the end of the stream accepted")
	}
	if err := j.ackData(ctx, id, &v2.DurableAck{Stream: v2.StreamKind_STDERR, AckThrough: proto.Uint64(1), BoundarySha256: data[3].GetDataBatch().Records[0].Sha256}); err == nil {
		t.Fatal("ack past a single-frame stream accepted")
	}

	if err := j.ackData(ctx, id, &v2.DurableAck{Stream: v2.StreamKind_STDOUT, AckThrough: last.Seq, BoundarySha256: last.Sha256}); err != nil {
		t.Fatal(err)
	}
	cropped := spoolRecord(t, j, id)
	for i, want := range data[:3] {
		frame := spoolFrame(cropped.Data[i])
		if !cropped.Data[i].Acked || !cropped.Data[i].Sent {
			t.Fatalf("block %d flags", i)
		}
		if *frame.Records[0].Seq != *want.GetDataBatch().Records[0].Seq || frame.Records[0].Sha256 != want.GetDataBatch().Records[0].Sha256 {
			t.Fatalf("block %d lost stable seq/digest", i)
		}
		if len(frame.Records[0].Data) != 0 {
			t.Fatalf("block %d body not pruned", i)
		}
	}
	if stderr := spoolFrame(cropped.Data[3]); stderr.Records[0].Data == nil || len(stderr.Records[0].Data) != 9 {
		t.Fatal("other stream body altered")
	}
	if err := j.ackData(ctx, id, &v2.DurableAck{Stream: v2.StreamKind_STDOUT, AckThrough: last.Seq, BoundarySha256: last.Sha256}); err != nil {
		t.Fatalf("duplicate highest ack not idempotent: %v", err)
	}
	if err := j.ackData(ctx, id, &v2.DurableAck{Stream: v2.StreamKind_STDOUT, AckThrough: proto.Uint64(1), BoundarySha256: data[1].GetDataBatch().Records[0].Sha256}); err == nil || err.Error() != "WORKER_AGENT_ACK_REGRESSION" {
		t.Fatalf("regression ack=%v", err)
	}
	terminalID := spoolRecord(t, j, id)
	terminal, err := decodeJournalFrame(terminalID.Terminal)
	if err != nil {
		t.Fatal(err)
	}
	if err = j.recordSent(ctx, id, terminal.Envelope.MessageId); err != nil {
		t.Fatal(err)
	}
	if err = j.ackTerminal(ctx, id, &v2.TerminalCommitted{ReportMessageId: terminal.Envelope.MessageId, Status: v2.TerminalStatus_SUCCEEDED}); err != nil {
		t.Fatal(err)
	}
	if after := spoolRecord(t, j, id); !after.TerminalAck || len(after.Data) != 4 || spoolFrame(after.Data[3]).Records[0].Data == nil {
		t.Fatal("terminal ack pruned or reordered log blocks")
	}
}

// TestSpoolCorruptMultiBlockImagesFailClosed rewrites a valid chunked ledger into
// each dangerous shape and requires Open to refuse it instead of replaying a
// hole, a duplicate seq, a non-prefix cursor, an over-frame or a forged digest.
func TestSpoolCorruptMultiBlockImagesFailClosed(t *testing.T) {
	for _, mode := range []string{"seq-gap", "seq-duplicate", "acked-not-prefix", "chunk-oversize", "frame-count", "digest-mismatch", "terminal-without-result"} {
		t.Run(mode, func(t *testing.T) {
			j, path := openTestJournal(t)
			o := testOffer()
			journalAdmit(t, j, o)
			result := successResult()
			result.Stdout = bytes.Repeat([]byte{0x5a}, 3*maxSpoolChunkBytes)
			result.Stderr = bytes.Repeat([]byte{0x3c}, 4)
			data := spoolDurableResult(t, j, o, result)
			spoolMarkSent(t, j, o.Envelope.DispatchId, data)
			_ = j.Close()

			image := spoolReadImage(t, path)
			record := image.Records[o.Envelope.DispatchId]
			switch mode {
			case "seq-gap":
				record.Data[1] = spoolRewire(record.Data[1], proto.Uint64(9), nil)
			case "seq-duplicate":
				record.Data[2] = spoolRewire(record.Data[2], proto.Uint64(1), nil)
			case "acked-not-prefix":
				// Body is legitimately cropped, but seq0 is still unacked, so
				// only the contiguous-prefix rule can reject this image.
				record.Data[1] = spoolRewire(record.Data[1], nil, []byte{})
				record.Data[1].Acked = true
			case "chunk-oversize":
				record.Data[0] = spoolRewire(record.Data[0], proto.Uint64(0), bytes.Repeat([]byte{1}, maxSpoolChunkBytes+1))
			case "frame-count":
				// Rebuild the whole ledger with distinct consecutive seqs so the
				// total-frame rule, not a duplicate seq, is what fails closed.
				perStream := uint64(maxSpoolStreamBytes / maxSpoolChunkBytes)
				frames := make([]journalData, 0, maxSpoolChunks+1)
				for seq := uint64(0); seq <= perStream; seq++ {
					frames = append(frames, spoolFrameAt(t, j, o.Envelope.DispatchId, v2.StreamKind_STDOUT, seq, []byte{byte(seq)}))
				}
				for seq := uint64(0); seq < perStream; seq++ {
					frames = append(frames, spoolFrameAt(t, j, o.Envelope.DispatchId, v2.StreamKind_STDERR, seq, []byte{byte(seq)}))
				}
				if len(frames) != maxSpoolChunks+1 {
					t.Fatalf("fixture frames=%d", len(frames))
				}
				record.Data = frames
			case "digest-mismatch":
				must := func(d journalData) journalData {
					frame, err := decodeJournalFrame(d.Wire)
					if err != nil {
						t.Fatal(err)
					}
					frame.GetDataBatch().Records[0].Sha256 = hex.EncodeToString(bytes.Repeat([]byte{0x0e}, 32))
					d.Wire = redactedWire(frame)
					return d
				}
				record.Data[0] = must(record.Data[0])
			case "terminal-without-result":
				record.Phase = "ADMITTED"
				record.Terminal = nil
				record.Data = nil
				record.Started = nil
			}
			image.Records[o.Envelope.DispatchId] = record
			spoolWriteImage(t, path, image)
			if next, err := spoolReopen(t, path); err == nil {
				_ = next.Close()
				t.Fatalf("%s image opened", mode)
			}
		})
	}
}

// TestSpoolCropCommitFailureStaysAtomic covers both sides of the write: a failure
// before replacement poisons the handle with no speculative cursor, and a failure
// reported after the atomic replace leaves the whole prefix cropped on reopen.
func TestSpoolCropCommitFailureStaysAtomic(t *testing.T) {
	for _, mode := range []string{"before-replace", "after-replace"} {
		t.Run(mode, func(t *testing.T) {
			j, path := openTestJournal(t)
			o := testOffer()
			journalAdmit(t, j, o)
			result := successResult()
			result.Stdout = bytes.Repeat([]byte{0x99}, 2*maxSpoolChunkBytes+7)
			result.Stderr = nil
			data := spoolDurableResult(t, j, o, result)
			ctx := context.Background()
			id := o.Envelope.DispatchId
			spoolMarkSent(t, j, id, data)
			boundary := data[len(data)-1].GetDataBatch().Records[0]
			ack := &v2.DurableAck{Stream: v2.StreamKind_STDOUT, AckThrough: boundary.Seq, BoundarySha256: boundary.Sha256}
			j.persist = func(p string, raw []byte) error {
				if mode == "before-replace" {
					return os.ErrPermission
				}
				if err := persistJournal(p, raw); err != nil {
					return err
				}
				return errors.New("synthetic failure after replacement")
			}
			if err := j.ackData(ctx, id, ack); err == nil || err.Error() != "WORKER_JOURNAL_COMMIT_FAILED" {
				t.Fatalf("mode=%s err=%v", mode, err)
			}
			if _, _, err := j.record(ctx, id); err == nil {
				t.Fatal("poisoned journal still usable")
			}
			_ = j.Close()
			next, err := spoolReopen(t, path)
			if err != nil {
				t.Fatal(err)
			}
			r := spoolRecord(t, next, id)
			want := mode == "after-replace"
			for i := range r.Data {
				if r.Data[i].Acked != want {
					t.Fatalf("block %d acked=%v want=%v: crop not atomic", i, r.Data[i].Acked, want)
				}
			}
			if want {
				for _, d := range r.Data {
					if len(spoolFrame(d).Records[0].Data) != 0 {
						t.Fatal("committed crop left a body")
					}
				}
			}
		})
	}
}
