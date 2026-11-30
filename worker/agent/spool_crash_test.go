package agent

import (
	"bytes"
	"context"
	"errors"
	"os"
	osexec "os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	v2 "crawler-platform/contracts/gen/agent/v2"
	"google.golang.org/protobuf/proto"
)

func TestSpoolOwnedCrashHelper(t *testing.T) {
	path := os.Getenv("CRAWLER_SPOOL_CRASH_PATH")
	if path == "" {
		return
	}
	root, _ := filepath.Abs("../../.cache/s3-agent-tests")
	rel, err := filepath.Rel(root, path)
	if err != nil || rel == "." || strings.HasPrefix(rel, "..") || filepath.IsAbs(rel) {
		t.Fatal("owned crash path invalid")
	}
	j, err := OpenJournal(path, "worker-01")
	if err != nil {
		t.Fatal(err)
	}
	o := testOffer()
	journalAdmit(t, j, o)
	ctx := context.Background()
	if j.executing(ctx, o.Envelope.DispatchId) != nil {
		t.Fatal("executing")
	}
	started, _ := workerMessage(o.Envelope, &v2.WorkerTaskMessage_TaskStarted{TaskStarted: &v2.TaskStarted{}})
	if j.started(ctx, o.Envelope.DispatchId, started) != nil {
		t.Fatal("started")
	}
	data, err := outputMessages(o.Envelope, RunResult{Stdout: bytes.Repeat([]byte("x"), maxSpoolChunkBytes+13), Stderr: []byte("keep-err")})
	if err != nil {
		t.Fatal(err)
	}
	terminal, _ := workerMessage(o.Envelope, &v2.WorkerTaskMessage_TerminalReport{TerminalReport: &v2.TerminalReport{Status: v2.TerminalStatus_SUCCEEDED, ExitCode: proto.Int64(0)}})
	if j.result(ctx, o.Envelope.DispatchId, data, terminal) != nil {
		t.Fatal("result")
	}
	for _, m := range append(data, terminal) {
		if j.recordSent(ctx, o.Envelope.DispatchId, m.Envelope.MessageId) != nil {
			t.Fatal("sent")
		}
	}
	first := data[0].GetDataBatch().Records[0]
	if j.ackData(ctx, o.Envelope.DispatchId, &v2.DurableAck{Stream: v2.StreamKind_STDOUT, AckThrough: first.Seq, BoundarySha256: first.Sha256}) != nil {
		t.Fatal("partial ACK")
	}
	os.Exit(27) // no Close/cleanup: OS releases lock; not a power-loss claim
}

func TestSpoolOwnedAbruptExitPreservesPrefixAndPendingTail(t *testing.T) {
	path := filepath.Join(journalTemp(t), "journal.json")
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	cmd := osexec.CommandContext(ctx, os.Args[0], "-test.run=^TestSpoolOwnedCrashHelper$", "-test.timeout=6s")
	cmd.Env = append(os.Environ(), "CRAWLER_SPOOL_CRASH_PATH="+path)
	raw, err := cmd.CombinedOutput()
	var exit *osexec.ExitError
	if ctx.Err() != nil || !errors.As(err, &exit) || exit.ExitCode() != 27 {
		t.Fatalf("owned crash helper err=%v bytes=%d", err, len(raw))
	}
	j, err := OpenJournal(path, "worker-01")
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	r, ok, err := j.record(context.Background(), "44444444-4444-4444-8444-444444444444")
	if err != nil || !ok || j.image.Version != journalVersion || len(r.Data) != 3 || !r.Data[0].Acked || r.Data[1].Acked || r.Data[2].Acked || r.TerminalAck {
		t.Fatal("crash lost cursor or trimmed pending log")
	}
	first, _ := decodeJournalFrame(r.Data[0].Wire)
	tail, _ := decodeJournalFrame(r.Data[1].Wire)
	if len(first.GetDataBatch().Records[0].Data) != 0 || !bytes.Equal(tail.GetDataBatch().Records[0].Data, bytes.Repeat([]byte("x"), 13)) || *tail.GetDataBatch().Records[0].Seq != 1 {
		t.Fatal("crash replay boundary changed")
	}
}
