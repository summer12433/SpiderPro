package server

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	agentv2 "crawler-platform/contracts/gen/agent/v2"
	gw "crawler-platform/contracts/gen/gateway/v1"
	workercontrol "crawler-platform/contracts/worker/control"
	"google.golang.org/protobuf/proto"
)

type localControlExecutor struct{ cancels int }

func (e *localControlExecutor) Cancel(context.Context, workercontrol.Assignment, string) error {
	e.cancels++
	return nil
}
func (*localControlExecutor) RenewLease(context.Context, workercontrol.Assignment, uint32) (time.Time, error) {
	return time.Now().Add(2 * time.Hour), nil
}

// Real loopback mTLS Gateway downlink plus real local file IO; the callback
// remains fake, and Ack never travels over the frozen WorkerTaskMessage wire.
func TestLiveMTLSControlReducerPersistsAndDeduplicatesDownlink(t *testing.T) {
	h := newHarness(t, newBackend(), testLimits())
	s := h.stream(t, "worker-01")
	hello(t, s, "worker-01")
	// Heartbeat ensures Hello registration has completed before an external
	// control-plane writer starts. Receiving Hello alone is not that barrier.
	if err := s.Send(&gw.WorkerFrame{Body: &gw.WorkerFrame_Heartbeat{Heartbeat: &gw.Heartbeat{Seq: proto.Uint64(0)}}}); err != nil {
		t.Fatal(err)
	}
	if f, err := s.Recv(); err != nil || f.GetHeartbeatAck() == nil {
		t.Fatal("heartbeat barrier failed")
	}
	o := offer(t, "worker-01")
	m := proto.Clone(o).(*agentv2.MasterTaskMessage)
	m.Body = &agentv2.MasterTaskMessage_CancelTask{CancelTask: &agentv2.CancelTask{ReasonCode: "USER_CANCELLED"}}
	a := workercontrol.Assignment{RunID: o.Envelope.RunId, AttemptID: o.Envelope.AttemptId, DispatchID: o.Envelope.DispatchId,
		WorkerID: "worker-01", FencingGeneration: o.Envelope.GetFencingGeneration(), LeaseToken: o.Envelope.LeaseToken, LeaseExpiresAt: time.Now().Add(time.Hour)}
	cache, err := filepath.Abs("../../.cache/worker-control-integration")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(cache, 0o700); err != nil {
		t.Fatal(err)
	}
	dir, err := os.MkdirTemp(cache, "mtls-")
	if err != nil {
		t.Fatal(err)
	}
	rel, err := filepath.Rel(cache, dir)
	if err != nil || rel == "." || strings.HasPrefix(rel, "..") || filepath.IsAbs(rel) {
		t.Fatal("unsafe test cleanup path")
	}
	// dir was returned by MkdirTemp beneath checked code/.cache, never computed
	// from a remote payload. Cleanup handles only this owned test directory.
	t.Cleanup(func() {
		var err error
		for i := 0; i < 10; i++ {
			err = os.RemoveAll(dir)
			if err == nil {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Error(err)
	})
	path := filepath.Join(dir, "control.json")
	store, err := workercontrol.OpenFileStore(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	r, _ := workercontrol.NewReducer(store)
	e := &localControlExecutor{}
	for _, duplicate := range []bool{false, true} {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		err := h.control.SendTask(ctx, "worker-01", m)
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		frame, err := s.Recv()
		if err != nil {
			t.Fatal(err)
		}
		ack, err := r.Handle(context.Background(), a, frame.GetTask(), e)
		if err != nil || ack.Status != workercontrol.StatusApplied || ack.Duplicate != duplicate || e.cancels != 1 {
			t.Fatalf("local result=%+v err=%v calls=%d", ack, err, e.cancels)
		}
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := workercontrol.OpenFileStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	r, _ = workercontrol.NewReducer(reopened)
	ack, err := r.Handle(context.Background(), a, m, e)
	if err != nil || !ack.Duplicate || e.cancels != 1 {
		t.Fatal("reopen re-executed control")
	}
}
