package agent

import (
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	v2 "crawler-platform/contracts/gen/agent/v2"
	gw "crawler-platform/contracts/gen/gateway/v1"
	"google.golang.org/protobuf/proto"
)

type liveFaultSession struct {
	*fakeSession
	send  func(*gw.WorkerFrame) error
	offer *v2.MasterTaskMessage
}

func (s *liveFaultSession) Send(f *gw.WorkerFrame) error {
	if s.send != nil {
		return s.send(f)
	}
	return s.fakeSession.Send(f)
}

func runLiveFaultSession(t *testing.T, j *Journal, s *liveFaultSession, h liveHandler) chan error {
	t.Helper()
	cfg := sessionConfig()
	cfg.StreamingEnabled = true
	cfg.SendTimeout = 100 * time.Millisecond
	cfg.WriteTimeout = 500 * time.Millisecond
	a := &Agent{cfg: cfg, journal: j, handler: h}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.session(ctx, s) }()
	t.Cleanup(func() {
		cancel()
		_ = s.Close()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("live fault session cleanup timeout")
		}
	})
	if nextFrame(t, s.fakeSession).GetHello() == nil {
		t.Fatal("hello missing")
	}
	s.input <- &gw.MasterFrame{Body: &gw.MasterFrame_Hello{Hello: &gw.MasterHello{ProtocolVersion: gatewayProtocolVersion, WorkerId: "worker-01", ConnectionId: "55555555-5555-4555-8555-555555555555"}}}
	s.offer = testOffer()
	s.input <- masterTask(s.offer)
	s.input <- acceptReceipt(nextTask(t, s.fakeSession))
	if nextTask(t, s.fakeSession).GetTaskStarted() == nil {
		t.Fatal("Started missing")
	}
	return done
}

func liveFaultEnd(t *testing.T, done chan error, stopped <-chan struct{}) error {
	t.Helper()
	var err error
	select {
	case err = <-done:
		done <- err
	case <-time.After(2 * time.Second):
		t.Fatal("live fault not bounded")
	}
	if err == nil {
		t.Fatal("fault ignored")
	}
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("handler not canceled/reaped")
	}
	return err
}

func liveFaultHandler(stopped chan struct{}) liveHandler {
	return liveHandler{run: func(ctx context.Context, _ *v2.MasterTaskMessage, start func() error, emit func(context.Context, v2.StreamKind, []byte) error) (RunResult, error) {
		defer close(stopped)
		if err := start(); err != nil {
			return RunResult{}, err
		}
		if err := emit(ctx, v2.StreamKind_STDOUT, []byte("durable-not-acknowledged")); err != nil {
			return RunResult{}, err
		}
		<-ctx.Done()
		return RunResult{}, ctx.Err()
	}}
}

func assertLiveFaultUnknown(t *testing.T, j *Journal, offer *v2.MasterTaskMessage) {
	t.Helper()
	r := spoolRecord(t, j, testOffer().Envelope.DispatchId)
	if r.Phase != "EXECUTING" || len(r.Terminal) != 0 || len(r.Data) != 1 || r.Data[0].Sent || r.Data[0].Acked || string(spoolFrame(r.Data[0]).Records[0].Data) != "durable-not-acknowledged" {
		t.Fatal("failed send/marker lost durable unsent partial spool")
	}
	a := &Agent{cfg: sessionConfig(), journal: j}
	if _, _, err := a.restore(context.Background(), offer); !errors.Is(err, errEffectUnknown) {
		t.Fatal("partial execution granted reexecution")
	}
}

func TestLiveFaultBlockedSendKeepsUnsentSpool(t *testing.T) {
	j, _ := openTestJournal(t)
	s := &liveFaultSession{fakeSession: newFakeSession()}
	entered := make(chan struct{})
	s.send = func(f *gw.WorkerFrame) error {
		if f.GetTask() != nil && f.GetTask().GetDataBatch() != nil {
			close(entered)
			<-s.closed // compliant transport Close interrupts blocked Send
			return io.EOF
		}
		return s.fakeSession.Send(f)
	}
	stopped := make(chan struct{})
	done := runLiveFaultSession(t, j, s, liveFaultHandler(stopped))
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("blocked send never entered")
	}
	err := liveFaultEnd(t, done, stopped)
	if !strings.Contains(err.Error(), "SEND_") {
		t.Fatalf("unexpected blocked send error: %v", err)
	}
	assertLiveFaultUnknown(t, j, s.offer)
	for len(s.output) > 0 {
		if m := (<-s.output).GetTask(); m != nil {
			t.Fatal("blocked send fabricated terminal or later data")
		}
	}
}

func TestLiveFaultSentMarkerFailureKeepsUnknown(t *testing.T) {
	j, path := openTestJournal(t)
	s := &liveFaultSession{fakeSession: newFakeSession()}
	s.send = func(f *gw.WorkerFrame) error {
		if f.GetTask() != nil && f.GetTask().GetDataBatch() != nil {
			// Wire Send succeeded, but the next local sent marker fails. The
			// event loop cannot consume even an immediate ACK before this mark.
			if err := s.fakeSession.Send(f); err != nil {
				return err
			}
			j.mu.Lock()
			j.persist = func(string, []byte) error { return os.ErrPermission }
			j.mu.Unlock()
			b := f.GetTask().GetDataBatch()
			s.input <- masterTask(&v2.MasterTaskMessage{Envelope: proto.Clone(testOffer().Envelope).(*v2.TaskEnvelope), Body: &v2.MasterTaskMessage_DurableAck{DurableAck: &v2.DurableAck{Stream: b.Stream, AckThrough: b.Records[0].Seq, BoundarySha256: b.Records[0].Sha256}}})
			return nil
		}
		return s.fakeSession.Send(f)
	}
	stopped := make(chan struct{})
	done := runLiveFaultSession(t, j, s, liveFaultHandler(stopped))
	if err := liveFaultEnd(t, done, stopped); err.Error() != "WORKER_JOURNAL_COMMIT_FAILED" {
		t.Fatalf("marker error=%v", err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenJournal(path, "worker-01")
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	assertLiveFaultUnknown(t, reopened, s.offer)
	for len(s.output) > 0 {
		if m := (<-s.output).GetTask(); m != nil && m.GetTerminalReport() != nil {
			t.Fatal("marker failure fabricated terminal")
		}
	}
}

func TestLiveFaultInvalidACKKeepsUnconfirmedSpool(t *testing.T) {
	for _, kind := range []string{"digest", "gap", "stream", "scope", "regression"} {
		t.Run(kind, func(t *testing.T) {
			j, _ := openTestJournal(t)
			s := &liveFaultSession{fakeSession: newFakeSession()}
			stopped := make(chan struct{})
			h := liveHandler{run: func(ctx context.Context, _ *v2.MasterTaskMessage, start func() error, emit func(context.Context, v2.StreamKind, []byte) error) (RunResult, error) {
				defer close(stopped)
				if err := start(); err != nil {
					return RunResult{}, err
				}
				for _, v := range []struct {
					k v2.StreamKind
					d string
				}{{v2.StreamKind_STDOUT, "one"}, {v2.StreamKind_STDOUT, "two"}, {v2.StreamKind_STDERR, "keep"}} {
					if err := emit(ctx, v.k, []byte(v.d)); err != nil {
						return RunResult{}, err
					}
				}
				<-ctx.Done()
				return RunResult{}, ctx.Err()
			}}
			done := runLiveFaultSession(t, j, s, h)
			first, second := nextTask(t, s.fakeSession), nextTask(t, s.fakeSession)
			_ = nextTask(t, s.fakeSession)
			deadline := time.Now().Add(time.Second)
			for !spoolRecord(t, j, testOffer().Envelope.DispatchId).Data[2].Sent {
				if time.Now().After(deadline) {
					t.Fatal("sent marker timeout")
				}
				time.Sleep(time.Millisecond)
			}
			ack := func(m *v2.WorkerTaskMessage) *v2.MasterTaskMessage {
				b := m.GetDataBatch()
				return &v2.MasterTaskMessage{Envelope: proto.Clone(testOffer().Envelope).(*v2.TaskEnvelope), Body: &v2.MasterTaskMessage_DurableAck{DurableAck: &v2.DurableAck{Stream: b.Stream, AckThrough: b.Records[0].Seq, BoundarySha256: b.Records[0].Sha256}}}
			}
			bad := ack(first)
			switch kind {
			case "digest":
				bad.GetDurableAck().BoundarySha256 = strings.Repeat("0", 64)
			case "gap":
				bad.GetDurableAck().AckThrough = proto.Uint64(3)
			case "stream":
				bad.GetDurableAck().Stream = v2.StreamKind_EVENT
			case "scope":
				bad.Envelope.RunId = "66666666-6666-4666-8666-666666666666"
			case "regression":
				s.input <- masterTask(ack(second))
				for !spoolRecord(t, j, testOffer().Envelope.DispatchId).Data[1].Acked {
					if time.Now().After(deadline) {
						t.Fatal("prefix ACK timeout")
					}
					time.Sleep(time.Millisecond)
				}
			}
			s.input <- masterTask(bad)
			_ = liveFaultEnd(t, done, stopped)
			r := spoolRecord(t, j, testOffer().Envelope.DispatchId)
			if r.Phase != "EXECUTING" || len(r.Terminal) != 0 || len(r.Data) != 3 || r.Data[2].Acked || string(spoolFrame(r.Data[2]).Records[0].Data) != "keep" {
				t.Fatal("bad ACK cropped independent unconfirmed stream")
			}
			for i := 0; i < 2; i++ {
				if r.Data[i].Acked != (kind == "regression") {
					t.Fatal("invalid ACK changed acknowledged prefix")
				}
			}
		})
	}
}
