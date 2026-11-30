package agent

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	v2 "crawler-platform/contracts/gen/agent/v2"
	gw "crawler-platform/contracts/gen/gateway/v1"
	"google.golang.org/protobuf/proto"
)

func TestPrestartFailurePersistsTerminalWithoutStarted(t *testing.T) {
	for _, streaming := range []bool{false, true} {
		for _, kind := range []string{"preparation", "runtime-allowlist"} {
			name := kind + "/completed"
			if streaming {
				name = kind + "/streaming"
			}
			t.Run(name, func(t *testing.T) {
				j, _ := openTestJournal(t)
				var calls atomic.Int32
				h := JSONProcessHandler{Prepare: func(_ context.Context, m *v2.MasterTaskMessage) (*v2.MasterTaskMessage, error) {
					calls.Add(1)
					if kind == "preparation" {
						return nil, errors.New("private path or payload must not leave the worker")
					}
					return m, nil
				}}
				failure := v2.FailureKind_EXECUTION_FAILURE
				if kind == "runtime-allowlist" {
					h.AllowedExecutables = []string{filepath.Join(filepath.Dir(os.Args[0]), "not-allowed-runtime")}
					failure = v2.FailureKind_RUNTIME_UNAVAILABLE
				}
				cfg := sessionConfig()
				cfg.StreamingEnabled = streaming
				a := &Agent{cfg: cfg, journal: j, handler: h}
				s := newFakeSession()
				ctx, cancel := context.WithCancel(context.Background())
				done := make(chan error, 1)
				go func() { done <- a.session(ctx, s) }()
				t.Cleanup(func() {
					cancel()
					_ = s.Close()
					select {
					case <-done:
					case <-time.After(3 * time.Second):
						t.Error("prestart session cleanup timed out")
					}
				})
				_ = nextFrame(t, s)
				s.input <- &gw.MasterFrame{Body: &gw.MasterFrame_Hello{Hello: &gw.MasterHello{
					ProtocolVersion: gatewayProtocolVersion, WorkerId: cfg.WorkerID,
					ConnectionId: "55555555-5555-4555-8555-555555555555"}}}
				offer := testOffer()
				s.input <- masterTask(offer)
				s.input <- acceptReceipt(nextTask(t, s))
				var terminal *v2.WorkerTaskMessage
				deadline := time.After(3 * time.Second)
				for terminal == nil {
					select {
					case err := <-done:
						done <- err
						t.Fatalf("known no-spawn failure killed session instead of reporting FAILED: %v", err)
					case <-deadline:
						t.Fatal("no FAILED terminal for known no-spawn failure")
					case frame := <-s.output:
						if hb := frame.GetHeartbeat(); hb != nil {
							s.input <- &gw.MasterFrame{Body: &gw.MasterFrame_HeartbeatAck{HeartbeatAck: &gw.HeartbeatAck{Seq: hb.Seq}}}
							continue
						}
						m := frame.GetTask()
						if m == nil || m.GetTerminalReport() == nil {
							t.Fatal("no-spawn failure emitted Started or output")
						}
						terminal = m
					}
				}
				r := terminal.GetTerminalReport()
				if r.Status != v2.TerminalStatus_FAILED || r.Failure != failure || r.ExitCode != nil {
					t.Fatalf("prestart terminal=%v", r)
				}
				record, found, err := j.record(ctx, offer.Envelope.DispatchId)
				// Send returns after the fake peer sees the frame. Journal sent
				// commit follows in the session loop; do not race that boundary.
				until := time.Now().Add(time.Second)
				for err == nil && !record.TerminalSent && time.Now().Before(until) {
					time.Sleep(time.Millisecond)
					record, found, err = j.record(ctx, offer.Envelope.DispatchId)
				}
				if err != nil || !found || record.Phase != "RESULT" || len(record.Started) != 0 || !record.TerminalSent || j.ambiguous() {
					t.Fatalf("terminal not durable: phase=%s found=%t err=%v", record.Phase, found, err)
				}
				// A lost terminal ACK and a duplicate authenticated Offer replay the
				// exact durable result, never invoke the preparer a second time.
				s.input <- masterTask(proto.Clone(offer).(*v2.MasterTaskMessage))
				if replay := nextTask(t, s); !proto.Equal(replay, terminal) || calls.Load() != 1 {
					t.Fatal("known prestart failure re-executed or changed terminal identity")
				}
			})
		}
	}
}

func TestPreparationContextLossDoesNotMintTerminal(t *testing.T) {
	for _, cause := range []error{context.Canceled, errLeaseAuthorityExpired, errAuthorizedCancel} {
		t.Run(cause.Error(), func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(context.Background())
			defer cancel(context.Canceled)
			h := JSONProcessHandler{Prepare: func(context.Context, *v2.MasterTaskMessage) (*v2.MasterTaskMessage, error) {
				cancel(cause)
				return nil, context.Canceled
			}}
			r, err := h.Handle(ctx, testOffer(), func() error { t.Error("unexpected spawn"); return nil })
			if errors.Is(cause, errAuthorizedCancel) {
				if err != nil || r.Status != v2.TerminalStatus_CANCELLED || r.ExitCode != nil {
					t.Fatalf("authorized prestart cancel result=%v err=%v", r, err)
				}
			} else if err == nil || r.Status != v2.TerminalStatus_TERMINAL_UNSPECIFIED {
				t.Fatalf("lost context fabricated terminal result=%v err=%v", r, err)
			}
		})
	}
}
