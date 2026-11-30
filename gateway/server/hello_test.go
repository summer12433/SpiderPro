package server

import (
	"errors"
	"strings"
	"testing"
	"time"

	gw "crawler-platform/contracts/gen/gateway/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestHelloReceiptWaitsForDurableBackendAndFailureIsRedacted(t *testing.T) {
	backend := newBackend()
	gate := make(chan struct{})
	backend.helloGate, backend.helloEntered = gate, make(chan struct{}, 1)
	h := newHarness(t, backend, testLimits())
	stream := h.stream(t, "worker-01")
	_ = stream.Send(&gw.WorkerFrame{Body: &gw.WorkerFrame_Hello{Hello: &gw.WorkerHello{ProtocolVersion: ProtocolVersion, WorkerId: "worker-01"}}})
	select {
	case <-backend.helloEntered:
	case <-time.After(time.Second):
		t.Fatal("hello admission not invoked")
	}
	type response struct {
		frame *gw.MasterFrame
		err   error
	}
	replies := make(chan response, 1)
	go func() { f, e := stream.Recv(); replies <- response{f, e} }()
	select {
	case <-replies:
		t.Fatal("Hello returned before durable backend")
	case <-time.After(40 * time.Millisecond):
	}
	close(gate)
	select {
	case r := <-replies:
		if r.err != nil || r.frame.GetHello() == nil {
			t.Fatal("committed Hello missing")
		}
	case <-time.After(time.Second):
		t.Fatal("committed Hello timed out")
	}

	failed := newBackend()
	failed.helloError = errors.New("synthetic-private-backend-detail")
	badHarness := newHarness(t, failed, testLimits())
	bad := badHarness.stream(t, "worker-01")
	_ = bad.Send(&gw.WorkerFrame{Body: &gw.WorkerFrame_Hello{Hello: &gw.WorkerHello{ProtocolVersion: ProtocolVersion, WorkerId: "worker-01"}}})
	f, err := bad.Recv()
	if f != nil || status.Code(err) != codes.Unavailable || strings.Contains(err.Error(), "synthetic-private") {
		t.Fatal("failed Hello returned success or raw detail")
	}
}

func TestInvalidHelloNeverCallsPersistence(t *testing.T) {
	backend := newBackend()
	h := newHarness(t, backend, testLimits())
	s := h.stream(t, "worker-01")
	_ = s.Send(&gw.WorkerFrame{Body: &gw.WorkerFrame_Hello{Hello: &gw.WorkerHello{ProtocolVersion: ProtocolVersion, WorkerId: "worker-02"}}})
	_, err := s.Recv()
	if status.Code(err) != codes.PermissionDenied || backend.helloCalls.Load() != 0 {
		t.Fatal("invalid Hello persisted")
	}
}
