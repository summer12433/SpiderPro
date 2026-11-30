package server

import (
	"context"
	"testing"

	"crawler-platform/contracts/gateway/identity"
	agentv2 "crawler-platform/contracts/gen/agent/v2"
	gw "crawler-platform/contracts/gen/gateway/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
)

type terminalBackend struct {
	*fixtureBackend
	calls int
	gate  chan struct{}
}

func (b *terminalBackend) CommitTerminal(ctx context.Context, p identity.Principal, m *agentv2.WorkerTaskMessage) (TerminalCommit, error) {
	b.calls++
	if b.gate != nil {
		select {
		case <-b.gate:
		case <-ctx.Done():
			return TerminalCommit{}, ctx.Err()
		}
	}
	report := m.GetTerminalReport()
	if report == nil {
		return TerminalCommit{}, context.Canceled
	}
	return TerminalCommit{CommitID: "00000000-0000-4000-8000-0000000000aa", Status: report.Status}, nil
}

func TestTerminalCommitReceiptFollowsBackendAndAcceptedDoesNotUseIt(t *testing.T) {
	base := newBackend()
	backend := &terminalBackend{fixtureBackend: base, gate: make(chan struct{})}
	h := newHarness(t, backend, testLimits())
	s := h.stream(t, "worker-01")
	hello(t, s, "worker-01")
	o := offer(t, "worker-01")
	exitCode := int64(0)
	e := proto.Clone(o.Envelope).(*agentv2.TaskEnvelope)
	e.MessageId, _ = newUUID()
	frame := &gw.WorkerFrame{Body: &gw.WorkerFrame_Task{Task: &agentv2.WorkerTaskMessage{Envelope: e,
		Body: &agentv2.WorkerTaskMessage_TerminalReport{TerminalReport: &agentv2.TerminalReport{Status: agentv2.TerminalStatus_SUCCEEDED, ExitCode: &exitCode}}}}}
	if s.Send(frame) != nil {
		t.Fatal("terminal send failed")
	}
	if backend.calls != 0 {
		t.Fatal("receipt raced ahead of backend")
	}
	close(backend.gate)
	got, err := s.Recv()
	receipt := got.GetTask().GetTerminalCommitted()
	if err != nil || receipt == nil || receipt.ReportMessageId != e.MessageId || receipt.Status != agentv2.TerminalStatus_SUCCEEDED {
		t.Fatalf("receipt=%v err=%v", receipt, err)
	}
	if backend.calls != 1 {
		t.Fatal("terminal did not reach backend")
	}
	ack := accepted(o)
	if s.Send(ack) != nil {
		t.Fatal("accepted send failed")
	}
	got, err = s.Recv()
	if err != nil || got.GetAcceptedCommitted() == nil || backend.calls != 1 {
		t.Fatal("TaskAccepted entered terminal path")
	}
}

func TestUnsupportedTaskBodyStillFailsBeforeBackend(t *testing.T) {
	base := newBackend()
	backend := &terminalBackend{fixtureBackend: base}
	h := newHarness(t, backend, testLimits())
	s := h.stream(t, "worker-01")
	hello(t, s, "worker-01")
	o := offer(t, "worker-01")
	e := proto.Clone(o.Envelope).(*agentv2.TaskEnvelope)
	e.MessageId, _ = newUUID()
	err := s.Send(&gw.WorkerFrame{Body: &gw.WorkerFrame_Task{Task: &agentv2.WorkerTaskMessage{Envelope: e,
		Body: nil}}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.Recv()
	expectStatus(t, s, codes.Unimplemented, "GATEWAY_TASK_BODY_UNSUPPORTED")
	if backend.calls != 0 {
		t.Fatal("unsupported body reached terminal backend")
	}
}
