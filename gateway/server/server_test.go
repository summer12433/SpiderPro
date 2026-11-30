package server

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"crawler-platform/contracts/gateway/identity"
	agentv2 "crawler-platform/contracts/gen/agent/v2"
	gw "crawler-platform/contracts/gen/gateway/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TEST ONLY: simulated backend commit boundary. No PG/Redis or disk durability.
type fixtureBackend struct {
	queues         map[string]chan *agentv2.MasterTaskMessage
	active         atomic.Int64
	calls          atomic.Int64
	mu             sync.Mutex
	seen           map[string]string
	commitGate     <-chan struct{}
	entered        chan struct{}
	acceptError    error
	nextError      error
	invalidOutcome bool
	exhausted      bool
	helloGate      <-chan struct{}
	helloEntered   chan struct{}
	helloError     error
	helloCalls     atomic.Int64
}

func newBackend() *fixtureBackend {
	return &fixtureBackend{queues: map[string]chan *agentv2.MasterTaskMessage{
		"worker-01": make(chan *agentv2.MasterTaskMessage, 4), "worker-02": make(chan *agentv2.MasterTaskMessage, 4)}, seen: make(map[string]string)}
}
func (b *fixtureBackend) NextOffer(ctx context.Context, p identity.Principal) (*agentv2.MasterTaskMessage, error) {
	b.active.Add(1)
	defer b.active.Add(-1)
	if b.nextError != nil {
		return nil, b.nextError
	}
	if b.exhausted {
		return nil, io.EOF
	}
	select {
	case m := <-b.queues[p.WorkerID]:
		return m, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
func (b *fixtureBackend) RecordHello(ctx context.Context, _ identity.Principal, _, _ string) error {
	b.helloCalls.Add(1)
	if b.helloEntered != nil {
		select {
		case b.helloEntered <- struct{}{}:
		default:
		}
	}
	if b.helloGate != nil {
		select {
		case <-b.helloGate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return b.helloError
}

func (b *fixtureBackend) Accept(ctx context.Context, p identity.Principal, m *agentv2.WorkerTaskMessage) (Acceptance, error) {
	b.calls.Add(1)
	if b.entered != nil {
		select {
		case b.entered <- struct{}{}:
		default:
		}
	}
	if b.commitGate != nil {
		select {
		case <-b.commitGate:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	if b.acceptError != nil {
		return 0, b.acceptError
	}
	if p.WorkerID != m.Envelope.WorkerId {
		return 0, errors.New("test-identity-mismatch")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if old, ok := b.seen[m.Envelope.DispatchId]; ok {
		if old != m.Envelope.MessageId {
			return 0, errors.New("synthetic-conflict")
		}
		return Duplicate, nil
	}
	if b.invalidOutcome {
		return 0, nil
	}
	b.seen[m.Envelope.DispatchId] = m.Envelope.MessageId
	return Accepted, nil
}

func (b *fixtureBackend) CommitStarted(_ context.Context, p identity.Principal, m *agentv2.WorkerTaskMessage) error {
	b.calls.Add(1)
	if m == nil || m.GetTaskStarted() == nil || p.WorkerID != m.Envelope.WorkerId {
		return errors.New("test-started-invalid")
	}
	return nil
}

func (b *fixtureBackend) CommitDataBatch(_ context.Context, p identity.Principal, m *agentv2.WorkerTaskMessage) (DataCommit, error) {
	if m == nil || m.GetDataBatch() == nil || p.WorkerID != m.Envelope.WorkerId || len(m.GetDataBatch().Records) != 1 {
		return DataCommit{}, errors.New("test-data-batch-invalid")
	}
	through := uint64(0)
	return DataCommit{CommitID: "00000000-0000-4000-8000-0000000000bb", Stream: m.GetDataBatch().Stream,
		AckThrough: &through, BoundarySHA256: m.GetDataBatch().Records[0].Sha256}, nil
}

func (b *fixtureBackend) CommitTerminal(_ context.Context, p identity.Principal, m *agentv2.WorkerTaskMessage) (TerminalCommit, error) {
	report := m.GetTerminalReport()
	if report == nil || p.WorkerID != m.Envelope.WorkerId {
		return TerminalCommit{}, errors.New("test-terminal-invalid")
	}
	return TerminalCommit{CommitID: "00000000-0000-4000-8000-000000000091", Status: report.Status}, nil
}

type harness struct {
	server      *grpc.Server
	gateway     *Gateway
	address     string
	clients     map[string]gw.AgentGatewayClient
	connections map[string]*grpc.ClientConn
	backend     Backend
	control     *ControlBus
}

func newHarness(t *testing.T, b Backend, limits Limits) *harness {
	t.Helper()
	ca, caKey, pool := testCA(t)
	serverCert := testCert(t, ca, caKey, "", true)
	certs := map[string]tls.Certificate{}
	registry := map[string][]string{}
	for _, worker := range []string{"worker-01", "worker-02"} {
		c := testCert(t, ca, caKey, worker, false)
		certs[worker] = c
		digest := sha256.Sum256(c.Certificate[0])
		registry[worker] = []string{hex.EncodeToString(digest[:])}
	}
	auth, err := identity.NewAuthenticator("workers.example.invalid", registry)
	if err != nil {
		t.Fatal("identity fixture rejected")
	}
	s, gateway, control, err := NewServerWithControl(auth, serverCert, pool, b, limits)
	if err != nil {
		t.Fatal("gRPC fixture config rejected")
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal("loopback binding failed")
	}
	done := make(chan error, 1)
	go func() { done <- s.Serve(listener) }()
	h := &harness{server: s, gateway: gateway, address: listener.Addr().String(), clients: map[string]gw.AgentGatewayClient{}, connections: map[string]*grpc.ClientConn{}, backend: b, control: control}
	for worker, c := range certs {
		conn, err := grpc.NewClient(h.address, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
			RootCAs: pool, Certificates: []tls.Certificate{c}, ServerName: "gateway.example.invalid", MinVersion: tls.VersionTLS12,
		})))
		if err != nil {
			t.Fatal("gRPC client creation failed")
		}
		h.clients[worker] = gw.NewAgentGatewayClient(conn)
		h.connections[worker] = conn
		t.Cleanup(func() { _ = conn.Close() })
	}
	t.Cleanup(func() {
		s.Stop()
		_ = listener.Close()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("server did not stop")
		}
		if tracked, ok := b.(*fixtureBackend); ok {
			deadline := time.Now().Add(3 * time.Second)
			for tracked.active.Load() != 0 && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			if tracked.active.Load() != 0 {
				t.Error("backend offer goroutine did not cancel")
			}
		}
	})
	return h
}
func testLimits() Limits {
	return Limits{HelloTimeout: time.Second, IdleTimeout: 5 * time.Second, MaxSessions: 4}
}
func (h *harness) stream(t *testing.T, worker string) gw.AgentGateway_ConnectClient {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	stream, err := h.clients[worker].Connect(ctx)
	if err != nil {
		t.Fatal("Connect failed")
	}
	return stream
}
func hello(t *testing.T, s gw.AgentGateway_ConnectClient, worker string) *gw.MasterHello {
	t.Helper()
	if err := s.Send(&gw.WorkerFrame{Body: &gw.WorkerFrame_Hello{Hello: &gw.WorkerHello{ProtocolVersion: ProtocolVersion, WorkerId: worker}}}); err != nil {
		t.Fatal("Hello send failed")
	}
	frame, err := s.Recv()
	if err != nil || frame.GetHello() == nil {
		t.Fatalf("Hello response failed: %v", err)
	}
	value := frame.GetHello()
	if value.WorkerId != worker || value.ProtocolVersion != ProtocolVersion || !uuidPattern.MatchString(value.ConnectionId) {
		t.Fatal("Hello response identity invalid")
	}
	return value
}
func expectStatus(t *testing.T, s gw.AgentGateway_ConnectClient, code codes.Code, reason string) {
	t.Helper()
	m, err := s.Recv()
	if m != nil && m.GetTask() != nil && m.GetTask().GetProtocolError() != nil {
		m, err = s.Recv()
	}
	if m != nil || status.Code(err) != code || status.Convert(err).Message() != reason {
		t.Fatalf("expected %s/%s, got %v", code, reason, err)
	}
}

func TestRejectedTaskEmitsBoundedProtocolErrorBeforeStatus(t *testing.T) {
	b := newBackend()
	h := newHarness(t, b, testLimits())
	s := h.stream(t, "worker-01")
	hello(t, s, "worker-01")
	message := accepted(offer(t, "worker-01"))
	message.GetTask().Envelope.ProtocolVersion = "crawler.agent.v1"
	if err := s.Send(message); err != nil {
		t.Fatal("task send failed", err)
	}
	frame, err := s.Recv()
	if err != nil || frame == nil || frame.GetTask() == nil || frame.GetTask().GetProtocolError() == nil {
		t.Fatalf("missing protocol error frame=%v err=%v", frame, err)
	}
	protocolError := frame.GetTask().GetProtocolError()
	if protocolError.Code != agentv2.ErrorCode_PROTOCOL_VERSION_UNSUPPORTED ||
		protocolError.Path != "/protocol_version" ||
		protocolError.RejectedMessageId != message.GetTask().Envelope.MessageId ||
		len(frame.GetTask().Envelope.LeaseToken) == 0 ||
		frame.GetTask().Envelope.LeaseToken == message.GetTask().Envelope.LeaseToken {
		t.Fatalf("protocol error leaked or mapped incorrectly: %v", protocolError)
	}
	expectStatus(t, s, codes.InvalidArgument, "GATEWAY_TASK_VERSION_INVALID")
}

func TestProtocolErrorDetailsMapsDurableRejectionsWithoutRawText(t *testing.T) {
	cases := []struct {
		reason string
		code   agentv2.ErrorCode
		path   string
	}{
		{"PG_MESSAGE_CONFLICT", agentv2.ErrorCode_MESSAGE_CONFLICT, "/message_id"},
		{"PG_TERMINAL_CONFLICT", agentv2.ErrorCode_TERMINAL_CONFLICT, "/terminal_report"},
		{"PG_ASSIGNMENT_STALE", agentv2.ErrorCode_LEASE_EXPIRED, "/lease_token"},
		{"PG_TASK_ADMISSION_REJECTED", agentv2.ErrorCode_TASK_INVALID, "/task_json"},
		{"PG_DIGEST_CONFLICT", agentv2.ErrorCode_DIGEST_MISMATCH, "/records"},
		{"PG_SEQUENCE_INVALID", agentv2.ErrorCode_SEQUENCE_INVALID, "/records"},
		{"GATEWAY_TASK_ID_INVALID", agentv2.ErrorCode_ID_INVALID, "/envelope"},
	}
	for _, test := range cases {
		t.Run(test.reason, func(t *testing.T) {
			code, path := protocolErrorDetails(errors.New(test.reason))
			if code != test.code || path != test.path {
				t.Fatalf("reason=%s code=%s path=%s", test.reason, code, path)
			}
		})
	}
	code, path := protocolErrorDetails(errors.New("postgres://secret-password synthetic driver detail"))
	if code != agentv2.ErrorCode_ERROR_UNSPECIFIED || path != "" {
		t.Fatalf("unknown error was not collapsed: code=%s path=%s", code, path)
	}
}

func TestControlBusAcceptsOnlyBoundDownstreamControlAndUnregisters(t *testing.T) {
	bus := newControlBus()
	writerCtx, writerCancel := context.WithCancel(context.Background())
	t.Cleanup(writerCancel)
	var mu sync.Mutex
	var frames []*gw.MasterFrame
	writer := newOutboundWriter(func(frame *gw.MasterFrame) error {
		mu.Lock()
		defer mu.Unlock()
		frames = append(frames, frame)
		return nil
	})
	go writer.run(writerCtx)
	unregister := bus.register("worker-01", "11111111-1111-4111-8111-111111111111", writer)
	o := offer(t, "worker-01")
	control := proto.Clone(o).(*agentv2.MasterTaskMessage)
	control.Body = &agentv2.MasterTaskMessage_CancelTask{CancelTask: &agentv2.CancelTask{ReasonCode: "USER_CANCELLED"}}
	if err := bus.SendTask(context.Background(), "worker-01", control); err != nil {
		t.Fatal(err)
	}
	if err := bus.SendTask(context.Background(), "worker-01", o); err == nil || code(err) != "GATEWAY_CONTROL_BODY_INVALID" {
		t.Fatalf("task offer was accepted by control bus: %v", err)
	}
	controlOther := proto.Clone(control).(*agentv2.MasterTaskMessage)
	controlOther.Envelope.WorkerId = "worker-02"
	if err := bus.SendTask(context.Background(), "worker-02", controlOther); err == nil || code(err) != "GATEWAY_CONTROL_SESSION_UNAVAILABLE" {
		t.Fatalf("wrong worker control result: %v", err)
	}
	unregister()
	if err := bus.SendTask(context.Background(), "worker-01", control); err == nil || code(err) != "GATEWAY_CONTROL_SESSION_UNAVAILABLE" {
		t.Fatalf("unregistered session remained writable: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(frames) != 1 || frames[0].GetTask().GetCancelTask() == nil {
		t.Fatalf("unexpected control frames=%d", len(frames))
	}
}

func TestLiveMTLSSessionReceivesDownstreamControlFrame(t *testing.T) {
	b := newBackend()
	h := newHarness(t, b, testLimits())
	s := h.stream(t, "worker-01")
	hello(t, s, "worker-01")
	o := offer(t, "worker-01")
	control := proto.Clone(o).(*agentv2.MasterTaskMessage)
	control.Body = &agentv2.MasterTaskMessage_LeaseRenew{LeaseRenew: &agentv2.LeaseRenew{LeaseSeconds: 30}}
	if err := h.control.SendTask(context.Background(), "worker-01", control); err != nil {
		t.Fatal(err)
	}
	frame, err := s.Recv()
	if err != nil || frame.GetTask() == nil || frame.GetTask().GetLeaseRenew() == nil || frame.GetTask().GetLeaseRenew().LeaseSeconds != 30 {
		t.Fatalf("live control frame missing frame=%v err=%v", frame, err)
	}
}

func code(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
func offer(t *testing.T, worker string) *agentv2.MasterTaskMessage {
	t.Helper()
	rid, _ := newUUID()
	aid, _ := newUUID()
	did, _ := newUUID()
	mid, _ := newUUID()
	e := &agentv2.TaskEnvelope{ProtocolVersion: "crawler.agent.v2", RunId: rid, AttemptId: aid, DispatchId: did, MessageId: mid,
		WorkerId: worker, FencingGeneration: proto.Uint64(1), LeaseToken: "synthetic-lease-not-a-real-credential", CreatedAt: timestamppb.Now()}
	raw, err := os.ReadFile("../../schemas/fixtures/task.valid.json")
	if err != nil {
		raw, err = os.ReadFile("../../../schemas/fixtures/task.valid.json")
	}
	if err != nil {
		t.Fatal("frozen task fixture missing")
	}
	var payload map[string]any
	if json.Unmarshal(raw, &payload) != nil {
		t.Fatal("frozen task fixture invalid")
	}
	payload["schema"] = "crawler.task.v2"
	payload["run_id"] = rid
	payload["attempt_id"] = aid
	payload["dispatch_id"] = did
	payload["message_id"] = did
	payload["worker_id"] = worker
	payload["fencing_generation"] = 1
	payload["lease_token"] = e.LeaseToken
	if selector, ok := payload["worker_selector"].(map[string]any); ok {
		selector["worker_id"] = worker
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		t.Fatal("fixture encoding failed")
	}
	return &agentv2.MasterTaskMessage{Envelope: e, Body: &agentv2.MasterTaskMessage_TaskOffer{TaskOffer: &agentv2.TaskOffer{TaskJson: encoded}}}
}
func accepted(o *agentv2.MasterTaskMessage) *gw.WorkerFrame {
	e := proto.Clone(o.Envelope).(*agentv2.TaskEnvelope)
	e.MessageId, _ = newUUID()
	return &gw.WorkerFrame{Body: &gw.WorkerFrame_Task{Task: &agentv2.WorkerTaskMessage{Envelope: e,
		Body: &agentv2.WorkerTaskMessage_TaskAccepted{TaskAccepted: &agentv2.TaskAccepted{WorkerId: e.WorkerId}}}}}
}

func TestRealMTLSGRPCStreamTwoWorkersOfferAcceptedReplayAndHeartbeat(t *testing.T) {
	b := newBackend()
	h := newHarness(t, b, testLimits())
	streams := map[string]gw.AgentGateway_ConnectClient{}
	for _, worker := range []string{"worker-01", "worker-02"} {
		streams[worker] = h.stream(t, worker)
		hello(t, streams[worker], worker)
	}
	for _, worker := range []string{"worker-01", "worker-02"} {
		s := streams[worker]
		o := offer(t, worker)
		b.queues[worker] <- o
		frame, err := s.Recv()
		if err != nil || frame.GetTask() == nil || !proto.Equal(frame.GetTask(), o) {
			t.Fatal("trusted offer was not delivered intact to target")
		}
		ack := accepted(o)
		for _, duplicate := range []bool{false, true} {
			if s.Send(ack) != nil {
				t.Fatal("TaskAccepted send failed")
			}
			frame, err = s.Recv()
			receipt := frame.GetAcceptedCommitted()
			if err != nil || receipt == nil || receipt.Duplicate != duplicate || receipt.ReportMessageId != ack.GetTask().Envelope.MessageId ||
				receipt.DispatchId != o.Envelope.DispatchId || receipt.RunId != o.Envelope.RunId || receipt.AttemptId != o.Envelope.AttemptId || receipt.FencingGeneration != 1 {
				t.Fatal("commit receipt binding failed")
			}
		}
		if s.Send(&gw.WorkerFrame{Body: &gw.WorkerFrame_Heartbeat{Heartbeat: &gw.Heartbeat{Seq: proto.Uint64(0)}}}) != nil {
			t.Fatal("heartbeat send failed")
		}
		frame, err = s.Recv()
		hb := frame.GetHeartbeatAck()
		if err != nil || hb == nil || hb.Seq == nil || *hb.Seq != 0 {
			t.Fatal("heartbeat zero presence lost")
		}
	}
	if b.calls.Load() != 4 {
		t.Fatal("every acceptance replay must reach durable backend, not memory-deduped by gateway")
	}
}

func TestHelloVersionIdentityUnknownAndOrderRejections(t *testing.T) {
	h := newHarness(t, newBackend(), testLimits())
	for _, test := range []struct {
		name   string
		frame  *gw.WorkerFrame
		code   codes.Code
		reason string
	}{
		{"missing_hello", &gw.WorkerFrame{Body: &gw.WorkerFrame_Heartbeat{Heartbeat: &gw.Heartbeat{Seq: proto.Uint64(0)}}}, codes.InvalidArgument, "GATEWAY_HELLO_REQUIRED"},
		{"wrong_version", &gw.WorkerFrame{Body: &gw.WorkerFrame_Hello{Hello: &gw.WorkerHello{ProtocolVersion: "crawler.gateway.v0", WorkerId: "worker-01"}}}, codes.FailedPrecondition, "GATEWAY_VERSION_UNSUPPORTED"},
		{"spoofed_worker", &gw.WorkerFrame{Body: &gw.WorkerFrame_Hello{Hello: &gw.WorkerHello{ProtocolVersion: ProtocolVersion, WorkerId: "worker-02"}}}, codes.PermissionDenied, "GATEWAY_WORKER_MISMATCH"},
		{"empty_frame", &gw.WorkerFrame{}, codes.InvalidArgument, "GATEWAY_HELLO_REQUIRED"},
	} {
		t.Run(test.name, func(t *testing.T) {
			s := h.stream(t, "worker-01")
			_ = s.Send(test.frame)
			expectStatus(t, s, test.code, test.reason)
		})
	}
	s := h.stream(t, "worker-01")
	_ = s.CloseSend()
	expectStatus(t, s, codes.InvalidArgument, "GATEWAY_HELLO_REQUIRED")
	s = h.stream(t, "worker-01")
	f := &gw.WorkerFrame{Body: &gw.WorkerFrame_Hello{Hello: &gw.WorkerHello{ProtocolVersion: ProtocolVersion, WorkerId: "worker-01"}}}
	f.GetHello().ProtoReflect().SetUnknown([]byte{0x98, 0x06, 1})
	_ = s.Send(f)
	expectStatus(t, s, codes.InvalidArgument, "GATEWAY_UNKNOWN_FIELD")
}

func TestDuplicateWorkerSessionLimitAndReconnect(t *testing.T) {
	limits := testLimits()
	limits.MaxSessions = 1
	h := newHarness(t, newBackend(), limits)
	first := h.stream(t, "worker-01")
	id := hello(t, first, "worker-01").ConnectionId
	duplicate := h.stream(t, "worker-01")
	_ = duplicate.Send(&gw.WorkerFrame{Body: &gw.WorkerFrame_Hello{Hello: &gw.WorkerHello{ProtocolVersion: ProtocolVersion, WorkerId: "worker-01"}}})
	expectStatus(t, duplicate, codes.AlreadyExists, "GATEWAY_WORKER_ALREADY_CONNECTED")
	second := h.stream(t, "worker-02")
	_ = second.Send(&gw.WorkerFrame{Body: &gw.WorkerFrame_Hello{Hello: &gw.WorkerHello{ProtocolVersion: ProtocolVersion, WorkerId: "worker-02"}}})
	expectStatus(t, second, codes.ResourceExhausted, "GATEWAY_SESSION_LIMIT")
	_ = first.CloseSend()
	if _, err := first.Recv(); err != io.EOF {
		t.Fatal("half-close did not release session")
	}
	reconnected := h.stream(t, "worker-01")
	if hello(t, reconnected, "worker-01").ConnectionId == id {
		t.Fatal("reconnect reused session identity")
	}
}

func TestCommittedReceiptWaitsForBackendAndDoesNotLeakFailure(t *testing.T) {
	gate := make(chan struct{})
	b := newBackend()
	b.commitGate = gate
	b.entered = make(chan struct{}, 1)
	h := newHarness(t, b, testLimits())
	s := h.stream(t, "worker-01")
	hello(t, s, "worker-01")
	_ = s.Send(accepted(offer(t, "worker-01")))
	select {
	case <-b.entered:
	case <-time.After(time.Second):
		t.Fatal("backend was not called")
	}
	type result struct {
		frame *gw.MasterFrame
		err   error
	}
	received := make(chan result, 1)
	go func() { f, e := s.Recv(); received <- result{f, e} }()
	select {
	case <-received:
		t.Fatal("receipt emitted before backend commit")
	case <-time.After(50 * time.Millisecond):
	}
	close(gate)
	select {
	case r := <-received:
		if r.err != nil || r.frame.GetAcceptedCommitted() == nil {
			t.Fatal("missing postcommit receipt")
		}
	case <-time.After(time.Second):
		t.Fatal("postcommit receipt timeout")
	}
}

func TestBackendErrorsAndInvalidOffersProduceNoReceiptOrSecret(t *testing.T) {
	for _, kind := range []string{"accept_error", "invalid_outcome", "next_error", "wrong_target_offer"} {
		t.Run(kind, func(t *testing.T) {
			b := newBackend()
			reason := "GATEWAY_BACKEND_FAILED"
			code := codes.Unavailable
			if kind == "accept_error" {
				b.acceptError = errors.New("synthetic-dsn-password-do-not-echo")
			}
			if kind == "invalid_outcome" {
				b.invalidOutcome = true
				reason = "GATEWAY_BACKEND_RESULT_INVALID"
				code = codes.Internal
			}
			if kind == "next_error" {
				b.nextError = errors.New("synthetic-queue-password-do-not-echo")
			}
			h := newHarness(t, b, testLimits())
			s := h.stream(t, "worker-01")
			hello(t, s, "worker-01")
			if kind == "wrong_target_offer" {
				b.queues["worker-01"] <- offer(t, "worker-02")
				reason = "GATEWAY_BACKEND_OFFER_INVALID"
				code = codes.Internal
			} else if kind != "next_error" {
				_ = s.Send(accepted(offer(t, "worker-01")))
			}
			expectStatus(t, s, code, reason)
		})
	}
}

func TestTaskEnvelopeAndUnsupportedBodiesFailBeforeBackend(t *testing.T) {
	b := newBackend()
	h := newHarness(t, b, testLimits())
	for _, test := range []struct {
		name   string
		change func(*agentv2.WorkerTaskMessage)
		code   codes.Code
		reason string
	}{
		{"wrong_worker", func(m *agentv2.WorkerTaskMessage) { m.Envelope.WorkerId = "worker-02" }, codes.PermissionDenied, "GATEWAY_WORKER_MISMATCH"},
		{"body_worker", func(m *agentv2.WorkerTaskMessage) { m.GetTaskAccepted().WorkerId = "worker-02" }, codes.PermissionDenied, "GATEWAY_WORKER_MISMATCH"},
		{"task_version", func(m *agentv2.WorkerTaskMessage) { m.Envelope.ProtocolVersion = "crawler.agent.v1" }, codes.InvalidArgument, "GATEWAY_TASK_VERSION_INVALID"},
		{"id_invalid", func(m *agentv2.WorkerTaskMessage) { m.Envelope.DispatchId = "invalid" }, codes.InvalidArgument, "GATEWAY_TASK_ID_INVALID"},
		{"fencing_absent", func(m *agentv2.WorkerTaskMessage) { m.Envelope.FencingGeneration = nil }, codes.InvalidArgument, "GATEWAY_TASK_FENCING_INVALID"},
		{"fencing_zero", func(m *agentv2.WorkerTaskMessage) { m.Envelope.FencingGeneration = proto.Uint64(0) }, codes.InvalidArgument, "GATEWAY_TASK_FENCING_INVALID"},
		{"timestamp_absent", func(m *agentv2.WorkerTaskMessage) { m.Envelope.CreatedAt = nil }, codes.InvalidArgument, "GATEWAY_TASK_ENVELOPE_INVALID"},
	} {
		t.Run(test.name, func(t *testing.T) {
			s := h.stream(t, "worker-01")
			hello(t, s, "worker-01")
			f := accepted(offer(t, "worker-01"))
			test.change(f.GetTask())
			_ = s.Send(f)
			expectStatus(t, s, test.code, test.reason)
		})
	}
	if b.calls.Load() != 0 {
		t.Fatal("invalid frames reached backend")
	}
}

func TestTaskStartedCommitsWithoutWireReceiptAndKeepsStreamLive(t *testing.T) {
	b := newBackend()
	h := newHarness(t, b, testLimits())
	s := h.stream(t, "worker-01")
	hello(t, s, "worker-01")
	o := offer(t, "worker-01")
	b.queues["worker-01"] <- o
	if frame, err := s.Recv(); err != nil || frame.GetTask() == nil {
		t.Fatalf("offer failed: frame=%v err=%v", frame, err)
	}
	ack := accepted(o)
	if err := s.Send(ack); err != nil {
		t.Fatal("accepted send failed")
	}
	if frame, err := s.Recv(); err != nil || frame.GetAcceptedCommitted() == nil {
		t.Fatalf("accepted receipt failed: frame=%v err=%v", frame, err)
	}
	startedEnvelope := proto.Clone(o.Envelope).(*agentv2.TaskEnvelope)
	startedEnvelope.MessageId, _ = newUUID()
	startedEnvelope.CreatedAt = timestamppb.Now()
	started := &gw.WorkerFrame{Body: &gw.WorkerFrame_Task{Task: &agentv2.WorkerTaskMessage{
		Envelope: startedEnvelope,
		Body:     &agentv2.WorkerTaskMessage_TaskStarted{TaskStarted: &agentv2.TaskStarted{}},
	}}}
	if err := s.Send(started); err != nil {
		t.Fatal("started send failed")
	}
	if err := s.Send(&gw.WorkerFrame{Body: &gw.WorkerFrame_Heartbeat{Heartbeat: &gw.Heartbeat{Seq: proto.Uint64(0)}}}); err != nil {
		t.Fatal("heartbeat send failed")
	}
	frame, err := s.Recv()
	if err != nil || frame.GetHeartbeatAck() == nil || b.calls.Load() != 2 {
		t.Fatalf("started did not commit without receipt: frame=%v err=%v backend_calls=%d", frame, err, b.calls.Load())
	}
}

func TestDataBatchDurableAckReceiptFollowsBackendCommit(t *testing.T) {
	b := newBackend()
	h := newHarness(t, b, testLimits())
	s := h.stream(t, "worker-01")
	hello(t, s, "worker-01")
	o := offer(t, "worker-01")
	b.queues["worker-01"] <- o
	if frame, err := s.Recv(); err != nil || frame.GetTask() == nil {
		t.Fatalf("offer failed: frame=%v err=%v", frame, err)
	}
	ack := accepted(o)
	if err := s.Send(ack); err != nil {
		t.Fatal("accepted send failed")
	}
	if frame, err := s.Recv(); err != nil || frame.GetAcceptedCommitted() == nil {
		t.Fatalf("accepted receipt failed: frame=%v err=%v", frame, err)
	}
	e := proto.Clone(o.Envelope).(*agentv2.TaskEnvelope)
	e.MessageId, _ = newUUID()
	data := []byte("line-0")
	sum := sha256.Sum256(data)
	batch := &agentv2.WorkerTaskMessage{Envelope: e, Body: &agentv2.WorkerTaskMessage_DataBatch{DataBatch: &agentv2.DataBatch{
		Stream:  agentv2.StreamKind_STDOUT,
		Records: []*agentv2.StreamRecord{{Seq: proto.Uint64(0), Data: data, Sha256: hex.EncodeToString(sum[:])}},
	}}}
	if err := s.Send(&gw.WorkerFrame{Body: &gw.WorkerFrame_Task{Task: batch}}); err != nil {
		t.Fatal("DataBatch send failed")
	}
	frame, err := s.Recv()
	ackReceipt := frame.GetTask().GetDurableAck()
	if err != nil || ackReceipt == nil || ackReceipt.Stream != agentv2.StreamKind_STDOUT || ackReceipt.AckThrough == nil ||
		*ackReceipt.AckThrough != 0 || ackReceipt.BoundarySha256 != hex.EncodeToString(sum[:]) {
		t.Fatalf("durable ack receipt=%v err=%v", ackReceipt, err)
	}
}

func TestHeartbeatPresenceAndSequenceAndRepeatedHello(t *testing.T) {
	h := newHarness(t, newBackend(), testLimits())
	for _, seq := range []*uint64{nil, proto.Uint64(1)} {
		s := h.stream(t, "worker-01")
		hello(t, s, "worker-01")
		_ = s.Send(&gw.WorkerFrame{Body: &gw.WorkerFrame_Heartbeat{Heartbeat: &gw.Heartbeat{Seq: seq}}})
		expectStatus(t, s, codes.InvalidArgument, "GATEWAY_HEARTBEAT_SEQUENCE_INVALID")
	}
	s := h.stream(t, "worker-01")
	hello(t, s, "worker-01")
	_ = s.Send(&gw.WorkerFrame{Body: &gw.WorkerFrame_Hello{Hello: &gw.WorkerHello{ProtocolVersion: ProtocolVersion, WorkerId: "worker-01"}}})
	expectStatus(t, s, codes.InvalidArgument, "GATEWAY_FRAME_UNEXPECTED")
}

func TestHelloIdleTimeoutAndFrameBound(t *testing.T) {
	limits := testLimits()
	limits.HelloTimeout = 80 * time.Millisecond
	limits.IdleTimeout = 120 * time.Millisecond
	h := newHarness(t, newBackend(), limits)
	s := h.stream(t, "worker-01")
	expectStatus(t, s, codes.DeadlineExceeded, "GATEWAY_HELLO_TIMEOUT")
	s = h.stream(t, "worker-01")
	hello(t, s, "worker-01")
	expectStatus(t, s, codes.DeadlineExceeded, "GATEWAY_IDLE_TIMEOUT")
	s = h.stream(t, "worker-01")
	_ = s.Send(&gw.WorkerFrame{Body: &gw.WorkerFrame_Hello{Hello: &gw.WorkerHello{ProtocolVersion: ProtocolVersion, WorkerId: strings.Repeat("x", MaxFrameBytes+1)}}})
	// The gRPC transport can write its own status before application Recv
	// returns. Its size-only diagnostic is not an application reason contract.
	frame, err := s.Recv()
	if frame != nil || status.Code(err) != codes.ResourceExhausted {
		t.Fatal("oversized frame was not rejected by the transport limit")
	}
}

func TestMetadataCannotOverrideTLSIdentity(t *testing.T) {
	h := newHarness(t, newBackend(), testLimits())
	ctx, cancel := context.WithTimeout(metadata.NewOutgoingContext(context.Background(), metadata.Pairs("x-worker-id", "worker-02")), 5*time.Second)
	defer cancel()
	s, err := h.clients["worker-01"].Connect(ctx)
	if err != nil {
		t.Fatal("Connect failed")
	}
	_ = s.Send(&gw.WorkerFrame{Body: &gw.WorkerFrame_Hello{Hello: &gw.WorkerHello{ProtocolVersion: ProtocolVersion, WorkerId: "worker-02"}}})
	expectStatus(t, s, codes.PermissionDenied, "GATEWAY_WORKER_MISMATCH")
}

type bareStream struct {
	grpc.BidiStreamingServer[gw.WorkerFrame, gw.MasterFrame]
}

func (bareStream) Context() context.Context { return context.Background() }
func TestMissingTLSPeerAndInvalidConfigAreRejected(t *testing.T) {
	g := &Gateway{}
	if err := g.Connect(bareStream{}); status.Code(err) != codes.Unauthenticated {
		t.Fatal("missing TLS accepted")
	}
	if _, err := NewServer(nil, tls.Certificate{}, nil, newBackend(), testLimits()); err == nil {
		t.Fatal("missing authenticator accepted")
	}
	auth, err := identity.NewAuthenticator("workers.example.invalid", map[string][]string{})
	if err != nil {
		t.Fatal("snapshot rejected")
	}
	var nilBackend *fixtureBackend
	if _, err := NewServer(auth, tls.Certificate{}, nil, nilBackend, testLimits()); err == nil {
		t.Fatal("typed nil backend accepted")
	}
}

func TestClientCancellationStopsBlockedBackendOffer(t *testing.T) {
	b := newBackend()
	h := newHarness(t, b, testLimits())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s, err := h.clients["worker-01"].Connect(ctx)
	if err != nil {
		t.Fatal("Connect failed")
	}
	hello(t, s, "worker-01")
	deadline := time.Now().Add(time.Second)
	for b.active.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if b.active.Load() == 0 {
		t.Fatal("blocked offer call was not actually started")
	}
	cancel()
	if _, err = s.Recv(); status.Code(err) != codes.Canceled {
		t.Fatal("client cancellation not propagated")
	}
	deadline = time.Now().Add(time.Second)
	for b.active.Load() != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if b.active.Load() != 0 {
		t.Fatal("backend did not observe cancellation")
	}
}

func TestStopSessionsEndsLiveStreamAndUnblocksGracefulStop(t *testing.T) {
	// GracefulStop never cancels stream contexts, so an idle-but-connected
	// Worker used to keep server shutdown blocked until the hard-stop timeout.
	// StopSessions must end the idle wait first; heartbeat traffic is not
	// required for the hang (only an open Connect stream).
	h := newHarness(t, &fixtureBackend{}, testLimits())
	stream := h.stream(t, "worker-01")
	hello(t, stream, "worker-01")
	started := time.Now()
	h.gateway.StopSessions()
	stopped := make(chan struct{})
	go func() {
		h.server.GracefulStop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("GracefulStop stayed blocked behind a live session")
	}
	_, recvErr := stream.Recv()
	if code := status.Code(recvErr); code != codes.Canceled && code != codes.Unavailable {
		t.Fatalf("expected Canceled/Unavailable after StopSessions, got %v", recvErr)
	}
	if elapsed := time.Since(started); elapsed > 3*time.Second {
		t.Fatalf("graceful stop took %s", elapsed)
	}
}

func TestOfferExhaustionDoesNotCloseLiveHeartbeatStream(t *testing.T) {
	b := newBackend()
	b.exhausted = true
	h := newHarness(t, b, testLimits())
	s := h.stream(t, "worker-01")
	hello(t, s, "worker-01")
	_ = s.Send(&gw.WorkerFrame{Body: &gw.WorkerFrame_Heartbeat{Heartbeat: &gw.Heartbeat{Seq: proto.Uint64(0)}}})
	f, err := s.Recv()
	if err != nil || f.GetHeartbeatAck() == nil {
		t.Fatal("exhausted offer source closed the live session")
	}
}

func testCA(t *testing.T) (*x509.Certificate, *ecdsa.PrivateKey, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal("CA key generation failed")
	}
	c := &x509.Certificate{SerialNumber: big.NewInt(1), IsCA: true, BasicConstraintsValid: true,
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature}
	raw, err := x509.CreateCertificate(rand.Reader, c, c, &key.PublicKey, key)
	if err != nil {
		t.Fatal("CA generation failed")
	}
	parsed, err := x509.ParseCertificate(raw)
	if err != nil {
		t.Fatal("CA parsing failed")
	}
	pool := x509.NewCertPool()
	pool.AddCert(parsed)
	return parsed, key, pool
}
func testCert(t *testing.T, ca *x509.Certificate, key *ecdsa.PrivateKey, worker string, server bool) tls.Certificate {
	t.Helper()
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal("leaf key failed")
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 120))
	if err != nil {
		t.Fatal("serial generation failed")
	}
	c := &x509.Certificate{SerialNumber: serial.Add(serial, big.NewInt(1)), NotBefore: time.Now().Add(-time.Minute),
		NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, BasicConstraintsValid: true}
	if server {
		c.DNSNames = []string{"gateway.example.invalid"}
		c.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	} else {
		uri, err := url.Parse("spiffe://workers.example.invalid/workers/" + worker)
		if err != nil {
			t.Fatal("URI fixture failed")
		}
		c.URIs = []*url.URL{uri}
		c.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	}
	raw, err := x509.CreateCertificate(rand.Reader, c, ca, &leafKey.PublicKey, key)
	if err != nil {
		t.Fatal("leaf generation failed")
	}
	return tls.Certificate{Certificate: [][]byte{raw}, PrivateKey: leafKey}
}

func TestSecondQueuedOfferWaitsUntilFirstTerminalCommitted(t *testing.T) {
	b := newBackend()
	h := newHarness(t, b, testLimits())
	s := h.stream(t, "worker-01")
	hello(t, s, "worker-01")

	o1 := offer(t, "worker-01")
	o2 := offer(t, "worker-01")
	b.queues["worker-01"] <- o1
	b.queues["worker-01"] <- o2

	f1, err := s.Recv()
	if err != nil || f1.GetTask() == nil || f1.GetTask().Envelope.DispatchId != o1.Envelope.DispatchId {
		t.Fatalf("first offer mismatch: err=%v frame=%v", err, f1)
	}
	if err := s.Send(accepted(o1)); err != nil {
		t.Fatalf("send accepted1: %v", err)
	}
	fAcc, err := s.Recv()
	if err != nil || fAcc.GetAcceptedCommitted() == nil || fAcc.GetAcceptedCommitted().DispatchId != o1.Envelope.DispatchId {
		t.Fatalf("expected accepted committed for o1, got err=%v frame=%v", err, fAcc)
	}
	// While o1 is active, o2 MUST NOT be pushed; heartbeat must still succeed cleanly.
	if err := s.Send(&gw.WorkerFrame{Body: &gw.WorkerFrame_Heartbeat{Heartbeat: &gw.Heartbeat{Seq: proto.Uint64(0)}}}); err != nil {
		t.Fatalf("send hb: %v", err)
	}
	fHb, err := s.Recv()
	if err != nil || fHb.GetHeartbeatAck() == nil || *fHb.GetHeartbeatAck().Seq != 0 {
		t.Fatalf("expected heartbeat ack while o1 in flight (o2 must stay queued), got err=%v frame=%v", err, fHb)
	}
	// Complete o1 -> TerminalCommitted -> o2 must immediately be delivered!
	term := &gw.WorkerFrame{Body: &gw.WorkerFrame_Task{Task: &agentv2.WorkerTaskMessage{
		Envelope: &agentv2.TaskEnvelope{
			ProtocolVersion: "crawler.agent.v2", MessageId: "22222222-2222-4222-8222-222222222222",
			RunId: o1.Envelope.RunId, AttemptId: o1.Envelope.AttemptId, DispatchId: o1.Envelope.DispatchId,
			WorkerId: "worker-01", LeaseToken: o1.Envelope.LeaseToken, FencingGeneration: proto.Uint64(1),
			CreatedAt: o1.Envelope.CreatedAt,
		},
		Body: &agentv2.WorkerTaskMessage_TerminalReport{TerminalReport: &agentv2.TerminalReport{
			Status: agentv2.TerminalStatus_SUCCEEDED, ExitCode: proto.Int64(0),
		}},
	}}}
	if err := s.Send(term); err != nil {
		t.Fatalf("send terminal1: %v", err)
	}
	var gotTerm, gotO2 bool
	for i := 0; i < 2; i++ {
		fr, err := s.Recv()
		if err != nil {
			t.Fatalf("recv after terminal1: %v", err)
		}
		if fr.GetTask() != nil && fr.GetTask().GetTerminalCommitted() != nil && fr.GetTask().Envelope.DispatchId == o1.Envelope.DispatchId {
			gotTerm = true
		} else if fr.GetTask() != nil && fr.GetTask().GetTaskOffer() != nil && fr.GetTask().Envelope.DispatchId == o2.Envelope.DispatchId {
			gotO2 = true
		}
	}
	if !gotTerm || !gotO2 {
		t.Fatalf("expected TerminalCommitted(o1) and queued TaskOffer(o2), gotTerm=%t gotO2=%t", gotTerm, gotO2)
	}
}
