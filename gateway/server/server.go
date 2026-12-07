// Package server implements Gateway v1 over mTLS. Storage/queue adapters are
// explicit trusted dependencies, not an implicit in-memory production backend.
package server

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"io"
	"log"
	"math"
	"reflect"
	"regexp"
	"sync"
	"time"
	"unicode/utf8"

	"crawler-platform/contracts/gateway/identity"
	agentv2 "crawler-platform/contracts/gen/agent/v2"
	controlv1 "crawler-platform/contracts/gen/control/v1"
	gw "crawler-platform/contracts/gen/gateway/v1"
	recoveryv1 "crawler-platform/contracts/gen/recovery/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const ProtocolVersion = "crawler.gateway.v1"
const MaxFrameBytes = 2 * 1024 * 1024

type Acceptance int

const (
	Accepted  Acceptance = 1
	Duplicate Acceptance = 2
)

// Backend must provide only validated, committed Outbox offers authorized for
// principal. NextOffer must block or return io.EOF, and honor ctx cancellation.
// Accept must independently check ALL run/attempt/dispatch/worker/token/lease/
// generation bindings, commit Inbox+accepted_at+audit, and only then return.
// No lease authority, persistence, replay ledger, or queue ACK lives in server.
// NextOffer and Accept can run concurrently: never share an exclusive SQL
// connection between them. No Redis XACK may follow TaskAccepted alone.
// A sent offer is not a queue ACK: the backend must retain/redeliver stable
// dispatch IDs across disconnects until the durable resolution allows XACK.
type Backend interface {
	NextOffer(context.Context, identity.Principal) (*agentv2.MasterTaskMessage, error)
	Accept(context.Context, identity.Principal, *agentv2.WorkerTaskMessage) (Acceptance, error)
	// CommitStarted persists the TaskStarted state transition. TaskStarted has
	// no wire receipt; returning from this method is the only success boundary.
	CommitStarted(context.Context, identity.Principal, *agentv2.WorkerTaskMessage) error
	// CommitDataBatch persists records before the caller emits DurableAck. A nil
	// AckThrough means the committed index still has a hole and no ack is sent.
	CommitDataBatch(context.Context, identity.Principal, *agentv2.WorkerTaskMessage) (DataCommit, error)
	// CommitTerminal persists a terminal resolution before any queue ACK. Its
	// result is not proof that Redis XACK succeeded.
	CommitTerminal(context.Context, identity.Principal, *agentv2.WorkerTaskMessage) (TerminalCommit, error)
	// Commit identity admission/session/audit before MasterHello. A send failure
	// afterwards may leave a valid admission record, not proof the peer got it.
	RecordHello(context.Context, identity.Principal, string, string) error
}

// PresenceBackend is an optional durable presence surface.  The task stream
// remains usable with connection-free test backends, while the production PG
// backend records online/heartbeat/offline transitions without giving the
// worker any database access.
type PresenceBackend interface {
	MarkWorkerHeartbeat(context.Context, identity.Principal, string, uint64) error
	MarkWorkerOffline(context.Context, string, string) error
}

// ControlBus is the single-writer bridge for durable control messages.  It is
// intentionally separate from Backend: PG commits the state transition, then
// the caller may submit a CancelTask/LeaseRenew frame to the currently
// authenticated Worker session.  A missing session never creates a fake ACK.
type ControlBus struct {
	mu       sync.RWMutex
	sessions map[string]*controlSession
}

type controlSession struct {
	worker       string
	connectionID string
	writer       *outboundWriter
}

func resetTimer(timer *time.Timer, duration time.Duration) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	timer.Reset(duration)
}

type outboundWriter struct {
	send    func(*gw.MasterFrame) error
	queue   chan outboundItem
	stopped chan struct{}
	errMu   sync.Mutex
	failure error
}

type outboundItem struct {
	frame *gw.MasterFrame
	done  chan error
}

var errOutboundQueueFull = errors.New("GATEWAY_OUTBOUND_QUEUE_FULL")

const outboundQueueCapacity = 256
const maxAllowedConcurrentOffers = 16

func newOutboundWriter(send func(*gw.MasterFrame) error) *outboundWriter {
	return &outboundWriter{
		send:    send,
		queue:   make(chan outboundItem, outboundQueueCapacity),
		stopped: make(chan struct{}),
	}
}

func (w *outboundWriter) Send(frame *gw.MasterFrame) error {
	return w.enqueue(outboundItem{frame: frame})
}

func (w *outboundWriter) SendAndWait(ctx context.Context, frame *gw.MasterFrame) error {
	if ctx == nil {
		ctx = context.Background()
	}
	done := make(chan error, 1)
	if err := w.enqueue(outboundItem{frame: frame, done: done}); err != nil {
		return err
	}
	select {
	case err := <-done:
		return err
	case <-w.stopped:
		select {
		case err := <-done:
			return err
		default:
		}
		w.errMu.Lock()
		err := w.failure
		w.errMu.Unlock()
		if err != nil {
			return err
		}
		return context.Canceled
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *outboundWriter) enqueue(item outboundItem) error {
	if item.frame == nil {
		return errors.New("GATEWAY_OUTBOUND_FRAME_INVALID")
	}
	w.errMu.Lock()
	defer w.errMu.Unlock()
	if w.failure != nil {
		return w.failure
	}
	select {
	case w.queue <- item:
		return nil
	default:
		return errOutboundQueueFull
	}
}

func (w *outboundWriter) run(ctx context.Context) {
	defer close(w.stopped)
	for {
		select {
		case <-ctx.Done():
			w.failAndDrain(ctx.Err())
			return
		case item := <-w.queue:
			err := w.send(item.frame)
			if item.done != nil {
				item.done <- err
			}
			if err != nil {
				w.failAndDrain(err)
				return
			}
		}
	}
}

func (w *outboundWriter) failAndDrain(err error) {
	if err == nil {
		err = context.Canceled
	}
	w.errMu.Lock()
	if w.failure == nil {
		w.failure = err
	}
	failure := w.failure
	for {
		select {
		case item := <-w.queue:
			if item.done != nil {
				item.done <- failure
			}
		default:
			w.errMu.Unlock()
			return
		}
	}
}

type ControlError struct{ Code string }

func (e *ControlError) Error() string { return e.Code }

func newControlBus() *ControlBus {
	return &ControlBus{sessions: make(map[string]*controlSession)}
}

func (b *ControlBus) register(worker, connectionID string, writer *outboundWriter) func() {
	if b == nil || worker == "" || connectionID == "" || writer == nil {
		return func() {}
	}
	b.mu.Lock()
	b.sessions[worker] = &controlSession{worker: worker, connectionID: connectionID, writer: writer}
	b.mu.Unlock()
	return func() {
		b.mu.Lock()
		if current, ok := b.sessions[worker]; ok && current.connectionID == connectionID {
			delete(b.sessions, worker)
		}
		b.mu.Unlock()
	}
}

// SendTask sends only a validated downstream control body.  TaskOffer and
// receipts cannot be injected through this bridge, and the envelope must bind
// to the target Worker before the frame reaches the single writer.
func (b *ControlBus) SendTask(ctx context.Context, worker string, task *agentv2.MasterTaskMessage) error {
	if b == nil || task == nil || task.Envelope == nil || worker == "" {
		return &ControlError{Code: "GATEWAY_CONTROL_FRAME_INVALID"}
	}
	if task.GetCancelTask() == nil && task.GetLeaseRenew() == nil {
		return &ControlError{Code: "GATEWAY_CONTROL_BODY_INVALID"}
	}
	if err := ValidateEnvelope(task.Envelope, worker); err != nil {
		return &ControlError{Code: "GATEWAY_CONTROL_FRAME_INVALID"}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.RLock()
	session := b.sessions[worker]
	b.mu.RUnlock()
	if session == nil {
		return &ControlError{Code: "GATEWAY_CONTROL_SESSION_UNAVAILABLE"}
	}
	if err := session.writer.SendAndWait(ctx, &gw.MasterFrame{Body: &gw.MasterFrame_Task{Task: task}}); err != nil {
		if errors.Is(err, errOutboundQueueFull) {
			return &ControlError{Code: "GATEWAY_CONTROL_SESSION_BUSY"}
		}
		if ctx != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		return &ControlError{Code: "GATEWAY_CONTROL_SEND_FAILED"}
	}
	return nil
}

type TerminalCommit struct {
	CommitID  string
	Status    agentv2.TerminalStatus
	Duplicate bool
}

type DataCommit struct {
	CommitID       string
	Stream         agentv2.StreamKind
	AckThrough     *uint64
	BoundarySHA256 string
}

type Limits struct {
	HelloTimeout        time.Duration
	IdleTimeout         time.Duration
	MaxSessions         int
	MaxConcurrentOffers int
}

func DefaultLimits() Limits {
	return Limits{HelloTimeout: 10 * time.Second, IdleTimeout: 90 * time.Second, MaxSessions: 256, MaxConcurrentOffers: 1}
}

type Gateway struct {
	gw.UnimplementedAgentGatewayServer
	recoveryv1.UnimplementedArchiveRecoveryServer
	controlv1.UnimplementedExecutionControlServer
	auth        *identity.Authenticator
	backend     Backend
	limits      Limits
	control     *ControlBus
	sessionCtx  context.Context
	sessionStop context.CancelFunc
	mu          sync.Mutex
	active      map[string]struct{}
	rebinds     map[string]int
	rebindTotal int
}

// NewServer installs mandatory TLS credentials, bounded frame sizes, and only
// the v1 service and optional terminal archive recovery. Pass a RAW TCP listener to Serve, not identity.Listen (that
// would wrap TLS twice). No insecure, reflection, or testing backend default.
func NewServer(auth *identity.Authenticator, certificate tls.Certificate, roots *x509.CertPool,
	backend Backend, limits Limits) (*grpc.Server, error) {
	server, _, err := newServer(auth, certificate, roots, backend, limits, nil)
	return server, err
}

// NewServerWithControl is the daemon composition path.  NewServer remains a
// compatibility constructor for tests and callers that do not need a
// downstream control bus.
func NewServerWithControl(auth *identity.Authenticator, certificate tls.Certificate, roots *x509.CertPool,
	backend Backend, limits Limits) (*grpc.Server, *Gateway, *ControlBus, error) {
	control := newControlBus()
	server, gateway, err := newServer(auth, certificate, roots, backend, limits, control)
	if err != nil {
		return nil, nil, nil, err
	}
	return server, gateway, control, nil
}

func newServer(auth *identity.Authenticator, certificate tls.Certificate, roots *x509.CertPool,
	backend Backend, limits Limits, control *ControlBus) (*grpc.Server, *Gateway, error) {
	if auth == nil || backend == nil || isNil(backend) || limits.HelloTimeout <= 0 ||
		limits.IdleTimeout <= 0 || limits.MaxSessions < 1 || limits.MaxSessions > 10000 ||
		limits.MaxConcurrentOffers < 0 || limits.MaxConcurrentOffers > maxAllowedConcurrentOffers {
		return nil, nil, &identity.Error{Code: "GATEWAY_CONFIG_INVALID"}
	}
	if limits.MaxConcurrentOffers == 0 {
		limits.MaxConcurrentOffers = 1
	}
	tlsConfig, err := auth.ServerTLSConfig(certificate, roots)
	if err != nil {
		return nil, nil, err
	}
	// sessionCtx ends live Connect handlers before gRPC GracefulStop waits on
	// them; stream.Context() alone never fires during a graceful server stop,
	// which previously wedged shutdown until the hard-stop timeout.
	sessionCtx, sessionStop := context.WithCancel(context.Background())
	service := &Gateway{auth: auth, backend: backend, limits: limits, control: control,
		sessionCtx: sessionCtx, sessionStop: sessionStop, active: make(map[string]struct{})}
	s := grpc.NewServer(grpc.Creds(credentials.NewTLS(tlsConfig)),
		grpc.MaxRecvMsgSize(MaxFrameBytes), grpc.MaxSendMsgSize(MaxFrameBytes), grpc.MaxHeaderListSize(16*1024))
	gw.RegisterAgentGatewayServer(s, service)
	if archive, ok := backend.(ArchiveBackend); ok && !isNil(archive) {
		recoveryv1.RegisterArchiveRecoveryServer(s, service)
	}
	if controls, ok := backend.(ExecutionControlBackend); ok && !isNil(controls) {
		controlv1.RegisterExecutionControlServer(s, service)
	}
	return s, service, nil
}

// StopSessions cancels the idle wait of every live Connect handler. In-flight
// backend commits run to completion; only handlers blocked between frames
// return, so gRPC GracefulStop can finish inside its bounded window.
func (s *Gateway) StopSessions() {
	if s != nil && s.sessionStop != nil {
		s.sessionStop()
	}
}

func isNil(value any) bool {
	v := reflect.ValueOf(value)
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Map, reflect.Func, reflect.Slice, reflect.Chan:
		return v.IsNil()
	}
	return false
}

func (s *Gateway) Connect(stream grpc.BidiStreamingServer[gw.WorkerFrame, gw.MasterFrame]) error {
	p, ok := peer.FromContext(stream.Context())
	if !ok {
		return rpcError(codes.Unauthenticated, "GATEWAY_TLS_REQUIRED")
	}
	tlsPeer, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok {
		return rpcError(codes.Unauthenticated, "GATEWAY_TLS_REQUIRED")
	}
	principal, err := s.auth.AuthenticateTLSState(tlsPeer.State)
	if err != nil {
		return rpcError(codes.Unauthenticated, "GATEWAY_IDENTITY_REJECTED")
	}
	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()
	writer := newOutboundWriter(stream.Send)
	go writer.run(ctx)
	incoming := receive(ctx, stream)
	timer := time.NewTimer(s.limits.HelloTimeout)
	defer timer.Stop()
	var hello *gw.WorkerHello
	select {
	case frame := <-incoming:
		if frame.err == io.EOF {
			return rpcError(codes.InvalidArgument, "GATEWAY_HELLO_REQUIRED")
		}
		if frame.err != nil {
			return receiveError(frame.err)
		}
		if unknown(frame.message) {
			return rpcError(codes.InvalidArgument, "GATEWAY_UNKNOWN_FIELD")
		}
		hello = frame.message.GetHello()
		if hello == nil {
			return rpcError(codes.InvalidArgument, "GATEWAY_HELLO_REQUIRED")
		}
	case <-timer.C:
		return rpcError(codes.DeadlineExceeded, "GATEWAY_HELLO_TIMEOUT")
	case <-s.sessionCtx.Done():
		return status.FromContextError(s.sessionCtx.Err()).Err()
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	}
	if hello.ProtocolVersion != ProtocolVersion {
		return rpcError(codes.FailedPrecondition, "GATEWAY_VERSION_UNSUPPORTED")
	}
	if hello.WorkerId != principal.WorkerID {
		return rpcError(codes.PermissionDenied, "GATEWAY_WORKER_MISMATCH")
	}
	if err := s.acquire(principal.WorkerID); err != nil {
		return err
	}
	defer s.release(principal.WorkerID)
	connectionID, err := newUUID()
	if err != nil {
		return rpcError(codes.Internal, "GATEWAY_SESSION_FAILED")
	}
	helloCtx, helloDone := context.WithTimeout(ctx, s.limits.HelloTimeout)
	err = s.backend.RecordHello(helloCtx, principal, connectionID, ProtocolVersion)
	helloDone()
	if err != nil {
		return rpcError(codes.Unavailable, "GATEWAY_HELLO_AUDIT_FAILED")
	}
	presence, hasPresence := s.backend.(PresenceBackend)
	if hasPresence {
		// RecordHello commits the ONLINE transition in the same PG transaction
		// as the append-only session/audit row.  Every exit after this point
		// must make a best-effort durable OFFLINE transition for this connection.
		defer func() {
			offlineCtx, offlineCancel := context.WithTimeout(context.Background(), s.limits.HelloTimeout)
			defer offlineCancel()
			_ = presence.MarkWorkerOffline(offlineCtx, principal.WorkerID, connectionID)
		}()
	}
	if err := writer.SendAndWait(ctx, &gw.MasterFrame{Body: &gw.MasterFrame_Hello{Hello: &gw.MasterHello{
		ProtocolVersion: ProtocolVersion, WorkerId: principal.WorkerID, ConnectionId: connectionID,
	}}}); err != nil {
		return rpcError(codes.Unavailable, "GATEWAY_SEND_FAILED")
	}
	if s.control != nil {
		// Register only after MasterHello is on the single writer, so a
		// control-plane caller can never overtake session admission.
		unregisterControl := s.control.register(principal.WorkerID, connectionID, writer)
		defer unregisterControl()
	}
	maxOffers := s.limits.MaxConcurrentOffers
	if maxOffers < 1 {
		maxOffers = 1
	}
	offerReady := make(chan struct{}, maxOffers)
	for i := 0; i < maxOffers; i++ {
		offerReady <- struct{}{}
	}
	offers := pacedOfferLoop(ctx, s.backend, principal, offerReady)
	idle := time.NewTimer(s.limits.IdleTimeout)
	defer idle.Stop()
	var nextSeq uint64
	inFlight := make(map[string]struct{}, maxOffers)
	for {
		select {
		case <-s.sessionCtx.Done():
			return status.FromContextError(s.sessionCtx.Err()).Err()
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case <-idle.C:
			return rpcError(codes.DeadlineExceeded, "GATEWAY_IDLE_TIMEOUT")
		case offered := <-offers:
			resetTimer(idle, s.limits.IdleTimeout)
			if offered.err != nil {
				log.Printf("GATEWAY_OFFER_ERROR %v", offered.err)
				return rpcError(codes.Unavailable, "GATEWAY_BACKEND_FAILED")
			}
			message := offered.message
			if message == nil || unknown(message) || message.GetTaskOffer() == nil ||
				len(message.GetTaskOffer().TaskJson) == 0 || len(message.GetTaskOffer().TaskJson) > 1024*1024 ||
				ValidateEnvelope(message.Envelope, principal.WorkerID) != nil {
				return rpcError(codes.Internal, "GATEWAY_BACKEND_OFFER_INVALID")
			}
			if _, dup := inFlight[message.Envelope.DispatchId]; dup {
				select {
				case offerReady <- struct{}{}:
				default:
				}
				continue
			}
			inFlight[message.Envelope.DispatchId] = struct{}{}
			if err := writer.Send(&gw.MasterFrame{Body: &gw.MasterFrame_Task{Task: message}}); err != nil {
				return rpcError(codes.Unavailable, "GATEWAY_SEND_FAILED")
			}
		case received := <-incoming:
			resetTimer(idle, s.limits.IdleTimeout)
			if received.err != nil {
				return receiveError(received.err)
			}
			frame := received.message
			if unknown(frame) {
				return rpcError(codes.InvalidArgument, "GATEWAY_UNKNOWN_FIELD")
			}
			switch body := frame.Body.(type) {
			case *gw.WorkerFrame_Heartbeat:
				if body.Heartbeat == nil || body.Heartbeat.Seq == nil || *body.Heartbeat.Seq != nextSeq || nextSeq > math.MaxInt64 {
					return rpcError(codes.InvalidArgument, "GATEWAY_HEARTBEAT_SEQUENCE_INVALID")
				}
				if hasPresence {
					heartbeatCtx, heartbeatCancel := context.WithTimeout(ctx, s.limits.IdleTimeout)
					err := presence.MarkWorkerHeartbeat(heartbeatCtx, principal, connectionID, nextSeq)
					heartbeatCancel()
					if err != nil {
						return rpcError(codes.Unavailable, "GATEWAY_PRESENCE_FAILED")
					}
				}
				ack := &gw.MasterFrame{Body: &gw.MasterFrame_HeartbeatAck{HeartbeatAck: &gw.HeartbeatAck{Seq: proto.Uint64(nextSeq)}}}
				nextSeq++
				if err := writer.Send(ack); err != nil {
					return rpcError(codes.Unavailable, "GATEWAY_SEND_FAILED")
				}
			case *gw.WorkerFrame_Task:
				message := body.Task
				if message == nil {
					return rpcError(codes.InvalidArgument, "GATEWAY_TASK_REQUIRED")
				}
				if err := ValidateEnvelope(message.Envelope, principal.WorkerID); err != nil {
					return rejectTask(writer, principal.WorkerID, message, err, status.Code(err), status.Convert(err).Message())
				}
				switch {
				case message.GetTaskAccepted() != nil:
					accepted := message.GetTaskAccepted()
					if accepted.WorkerId != principal.WorkerID {
						return rejectTask(writer, principal.WorkerID, message, rpcError(codes.PermissionDenied, "GATEWAY_WORKER_MISMATCH"), codes.PermissionDenied, "GATEWAY_WORKER_MISMATCH")
					}
					commitContext, finishCommit := context.WithTimeout(ctx, s.limits.IdleTimeout)
					outcome, err := s.backend.Accept(commitContext, principal, message)
					finishCommit()
					if err != nil {
						return rejectTask(writer, principal.WorkerID, message, err, codes.Unavailable, "GATEWAY_BACKEND_FAILED")
					}
					if outcome != Accepted && outcome != Duplicate {
						return rejectTask(writer, principal.WorkerID, message, errors.New("GATEWAY_BACKEND_RESULT_INVALID"), codes.Internal, "GATEWAY_BACKEND_RESULT_INVALID")
					}
					e := message.Envelope
					receipt := &gw.AcceptedCommitted{ReportMessageId: e.MessageId, DispatchId: e.DispatchId,
						RunId: e.RunId, AttemptId: e.AttemptId, FencingGeneration: e.GetFencingGeneration(), Duplicate: outcome == Duplicate}
					if err := writer.Send(&gw.MasterFrame{Body: &gw.MasterFrame_AcceptedCommitted{AcceptedCommitted: receipt}}); err != nil {
						return rpcError(codes.Unavailable, "GATEWAY_SEND_FAILED")
					}
				case message.GetTaskStarted() != nil:
					commitContext, finishCommit := context.WithTimeout(ctx, s.limits.IdleTimeout)
					err := s.backend.CommitStarted(commitContext, principal, message)
					finishCommit()
					if err != nil {
						return rejectTask(writer, principal.WorkerID, message, err, codes.Unavailable, "GATEWAY_BACKEND_FAILED")
					}
				case message.GetDataBatch() != nil:
					commitContext, finishCommit := context.WithTimeout(ctx, s.limits.IdleTimeout)
					committed, err := s.backend.CommitDataBatch(commitContext, principal, message)
					finishCommit()
					if err != nil {
						return rejectTask(writer, principal.WorkerID, message, err, codes.Unavailable, "GATEWAY_BACKEND_FAILED")
					}
					if committed.CommitID == "" || committed.Stream == agentv2.StreamKind_STREAM_UNSPECIFIED {
						return rejectTask(writer, principal.WorkerID, message, errors.New("GATEWAY_BACKEND_RESULT_INVALID"), codes.Internal, "GATEWAY_BACKEND_RESULT_INVALID")
					}
					if committed.AckThrough != nil {
						if committed.BoundarySHA256 == "" {
							return rejectTask(writer, principal.WorkerID, message, errors.New("GATEWAY_BACKEND_RESULT_INVALID"), codes.Internal, "GATEWAY_BACKEND_RESULT_INVALID")
						}
						ackEnvelope := &agentv2.TaskEnvelope{ProtocolVersion: "crawler.agent.v2", MessageId: committed.CommitID,
							RunId: message.Envelope.RunId, AttemptId: message.Envelope.AttemptId, DispatchId: message.Envelope.DispatchId,
							WorkerId: principal.WorkerID, LeaseToken: message.Envelope.LeaseToken,
							FencingGeneration: message.Envelope.FencingGeneration, CreatedAt: timestamppb.Now()}
						ack := &agentv2.DurableAck{Stream: committed.Stream, AckThrough: committed.AckThrough, BoundarySha256: committed.BoundarySHA256}
						if ValidateEnvelope(ackEnvelope, principal.WorkerID) != nil {
							return rejectTask(writer, principal.WorkerID, message, errors.New("GATEWAY_BACKEND_RESULT_INVALID"), codes.Internal, "GATEWAY_BACKEND_RESULT_INVALID")
						}
						if err := writer.Send(&gw.MasterFrame{Body: &gw.MasterFrame_Task{Task: &agentv2.MasterTaskMessage{
							Envelope: ackEnvelope, Body: &agentv2.MasterTaskMessage_DurableAck{DurableAck: ack},
						}}}); err != nil {
							return rpcError(codes.Unavailable, "GATEWAY_SEND_FAILED")
						}
					}
				case message.GetTerminalReport() != nil:
					terminal := message.GetTerminalReport()
					if terminal.Status == agentv2.TerminalStatus_TERMINAL_UNSPECIFIED {
						return rejectTask(writer, principal.WorkerID, message, rpcError(codes.InvalidArgument, "GATEWAY_TERMINAL_INVALID"), codes.InvalidArgument, "GATEWAY_TERMINAL_INVALID")
					}
					commitContext, finishCommit := context.WithTimeout(ctx, s.limits.IdleTimeout)
					committed, err := s.backend.CommitTerminal(commitContext, principal, message)
					finishCommit()
					if err != nil {
						return rejectTask(writer, principal.WorkerID, message, err, codes.Unavailable, "GATEWAY_BACKEND_FAILED")
					}
					if !uuidPattern.MatchString(committed.CommitID) || committed.Status == agentv2.TerminalStatus_TERMINAL_UNSPECIFIED ||
						committed.Status != terminal.Status {
						return rejectTask(writer, principal.WorkerID, message, errors.New("GATEWAY_BACKEND_RESULT_INVALID"), codes.Internal, "GATEWAY_BACKEND_RESULT_INVALID")
					}
					e := message.Envelope
					receipt := &agentv2.MasterTaskMessage{Envelope: &agentv2.TaskEnvelope{
						ProtocolVersion: "crawler.agent.v2", MessageId: committed.CommitID, RunId: e.RunId,
						AttemptId: e.AttemptId, DispatchId: e.DispatchId, WorkerId: principal.WorkerID,
						LeaseToken: e.LeaseToken, FencingGeneration: e.FencingGeneration, CreatedAt: e.CreatedAt,
					}, Body: &agentv2.MasterTaskMessage_TerminalCommitted{TerminalCommitted: &agentv2.TerminalCommitted{
						ReportMessageId: e.MessageId, Status: committed.Status,
					}}}
					if ValidateEnvelope(receipt.Envelope, principal.WorkerID) != nil {
						return rejectTask(writer, principal.WorkerID, message, errors.New("GATEWAY_BACKEND_RESULT_INVALID"), codes.Internal, "GATEWAY_BACKEND_RESULT_INVALID")
					}
					if err := writer.Send(&gw.MasterFrame{Body: &gw.MasterFrame_Task{Task: receipt}}); err != nil {
						return rpcError(codes.Unavailable, "GATEWAY_SEND_FAILED")
					}
					if _, ok := inFlight[e.DispatchId]; ok {
						delete(inFlight, e.DispatchId)
						select {
						case offerReady <- struct{}{}:
						default:
						}
					}
				default:
					return rejectTask(writer, principal.WorkerID, message, rpcError(codes.Unimplemented, "GATEWAY_TASK_BODY_UNSUPPORTED"), codes.Unimplemented, "GATEWAY_TASK_BODY_UNSUPPORTED")
				}
			default:
				return rpcError(codes.InvalidArgument, "GATEWAY_FRAME_UNEXPECTED")
			}
			if !idle.Stop() {
				select {
				case <-idle.C:
				default:
				}
			}
			idle.Reset(s.limits.IdleTimeout)
		}
	}
}

func (s *Gateway) acquire(worker string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.active[worker]; exists {
		return rpcError(codes.AlreadyExists, "GATEWAY_WORKER_ALREADY_CONNECTED")
	}
	if len(s.active) >= s.limits.MaxSessions {
		return rpcError(codes.ResourceExhausted, "GATEWAY_SESSION_LIMIT")
	}
	s.active[worker] = struct{}{}
	return nil
}
func (s *Gateway) release(worker string) { s.mu.Lock(); delete(s.active, worker); s.mu.Unlock() }

type receivedFrame struct {
	message *gw.WorkerFrame
	err     error
}

func receive(ctx context.Context, stream grpc.BidiStreamingServer[gw.WorkerFrame, gw.MasterFrame]) <-chan receivedFrame {
	out := make(chan receivedFrame, 1)
	go func() {
		for {
			message, err := stream.Recv()
			select {
			case out <- receivedFrame{message, err}:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	return out // Handler return cancels gRPC Recv; never wait for it before returning.
}

type offeredFrame struct {
	message *agentv2.MasterTaskMessage
	err     error
}

func offerLoop(ctx context.Context, backend Backend, principal identity.Principal) <-chan offeredFrame {
	return pacedOfferLoop(ctx, backend, principal, nil)
}

func pacedOfferLoop(ctx context.Context, backend Backend, principal identity.Principal, ready <-chan struct{}) <-chan offeredFrame {
	out := make(chan offeredFrame)
	go func() {
		for {
			if ready != nil {
				select {
				case <-ready:
				case <-ctx.Done():
					return
				}
			}
			for {
				if ctx.Err() != nil {
					return
				}
				message, err := backend.NextOffer(ctx, principal)
				if isSourceEmpty(err) {
					timer := time.NewTimer(10 * time.Millisecond)
					select {
					case <-timer.C:
					case <-ctx.Done():
						timer.Stop()
						return
					}
					continue
				}
				select {
				case out <- offeredFrame{message, err}:
				case <-ctx.Done():
					return
				}
				if err != nil {
					return
				}
				break
			}
		}
	}()
	return out
}

var uuidPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

type sourceEmptyError struct{}

func (sourceEmptyError) Error() string { return "REDIS_SOURCE_EMPTY" }

var errSourceEmpty sourceEmptyError

func isSourceEmpty(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, errSourceEmpty) {
		return true
	}
	if errors.Is(err, io.EOF) {
		// Legacy backends used EOF for an idle queue. Redis Source now emits a
		// typed transient sentinel, but treating EOF as idle preserves the
		// long-lived connection contract while old adapters are migrated.
		return true
	}
	var coded interface{ Error() string }
	if errors.As(err, &coded) {
		return coded.Error() == "REDIS_SOURCE_EMPTY" || coded.Error() == "PG_SOURCE_EMPTY"
	}
	return false
}

// ValidateEnvelope checks wire shape and peer binding, not PG lease authority.
func ValidateEnvelope(e *agentv2.TaskEnvelope, worker string) error {
	if e == nil || e.ProtocolVersion != "crawler.agent.v2" {
		return rpcError(codes.InvalidArgument, "GATEWAY_TASK_VERSION_INVALID")
	}
	if e.WorkerId != worker {
		return rpcError(codes.PermissionDenied, "GATEWAY_WORKER_MISMATCH")
	}
	for _, value := range []string{e.MessageId, e.RunId, e.AttemptId, e.DispatchId} {
		if !uuidPattern.MatchString(value) {
			return rpcError(codes.InvalidArgument, "GATEWAY_TASK_ID_INVALID")
		}
	}
	if e.FencingGeneration == nil || e.GetFencingGeneration() == 0 || e.GetFencingGeneration() > math.MaxInt64 {
		return rpcError(codes.InvalidArgument, "GATEWAY_TASK_FENCING_INVALID")
	}
	length := utf8.RuneCountInString(e.LeaseToken)
	if length < 16 || length > 256 || e.CreatedAt == nil || e.CreatedAt.CheckValid() != nil {
		return rpcError(codes.InvalidArgument, "GATEWAY_TASK_ENVELOPE_INVALID")
	}
	return nil
}
func rpcError(code codes.Code, reason string) error { return status.Error(code, reason) }

type frameSender interface {
	Send(*gw.MasterFrame) error
}

// rejectTask gives task-layer callers a bounded wire error before preserving
// the existing gRPC termination status.  Handshake/transport failures do not
// have a trustworthy TaskEnvelope and therefore remain status-only.
func rejectTask(sender frameSender, worker string,
	message *agentv2.WorkerTaskMessage, cause error, code codes.Code, reason string) error {
	if err := sendProtocolError(sender, worker, message, cause); err != nil {
		return err
	}
	return rpcError(code, reason)
}

func sendProtocolError(sender frameSender, worker string,
	message *agentv2.WorkerTaskMessage, cause error) error {
	if message == nil || message.Envelope == nil {
		return nil
	}
	code, path := protocolErrorDetails(cause)
	rejected := message.Envelope.MessageId
	if !uuidPattern.MatchString(rejected) {
		rejected = ""
	}
	messageID, err := newUUID()
	if err != nil {
		return rpcError(codes.Internal, "GATEWAY_PROTOCOL_ERROR_FAILED")
	}
	response := &agentv2.MasterTaskMessage{
		Envelope: &agentv2.TaskEnvelope{
			ProtocolVersion:   "crawler.agent.v2",
			MessageId:         messageID,
			RunId:             safeUUID(message.Envelope.RunId),
			AttemptId:         safeUUID(message.Envelope.AttemptId),
			DispatchId:        safeUUID(message.Envelope.DispatchId),
			WorkerId:          worker,
			LeaseToken:        "protocol-error-no-authority",
			FencingGeneration: safeGeneration(message.Envelope.GetFencingGeneration()),
			CreatedAt:         timestamppb.Now(),
		},
		Body: &agentv2.MasterTaskMessage_ProtocolError{ProtocolError: &agentv2.ProtocolError{
			Code: code, Path: path, RejectedMessageId: rejected,
		}},
	}
	frame := &gw.MasterFrame{Body: &gw.MasterFrame_Task{Task: response}}
	var sendErr error
	if writer, ok := sender.(*outboundWriter); ok {
		// The caller is about to return the terminal gRPC status.  Waiting for
		// the single writer to finish this frame prevents the stream context
		// cancellation from dropping the bounded protocol error on the floor.
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		sendErr = writer.SendAndWait(ctx, frame)
		cancel()
	} else {
		sendErr = sender.Send(frame)
	}
	if sendErr != nil {
		return rpcError(codes.Unavailable, "GATEWAY_SEND_FAILED")
	}
	return nil
}

func protocolErrorDetails(err error) (agentv2.ErrorCode, string) {
	reason := ""
	if err != nil {
		if coded, ok := err.(interface{ ProtocolCode() string }); ok {
			reason = coded.ProtocolCode()
		} else {
			reason = status.Convert(err).Message()
		}
	}
	switch reason {
	case "GATEWAY_VERSION_UNSUPPORTED", "GATEWAY_TASK_VERSION_INVALID":
		return agentv2.ErrorCode_PROTOCOL_VERSION_UNSUPPORTED, "/protocol_version"
	case "GATEWAY_TASK_ID_INVALID":
		return agentv2.ErrorCode_ID_INVALID, "/envelope"
	case "GATEWAY_TASK_FENCING_INVALID":
		return agentv2.ErrorCode_FENCING_INVALID, "/fencing_generation"
	case "GATEWAY_TASK_ENVELOPE_INVALID":
		return agentv2.ErrorCode_FIELD_REQUIRED, "/envelope"
	case "GATEWAY_WORKER_MISMATCH":
		return agentv2.ErrorCode_LEASE_MISMATCH, "/worker_id"
	case "GATEWAY_TERMINAL_INVALID":
		return agentv2.ErrorCode_TERMINAL_INVALID, "/terminal_report"
	case "GATEWAY_TASK_BODY_UNSUPPORTED":
		return agentv2.ErrorCode_FIELD_REQUIRED, "/body"
	case "PG_MESSAGE_CONFLICT":
		return agentv2.ErrorCode_MESSAGE_CONFLICT, "/message_id"
	case "PG_ACCEPTANCE_CONFLICT", "PG_STARTED_CONFLICT":
		return agentv2.ErrorCode_MESSAGE_CONFLICT, "/message_id"
	case "PG_EVENT_CONFLICT":
		return agentv2.ErrorCode_EVENT_CONFLICT, "/event"
	case "PG_STREAM_INVALID":
		return agentv2.ErrorCode_STREAM_INVALID, "/stream"
	case "PG_RECORD_INVALID":
		return agentv2.ErrorCode_RECORD_INVALID, "/records"
	case "PG_DIGEST_MISMATCH", "PG_DIGEST_CONFLICT":
		return agentv2.ErrorCode_DIGEST_MISMATCH, "/records"
	case "PG_SEQUENCE_INVALID":
		return agentv2.ErrorCode_SEQUENCE_INVALID, "/records"
	case "PG_TERMINAL_INVALID", "PG_STARTED_STATE_INVALID":
		return agentv2.ErrorCode_TERMINAL_INVALID, "/terminal_report"
	case "PG_TERMINAL_CONFLICT":
		return agentv2.ErrorCode_TERMINAL_CONFLICT, "/terminal_report"
	case "PG_TERMINAL_NOT_STARTED":
		return agentv2.ErrorCode_COMMIT_RECEIPT_REQUIRED, "/terminal_report"
	case "PG_WORKER_LOST_FORBIDDEN", "PG_CANCEL_NOT_REQUESTED":
		return agentv2.ErrorCode_TERMINAL_INVALID, "/terminal_report"
	case "PG_ASSIGNMENT_MISMATCH":
		return agentv2.ErrorCode_LEASE_MISMATCH, "/envelope"
	case "PG_ASSIGNMENT_STALE", "PG_PRESENCE_STALE":
		return agentv2.ErrorCode_LEASE_EXPIRED, "/lease_token"
	case "PG_DATA_NOT_STARTED":
		return agentv2.ErrorCode_COMMIT_RECEIPT_REQUIRED, "/data_batch"
	case "PG_ACCEPTANCE_INVALID", "PG_STARTED_INVALID", "PG_DATA_ENVELOPE_INVALID":
		return agentv2.ErrorCode_FIELD_REQUIRED, "/envelope"
	case "PG_TASK_ADMISSION_REJECTED":
		return agentv2.ErrorCode_TASK_INVALID, "/task_json"
	case "PG_OUTBOX_INVALID", "PG_TASK_ADMISSION_INVALID":
		return agentv2.ErrorCode_OFFER_MISMATCH, "/task_json"
	case "PG_CANCEL_REQUEST_INVALID", "PG_LEASE_RENEW_INVALID":
		return agentv2.ErrorCode_LEASE_EXPIRED, "/lease_token"
	case "PG_REPLACEMENT_ID_INVALID", "PG_REPLACEMENT_INVALID":
		return agentv2.ErrorCode_FENCING_INVALID, "/fencing_generation"
	default:
		return agentv2.ErrorCode_ERROR_UNSPECIFIED, ""
	}
}

func safeUUID(value string) string {
	if uuidPattern.MatchString(value) {
		return value
	}
	return "00000000-0000-4000-8000-000000000000"
}

func safeGeneration(value uint64) *uint64 {
	if value == 0 || value > math.MaxInt64 {
		value = 1
	}
	return proto.Uint64(value)
}

func receiveError(err error) error {
	if err == io.EOF {
		return nil
	}
	switch status.Code(err) {
	case codes.Canceled, codes.DeadlineExceeded:
		return rpcError(status.Code(err), "GATEWAY_STREAM_CLOSED")
	case codes.ResourceExhausted:
		return rpcError(codes.ResourceExhausted, "GATEWAY_FRAME_TOO_LARGE")
	default:
		return rpcError(codes.InvalidArgument, "GATEWAY_RECEIVE_FAILED")
	}
}
func unknown(message proto.Message) bool {
	if message == nil || !message.ProtoReflect().IsValid() {
		return true
	}
	return unknownFields(message.ProtoReflect())
}
func unknownFields(message protoreflect.Message) bool {
	if len(message.GetUnknown()) > 0 {
		return true
	}
	bad := false
	message.Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		if field.Kind() == protoreflect.MessageKind {
			if field.IsList() {
				for i := 0; i < value.List().Len(); i++ {
					if unknownFields(value.List().Get(i).Message()) {
						bad = true
						break
					}
				}
			} else {
				bad = unknownFields(value.Message())
			}
		}
		return !bad
	})
	return bad
}
func newUUID() (string, error) {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		return "", err
	}
	value[6] = (value[6] & 15) | 64
	value[8] = (value[8] & 63) | 128
	text := hex.EncodeToString(value[:])
	return text[:8] + "-" + text[8:12] + "-" + text[12:16] + "-" + text[16:20] + "-" + text[20:], nil
}
