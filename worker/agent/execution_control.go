package agent

import (
	"context"
	"errors"
	"sync"
	"time"

	v2 "crawler-platform/contracts/gen/agent/v2"
	controlv1 "crawler-platform/contracts/gen/control/v1"
	localcontrol "crawler-platform/contracts/worker/control"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var errAuthorizedCancel = errors.New("WORKER_DURABLE_CANCEL_APPLIED")
var errLeaseAuthorityExpired = errors.New("WORKER_LEASE_AUTHORITY_EXPIRED")

type ControlSession interface {
	BindExecution(context.Context, *controlv1.BindRequest) (*controlv1.BindResponse, error)
	ConfirmControl(context.Context, *controlv1.ControlReceipt) (*controlv1.ControlCommitted, error)
}

// One per-Worker authority RPC at a time, including reconnect receipt replay.
// Admission itself is context-cancelable; heartbeats keep a separate writer.
type serializedControlSession struct {
	inner ControlSession
	slot  chan struct{}
}

func newSerializedControlSession(s ControlSession) *serializedControlSession {
	return &serializedControlSession{inner: s, slot: make(chan struct{}, 1)}
}
func (s *serializedControlSession) enter(ctx context.Context) error {
	select {
	case s.slot <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-s.slot
			return err
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (s *serializedControlSession) BindExecution(ctx context.Context, r *controlv1.BindRequest) (*controlv1.BindResponse, error) {
	if err := s.enter(ctx); err != nil {
		return nil, err
	}
	defer func() { <-s.slot }()
	return s.inner.BindExecution(ctx, r)
}
func (s *serializedControlSession) ConfirmControl(ctx context.Context, r *controlv1.ControlReceipt) (*controlv1.ControlCommitted, error) {
	if err := s.enter(ctx); err != nil {
		return nil, err
	}
	defer func() { <-s.slot }()
	return s.inner.ConfirmControl(ctx, r)
}

type controlRuntime struct {
	reducer *localcontrol.Reducer
	store   localcontrol.Store
}
type controlWork struct {
	item    *attempt
	message *v2.MasterTaskMessage
	done    chan error
}

func NewControlled(cfg Config, t Transport, h TaskHandler, j *Journal, store localcontrol.Store) (*Agent, error) {
	if !cfg.ControlsEnabled || nilLike(store) {
		return nil, errors.New("WORKER_CONTROL_STORE_REQUIRED")
	}
	cfg.ControlsEnabled = false
	a, err := NewWithJournal(cfg, t, h, j)
	if err != nil {
		return nil, err
	}
	r, err := localcontrol.NewReducer(store)
	if err != nil {
		return nil, err
	}
	a.cfg.ControlsEnabled = true
	a.controls = &controlRuntime{reducer: r, store: store}
	return a, nil
}

func executionBinding(e *v2.TaskEnvelope) *controlv1.BindRequest {
	return &controlv1.BindRequest{WorkerId: e.WorkerId, RunId: e.RunId, AttemptId: e.AttemptId, DispatchId: e.DispatchId, FencingGeneration: e.GetFencingGeneration(), TokenSha256: tokenHash(e.LeaseToken)}
}

type executionGuard struct {
	mu                        sync.Mutex
	ctx                       context.Context
	cancel                    context.CancelCauseFunc
	base                      *v2.TaskEnvelope
	client                    ControlSession
	timeout                   time.Duration
	ready, reaped             chan struct{}
	reapOnce                  sync.Once
	readyErr                  error
	masterExpiry, deadline    time.Time
	timer                     *time.Timer
	begun, finished, canceled bool
}

func newExecutionGuard(ctx context.Context, cancel context.CancelCauseFunc, e *v2.TaskEnvelope, s ControlSession, timeout time.Duration) *executionGuard {
	return &executionGuard{ctx: ctx, cancel: cancel, base: proto.Clone(e).(*v2.TaskEnvelope), client: s, timeout: timeout, ready: make(chan struct{}), reaped: make(chan struct{})}
}
func (g *executionGuard) authority(ctx context.Context) (*controlv1.BindResponse, error) {
	call, stop := context.WithTimeout(ctx, g.timeout)
	defer stop()
	start := time.Now()
	r, err := g.client.BindExecution(call, executionBinding(g.base))
	if err != nil {
		return nil, errors.New("WORKER_CONTROL_AUTHORITY_UNAVAILABLE")
	}
	if r == nil || unknown(r) || proto.Size(r) > 64<<10 || validateEnvelope(r.Envelope, g.base.WorkerId) != nil || !sameAssignment(r.Envelope, g.base) || r.ServerTime == nil || r.ServerTime.CheckValid() != nil || r.LeaseExpiresAt == nil || r.LeaseExpiresAt.CheckValid() != nil || len(r.PendingControls) > 32 {
		return nil, errors.New("WORKER_CONTROL_AUTHORITY_INVALID")
	}
	remaining := r.LeaseExpiresAt.AsTime().Sub(r.ServerTime.AsTime()) - time.Since(start) - 100*time.Millisecond
	if remaining <= 0 || remaining > time.Hour {
		return nil, errLeaseAuthorityExpired
	}
	// Absolute times are needed for the stable receipt; local authority uses
	// a conservative monotonic duration, never delivery time+lease_seconds.
	if skew := time.Now().Sub(r.ServerTime.AsTime()); skew > 30*time.Second || skew < -30*time.Second {
		return nil, errors.New("WORKER_CONTROL_CLOCK_SKEW")
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.finished || g.canceled || (!g.deadline.IsZero() && !time.Now().Before(g.deadline)) {
		return nil, errLeaseAuthorityExpired
	}
	if !g.masterExpiry.IsZero() && r.LeaseExpiresAt.AsTime().Before(g.masterExpiry) {
		return nil, errors.New("WORKER_CONTROL_LEASE_REGRESSION")
	}
	g.masterExpiry = r.LeaseExpiresAt.AsTime()
	g.deadline = time.Now().Add(remaining)
	if g.timer != nil {
		g.timer.Stop()
	}
	g.timer = time.AfterFunc(remaining, g.expire)
	return r, nil
}
func (g *executionGuard) expire() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.finished || g.canceled {
		return
	}
	if left := time.Until(g.deadline); left > 0 {
		g.timer = time.AfterFunc(left, g.expire)
		return
	}
	g.cancel(errLeaseAuthorityExpired)
}
func (g *executionGuard) begin() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.ctx.Err() != nil || g.finished || g.canceled {
		return false
	}
	g.begun = true
	return true
}
func (g *executionGuard) reap() {
	g.mu.Lock()
	g.finished = true
	if g.timer != nil {
		g.timer.Stop()
	}
	g.mu.Unlock()
	g.reapOnce.Do(func() { close(g.reaped) })
}
func (g *executionGuard) assignment() localcontrol.Assignment {
	g.mu.Lock()
	defer g.mu.Unlock()
	e := g.base
	return localcontrol.Assignment{RunID: e.RunId, AttemptID: e.AttemptId, DispatchID: e.DispatchId, WorkerID: e.WorkerId, FencingGeneration: e.GetFencingGeneration(), LeaseToken: e.LeaseToken, LeaseExpiresAt: g.masterExpiry}
}
func (g *executionGuard) Cancel(ctx context.Context, _ localcontrol.Assignment, _ string) error {
	g.mu.Lock()
	if g.finished || g.ctx.Err() != nil || !time.Now().Before(g.deadline) {
		g.mu.Unlock()
		return errors.New("WORKER_CONTROL_NOT_RUNNING")
	}
	g.canceled = true
	wait := g.begun
	g.cancel(errAuthorizedCancel)
	g.mu.Unlock()
	if !wait {
		return nil
	} // durable cancel before the execution gate: no process existed
	select {
	case <-g.reaped:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (g *executionGuard) RenewLease(ctx context.Context, _ localcontrol.Assignment, _ uint32) (time.Time, error) {
	r, err := g.authority(ctx)
	if err != nil {
		return time.Time{}, err
	}
	return r.LeaseExpiresAt.AsTime(), nil
}

func (a *Agent) initializeControl(sessionCtx, runCtx context.Context, item *attempt, queue chan<- controlWork) error {
	g := item.controller
	r, err := g.authority(runCtx)
	g.mu.Lock()
	g.readyErr = err
	g.mu.Unlock()
	close(g.ready)
	if err != nil {
		return err
	}
	for _, m := range r.PendingControls {
		if m == nil || validateEnvelope(m.Envelope, a.cfg.WorkerID) != nil || !sameAssignment(m.Envelope, item.offer.Envelope) || (m.GetCancelTask() == nil && m.GetLeaseRenew() == nil) {
			return errors.New("WORKER_CONTROL_PENDING_INVALID")
		}
		work := controlWork{item: item, message: m, done: make(chan error, 1)}
		select {
		case queue <- work:
		case <-sessionCtx.Done():
			return sessionCtx.Err()
		case <-runCtx.Done():
			return runCtx.Err()
		}
		wait := time.NewTimer(a.cfg.WriteTimeout)
		select {
		case e := <-work.done:
			wait.Stop()
			if e != nil {
				return e
			}
		case <-wait.C:
			return errors.New("WORKER_CONTROL_INITIAL_CONFIRM_TIMEOUT")
		case <-sessionCtx.Done():
			wait.Stop()
			return sessionCtx.Err()
		case <-runCtx.Done():
			if !errors.Is(context.Cause(runCtx), errAuthorizedCancel) {
				wait.Stop()
				return runCtx.Err()
			}
			// Pending cancel authorized on this attempt: keep waiting for
			// durable FINAL + Master confirmation (still bounded by WriteTimeout
			// and session shutdown) so TerminalReport never overtakes ConfirmControl.
			select {
			case e := <-work.done:
				wait.Stop()
				if e != nil {
					return e
				}
			case <-wait.C:
				return errors.New("WORKER_CONTROL_INITIAL_CONFIRM_TIMEOUT")
			case <-sessionCtx.Done():
				wait.Stop()
				return sessionCtx.Err()
			}
		}
		if errors.Is(context.Cause(runCtx), errAuthorizedCancel) {
			return nil
		}
	}
	return nil
}

func (a *Agent) controlLoop(ctx context.Context, client ControlSession, queue <-chan controlWork, failed chan<- error) {
	type pendingConfirm struct {
		binding *controlv1.BindRequest
		ack     localcontrol.Ack
	}
	var pendingReplay []pendingConfirm
	// Lost ControlCommitted is independent of TaskOffer/archive recovery.
	// Collect unconfirmed FINAL receipts for non-terminally-committed dispatches
	// and interleave them behind live queue items so reconnect replay never
	// starves initializeControl or live Cancel/LeaseRenew traffic.
	if snapshots, ok := a.controls.store.(interface {
		FinalReceipts(context.Context, string) ([]localcontrol.Ack, error)
	}); ok {
		acks, err := snapshots.FinalReceipts(ctx, a.cfg.WorkerID)
		if err != nil {
			select {
			case failed <- err:
			default:
			}
			return
		}
		for _, ack := range acks {
			r, ok, err := a.journal.record(ctx, ack.DispatchID)
			if err != nil {
				select {
				case failed <- err:
				default:
				}
				return
			}
			if !ok {
				continue
			}
			if r.Phase == "RESULT" && r.TerminalAck {
				continue
			}
			m, err := decodeJournalFrame(r.Accepted)
			if err != nil {
				continue
			}
			e := m.Envelope
			if e.RunId != ack.RunID || e.AttemptId != ack.AttemptID || e.WorkerId != ack.WorkerID || e.GetFencingGeneration() != ack.FencingGeneration {
				continue
			}
			binding := &controlv1.BindRequest{WorkerId: ack.WorkerID, RunId: ack.RunID, AttemptId: ack.AttemptID, DispatchId: ack.DispatchID, FencingGeneration: ack.FencingGeneration, TokenSha256: r.TokenHash}
			pendingReplay = append(pendingReplay, pendingConfirm{binding: binding, ack: ack})
		}
	}
	runWork := func(work controlWork) bool {
		err := a.applyControl(ctx, client, work)
		work.done <- err
		if err != nil {
			select {
			case failed <- err:
			default:
			}
			return false
		}
		return true
	}
	for {
		// Prioritize live control work over background reconnect replay.
		select {
		case <-ctx.Done():
			return
		case work := <-queue:
			if !runWork(work) {
				return
			}
			continue
		default:
		}
		if len(pendingReplay) > 0 {
			next := pendingReplay[0]
			pendingReplay = pendingReplay[1:]
			// A superseded server may correctly deny this old receipt. Preserve
			// local FINAL and continue; no hot retry or execution is authorized.
			_ = a.confirmLocalControl(ctx, client, next.binding, next.ack)
			continue
		}
		select {
		case <-ctx.Done():
			return
		case work := <-queue:
			if !runWork(work) {
				return
			}
		}
	}
}
func (a *Agent) applyControl(ctx context.Context, client ControlSession, work controlWork) error {
	item, m := work.item, work.message
	if item == nil || m == nil || !sameAssignment(item.offer.Envelope, m.Envelope) {
		return errors.New("WORKER_CONTROL_ASSIGNMENT_MISMATCH")
	}
	e := item.offer.Envelope
	assignment := localcontrol.Assignment{RunID: e.RunId, AttemptID: e.AttemptId, DispatchID: e.DispatchId, WorkerID: e.WorkerId, FencingGeneration: e.GetFencingGeneration(), LeaseToken: e.LeaseToken}
	var executor localcontrol.Executor
	if g := item.controller; g != nil {
		select {
		case <-g.ready:
		case <-ctx.Done():
			return ctx.Err()
		}
		g.mu.Lock()
		initialErr := g.readyErr
		g.mu.Unlock()
		if initialErr != nil {
			return initialErr
		}
		assignment = g.assignment()
		executor = g
	}
	call, stop := context.WithTimeout(ctx, a.cfg.WriteTimeout)
	defer stop()
	ack, err := a.controls.reducer.Handle(call, assignment, m, executor)
	if err != nil {
		return err
	}
	if ack.Code == "WORKER_CONTROL_EFFECT_UNKNOWN" {
		return errors.New("WORKER_CONTROL_EFFECT_UNKNOWN")
	}
	if ack.MessageID != m.Envelope.MessageId || ack.DispatchID != e.DispatchId || ack.MessageDigest == "" || (ack.Status != localcontrol.StatusApplied && ack.Status != localcontrol.StatusRejected) {
		return errors.New("WORKER_CONTROL_RECEIPT_INVALID")
	}
	return a.confirmLocalControl(call, client, executionBinding(e), ack)
}
func (a *Agent) confirmLocalControl(ctx context.Context, client ControlSession, binding *controlv1.BindRequest, ack localcontrol.Ack) error {
	r := &controlv1.ControlReceipt{Binding: binding, ControlMessageId: ack.MessageID, MessageSha256: ack.MessageDigest, Code: ack.Code}
	if ack.Kind == localcontrol.KindCancel {
		r.Kind = controlv1.ControlKind_CANCEL
	} else {
		r.Kind = controlv1.ControlKind_LEASE_RENEW
	}
	if ack.Status == localcontrol.StatusApplied {
		r.Status = controlv1.ControlStatus_APPLIED
	} else {
		r.Status = controlv1.ControlStatus_REJECTED
	}
	if !ack.LeaseExpiresAt.IsZero() {
		r.LeaseExpiresAt = timestamppb.New(ack.LeaseExpiresAt)
	}
	call, stop := context.WithTimeout(ctx, a.cfg.DialTimeout)
	defer stop()
	committed, err := client.ConfirmControl(call, r)
	if err != nil {
		return errors.New("WORKER_CONTROL_CONFIRM_UNAVAILABLE")
	}
	if committed == nil || unknown(committed) || committed.ControlMessageId != ack.MessageID || !uuidPattern.MatchString(committed.CommitId) {
		return errors.New("WORKER_CONTROL_COMMIT_INVALID")
	}
	if a.controls != nil {
		if marker, ok := a.controls.store.(interface {
			MarkConfirmed(context.Context, string) error
		}); ok {
			_ = marker.MarkConfirmed(ctx, ack.MessageID)
		}
	}
	return nil
}
