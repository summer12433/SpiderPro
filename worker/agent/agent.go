// Package agent contains the experimental native outbound Worker client.
// Execution is opt-in in the CLI. Durable admission and completed-process
// spool recovery do not imply streaming logs or production crash durability.
package agent

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log"
	"math"
	"regexp"
	"sort"
	"sync/atomic"
	"time"
	"unicode/utf8"

	v2 "crawler-platform/contracts/gen/agent/v2"
	gw "crawler-platform/contracts/gen/gateway/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const gatewayProtocolVersion = "crawler.gateway.v1"
const taskProtocolVersion = "crawler.agent.v2"
const maxAttempts = 64
const maxRetainedOutput = 8 << 20

var uuidPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

type RunResult struct {
	Status         v2.TerminalStatus
	ExitCode       *int64
	Failure        v2.FailureKind
	Stdout, Stderr []byte
}

// Started is called only after the OS process has been created and contained.
// Failure of Started must stop/reap that process before Handle returns.
type TaskHandler interface {
	Handle(context.Context, *v2.MasterTaskMessage, func() error) (RunResult, error)
}
type HandlerFunc func(context.Context, *v2.MasterTaskMessage, func() error) (RunResult, error)

func (f HandlerFunc) Handle(c context.Context, m *v2.MasterTaskMessage, started func() error) (RunResult, error) {
	return f(c, m, started)
}

type attempt struct {
	offer                       *v2.MasterTaskMessage
	digest                      [32]byte
	accepted, started, terminal *v2.WorkerTaskMessage
	data                        []*v2.WorkerTaskMessage
	acks                        map[v2.StreamKind]uint64
	phase                       string
	deadline                    time.Time
	cancel                      context.CancelFunc
	startedLocally              atomic.Bool
	controller                  *executionGuard
}
type Agent struct {
	cfg         Config
	transport   Transport
	handler     TaskHandler
	journal     *Journal
	controls    *controlRuntime
	projectSync *ProjectSynchronizer
	// Accessed by one Run at a time. In-memory mode fails closed on reconnect;
	// journal mode rehydrates only from authenticated offers/archive bindings.
	attempts    map[string]*attempt
	generations map[string]uint64
	running     atomic.Bool
	retained    int
}

func New(cfg Config, transport Transport, handler TaskHandler) (*Agent, error) {
	cfg = cfg.withDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if nilLike(transport) || nilLike(handler) {
		return nil, errors.New("WORKER_AGENT_DEPENDENCY_REQUIRED")
	}
	if cfg.StreamingEnabled {
		if stream, ok := handler.(StreamingTaskHandler); !ok || nilLike(stream) {
			return nil, errors.New("WORKER_LIVE_HANDLER_REQUIRED")
		}
	}
	if cfg.InteractiveEnabled {
		if capability, ok := handler.(interface{ SupportsInteractive() bool }); !ok || !capability.SupportsInteractive() {
			return nil, errors.New("WORKER_INTERACTIVE_HANDLER_REQUIRED")
		}
	}
	if cfg.ManagedProjectsEnabled {
		if capability, ok := handler.(interface{ SupportsManagedProjects() bool }); !ok || !capability.SupportsManagedProjects() {
			return nil, errors.New("WORKER_PROJECT_HANDLER_REQUIRED")
		}
	}
	a := &Agent{cfg: cfg, transport: transport, handler: handler}
	if cfg.ProjectSync != nil {
		var err error
		a.projectSync, err = NewProjectSynchronizer(cfg)
		if err != nil {
			return nil, err
		}
	}
	return a, nil
}

// NewWithJournal is the persistent runtime composition path. New remains an
// explicit non-durable library/test path; the CLI never defaults to it.
func NewWithJournal(cfg Config, transport Transport, handler TaskHandler, journal *Journal) (*Agent, error) {
	if cfg.ControlsEnabled {
		return nil, errors.New("WORKER_CONTROL_STORE_REQUIRED")
	}
	a, err := New(cfg, transport, handler)
	if err != nil {
		return nil, err
	}
	if journal == nil {
		return nil, errors.New("WORKER_JOURNAL_REQUIRED")
	}
	journal.mu.Lock()
	defer journal.mu.Unlock()
	if journal.closed || journal.poisoned || journal.image.Worker != cfg.WorkerID {
		return nil, errors.New("WORKER_JOURNAL_WORKER_MISMATCH")
	}
	journal.streaming = cfg.StreamingEnabled
	a.journal = journal
	return a, nil
}

func (a *Agent) Run(ctx context.Context) error {
	if ctx == nil {
		return errors.New("WORKER_AGENT_CONTEXT_REQUIRED")
	}
	if a.cfg.StreamingEnabled && a.journal == nil {
		return errors.New("WORKER_LIVE_JOURNAL_REQUIRED")
	}
	if a.journal != nil {
		a.journal.SetStreaming(a.cfg.StreamingEnabled)
	}
	if a.cfg.ControlsEnabled && a.controls == nil {
		return errors.New("WORKER_CONTROL_STORE_REQUIRED")
	}
	if !a.running.CompareAndSwap(false, true) {
		return errors.New("WORKER_AGENT_ALREADY_RUNNING")
	}
	defer a.running.Store(false)
	if len(a.attempts) > 0 && a.journal == nil {
		return errors.New("WORKER_AGENT_RECOVERY_REQUIRED")
	}
	if a.projectSync != nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithCancel(ctx)
		done := make(chan struct{})
		go func() { defer close(done); _ = a.projectSync.Run(ctx) }()
		defer func() { cancel(); <-done }()
	}
	b := newBackoff(a.cfg.ReconnectBackoffInitial, a.cfg.ReconnectBackoffMax)
	for failures := 1; ; failures++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		s, err := a.transport.Dial(ctx)
		if err == nil && s != nil {
			err = a.sessionWithHandshake(ctx, s, b.Reset)
			_ = s.Close()
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// No automatic restart of a task after an ambiguous non-durable session.
		if len(a.attempts) > 0 && a.journal == nil {
			return errors.New("WORKER_AGENT_RECOVERY_REQUIRED")
		}
		if a.journal != nil {
			// Only the current authenticated Offer can rehydrate a record; no
			// cached payload/token is available after a reconnect.
			a.attempts = nil
			a.generations = nil
			a.retained = 0
			if err != nil && err.Error() == "WORKER_AGENT_CONTROL_NOT_IMPLEMENTED" {
				return err
			}
		}
		if a.cfg.MaxReconnects > 0 && failures >= a.cfg.MaxReconnects {
			if a.journal != nil && a.journal.ambiguous() {
				return errEffectUnknown
			}
			return errors.New("WORKER_AGENT_RECONNECT_EXHAUSTED")
		}
		if err = sleep(ctx, b.Next()); err != nil {
			return err
		}
	}
}

type received struct {
	frame *gw.MasterFrame
	err   error
}
type executionResult struct {
	a        *attempt
	result   RunResult
	terminal *v2.WorkerTaskMessage
	err      error
	durable  bool
}

func (a *Agent) session(ctx context.Context, s Session) error {
	return a.sessionWithHandshake(ctx, s, nil)
}

func (a *Agent) sessionWithHandshake(ctx context.Context, s Session, onHandshake func()) error {
	if nilLike(s) {
		return errors.New("WORKER_AGENT_SESSION_REQUIRED")
	}
	if a.cfg.ControlsEnabled && a.controls == nil {
		return errors.New("WORKER_CONTROL_STORE_REQUIRED")
	}
	if a.cfg.StreamingEnabled && a.journal == nil {
		return errors.New("WORKER_LIVE_JOURNAL_REQUIRED")
	}
	if a.journal != nil {
		a.journal.SetStreaming(a.cfg.StreamingEnabled)
	}
	if a.cfg.StreamingEnabled {
		if h, ok := a.handler.(StreamingTaskHandler); !ok || nilLike(h) {
			return errors.New("WORKER_LIVE_HANDLER_REQUIRED")
		}
	}
	ctx, cancel := context.WithCancel(ctx)
	recv := make(chan received, 1)
	recvDone := make(chan struct{})
	go func() {
		defer close(recvDone)
		for {
			m, err := s.Recv()
			select {
			case recv <- received{m, err}:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	writer := newSender(ctx, s, a.cfg.SendTimeout)
	controlCap := 16
	if a.cfg.MaxConcurrentTasks*4 > controlCap {
		controlCap = a.cfg.MaxConcurrentTasks * 4
	}
	controlQueue := make(chan controlWork, controlCap)
	controlFailed := make(chan error, 1)
	controlDone := make(chan struct{})
	var controlClient ControlSession
	if a.cfg.ControlsEnabled {
		if _, ok := s.(ControlSession); !ok {
			cancel()
			_ = s.Close()
			writer.close()
			return errors.New("WORKER_CONTROL_SESSION_REQUIRED")
		}
		controlClient = newSerializedControlSession(s.(ControlSession))
		go func() { defer close(controlDone); a.controlLoop(ctx, controlClient, controlQueue, controlFailed) }()
	} else {
		close(controlDone)
	}
	maxConc := a.cfg.MaxConcurrentTasks
	if maxConc < 1 {
		maxConc = 1
	}
	done := make(chan executionResult, maxConc)
	outputs := make(chan liveOutput) // rendezvous: at most stdout+stderr callbacks hold a chunk each
	active := map[string]*attempt{}
	defer func() {
		cancel()
		_ = s.Close() // Must not wait for a Send mutex; Close unblocks I/O.
		runningCount := 0
		for _, item := range active {
			if item != nil && item.cancel != nil {
				item.cancel()
				if item.phase == "RUNNING" {
					runningCount++
				}
			}
		}
		if runningCount > 0 {
			waitDeadline := time.NewTimer(a.cfg.WriteTimeout)
			for runningCount > 0 {
				select {
				case <-done:
					runningCount--
				case <-waitDeadline.C:
					runningCount = 0
				}
			}
			waitDeadline.Stop()
		}
		for _, item := range active {
			if item != nil && item.phase != "COMMITTED" {
				item.phase = "UNKNOWN"
			}
		}
		select {
		case <-recvDone:
		case <-time.After(a.cfg.WriteTimeout):
		}
		writer.close()
		select {
		case <-controlDone:
		case <-time.After(a.cfg.WriteTimeout):
		}
	}()
	if a.attempts == nil {
		a.attempts = map[string]*attempt{}
	}
	if a.generations == nil {
		a.generations = map[string]uint64{}
	}
	if err := writer.send(&gw.WorkerFrame{Body: &gw.WorkerFrame_Hello{Hello: &gw.WorkerHello{ProtocolVersion: gatewayProtocolVersion, WorkerId: a.cfg.WorkerID}}}); err != nil {
		return err
	}
	helloTimer := time.NewTimer(a.cfg.DialTimeout)
	defer helloTimer.Stop()
	select {
	case r := <-recv:
		if r.err != nil {
			return r.err
		}
		if unknown(r.frame) || r.frame.GetHello() == nil {
			return errors.New("WORKER_AGENT_MASTER_HELLO_INVALID")
		}
		h := r.frame.GetHello()
		if h.ProtocolVersion != gatewayProtocolVersion || h.WorkerId != a.cfg.WorkerID || !uuidPattern.MatchString(h.ConnectionId) {
			return errors.New("WORKER_AGENT_MASTER_HELLO_INVALID")
		}
	case <-ctx.Done():
		return ctx.Err()
	case <-helloTimer.C:
		return errors.New("WORKER_AGENT_HELLO_TIMEOUT")
	case <-writer.failed:
		return errors.New("WORKER_AGENT_SEND_FAILED")
	}
	if onHandshake != nil {
		onHandshake()
	}
	ticker := time.NewTicker(a.cfg.HeartbeatInterval)
	defer ticker.Stop()
	// Archive recovery is separate from offers: it carries no task payload or
	// execution permission. Keep RPC waits off the heartbeat/receipt loop.
	archives, err := a.archiveResults(ctx, s)
	if err != nil {
		return err
	}
	idle := time.NewTimer(a.cfg.RecvTimeout)
	defer idle.Stop()
	watch := time.NewTicker(10 * time.Millisecond)
	defer watch.Stop()
	var nextHeartbeat, nextAck uint64
	for {
		select {
		case err := <-controlFailed:
			return err
		case output := <-outputs:
			cur := active[output.item.offer.Envelope.DispatchId]
			if cur != output.item || cur.phase != "RUNNING" {
				err := errors.New("WORKER_LIVE_STATE_INVALID")
				output.done <- err
				return err
			}
			if output.ctx.Err() != nil {
				err := output.ctx.Err()
				output.done <- err
				if ctx.Err() != nil {
					return ctx.Err()
				}
				continue
			}
			m, err := a.journal.appendLive(output.ctx, output.item.offer.Envelope, output.stream, output.data)
			if err != nil {
				output.done <- err
				if (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) && output.ctx.Err() != nil && ctx.Err() == nil {
					continue
				}
				return err
			}
			if err = writer.task(m); err != nil {
				output.done <- err
				return err
			}
			if err = a.journal.recordSent(ctx, m.Envelope.DispatchId, m.Envelope.MessageId); err != nil {
				output.done <- err
				return err
			}
			output.done <- nil
		case recovered, ok := <-archives:
			if !ok {
				archives = nil
				continue
			}
			if old := a.attempts[recovered.request.DispatchId]; old != nil && (old.phase == "RUNNING" || old.phase == "ACCEPTING") {
				return errors.New("WORKER_ARCHIVE_ACTIVE_CONFLICT")
			}
			item, err := a.bindArchive(ctx, recovered.request, recovered.response)
			if err != nil {
				return err
			}
			if old := a.attempts[item.offer.Envelope.DispatchId]; old != nil {
				if !sameAssignment(old.offer.Envelope, item.offer.Envelope) {
					return errors.New("WORKER_ARCHIVE_ACTIVE_CONFLICT")
				}
				if active[item.offer.Envelope.DispatchId] == old {
					delete(active, item.offer.Envelope.DispatchId)
				}
			}
			a.attempts[item.offer.Envelope.DispatchId] = item
			if err = a.replay(ctx, writer, item); err != nil {
				return err
			}
		case <-ctx.Done():
			return ctx.Err()
		case <-writer.failed:
			return errors.New("WORKER_AGENT_SEND_FAILED")
		case <-idle.C:
			return errors.New("WORKER_AGENT_RECEIVE_TIMEOUT")
		case <-watch.C:
			now := time.Now()
			for _, item := range active {
				if item != nil && item.phase == "ACCEPTING" && !now.Before(item.deadline) {
					return errors.New("WORKER_AGENT_ACCEPTED_TIMEOUT")
				}
			}
		case <-ticker.C:
			if nextHeartbeat > math.MaxInt64 {
				return errors.New("WORKER_AGENT_HEARTBEAT_EXHAUSTED")
			}
			seq := nextHeartbeat
			nextHeartbeat++
			if err := writer.send(&gw.WorkerFrame{Body: &gw.WorkerFrame_Heartbeat{Heartbeat: &gw.Heartbeat{Seq: &seq}}}); err != nil {
				return err
			}
		case finished := <-done:
			item := active[finished.a.offer.Envelope.DispatchId]
			if item != finished.a {
				return errors.New("WORKER_AGENT_EXECUTION_BINDING_INVALID")
			}
			item.phase = "RESULT"
			if item.cancel != nil {
				item.cancel()
				item.cancel = nil
			}
			if finished.err != nil {
				return errors.New("WORKER_AGENT_HANDLER_FAILED")
			}
			if err := validateRunResult(finished.result); err != nil {
				return err
			}
			if finished.result.Status == v2.TerminalStatus_SUCCEEDED && !item.startedLocally.Load() {
				return errors.New("WORKER_AGENT_START_REQUIRED")
			}
			if finished.durable {
				item.data = nil // durable replay source is exclusively the journal image
				item.terminal = finished.terminal
				var err error
				if a.cfg.StreamingEnabled {
					err = writer.task(item.terminal)
					if err == nil {
						err = a.journal.recordSent(ctx, item.offer.Envelope.DispatchId, item.terminal.Envelope.MessageId)
					}
				} else {
					err = a.replay(ctx, writer, item)
				}
				if err != nil {
					return err
				}
				item.phase = "TERMINAL"
				continue
			}
			if a.retained+len(finished.result.Stdout)+len(finished.result.Stderr) > maxRetainedOutput {
				return errors.New("WORKER_AGENT_REPLAY_QUOTA")
			}
			a.retained += len(finished.result.Stdout) + len(finished.result.Stderr)
			data, err := outputMessages(item.offer.Envelope, finished.result)
			if err != nil {
				return err
			}
			item.data = data
			m, err := workerMessage(item.offer.Envelope, &v2.WorkerTaskMessage_TerminalReport{TerminalReport: &v2.TerminalReport{Status: finished.result.Status, ExitCode: finished.result.ExitCode, Failure: finished.result.Failure}})
			if err != nil {
				return err
			}
			item.terminal = m
			item.phase = "TERMINAL"
			if a.journal != nil && !finished.durable {
				if err = a.journal.result(ctx, item.offer.Envelope.DispatchId, item.data, m); err != nil {
					return err
				}
			}
			for _, data := range item.data {
				if err = writer.task(data); err != nil {
					return err
				}
				if a.journal != nil {
					if err = a.journal.recordSent(ctx, item.offer.Envelope.DispatchId, data.Envelope.MessageId); err != nil {
						return err
					}
				}
			}
			if err = writer.task(m); err != nil {
				return err
			}
			if a.journal != nil {
				if err = a.journal.recordSent(ctx, item.offer.Envelope.DispatchId, m.Envelope.MessageId); err != nil {
					return err
				}
			}
		case r := <-recv:
			if r.err != nil {
				return r.err
			}
			if unknown(r.frame) || proto.Size(r.frame) > maxSendBytes {
				return errors.New("WORKER_AGENT_MASTER_FRAME_INVALID")
			}
			if !idle.Stop() {
				select {
				case <-idle.C:
				default:
				}
			}
			idle.Reset(a.cfg.RecvTimeout)
			switch {
			case r.frame.GetHeartbeatAck() != nil:
				h := r.frame.GetHeartbeatAck()
				if h.Seq == nil || *h.Seq != nextAck || nextAck >= nextHeartbeat {
					return errors.New("WORKER_AGENT_HEARTBEAT_ACK_INVALID")
				}
				nextAck++
			case r.frame.GetAcceptedCommitted() != nil:
				receipt := r.frame.GetAcceptedCommitted()
				old := a.attempts[receipt.DispatchId]
				if old == nil || receipt.ReportMessageId != old.accepted.Envelope.MessageId || receipt.RunId != old.offer.Envelope.RunId || receipt.AttemptId != old.offer.Envelope.AttemptId || receipt.FencingGeneration != old.offer.Envelope.GetFencingGeneration() {
					return errors.New("WORKER_AGENT_ACCEPTED_RECEIPT_MISMATCH")
				}
				if old.phase != "ACCEPTING" {
					continue
				}
				if active[receipt.DispatchId] != old {
					return errors.New("WORKER_AGENT_ACCEPTED_RECEIPT_MISMATCH")
				}
				old.phase = "RUNNING"
				if a.journal != nil {
					// A restored ADMITTED offer may carry a new transport trace.
					// Bound that metadata before spawn, not after collecting output.
					if err := spoolEnvelope(old.offer.Envelope); err != nil {
						return err
					}
					if err := a.journal.executing(ctx, old.offer.Envelope.DispatchId); err != nil {
						return err
					}
				}
				runCtx, runCancel := context.WithCancel(ctx)
				old.cancel = runCancel
				if a.cfg.ControlsEnabled {
					runCancel()
					controlled, causeCancel := context.WithCancelCause(ctx)
					runCtx = controlled
					old.cancel = func() { causeCancel(context.Canceled) }
					old.controller = newExecutionGuard(controlled, causeCancel, old.offer.Envelope, controlClient, a.cfg.DialTimeout)
				}
				go func(item *attempt) {
					releaseAttempt := registerActiveAttempt(item.offer.Envelope.AttemptId)
					defer releaseAttempt()
					if item.controller != nil {
						if e := a.initializeControl(ctx, runCtx, item, controlQueue); e != nil {
							item.controller.reap()
							done <- executionResult{a: item, err: e}
							return
						}
					}
					started := func() error {
						if !item.startedLocally.CompareAndSwap(false, true) {
							return errors.New("WORKER_AGENT_START_DUPLICATE")
						}
						m, e := workerMessage(item.offer.Envelope, &v2.WorkerTaskMessage_TaskStarted{TaskStarted: &v2.TaskStarted{}})
						if e != nil {
							return e
						}
						if a.journal != nil {
							if err := a.journal.started(runCtx, item.offer.Envelope.DispatchId, m); err != nil {
								return err
							}
						}
						return writer.task(m)
					}
					var result RunResult
					var err error
					if item.controller != nil && !item.controller.begin() {
						if errors.Is(context.Cause(runCtx), errAuthorizedCancel) {
							result = RunResult{Status: v2.TerminalStatus_CANCELLED, Failure: v2.FailureKind_TASK_CANCELLED}
						} else {
							err = errors.New("WORKER_AGENT_EXECUTION_INTERRUPTED")
						}
					} else if a.cfg.StreamingEnabled {
						result, err = a.handler.(StreamingTaskHandler).HandleStreaming(runCtx, proto.Clone(item.offer).(*v2.MasterTaskMessage), started, func(outputCtx context.Context, stream v2.StreamKind, data []byte) error {
							if len(data) == 0 || len(data) > maxSpoolChunkBytes {
								return errors.New("WORKER_LIVE_RECORD_INVALID")
							}
							bounded, stop := context.WithTimeout(outputCtx, a.cfg.WriteTimeout)
							defer stop()
							request := liveOutput{ctx: bounded, item: item, stream: stream, data: append([]byte(nil), data...), done: make(chan error, 1)}
							select {
							case outputs <- request:
							case <-bounded.Done():
								return bounded.Err()
							}
							select {
							case e := <-request.done:
								return e
							case <-bounded.Done():
								return bounded.Err()
							}
						})
					} else {
						result, err = a.handler.Handle(runCtx, proto.Clone(item.offer).(*v2.MasterTaskMessage), started)
					}
					if item.controller != nil {
						item.controller.reap()
					}
					durable := false
					var terminal *v2.WorkerTaskMessage
					if a.journal != nil && err == nil {
						// A canceled network context must not discard a completed
						// local result. Persist after reaping with its own bounded
						// cleanup context; no further process execution is granted.
						persistCtx, stop := context.WithTimeout(context.Background(), a.cfg.WriteTimeout)
						if a.cfg.StreamingEnabled {
							terminal, err = a.persistLiveExecution(persistCtx, item, result)
						} else {
							terminal, err = a.persistExecutionTerminal(persistCtx, item, result)
						}
						stop()
						durable = err == nil
					}
					done <- executionResult{a: item, result: result, terminal: terminal, err: err, durable: durable}
				}(old)
			case r.frame.GetTask() != nil:
				m := r.frame.GetTask()
				log.Printf("WORKER_AGENT_TASK_RECEIVED dispatch=%s offer=%t protocol_error=%t",
					m.GetEnvelope().GetDispatchId(), m.GetTaskOffer() != nil, m.GetProtocolError() != nil)
				if m.GetProtocolError() != nil {
					return errors.New("WORKER_AGENT_PROTOCOL_ERROR")
				}
				if err := validateEnvelope(m.Envelope, a.cfg.WorkerID); err != nil {
					return err
				}
				if m.GetTaskOffer() != nil {
					if err := validateOfferCapabilities(m, a.cfg.WorkerID, a.cfg.InteractiveEnabled, a.cfg.ManagedProjectsEnabled); err != nil {
						return err
					}
					// Never let a speculative higher-generation Offer rewrite an
					// EXECUTING journal entry while its process is still alive in
					// this session. Supersession is only considered after disconnect
					// or a completed/reaped attempt.
					for _, act := range active {
						if act != nil && act.offer.Envelope.DispatchId != m.Envelope.DispatchId &&
							act.offer.Envelope.RunId == m.Envelope.RunId {
							return errors.New("WORKER_AGENT_BUSY")
						}
					}
					if active[m.Envelope.DispatchId] == nil && a.attempts[m.Envelope.DispatchId] == nil && len(active) >= maxConc {
						return errors.New("WORKER_AGENT_BUSY")
					}
					digest := offerDigest(m)
					if a.journal != nil && a.attempts[m.Envelope.DispatchId] == nil {
						restored, found, err := a.restore(ctx, m)
						if err != nil && errors.Is(err, errEffectUnknown) {
							return err
						}
						if err != nil {
							return err
						}
						if found {
							if restored.phase != "COMMITTED" {
								if cur := active[m.Envelope.DispatchId]; cur != nil && cur != restored {
									return errors.New("WORKER_AGENT_BUSY")
								}
								if active[m.Envelope.DispatchId] == nil && len(active) >= maxConc {
									return errors.New("WORKER_AGENT_BUSY")
								}
								active[m.Envelope.DispatchId] = restored
							}
							a.attempts[m.Envelope.DispatchId] = restored
							a.generations[m.Envelope.RunId] = m.Envelope.GetFencingGeneration()
						}
						if a.journal != nil && a.attempts[m.Envelope.DispatchId] == nil {
							if err := a.journal.supersedeOlder(ctx, m.Envelope.RunId, m.Envelope.GetFencingGeneration()); err != nil {
								return err
							}
						}
					}
					if old := a.attempts[m.Envelope.DispatchId]; old != nil {
						if old.digest != digest {
							return errors.New("WORKER_AGENT_OFFER_CONFLICT")
						}
						if a.generations[m.Envelope.RunId] > m.Envelope.GetFencingGeneration() {
							return errors.New("WORKER_AGENT_STALE_GENERATION")
						}
						if err := a.replay(ctx, writer, old); err != nil {
							return err
						}
						continue
					}
					if len(active) >= maxConc {
						return errors.New("WORKER_AGENT_BUSY")
					}
					if len(a.attempts) >= maxAttempts {
						a.pruneCommittedAttempts(m.Envelope.RunId, active)
					}
					if len(a.attempts) >= maxAttempts {
						return errors.New("WORKER_AGENT_REPLAY_QUOTA")
					}
					if g := a.generations[m.Envelope.RunId]; g >= m.Envelope.GetFencingGeneration() {
						return errors.New("WORKER_AGENT_STALE_GENERATION")
					}
					accepted, err := workerMessage(m.Envelope, &v2.WorkerTaskMessage_TaskAccepted{TaskAccepted: &v2.TaskAccepted{WorkerId: a.cfg.WorkerID}})
					if err != nil {
						return err
					}
					item := &attempt{offer: proto.Clone(m).(*v2.MasterTaskMessage), digest: digest, accepted: accepted, phase: "ACCEPTING", deadline: time.Now().Add(a.cfg.AcceptedTimeout)}
					if a.journal != nil {
						if err = a.journal.admit(ctx, m, accepted); err != nil {
							return err
						}
					}
					a.attempts[m.Envelope.DispatchId] = item
					a.generations[m.Envelope.RunId] = m.Envelope.GetFencingGeneration()
					active[m.Envelope.DispatchId] = item
					if err = writer.task(accepted); err != nil {
						return err
					}
				} else {
					old := a.attempts[m.Envelope.DispatchId]
					if old == nil {
						if m.GetCancelTask() != nil || m.GetLeaseRenew() != nil {
							kind := "LEASE_RENEW"
							if m.GetCancelTask() != nil {
								kind = "CANCEL"
							}
							log.Printf("WORKER_AGENT_CONTROL_IGNORED dispatch=%s kind=%s reason=unknown_attempt",
								sanitizeLogDispatchID(m), kind)
							continue
						}
						return errors.New("WORKER_AGENT_RECEIPT_ASSIGNMENT_MISMATCH")
					}
					if !sameAssignment(old.offer.Envelope, m.Envelope) {
						return errors.New("WORKER_AGENT_RECEIPT_ASSIGNMENT_MISMATCH")
					}
					switch {
					case m.GetTerminalCommitted() != nil:
						receipt := m.GetTerminalCommitted()
						if (old.phase != "TERMINAL" && old.phase != "COMMITTED") || old.terminal == nil || receipt.ReportMessageId != old.terminal.Envelope.MessageId || receipt.Status != old.terminal.GetTerminalReport().Status {
							return errors.New("WORKER_AGENT_TERMINAL_RECEIPT_MISMATCH")
						}
						if a.journal != nil {
							if err := a.journal.ackTerminal(ctx, m.Envelope.DispatchId, receipt); err != nil {
								return err
							}
						}
						old.phase = "COMMITTED"
						if active[m.Envelope.DispatchId] == old {
							delete(active, m.Envelope.DispatchId)
						}
					case m.GetDurableAck() != nil:
						if a.journal != nil {
							if err := a.journal.ackData(ctx, m.Envelope.DispatchId, m.GetDurableAck()); err != nil {
								return err
							}
						} else if err := validateDataAck(old, m.GetDurableAck()); err != nil {
							return err
						}
					case m.GetCancelTask() != nil || m.GetLeaseRenew() != nil:
						if !a.cfg.ControlsEnabled {
							return errors.New("WORKER_AGENT_CONTROL_NOT_IMPLEMENTED")
						}
						select {
						case controlQueue <- controlWork{item: old, message: proto.Clone(m).(*v2.MasterTaskMessage), done: make(chan error, 1)}:
						default:
							return errors.New("WORKER_CONTROL_QUEUE_FULL")
						}
					default:
						return errors.New("WORKER_AGENT_MASTER_BODY_UNSUPPORTED")
					}
				}
			default:
				return errors.New("WORKER_AGENT_MASTER_BODY_UNSUPPORTED")
			}
		}
	}
}

func validateDataAck(a *attempt, ack *v2.DurableAck) error {
	var data []journalData
	for _, m := range a.data {
		data = append(data, journalData{Wire: redactedWire(m), Sent: true})
	}
	if _, err := ackPrefix(data, ack); err != nil {
		return err
	}
	if previous, ok := a.acks[ack.Stream]; ok && *ack.AckThrough < previous {
		return errors.New("WORKER_AGENT_ACK_REGRESSION")
	}
	if a.acks == nil {
		a.acks = map[v2.StreamKind]uint64{}
	}
	a.acks[ack.Stream] = *ack.AckThrough
	return nil
}
func sameAssignment(a, b *v2.TaskEnvelope) bool {
	return a != nil && b != nil && a.RunId == b.RunId && a.AttemptId == b.AttemptId && a.DispatchId == b.DispatchId && a.WorkerId == b.WorkerId && a.LeaseToken == b.LeaseToken && a.GetFencingGeneration() == b.GetFencingGeneration()
}
func offerDigest(m *v2.MasterTaskMessage) [32]byte {
	c := proto.Clone(m).(*v2.MasterTaskMessage)
	c.Envelope.MessageId = ""
	c.Envelope.CreatedAt = nil
	c.Envelope.TraceId = ""
	raw, _ := proto.MarshalOptions{Deterministic: true}.Marshal(c)
	return sha256.Sum256(raw)
}
func workerMessage(base *v2.TaskEnvelope, body any) (*v2.WorkerTaskMessage, error) {
	if base == nil {
		return nil, errors.New("WORKER_AGENT_ENVELOPE_INVALID")
	}
	id, err := newMessageID()
	if err != nil {
		return nil, err
	}
	e := proto.Clone(base).(*v2.TaskEnvelope)
	e.MessageId = id
	e.CreatedAt = timestamppb.Now()
	m := &v2.WorkerTaskMessage{Envelope: e}
	switch b := body.(type) {
	case *v2.WorkerTaskMessage_TaskAccepted:
		m.Body = b
	case *v2.WorkerTaskMessage_TaskStarted:
		m.Body = b
	case *v2.WorkerTaskMessage_DataBatch:
		m.Body = b
	case *v2.WorkerTaskMessage_TerminalReport:
		m.Body = b
	default:
		return nil, errors.New("WORKER_AGENT_MESSAGE_BODY_INVALID")
	}
	return m, nil
}
func validateEnvelope(e *v2.TaskEnvelope, worker string) error {
	if e == nil || e.ProtocolVersion != taskProtocolVersion || e.WorkerId != worker || unknown(e) || !utf8.ValidString(e.LeaseToken) || utf8.RuneCountInString(e.LeaseToken) < 16 || utf8.RuneCountInString(e.LeaseToken) > 256 || e.FencingGeneration == nil || e.GetFencingGeneration() < 1 || e.GetFencingGeneration() > math.MaxInt64 || e.CreatedAt == nil || e.CreatedAt.CheckValid() != nil {
		return errors.New("WORKER_AGENT_ENVELOPE_INVALID")
	}
	for _, id := range []string{e.MessageId, e.RunId, e.AttemptId, e.DispatchId} {
		if !uuidPattern.MatchString(id) {
			return errors.New("WORKER_AGENT_ENVELOPE_INVALID")
		}
	}
	return nil
}
func validateOffer(m *v2.MasterTaskMessage, worker string) error {
	return validateOfferCapabilities(m, worker, false, false)
}
func validateOfferCapabilities(m *v2.MasterTaskMessage, worker string, interactive, managed bool) error {
	if m == nil || unknown(m) || m.GetTaskOffer() == nil || len(m.GetTaskOffer().TaskJson) == 0 || len(m.GetTaskOffer().TaskJson) > maxTaskJSONBytes || proto.Size(m) > maxSendBytes {
		return errors.New("WORKER_AGENT_TASK_OFFER_INVALID")
	}
	if err := validateEnvelope(m.Envelope, worker); err != nil {
		return err
	}
	_, err := parseTaskWithCapabilities(m, interactive, managed)
	return err
}
func unknown(m proto.Message) bool {
	if m == nil {
		return true
	}
	r := m.ProtoReflect()
	if !r.IsValid() || len(r.GetUnknown()) > 0 {
		return true
	}
	found := false
	r.Range(func(d protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		if d.Kind() == protoreflect.MessageKind {
			if d.IsList() {
				for i := 0; i < v.List().Len(); i++ {
					if unknown(v.List().Get(i).Message().Interface()) {
						found = true
						break
					}
				}
			} else {
				found = unknown(v.Message().Interface())
			}
		}
		return !found
	})
	return found
}
func (a *Agent) pruneCommittedAttempts(incomingRunID string, active map[string]*attempt) {
	if len(a.attempts) < maxAttempts {
		return
	}
	type candidate struct {
		id        string
		createdAt time.Time
		tier      int
	}
	now := time.Now().UTC()
	var evictable []candidate
	for id, old := range a.attempts {
		if old == nil || active[id] == old {
			continue
		}
		if old.offer == nil || old.offer.Envelope == nil || old.offer.Envelope.RunId == incomingRunID {
			continue
		}
		var ts time.Time
		if old.offer.Envelope.CreatedAt != nil && old.offer.Envelope.CreatedAt.IsValid() {
			ts = old.offer.Envelope.CreatedAt.AsTime()
		}
		if old.phase == "COMMITTED" {
			evictable = append(evictable, candidate{id: id, createdAt: ts, tier: 0})
		} else if old.phase == "UNKNOWN" && !ts.IsZero() && now.Sub(ts) > staleExecutingEvictAge {
			evictable = append(evictable, candidate{id: id, createdAt: ts, tier: 1})
		}
	}
	sort.Slice(evictable, func(i, j int) bool {
		if evictable[i].tier != evictable[j].tier {
			return evictable[i].tier < evictable[j].tier
		}
		if !evictable[i].createdAt.Equal(evictable[j].createdAt) {
			return evictable[i].createdAt.Before(evictable[j].createdAt)
		}
		return evictable[i].id < evictable[j].id
	})
	for len(a.attempts) >= maxAttempts && len(evictable) > 0 {
		delete(a.attempts, evictable[0].id)
		evictable = evictable[1:]
	}
}

func newMessageID() (string, error) {
	var b [16]byte
	if _, err := io.ReadFull(rand.Reader, b[:]); err != nil {
		return "", errors.New("WORKER_AGENT_ID_FAILED")
	}
	b[6] = b[6]&15 | 64
	b[8] = b[8]&63 | 128
	s := hex.EncodeToString(b[:])
	return s[:8] + "-" + s[8:12] + "-" + s[12:16] + "-" + s[16:20] + "-" + s[20:], nil
}
