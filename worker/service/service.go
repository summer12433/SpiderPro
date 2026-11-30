// Package service gives the Worker one platform-neutral service lifecycle:
// Windows SCM when the process was launched by the SCM, and a signal-driven
// supervised run everywhere else (Linux/systemd). It never installs, alters,
// starts, or removes a system service, never shows a dialog, and never echoes
// configuration or credentials: every outcome it reports is a stable code.
package service

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Runner is the owned workload. Run cancels its context on every stop request
// and waits for it to return, bounded by Options.StopTimeout.
type Runner func(context.Context) error

// Stop timeout bounds.
const (
	DefaultStopTimeout = 30 * time.Second
	MaxStopTimeout     = 24 * time.Hour
	MinCheckpointGap   = 5 * time.Millisecond
	MaxCheckpointGap   = 500 * time.Millisecond
)

// MaxNameLength is the longest accepted service name.
const MaxNameLength = 80

// State is the platform-neutral lifecycle state. The SCM backend maps it 1:1
// onto START_PENDING / RUNNING / STOP_PENDING / STOPPED.
type State string

const (
	StateStopped      State = "STOPPED"
	StateStartPending State = "START_PENDING"
	StateRunning      State = "RUNNING"
	StateStopPending  State = "STOP_PENDING"
)

// String implements fmt.Stringer.
func (s State) String() string { return string(s) }

// Command is a lifecycle request from a backend. The Worker service only ever
// honours STOP and SHUTDOWN; everything else (including SCM interrogate) is
// answered with the current status and does not change the machine.
type Command uint8

const (
	CommandUnknown Command = iota
	CommandStop
	CommandShutdown
	CommandInterrogate
)

// String implements fmt.Stringer.
func (c Command) String() string {
	switch c {
	case CommandStop:
		return "STOP"
	case CommandShutdown:
		return "SHUTDOWN"
	case CommandInterrogate:
		return "INTERROGATE"
	default:
		return "UNKNOWN"
	}
}

// Accept is the set of commands a running service is willing to take.
type Accept uint8

const (
	AcceptStop Accept = 1 << iota
	AcceptShutdown
)

// Status is the neutral lifecycle report a backend receives.
type Status struct {
	State      State
	Accepts    Accept
	CheckPoint uint32
	WaitHint   time.Duration
	ExitCode   int
}

// Options controls one service lifecycle. It carries no secret material, and
// this package only ever references the name.
type Options struct {
	// Name is the registered service name. It is only used when this process
	// was already launched by the service backend; it never installs anything.
	Name string
	// StopTimeout bounds the wait for the runner after a stop request. Zero
	// selects DefaultStopTimeout.
	StopTimeout time.Duration
	// Observer optionally receives each state transition. It must not block and
	// must not call back into the lifecycle.
	Observer func(State)
}

// withDefaults copies opts and applies the default stop timeout.
func (o Options) withDefaults() Options {
	if o.StopTimeout == 0 {
		o.StopTimeout = DefaultStopTimeout
	}
	return o
}

// Validate reports the first stable violation.
func (o Options) Validate() error {
	// A name is optional for a plain foreground run: the Worker must run with
	// the same lifecycle whether or not an operator ever gave it a service name.
	// The SCM path requires one and rejects it before touching the backend.
	if o.Name != "" {
		if err := validateName(o.Name); err != nil {
			return &Failure{Code: CodeNameInvalid, State: StateStopped, Err: err}
		}
	}
	if o.StopTimeout < 0 {
		return &Failure{Code: CodeStopTimeoutInvalid, State: StateStopped, Err: ErrStopTimeoutInvalid}
	}
	if o.StopTimeout > MaxStopTimeout {
		return &Failure{Code: CodeStopTimeoutInvalid, State: StateStopped, Err: ErrStopTimeoutTooLarge}
	}
	return nil
}

// Handler is the backend-neutral lifecycle contract. The Windows SCM bridge and
// the unit tests both drive it, so the state machine is fully exercised without
// reaching a real service control manager.
type Handler interface {
	Serve(ctx context.Context, report func(Status), commands <-chan Command) *Failure
}

// detectBackendService reports whether this process was launched by a service
// backend. Replaced in tests.
var detectBackendService = detectBackendPlatform

// runBackendService drives h through the platform service backend. Replaced in
// tests, so no test ever talks to a real SCM.
var runBackendService = runBackendPlatform

// Run owns runner for the lifetime of one service process.
//
// If this process was launched by a service backend, Run reports START_PENDING,
// RUNNING, STOP_PENDING and STOPPED to that backend and returns only after the
// runner has settled. Otherwise it runs runner directly with the same
// cancellation and bounded wait: no installation, no dialog, no registration.
//
// A stop request (SCM stop/shutdown, a canceled parent ctx, or a POSIX signal
// translated by the CLI) cancels runner and waits up to Options.StopTimeout. A
// runner error or a stop timeout returns a non-nil *Failure whose ExitCode is
// non-zero. A clean run or clean stop returns nil.
func Run(ctx context.Context, opts Options, runner Runner) error {
	if ctx == nil {
		return &Failure{Code: CodeContextRequired, State: StateStopped, Err: ErrContextRequired}
	}
	if runner == nil {
		return &Failure{Code: CodeRunnerRequired, State: StateStopped, Err: ErrRunnerRequired}
	}
	opts = opts.withDefaults()
	if err := opts.Validate(); err != nil {
		return err
	}
	c := newController(opts, runner)

	launched, err := detectBackendService()
	if err != nil {
		f := &Failure{Code: CodeBackendDetectFailed, State: StateStopped, Err: err}
		c.record(f)
		return f
	}
	if launched {
		if err := validateName(opts.Name); err != nil {
			f := &Failure{Code: CodeNameInvalid, State: StateStopped, Err: err}
			c.record(f)
			return f
		}
		if err := runBackendService(ctx, opts.Name, c); err != nil {
			f := &Failure{Code: CodeBackendRunFailed, State: StateStopped, Err: err}
			c.record(f)
			return f
		}
		return outcome(c.currentFinal())
	}
	return outcome(c.Serve(ctx, nil, nil))
}

// controller holds the single state machine behind both paths. State changes
// happen on the Serve goroutine only; the mutex makes reads safe elsewhere.
type controller struct {
	opts   Options
	runner Runner

	stopping atomic.Bool

	mu     sync.Mutex
	state  State
	cancel context.CancelFunc
	done   chan *Failure
	final  *Failure
}

func newController(opts Options, runner Runner) *controller {
	return &controller{opts: opts, runner: runner, state: StateStopped}
}

// Serve implements Handler. report and commands may be nil for a foreground
// run.
func (c *controller) Serve(ctx context.Context, report func(Status), commands <-chan Command) *Failure {
	if ctx == nil {
		f := &Failure{Code: CodeContextRequired, State: StateStopped, Err: ErrContextRequired}
		c.record(f)
		return f
	}
	if report == nil {
		report = func(Status) {}
	}
	cancel, err := c.start(ctx, report)
	if err != nil {
		f := asFailure(err, StateStopped)
		if f.Code != CodeAlreadyRunning {
			// A refused concurrent Serve must not overwrite the outcome of the
			// run that already owns this controller.
			c.record(f)
		}
		report(Status{State: StateStopped, ExitCode: ExitCode(f)})
		return f
	}
	defer cancel()

	report(c.status())
	for {
		select {
		case <-ctx.Done():
			return c.stopFlow(report)
		case cmd, ok := <-commands:
			if !ok {
				return c.stopFlow(report)
			}
			switch cmd {
			case CommandStop, CommandShutdown:
				return c.stopFlow(report)
			default:
				// Interrogate and anything not accepted re-reports the current
				// state; they never fail the service.
				report(c.status())
			}
		case f := <-c.completion():
			settled := c.settle(f)
			c.transition(StateStopped)
			settled.setStateStopped()
			report(Status{State: StateStopped, ExitCode: ExitCode(settled)})
			return settled
		}
	}
}

// start moves STOPPED -> START_PENDING -> RUNNING and launches the runner. The
// backend sees START_PENDING with a bounded wait hint before the runner is
// granted a running context.
func (c *controller) start(parent context.Context, report func(Status)) (context.CancelFunc, error) {
	c.mu.Lock()
	if c.state != StateStopped {
		state := c.state
		c.mu.Unlock()
		return nil, fmt.Errorf("%w (state %s)", ErrAlreadyRunning, state)
	}
	runCtx, cancel := context.WithCancel(parent)
	c.done = make(chan *Failure, 1)
	c.state = StateStartPending
	c.mu.Unlock()
	c.observe(StateStartPending)
	report(Status{State: StateStartPending, CheckPoint: 1, WaitHint: c.opts.StopTimeout})

	done := c.done
	go func() {
		done <- c.classify(runCtx, safeCall(c.runner, runCtx))
	}()
	c.mu.Lock()
	c.cancel = cancel
	c.state = StateRunning
	c.mu.Unlock()
	c.observe(StateRunning)
	return cancel, nil
}

// safeCall keeps a panicking runner from taking the whole lifecycle down.
func safeCall(run Runner, ctx context.Context) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("%w: runner panicked: %v", ErrRunnerPanicked, p)
		}
	}()
	return run(ctx)
}

// classify maps the runner outcome to a coded failure. A cancellation caused by
// this lifecycle (stop request) or by the parent context is a clean stop, not
// a failure.
func (c *controller) classify(runCtx context.Context, err error) *Failure {
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrRunnerPanicked) {
		return &Failure{Code: CodeRunnerPanicked, State: StateRunning, Err: err}
	}
	if runCtx.Err() != nil &&
		(errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, runCtx.Err())) {
		return nil
	}
	return &Failure{Code: CodeRunnerFailed, State: StateRunning, Err: err}
}

func (c *controller) completion() <-chan *Failure {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.done
}

// stopFlow cancels the runner, waits with bounded progress reporting, and always
// lands on STOPPED so a backend never sees a dangling request.
func (c *controller) stopFlow(report func(Status)) *Failure {
	c.mu.Lock()
	if c.final != nil {
		final := c.final
		c.mu.Unlock()
		if c.State() != StateStopped {
			c.transition(StateStopped)
			report(Status{State: StateStopped, ExitCode: ExitCode(final)})
		}
		return final
	}
	c.stopping.Store(true)
	cancel := c.cancel
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	c.transition(StateStopPending)
	report(Status{State: StateStopPending, CheckPoint: 1, WaitHint: c.opts.StopTimeout})

	settled := c.settle(c.awaitRunner(report))
	settled.setStateStopped()
	c.transition(StateStopped)
	report(Status{State: StateStopped, ExitCode: ExitCode(settled)})
	return settled
}

// awaitRunner waits for the runner, reporting checkpoints while it drains and
// giving up with a coded timeout once Options.StopTimeout expires.
func (c *controller) awaitRunner(report func(Status)) *Failure {
	timeout := time.NewTimer(c.opts.StopTimeout)
	defer timeout.Stop()
	ticker := time.NewTicker(c.checkpointGap())
	defer ticker.Stop()
	var checkpoint uint32 = 1
	for {
		select {
		case f := <-c.completion():
			return f
		case <-ticker.C:
			checkpoint++
			report(Status{State: StateStopPending, CheckPoint: checkpoint, WaitHint: c.opts.StopTimeout})
		case <-timeout.C:
			return &Failure{Code: CodeStopTimeout, State: StateStopPending, Err: ErrStopTimeout}
		}
	}
}

func (c *controller) checkpointGap() time.Duration {
	gap := c.opts.StopTimeout / 4
	if gap < MinCheckpointGap {
		gap = MinCheckpointGap
	}
	if gap > MaxCheckpointGap {
		gap = MaxCheckpointGap
	}
	return gap
}

// settle keeps the first terminal outcome and returns it.
func (c *controller) settle(f *Failure) *Failure {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.final == nil {
		c.final = f
	}
	return c.final
}

// setStateStopped normalises the recorded state once the machine has actually
// landed on STOPPED, so a caller reading the failure sees the terminal state.
func (f *Failure) setStateStopped() {
	if f != nil {
		f.State = StateStopped
	}
}

func (c *controller) record(f *Failure) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.final == nil {
		c.final = f
	}
}

// outcome converts a terminal failure into the error Run returns. A nil
// *Failure must become a nil error, never a typed-nil interface.
func outcome(f *Failure) error {
	if f == nil {
		return nil
	}
	return f
}

func (c *controller) currentFinal() *Failure {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.final
}

func (c *controller) transition(next State) {
	c.mu.Lock()
	if c.state == next {
		c.mu.Unlock()
		return
	}
	c.state = next
	c.mu.Unlock()
	c.observe(next)
}

func (c *controller) observe(next State) {
	if c.opts.Observer != nil {
		c.opts.Observer(next)
	}
}

// State reports the current lifecycle state.
func (c *controller) State() State {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state
}

func (c *controller) status() Status {
	return Status{State: c.State(), Accepts: AcceptStop | AcceptShutdown}
}
