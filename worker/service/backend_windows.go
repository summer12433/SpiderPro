//go:build windows

package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"golang.org/x/sys/windows/svc"
)

// scmHandoffTimeout bounds every SCM channel handoff so a stalled SCM cannot
// wedge the lifecycle state machine.
const scmHandoffTimeout = 2 * time.Second

// maxWaitHintMillis clamps WaitHint to the 32-bit field the SCM carries.
const maxWaitHintMillis = int64(1<<32 - 1)

// detectBackendPlatform asks the SCM whether this process was launched as a
// service. It is read-only: it never creates, configures, starts, stops, or
// removes a service and never elevates.
func detectBackendPlatform() (bool, error) {
	launched, err := svc.IsWindowsService()
	if err != nil {
		return false, fmt.Errorf("%w: scm detection failed", ErrBackendUnsupported)
	}
	return launched, nil
}

// scmBridge adapts svc.Handler to the neutral Handler.
type scmBridge struct {
	h    Handler
	ctx  context.Context
	name string
}

// runBackendPlatform hands the controller to the SCM through svc.Run. It only
// answers the SCM request that already launched this process; it never
// registers a service on its own.
func runBackendPlatform(ctx context.Context, name string, h Handler) error {
	if ctx == nil {
		return ErrContextRequired
	}
	if h == nil {
		return ErrRunnerRequired
	}
	if err := validateName(name); err != nil {
		return err
	}
	bridge := &scmBridge{h: h, ctx: ctx, name: name}
	if err := svc.Run(bridge.name, bridge); err != nil {
		return errors.Join(ErrBackendUnsupported, fmt.Errorf("scm run failed: %w", err))
	}
	return nil
}

// Execute implements svc.Handler.
func (b *scmBridge) Execute(_ []string, r <-chan svc.ChangeRequest, s chan<- svc.Status) (svcSpecificEC bool, exitCode uint32) {
	commands := make(chan Command)
	report := func(st Status) {
		select {
		case s <- fromStatus(st):
		case <-time.After(scmHandoffTimeout):
			// The status channel belongs to x/sys; never block the controller on it.
		}
	}

	go func() {
		defer close(commands)
		for {
			select {
			case <-b.ctx.Done():
				emit(commands, CommandStop)
				return
			case cr, ok := <-r:
				if !ok {
					emit(commands, CommandStop)
					return
				}
				cmd := toCommand(cr)
				if cmd == CommandUnknown {
					// Not something this service accepts: stay running and let
					// Serve echo the current state on the next interrogate.
					continue
				}
				if !emit(commands, cmd) {
					return
				}
			}
		}
	}()

	f := b.h.Serve(b.ctx, report, commands)
	if f == nil {
		return false, 0
	}
	return true, uint32(ExitCode(f))
}

// emit delivers a command unless nobody reads it within one control budget.
func emit(commands chan<- Command, cmd Command) bool {
	select {
	case commands <- cmd:
		return true
	case <-time.After(scmHandoffTimeout):
		return false
	}
}

// toCommand maps only the controls this service acts on. STOP, SHUTDOWN, and
// PRESHUTDOWN all settle the same way: cancel the runner and wait, bounded.
func toCommand(cr svc.ChangeRequest) Command {
	switch cr.Cmd {
	case svc.Stop:
		return CommandStop
	case svc.Shutdown, svc.PreShutdown:
		return CommandShutdown
	case svc.Interrogate:
		return CommandInterrogate
	default:
		return CommandUnknown
	}
}

// fromStatus renders the neutral status for the SCM.
func fromStatus(st Status) svc.Status {
	wait := st.WaitHint
	if wait < 0 {
		wait = 0
	}
	ms := wait.Milliseconds()
	if ms > maxWaitHintMillis {
		ms = maxWaitHintMillis
	}
	return svc.Status{
		State:      toState(st.State),
		Accepts:    toAccept(st.Accepts),
		CheckPoint: st.CheckPoint,
		WaitHint:   uint32(ms),
	}
}

// toState maps the neutral state onto the four SCM states the control manager
// expects: START_PENDING / RUNNING / STOP_PENDING / STOPPED.
func toState(s State) svc.State {
	switch s {
	case StateStartPending:
		return svc.StartPending
	case StateRunning:
		return svc.Running
	case StateStopPending:
		return svc.StopPending
	default:
		return svc.Stopped
	}
}

// toAccept advertises only STOP and SHUTDOWN. Pause/continue and session change
// events are deliberately not accepted: a Worker that cannot honour them must
// not claim it can.
func toAccept(a Accept) svc.Accepted {
	var out svc.Accepted
	if a&AcceptStop != 0 {
		out |= svc.AcceptStop
	}
	if a&AcceptShutdown != 0 {
		out |= svc.AcceptShutdown
	}
	return out
}
