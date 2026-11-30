//go:build !linux && !windows

package exec

import (
	"errors"
	"os"
	"os/exec"
)

type processGuard struct{}
type processStatus struct {
	Outcome  Outcome
	ExitCode uint32
	Valid    bool
	Signal   string
	SignalNo int
	CoreDump bool
}

func prepareProcess(*exec.Cmd) (*processGuard, error) {
	return nil, errors.New("WORKER_EXEC_PLATFORM_UNSUPPORTED")
}
func (*processGuard) attach(*os.Process) error { return errors.New("WORKER_EXEC_PLATFORM_UNSUPPORTED") }
func (*processGuard) kill(*os.Process) error   { return errors.New("WORKER_EXEC_PLATFORM_UNSUPPORTED") }
func (*processGuard) close()                   {}
func (g *processGuard) monitor(*os.Process) <-chan struct{} {
	done := make(chan struct{})
	close(done)
	return done
}
func classify(*os.ProcessState) processStatus { return processStatus{Outcome: OutcomeUnknown} }
