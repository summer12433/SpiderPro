//go:build linux

package exec

import (
	"os"
	"os/exec"
	"syscall"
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

func prepareProcess(cmd *exec.Cmd) (*processGuard, error) {
	// Keep the existing process-group boundary for explicit cancellation and
	// also ask Linux to kill the child when the creating Worker process dies.
	// This is a containment backstop, not a sandbox: cgroup limits and a
	// production supervisor are still separate deployment responsibilities.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGKILL}
	return &processGuard{}, nil
}
func (g *processGuard) attach(*os.Process) error { return nil }
func (g *processGuard) kill(p *os.Process) error { return syscall.Kill(-p.Pid, syscall.SIGKILL) }
func (g *processGuard) close()                   {}
func (g *processGuard) monitor(*os.Process) <-chan struct{} {
	done := make(chan struct{})
	close(done)
	return done
}
func classify(s *os.ProcessState) processStatus {
	w, ok := s.Sys().(syscall.WaitStatus)
	if !ok {
		return processStatus{Outcome: OutcomeUnknown}
	}
	if w.Signaled() {
		return processStatus{Outcome: OutcomeSignaled, Signal: w.Signal().String(), SignalNo: int(w.Signal()), CoreDump: w.CoreDump()}
	}
	return processStatus{Outcome: OutcomeExited, ExitCode: uint32(w.ExitStatus()), Valid: true}
}
