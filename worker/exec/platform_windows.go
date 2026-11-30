//go:build windows

package exec

import (
	"errors"
	"os"
	"os/exec"
	"syscall"
	"unsafe"

	"golang.org/x/sys/windows"
)

type processGuard struct{ job windows.Handle }
type processStatus struct {
	Outcome  Outcome
	ExitCode uint32
	Valid    bool
	Signal   string
	SignalNo int
	CoreDump bool
}

func prepareProcess(cmd *exec.Cmd) (*processGuard, error) {
	job, err := windows.CreateJobObject(nil, nil)
	if err != nil {
		return nil, err
	}
	limits := windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION{}
	limits.BasicLimitInformation.LimitFlags = windows.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
	if _, err = windows.SetInformationJobObject(job, windows.JobObjectExtendedLimitInformation, uintptr(unsafe.Pointer(&limits)), uint32(unsafe.Sizeof(limits))); err != nil {
		_ = windows.CloseHandle(job)
		return nil, err
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{CreationFlags: windows.CREATE_SUSPENDED | windows.CREATE_NO_WINDOW}
	return &processGuard{job}, nil
}
func (g *processGuard) attach(p *os.Process) error {
	h, err := windows.OpenProcess(windows.PROCESS_SET_QUOTA|windows.PROCESS_TERMINATE, false, uint32(p.Pid))
	if err != nil {
		return err
	}
	defer windows.CloseHandle(h)
	if err = windows.AssignProcessToJobObject(g.job, h); err != nil {
		return err
	}
	// os/exec does not expose the primary thread handle. A suspended new
	// process has exactly one owned primary thread; enumerate and resume it
	// only after assignment. No task code runs outside this Job.
	snapshot, err := windows.CreateToolhelp32Snapshot(windows.TH32CS_SNAPTHREAD, 0)
	if err != nil {
		return err
	}
	defer windows.CloseHandle(snapshot)
	entry := windows.ThreadEntry32{Size: uint32(unsafe.Sizeof(windows.ThreadEntry32{}))}
	for err = windows.Thread32First(snapshot, &entry); err == nil; err = windows.Thread32Next(snapshot, &entry) {
		if entry.OwnerProcessID == uint32(p.Pid) {
			thread, e := windows.OpenThread(windows.THREAD_SUSPEND_RESUME, false, entry.ThreadID)
			if e != nil {
				return e
			}
			previous, e := windows.ResumeThread(thread)
			_ = windows.CloseHandle(thread)
			if e != nil || previous != 1 {
				return errors.New("WORKER_EXEC_THREAD_RESUME_FAILED")
			}
			return nil
		}
	}
	return errors.New("WORKER_EXEC_PRIMARY_THREAD_MISSING")
}

func (g *processGuard) kill(*os.Process) error { return windows.TerminateJobObject(g.job, 1) }
func (g *processGuard) monitor(p *os.Process) <-chan struct{} {
	done := make(chan struct{})
	h, err := windows.OpenProcess(windows.SYNCHRONIZE, false, uint32(p.Pid))
	if err != nil {
		close(done)
		return done
	}
	go func() {
		defer close(done)
		defer windows.CloseHandle(h)
		_, _ = windows.WaitForSingleObject(h, windows.INFINITE)
		_ = windows.TerminateJobObject(g.job, 1)
	}()
	return done
}
func (g *processGuard) close() {
	if g.job != 0 {
		_ = windows.CloseHandle(g.job)
		g.job = 0
	}
}
func classify(s *os.ProcessState) processStatus {
	if s == nil {
		return processStatus{Outcome: OutcomeUnknown}
	}
	w, ok := s.Sys().(syscall.WaitStatus)
	if !ok {
		return processStatus{Outcome: OutcomeUnknown}
	}
	code := w.ExitCode
	out := OutcomeExited
	if code >= 0xC0000000 {
		out = OutcomeAbnormal
	}
	return processStatus{Outcome: out, ExitCode: code, Valid: true}
}
