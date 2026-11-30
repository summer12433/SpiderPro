//go:build linux

package exec

import (
	"os/exec"
	"syscall"
	"testing"
)

func TestLinuxProcessGuardConfiguresProcessGroupAndParentDeathSignal(t *testing.T) {
	cmd := exec.Command("/bin/true")
	guard, err := prepareProcess(cmd)
	if err != nil {
		t.Fatal(err)
	}
	defer guard.close()
	if cmd.SysProcAttr == nil || !cmd.SysProcAttr.Setpgid {
		t.Fatal("linux process group containment is not configured")
	}
	if cmd.SysProcAttr.Pdeathsig != syscall.SIGKILL {
		t.Fatalf("Pdeathsig=%v, want SIGKILL", cmd.SysProcAttr.Pdeathsig)
	}
}
