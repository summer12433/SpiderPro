//go:build windows

package postgres

import (
	"os/exec"
	"syscall"
)

func hideInstalledCLI(cmd *exec.Cmd) { cmd.SysProcAttr = &syscall.SysProcAttr{HideWindow: true} }
