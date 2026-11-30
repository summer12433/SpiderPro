//go:build !windows

package postgres

import "os/exec"

func hideInstalledCLI(*exec.Cmd) {}
