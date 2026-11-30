//go:build linux

package exec

import (
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
)

func TestLinuxNodeRuntimeThroughWorkerExec(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node is not installed on this Linux worker")
	}
	request := Request{
		Argv: []string{node, "-e", "process.stdout.write('linux-node-worker-exec-ok')"},
		Dir:  ".",
	}
	request.Dir, err = os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	result, runErr := Run(context.Background(), request)
	if runErr != nil || !result.Success() || !strings.Contains(string(result.Stdout), "linux-node-worker-exec-ok") {
		t.Fatalf("err=%v result=%s stdout=%q", runErr, result, result.Stdout)
	}
}
