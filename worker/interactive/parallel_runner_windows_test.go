//go:build windows

package interactive

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	workerexec "crawler-platform/contracts/worker/exec"
)

func TestOwnedParallelRunnerChild(t *testing.T) {
	dir := os.Getenv("CRAWLER_PAR_DIR")
	self := os.Getenv("CRAWLER_PAR_SELF")
	peer := os.Getenv("CRAWLER_PAR_PEER")
	if dir == "" || self == "" || peer == "" {
		return
	}
	if err := os.WriteFile(filepath.Join(dir, self), []byte("ready"), 0600); err != nil {
		os.Exit(21)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(filepath.Join(dir, peer)); err == nil {
			fmt.Fprintf(os.Stdout, "parallel-ok:%s:中文验证\n", self)
			os.Exit(0)
		}
		time.Sleep(20 * time.Millisecond)
	}
	fmt.Fprintf(os.Stderr, "peer-never-appeared:%s\n", peer)
	os.Exit(22)
}

func TestInteractiveRunnerExecutesRealWindowsProcessesConcurrentlyOverNamedPipe(t *testing.T) {
	sid, sessionID, err := currentIdentity()
	if err != nil {
		t.Fatal(err)
	}
	nonce, err := newNonce()
	if err != nil {
		t.Fatal(err)
	}
	pipeName := `\\.\pipe\crawler-par-` + nonce[:16]
	policy := SessionPolicy{
		AllowedSessionIDs: []uint32{sessionID},
		AllowedUserSIDs:   []string{sid},
		AllowDisconnected: true,
	}

	// Reject out-of-bounds MaxConcurrentRuns.
	if _, err := New(RunnerConfig{
		PipeName: pipeName, Policy: policy, AllowedCallerSIDs: []string{sid}, MaxConcurrentRuns: maxAllowedConcurrentRuns + 1,
	}); err == nil {
		t.Fatal("expected oversized MaxConcurrentRuns to be rejected")
	}

	runner, err := New(RunnerConfig{
		PipeName:          pipeName,
		RunnerID:          "par-runner",
		Policy:            policy,
		AllowedCallerSIDs: []string{sid},
		MaxConcurrentRuns: 2,
		HandshakeTimeout:  5 * time.Second,
		IdleWriteTimeout:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("New runner failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	runnerDone := make(chan error, 1)
	go func() { runnerDone <- runner.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-runnerDone:
		case <-time.After(5 * time.Second):
			t.Error("parallel runner did not stop cleanly")
		}
	})

	client, err := NewClient(ClientConfig{
		PipeName:          pipeName,
		ExpectedRunnerSID: sid,
		ConnectTimeout:    5 * time.Second,
		HandshakeTimeout:  5 * time.Second,
		CancelWaitTimeout: 3 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}

	// Give runner a brief moment to bind pipe instances, then prove a second runner cannot squat the pipe name.
	time.Sleep(80 * time.Millisecond)
	if _, squatErr := newPipeServer(RunnerConfig{
		PipeName: pipeName, Policy: policy, AllowedCallerSIDs: []string{sid}, MaxConcurrentRuns: 2,
	}); squatErr == nil {
		t.Fatal("second pipeServer must not squat an active pipe name (FILE_FLAG_FIRST_PIPE_INSTANCE)")
	}

	syncDir := t.TempDir()
	makeReq := func(self, peer string) workerexec.Request {
		return workerexec.Request{
			Argv:           []string{os.Args[0], "-test.run=^TestOwnedParallelRunnerChild$"},
			Dir:            t.TempDir(),
			Env:            append(os.Environ(), "CRAWLER_PAR_DIR="+syncDir, "CRAWLER_PAR_SELF="+self, "CRAWLER_PAR_PEER="+peer),
			Timeout:        10 * time.Second,
			MaxOutputBytes: 1 << 20,
		}
	}

	// Run 2 real Windows child processes SIMULTANEOUSLY over the same Named Pipe.
	// Neither child exits 0 unless the OTHER child is running concurrently!
	type outcome struct {
		res workerexec.Result
		err error
	}
	resA := make(chan outcome, 1)
	resB := make(chan outcome, 1)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		r, e := client.Run(context.Background(), makeReq("task-a", "task-b"))
		resA <- outcome{r, e}
	}()
	go func() {
		defer wg.Done()
		r, e := client.Run(context.Background(), makeReq("task-b", "task-a"))
		resB <- outcome{r, e}
	}()
	wg.Wait()

	outA := <-resA
	outB := <-resB
	if outA.err != nil || !outA.res.Success() || !strings.Contains(string(outA.res.Stdout), "parallel-ok:task-a:中文验证") {
		t.Fatalf("task-a parallel failed: err=%v res=%s stdout=%q stderr=%q", outA.err, outA.res, outA.res.Stdout, outA.res.Stderr)
	}
	if outB.err != nil || !outB.res.Success() || !strings.Contains(string(outB.res.Stdout), "parallel-ok:task-b:中文验证") {
		t.Fatalf("task-b parallel failed: err=%v res=%s stdout=%q stderr=%q", outB.err, outB.res, outB.res.Stdout, outB.res.Stderr)
	}

	// Confirm slots were released cleanly: a 3rd run succeeds immediately.
	r3, err := client.Run(context.Background(), runnerRequest(t, "output"))
	if err != nil || r3.ExitCode != 7 || string(r3.Stdout) != "runner-out" {
		t.Fatalf("post-parallel reuse failed: err=%v res=%s out=%q", err, r3, r3.Stdout)
	}
}
