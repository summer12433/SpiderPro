package agent

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	v2 "crawler-platform/contracts/gen/agent/v2"
)

func TestLiveTimeoutFlushesBufferedDiagnosticsAfterReap(t *testing.T) {
	const script = `import os,socket,sys,time
s=socket.socket(); s.bind(('127.0.0.1',0)); s.listen(1)
open('port','w').write(str(s.getsockname()[1]))
for f in (sys.stdout,sys.stderr): print('ready',file=f,flush=True)
while not os.path.exists('continue'): time.sleep(.005)
for f in (sys.stdout,sys.stderr): print('last diagnostic',file=f,flush=True)
time.sleep(20)`
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	for _, failOutput := range []bool{false, true} {
		label := "delivered"
		if failOutput {
			label = "delivery-denied"
		}
		t.Run(label, func(t *testing.T) {
			dir := t.TempDir()
			o := testOffer()
			python := resolveTestPython(root)
			updateTask(t, o, func(d map[string]any) {
				d["timeout_sec"] = 1
				d["entrypoint"] = map[string]any{"mode": "argv", "argv": []string{python, "-c", script}, "workdir": dir}
			})
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			var mu sync.Mutex
			got := map[v2.StreamKind]string{}
			last := 0
			r, err := (JSONProcessHandler{}).HandleStreaming(ctx, o, func() error { return nil }, func(outCtx context.Context, st v2.StreamKind, b []byte) error {
				mu.Lock()
				defer mu.Unlock()
				if outCtx.Err() != nil {
					return outCtx.Err()
				}
				if strings.Contains(string(b), "last diagnostic") {
					last++
					if failOutput {
						return errors.New("test sink unavailable")
					}
				}
				got[st] += string(b)
				if got[v2.StreamKind_STDOUT] != "" && got[v2.StreamKind_STDERR] != "" {
					return os.WriteFile(filepath.Join(dir, "continue"), []byte("ok"), 0600)
				}
				return nil
			})
			if ctx.Err() != nil || last == 0 {
				t.Fatalf("timeout discarded final diagnostics (callbacks=%d)", last)
			}
			if failOutput {
				if err == nil || err.Error() != "WORKER_AGENT_EXECUTION_INCOMPLETE" || r.Status != v2.TerminalStatus_TERMINAL_UNSPECIFIED {
					t.Fatalf("unconfirmed final delivery: status=%v err=%v", r.Status, err)
				}
				return
			}
			if err != nil || r.Status != v2.TerminalStatus_TIMED_OUT || r.Failure != v2.FailureKind_DEADLINE_EXCEEDED || r.ExitCode != nil {
				t.Fatalf("timeout terminal=%v err=%v", r.Status, err)
			}
			for _, st := range []v2.StreamKind{v2.StreamKind_STDOUT, v2.StreamKind_STDERR} {
				if strings.ReplaceAll(got[st], "\r\n", "\n") != "ready\nlast diagnostic\n" {
					t.Fatalf("%v incomplete or duplicated: %q", st, got[st])
				}
			}
			// The timeout result must not race an orphan retaining the listening socket.
			port, err := os.ReadFile(filepath.Join(dir, "port"))
			if err != nil {
				t.Fatal(err)
			}
			listener, err := net.Listen("tcp4", net.JoinHostPort("127.0.0.1", string(port)))
			if err != nil {
				t.Fatalf("timed out fixture retained local socket: %v", err)
			}
			listener.Close()
		})
	}
}
