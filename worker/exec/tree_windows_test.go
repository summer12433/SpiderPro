//go:build windows

package exec

import (
	"context"
	"errors"
	"golang.org/x/sys/windows"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

func TestWindowsJobCleansDescendants(t *testing.T) {
	for _, mode := range []string{"tree", "tree-exit"} {
		t.Run(mode, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "child.pid")
			req := helperRequest(mode)
			req.Env = append(req.Env, "CRAWLER_EXEC_PID_FILE="+file)
			if mode == "tree" {
				req.Timeout = 500 * time.Millisecond
			}
			r, err := Run(context.Background(), req)
			if mode == "tree" && !errors.Is(err, ErrTimeout) {
				t.Fatalf("err=%v result=%s", err, r)
			}
			if mode == "tree-exit" && (err != nil || !r.Success()) {
				t.Fatalf("err=%v result=%s", err, r)
			}
			raw, err := os.ReadFile(file)
			if err != nil {
				t.Fatal("child was not created")
			}
			pid, err := strconv.Atoi(string(raw))
			if err != nil {
				t.Fatal(err)
			}
			h, err := windows.OpenProcess(windows.SYNCHRONIZE|windows.PROCESS_QUERY_LIMITED_INFORMATION, false, uint32(pid))
			if err != nil {
				return
			}
			defer windows.CloseHandle(h)
			status, err := windows.WaitForSingleObject(h, 3000)
			if err != nil || status != windows.WAIT_OBJECT_0 {
				t.Fatal("owned descendant still running")
			}
		})
	}
}
func TestWindowsDWORDExitCodePreserved(t *testing.T) {
	r, err := Run(context.Background(), helperRequest("dword"))
	if err != nil || !r.ExitCodeValid || r.ExitCode != 0xC000013A || r.Outcome != OutcomeAbnormal {
		t.Fatalf("err=%v result=%s", err, r)
	}
}
