package exec

import (
	"context"
	"errors"
	"os"
	osexec "os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func resolveTestPython(codeRoot string) string {
	venv := filepath.Join(codeRoot, ".venv", "Scripts", "python.exe")
	if os.PathSeparator != '\\' {
		venv = filepath.Join(codeRoot, ".venv", "bin", "python")
	}
	if _, err := os.Stat(venv); err == nil {
		return venv
	}
	names := []string{"python3", "python"}
	if os.PathSeparator == '\\' {
		names = []string{"python", "python3"}
	}
	for _, name := range names {
		if found, err := osexec.LookPath(name); err == nil {
			if strings.Contains(strings.ToLower(found), "windowsapps") {
				continue
			}
			return found
		}
	}
	return venv
}

func helperRequest(mode string) Request {
	code, _ := filepath.Abs("../..")
	python := resolveTestPython(code)
	script := map[string]string{
		"hello":  "import sys;sys.stdout.write('hello-out');sys.stderr.write('hello-err')",
		"envcwd": "import os,sys;sys.stdout.write(os.getcwd()+'|'+os.environ.get('CRAWLER_EXEC_VALUE',''))",
		"exit":   "import sys;sys.exit(7)", "sleep": "import time;time.sleep(30)", "flood": "import sys;sys.stdout.write('x'*8192)",
		"dword":     "import ctypes;ctypes.windll.kernel32.ExitProcess(0xC000013A)",
		"tree":      "import os,sys,subprocess,time;p=subprocess.Popen([sys.executable,'-c','import time;time.sleep(30)']);open(os.environ['CRAWLER_EXEC_PID_FILE'],'w').write(str(p.pid));time.sleep(30)",
		"tree-exit": "import os,sys,subprocess;p=subprocess.Popen([sys.executable,'-c','import time;time.sleep(30)']);open(os.environ['CRAWLER_EXEC_PID_FILE'],'w').write(str(p.pid))",
	}[mode]
	cwd, _ := os.Getwd()
	minimalEnv := []string{"PATH=" + os.Getenv("PATH"), "SystemRoot=" + os.Getenv("SystemRoot"), "WINDIR=" + os.Getenv("WINDIR"), "TEMP=" + os.Getenv("TEMP"), "TMP=" + os.Getenv("TMP"), "CRAWLER_EXEC_MODE=" + mode}
	// Full ./... runs may experience host process-start jitter. The cause is
	// not established by a passing rerun. Execution-specific timeout tests
	// override this helper budget to 100ms.
	return Request{Argv: []string{python, "-X", "utf8", "-c", script}, Dir: cwd, Env: minimalEnv, MaxOutputBytes: 4096, Timeout: 30 * time.Second}
}
func TestRunCapturesRawStreams(t *testing.T) {
	r, err := Run(context.Background(), helperRequest("hello"))
	if err != nil || !r.Success() || string(r.Stdout) != "hello-out" || string(r.Stderr) != "hello-err" {
		t.Fatalf("err=%v result=%s out=%q err=%q", err, r, r.Stdout, r.Stderr)
	}
}
func TestRunUsesCwdAndExplicitEnvironment(t *testing.T) {
	req := helperRequest("envcwd")
	req.Dir = t.TempDir()
	req.Env = append(req.Env, "CRAWLER_EXEC_VALUE=expected")
	r, err := Run(context.Background(), req)
	parts := strings.SplitN(string(r.Stdout), "|", 2)
	if err != nil || !r.Success() || len(parts) != 2 || filepath.Clean(parts[0]) != filepath.Clean(req.Dir) || parts[1] != "expected" {
		t.Fatalf("err=%v result=%s output=%q stderr=%q", err, r, r.Stdout, r.Stderr)
	}
}
func TestRunReportsNonZeroExit(t *testing.T) {
	r, err := Run(context.Background(), helperRequest("exit"))
	if err != nil || r.Success() || !r.ExitCodeValid || r.ExitCode != 7 {
		t.Fatalf("err=%v result=%s", err, r)
	}
}
func TestRunTimeoutTerminatesChild(t *testing.T) {
	req := helperRequest("sleep")
	req.Timeout = 100 * time.Millisecond
	r, err := Run(context.Background(), req)
	if !errors.Is(err, ErrTimeout) || !r.TimedOut || !r.Canceled || !r.Terminated {
		t.Fatalf("err=%v result=%s", err, r)
	}
}
func TestRunContextCancellationTerminatesChild(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(100 * time.Millisecond); cancel() }()
	r, err := Run(ctx, helperRequest("sleep"))
	if !errors.Is(err, ErrCanceled) || r.TimedOut || !r.Canceled || !r.Terminated {
		t.Fatalf("err=%v result=%s", err, r)
	}
}
func TestRunRejectsAmbiguousRequests(t *testing.T) {
	for name, req := range map[string]Request{"empty": {}, "cwd": {Argv: []string{os.Args[0]}, Dir: filepath.Join(t.TempDir(), "missing")}, "env": {Argv: []string{os.Args[0]}, Dir: t.TempDir(), Env: []string{"NO_SEPARATOR"}}} {
		t.Run(name, func(t *testing.T) {
			if _, err := Run(context.Background(), req); err == nil {
				t.Fatal("invalid request accepted")
			}
		})
	}
}
func TestOutputLimitIsNotSuccess(t *testing.T) {
	req := helperRequest("flood")
	req.MaxOutputBytes = 128
	r, err := Run(context.Background(), req)
	if !errors.Is(err, ErrOutputLimit) || !r.StdoutTruncated || r.Success() || len(r.Stdout) != 128 {
		t.Fatalf("err=%v result=%s", err, r)
	}
}
func TestStartedCallbackFailureStopsChild(t *testing.T) {
	req := helperRequest("sleep")
	calls := 0
	req.OnStarted = func(pid int) error {
		calls++
		if pid <= 0 {
			t.Error("invalid pid")
		}
		return errors.New("private-message")
	}
	r, err := Run(context.Background(), req)
	if !errors.Is(err, ErrStartedCallback) || calls != 1 || r.Pid <= 0 {
		t.Fatalf("err=%v calls=%d", err, calls)
	}
}
func TestMain(m *testing.M) {
	root, _ := filepath.Abs("../../.cache/s3-exec-tests")
	if os.MkdirAll(root, 0700) != nil {
		os.Exit(2)
	}
	_ = os.Setenv("TMP", root)
	_ = os.Setenv("TEMP", root)
	_ = os.Setenv("TMPDIR", root)
	os.Exit(m.Run())
}
