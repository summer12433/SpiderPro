//go:build windows

package agent

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	v2 "crawler-platform/contracts/gen/agent/v2"
	workerexec "crawler-platform/contracts/worker/exec"
	"crawler-platform/contracts/worker/interactive"
	"crawler-platform/contracts/worker/project"
	"golang.org/x/sys/windows"
)

// These tests exercise production Publish/Preparer/Handler/Client/Runner over a
// real local named pipe. They are not management API/PG/Redis acceptance.
func nativeInteractiveClient(t *testing.T, required bool) (*interactive.Client, uint32) {
	t.Helper()
	user, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		t.Fatal(err)
	}
	sid := user.User.Sid.String()
	var session uint32
	if err = windows.ProcessIdToSessionId(windows.GetCurrentProcessId(), &session); err != nil {
		t.Fatal(err)
	}
	nonce := make([]byte, 16)
	if _, err = rand.Read(nonce); err != nil {
		t.Fatal(err)
	}
	pipe := `\\.\pipe\crawler-managed-test-` + hex.EncodeToString(nonce)
	runner, err := interactive.New(interactive.RunnerConfig{
		PipeName: pipe, AllowedCallerSIDs: []string{sid},
		Policy: interactive.SessionPolicy{AllowedSessionIDs: []uint32{session}, AllowedUserSIDs: []string{sid}, AllowDisconnected: true},
	})
	if !required && errors.Is(err, interactive.ErrNoSessionAvailable) {
		t.Skip("no existing allowlisted user Session; no login or service-session fallback")
	}
	if err != nil {
		t.Fatalf("existing-session Runner: %s", interactive.ErrorStableName(err))
	}
	if session == 0 || runner.Session().SessionID != session {
		t.Fatal("Runner did not select this process's existing nonzero Session")
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil && !errors.Is(err, context.Canceled) {
				t.Errorf("Runner shutdown: %s", interactive.ErrorStableName(err))
			}
		case <-time.After(6 * time.Second):
			t.Error("Runner did not stop after owned execution")
		}
	})
	client, err := interactive.NewClient(interactive.ClientConfig{PipeName: pipe, ExpectedRunnerSID: sid, ConnectTimeout: 3 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	return client, session
}

func interactiveManagedFixture(t *testing.T, files map[string][]byte, program string, argv []string, timeout int) (JSONProcessHandler, *v2.MasterTaskMessage, string, string, string) {
	t.Helper()
	dir := journalTemp(t)
	secureManagedFixture(t, dir)
	t.Logf("owned_interactive_fixture=%s", dir)
	root, runs := filepath.Join(dir, "projects"), filepath.Join(dir, "runs")
	if os.Mkdir(root, 0700) != nil || os.Mkdir(runs, 0700) != nil {
		t.Fatal("owned roots")
	}
	archivePath := filepath.Join(dir, "source.zip")
	var buffer bytes.Buffer
	archive := zip.NewWriter(&buffer)
	names := make([]string, 0, len(files))
	for name := range files {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		entry, err := archive.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = entry.Write(files[name]); err != nil {
			t.Fatal(err)
		}
	}
	if archive.Close() != nil || os.WriteFile(archivePath, buffer.Bytes(), 0600) != nil {
		t.Fatal("owned archive write")
	}
	sum := sha256.Sum256(buffer.Bytes())
	digest := hex.EncodeToString(sum[:])
	if _, err := project.Publish(context.Background(), root, archivePath, digest); err != nil {
		t.Fatal(err)
	}
	prepare, err := NewProjectPreparer(root, runs, map[string]string{"managed-interactive-v1": digest})
	if err != nil {
		t.Fatal(err)
	}
	offer := selectorInteractiveOffer(t)
	updateTask(t, offer, func(d map[string]any) {
		d["project_version_id"] = "managed-interactive-v1"
		d["timeout_sec"] = timeout
		d["env"] = map[string]string{"PYTHONDONTWRITEBYTECODE": "1"}
		d["entrypoint"] = map[string]any{"mode": "argv", "argv": append([]string{program}, argv...), "workdir": "."}
	})
	return JSONProcessHandler{Prepare: prepare, AllowedExecutables: []string{program}}, offer, root, runs, digest
}

func TestManagedExplicitInteractiveNativePipe(t *testing.T) {
	code, _ := filepath.Abs("../..")
	python := filepath.Join(code, ".venv", "Scripts", "python.exe")
	if _, err := os.Stat(python); err != nil {
		t.Skip("locked Python runtime unavailable")
	}
	script := []byte("import ctypes,os,sys\nfrom pathlib import Path\ns=ctypes.c_ulong()\nassert ctypes.windll.kernel32.ProcessIdToSessionId(os.getpid(),ctypes.byref(s))\nprint('native-session:'+str(s.value),flush=True)\nprint('native-interactive:stderr',file=sys.stderr,flush=True)\nPath('result.txt').write_text('workspace-only')\n")
	h, offer, root, runs, digest := interactiveManagedFixture(t, map[string][]byte{"main.py": script}, python, []string{"main.py"}, 10)
	client, session := nativeInteractiveClient(t, false)
	var nativeResult workerexec.Result
	var nativeErr error
	h.Interactive = interactiveExecFunc(func(ctx context.Context, request workerexec.Request) (workerexec.Result, error) {
		nativeResult, nativeErr = client.Run(ctx, request)
		return nativeResult, nativeErr
	})
	starts := 0
	streams := map[v2.StreamKind][]byte{}
	r, err := h.HandleStreaming(context.Background(), offer, func() error { starts++; return nil }, func(_ context.Context, kind v2.StreamKind, data []byte) error {
		streams[kind] = append(streams[kind], data...)
		return nil
	})
	if err != nil || r.Status != v2.TerminalStatus_SUCCEEDED || starts != 1 || strings.ReplaceAll(string(streams[v2.StreamKind_STDOUT]), "\r\n", "\n") != fmt.Sprintf("native-session:%d\n", session) || strings.ReplaceAll(string(streams[v2.StreamKind_STDERR]), "\r\n", "\n") != "native-interactive:stderr\n" {
		t.Fatalf("native managed Runner: err=%v status=%v exit=%v failure=%v starts=%d stdout=%q stderr=%q native=%s nativeErr=%v", err, r.Status, r.ExitCode, r.Failure, starts, streams[v2.StreamKind_STDOUT], streams[v2.StreamKind_STDERR], nativeResult, nativeErr)
	}
	workspace := filepath.Join(runs, "attempt-"+offer.Envelope.AttemptId)
	if raw, err := os.ReadFile(filepath.Join(workspace, "result.txt")); err != nil || string(raw) != "workspace-only" {
		t.Fatal("Runner did not execute the verified entry in the isolated workspace")
	}
	if _, err = project.Resolve(context.Background(), root, digest); err != nil {
		t.Fatal("immutable project changed")
	}
	duplicate, err := h.Handle(context.Background(), offer, func() error { starts++; return nil })
	if err != nil || duplicate.Status != v2.TerminalStatus_FAILED || duplicate.Failure != v2.FailureKind_EXECUTION_FAILURE || duplicate.ExitCode != nil || starts != 1 {
		t.Fatal("same attempt workspace was re-executed")
	}
	t.Logf("real native pipe, kernel child Session=%d, verified managed workspace, exact stdout/stderr, no duplicate execution", session)
}

func TestManagedInteractiveNativePipeCancellationAndDeliveryFailure(t *testing.T) {
	code, _ := filepath.Abs("../..")
	python := filepath.Join(code, ".venv", "Scripts", "python.exe")
	if _, err := os.Stat(python); err != nil {
		t.Skip("locked Python runtime unavailable")
	}
	for _, mode := range []string{"started-failure", "output-failure", "session-lost", "authorized-cancel"} {
		t.Run(mode, func(t *testing.T) {
			h, offer, _, _, _ := interactiveManagedFixture(t, map[string][]byte{"main.py": []byte("import time\nprint('ready',flush=True)\ntime.sleep(30)\n")}, python, []string{"main.py"}, 10)
			client, _ := nativeInteractiveClient(t, false)
			var process windows.Handle
			t.Cleanup(func() {
				if process != 0 {
					_ = windows.CloseHandle(process)
				}
			})
			h.Interactive = interactiveExecFunc(func(ctx context.Context, req workerexec.Request) (workerexec.Result, error) {
				started := req.OnStarted
				req.OnStarted = func(pid int) error {
					var err error
					process, err = windows.OpenProcess(windows.SYNCHRONIZE, false, uint32(pid))
					if err != nil {
						return err
					}
					return started(pid)
				}
				return client.Run(ctx, req)
			})
			ctx, cancel := context.WithCancelCause(context.Background())
			defer cancel(nil)
			starts, outputs := 0, 0
			r, err := h.HandleStreaming(ctx, offer, func() error {
				starts++
				if mode == "started-failure" {
					return errors.New("synthetic-started-delivery-failure")
				}
				return nil
			}, func(context.Context, v2.StreamKind, []byte) error {
				outputs++
				switch mode {
				case "output-failure":
					return errors.New("synthetic-log-delivery-failure")
				case "session-lost":
					cancel(context.Canceled)
				case "authorized-cancel":
					cancel(errAuthorizedCancel)
				}
				return nil
			})
			if starts != 1 || process == 0 {
				t.Fatalf("owned child start/handle missing: starts=%d", starts)
			}
			// Hold the kernel handle, not a racy PID-exists check. Returning a
			// failure/cancel is only valid after the actual child has exited.
			if state, waitErr := windows.WaitForSingleObject(process, 2000); waitErr != nil || state != windows.WAIT_OBJECT_0 {
				t.Fatal("Runner returned before owned child was reaped")
			}
			switch mode {
			case "started-failure", "output-failure":
				if err == nil || err.Error() != "WORKER_AGENT_EXECUTION_INCOMPLETE" || r.Status != v2.TerminalStatus_TERMINAL_UNSPECIFIED {
					t.Fatalf("delivery failure minted a terminal: err=%v status=%v", err, r.Status)
				}
				if mode == "started-failure" && outputs != 0 {
					t.Fatal("output escaped unsuccessful Started gate")
				}
			case "session-lost":
				if err == nil || err.Error() != "WORKER_AGENT_EXECUTION_INTERRUPTED" || r.Status != v2.TerminalStatus_TERMINAL_UNSPECIFIED || outputs == 0 {
					t.Fatalf("session loss minted a terminal: err=%v status=%v", err, r.Status)
				}
			case "authorized-cancel":
				if err != nil || r.Status != v2.TerminalStatus_CANCELLED || r.Failure != v2.FailureKind_TASK_CANCELLED || r.ExitCode != nil || outputs == 0 {
					t.Fatalf("authorized cancel lost intent: err=%v status=%v", err, r.Status)
				}
			}
		})
	}
}

func TestManagedInteractiveChromeLocal(t *testing.T) {
	if os.Getenv("CRAWLER_S5_CHROME_LOCAL") != "1" {
		t.Skip("explicit opt-in required: opens a temporary headful Chrome in the existing user Session")
	}
	node, chrome := os.Getenv("CRAWLER_S5_NODE_EXE"), os.Getenv("CRAWLER_S5_CHROME_EXE")
	for _, program := range []string{node, chrome} {
		info, err := os.Lstat(program)
		if !filepath.IsAbs(program) || err != nil || !info.Mode().IsRegular() {
			t.Fatal("explicit controlled Node/Chrome regular-file paths required")
		}
	}
	code, _ := filepath.Abs("../..")
	files := map[string][]byte{}
	for _, name := range []string{"browser_local.cjs", "local.html"} {
		raw, err := os.ReadFile(filepath.Join(code, "examples", "s5-local", "chrome", name))
		if err != nil {
			t.Fatal(err)
		}
		files[name] = raw
	}
	h, offer, root, runs, digest := interactiveManagedFixture(t, files, node, []string{"browser_local.cjs"}, 45)
	// Fresh dedicated profile, never a default/existing browser profile. It is
	// outside immutable content and removed with this exact owned test root.
	profile := filepath.Join(filepath.Dir(root), "chrome-profile")
	if err := os.Mkdir(profile, 0700); err != nil {
		t.Fatal(err)
	}
	updateTask(t, offer, func(d map[string]any) {
		d["entrypoint"].(map[string]any)["argv"] = []string{node, "browser_local.cjs", "--browser", chrome, "--profile", profile}
	})
	client, session := nativeInteractiveClient(t, true)
	var process windows.Handle
	t.Cleanup(func() {
		if process != 0 {
			_ = windows.CloseHandle(process)
		}
	})
	h.Interactive = interactiveExecFunc(func(ctx context.Context, req workerexec.Request) (workerexec.Result, error) {
		started := req.OnStarted
		req.OnStarted = func(pid int) error {
			var err error
			process, err = windows.OpenProcess(windows.SYNCHRONIZE, false, uint32(pid))
			if err != nil {
				return err
			}
			return started(pid)
		}
		return client.Run(ctx, req)
	})
	starts := 0
	streams := map[v2.StreamKind][]byte{}
	r, err := h.HandleStreaming(context.Background(), offer, func() error { starts++; return nil }, func(_ context.Context, kind v2.StreamKind, data []byte) error {
		streams[kind] = append(streams[kind], data...)
		return nil
	})
	if err != nil || r.Status != v2.TerminalStatus_SUCCEEDED || r.ExitCode == nil || *r.ExitCode != 0 || starts != 1 || string(streams[v2.StreamKind_STDOUT]) != "chrome-example:stdout\n" || string(streams[v2.StreamKind_STDERR]) != "chrome-example:stderr\n" {
		t.Fatalf("managed Chrome: err=%v status=%v starts=%d stdout=%q stderr=%q", err, r.Status, starts, streams[v2.StreamKind_STDOUT], streams[v2.StreamKind_STDERR])
	}
	if process == 0 {
		t.Fatal("Chrome task's Node process handle missing")
	}
	if state, waitErr := windows.WaitForSingleObject(process, 2000); waitErr != nil || state != windows.WAIT_OBJECT_0 {
		t.Fatal("Chrome task returned before owned Node exited")
	}
	manifest, err := project.Resolve(context.Background(), root, digest)
	if err != nil {
		t.Fatal("Chrome changed immutable project content")
	}
	workspace := filepath.Join(runs, "attempt-"+offer.Envelope.AttemptId)
	for name, raw := range files {
		actual, err := os.ReadFile(filepath.Join(workspace, name))
		if err != nil || !bytes.Equal(raw, actual) {
			t.Fatal("Chrome entry was not the verified project bytes")
		}
	}
	for _, program := range []string{node, chrome} {
		raw, err := os.ReadFile(program)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("runtime=%s sha256=%x", program, sha256.Sum256(raw))
	}
	t.Logf("scope=managed-local-native-pipe-not-management-API-not-PG-not-Redis Session=%d project=%s files=%d; Chrome example checked real window/local DOM/loopback CDP; Job reaped before return", session, digest, len(manifest.Files))
}
