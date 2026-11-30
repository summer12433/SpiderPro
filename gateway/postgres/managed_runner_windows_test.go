//go:build windows

package postgres

import (
	"archive/zip"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	workeragent "crawler-platform/contracts/worker/agent"
	"crawler-platform/contracts/worker/interactive"
	"crawler-platform/contracts/worker/project"
	"golang.org/x/sys/windows"
)

func TestNativeWorkerManagedRunnerCancelOverMTLS(t *testing.T) {
	testNativeWorkerAgentScenario(t, false, false, false, true, false, false, true, true)
}

func nativeManagedRunnerHandler(t *testing.T, dir, python string) workeragent.TaskHandler {
	t.Helper()
	root, runs := filepath.Join(dir, "projects"), filepath.Join(dir, "runs")
	user, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		t.Fatal(err)
	}
	sid := user.User.Sid.String()
	for _, path := range []string{root, runs} {
		code, _ := filepath.Abs("../../.cache/s3-pg-agent")
		rel, e := filepath.Rel(code, path)
		if e != nil || rel == "." || strings.HasPrefix(rel, "..") || filepath.IsAbs(rel) {
			t.Fatal("owned fixture ACL path")
		}
		if os.Mkdir(path, 0700) != nil {
			t.Fatal("owned project directory")
		}
		sd, e := windows.SecurityDescriptorFromString("D:P(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;FA;;;" + sid + ")")
		if e != nil {
			t.Fatal(e)
		}
		acl, _, e := sd.DACL()
		if e != nil {
			t.Fatal(e)
		}
		if e = windows.SetNamedSecurityInfo(path, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION, nil, nil, acl, nil); e != nil {
			t.Fatal(e)
		}
	}
	archive := filepath.Join(dir, "source.zip")
	f, err := os.Create(archive)
	if err != nil {
		t.Fatal(err)
	}
	z := zip.NewWriter(f)
	entry, err := z.Create("main.py")
	if err != nil {
		t.Fatal(err)
	}
	_, err = entry.Write([]byte("import sys,time\nopen('executions.txt','a').write('1')\nsys.stdout.buffer.write(b'live-head');sys.stdout.flush()\ntime.sleep(30)\n"))
	if err != nil {
		t.Fatal(err)
	}
	if z.Close() != nil || f.Close() != nil {
		t.Fatal("zip close")
	}
	data, err := os.ReadFile(archive)
	if err != nil {
		t.Fatal(err)
	}
	sha := digest(data)
	if _, err = project.Publish(context.Background(), root, archive, sha); err != nil {
		t.Fatal(err)
	}
	prepare, err := workeragent.NewProjectPreparer(root, runs, map[string]string{"owned-managed-runner-v1": sha})
	if err != nil {
		t.Fatal(err)
	}
	nonce, _ := uuid()
	runner, err := interactive.New(interactive.RunnerConfig{PipeName: `\\.\pipe\crawler-pg-owned-` + nonce, Policy: interactive.SessionPolicy{AllowedUserSIDs: []string{sid}, AllowDisconnected: true}, AllowedCallerSIDs: []string{sid}})
	if err != nil {
		t.Fatal("no authorized existing user Session for native managed Runner")
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("owned native Runner cleanup")
		}
	})
	client, err := interactive.NewClient(interactive.ClientConfig{PipeName: `\\.\pipe\crawler-pg-owned-` + nonce, ExpectedRunnerSID: sid})
	if err != nil {
		t.Fatal(err)
	}
	return workeragent.JSONProcessHandler{Prepare: prepare, Interactive: client, AllowedExecutables: []string{python}}
}
