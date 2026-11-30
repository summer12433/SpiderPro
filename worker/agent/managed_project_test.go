package agent

import (
	"archive/zip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"

	v2 "crawler-platform/contracts/gen/agent/v2"
	"crawler-platform/contracts/worker/project"
)

func managedFixture(t *testing.T) (TaskPreparer, *v2.MasterTaskMessage, string, string, string) {
	t.Helper()
	return managedFixtureWithScript(t, "from pathlib import Path\nPath('result.txt').write_text('workspace-only')\nprint('managed-out')\n")
}

func managedFixtureWithScript(t *testing.T, script string) (TaskPreparer, *v2.MasterTaskMessage, string, string, string) {
	t.Helper()
	dir := journalTemp(t)
	root, runs := filepath.Join(dir, "projects"), filepath.Join(dir, "runs")
	if os.Mkdir(root, 0700) != nil || os.Mkdir(runs, 0700) != nil {
		t.Fatal("owned roots")
	}
	secureManagedFixture(t, root)
	secureManagedFixture(t, runs)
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
	_, err = entry.Write([]byte(script))
	if err != nil {
		t.Fatal(err)
	}
	if z.Close() != nil || f.Close() != nil {
		t.Fatal("zip close")
	}
	bytes, err := os.ReadFile(archive)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(bytes)
	digest := hex.EncodeToString(sum[:])
	if _, err = project.Publish(context.Background(), root, archive, digest); err != nil {
		t.Fatal(err)
	}
	prepare, err := NewProjectPreparer(root, runs, map[string]string{"managed-v1": digest})
	if err != nil {
		t.Fatal(err)
	}
	code, _ := filepath.Abs("../..")
	python := resolveTestPython(code)
	o := testOffer()
	updateTask(t, o, func(d map[string]any) {
		d["project_version_id"] = "managed-v1"
		d["entrypoint"] = map[string]any{"mode": "argv", "argv": []string{python, "main.py"}, "workdir": "."}
	})
	return prepare, o, root, runs, digest
}

func TestManagedProjectRunsVerifiedVersionInSeparateWorkspace(t *testing.T) {
	prepare, o, root, runs, digest := managedFixture(t)
	code, _ := filepath.Abs("../..")
	python := resolveTestPython(code)
	started := 0
	r, err := (JSONProcessHandler{Prepare: prepare, AllowedExecutables: []string{python}}).Handle(context.Background(), o, func() error { started++; return nil })
	if err != nil || r.Status != v2.TerminalStatus_SUCCEEDED || started != 1 {
		t.Fatalf("managed execution err=%v status=%v", err, r.Status)
	}
	workspace := filepath.Join(runs, "attempt-"+o.Envelope.AttemptId)
	data, err := os.ReadFile(filepath.Join(workspace, "result.txt"))
	if err != nil || string(data) != "workspace-only" {
		t.Fatal("output did not land in isolated attempt workspace")
	}
	if _, err = project.Resolve(context.Background(), root, digest); err != nil {
		t.Fatal("task mutated immutable published version")
	}
	if _, err = prepare(context.Background(), o); err == nil {
		t.Fatal("same attempt silently reused old workspace")
	}
}

func TestManagedProjectRejectsUnknownVersionAndEscapingEntrypoint(t *testing.T) {
	prepare, o, _, _, _ := managedFixture(t)
	updateTask(t, o, func(d map[string]any) { d["project_version_id"] = "unknown" })
	if _, err := prepare(context.Background(), o); err == nil {
		t.Fatal("unknown version executed")
	}
	updateTask(t, o, func(d map[string]any) {
		d["project_version_id"] = "managed-v1"
		d["entrypoint"].(map[string]any)["workdir"] = "../outside"
	})
	if _, err := prepare(context.Background(), o); err == nil {
		t.Fatal("escaping working directory accepted")
	}
	updateTask(t, o, func(d map[string]any) {
		e := d["entrypoint"].(map[string]any)
		e["workdir"] = "."
		e["argv"].([]any)[1] = "../outside.py"
	})
	if _, err := prepare(context.Background(), o); err == nil {
		t.Fatal("escaping entry script accepted")
	}
}

func TestManagedProjectRejectsTamperedVersionBeforeSpawn(t *testing.T) {
	prepare, o, root, _, digest := managedFixture(t)
	manifest, err := project.Resolve(context.Background(), root, digest)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(manifest.ContentDir(), "main.py"), []byte("tampered"), 0600); err != nil {
		t.Fatal(err)
	}
	started := 0
	r, err := (JSONProcessHandler{Prepare: prepare}).Handle(context.Background(), o, func() error { started++; return nil })
	if err != nil || r.Status != v2.TerminalStatus_FAILED || r.Failure != v2.FailureKind_EXECUTION_FAILURE || r.ExitCode != nil || started != 0 {
		t.Fatalf("tampered release must fail without spawn: result=%v err=%v started=%d", r, err, started)
	}
}

func TestManagedProjectRejectsInlineCodeBeforeWorkspace(t *testing.T) {
	prepare, o, _, runs, _ := managedFixture(t)
	code, _ := filepath.Abs("../..")
	python := resolveTestPython(code)
	updateTask(t, o, func(d map[string]any) {
		d["entrypoint"] = map[string]any{"mode": "argv", "argv": []string{python, "-c", "import time; time.sleep(45)"}, "workdir": "."}
	})
	started := 0
	_, prepareErr := prepare(context.Background(), o)
	if prepareErr == nil || prepareErr.Error() != "WORKER_PROJECT_ENTRY_FILE_REQUIRED" {
		t.Fatalf("inline code did not hit script-file gate: %v", prepareErr)
	}
	r, err := (JSONProcessHandler{Prepare: prepare, AllowedExecutables: []string{python}}).Handle(context.Background(), o, func() error { started++; return nil })
	if err != nil || r.Status != v2.TerminalStatus_FAILED || r.Failure != v2.FailureKind_EXECUTION_FAILURE || r.ExitCode != nil || started != 0 {
		t.Fatalf("inline code must fail without execution: result=%v err=%v started=%d", r, err, started)
	}
	entries, readErr := os.ReadDir(runs)
	if readErr != nil || len(entries) != 0 {
		t.Fatalf("rejected inline code created a workspace: entries=%v err=%v", entries, readErr)
	}
}
