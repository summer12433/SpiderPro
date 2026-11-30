package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestExecutionConfigRequiresDurableControlsManagedReleaseAndRuntime(t *testing.T) {
	dir := t.TempDir()
	doc := map[string]any{"execution_enabled": true, "journal_file": filepath.Join(dir, "journal.json"), "worker_id": "worker-01", "gateway_address": "127.0.0.1:443", "server_name": "gateway.test", "ca_cert_file": filepath.Join(dir, "ca"), "client_cert_file": filepath.Join(dir, "cert"), "client_key_file": filepath.Join(dir, "key")}
	path := filepath.Join(dir, "agent.json")
	write := func() {
		raw, _ := json.Marshal(doc)
		if os.WriteFile(path, raw, 0600) != nil {
			t.Fatal("fixture write")
		}
	}
	write()
	if _, err := load(path); err == nil || err.Error() != "WORKER_CONTROL_STORE_REQUIRED" {
		t.Fatal("production execution accepted no durable control ledger")
	}
	doc["controls_enabled"], doc["control_file"] = true, filepath.Join(dir, "controls.json")
	write()
	if _, err := load(path); err == nil || err.Error() != "WORKER_MANAGED_PROJECT_CONFIG_REQUIRED" {
		t.Fatal("production execution accepted unmanaged arbitrary cwd")
	}
	doc["managed_projects_enabled"], doc["project_root"], doc["run_root"], doc["project_versions_file"], doc["runtime_executables"] = true, filepath.Join(dir, "projects"), filepath.Join(dir, "runs"), filepath.Join(dir, "versions.json"), []string{os.Args[0]}
	write()
	cfg, err := load(path)
	if err != nil || !cfg.ControlsEnabled || !cfg.ManagedProjectsEnabled || cfg.ServiceName != "crawler-worker" {
		t.Fatalf("full config rejected: %v", err)
	}
	doc["interactive_pipe"] = `\\remote\pipe\crawler-runner`
	doc["interactive_runner_sid"] = "S-1-5-18"
	write()
	if _, err = load(path); err == nil {
		t.Fatal("remote Runner pipe accepted")
	}
}

func TestCLIRejectsArgumentsWithoutEchoingPrivateValues(t *testing.T) {
	var stderr bytes.Buffer
	if code := run([]string{"--unknown-private-value=must-not-leak"}, &stderr); code == 0 || bytes.Contains(stderr.Bytes(), []byte("must-not-leak")) {
		t.Fatal("CLI reflected untrusted/private argument")
	}
}

func TestLoadRejectsDuplicateTrailingUnknownAndNegative(t *testing.T) {
	for name, raw := range map[string]string{"duplicate": `{"worker_id":"one","worker_id":"two"}`, "trailing": `{} {}`, "unknown": `{"bad":true}`, "negative": `{"heartbeat_seconds":-1}`} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "agent.json")
			if os.WriteFile(path, []byte(raw), 0600) != nil {
				t.Fatal("write")
			}
			if _, err := load(path); err == nil {
				t.Fatal("bad config accepted")
			}
		})
	}
}

func TestLoadProjectSyncRequiresExplicitEnablementAndBoundedLimits(t *testing.T) {
	dir := t.TempDir()
	doc := map[string]any{
		"worker_id": "worker-01", "gateway_address": "127.0.0.1:443", "server_name": "gateway.test",
		"ca_cert_file": filepath.Join(dir, "ca"), "client_cert_file": filepath.Join(dir, "cert"), "client_key_file": filepath.Join(dir, "key"),
		"project_sync": map[string]any{"base_url": "https://artifacts.test:18444", "server_name": "artifacts.test",
			"staging_root": filepath.Join(dir, "staging"), "poll_seconds": 60, "timeout_seconds": 120, "max_versions": 100},
	}
	path := filepath.Join(dir, "agent.json")
	write := func() {
		raw, _ := json.Marshal(doc)
		if err := os.WriteFile(path, raw, 0600); err != nil {
			t.Fatal("fixture write:", err)
		}
	}
	write()
	if _, err := load(path); err == nil || err.Error() != "WORKER_PROJECT_SYNC_CONFIG_INVALID" {
		t.Fatalf("sync enabled without execution/managed projects: %v", err)
	}
	doc["execution_enabled"], doc["controls_enabled"], doc["control_file"] = true, true, filepath.Join(dir, "controls.json")
	doc["journal_file"], doc["managed_projects_enabled"] = filepath.Join(dir, "journal.json"), true
	doc["project_root"], doc["project_versions_file"], doc["run_root"] = filepath.Join(dir, "projects"), filepath.Join(dir, "versions.json"), filepath.Join(dir, "runs")
	doc["runtime_executables"] = []string{filepath.Join(dir, "python.exe")}
	write()
	cfg, err := load(path)
	if err != nil || cfg.ProjectSync == nil || cfg.ProjectSync.PollInterval.Seconds() != 60 ||
		cfg.ProjectSync.Timeout.Seconds() != 120 || cfg.ProjectSync.MaxVersions != 100 {
		t.Fatalf("explicit sync config rejected or limits changed: cfg=%+v sync=%+v err=%v", cfg, cfg.ProjectSync, err)
	}
	sync := doc["project_sync"].(map[string]any)
	for name, value := range map[string]any{"zero_poll": 0, "over_poll": 301, "zero_timeout": 0, "over_timeout": 301, "zero_versions": 0, "over_versions": 1001} {
		oldPoll, oldTimeout, oldVersions := sync["poll_seconds"], sync["timeout_seconds"], sync["max_versions"]
		switch {
		case name == "zero_poll" || name == "over_poll":
			sync["poll_seconds"] = value
		case name == "zero_timeout" || name == "over_timeout":
			sync["timeout_seconds"] = value
		default:
			sync["max_versions"] = value
		}
		write()
		if _, err := load(path); err == nil || err.Error() != "WORKER_PROJECT_SYNC_CONFIG_INVALID" {
			t.Fatalf("%s limit accepted: %v", name, err)
		}
		sync["poll_seconds"], sync["timeout_seconds"], sync["max_versions"] = oldPoll, oldTimeout, oldVersions
	}
	delete(doc, "project_sync")
	write()
	cfg, err = load(path)
	if err != nil || cfg.ProjectSync != nil {
		t.Fatalf("omitted sync was not disabled: cfg=%+v err=%v", cfg.ProjectSync, err)
	}
}

func TestLoadDefaultsExecutionOffAndRequiresAbsoluteMaterial(t *testing.T) {
	dir := t.TempDir()
	doc := map[string]any{"worker_id": "worker-01", "gateway_address": "127.0.0.1:443", "server_name": "gateway.test", "ca_cert_file": filepath.Join(dir, "ca"), "client_cert_file": filepath.Join(dir, "cert"), "client_key_file": filepath.Join(dir, "key")}
	raw, _ := json.Marshal(doc)
	path := filepath.Join(dir, "agent.json")
	_ = os.WriteFile(path, raw, 0600)
	cfg, err := load(path)
	if err != nil || cfg.ExecutionEnabled {
		t.Fatalf("err=%v enabled=%t", err, cfg.ExecutionEnabled)
	}
	doc["client_key_file"] = "relative.pem"
	raw, _ = json.Marshal(doc)
	_ = os.WriteFile(path, raw, 0600)
	if _, err := load(path); err == nil {
		t.Fatal("relative secret path accepted")
	}
}
func TestMain(m *testing.M) {
	root, _ := filepath.Abs("../../../.cache/s3-cli-tests")
	if os.MkdirAll(root, 0700) != nil {
		os.Exit(2)
	}
	_ = os.Setenv("TMP", root)
	_ = os.Setenv("TEMP", root)
	_ = os.Setenv("TMPDIR", root)
	os.Exit(m.Run())
}

func TestStableWorkerErrorRejectsSensitiveOrMultilineText(t *testing.T) {
	const fallback = "WORKER_PROJECT_SYNC_CONFIG_INVALID"
	for _, tc := range []struct{ text, want string }{
		{"WORKER_PROJECT_SYNC_PROJECT_ROOT_INVALID", "WORKER_PROJECT_SYNC_PROJECT_ROOT_INVALID"},
		{"C:\\private\\token", fallback},
		{"WORKER_ROOT_ERROR\nsecret=password", fallback},
		{"https://user:secret@example.invalid", fallback},
	} {
		if got := stableWorkerError(errors.New(tc.text), fallback); got != tc.want {
			t.Fatalf("unsafe diagnostic accepted or stable code changed: %q", got)
		}
	}
	if got := stableWorkerError(nil, fallback); got != fallback {
		t.Fatal("nil error fallback changed")
	}
}
