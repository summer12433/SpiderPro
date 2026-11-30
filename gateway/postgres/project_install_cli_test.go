package postgres

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// The actual worker-agent CLI is used without privileged PG fixture env. It
// connects only to the two owned TLS endpoints and executes one fixture task.
func startInstalledWorkerCLI(t *testing.T, f installedProjectFixture, gateway, python, state string) func() {
	t.Helper()
	if !filepath.IsAbs(f.WorkerBinary) {
		t.Fatal("absolute Worker CLI required")
	}
	doc := map[string]any{
		"worker_id": f.WorkerID, "gateway_address": gateway, "server_name": "localhost",
		"ca_cert_file": f.CACertFile, "client_cert_file": f.ClientCertFile, "client_key_file": f.ClientKeyFile,
		"execution_enabled": true, "controls_enabled": true, "managed_projects_enabled": true,
		"project_root": f.ProjectRoot, "run_root": f.RunRoot, "project_versions_file": f.VersionsFile,
		"runtime_executables": []string{python}, "journal_file": filepath.Join(state, "cli-journal.json"),
		"control_file": filepath.Join(state, "cli-control.json"), "heartbeat_seconds": 1,
		"backoff_initial_ms": 100, "backoff_max_ms": 200, "dial_seconds": 3,
		"project_sync": map[string]any{"base_url": f.ArtifactBaseURL, "server_name": "localhost",
			"staging_root": f.StagingRoot, "poll_seconds": 1, "timeout_seconds": 10, "max_versions": 4},
	}
	raw, _ := json.Marshal(doc)
	config := filepath.Join(state, "worker-cli.json")
	if err := os.WriteFile(config, raw, 0600); err != nil {
		t.Fatal("CLI config write")
	}
	cmd := exec.Command(f.WorkerBinary, "--config", config)
	cmd.Env = []string{}
	for _, key := range []string{"PATH", "SystemRoot", "WINDIR", "COMSPEC", "PATHEXT", "TEMP", "TMP", "HOME", "USERPROFILE"} {
		if value, ok := os.LookupEnv(key); ok {
			cmd.Env = append(cmd.Env, key+"="+value)
		}
	}
	hideInstalledCLI(cmd)
	if err := cmd.Start(); err != nil {
		t.Fatal("Worker CLI start failed")
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	return func() {
		// Task/streams/terminal have already been verified before this cleanup.
		// Killing this test-owned idle process is cleanup, not a crash test.
		_ = cmd.Process.Kill()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("Worker CLI cleanup timeout")
		}
	}
}
