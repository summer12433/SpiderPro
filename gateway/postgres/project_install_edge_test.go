package postgres

import (
	"bufio"
	"encoding/json"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func startInstalledEdgeCLI(t *testing.T, f installedProjectFixture, gateway, state string) (string, func()) {
	t.Helper()
	if !filepath.IsAbs(f.EdgeBinary) {
		t.Fatal("absolute Edge CLI required")
	}
	u, err := url.Parse(f.ArtifactBaseURL)
	if err != nil || u.Scheme != "https" {
		t.Fatal("fixture artifact URL invalid")
	}
	// Reserve a fresh loopback candidate, then release immediately before the
	// owned CLI bind. A conflicting bind fails the test; nothing is killed.
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal("Edge test port reservation failed")
	}
	address := listener.Addr().String()
	_ = listener.Close()
	doc := map[string]any{"listen_address": address, "worker_server_name": "localhost",
		"grpc_upstream": gateway, "artifact_upstream": u.Host, "hello_timeout_seconds": 3,
		"dial_timeout_seconds": 3, "max_connections": 16}
	if f.ManagementUpstream != "" {
		doc["management_server_name"], doc["management_upstream"] = f.ManagementServerName, f.ManagementUpstream
	}
	raw, _ := json.Marshal(doc)
	config := filepath.Join(state, "edge.json")
	if os.WriteFile(config, raw, 0600) != nil {
		t.Fatal("Edge config write failed")
	}
	cmd := exec.Command(f.EdgeBinary, "--config", config)
	cmd.Env = []string{}
	for _, key := range []string{"SystemRoot", "WINDIR", "TEMP", "TMP"} {
		if value, ok := os.LookupEnv(key); ok {
			cmd.Env = append(cmd.Env, key+"="+value)
		}
	}
	hideInstalledCLI(cmd)
	stdout, err := cmd.StdoutPipe()
	if err != nil || cmd.Start() != nil {
		t.Fatal("Edge CLI start failed")
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	stop := func() {
		_ = cmd.Process.Kill()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("Edge CLI cleanup timeout")
		}
	}
	ready := make(chan string, 1)
	go func() {
		scan := bufio.NewScanner(stdout)
		if scan.Scan() {
			ready <- scan.Text()
		} else {
			ready <- ""
		}
	}()
	select {
	case line := <-ready:
		if line != "EDGE_ROUTER_READY" {
			stop()
			t.Fatal("Edge CLI did not become ready")
		}
	case <-time.After(5 * time.Second):
		stop()
		t.Fatal("Edge CLI ready timeout")
	}
	return address, stop
}
