package main

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"crawler-platform/contracts/gateway/daemon"
)

func TestRunRequiresExplicitConfig(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run(nil, &stdout, &stderr); code != 2 {
		t.Fatalf("exit=%d", code)
	}
	if !strings.Contains(stderr.String(), "GATEWAY_DAEMON_CONFIG_REQUIRED") {
		t.Fatalf("stderr=%q", stderr.String())
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout=%q", stdout.String())
	}
}

func TestRunCheckConfigUsesStableErrorWithoutEchoingPath(t *testing.T) {
	var stdout, stderr bytes.Buffer
	path := filepath.Join(t.TempDir(), "secret-name-not-real", "gateway.json")
	if code := run([]string{"-config", path, "-check-config"}, &stdout, &stderr); code != 1 {
		t.Fatalf("exit=%d", code)
	}
	output := stdout.String() + stderr.String()
	if !strings.Contains(output, "GATEWAY_DAEMON_CONFIG_FILE_INVALID") {
		t.Fatalf("output=%q", output)
	}
	if strings.Contains(output, path) {
		t.Fatalf("configuration path leaked: %q", output)
	}
}

func TestRunReturnsNonzeroWhenRuntimeWaitFails(t *testing.T) {
	original := openRuntime
	t.Cleanup(func() { openRuntime = original })
	openRuntime = func(context.Context, string, daemon.ListenerFactory, daemon.LogFunc) (*daemon.Runtime, error) {
		return nil, errors.New("postgres://user:password@127.0.0.1/db")
	}
	var stdout, stderr bytes.Buffer
	if code := run([]string{"-config", "D:/gateway.json"}, &stdout, &stderr); code != 1 {
		t.Fatalf("exit=%d", code)
	}
	if !strings.Contains(stderr.String(), "GATEWAY_DAEMON_INTERNAL_ERROR") ||
		strings.Contains(stderr.String(), "password") {
		t.Fatalf("stderr=%q", stderr.String())
	}
}
