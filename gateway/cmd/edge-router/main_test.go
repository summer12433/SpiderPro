package main

import (
	"bytes"
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"crawler-platform/contracts/gateway/edge"
)

func writeConfig(t *testing.T, raw string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "edge.json")
	if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestCheckConfigDoesNotBindOrLeakArguments(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	path := writeConfig(t, edgeConfig(listener.Addr().String()))
	var stdout, stderr bytes.Buffer
	if code := run([]string{"--config", path, "--check-config"}, &stdout, &stderr); code != 0 || stdout.String() != "EDGE_CONFIG_OK\n" || stderr.Len() != 0 {
		t.Fatalf("code=%d stdout=%q stderr=%q", code, stdout.String(), stderr.String())
	}
	probe, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal("check-config replaced the occupied listener:", err)
	}
	_ = probe.Close()
	var bad bytes.Buffer
	secret := "private-argument-must-not-leak"
	if code := run([]string{"--config", path, "--" + secret}, &bytes.Buffer{}, &bad); code == 0 || strings.Contains(bad.String(), secret) || strings.Contains(bad.String(), path) {
		t.Fatalf("code=%d stderr=%q", code, bad.String())
	}
}

func TestRunServesExplicitListenerAndCancels(t *testing.T) {
	original := newRouter
	t.Cleanup(func() { newRouter = original })
	called := make(chan net.Listener, 1)
	newRouter = func(cfg edge.Config) (routerRunner, error) {
		if _, err := edge.New(cfg); err != nil {
			return nil, err
		}
		return routerFunc(func(ctx context.Context, listener net.Listener) error {
			called <- listener
			<-ctx.Done()
			return ctx.Err()
		}), nil
	}
	originalNotify := notifyContext
	t.Cleanup(func() { notifyContext = originalNotify })
	var cancel context.CancelFunc
	notifyContext = func(parent context.Context, _ ...os.Signal) (context.Context, context.CancelFunc) {
		var child context.Context
		child, cancel = context.WithCancel(parent)
		return child, cancel
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	listener.Close()
	path := writeConfig(t, `{"listen_address":"`+address+`","worker_server_name":"localhost","grpc_upstream":"127.0.0.1:18443","artifact_upstream":"127.0.0.1:18444","hello_timeout_seconds":1,"dial_timeout_seconds":1,"max_connections":1}`)
	done := make(chan int, 1)
	go func() { done <- run([]string{"--config", path}, &bytes.Buffer{}, &bytes.Buffer{}) }()
	select {
	case got := <-called:
		if got == nil || got.Addr().String() != address {
			t.Fatalf("listener=%v", got)
		}
		cancel()
		_ = got.Close()
	case <-time.After(3 * time.Second):
		t.Fatal("router was not started")
	}
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("exit=%d", code)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("router cancellation did not finish")
	}
}

func TestRunSanitizesUnexpectedRouterError(t *testing.T) {
	original := newRouter
	t.Cleanup(func() { newRouter = original })
	newRouter = func(cfg edge.Config) (routerRunner, error) {
		if _, err := edge.New(cfg); err != nil {
			return nil, err
		}
		return routerFunc(func(context.Context, net.Listener) error {
			return errors.New("dial tcp 10.1.2.3:1234: secret")
		}), nil
	}
	reserved, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := reserved.Addr().String()
	reserved.Close()
	path := writeConfig(t, edgeConfig(address))
	var stderr bytes.Buffer
	if code := run([]string{"--config", path}, &bytes.Buffer{}, &stderr); code != 1 || !strings.Contains(stderr.String(), "EDGE_INTERNAL_ERROR") || strings.Contains(stderr.String(), "10.1.2.3") {
		t.Fatalf("code=%d stderr=%q", code, stderr.String())
	}
}

func edgeConfig(listen string) string {
	return `{"listen_address":"` + listen + `","worker_server_name":"localhost","grpc_upstream":"127.0.0.1:18443","artifact_upstream":"127.0.0.1:18444","hello_timeout_seconds":1,"dial_timeout_seconds":1,"max_connections":1}`
}

type routerFunc func(context.Context, net.Listener) error

func (f routerFunc) Serve(ctx context.Context, listener net.Listener) error { return f(ctx, listener) }
