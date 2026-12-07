package edge

import (
	"bytes"
	"context"
	"crypto/tls"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

func TestRouterKeepsActiveUnidirectionalStreamAlivePastIdleTimeout(t *testing.T) {
	prev := streamIdleTimeout
	streamIdleTimeout = 120 * time.Millisecond
	t.Cleanup(func() { streamIdleTimeout = prev })

	mat := edgeMaterialFixture(t)

	// Start a TLS upstream that streams 8 chunks spaced 50ms apart (400ms total > 3x idleTimeout)
	// while the client sends ZERO bytes after the initial 1-byte trigger.
	upLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer upLn.Close()
	upTLS := tls.NewListener(upLn, &tls.Config{
		Certificates: []tls.Certificate{mat.server},
		MinVersion:   tls.VersionTLS13,
	})
	upDone := make(chan error, 1)
	go func() {
		conn, err := upTLS.Accept()
		if err != nil {
			upDone <- err
			return
		}
		defer conn.Close()
		buf := make([]byte, 4)
		if _, err := io.ReadFull(conn, buf); err != nil {
			upDone <- err
			return
		}
		for i := 0; i < 8; i++ {
			time.Sleep(50 * time.Millisecond)
			if _, err := conn.Write([]byte("chunk\n")); err != nil {
				upDone <- err
				return
			}
		}
		upDone <- nil
	}()

	routerLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	router, err := New(Config{
		ListenAddress:    routerLn.Addr().String(),
		WorkerServerName: "localhost",
		GRPCUpstream:     "127.0.0.1:19443",
		ArtifactUpstream: upLn.Addr().String(),
		HelloTimeout:     2 * time.Second,
		DialTimeout:      2 * time.Second,
		MaxConnections:   4,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	routerDone := make(chan error, 1)
	go func() { routerDone <- router.Serve(ctx, routerLn) }()
	t.Cleanup(func() {
		cancel()
		<-routerDone
	})

	client, err := tls.Dial("tcp", routerLn.Addr().String(), &tls.Config{
		ServerName: "localhost",
		RootCAs:    mat.ca,
		MinVersion: tls.VersionTLS13,
		NextProtos: []string{"http/1.1"},
	})
	if err != nil {
		t.Fatalf("tls dial: %v", err)
	}
	defer client.Close()
	if _, err := client.Write([]byte("INIT")); err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(client)
	if err != nil {
		t.Fatalf("unidirectional stream aborted early: %v (got %d bytes)", err, len(body))
	}
	want := bytes.Repeat([]byte("chunk\n"), 8)
	if !bytes.Equal(body, want) {
		t.Fatalf("body=%q want=%q", body, want)
	}
	if err := <-upDone; err != nil {
		t.Fatalf("upstream error: %v", err)
	}
}

func TestActivityConnStillTimesOutWhenBothDirectionsIdle(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	var last atomic.Int64
	last.Store(time.Now().UnixNano())
	ac := activityConn{Conn: c1, lastActivity: &last, timeout: 80 * time.Millisecond}

	start := time.Now()
	_, err := ac.Read(make([]byte, 16))
	if err == nil {
		t.Fatal("expected idle Read to time out")
	}
	var netErr net.Error
	if !asNetError(err, &netErr) || !netErr.Timeout() {
		t.Fatalf("expected timeout net.Error, got %v", err)
	}
	if elapsed := time.Since(start); elapsed < 60*time.Millisecond || elapsed > time.Second {
		t.Fatalf("unexpected idle timeout elapsed=%v", elapsed)
	}
}

func asNetError(err error, target *net.Error) bool {
	if ne, ok := err.(net.Error); ok {
		*target = ne
		return true
	}
	return false
}
