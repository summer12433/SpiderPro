// Package edge routes TLS bytes without terminating TLS or asserting identity.
// Routing hints (SNI/ALPN) are untrusted; the selected backend must complete
// the original TLS handshake and authenticate the actual client certificate.
package edge

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

const maxHelloBytes = 32 << 10
const idleTimeout = 120 * time.Second

// streamIdleTimeout is a package var so unit tests can verify bidirectional
// activity extension and idle eviction without waiting 120 seconds.
var streamIdleTimeout = idleTimeout

var errHelloSelected = errors.New("EDGE_CLIENT_HELLO_SELECTED")

type Router struct {
	config  Config
	running atomic.Bool
}

func New(config Config) (*Router, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}
	return &Router{config: config}, nil
}

// Serve owns listener until cancellation/accept failure. Connections, reads,
// dials and copy goroutines are bounded and joined before returning.
func (r *Router) Serve(ctx context.Context, listener net.Listener) error {
	if ctx == nil || listener == nil || r == nil {
		return errors.New("EDGE_CONTEXT_LISTENER_REQUIRED")
	}
	if !r.running.CompareAndSwap(false, true) {
		return errors.New("EDGE_ALREADY_RUNNING")
	}
	defer r.running.Store(false)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer listener.Close()
	closed := make(chan struct{})
	defer close(closed)
	go func() {
		select {
		case <-ctx.Done():
			_ = listener.Close()
		case <-closed:
		}
	}()
	var workers sync.WaitGroup
	defer workers.Wait()
	// Defer cancellation before Wait so an accept error also releases proxies.
	defer cancel()
	slots := make(chan struct{}, r.config.MaxConnections)
	for {
		connection, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return errors.New("EDGE_ACCEPT_FAILED")
		}
		select {
		case slots <- struct{}{}:
			workers.Add(1)
			go func() { defer workers.Done(); defer func() { <-slots }(); r.route(ctx, connection) }()
		default:
			_ = connection.Close()
		}
	}
}

// helloCapture lets Go's maintained TLS parser decode a ClientHello. All
// parser writes (including the deliberate abort alert) are discarded, never
// sent to the peer. Every byte read is retained for exact backend replay.
type helloCapture struct {
	net.Conn
	prefix []byte
}

func (c *helloCapture) Read(p []byte) (int, error) {
	remaining := maxHelloBytes - len(c.prefix)
	if remaining <= 0 {
		return 0, errors.New("EDGE_CLIENT_HELLO_TOO_LARGE")
	}
	if len(p) > remaining {
		p = p[:remaining]
	}
	n, err := c.Conn.Read(p)
	c.prefix = append(c.prefix, p[:n]...)
	return n, err
}
func (c *helloCapture) Write(p []byte) (int, error) { return len(p), nil }

func (r *Router) selectBackend(ctx context.Context, connection net.Conn) (string, []byte, error) {
	capture := &helloCapture{Conn: connection}
	helloCtx, cancel := context.WithTimeout(ctx, r.config.HelloTimeout)
	defer cancel()
	_ = connection.SetDeadline(time.Now().Add(r.config.HelloTimeout))
	target := ""
	parser := tls.Server(capture, &tls.Config{MinVersion: tls.VersionTLS12,
		GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			if r.config.ManagementServerName != "" && hello.ServerName == r.config.ManagementServerName {
				// Browser offers may include h2 + http/1.1; the dedicated
				// management TLS backend negotiates only http/1.1. A h2-only
				// client is rejected rather than routed to a gRPC service.
				seen := map[string]bool{}
				for _, protocol := range hello.SupportedProtos {
					if seen[protocol] || (protocol != "h2" && protocol != "http/1.1") {
						return nil, errors.New("EDGE_CLIENT_HELLO_REJECTED")
					}
					seen[protocol] = true
				}
				if !seen["http/1.1"] || len(seen) > 2 {
					return nil, errors.New("EDGE_CLIENT_HELLO_REJECTED")
				}
				target = r.config.ManagementUpstream
				return nil, errHelloSelected
			}
			if hello.ServerName != r.config.WorkerServerName || len(hello.SupportedProtos) != 1 {
				return nil, errors.New("EDGE_CLIENT_HELLO_REJECTED")
			}
			switch hello.SupportedProtos[0] {
			case "h2":
				target = r.config.GRPCUpstream
			case "http/1.1":
				target = r.config.ArtifactUpstream
			default:
				return nil, errors.New("EDGE_CLIENT_HELLO_REJECTED")
			}
			return nil, errHelloSelected
		}})
	err := parser.HandshakeContext(helloCtx)
	if !errors.Is(err, errHelloSelected) || target == "" || ctx.Err() != nil {
		return "", nil, errors.New("EDGE_CLIENT_HELLO_REJECTED")
	}
	_ = connection.SetDeadline(time.Time{})
	return target, capture.prefix, nil
}

func (r *Router) route(ctx context.Context, client net.Conn) {
	defer client.Close()
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		select {
		case <-ctx.Done():
			_ = client.Close()
		case <-stop:
		}
	}()
	target, prefix, err := r.selectBackend(ctx, client)
	if err != nil {
		return
	}
	dialer := net.Dialer{Timeout: r.config.DialTimeout}
	upstream, err := dialer.DialContext(ctx, "tcp", target)
	if err != nil {
		return
	}
	defer upstream.Close()
	go func() {
		select {
		case <-ctx.Done():
			_ = upstream.Close()
		case <-stop:
		}
	}()
	_ = upstream.SetWriteDeadline(time.Now().Add(r.config.DialTimeout))
	if _, err := io.Copy(upstream, &prefixReader{bytes: prefix}); err != nil {
		return
	}
	_ = upstream.SetWriteDeadline(time.Time{})
	var lastActivity atomic.Int64
	lastActivity.Store(time.Now().UnixNano())
	timeout := streamIdleTimeout
	results := make(chan error, 2)
	copyStream := func(dst, src net.Conn) {
		_, err := io.CopyBuffer(
			activityConn{Conn: dst, lastActivity: &lastActivity, timeout: timeout},
			activityConn{Conn: src, lastActivity: &lastActivity, timeout: timeout},
			make([]byte, 32<<10),
		)
		if tcp, ok := dst.(*net.TCPConn); ok {
			_ = tcp.CloseWrite()
		}
		results <- err
	}
	go copyStream(upstream, client)
	go copyStream(client, upstream)
	if err := <-results; err != nil {
		_ = client.Close()
		_ = upstream.Close()
	}
	<-results
}

type prefixReader struct{ bytes []byte }

func (r *prefixReader) Read(p []byte) (int, error) {
	if len(r.bytes) == 0 {
		return 0, io.EOF
	}
	n := copy(p, r.bytes)
	r.bytes = r.bytes[n:]
	return n, nil
}

// Bound idle reads and blocked writes without imposing a total lifetime on
// long-lived active gRPC or unidirectional SSE/upload/download streams. No
// application/TLS record bytes are logged.
type activityConn struct {
	net.Conn
	lastActivity *atomic.Int64
	timeout      time.Duration
}

func (c activityConn) Read(p []byte) (int, error) {
	for {
		last := time.Unix(0, c.lastActivity.Load())
		remaining := c.timeout - time.Since(last)
		if remaining <= 0 {
			remaining = c.timeout
		}
		_ = c.SetReadDeadline(time.Now().Add(remaining))
		n, err := c.Conn.Read(p)
		if n > 0 {
			c.lastActivity.Store(time.Now().UnixNano())
		}
		if err != nil {
			var netErr net.Error
			if errors.As(err, &netErr) && netErr.Timeout() {
				if n > 0 {
					return n, nil
				}
				if time.Since(time.Unix(0, c.lastActivity.Load())) < c.timeout {
					continue
				}
			}
		}
		return n, err
	}
}
func (c activityConn) Write(p []byte) (int, error) {
	_ = c.SetWriteDeadline(time.Now().Add(c.timeout))
	n, err := c.Conn.Write(p)
	if n > 0 {
		c.lastActivity.Store(time.Now().UnixNano())
	}
	return n, err
}
