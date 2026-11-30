package edge

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/url"
	"sync/atomic"
	"testing"
	"time"
)

type edgeBackend struct {
	listener net.Listener
	address  string
	hits     atomic.Int32
	stop     context.CancelFunc
	done     chan struct{}
}

type edgeMaterial struct {
	ca      *x509.CertPool
	caCert  *x509.Certificate
	caKey   *ecdsa.PrivateKey
	client  tls.Certificate
	server  tls.Certificate
	certDER []byte
}

func edgeKey(t *testing.T) *ecdsa.PrivateKey {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func edgePEM(kind string, der []byte) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der})
}

func edgePair(t *testing.T, certDER, keyDER []byte) tls.Certificate {
	t.Helper()
	pair, err := tls.X509KeyPair(edgePEM("CERTIFICATE", certDER), edgePEM("EC PRIVATE KEY", keyDER))
	if err != nil {
		t.Fatal(err)
	}
	return pair
}

func edgeMaterialFixture(t *testing.T) edgeMaterial {
	t.Helper()
	caKey, serverKey, clientKey := edgeKey(t), edgeKey(t), edgeKey(t)
	now := time.Now().Add(-time.Minute)
	serial := func() *big.Int {
		n, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 64))
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	caTemplate := &x509.Certificate{SerialNumber: serial(), Subject: pkix.Name{CommonName: "edge-test-ca"},
		NotBefore: now, NotAfter: now.Add(time.Hour), IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageCRLSign}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	ca, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	serverTemplate := &x509.Certificate{SerialNumber: serial(), Subject: pkix.Name{CommonName: "localhost"},
		NotBefore: now, NotAfter: now.Add(time.Hour), DNSNames: []string{"localhost"},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, KeyUsage: x509.KeyUsageDigitalSignature}
	serverDER, err := x509.CreateCertificate(rand.Reader, serverTemplate, ca, &serverKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	workerURI, err := url.Parse("spiffe://test.invalid/workers/edge-worker")
	if err != nil {
		t.Fatal(err)
	}
	clientTemplate := &x509.Certificate{SerialNumber: serial(), Subject: pkix.Name{CommonName: "edge-worker"},
		NotBefore: now, NotAfter: now.Add(time.Hour), URIs: []*url.URL{workerURI},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, KeyUsage: x509.KeyUsageDigitalSignature}
	clientDER, err := x509.CreateCertificate(rand.Reader, clientTemplate, ca, &clientKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caKeyDER, err := x509.MarshalECPrivateKey(caKey)
	if err != nil {
		t.Fatal(err)
	}
	_ = caKeyDER
	serverKeyDER, err := x509.MarshalECPrivateKey(serverKey)
	if err != nil {
		t.Fatal(err)
	}
	clientKeyDER, err := x509.MarshalECPrivateKey(clientKey)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(ca)
	return edgeMaterial{ca: roots, caCert: ca, caKey: caKey, client: edgePair(t, clientDER, clientKeyDER),
		server: edgePair(t, serverDER, serverKeyDER), certDER: clientDER}
}

func startTLSEcho(t *testing.T, material edgeMaterial, proto string) *edgeBackend {
	t.Helper()
	listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{MinVersion: tls.VersionTLS12,
		Certificates: []tls.Certificate{material.server}, ClientAuth: tls.RequireAndVerifyClientCert,
		ClientCAs: material.ca, NextProtos: []string{proto}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	backend := &edgeBackend{listener: listener, address: listener.Addr().String(), stop: cancel, done: make(chan struct{})}
	go func() {
		defer close(backend.done)
		for {
			connection, err := listener.Accept()
			if err != nil {
				return
			}
			go func(connection net.Conn) {
				defer connection.Close()
				tlsConnection, ok := connection.(*tls.Conn)
				if !ok || tlsConnection.HandshakeContext(ctx) != nil || tlsConnection.ConnectionState().NegotiatedProtocol != proto {
					return
				}
				peer := tlsConnection.ConnectionState().PeerCertificates
				if len(peer) != 1 || len(peer[0].Raw) != len(material.certDER) {
					return
				}
				for i := range peer[0].Raw {
					if peer[0].Raw[i] != material.certDER[i] {
						return
					}
				}
				backend.hits.Add(1)
				buffer := make([]byte, 4096)
				for {
					n, err := connection.Read(buffer)
					if n > 0 {
						if _, writeErr := connection.Write(buffer[:n]); writeErr != nil {
							return
						}
					}
					if err != nil {
						return
					}
				}
			}(connection)
		}
	}()
	t.Cleanup(func() { cancel(); _ = listener.Close(); <-backend.done })
	return backend
}

func edgeRouterFixture(t *testing.T, material edgeMaterial, grpc, artifact string, maxConnections int) (string, context.CancelFunc) {
	t.Helper()
	front, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	router, err := New(Config{ListenAddress: "127.0.0.1:8443", WorkerServerName: "localhost",
		GRPCUpstream: grpc, ArtifactUpstream: artifact, HelloTimeout: time.Second,
		DialTimeout: time.Second, MaxConnections: maxConnections})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- router.Serve(ctx, front) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("router cleanup exceeded bound")
		}
	})
	return front.Addr().String(), cancel
}

func edgeClient(material edgeMaterial, version uint16, protos []string) *tls.Config {
	return &tls.Config{MinVersion: version, MaxVersion: version, RootCAs: material.ca,
		Certificates: []tls.Certificate{material.client}, ServerName: "localhost", NextProtos: protos}
}

func dialAndRoundTrip(t *testing.T, address string, config *tls.Config, payload string) (string, error) {
	t.Helper()
	connection, err := tls.Dial("tcp", address, config)
	if err != nil {
		return "", err
	}
	defer connection.Close()
	_ = connection.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err = io.WriteString(connection, payload); err != nil {
		return "", err
	}
	buffer := make([]byte, len(payload))
	if _, err = io.ReadFull(connection, buffer); err != nil {
		return "", err
	}
	return string(buffer), nil
}

func TestRouterPassesOriginalTLSAndRoutesUniqueALPN(t *testing.T) {
	material := edgeMaterialFixture(t)
	grpc := startTLSEcho(t, material, "h2")
	artifact := startTLSEcho(t, material, "http/1.1")
	front, _ := edgeRouterFixture(t, material, grpc.address, artifact.address, 4)
	for _, test := range []struct {
		name, proto, payload string
		version              uint16
		backend              *edgeBackend
	}{
		{"tls13-h2", "h2", "grpc-bytes", tls.VersionTLS13, grpc},
		{"tls12-http1", "http/1.1", "artifact-bytes", tls.VersionTLS12, artifact},
	} {
		t.Run(test.name, func(t *testing.T) {
			before := test.backend.hits.Load()
			got, err := dialAndRoundTrip(t, front, edgeClient(material, test.version, []string{test.proto}), test.payload)
			if err != nil || got != test.payload || test.backend.hits.Load() != before+1 {
				t.Fatalf("roundtrip=%q err=%v hits=%d", got, err, test.backend.hits.Load())
			}
		})
	}
	if grpc.hits.Load() != 1 || artifact.hits.Load() != 1 {
		t.Fatalf("cross routing grpc=%d artifact=%d", grpc.hits.Load(), artifact.hits.Load())
	}
}

func TestRouterRejectsBadHelloWithoutDialingUpstream(t *testing.T) {
	material := edgeMaterialFixture(t)
	grpc := startTLSEcho(t, material, "h2")
	artifact := startTLSEcho(t, material, "http/1.1")
	front, _ := edgeRouterFixture(t, material, grpc.address, artifact.address, 4)
	reject := func(config *tls.Config) {
		t.Helper()
		connection, err := tls.Dial("tcp", front, config)
		if err == nil {
			_ = connection.Close()
			t.Fatal("bad hello completed TLS")
		}
	}
	badName := edgeClient(material, tls.VersionTLS12, []string{"h2"})
	badName.ServerName = "other.invalid"
	reject(badName)
	reject(edgeClient(material, tls.VersionTLS12, nil))
	reject(edgeClient(material, tls.VersionTLS12, []string{"h2", "http/1.1"}))
	reject(edgeClient(material, tls.VersionTLS12, []string{"spdy/3"}))
	plain, err := net.Dial("tcp", front)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = plain.Write([]byte("GET / HTTP/1.1\r\nHost: localhost\r\n\r\n"))
	_ = plain.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	buffer := make([]byte, 16)
	if _, err = plain.Read(buffer); !errors.Is(err, io.EOF) && err == nil {
		t.Fatal("plaintext was accepted")
	}
	_ = plain.Close()
	if grpc.hits.Load() != 0 || artifact.hits.Load() != 0 {
		t.Fatalf("rejected hello touched backend grpc=%d artifact=%d", grpc.hits.Load(), artifact.hits.Load())
	}
}

func TestRouterBoundsSlowHelloCancellationAndConnectionQuota(t *testing.T) {
	material := edgeMaterialFixture(t)
	grpc := startTLSEcho(t, material, "h2")
	artifact := startTLSEcho(t, material, "http/1.1")
	front, cancel := edgeRouterFixture(t, material, grpc.address, artifact.address, 1)
	slow, err := net.Dial("tcp", front)
	if err != nil {
		t.Fatal(err)
	}
	defer slow.Close()
	time.Sleep(1100 * time.Millisecond)
	_, _ = slow.Write([]byte{0x16, 0x03, 0x01, 0x00, 0x01, 0x01})
	_ = slow.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	if _, err = slow.Read(make([]byte, 8)); err == nil {
		t.Fatal("slow hello stayed open")
	}

	first, err := tls.Dial("tcp", front, edgeClient(material, tls.VersionTLS13, []string{"h2"}))
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	// A TLS 1.3 client's Handshake may return before the server goroutine
	// consumes the client's final handshake flight. Cancelling the router at
	// that instant can correctly close the connection before hits increments.
	// Confirm the backend actually received application bytes before testing
	// quota/cancellation; do not rely on scheduler timing after tls.Dial.
	if err := first.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := first.Write([]byte("ready")); err != nil {
		t.Fatal(err)
	}
	ready := make([]byte, 5)
	if _, err := io.ReadFull(first, ready); err != nil || string(ready) != "ready" {
		t.Fatalf("backend handshake/application readiness: %q %v", ready, err)
	}
	second, err := net.DialTimeout("tcp", front, 300*time.Millisecond)
	if err == nil {
		defer second.Close()
		_ = second.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
		if _, err = second.Read(make([]byte, 8)); err == nil {
			t.Fatal("connection above quota remained usable")
		}
	}
	cancel()
	deadline := time.Now().Add(2 * time.Second)
	for grpc.hits.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if grpc.hits.Load() != 1 || artifact.hits.Load() != 0 {
		t.Fatalf("quota/cancel routing grpc=%d artifact=%d", grpc.hits.Load(), artifact.hits.Load())
	}
}

func TestRouterHelloCaptureStopsAtThirtyTwoKiB(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	capture := &helloCapture{Conn: server}
	payload := bytes.Repeat([]byte{0x16}, (32<<10)+64)
	go func() { _, _ = client.Write(payload) }()
	buffer := make([]byte, 1024)
	for len(capture.prefix) < 32<<10 {
		if _, err := capture.Read(buffer); err != nil {
			t.Fatalf("budget read failed before limit: %v", err)
		}
	}
	if len(capture.prefix) != 32<<10 {
		t.Fatalf("capture length=%d want=%d", len(capture.prefix), 32<<10)
	}
	if _, err := capture.Read(buffer); err == nil || err.Error() != "EDGE_CLIENT_HELLO_TOO_LARGE" {
		t.Fatalf("read beyond budget err=%v", err)
	}
	if len(capture.prefix) != 32<<10 {
		t.Fatalf("capture grew beyond budget: %d", len(capture.prefix))
	}
}

func writeFragments(connection net.Conn, record []byte) error {
	tcp, ok := connection.(*net.TCPConn)
	if !ok {
		return errors.New("fragment writer requires TCP")
	}
	if err := tcp.SetNoDelay(true); err != nil {
		return err
	}
	count := 0
	for len(record) > 0 {
		n := 23
		if n > len(record) {
			n = len(record)
		}
		if _, err := connection.Write(record[:n]); err != nil {
			return err
		}
		record = record[n:]
		count++
		time.Sleep(20 * time.Millisecond)
	}
	if count < 3 {
		return errors.New("handshake was not fragmented")
	}
	return nil
}

func TestRouterAcceptsClientHelloFragmentedAcrossRecords(t *testing.T) {
	material := edgeMaterialFixture(t)
	var hits atomic.Int32
	backend, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer backend.Close()
	record := capturedClientHello(t, edgeClient(material, tls.VersionTLS12, []string{"http/1.1"}))
	go func() {
		connection, err := backend.Accept()
		if err != nil {
			return
		}
		defer connection.Close()
		got := make([]byte, 0, len(record))
		buffer := make([]byte, 128)
		_ = connection.SetReadDeadline(time.Now().Add(2 * time.Second))
		for len(got) < len(record) {
			n, err := connection.Read(buffer)
			got = append(got, buffer[:n]...)
			if err != nil {
				return
			}
		}
		for i := range record {
			if got[i] != record[i] {
				return
			}
		}
		hits.Add(1)
	}()
	front, _ := edgeRouterFixture(t, material, "127.0.0.1:18443", backend.Addr().String(), 2)
	probeClient, probeServer := net.Pipe()
	probeRouter := &Router{config: Config{WorkerServerName: "localhost", ArtifactUpstream: backend.Addr().String(), HelloTimeout: time.Second}}
	probeErr := make(chan error, 1)
	go func() {
		_, _, err := probeRouter.selectBackend(context.Background(), probeServer)
		probeErr <- err
	}()
	go func() { _, _ = probeClient.Write(record) }()
	select {
	case err := <-probeErr:
		if err != nil {
			t.Fatalf("captured prefix rejected before fragmentation: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("captured prefix selection timed out")
	}
	_ = probeClient.Close()
	_ = probeServer.Close()
	connection, err := net.Dial("tcp", front)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	if err = writeFragments(connection, record); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for hits.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if hits.Load() != 1 {
		t.Fatalf("fragmented hello was not routed, hits=%d", hits.Load())
	}
}

func capturedClientHello(t *testing.T, config *tls.Config) []byte {
	t.Helper()
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	errCh := make(chan error, 1)
	go func() { errCh <- tls.Client(client, config).Handshake() }()
	var prefix []byte
	buffer := make([]byte, 4096)
	_ = server.SetReadDeadline(time.Now().Add(2 * time.Second))
	for len(prefix) < 5 || len(prefix) < 5+(int(prefix[3])<<8|int(prefix[4])) {
		n, err := server.Read(buffer)
		prefix = append(prefix, buffer[:n]...)
		if err != nil {
			t.Fatalf("capture handshake prefix=%d err=%v", len(prefix), err)
		}
	}
	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("handshake unexpectedly completed without a server")
		}
	default:
	}
	return append([]byte(nil), prefix...)
}

func TestRouterCancellationStopsEstablishedRelayWithinBound(t *testing.T) {
	material := edgeMaterialFixture(t)
	grpc := startTLSEcho(t, material, "h2")
	front, cancel := edgeRouterFixture(t, material, grpc.address, "127.0.0.1:18444", 2)
	connection, err := tls.Dial("tcp", front, edgeClient(material, tls.VersionTLS13, []string{"h2"}))
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	if _, err = io.WriteString(connection, "live-relay"); err != nil {
		t.Fatal(err)
	}
	buffer := make([]byte, len("live-relay"))
	if _, err = io.ReadFull(connection, buffer); err != nil || string(buffer) != "live-relay" {
		t.Fatalf("relay before cancel=%q err=%v", buffer, err)
	}
	start := time.Now()
	cancel()
	_ = connection.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, err = connection.Read(make([]byte, 16))
	if err == nil || time.Since(start) > 2*time.Second {
		t.Fatalf("established relay cancellation err=%v elapsed=%s", err, time.Since(start))
	}
}
