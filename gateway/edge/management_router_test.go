package edge

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"io"
	"math/big"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func managementConfig(grpc, artifact, management string) Config {
	return Config{ListenAddress: "127.0.0.1:8443", WorkerServerName: "worker.example.invalid",
		ManagementServerName: "localhost", GRPCUpstream: grpc, ArtifactUpstream: artifact,
		ManagementUpstream: management, HelloTimeout: time.Second, DialTimeout: time.Second, MaxConnections: 4}
}

func startManagementBackend(t *testing.T, material edgeMaterial) (string, *atomic.Int32) {
	t.Helper()
	hits := &atomic.Int32{}
	listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{MinVersion: tls.VersionTLS12,
		Certificates: []tls.Certificate{material.server}, ClientAuth: tls.NoClientCert, NextProtos: []string{"http/1.1"}})
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for {
			connection, err := listener.Accept()
			if err != nil {
				return
			}
			go func(connection net.Conn) {
				defer connection.Close()
				if tlsConnection, ok := connection.(*tls.Conn); !ok || tlsConnection.Handshake() != nil || len(tlsConnection.ConnectionState().PeerCertificates) != 0 {
					return
				}
				request, err := http.ReadRequest(bufio.NewReader(connection))
				if err != nil {
					return
				}
				hits.Add(1)
				status := http.StatusUnauthorized
				if request.Host == "localhost" && request.Header.Get("Authorization") == "Bearer management-token" {
					status = http.StatusNoContent
				}
				response := &http.Response{StatusCode: status, ProtoMajor: 1, ProtoMinor: 1, ContentLength: 0, Body: io.NopCloser(strings.NewReader("")), Header: http.Header{}}
				_ = response.Write(connection)
			}(connection)
		}
	}()
	t.Cleanup(func() { _ = listener.Close() })
	return listener.Addr().String(), hits
}

func startManagementFront(t *testing.T, config Config) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	router, err := New(config)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- router.Serve(ctx, listener) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("management router cleanup exceeded bound")
		}
	})
	return listener.Addr().String()
}

func managementRequest(t *testing.T, front string, config *tls.Config, token string) int {
	t.Helper()
	connection, err := tls.Dial("tcp", front, config)
	if err != nil {
		return 0
	}
	defer connection.Close()
	request, _ := http.NewRequest(http.MethodGet, "https://localhost/api/v1/me", nil)
	request.Host = "localhost"
	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	if err = request.Write(connection); err != nil {
		t.Fatal(err)
	}
	response, err := http.ReadResponse(bufio.NewReader(connection), request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	return response.StatusCode
}

func TestManagementSNIRoutesWithoutClientCertificate(t *testing.T) {
	material := edgeMaterialFixture(t)
	workerMaterial := material
	workerMaterial.server = edgeServerCertificate(t, material, "worker.example.invalid")
	worker := startTLSEcho(t, workerMaterial, "h2")
	management, hits := startManagementBackend(t, material)
	front := startManagementFront(t, managementConfig(worker.address, "127.0.0.1:18445", management))
	for _, protos := range [][]string{{"http/1.1"}, {"h2", "http/1.1"}, {"http/1.1", "h2"}} {
		config := &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: material.ca, ServerName: "localhost", NextProtos: protos}
		if got := managementRequest(t, front, config, ""); got != http.StatusUnauthorized || hits.Load() == 0 {
			t.Fatalf("protos=%v status=%d hits=%d", protos, got, hits.Load())
		}
	}
	authorized := &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: material.ca, ServerName: "localhost", NextProtos: []string{"http/1.1"}}
	if got := managementRequest(t, front, authorized, "management-token"); got != http.StatusNoContent {
		t.Fatalf("authorized management status=%d", got)
	}
	withWorkerCertificate := authorized.Clone()
	withWorkerCertificate.Certificates = []tls.Certificate{material.client}
	if got := managementRequest(t, front, withWorkerCertificate, ""); got != http.StatusUnauthorized {
		t.Fatalf("worker certificate bypassed management auth: %d", got)
	}
	workerOnly := edgeClient(material, tls.VersionTLS12, []string{"h2"})
	workerOnly.ServerName = "worker.example.invalid"
	workerOnly.RootCAs = material.ca
	if _, err := dialAndRoundTrip(t, front, workerOnly, "worker-bytes"); err != nil || worker.hits.Load() != 1 {
		t.Fatalf("worker route err=%v hits=%d", err, worker.hits.Load())
	}
}

func edgeServerCertificate(t *testing.T, material edgeMaterial, name string) tls.Certificate {
	t.Helper()
	key := edgeKey(t)
	now := time.Now().Add(-time.Minute)
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 64))
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: serial, Subject: pkix.Name{CommonName: name},
		NotBefore: now, NotAfter: now.Add(time.Hour), DNSNames: []string{name},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, KeyUsage: x509.KeyUsageDigitalSignature}
	der, err := x509.CreateCertificate(rand.Reader, template, material.caCert, &key.PublicKey, material.caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return edgePair(t, der, keyDER)
}

func TestManagementSNIRejectsWorkerOnlyALPNAndCrossNames(t *testing.T) {
	material := edgeMaterialFixture(t)
	worker := startTLSEcho(t, material, "h2")
	management, hits := startManagementBackend(t, material)
	front := startManagementFront(t, managementConfig(worker.address, "127.0.0.1:18446", management))
	rejected := &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: material.ca, ServerName: "localhost", NextProtos: []string{"h2"}}
	if _, err := tls.Dial("tcp", front, rejected); err == nil {
		t.Fatal("management accepted h2-only ALPN")
	}
	cross := edgeClient(material, tls.VersionTLS12, []string{"http/1.1"})
	cross.ServerName = "localhost"
	if _, err := tls.Dial("tcp", front, cross); err == nil && worker.hits.Load() != 0 {
		t.Fatal("management SNI reached worker upstream")
	}
	if worker.hits.Load() != 0 || hits.Load() != 0 {
		t.Fatalf("rejected management hello touched upstream worker=%d management=%d", worker.hits.Load(), hits.Load())
	}
}
