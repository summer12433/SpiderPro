package agent

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	gatewayv1 "crawler-platform/contracts/gen/gateway/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

type tlsGateway struct {
	gatewayv1.UnimplementedAgentGatewayServer
}

func (tlsGateway) Connect(stream gatewayv1.AgentGateway_ConnectServer) error {
	frame, err := stream.Recv()
	if err != nil {
		return err
	}
	if frame.GetHello() == nil || frame.GetHello().WorkerId != "worker-01" {
		return nil
	}
	return stream.Send(&gatewayv1.MasterFrame{Body: &gatewayv1.MasterFrame_Hello{Hello: &gatewayv1.MasterHello{
		ProtocolVersion: gatewayProtocolVersion, WorkerId: "worker-01", ConnectionId: "55555555-5555-4555-8555-555555555555",
	}}})
}

func TestGRPCTransportDialsOutboundWithMutualTLS(t *testing.T) {
	caCert, caKey := makeCertificate(t, nil, nil, true, nil)
	caParsed, err := x509.ParseCertificate(caCert.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	serverCert, _ := makeCertificate(t, caParsed, caKey, false, []string{"gateway.test"})
	clientCert, _ := makeCertificate(t, caParsed, caKey, false, nil)
	caPool := x509.NewCertPool()
	caPool.AddCert(caParsed)
	serverTLS := &tls.Config{Certificates: []tls.Certificate{serverCert}, ClientCAs: caPool, ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS12}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	grpcServer := grpc.NewServer(grpc.Creds(credentials.NewTLS(serverTLS)))
	gatewayv1.RegisterAgentGatewayServer(grpcServer, tlsGateway{})
	go func() { _ = grpcServer.Serve(listener) }()
	t.Cleanup(func() { grpcServer.Stop(); _ = listener.Close() })

	dir := t.TempDir()
	caPath := writePEM(t, dir, "ca.pem", pemTypeCertificate, caCert.Certificate[0])
	clientCertPath := writePEM(t, dir, "client.pem", pemTypeCertificate, clientCert.Certificate[0])
	clientKeyPath := writePEM(t, dir, "client-key.pem", pemTypeECPrivateKey, marshalECKey(t, clientCert.PrivateKey.(*ecdsa.PrivateKey)))
	cfg := Config{WorkerID: "worker-01", GatewayAddress: listener.Addr().String(), ServerName: "gateway.test", CATLSCertFile: caPath, ClientCertFile: clientCertPath, ClientKeyFile: clientKeyPath, DialTimeout: 3 * time.Second}
	transport, err := NewGRPCTransport(cfg)
	if err != nil {
		t.Fatal(err)
	}
	session, err := transport.Dial(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	if err := session.Send(&gatewayv1.WorkerFrame{Body: &gatewayv1.WorkerFrame_Hello{Hello: &gatewayv1.WorkerHello{ProtocolVersion: gatewayProtocolVersion, WorkerId: "worker-01"}}}); err != nil {
		t.Fatal(err)
	}
	frame, err := session.Recv()
	if err != nil || frame.GetHello() == nil {
		t.Fatalf("master hello err=%v frame=%v", err, frame)
	}
}

const (
	pemTypeCertificate  = "CERTIFICATE"
	pemTypeECPrivateKey = "EC PRIVATE KEY"
)

func makeCertificate(t *testing.T, parent *x509.Certificate, parentKey *ecdsa.PrivateKey, ca bool, dns []string) (tls.Certificate, *ecdsa.PrivateKey) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serial, _ := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 120))
	template := &x509.Certificate{SerialNumber: serial, Subject: pkix.Name{CommonName: "crawler-test"}, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour), DNSNames: dns, BasicConstraintsValid: true, IsCA: ca, KeyUsage: x509.KeyUsageDigitalSignature}
	if ca {
		template.KeyUsage |= x509.KeyUsageCertSign
	}
	if !ca {
		template.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth}
		if len(dns) == 0 {
			u, _ := url.Parse("spiffe://workers.test/workers/worker-01")
			template.URIs = []*url.URL{u}
		}
	}
	if parent == nil {
		parent, parentKey = template, key
	}
	raw, err := x509.CreateCertificate(rand.Reader, template, parent, &key.PublicKey, parentKey)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{raw}, PrivateKey: key}, key
}

func marshalECKey(t *testing.T, key *ecdsa.PrivateKey) []byte {
	raw, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func writePEM(t *testing.T, dir, name, kind string, raw []byte) string {
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}
