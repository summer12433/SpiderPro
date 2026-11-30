package identity

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"errors"
	"io"
	"math/big"
	"net"
	"net/url"
	"testing"
	"time"
)

const testTrustDomain = "workers.example.invalid"

type handshakeResult struct {
	principal Principal
	state     tls.ConnectionState
	err       error
}

func TestMTLSListenerBindsVerifiedPeerToRegisteredSPIFFEIdentity(t *testing.T) {
	root, rootKey, roots := newRoot(t)
	serverCertificate := issueCertificate(t, root, rootKey, &x509.Certificate{
		DNSNames: []string{"gateway.example.invalid"}, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	})
	clientCertificate := issueCertificate(t, root, rootKey, &x509.Certificate{
		URIs:        []*url.URL{mustURL(t, "spiffe://workers.example.invalid/workers/worker-01")},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	})
	fingerprint := certificateFingerprint(clientCertificate)
	auth, err := NewAuthenticator(testTrustDomain, map[string][]string{"worker-01": {fingerprint}})
	if err != nil {
		t.Fatal("valid auth snapshot rejected")
	}

	principal, err := handshake(t, auth, serverCertificate, roots, clientCertificate)
	if err != nil {
		t.Fatalf("valid mTLS handshake rejected: %v", err)
	}
	if principal != (Principal{WorkerID: "worker-01", TrustDomain: testTrustDomain, CertificateSHA256: fingerprint}) {
		t.Fatalf("unexpected principal: %#v", principal)
	}
}

func TestMTLSRejectsUnpinnedWrongDomainUnknownAndAmbiguousSAN(t *testing.T) {
	root, rootKey, roots := newRoot(t)
	serverCertificate := issueCertificate(t, root, rootKey, &x509.Certificate{
		DNSNames: []string{"gateway.example.invalid"}, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	})
	cases := []struct {
		name     string
		uris     []string
		registry map[string][]string
		code     string
	}{
		{name: "unregistered_worker", uris: []string{"spiffe://workers.example.invalid/workers/worker-02"}, registry: map[string][]string{"worker-01": {stringsOf('a', 64)}}, code: "IDENTITY_WORKER_UNREGISTERED"},
		{name: "unregistered_fingerprint", uris: []string{"spiffe://workers.example.invalid/workers/worker-01"}, registry: map[string][]string{"worker-01": {stringsOf('a', 64)}}, code: "IDENTITY_CERTIFICATE_UNREGISTERED"},
		{name: "wrong_trust_domain", uris: []string{"spiffe://other.example.invalid/workers/worker-01"}, registry: map[string][]string{"worker-01": nil}},
		{name: "wrong_path", uris: []string{"spiffe://workers.example.invalid/worker/worker-01"}, registry: map[string][]string{"worker-01": nil}},
		{name: "query_suffix", uris: []string{"spiffe://workers.example.invalid/workers/worker-01?"}, registry: map[string][]string{"worker-01": nil}},
		{name: "noncanonical_domain", uris: []string{"spiffe://WORKERS.example.invalid/workers/worker-01"}, registry: map[string][]string{"worker-01": nil}},
		{name: "multiple_uri_sans", uris: []string{"spiffe://workers.example.invalid/workers/worker-01", "spiffe://workers.example.invalid/workers/worker-02"}, registry: map[string][]string{"worker-01": nil}},
		{name: "escaped_worker_id", uris: []string{"spiffe://workers.example.invalid/workers/worker%2F01"}, registry: map[string][]string{"worker-01": nil}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			var uris []*url.URL
			for _, raw := range testCase.uris {
				uris = append(uris, mustURL(t, raw))
			}
			clientCertificate := issueCertificate(t, root, rootKey, &x509.Certificate{
				URIs: uris, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
			})
			if testCase.name != "unregistered_worker" && testCase.name != "unregistered_fingerprint" {
				testCase.registry["worker-01"] = []string{certificateFingerprint(clientCertificate)}
			}
			auth, err := NewAuthenticator(testTrustDomain, testCase.registry)
			if err != nil {
				t.Fatal("test registry rejected")
			}
			_, err = handshake(t, auth, serverCertificate, roots, clientCertificate)
			code := testCase.code
			if code == "" {
				code = "IDENTITY_SAN_INVALID"
			}
			requireCode(t, err, code)
		})
	}
}

func TestMTLSRejectsUntrustedAndExpiredClientCertificates(t *testing.T) {
	root, rootKey, roots := newRoot(t)
	serverCertificate := issueCertificate(t, root, rootKey, &x509.Certificate{
		DNSNames: []string{"gateway.example.invalid"}, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	})
	uri := mustURL(t, "spiffe://workers.example.invalid/workers/worker-01")

	otherRoot, otherRootKey, _ := newRoot(t)
	untrusted := issueCertificate(t, otherRoot, otherRootKey, &x509.Certificate{
		URIs: []*url.URL{uri}, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	})
	checkClientRejected(t, roots, serverCertificate, untrusted)

	expired := issueCertificate(t, root, rootKey, &x509.Certificate{
		URIs: []*url.URL{uri}, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		NotBefore: time.Now().Add(-2 * time.Hour), NotAfter: time.Now().Add(-time.Hour),
	})
	checkClientRejected(t, roots, serverCertificate, expired)
}

func TestMTLSRequiresClientCertificateAndH2(t *testing.T) {
	root, rootKey, roots := newRoot(t)
	serverCertificate := issueCertificate(t, root, rootKey, &x509.Certificate{
		DNSNames: []string{"gateway.example.invalid"}, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	})
	clientCertificate := issueCertificate(t, root, rootKey, &x509.Certificate{
		URIs:        []*url.URL{mustURL(t, "spiffe://workers.example.invalid/workers/worker-01")},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	})
	auth, err := NewAuthenticator(testTrustDomain,
		map[string][]string{"worker-01": {certificateFingerprint(clientCertificate)}})
	if err != nil {
		t.Fatal("valid auth snapshot rejected")
	}
	if _, err := handshake(t, auth, serverCertificate, roots, tls.Certificate{}); err == nil {
		t.Fatal("missing client certificate accepted")
	}
	serverConfig, err := auth.ServerTLSConfig(serverCertificate, roots)
	if err != nil {
		t.Fatal("valid TLS config rejected")
	}
	clientConfig := clientTLSConfig(roots, clientCertificate)
	clientConfig.NextProtos = nil
	outcome := exchangeHandshake(t, auth, serverConfig, clientConfig)
	requireCode(t, outcome.err, "GATEWAY_TLS_ALPN_REQUIRED")
	if _, err := auth.AuthenticateTLSState(tls.ConnectionState{HandshakeComplete: true, NegotiatedProtocol: "http/1.1"}); err == nil {
		t.Fatal("non-h2 connection accepted")
	}
}

func TestAuthenticatorRejectsMalformedTrustAndRegistry(t *testing.T) {
	for _, test := range []struct {
		domain   string
		registry map[string][]string
	}{
		{domain: "https://workers.example.invalid", registry: map[string][]string{}},
		{domain: "workers.example.invalid:443", registry: map[string][]string{}},
		{domain: "::1", registry: map[string][]string{}},
		{domain: testTrustDomain, registry: map[string][]string{"../worker": {stringsOf('a', 64)}}},
		{domain: testTrustDomain, registry: map[string][]string{"worker-01": {stringsOf('A', 64)}}},
	} {
		if _, err := NewAuthenticator(test.domain, test.registry); err == nil {
			t.Fatal("malformed auth snapshot accepted")
		}
	}
}

func TestRegistrySnapshotCopiesInputAndAllowsExplicitRotation(t *testing.T) {
	root, key, roots := newRoot(t)
	server := issueCertificate(t, root, key, &x509.Certificate{
		DNSNames: []string{"gateway.example.invalid"}, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	})
	leaf := &x509.Certificate{URIs: []*url.URL{mustURL(t, "spiffe://workers.example.invalid/workers/worker-01")},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}
	first, second := issueCertificate(t, root, key, leaf), issueCertificate(t, root, key, leaf)
	registry := map[string][]string{"worker-01": {certificateFingerprint(first), certificateFingerprint(second)}}
	auth, err := NewAuthenticator(testTrustDomain, registry)
	if err != nil {
		t.Fatal("rotation snapshot rejected")
	}
	registry["worker-01"][0] = stringsOf('f', 64)
	delete(registry, "worker-01")
	for _, client := range []tls.Certificate{first, second} {
		if _, err := handshake(t, auth, server, roots, client); err != nil {
			t.Fatal("external mutation changed trusted snapshot")
		}
	}
}

func TestTLS12And13SessionResumptionRechecksUpdatedRegistry(t *testing.T) {
	for _, version := range []struct {
		name  string
		value uint16
	}{
		{"tls12", tls.VersionTLS12}, {"tls13", tls.VersionTLS13},
	} {
		t.Run(version.name, func(t *testing.T) {
			root, key, roots := newRoot(t)
			server := issueCertificate(t, root, key, &x509.Certificate{
				DNSNames: []string{"gateway.example.invalid"}, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
			})
			client := issueCertificate(t, root, key, &x509.Certificate{
				URIs:        []*url.URL{mustURL(t, "spiffe://workers.example.invalid/workers/worker-01")},
				ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
			})
			auth, err := NewAuthenticator(testTrustDomain, map[string][]string{"worker-01": {certificateFingerprint(client)}})
			if err != nil {
				t.Fatal("snapshot rejected")
			}
			config, err := auth.ServerTLSConfig(server, roots)
			if err != nil {
				t.Fatal("TLS config rejected")
			}
			config.MaxVersion = version.value
			var ticketKey [32]byte
			if _, err := rand.Read(ticketKey[:]); err != nil {
				t.Fatal("ticket key generation failed")
			}
			config.SetSessionTicketKeys([][32]byte{ticketKey})
			clientConfig := clientTLSConfig(roots, client)
			clientConfig.MinVersion, clientConfig.MaxVersion = version.value, version.value
			clientConfig.ClientSessionCache = tls.NewLRUClientSessionCache(2)
			initial := exchangeHandshake(t, auth, config, clientConfig)
			if initial.err != nil || initial.state.DidResume || initial.state.Version != version.value {
				t.Fatal("initial handshake failed or not the required TLS version")
			}
			resumed := exchangeHandshake(t, auth, config, clientConfig)
			if resumed.err != nil || !resumed.state.DidResume {
				t.Fatal("positive session-resumption control did not actually resume")
			}
			revoked, err := NewAuthenticator(testTrustDomain, map[string][]string{})
			if err != nil {
				t.Fatal("empty revocation snapshot rejected")
			}
			revokedConfig, err := revoked.ServerTLSConfig(server, roots)
			if err != nil {
				t.Fatal("revocation config rejected")
			}
			revokedConfig.MaxVersion = version.value
			revokedConfig.SetSessionTicketKeys([][32]byte{ticketKey})
			rejected := exchangeHandshake(t, revoked, revokedConfig, clientConfig)
			requireCode(t, rejected.err, "IDENTITY_WORKER_UNREGISTERED")
			if !rejected.state.DidResume {
				t.Fatal("negative resumption case must use a real restored TLS session")
			}
		})
	}
}

func TestConfigValidationAndListenerPortSelection(t *testing.T) {
	auth, err := NewAuthenticator(testTrustDomain, map[string][]string{})
	if err != nil {
		t.Fatal("empty snapshot rejected")
	}
	_, err = auth.ServerTLSConfig(tls.Certificate{}, nil)
	requireCode(t, err, "GATEWAY_TLS_CONFIG_INVALID")
	root, key, roots := newRoot(t)
	server := issueCertificate(t, root, key, &x509.Certificate{
		DNSNames: []string{"gateway.example.invalid"}, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	})
	listener, err := auth.Listen("tcp4", "127.0.0.1:0", server, roots)
	if err != nil {
		t.Fatal("explicit ephemeral loopback listener rejected")
	}
	defer listener.Close()
	address, ok := listener.Addr().(*net.TCPAddr)
	if !ok || !address.IP.IsLoopback() || address.Port <= 0 {
		t.Fatal("listener did not honor explicit loopback/ephemeral binding")
	}
	_, err = auth.Listen("tcp4", listener.Addr().String(), server, roots)
	requireCode(t, err, "GATEWAY_LISTEN_FAILED")
}

func TestListenRejectsUnsupportedNetworkWithoutBinding(t *testing.T) {
	auth, err := NewAuthenticator(testTrustDomain, map[string][]string{})
	if err != nil {
		t.Fatal("empty registry should be valid")
	}
	_, err = auth.Listen("udp", "127.0.0.1:0", tls.Certificate{}, x509.NewCertPool())
	var identityError *Error
	if !errors.As(err, &identityError) || identityError.Code != "GATEWAY_LISTEN_CONFIG_INVALID" {
		t.Fatal("unsupported network was not rejected safely")
	}
}

func checkClientRejected(t *testing.T, roots *x509.CertPool, server, client tls.Certificate) {
	t.Helper()
	fingerprint := certificateFingerprint(client)
	auth, err := NewAuthenticator(testTrustDomain, map[string][]string{"worker-01": {fingerprint}})
	if err != nil {
		t.Fatal("valid auth snapshot rejected")
	}
	_, err = handshake(t, auth, server, roots, client)
	var verification *tls.CertificateVerificationError
	if !errors.As(err, &verification) {
		t.Fatalf("expected chain verification failure, got %T", err)
	}
}

func handshake(t *testing.T, auth *Authenticator, serverCertificate tls.Certificate,
	clientRoots *x509.CertPool, clientCertificate tls.Certificate) (Principal, error) {
	t.Helper()
	serverConfig, err := auth.ServerTLSConfig(serverCertificate, clientRoots)
	if err != nil {
		return Principal{}, err
	}
	outcome := exchangeHandshake(t, auth, serverConfig, clientTLSConfig(clientRoots, clientCertificate))
	return outcome.principal, outcome.err
}

func clientTLSConfig(roots *x509.CertPool, certificate tls.Certificate) *tls.Config {
	config := &tls.Config{
		RootCAs: roots, ServerName: "gateway.example.invalid",
		MinVersion: tls.VersionTLS12, NextProtos: []string{"h2"},
	}
	if len(certificate.Certificate) > 0 {
		// Send the chosen synthetic fixture even for an unknown CA, so that the
		// negative case proves server-side chain validation, not client filtering.
		config.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			return &certificate, nil
		}
	}
	return config
}

func exchangeHandshake(t *testing.T, auth *Authenticator, serverConfig, clientConfig *tls.Config) handshakeResult {
	t.Helper()
	rawListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal("cannot bind loopback test listener")
	}
	listener := tls.NewListener(rawListener, serverConfig)
	defer listener.Close()
	serverResult := make(chan handshakeResult, 1)
	go func() {
		connection, acceptErr := listener.Accept()
		if acceptErr != nil {
			serverResult <- handshakeResult{err: acceptErr}
			return
		}
		tlsConnection, ok := connection.(*tls.Conn)
		if !ok {
			_ = connection.Close()
			serverResult <- handshakeResult{err: errors.New("listener did not return TLS connection")}
			return
		}
		rawConnection := tlsConnection.NetConn()
		defer rawConnection.Close()
		_ = rawConnection.SetDeadline(time.Now().Add(5 * time.Second))
		if handshakeErr := tlsConnection.Handshake(); handshakeErr != nil {
			serverResult <- handshakeResult{state: tlsConnection.ConnectionState(), err: handshakeErr}
			return
		}
		principal, authErr := auth.AuthenticateTLSState(tlsConnection.ConnectionState())
		if authErr == nil {
			_, authErr = tlsConnection.Write([]byte{1}) // read post-handshake session tickets before close
		}
		serverResult <- handshakeResult{principal: principal, state: tlsConnection.ConnectionState(), err: authErr}
	}()
	rawClient, clientErr := net.DialTimeout("tcp", listener.Addr().String(), 5*time.Second)
	if clientErr != nil {
		t.Fatal("cannot dial loopback test listener")
	}
	defer rawClient.Close()
	_ = rawClient.SetDeadline(time.Now().Add(5 * time.Second))
	clientConnection := tls.Client(rawClient, clientConfig)
	clientErr = clientConnection.Handshake()
	if clientErr == nil {
		var data [1]byte
		_, clientErr = io.ReadFull(clientConnection, data[:])
	}
	select {
	case server := <-serverResult:
		if server.err == nil && clientErr != nil {
			t.Fatalf("unexpected client transport failure: %T", clientErr)
		}
		return server
	case <-time.After(6 * time.Second):
		t.Fatal("loopback handshake deadline exceeded")
		return handshakeResult{}
	}
}

func requireCode(t *testing.T, err error, code string) {
	t.Helper()
	var typed *Error
	if !errors.As(err, &typed) || typed.Code != code {
		t.Fatalf("expected %s, got %T", code, err)
	}
}

func newRoot(t *testing.T) (*x509.Certificate, *ecdsa.PrivateKey, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal("generate test CA key")
	}
	serial := newSerial(t)
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber: serial, Subject: pkix.Name{CommonName: "local-test-ca"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(2 * time.Hour),
		IsCA: true, BasicConstraintsValid: true, MaxPathLenZero: true,
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal("create test CA")
	}
	certificate, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal("parse test CA")
	}
	pool := x509.NewCertPool()
	pool.AddCert(certificate)
	return certificate, key, pool
}

func issueCertificate(t *testing.T, parent *x509.Certificate, parentKey *ecdsa.PrivateKey,
	template *x509.Certificate) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal("generate test leaf key")
	}
	now := time.Now()
	leaf := *template
	leaf.SerialNumber = newSerial(t)
	if leaf.NotBefore.IsZero() {
		leaf.NotBefore = now.Add(-time.Minute)
	}
	if leaf.NotAfter.IsZero() {
		leaf.NotAfter = now.Add(time.Hour)
	}
	leaf.KeyUsage = x509.KeyUsageDigitalSignature
	leaf.BasicConstraintsValid = true
	der, err := x509.CreateCertificate(rand.Reader, &leaf, parent, &key.PublicKey, parentKey)
	if err != nil {
		t.Fatal("create test leaf")
	}
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal("parse test leaf")
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: parsed}
}

func newSerial(t *testing.T) *big.Int {
	t.Helper()
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 120))
	if err != nil {
		t.Fatal("generate test serial")
	}
	return serial.Add(serial, big.NewInt(1))
}

func mustURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatalf("parse test URI: %v", err)
	}
	return u
}

func certificateFingerprint(certificate tls.Certificate) string {
	digest := sha256.Sum256(certificate.Leaf.Raw)
	return hex.EncodeToString(digest[:])
}

func stringsOf(char byte, count int) string {
	value := make([]byte, count)
	for i := range value {
		value[i] = char
	}
	return string(value)
}
