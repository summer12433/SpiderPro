// Package identity contains the production Go mTLS peer boundary for Gateway.
package identity

import (
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"net"
	"net/url"
	"strings"
	"sync/atomic"
)

type Principal struct {
	WorkerID          string
	TrustDomain       string
	CertificateSHA256 string
}

type Error struct{ Code string }

func (e *Error) Error() string { return e.Code }

type Authenticator struct {
	trustDomain string
	registry    atomic.Pointer[registrySnapshot]
}

type registrySnapshot struct {
	fingerprints map[string][][sha256.Size]byte
}

func NewAuthenticator(trustDomain string, registry map[string][]string) (*Authenticator, error) {
	domain, ok := normalizeTrustDomain(trustDomain)
	if !ok {
		return nil, &Error{Code: "IDENTITY_TRUST_DOMAIN_INVALID"}
	}
	fingerprints := make(map[string][][sha256.Size]byte, len(registry))
	for workerID, values := range registry {
		if !validWorkerID(workerID) || len(values) == 0 {
			return nil, &Error{Code: "IDENTITY_REGISTRY_INVALID"}
		}
		seen := make(map[[sha256.Size]byte]struct{}, len(values))
		for _, value := range values {
			raw, err := hex.DecodeString(value)
			if err != nil || len(raw) != sha256.Size || hex.EncodeToString(raw) != value {
				return nil, &Error{Code: "IDENTITY_REGISTRY_INVALID"}
			}
			var digest [sha256.Size]byte
			copy(digest[:], raw)
			if _, exists := seen[digest]; !exists {
				fingerprints[workerID] = append(fingerprints[workerID], digest)
				seen[digest] = struct{}{}
			}
		}
	}
	a := &Authenticator{trustDomain: domain}
	a.registry.Store(&registrySnapshot{fingerprints: fingerprints})
	return a, nil
}

// TrustDomain is fixed for the listener lifetime. Refreshing pins cannot change
// the trust domain, CA roots, or server certificate.
func (a *Authenticator) TrustDomain() string {
	if a == nil {
		return ""
	}
	return a.trustDomain
}

// ReplaceRegistry validates and copies the entire snapshot before one atomic
// swap. Existing TLS configs and resumed handshakes read the latest snapshot.
// Failed refreshes retain the previous snapshot; callers serialize refreshes.
func (a *Authenticator) ReplaceRegistry(registry map[string][]string) error {
	if a == nil {
		return &Error{Code: "IDENTITY_REGISTRY_INVALID"}
	}
	next, err := NewAuthenticator(a.trustDomain, registry)
	if err != nil {
		return err
	}
	a.registry.Store(next.registry.Load())
	return nil
}

// ServerTLSConfig requires a verified client chain, TLS 1.2+, and h2 ALPN.
// The certificate registry is a copied snapshot, refreshed with ReplaceRegistry.
func (a *Authenticator) ServerTLSConfig(serverCertificate tls.Certificate, clientRoots *x509.CertPool) (*tls.Config, error) {
	if a == nil || serverCertificate.PrivateKey == nil || len(serverCertificate.Certificate) == 0 ||
		clientRoots == nil || len(clientRoots.Subjects()) == 0 {
		return nil, &Error{Code: "GATEWAY_TLS_CONFIG_INVALID"}
	}
	config := &tls.Config{
		Certificates: []tls.Certificate{serverCertificate},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    clientRoots.Clone(),
		MinVersion:   tls.VersionTLS12,
		NextProtos:   []string{"h2"},
	}
	// VerifyConnection also runs for resumed sessions. Do not rely only on
	// VerifyPeerCertificate, which is skipped on session resumption.
	config.VerifyConnection = func(state tls.ConnectionState) error {
		if state.NegotiatedProtocol != "h2" {
			return &Error{Code: "GATEWAY_TLS_ALPN_REQUIRED"}
		}
		_, err := a.authenticateChains(state.VerifiedChains)
		return err
	}
	return config, nil
}

// Listen binds the configured address without imposing a port; tests and
// deployment configuration may use an ephemeral or deployment-specific port.
func (a *Authenticator) Listen(network, address string, serverCertificate tls.Certificate,
	clientRoots *x509.CertPool) (net.Listener, error) {
	if network != "tcp" && network != "tcp4" && network != "tcp6" || address == "" {
		return nil, &Error{Code: "GATEWAY_LISTEN_CONFIG_INVALID"}
	}
	config, err := a.ServerTLSConfig(serverCertificate, clientRoots)
	if err != nil {
		return nil, err
	}
	listener, err := tls.Listen(network, address, config)
	if err != nil {
		return nil, &Error{Code: "GATEWAY_LISTEN_FAILED"}
	}
	return listener, nil
}

func (a *Authenticator) AuthenticateTLSState(state tls.ConnectionState) (Principal, error) {
	if !state.HandshakeComplete || state.NegotiatedProtocol != "h2" {
		return Principal{}, &Error{Code: "GATEWAY_TLS_STATE_INVALID"}
	}
	return a.authenticateChains(state.VerifiedChains)
}

func (a *Authenticator) authenticateChains(chains [][]*x509.Certificate) (Principal, error) {
	if a == nil || len(chains) == 0 || len(chains[0]) == 0 || chains[0][0] == nil {
		return Principal{}, &Error{Code: "IDENTITY_CERTIFICATE_UNVERIFIED"}
	}
	leaf := chains[0][0]
	if len(leaf.URIs) != 1 {
		return Principal{}, &Error{Code: "IDENTITY_SAN_INVALID"}
	}
	workerID, domain, ok := parseWorkerURI(leaf.URIs[0])
	if !ok || domain != a.trustDomain {
		return Principal{}, &Error{Code: "IDENTITY_SAN_INVALID"}
	}
	registry := a.registry.Load()
	if registry == nil {
		return Principal{}, &Error{Code: "IDENTITY_REGISTRY_INVALID"}
	}
	expected, exists := registry.fingerprints[workerID]
	if !exists || len(expected) == 0 {
		return Principal{}, &Error{Code: "IDENTITY_WORKER_UNREGISTERED"}
	}
	digest := sha256.Sum256(leaf.Raw)
	matched := 0
	for _, allowed := range expected {
		matched |= subtle.ConstantTimeCompare(digest[:], allowed[:])
	}
	if matched != 1 {
		return Principal{}, &Error{Code: "IDENTITY_CERTIFICATE_UNREGISTERED"}
	}
	return Principal{WorkerID: workerID, TrustDomain: domain,
		CertificateSHA256: hex.EncodeToString(digest[:])}, nil
}

func parseWorkerURI(uri *url.URL) (string, string, bool) {
	if uri == nil || uri.Scheme != "spiffe" || uri.Opaque != "" || uri.User != nil ||
		uri.RawQuery != "" || uri.ForceQuery || uri.Fragment != "" || uri.RawFragment != "" ||
		uri.Port() != "" || uri.RawPath != "" {
		return "", "", false
	}
	domain, ok := normalizeTrustDomain(uri.Hostname())
	if !ok || uri.Path == "" {
		return "", "", false
	}
	parts := strings.Split(strings.TrimPrefix(uri.Path, "/"), "/")
	if len(parts) != 2 || parts[0] != "workers" || !validWorkerID(parts[1]) {
		return "", "", false
	}
	canonicalHost := domain
	if strings.Contains(canonicalHost, ":") {
		canonicalHost = "[" + canonicalHost + "]"
	}
	if uri.String() != "spiffe://"+canonicalHost+"/workers/"+parts[1] {
		return "", "", false
	}
	return parts[1], domain, true
}

func normalizeTrustDomain(value string) (string, bool) {
	if value == "" || value != strings.TrimSpace(value) || strings.ContainsAny(value, "/:?#@%") {
		return "", false
	}
	if ip := net.ParseIP(value); ip != nil {
		return ip.String(), true
	}
	domain := strings.ToLower(strings.TrimSuffix(value, "."))
	if len(domain) == 0 || len(domain) > 253 {
		return "", false
	}
	for _, label := range strings.Split(domain, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return "", false
		}
		for _, char := range label {
			if (char < 'a' || char > 'z') && (char < '0' || char > '9') && char != '-' {
				return "", false
			}
		}
	}
	return domain, true
}

func validWorkerID(value string) bool {
	if len(value) < 1 || len(value) > 128 || value == "." || value == ".." || strings.ContainsAny(value, "%/") {
		return false
	}
	for _, char := range value {
		if (char < 'a' || char > 'z') && (char < 'A' || char > 'Z') &&
			(char < '0' || char > '9') && char != '.' && char != '_' && char != '-' {
			return false
		}
	}
	return true
}
