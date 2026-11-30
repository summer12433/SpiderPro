package identity

import (
	"crypto/tls"
	"crypto/x509"
	"net/url"
	"testing"
)

func TestLiveRegistrySwapRechecksExistingTLSConfigAndResumedSessions(t *testing.T) {
	for _, version := range []uint16{tls.VersionTLS12, tls.VersionTLS13} {
		root, key, roots := newRoot(t)
		certificate := issueCertificate(t, root, key, &x509.Certificate{
			DNSNames: []string{"gateway.example.invalid"}, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		})
		client := issueCertificate(t, root, key, &x509.Certificate{
			URIs:        []*url.URL{mustURL(t, "spiffe://workers.example.invalid/workers/worker-01")},
			ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		})
		registry := map[string][]string{"worker-01": {certificateFingerprint(client)}}
		auth, err := NewAuthenticator(testTrustDomain, registry)
		if err != nil {
			t.Fatal(err)
		}
		config, err := auth.ServerTLSConfig(certificate, roots)
		if err != nil {
			t.Fatal(err)
		}
		config.MinVersion, config.MaxVersion = version, version
		clientConfig := clientTLSConfig(roots, client)
		clientConfig.MinVersion, clientConfig.MaxVersion = version, version
		clientConfig.ClientSessionCache = tls.NewLRUClientSessionCache(2)
		initial := exchangeHandshake(t, auth, config, clientConfig)
		if initial.err != nil {
			t.Fatal("initial handshake failed")
		}
		resumed := exchangeHandshake(t, auth, config, clientConfig)
		if resumed.err != nil || !resumed.state.DidResume {
			t.Fatal("positive resumption did not resume")
		}
		if auth.ReplaceRegistry(map[string][]string{"worker-01": {"invalid"}}) == nil {
			t.Fatal("invalid registry accepted")
		}
		if _, err := auth.AuthenticateTLSState(initial.state); err != nil {
			t.Fatal("failed refresh replaced valid pins")
		}
		if err := auth.ReplaceRegistry(map[string][]string{}); err != nil {
			t.Fatal(err)
		}
		rejected := exchangeHandshake(t, auth, config, clientConfig)
		requireCode(t, rejected.err, "IDENTITY_WORKER_UNREGISTERED")
		if !rejected.state.DidResume {
			t.Fatal("revoked control did not resume")
		}
		if err := auth.ReplaceRegistry(registry); err != nil {
			t.Fatal(err)
		}
		delete(registry, "worker-01")
		if _, err := auth.AuthenticateTLSState(initial.state); err != nil {
			t.Fatal("snapshot aliases caller map")
		}
	}
}
