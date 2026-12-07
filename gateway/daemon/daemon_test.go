package daemon

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"testing"
	"time"

	"crawler-platform/contracts/gateway/identity"
	redisstream "crawler-platform/contracts/gateway/redis"
)

func TestPlanRequiresExplicitPortAndDoesNotConnect(t *testing.T) {
	cfg := validConfig(t)
	cfg.ListenPort = 443
	plan, err := cfg.Plan()
	if err != nil {
		t.Fatal(err)
	}
	if plan.ListenAddress != "127.0.0.1:443" || plan.ConnectsOnPlan || plan.StartsRedisOnPlan {
		t.Fatalf("plan=%+v", plan)
	}
	if plan.GatewayRole != "crawler_gateway" || plan.RelayRole != "crawler_relay" {
		t.Fatalf("roles gateway=%s relay=%s", plan.GatewayRole, plan.RelayRole)
	}
	cfg.ListenPort = -1
	if _, err = cfg.Plan(); code(err) != "GATEWAY_DAEMON_PORT_INVALID" {
		t.Fatalf("port err=%v", err)
	}
	if _, err = ParseListenPort("0443"); code(err) != "GATEWAY_DAEMON_PORT_INVALID" {
		t.Fatalf("canonical port err=%v", err)
	}
	if port, err := ParseListenPort("0"); err != nil || port != 0 {
		t.Fatalf("explicit zero port=%d err=%v", port, err)
	}
}

func TestPlanRejectsImplicitRedisAndBadRefresh(t *testing.T) {
	cfg := validConfig(t)
	cfg.RedisAddress = "redis.internal"
	if _, err := cfg.Plan(); code(err) != "GATEWAY_DAEMON_REDIS_ADDRESS_INVALID" {
		t.Fatalf("redis err=%v", err)
	}
	cfg = validConfig(t)
	cfg.RefreshInterval = time.Second
	if _, err := cfg.Plan(); code(err) != "GATEWAY_DAEMON_REFRESH_INTERVAL_INVALID" {
		t.Fatalf("refresh err=%v", err)
	}
	cfg = validConfig(t)
	cfg.ServerKeyPEM = []byte("not-a-key")
	if _, err := cfg.Plan(); code(err) != "GATEWAY_DAEMON_TLS_MATERIAL_INVALID" {
		t.Fatalf("tls err=%v", err)
	}
}

func TestAssembleWiresSourceAndRelayWithoutRedisCalls(t *testing.T) {
	cfg := validConfig(t)
	auth, err := identity.NewAuthenticator(cfg.TrustDomain, map[string][]string{})
	if err != nil {
		t.Fatal(err)
	}
	stream := &idleStream{}
	graph, err := Assemble(context.Background(), AssembleInput{Config: cfg, Authenticator: auth, Redis: stream})
	if err != nil {
		t.Fatal(err)
	}
	if err = SourceAndRelayAgreement(graph.Source, graph.Relay); err != nil {
		t.Fatal(err)
	}
	if graph.Source.StreamName != graph.Relay.StreamName || graph.Source.Count != 1 || graph.Relay.Role != "crawler_relay" {
		t.Fatalf("graph source=%+v relay=%+v", graph.Source, graph.Relay)
	}
	if stream.calls != 0 || graph.Plan.StartsRedisOnPlan || graph.Plan.ConnectsOnPlan {
		t.Fatalf("unexpected connect plan=%+v calls=%d", graph.Plan, stream.calls)
	}
	if _, err = Assemble(context.Background(), AssembleInput{Config: cfg, Redis: nil}); code(err) != "GATEWAY_DAEMON_REDIS_CLIENT_REQUIRED" {
		t.Fatalf("missing redis err=%v", err)
	}
}

func TestRefreshFailClosedKeepsCallerSnapshot(t *testing.T) {
	auth, err := identity.NewAuthenticator("workers.example", map[string][]string{
		"worker-01": {"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
	})
	if err != nil {
		t.Fatal(err)
	}
	loop, err := NewRefreshLoop(scriptedRefresher{err: fail("PG_REFRESH_FAILED")}, auth, 5*time.Second, 2, func() time.Time { return time.Unix(1, 0) })
	if err != nil {
		t.Fatal(err)
	}
	if err = loop.Tick(context.Background()); code(err) != "PG_REFRESH_FAILED" || loop.Failures() != 1 || loop.Closed() {
		t.Fatalf("first err=%v failures=%d closed=%v", err, loop.Failures(), loop.Closed())
	}
	if err = loop.Tick(context.Background()); code(err) != "GATEWAY_DAEMON_REFRESH_FAIL_CLOSED" || !loop.Closed() {
		t.Fatalf("second err=%v closed=%v", err, loop.Closed())
	}
	if auth.TrustDomain() != "workers.example" {
		t.Fatalf("trust domain changed: %s", auth.TrustDomain())
	}
}

type scriptedRefresher struct{ err error }

func (s scriptedRefresher) RefreshAuthenticator(context.Context, *identity.Authenticator) error {
	return s.err
}

type idleStream struct{ calls int }

func (s *idleStream) XGroupCreate(context.Context, string, string, string, bool) error {
	s.calls++
	return nil
}
func (s *idleStream) XAdd(context.Context, string, map[string]string) (string, error) {
	s.calls++
	return "", nil
}
func (s *idleStream) XReadGroup(context.Context, string, string, string, int, time.Duration) ([]redisstream.StreamEntry, error) {
	s.calls++
	return nil, nil
}
func (s *idleStream) XAutoClaim(context.Context, string, string, string, time.Duration, string, int) (string, []redisstream.StreamEntry, error) {
	s.calls++
	return "", nil, nil
}
func (s *idleStream) XAck(context.Context, string, string, ...string) (int64, error) {
	s.calls++
	return 0, nil
}
func (s *idleStream) XDel(context.Context, string, ...string) (int64, error) {
	s.calls++
	return 0, nil
}

func validConfig(t *testing.T) Config {
	t.Helper()
	cert, key, ca := testPEM(t)
	return Config{
		ListenHost: "127.0.0.1", ListenPort: 8443, TrustDomain: "workers.example",
		ServerCertPEM: cert, ServerKeyPEM: key, ClientCAPEM: ca,
		PostgresDSN:  "postgres://crawler_gateway@127.0.0.1:5432/crawler?sslmode=disable",
		RedisAddress: "127.0.0.1:6379", StreamName: "crawler:dispatch:v1",
		ConsumerGroup: "crawler-gateway-v1", ConsumerName: "gateway-a",
		RelayBatch: 8, RelayLease: 30 * time.Second, SourceBlock: time.Second, SourceMinIdle: 15 * time.Second,
		RefreshInterval: 5 * time.Second, RefreshFailLimit: 3,
	}
}

func testPEM(t *testing.T) ([]byte, []byte, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "gateway-test"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	return certPEM, keyPEM, certPEM
}

func code(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
