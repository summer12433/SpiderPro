package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"crawler-platform/contracts/gateway/identity"
	redisstream "crawler-platform/contracts/gateway/redis"
	"crawler-platform/contracts/gateway/server"
	agentv2 "crawler-platform/contracts/gen/agent/v2"
	"google.golang.org/grpc"
)

func TestCheckConfigurationReadsExplicitFilesWithoutSecretsInPlan(t *testing.T) {
	dir := t.TempDir()
	paths := writeRuntimeFixture(t, dir)
	plan, err := CheckConfiguration(paths.config)
	if err != nil {
		t.Fatal(err)
	}
	if plan.ListenAddress != "127.0.0.1:8443" || plan.RedisAddress != "127.0.0.1:6379" ||
		plan.StreamName != "crawler:dispatch:v1" || plan.GatewayRole != "crawler_gateway" || plan.RelayRole != "crawler_relay" {
		t.Fatalf("unexpected plan: %+v", plan)
	}
	text := strings.Join([]string{
		plan.ListenAddress, plan.ListenNetwork, plan.TrustDomain, plan.GatewayRole, plan.RelayRole,
		plan.RedisAddress, plan.StreamName, plan.ConsumerGroup, plan.ConsumerName,
	}, " ")
	for _, secret := range []string{"super-secret-dsn", "redis-secret-value", "payload-token-value"} {
		if strings.Contains(text, secret) {
			t.Fatalf("secret %q escaped plan", secret)
		}
	}
}

func TestCheckConfigurationRejectsInlineOrRelativeSecrets(t *testing.T) {
	dir := t.TempDir()
	paths := writeRuntimeFixture(t, dir)
	replaceRuntimeField(t, paths.config, "gateway_postgres_dsn_file", "relative-dsn.txt")
	if _, err := CheckConfiguration(paths.config); ErrorCode(err) != "GATEWAY_DAEMON_CONFIG_PATH_INVALID" {
		t.Fatalf("relative path err=%v", err)
	}
	paths = writeRuntimeFixture(t, t.TempDir())
	replaceRuntimeField(t, paths.config, "redis_password_file", "")
	if _, err := CheckConfiguration(paths.config); err != nil {
		t.Fatalf("optional redis password should allow empty: %v", err)
	}
	paths = writeRuntimeFixture(t, t.TempDir())
	replaceRuntimeField(t, paths.config, "unexpected_extra_field", "value")
	if _, err := CheckConfiguration(paths.config); ErrorCode(err) != "GATEWAY_DAEMON_CONFIG_FILE_INVALID" {
		t.Fatalf("unknown field err=%v", err)
	}
}

func TestErrorCodeNeverLeaksErrorText(t *testing.T) {
	err := errors.New("postgres://user:super-secret-dsn@127.0.0.1/crawler")
	if got := ErrorCode(err); got != "GATEWAY_DAEMON_INTERNAL_ERROR" {
		t.Fatalf("unexpected code %q", got)
	}
	if strings.Contains(ErrorCode(err), "super-secret") {
		t.Fatal("secret leaked through ErrorCode")
	}
	if ErrorCode(fail("GATEWAY_DAEMON_STABLE")) != "GATEWAY_DAEMON_STABLE" {
		t.Fatal("stable code was rejected")
	}
	if ErrorCode(errors.New("SUPER_SECRET_TOKEN")) != "GATEWAY_DAEMON_INTERNAL_ERROR" {
		t.Fatal("arbitrary uppercase error was treated as a stable code")
	}
	if ErrorCode(errors.New("PG_SUPER_SECRET_TOKEN")) != "GATEWAY_DAEMON_INTERNAL_ERROR" {
		t.Fatal("arbitrary package-like error was treated as a stable code")
	}
}

func TestRefreshLoopStaysFailClosedAfterLimit(t *testing.T) {
	auth, err := identity.NewAuthenticator("workers.example", map[string][]string{"worker-01": {strings.Repeat("a", 64)}})
	if err != nil {
		t.Fatal(err)
	}
	refresher := &countingRefresher{err: fail("PG_REFRESH_FAILED")}
	loop, err := NewRefreshLoop(refresher, auth, minRefreshInterval, 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = loop.Tick(context.Background())
	if err := loop.Tick(context.Background()); ErrorCode(err) != "GATEWAY_DAEMON_REFRESH_FAIL_CLOSED" {
		t.Fatalf("limit error=%v", err)
	}
	refresher.err = nil
	if err := loop.Tick(context.Background()); ErrorCode(err) != "GATEWAY_DAEMON_REFRESH_FAIL_CLOSED" {
		t.Fatalf("closed loop re-entered: %v", err)
	}
	if refresher.calls != 2 {
		t.Fatalf("closed loop called backend %d times", refresher.calls)
	}
}

func TestRecoveryBackendCompletesHelloBeforePagedRecovery(t *testing.T) {
	inner := &recordingBackend{}
	group := &recordingGroup{}
	recovery := &scriptedRecovery{cursors: []string{"2-0", "0-0"}}
	backend, err := newRecoveryBackend(inner, group, recovery)
	if err != nil {
		t.Fatal(err)
	}
	p := identity.Principal{WorkerID: "worker-01", TrustDomain: "workers.example", CertificateSHA256: strings.Repeat("a", 64)}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := backend.RecordHello(ctx, p, "11111111-1111-4111-8111-111111111111", server.ProtocolVersion); err != nil {
		t.Fatal(err)
	}
	if inner.helloCalls != 1 || group.calls != 1 || group.worker != p.WorkerID {
		t.Fatalf("hello=%d group=%d worker=%s", inner.helloCalls, group.calls, group.worker)
	}
	if len(recovery.seen) != 2 || recovery.seen[0] != redisstream.PendingStart || recovery.seen[1] != "2-0" {
		t.Fatalf("cursors=%v", recovery.seen)
	}
}

func TestRecoveryBackendDoesNotDropPresenceSurface(t *testing.T) {
	backend, err := newRecoveryBackend(&recordingBackend{}, &recordingGroup{}, &scriptedRecovery{})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := any(backend).(server.PresenceBackend); !ok {
		t.Fatal("recovery wrapper dropped the production presence interface")
	}
	if err := backend.MarkWorkerHeartbeat(context.Background(), identity.Principal{}, "11111111-1111-4111-8111-111111111111", 0); err != nil {
		t.Fatal(err)
	}
	if err := backend.MarkWorkerOffline(context.Background(), "worker-01", "11111111-1111-4111-8111-111111111111"); err != nil {
		t.Fatal(err)
	}
}

func TestRecoveryBackendFailsClosedOnRecoveryError(t *testing.T) {
	inner := &recordingBackend{}
	backend, err := newRecoveryBackend(inner, &recordingGroup{}, &scriptedRecovery{err: fail("PG_RECOVERY_REJECTED")})
	if err != nil {
		t.Fatal(err)
	}
	p := identity.Principal{WorkerID: "worker-01"}
	connID := "11111111-1111-4111-8111-111111111111"
	err = backend.RecordHello(context.Background(), p, connID, server.ProtocolVersion)
	if err == nil || ErrorCode(err) != "GATEWAY_DAEMON_RECOVERY_FAILED" {
		t.Fatalf("recovery error=%v code=%s", err, ErrorCode(err))
	}
	if inner.offlineCalls != 1 || inner.offlineWorker != "worker-01" || inner.offlineConn != connID {
		t.Fatalf("expected offline rollback after recovery failure, got calls=%d worker=%s conn=%s",
			inner.offlineCalls, inner.offlineWorker, inner.offlineConn)
	}
}

func TestRecoveryBackendRollsBackOnlinePresenceWhenGroupEnsureFails(t *testing.T) {
	inner := &recordingBackend{}
	backend, err := newRecoveryBackend(inner, &recordingGroup{err: errors.New("redis down")}, &scriptedRecovery{})
	if err != nil {
		t.Fatal(err)
	}
	connID := "22222222-2222-4222-8222-222222222222"
	err = backend.RecordHello(context.Background(), identity.Principal{WorkerID: "worker-01"}, connID, server.ProtocolVersion)
	if err == nil || ErrorCode(err) != "GATEWAY_DAEMON_RECOVERY_GROUP_FAILED" {
		t.Fatalf("group error=%v code=%s", err, ErrorCode(err))
	}
	if inner.offlineCalls != 1 || inner.offlineWorker != "worker-01" || inner.offlineConn != connID {
		t.Fatalf("expected offline rollback after EnsureGroup failure, got calls=%d worker=%s conn=%s",
			inner.offlineCalls, inner.offlineWorker, inner.offlineConn)
	}
}

func TestRecoveryBackendDoesNotLoopOnStalledCursor(t *testing.T) {
	inner := &recordingBackend{}
	recovery := &scriptedRecovery{cursors: []string{"2-0", "2-0"}}
	backend, err := newRecoveryBackendWithLimit(inner, &recordingGroup{}, recovery, 8)
	if err != nil {
		t.Fatal(err)
	}
	connID := "11111111-1111-4111-8111-111111111111"
	err = backend.RecordHello(context.Background(), identity.Principal{WorkerID: "worker-01"}, connID, server.ProtocolVersion)
	if ErrorCode(err) != "GATEWAY_DAEMON_RECOVERY_CURSOR_STALLED" {
		t.Fatalf("stalled cursor error=%v", err)
	}
	if inner.offlineCalls != 1 || inner.offlineWorker != "worker-01" || inner.offlineConn != connID {
		t.Fatalf("expected offline rollback on stalled cursor, got calls=%d", inner.offlineCalls)
	}
}

func TestRecoveryBackendPropagatesHelloRejectionWithoutRecovery(t *testing.T) {
	inner := &recordingBackend{helloErr: errors.New("pg rejected hello with dsn postgres://secret")}
	group := &recordingGroup{}
	recovery := &scriptedRecovery{}
	backend, err := newRecoveryBackend(inner, group, recovery)
	if err != nil {
		t.Fatal(err)
	}
	err = backend.RecordHello(context.Background(), identity.Principal{WorkerID: "worker-01"}, "11111111-1111-4111-8111-111111111111", server.ProtocolVersion)
	if err == nil || group.calls != 0 || len(recovery.seen) != 0 || inner.offlineCalls != 0 {
		t.Fatalf("err=%v group=%d recovery=%v offline=%d", err, group.calls, recovery.seen, inner.offlineCalls)
	}
}

func TestRuntimeStartsServesAndShutsDownGracefully(t *testing.T) {
	grpcServer := grpc.NewServer()
	t.Cleanup(grpcServer.Stop)
	refresh := testRefreshLoop(t)
	relay := &countingRelay{}
	runtime, err := NewRuntime(RuntimeInput{
		Plan:            runtimePlan(),
		Source:          runtimeSource(),
		Relay:           runtimeRelay(),
		Refresh:         refresh,
		Server:          grpcServer,
		RelayPump:       relay,
		ShutdownTimeout: 2 * time.Second,
		RelayInterval:   10 * time.Millisecond,
		Logf:            func(string, ...any) {},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := runtime.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	address := runtime.Address()
	if address == "" {
		t.Fatal("runtime did not report listener address")
	}
	waitFor(t, time.Second, func() bool { return relay.calls.Load() > 0 })
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := runtime.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := runtime.Wait(context.Background()); err != nil {
		t.Fatalf("wait after shutdown=%v", err)
	}
	calls := relay.calls.Load()
	time.Sleep(20 * time.Millisecond)
	if relay.calls.Load() != calls {
		t.Fatal("relay pump continued after shutdown")
	}
}

type countingSessionStopper struct{ calls atomic.Int64 }

func (s *countingSessionStopper) StopSessions() { s.calls.Add(1) }

func TestRuntimeShutdownStopsSessionsBeforeGracefulStop(t *testing.T) {
	// The daemon must end live worker sessions before entering the gRPC
	// GracefulStop window; otherwise streams block shutdown until the
	// hard-stop fallback reports GATEWAY_DAEMON_SHUTDOWN_TIMEOUT (exit 1).
	grpcServer := grpc.NewServer()
	t.Cleanup(grpcServer.Stop)
	stopper := &countingSessionStopper{}
	runtime, err := NewRuntime(RuntimeInput{
		Plan:            runtimePlan(),
		Source:          runtimeSource(),
		Relay:           runtimeRelay(),
		Refresh:         testRefreshLoop(t),
		Server:          grpcServer,
		SessionStopper:  stopper,
		RelayPump:       &countingRelay{},
		ShutdownTimeout: 2 * time.Second,
		RelayInterval:   10 * time.Millisecond,
		Logf:            func(string, ...any) {},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := runtime.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := runtime.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if stopper.calls.Load() != 1 {
		t.Fatalf("StopSessions calls=%d", stopper.calls.Load())
	}
}

func TestRuntimeDoesNotBindWhenWiringMismatch(t *testing.T) {
	grpcServer := grpc.NewServer()
	t.Cleanup(grpcServer.Stop)
	source := runtimeSource()
	source.StreamName = "other-stream"
	var binds atomic.Int32
	_, err := NewRuntime(RuntimeInput{
		Plan:            runtimePlan(),
		Source:          source,
		Relay:           runtimeRelay(),
		Refresh:         testRefreshLoop(t),
		Server:          grpcServer,
		RelayPump:       &countingRelay{},
		Listen:          func(string, string) (net.Listener, error) { binds.Add(1); return nil, errors.New("must not bind") },
		ShutdownTimeout: time.Second,
		RelayInterval:   time.Second,
	})
	if ErrorCode(err) != "GATEWAY_DAEMON_STREAM_MISMATCH" || binds.Load() != 0 {
		t.Fatalf("err=%v binds=%d", err, binds.Load())
	}
}

func TestRuntimeRejectsStopBeforeStartAndSecondStart(t *testing.T) {
	grpcServer := grpc.NewServer()
	t.Cleanup(grpcServer.Stop)
	runtime, err := NewRuntime(RuntimeInput{
		Plan: runtimePlan(), Source: runtimeSource(), Relay: runtimeRelay(),
		Refresh: testRefreshLoop(t), Server: grpcServer, RelayPump: &countingRelay{},
		ShutdownTimeout: time.Second, RelayInterval: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := runtime.Shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown before start=%v", err)
	}
	if err := runtime.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := runtime.Start(context.Background()); ErrorCode(err) != "GATEWAY_DAEMON_RUNTIME_ALREADY_STARTED" {
		t.Fatalf("second start=%v", err)
	}
	if err := runtime.Shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown after start=%v", err)
	}
}

func TestOpenRuntimeFailsBeforeBindingWhenPostgresIsUnavailable(t *testing.T) {
	dir := t.TempDir()
	paths := writeRuntimeFixture(t, dir)
	for _, name := range []string{"gateway.dsn", "relay.dsn"} {
		path := filepath.Join(dir, name)
		value := "postgres://crawler_gateway@127.0.0.1:1/crawler?sslmode=disable&connect_timeout=1"
		if name == "relay.dsn" {
			value = "postgres://crawler_relay@127.0.0.1:1/crawler?sslmode=disable&connect_timeout=1"
		}
		if err := os.WriteFile(path, []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	replaceRuntimeFieldNumber(t, paths.config, "connect_timeout_seconds", 1)
	replaceRuntimeFieldNumber(t, paths.config, "startup_timeout_seconds", 3)
	var binds atomic.Int32
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err := OpenRuntime(ctx, paths.config, func(string, string) (net.Listener, error) {
		binds.Add(1)
		return nil, errors.New("must not bind")
	}, nil)
	if ErrorCode(err) != "GATEWAY_DAEMON_GATEWAY_PG_FAILED" || binds.Load() != 0 {
		t.Fatalf("err=%v code=%s binds=%d", err, ErrorCode(err), binds.Load())
	}
}

type recordingBackend struct {
	helloCalls    int
	helloErr      error
	offlineCalls  int
	offlineWorker string
	offlineConn   string
}

func (b *recordingBackend) RecordHello(context.Context, identity.Principal, string, string) error {
	b.helloCalls++
	return b.helloErr
}
func (*recordingBackend) MarkWorkerHeartbeat(context.Context, identity.Principal, string, uint64) error {
	return nil
}
func (b *recordingBackend) MarkWorkerOffline(_ context.Context, worker, conn string) error {
	b.offlineCalls++
	b.offlineWorker = worker
	b.offlineConn = conn
	return nil
}
func (*recordingBackend) NextOffer(context.Context, identity.Principal) (*agentv2.MasterTaskMessage, error) {
	return nil, redisstream.ErrEmptyRead
}
func (*recordingBackend) Accept(context.Context, identity.Principal, *agentv2.WorkerTaskMessage) (server.Acceptance, error) {
	return 0, errors.New("not used")
}
func (*recordingBackend) CommitStarted(context.Context, identity.Principal, *agentv2.WorkerTaskMessage) error {
	return errors.New("not used")
}
func (*recordingBackend) CommitDataBatch(context.Context, identity.Principal, *agentv2.WorkerTaskMessage) (server.DataCommit, error) {
	return server.DataCommit{}, errors.New("not used")
}
func (*recordingBackend) CommitTerminal(context.Context, identity.Principal, *agentv2.WorkerTaskMessage) (server.TerminalCommit, error) {
	return server.TerminalCommit{}, errors.New("not used")
}

type recordingGroup struct {
	calls  int
	worker string
	err    error
}

func (g *recordingGroup) EnsureGroup(_ context.Context, workers ...string) error {
	g.calls++
	if len(workers) != 1 {
		return errors.New("worker required")
	}
	g.worker = workers[0]
	return g.err
}

type scriptedRecovery struct {
	cursors []string
	seen    []string
	err     error
}

func (r *scriptedRecovery) RecoverPendingDeliveries(_ context.Context, _ identity.Principal, cursor string) (string, int, error) {
	r.seen = append(r.seen, cursor)
	if r.err != nil {
		return cursor, 0, r.err
	}
	index := len(r.seen) - 1
	if index >= len(r.cursors) {
		return redisstream.PendingStart, 0, nil
	}
	return r.cursors[index], 0, nil
}

type countingRelay struct{ calls atomic.Int64 }

func (r *countingRelay) Publish(context.Context) (redisstream.PublishReport, error) {
	r.calls.Add(1)
	return redisstream.PublishReport{}, nil
}

func testRefreshLoop(t *testing.T) *RefreshLoop {
	t.Helper()
	auth, err := identity.NewAuthenticator("workers.example", map[string][]string{})
	if err != nil {
		t.Fatal(err)
	}
	loop, err := NewRefreshLoop(noopRefresher{}, auth, minRefreshInterval, 3, nil)
	if err != nil {
		t.Fatal(err)
	}
	return loop
}

type noopRefresher struct{}

func (noopRefresher) RefreshAuthenticator(context.Context, *identity.Authenticator) error { return nil }

type countingRefresher struct {
	calls int
	err   error
}

func (r *countingRefresher) RefreshAuthenticator(context.Context, *identity.Authenticator) error {
	r.calls++
	return r.err
}

func runtimePlan() Plan {
	return Plan{
		ListenNetwork: "tcp", ListenAddress: "127.0.0.1:0", TrustDomain: "workers.example",
		GatewayRole: "crawler_gateway", RelayRole: "crawler_relay",
		RedisAddress: "127.0.0.1:6379", RedisDB: 0,
		StreamName: "crawler:dispatch:v1", ConsumerGroup: "crawler-gateway-v1", ConsumerName: "gateway-a",
		RelayBatch: 8, RelayLease: 30 * time.Second, SourceBlock: time.Second, SourceMinIdle: 15 * time.Second,
		RefreshInterval: 5 * time.Second, RefreshFailLimit: 3,
	}
}

func runtimeSource() SourcePlan {
	return SourcePlan{StreamName: "crawler:dispatch:v1", Group: "crawler-gateway-v1", Consumer: "gateway-a",
		Block: time.Second, MinIdle: 15 * time.Second, Count: 1, WorkerRoute: "crawler:dispatch:v1:<worker_id>"}
}

func runtimeRelay() RelayPlan {
	return RelayPlan{StreamName: "crawler:dispatch:v1", Batch: 8, Lease: 30 * time.Second, Role: "crawler_relay"}
}

func waitFor(t *testing.T, timeout time.Duration, ready func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if ready() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition not reached")
}

type runtimeFixture struct {
	config string
}

func writeRuntimeFixture(t *testing.T, dir string) runtimeFixture {
	t.Helper()
	cert, key, ca := testPEM(t)
	files := map[string]string{
		"server.crt":    string(cert),
		"server.key":    string(key),
		"ca.crt":        string(ca),
		"gateway.dsn":   "postgres://crawler_gateway@127.0.0.1:5432/crawler?sslmode=disable",
		"relay.dsn":     "postgres://crawler_relay@127.0.0.1:5432/crawler?sslmode=disable",
		"redis.pass":    "redis-secret-value\n",
		"runtimes.json": `[{"profile_id":"linux-amd64","os":"linux","arch":"amd64","max_concurrency":1,"browser_profiles":[],"labels":[]}]`,
		"browsers.json": `[]`,
	}
	for name, content := range files {
		path := filepath.Join(dir, name)
		mode := os.FileMode(0o600)
		if name == "runtimes.json" || name == "browsers.json" || strings.HasSuffix(name, ".crt") {
			mode = 0o644
		}
		if err := os.WriteFile(path, []byte(content), mode); err != nil {
			t.Fatal(err)
		}
	}
	configPath := filepath.Join(dir, "gateway.json")
	document := map[string]any{
		"listen_network": "tcp", "listen_host": "127.0.0.1", "listen_port": 8443,
		"trust_domain":     "workers.example",
		"server_cert_file": filepath.Join(dir, "server.crt"), "server_key_file": filepath.Join(dir, "server.key"),
		"client_ca_file":            filepath.Join(dir, "ca.crt"),
		"gateway_postgres_dsn_file": filepath.Join(dir, "gateway.dsn"),
		"relay_postgres_dsn_file":   filepath.Join(dir, "relay.dsn"),
		"redis_address":             "127.0.0.1:6379", "redis_db": 0, "redis_username": "",
		"redis_password_file": filepath.Join(dir, "redis.pass"),
		"stream_name":         "crawler:dispatch:v1", "consumer_group": "crawler-gateway-v1", "consumer_name": "gateway-a",
		"relay_batch": 8, "relay_lease_seconds": 30, "source_block_milliseconds": 1000,
		"source_min_idle_milliseconds": 15000, "refresh_interval_seconds": 5, "refresh_fail_limit": 3,
		"hello_timeout_seconds": 10, "idle_timeout_seconds": 90, "max_sessions": 256,
		"runtime_profiles_file": filepath.Join(dir, "runtimes.json"), "browser_profiles_file": filepath.Join(dir, "browsers.json"),
	}
	raw, err := json.Marshal(document)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(configPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	return runtimeFixture{config: configPath}
}

func replaceRuntimeField(t *testing.T, path, key, value string) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var document map[string]any
	if err := json.Unmarshal(raw, &document); err != nil {
		t.Fatal(err)
	}
	document[key] = value
	raw, err = json.Marshal(document)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
}

func replaceRuntimeFieldNumber(t *testing.T, path, key string, value int) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var document map[string]any
	if err := json.Unmarshal(raw, &document); err != nil {
		t.Fatal(err)
	}
	document[key] = value
	raw, err = json.Marshal(document)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
}
