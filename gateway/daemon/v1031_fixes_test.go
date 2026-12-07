package daemon

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"crawler-platform/contracts/gateway/identity"
	"crawler-platform/contracts/gateway/server"
)

type ackingRecovery struct {
	*scriptedRecovery
	ackCalls  int
	ackWorker string
}

func (a *ackingRecovery) AckWorkerResolvedDeliveries(_ context.Context, p identity.Principal) (int, error) {
	a.ackCalls++
	a.ackWorker = p.WorkerID
	return 2, nil
}

func TestRecoveryBackendAcksResolvedDeliveriesAfterPaging(t *testing.T) {
	inner := &recordingBackend{}
	group := &recordingGroup{}
	recovery := &ackingRecovery{scriptedRecovery: &scriptedRecovery{cursors: []string{"1-0", "0-0"}}}
	backend, err := newRecoveryBackend(inner, group, recovery)
	if err != nil {
		t.Fatal(err)
	}
	p := identity.Principal{WorkerID: "worker-01", TrustDomain: "workers.example", CertificateSHA256: strings.Repeat("a", 64)}
	if err := backend.RecordHello(context.Background(), p, "11111111-1111-4111-8111-111111111111", server.ProtocolVersion); err != nil {
		t.Fatalf("RecordHello: %v", err)
	}
	if recovery.ackCalls != 1 || recovery.ackWorker != "worker-01" {
		t.Fatalf("expected AckWorkerResolvedDeliveries once for worker-01, got calls=%d worker=%q", recovery.ackCalls, recovery.ackWorker)
	}
}

func setRuntimeJSONField(t *testing.T, path, field string, value any) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	doc[field] = value
	out, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, out, 0600); err != nil {
		t.Fatal(err)
	}
}

func TestConfigPlanAppliesDefaultLimitsPerField(t *testing.T) {
	dir := t.TempDir()
	paths := writeRuntimeFixture(t, dir)
	setRuntimeJSONField(t, paths.config, "max_concurrent_offers", 4)
	setRuntimeJSONField(t, paths.config, "hello_timeout_seconds", 0)
	setRuntimeJSONField(t, paths.config, "idle_timeout_seconds", 0)
	setRuntimeJSONField(t, paths.config, "max_sessions", 0)

	plan, err := CheckConfiguration(paths.config)
	if err != nil {
		t.Fatalf("single-field Limits override failed: %v", err)
	}
	defaults := server.DefaultLimits()
	if plan.Limits.MaxConcurrentOffers != 4 ||
		plan.Limits.HelloTimeout != defaults.HelloTimeout ||
		plan.Limits.IdleTimeout != defaults.IdleTimeout ||
		plan.Limits.MaxSessions != defaults.MaxSessions {
		t.Fatalf("unexpected merged limits: %+v (defaults %+v)", plan.Limits, defaults)
	}

	// Negative values must still fail closed.
	pathsBad := writeRuntimeFixture(t, t.TempDir())
	setRuntimeJSONField(t, pathsBad.config, "max_sessions", -1)
	if _, err := CheckConfiguration(pathsBad.config); ErrorCode(err) != "GATEWAY_DAEMON_LIMITS_INVALID" {
		t.Fatalf("negative max_sessions err=%v want GATEWAY_DAEMON_LIMITS_INVALID", err)
	}

	// Sanity check custom timeout still honored.
	pathsCustom := writeRuntimeFixture(t, t.TempDir())
	setRuntimeJSONField(t, pathsCustom.config, "hello_timeout_seconds", 25)
	plan2, err := CheckConfiguration(pathsCustom.config)
	if err != nil || plan2.Limits.HelloTimeout != 25*time.Second {
		t.Fatalf("custom hello timeout plan=%+v err=%v", plan2.Limits, err)
	}
}
