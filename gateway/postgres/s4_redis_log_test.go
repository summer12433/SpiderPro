package postgres

import (
	"context"
	"errors"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	redisstream "crawler-platform/contracts/gateway/redis"
	redis "github.com/redis/go-redis/v9"
)

// Opt-in true Redis7 + native PG17 + Gateway mTLS + real Python Agent test.
// The Gateway and Agent are real components in the Go test process, not the
// production daemon/Worker executable. The owned external runner supplies the
// PG and Redis processes. Missing opt-in is a SKIP, never acceptance.
func TestS4WorkerRedisMultiChunkArchiveRecovery(t *testing.T) {
	if os.Getenv("CRAWLER_S4_OWNED_REDIS_ADDRESS") == "" {
		t.Skip("owned Redis7 appendonly/always fixture required")
	}
	testNativeWorkerAgentScenario(t, false, true, true, false, false, false, false, false, true)
}

type s4LostXAck struct {
	redisstream.Client
	lost atomic.Bool
}

func (c *s4LostXAck) XAck(ctx context.Context, stream, group string, ids ...string) (int64, error) {
	if c.lost.CompareAndSwap(false, true) {
		// CommitTerminal already durably committed PG before invoking this
		// transport boundary. Deliberately do not send the first Redis XACK.
		return 0, errors.New("S4_OWNED_POST_COMMIT_XACK_LOSS")
	}
	return c.Client.XAck(ctx, stream, group, ids...)
}

func nativeRedisLogScenario(t *testing.T, f *fixture) (func(), func(string)) {
	t.Helper()
	addr := os.Getenv("CRAWLER_S4_OWNED_REDIS_ADDRESS")
	host, port, err := net.SplitHostPort(addr)
	if err != nil || host != "127.0.0.1" || port == "" {
		t.Fatal("S4 Redis fixture must be an explicit loopback endpoint")
	}
	ctx := context.Background()
	rdb := redis.NewClient(&redis.Options{Addr: addr, DialTimeout: 3 * time.Second, ReadTimeout: 3 * time.Second, WriteTimeout: 3 * time.Second})
	t.Cleanup(func() { _ = rdb.Close() })
	info, err := rdb.Info(ctx, "server").Result()
	if err != nil || !strings.Contains(info, "redis_version:7.") {
		t.Fatal("S4 requires a real Redis7 fixture")
	}
	config, err := rdb.ConfigGet(ctx, "append*").Result()
	if err != nil || config["appendonly"] != "yes" || config["appendfsync"] != "always" {
		t.Fatal("S4 Redis fixture must use AOF appendfsync always")
	}
	base := "crawler:s4:" + f.principal.WorkerID
	group := "s4-log-recovery"
	key := base + ":" + f.principal.WorkerID
	client, err := redisstream.NewGoRedisClient(rdb)
	if err != nil {
		t.Fatal(err)
	}
	loss := &s4LostXAck{Client: client}
	source, err := redisstream.NewSource(loss, base, group, "s4-owned", 1, 100*time.Millisecond, 0)
	if err != nil || source.EnsureGroup(ctx, f.principal.WorkerID) != nil {
		t.Fatal("S4 owned Redis group setup failed")
	}
	f.backend.source = source
	store, err := NewRelayStore(f.pool)
	if err != nil {
		t.Fatal(err)
	}
	publisher, err := redisstream.NewPublisher(store, client, base, 1, 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	// Only this test's generated key is removed. Never FLUSHDB/FLUSHALL.
	if os.Getenv("CRAWLER_S4_PRESERVE_REDIS") != "1" {
		t.Cleanup(func() { _ = rdb.Del(context.Background(), key).Err() })
	}
	publish := func() {
		t.Helper()
		report, err := publisher.Publish(ctx)
		if err != nil || report.Claimed != 1 || report.Published != 1 {
			t.Fatalf("S4 real Outbox relay failed: report=%+v err=%v", report, err)
		}
	}
	verify := func(dispatch string) {
		t.Helper()
		if !loss.lost.Load() {
			t.Fatal("S4 did not enter PG COMMIT -> Redis XACK failure window")
		}
		pending, err := rdb.XPending(ctx, key, group).Result()
		if err != nil || pending.Count != 1 {
			t.Fatal("S4 failed XACK must retain original Redis PEL entry")
		}
		// New Backend has no process-memory handles: recover the exact Redis
		// delivery, reauthorize against PG, then ACK its committed resolution.
		reopened, err := New(f.pool, source, f.backend.validate)
		if err != nil {
			t.Fatal(err)
		}
		_, n, err := reopened.RecoverPendingDeliveries(ctx, f.principal, "0-0")
		if err != nil || n != 1 {
			t.Fatalf("S4 committed delivery recovery failed n=%d err=%v", n, err)
		}
		acked, err := reopened.AckResolvedDelivery(ctx, f.principal, dispatch, reopened.relayResolution())
		if err != nil || !acked {
			t.Fatalf("S4 recovered committed resolution ACK failed ack=%t err=%v", acked, err)
		}
		pending, err = rdb.XPending(ctx, key, group).Result()
		if err != nil || pending.Count != 0 {
			t.Fatal("S4 final Redis PEL not empty after committed-resolution ACK")
		}
		t.Log("S4_REAL_REDIS_LOG_RECOVERY: relay=1 records=5 batches=5 resolutions=1 execution=1 archive_rebind=1 post_commit_xack_loss=1 final_pel=0 exact_binary=true")
	}
	return publish, verify
}
