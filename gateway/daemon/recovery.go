package daemon

import (
	"context"
	"time"

	"crawler-platform/contracts/gateway/identity"
	redisstream "crawler-platform/contracts/gateway/redis"
	"crawler-platform/contracts/gateway/server"
	recoveryv1 "crawler-platform/contracts/gen/recovery/v1"
)

const (
	maxRecoveryPages        = 4096
	recoveryOfflineTimeout  = 5 * time.Second
)

type groupEnsurer interface {
	EnsureGroup(context.Context, ...string) error
}

type pendingRecovery interface {
	RecoverPendingDeliveries(context.Context, identity.Principal, string) (string, int, error)
}

// recoveryBackend completes connection admission before allowing the Gateway
// session to continue. Recovery is deliberately after the durable Hello
// commit and before any task offer. A recovery error closes the session and
// forces the Worker to reconnect, so missing transport handles fail closed.
type recoveryBackend struct {
	server.Backend
	presence server.PresenceBackend
	group    groupEnsurer
	recovery pendingRecovery
	maxPages int
}

func newRecoveryBackend(inner server.Backend, group groupEnsurer, recovery pendingRecovery) (*recoveryBackend, error) {
	return newRecoveryBackendWithLimit(inner, group, recovery, maxRecoveryPages)
}

func newRecoveryBackendWithLimit(inner server.Backend, group groupEnsurer, recovery pendingRecovery, maxPages int) (*recoveryBackend, error) {
	if inner == nil || group == nil || recovery == nil || maxPages < 1 {
		return nil, fail("GATEWAY_DAEMON_RECOVERY_CONFIG_INVALID")
	}
	presence, ok := inner.(server.PresenceBackend)
	if !ok {
		return nil, fail("GATEWAY_DAEMON_PRESENCE_BACKEND_REQUIRED")
	}
	return &recoveryBackend{Backend: inner, presence: presence, group: group, recovery: recovery, maxPages: maxPages}, nil
}

func (b *recoveryBackend) MarkWorkerHeartbeat(ctx context.Context, p identity.Principal, connectionID string, seq uint64) error {
	return b.presence.MarkWorkerHeartbeat(ctx, p, connectionID, seq)
}

func (b *recoveryBackend) MarkWorkerOffline(ctx context.Context, workerID, connectionID string) error {
	return b.presence.MarkWorkerOffline(ctx, workerID, connectionID)
}

var _ server.PresenceBackend = (*recoveryBackend)(nil)

func (b *recoveryBackend) RebindArchive(ctx context.Context, p identity.Principal, request *recoveryv1.RebindRequest) (*recoveryv1.RebindResponse, error) {
	archive, ok := b.Backend.(server.ArchiveBackend)
	if !ok || archive == nil {
		return nil, fail("GATEWAY_DAEMON_ARCHIVE_BACKEND_REQUIRED")
	}
	return archive.RebindArchive(ctx, p, request)
}

func (b *recoveryBackend) RecordHello(ctx context.Context, p identity.Principal, connectionID, protocol string) error {
	if err := b.Backend.RecordHello(ctx, p, connectionID, protocol); err != nil {
		return err
	}
	rollbackOffline := func() {
		offlineCtx, cancel := context.WithTimeout(context.Background(), recoveryOfflineTimeout)
		defer cancel()
		_ = b.presence.MarkWorkerOffline(offlineCtx, p.WorkerID, connectionID)
	}
	if err := b.group.EnsureGroup(ctx, p.WorkerID); err != nil {
		rollbackOffline()
		return fail(stableOr("GATEWAY_DAEMON_RECOVERY_GROUP_FAILED", err))
	}
	cursor := redisstream.PendingStart
	for page := 0; page < b.maxPages; page++ {
		next, _, err := b.recovery.RecoverPendingDeliveries(ctx, p, cursor)
		if err != nil {
			rollbackOffline()
			return fail("GATEWAY_DAEMON_RECOVERY_FAILED")
		}
		if next == "" || next == redisstream.PendingStart {
			if cleaner, ok := b.recovery.(interface {
				AckWorkerResolvedDeliveries(context.Context, identity.Principal) (int, error)
			}); ok {
				_, _ = cleaner.AckWorkerResolvedDeliveries(ctx, p)
			}
			return nil
		}
		if next == cursor {
			rollbackOffline()
			return fail("GATEWAY_DAEMON_RECOVERY_CURSOR_STALLED")
		}
		cursor = next
	}
	rollbackOffline()
	return fail("GATEWAY_DAEMON_RECOVERY_PAGE_LIMIT")
}

func stableOr(fallback string, err error) string {
	code := ErrorCode(err)
	if code == "GATEWAY_DAEMON_INTERNAL_ERROR" {
		return fallback
	}
	return code
}
