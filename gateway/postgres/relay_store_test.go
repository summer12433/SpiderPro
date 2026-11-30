package postgres

import (
	"context"
	"testing"
	"time"

	redisstream "crawler-platform/contracts/gateway/redis"
)

func TestNativeOutboxRelayClaimCommitAndPublicationMark(t *testing.T) {
	f := native(t)
	o := f.assignment(t, "native-relay-claim")
	store, err := NewRelayStore(f.pool)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	claimed, err := store.Claim(ctx, 256, 30*time.Second)
	if err != nil || len(claimed) == 0 {
		t.Fatalf("claimed=%d err=%v", len(claimed), err)
	}
	var message redisstream.RelayMessage
	for _, candidate := range claimed {
		if candidate.DispatchID == o.Envelope.DispatchId {
			message = candidate
		} else if marked, markErr := store.MarkPublished(ctx, candidate.DispatchID, candidate.ClaimID); markErr != nil || !marked {
			t.Fatalf("drain unrelated claim marked=%v err=%v", marked, markErr)
		}
	}
	if message.DispatchID == "" {
		t.Fatal("target assignment was not claimed")
	}
	if message.DispatchID != o.Envelope.DispatchId || message.ClaimID == "" || message.PublicationAttempts != 1 || len(message.Payload) == 0 {
		t.Fatalf("unexpected relay projection=%+v", message)
	}
	// Claim is committed before returning: a second transaction sees the
	// claim and cannot publish the same Outbox row concurrently.
	second, err := store.Claim(ctx, 8, 30*time.Second)
	if err != nil || len(second) != 0 {
		t.Fatalf("claim lease not visible second=%+v err=%v", second, err)
	}
	marked, err := store.MarkPublished(ctx, message.DispatchID, message.ClaimID)
	if err != nil || !marked {
		t.Fatalf("mark published=%v err=%v", marked, err)
	}
	third, err := store.Claim(ctx, 8, 30*time.Second)
	if err != nil || len(third) != 0 {
		t.Fatalf("published outbox was reclaimed third=%+v err=%v", third, err)
	}
	var published bool
	if err := f.pool.QueryRow(ctx, `SELECT published_at IS NOT NULL FROM crawler.outbox_messages WHERE dispatch_id=$1`, o.Envelope.DispatchId).Scan(&published); err != nil || !published {
		t.Fatalf("published bit missing err=%v", err)
	}
}

func TestNativeOutboxRelayReleaseAllowsSafeRetryWithStableDispatch(t *testing.T) {
	f := native(t)
	o := f.assignment(t, "native-relay-release")
	store, err := NewRelayStore(f.pool)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	firstClaim, err := store.Claim(ctx, 256, 30*time.Second)
	if err != nil || len(firstClaim) == 0 {
		t.Fatalf("first claim count=%d err=%v", len(firstClaim), err)
	}
	var first redisstream.RelayMessage
	for _, candidate := range firstClaim {
		if candidate.DispatchID == o.Envelope.DispatchId {
			first = candidate
		} else if marked, markErr := store.MarkPublished(ctx, candidate.DispatchID, candidate.ClaimID); markErr != nil || !marked {
			t.Fatalf("drain unrelated claim marked=%v err=%v", marked, markErr)
		}
	}
	if first.DispatchID == "" {
		t.Fatal("target assignment was not claimed")
	}
	if released, err := store.ReleaseClaim(ctx, first.DispatchID, first.ClaimID); err != nil || !released {
		t.Fatalf("release=%v err=%v", released, err)
	}
	second, err := store.Claim(ctx, 1, 30*time.Second)
	if err != nil || len(second) != 1 {
		t.Fatalf("retry claim=%+v err=%v", second, err)
	}
	if second[0].DispatchID != o.Envelope.DispatchId || second[0].PublicationAttempts != 2 || second[0].ClaimID == first.ClaimID {
		t.Fatalf("retry changed identity or attempt=%+v first=%+v", second[0], first)
	}
	if marked, err := store.MarkPublished(ctx, second[0].DispatchID, second[0].ClaimID); err != nil || !marked {
		t.Fatalf("retry mark=%v err=%v", marked, err)
	}
}

func TestNativeRelayPurgeRemovesOnlyProvenGarbageClaims(t *testing.T) {
	f := native(t)
	garbage := f.assignment(t, "native-relay-purge-garbage")
	live := f.assignment(t, "native-relay-purge-live")
	store, err := NewRelayStore(f.pool)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	garbageClaim, _ := uuid()
	liveClaim, _ := uuid()
	if _, err := f.pool.Exec(ctx, `UPDATE crawler.outbox_messages SET published_at=clock_timestamp() WHERE dispatch_id=$1`, garbage.Envelope.DispatchId); err != nil {
		t.Fatal("garbage fixture publish failed")
	}
	for _, item := range []struct{ dispatch, claim string }{
		{garbage.Envelope.DispatchId, garbageClaim}, {live.Envelope.DispatchId, liveClaim},
	} {
		if _, err := f.pool.Exec(ctx, `INSERT INTO crawler.outbox_relay_claims(dispatch_id,claim_id,claimed_at,lease_expires_at)
 VALUES($1,$2,clock_timestamp()-interval '2 minutes',clock_timestamp()-interval '1 minute')`, item.dispatch, item.claim); err != nil {
			t.Fatal("claim fixture failed")
		}
	}
	count, err := store.PurgeStaleClaims(ctx, 10)
	if err != nil || count != 1 {
		t.Fatalf("purge count=%d err=%v", count, err)
	}
	var garbageClaims, liveClaims int
	if err := f.pool.QueryRow(ctx, `SELECT
 (SELECT count(*) FROM crawler.outbox_relay_claims WHERE dispatch_id=$1),
 (SELECT count(*) FROM crawler.outbox_relay_claims WHERE dispatch_id=$2)`, garbage.Envelope.DispatchId, live.Envelope.DispatchId).Scan(&garbageClaims, &liveClaims); err != nil {
		t.Fatal(err)
	}
	if garbageClaims != 0 || liveClaims != 1 {
		t.Fatalf("purge touched wrong claims garbage=%d live=%d", garbageClaims, liveClaims)
	}
}
