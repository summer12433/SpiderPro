package postgres

import (
	"context"
	"io"
	"testing"
	"time"

	"crawler-platform/contracts/gateway/identity"
	"crawler-platform/contracts/gateway/server"
	gw "crawler-platform/contracts/gen/gateway/v1"
	"google.golang.org/protobuf/proto"
)

func TestNativeHelloReceiptFollowsSessionAndAuditCommit(t *testing.T) {
	f := native(t)
	_ = f.stream(t)
	var sessions, audits int
	err := f.pool.QueryRow(context.Background(), `SELECT
        (SELECT count(*) FROM crawler.worker_sessions WHERE worker_id=$1),
        (SELECT count(*) FROM crawler.audit_events WHERE worker_id=$1 AND action='worker.hello.accepted')`, f.principal.WorkerID).Scan(&sessions, &audits)
	if err != nil || sessions != 1 || audits != 1 {
		t.Fatal("Hello preceded durable session/audit")
	}
}

func TestNativeWorkerPresenceTracksHeartbeatAndConnectionClose(t *testing.T) {
	f := native(t)
	s := f.stream(t)
	ctx := context.Background()
	var connectionID, state string
	var seq int64
	if err := f.pool.QueryRow(ctx, `SELECT connection_id::text,state,heartbeat_seq
 FROM crawler.worker_presence WHERE worker_id=$1`, f.principal.WorkerID).Scan(&connectionID, &state, &seq); err != nil {
		t.Fatal("online presence row missing")
	}
	if state != "ONLINE" || seq != 0 || connectionID == "" {
		t.Fatalf("unexpected online presence state=%s seq=%d connection=%s", state, seq, connectionID)
	}
	if err := s.Send(&gw.WorkerFrame{Body: &gw.WorkerFrame_Heartbeat{Heartbeat: &gw.Heartbeat{Seq: proto.Uint64(0)}}}); err != nil {
		t.Fatal("heartbeat send failed")
	}
	if frame, err := s.Recv(); err != nil || frame.GetHeartbeatAck() == nil {
		t.Fatalf("heartbeat ack failed frame=%v err=%v", frame, err)
	}
	if err := f.pool.QueryRow(ctx, `SELECT state,heartbeat_seq FROM crawler.worker_presence WHERE worker_id=$1`, f.principal.WorkerID).Scan(&state, &seq); err != nil || state != "ONLINE" || seq != 0 {
		t.Fatalf("heartbeat did not persist state=%s seq=%d err=%v", state, seq, err)
	}
	if err := s.CloseSend(); err != nil {
		t.Fatal("stream close failed")
	}
	if _, err := s.Recv(); err != io.EOF {
		t.Fatalf("stream did not close cleanly: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		if err := f.pool.QueryRow(ctx, `SELECT state FROM crawler.worker_presence WHERE worker_id=$1`, f.principal.WorkerID).Scan(&state); err != nil {
			t.Fatal("presence state query failed")
		}
		if state == "OFFLINE" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("connection close did not persist OFFLINE, state=%s", state)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestNativeWorkerPresenceReaperClosesStaleConnection(t *testing.T) {
	f := native(t)
	s := f.stream(t)
	ctx := context.Background()
	if _, err := f.pool.Exec(ctx, `UPDATE crawler.worker_presence
 SET last_heartbeat_at=clock_timestamp()-interval '10 minutes'
 WHERE worker_id=$1`, f.principal.WorkerID); err != nil {
		t.Fatal("stale presence fixture failed")
	}
	count, err := f.backend.ReapStaleWorkersOffline(ctx, time.Minute)
	if err != nil || count != 1 {
		t.Fatalf("stale presence was not reaped count=%d err=%v", count, err)
	}
	var state string
	if err := f.pool.QueryRow(ctx, `SELECT state FROM crawler.worker_presence WHERE worker_id=$1`, f.principal.WorkerID).Scan(&state); err != nil || state != "OFFLINE" {
		t.Fatalf("stale presence state=%s err=%v", state, err)
	}
	_ = s.CloseSend()
	_, _ = s.Recv()
}

func TestNativeHelloAndSnapshotCommitFailureRollBackAndRetainLivePins(t *testing.T) {
	f := native(t)
	ctx := context.Background()
	var before int
	if err := f.pool.QueryRow(ctx, `SELECT count(*) FROM crawler.audit_events WHERE action IN ('worker.hello.accepted','worker.identity.snapshot_refreshed')`).Scan(&before); err != nil {
		t.Fatal("audit fixture failed")
	}
	_, err := f.pool.Exec(ctx, `CREATE FUNCTION crawler.fixture_fail_identity_commit() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN IF NEW.action IN ('worker.hello.accepted','worker.identity.snapshot_refreshed') THEN
    RAISE EXCEPTION USING ERRCODE='23514',MESSAGE='synthetic identity commit failure'; END IF; RETURN NEW; END $$;
    CREATE CONSTRAINT TRIGGER fixture_fail_identity_commit AFTER INSERT ON crawler.audit_events
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION crawler.fixture_fail_identity_commit()`)
	if err != nil {
		t.Fatal("commit failure fixture failed")
	}
	t.Cleanup(func() {
		_, _ = f.pool.Exec(ctx, `DROP TRIGGER fixture_fail_identity_commit ON crawler.audit_events; DROP FUNCTION crawler.fixture_fail_identity_commit()`)
	})
	id, _ := uuid()
	if err = f.backend.RecordHello(ctx, f.principal, id, server.ProtocolVersion); err == nil {
		t.Fatal("Hello commit failure acknowledged")
	}
	var count int
	err = f.pool.QueryRow(ctx, `SELECT count(*) FROM crawler.worker_sessions WHERE connection_id=$1`, id).Scan(&count)
	if err != nil || count != 0 {
		t.Fatal("failed Hello retained session")
	}
	auth, _ := identity.NewAuthenticator(f.principal.TrustDomain, map[string][]string{f.principal.WorkerID: {f.principal.CertificateSHA256}})
	state, err := identityPrincipalState(f.client)
	if err != nil {
		t.Fatal("synthetic certificate failed")
	}
	if _, err = f.pool.Exec(ctx, `UPDATE crawler.worker_certificates SET revoked_at=clock_timestamp() WHERE certificate_sha256=$1`, f.principal.CertificateSHA256); err != nil {
		t.Fatal("fixture revoke failed")
	}
	if err = f.backend.RefreshAuthenticator(ctx, auth); err == nil {
		t.Fatal("snapshot COMMIT failure acknowledged")
	}
	if _, err = auth.AuthenticateTLSState(state); err != nil {
		t.Fatal("failed snapshot commit mutated live pins")
	}
	err = f.pool.QueryRow(ctx, `SELECT count(*) FROM crawler.audit_events WHERE action IN ('worker.hello.accepted','worker.identity.snapshot_refreshed')`).Scan(&count)
	if err != nil || count != before {
		t.Fatal("failed identity transaction retained audit")
	}
}

func TestNativeRevokedAndExpiredCertificatesCannotRecordHello(t *testing.T) {
	f := native(t)
	ctx := context.Background()
	for _, mode := range []string{"revoked", "expired"} {
		if mode == "expired" {
			f = native(t)
		}
		if mode == "revoked" {
			if _, err := f.pool.Exec(ctx, `UPDATE crawler.worker_certificates SET revoked_at=clock_timestamp() WHERE certificate_sha256=$1`, f.principal.CertificateSHA256); err != nil {
				t.Fatal("revocation fixture failed")
			}
		} else {
			// Immutable registration: insert a distinct, already-expired pin;
			// never alter validity of a live certificate in place.
			f.principal.CertificateSHA256 = digest([]byte("synthetic-expired-hello-pin"))
			if _, err := f.pool.Exec(ctx, `INSERT INTO crawler.worker_certificates(certificate_sha256,worker_id,not_before,not_after,registered_by)
            VALUES($1,$2,clock_timestamp()-interval '2 hours',clock_timestamp()-interval '1 hour','fixture')`, f.principal.CertificateSHA256, f.principal.WorkerID); err != nil {
				t.Fatal("expiry fixture failed")
			}
		}
		id, _ := uuid()
		c, cancel := context.WithTimeout(ctx, 3*time.Second)
		err := f.backend.RecordHello(c, f.principal, id, server.ProtocolVersion)
		cancel()
		expectCode(t, err, "PG_WORKER_UNAUTHORIZED")
		var count int
		if err := f.pool.QueryRow(ctx, `SELECT count(*) FROM crawler.worker_sessions WHERE connection_id=$1`, id).Scan(&count); err != nil || count != 0 {
			t.Fatal("unauthorized Hello wrote a session")
		}
	}
}
