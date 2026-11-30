package postgres

import (
	"context"
	"testing"
	"time"

	"crawler-platform/contracts/gateway/server"
	v2 "crawler-platform/contracts/gen/agent/v2"
	recovery "crawler-platform/contracts/gen/recovery/v1"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"
)

func archiveRequest(o *v2.MasterTaskMessage, m *v2.WorkerTaskMessage) *recovery.RebindRequest {
	e := o.Envelope
	return &recovery.RebindRequest{WorkerId: e.WorkerId, RunId: e.RunId, AttemptId: e.AttemptId, DispatchId: e.DispatchId,
		FencingGeneration: e.GetFencingGeneration(), TokenSha256: digest([]byte(e.LeaseToken)), TerminalMessageId: m.Envelope.MessageId}
}

func TestNativeArchiveRebindUsesRestrictedRoleAndOriginalBinding(t *testing.T) {
	f := native(t)
	o := prepareStartedAttempt(t, f, "archive-role")
	m := terminalMessage(acceptedMessage(o), &v2.TerminalReport{Status: v2.TerminalStatus_SUCCEEDED, ExitCode: proto.Int64(0)})
	ctx := context.Background()
	if _, err := f.backend.CommitTerminal(ctx, f.principal, m); err != nil {
		t.Fatal(err)
	}
	b, err := New(rolePool(t, f, "crawler_gateway"), f.source, f.backend.validate)
	if err != nil {
		t.Fatal(err)
	}
	request := archiveRequest(o, m)
	for i := 0; i < 2; i++ {
		result, err := b.RebindArchive(ctx, f.principal, request)
		if err != nil || result == nil || result.Envelope.LeaseToken != o.Envelope.LeaseToken || result.TerminalCommitted.ReportMessageId != m.Envelope.MessageId || result.TerminalCommitted.Status != v2.TerminalStatus_SUCCEEDED {
			t.Fatalf("archive rebind failed: %v", err)
		}
	}
	var audits, resolutions int
	var state string
	if f.pool.QueryRow(ctx, `SELECT r.state,(SELECT count(*) FROM crawler.dispatch_resolutions WHERE dispatch_id=$1),(SELECT count(*) FROM crawler.audit_events WHERE dispatch_id=$1 AND action='dispatch.outbox.replayed' AND outcome='duplicate') FROM crawler.runs r WHERE run_id=$2`, o.Envelope.DispatchId, o.Envelope.RunId).Scan(&state, &resolutions, &audits) != nil || state != "SUCCEEDED" || resolutions != 1 || audits != 2 {
		t.Fatal("archive modified terminal or missed audit")
	}
	if len(f.source.queue) != 0 || len(b.PendingDeliveries(o.Envelope.DispatchId)) != 0 {
		t.Fatal("archive emitted an offer/delivery")
	}
	// Existing archive data API must accept original-attempt new records and
	// stable duplicate replay after resolution; it never rewrites terminal.
	data := dataBatchMessage(o, v2.StreamKind_STDOUT, 0, []byte("archive-original"), nil)
	for i := 0; i < 2; i++ {
		ack, err := b.CommitDataBatch(ctx, f.principal, data)
		if err != nil || ack.AckThrough == nil || *ack.AckThrough != 0 {
			t.Fatalf("post-terminal archive append: %v", err)
		}
	}
	var records int
	if f.pool.QueryRow(ctx, `SELECT count(*) FROM crawler.stream_records WHERE dispatch_id=$1`, o.Envelope.DispatchId).Scan(&records) != nil || records != 1 {
		t.Fatal("archive duplicate records")
	}
}

func TestNativeArchiveRejectsWrongBindingUnresolvedAndRevoked(t *testing.T) {
	f := native(t)
	o := prepareStartedAttempt(t, f, "archive-reject")
	m := terminalMessage(acceptedMessage(o), &v2.TerminalReport{Status: v2.TerminalStatus_SUCCEEDED, ExitCode: proto.Int64(0)})
	ctx := context.Background()
	r := archiveRequest(o, m)
	_, err := f.backend.RebindArchive(ctx, f.principal, r)
	expectCode(t, err, "PG_ARCHIVE_NOT_TERMINAL")
	if _, err = f.backend.CommitTerminal(ctx, f.principal, m); err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"worker", "run", "attempt", "dispatch", "generation", "hash", "message", "zero", "unknown"} {
		t.Run(field, func(t *testing.T) {
			bad := proto.Clone(r).(*recovery.RebindRequest)
			switch field {
			case "worker":
				bad.WorkerId = "other-worker"
			case "run":
				bad.RunId, _ = uuid()
			case "attempt":
				bad.AttemptId, _ = uuid()
			case "dispatch":
				bad.DispatchId, _ = uuid()
			case "generation":
				bad.FencingGeneration++
			case "hash":
				bad.TokenSha256 = digest([]byte("wrong-archive-hash"))
			case "message":
				bad.TerminalMessageId, _ = uuid()
			case "zero":
				bad.FencingGeneration = 0
			case "unknown":
				bad.ProtoReflect().SetUnknown([]byte{0x78, 0x01})
			}
			if response, err := f.backend.RebindArchive(ctx, f.principal, bad); err == nil || response != nil {
				t.Fatal("invalid archive request authorized")
			}
		})
	}
	if _, err = f.pool.Exec(ctx, `UPDATE crawler.worker_certificates SET revoked_at=clock_timestamp() WHERE certificate_sha256=$1`, f.principal.CertificateSHA256); err != nil {
		t.Fatal(err)
	}
	_, err = f.backend.RebindArchive(ctx, f.principal, r)
	expectCode(t, err, "PG_WORKER_UNAUTHORIZED")
}

func TestNativeArchiveWindowAndExpiredLease(t *testing.T) {
	f := native(t)
	o := prepareStartedAttempt(t, f, "archive-window")
	m := terminalMessage(acceptedMessage(o), &v2.TerminalReport{Status: v2.TerminalStatus_SUCCEEDED, ExitCode: proto.Int64(0)})
	ctx := context.Background()
	if _, err := f.backend.CommitTerminal(ctx, f.principal, m); err != nil {
		t.Fatal(err)
	}
	r := archiveRequest(o, m)
	// Owned-fixture-only historical image seeding: production tables remain
	// immutable. One private transaction restores triggers before commit; any
	// failure rolls back the entire seed, including the trigger changes.
	tx, err := f.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollback(tx)
	if _, err = tx.Exec(ctx, `ALTER TABLE crawler.run_attempts DISABLE TRIGGER USER`); err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec(ctx, `UPDATE crawler.run_attempts SET lease_expires_at=clock_timestamp()-interval '1 minute' WHERE attempt_id=$1`, o.Envelope.AttemptId); err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec(ctx, `ALTER TABLE crawler.run_attempts ENABLE TRIGGER USER`); err != nil {
		t.Fatal(err)
	}
	// Commit only this isolated test's expired lease image; no live server
	// clock/config is changed. All resources are the owned local PG fixture.
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if response, err := f.backend.RebindArchive(ctx, f.principal, r); err != nil || response == nil {
		t.Fatalf("expired execution lease incorrectly blocked archive: %v", err)
	}
	seedArchiveCommitTime(t, f, o.Envelope.DispatchId, time.Now().Add(-25*time.Hour))
	_, err = f.backend.RebindArchive(ctx, f.principal, r)
	expectCode(t, err, "PG_ARCHIVE_WINDOW_EXPIRED")
	seedArchiveCommitTime(t, f, o.Envelope.DispatchId, time.Now().Add(time.Hour))
	_, err = f.backend.RebindArchive(ctx, f.principal, r)
	expectCode(t, err, "PG_ARCHIVE_WINDOW_EXPIRED")
}

func seedArchiveCommitTime(t *testing.T, f *fixture, id string, when time.Time) {
	t.Helper()
	ctx := context.Background()
	tx, err := f.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer rollback(tx)
	if _, err = tx.Exec(ctx, `ALTER TABLE crawler.dispatch_resolutions DISABLE TRIGGER USER`); err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec(ctx, `UPDATE crawler.dispatch_resolutions SET committed_at=$2 WHERE dispatch_id=$1`, id, when); err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec(ctx, `ALTER TABLE crawler.dispatch_resolutions ENABLE TRIGGER USER`); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

var _ server.ArchiveBackend = (*Backend)(nil)
