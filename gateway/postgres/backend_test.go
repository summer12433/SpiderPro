package postgres

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"crawler-platform/contracts/gateway/identity"
	"crawler-platform/contracts/gateway/server"
	v2 "crawler-platform/contracts/gen/agent/v2"
	gw "crawler-platform/contracts/gen/gateway/v1"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type source struct{ queue chan string }

func (s *source) Next(ctx context.Context, worker string) (string, error) {
	select {
	case id := <-s.queue:
		return id, nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

type fixture struct {
	pool                *pgxpool.Pool
	backend             *Backend
	source              *source
	principal           identity.Principal
	client, certificate tls.Certificate
	roots               *x509.CertPool
}

// The native fixture is freshly migrated by the parent harness. Read the same
// repository snapshot rather than pinning an obsolete schema revision here.
func migrationRevision(directory string) (int, error) {
	var manifest struct {
		Schema      string `json:"schema"`
		SchemaName  string `json:"schema_name"`
		TargetMajor int    `json:"target_major"`
		Revisions   []struct {
			Version int    `json:"version"`
			Name    string `json:"name"`
			File    string `json:"file"`
			SHA256  string `json:"sha256"`
		} `json:"revisions"`
	}
	raw, err := os.ReadFile(filepath.Join(directory, "manifest.json"))
	if err != nil || len(raw) > 256*1024 || json.Unmarshal(raw, &manifest) != nil || manifest.Schema != "crawler.pg-migrations.v1" || manifest.SchemaName != "crawler" || manifest.TargetMajor != 17 || len(manifest.Revisions) < 21 || len(manifest.Revisions) > 256 {
		return 0, errors.New("fixture migration manifest invalid")
	}
	for index, row := range manifest.Revisions {
		if row.Version != index+1 || row.Name == "" || row.File != fmt.Sprintf("%04d_%s.sql", index+1, row.Name) || filepath.Base(row.File) != row.File {
			return 0, errors.New("fixture migration sequence invalid")
		}
		data, err := os.ReadFile(filepath.Join(directory, row.File))
		if err != nil || len(data) == 0 || len(data) > 2*1024*1024 || digest(data) != row.SHA256 {
			return 0, errors.New("fixture migration checksum invalid")
		}
	}
	files, err := filepath.Glob(filepath.Join(directory, "*.sql"))
	if err != nil || len(files) != len(manifest.Revisions) {
		return 0, errors.New("fixture unregistered migration")
	}
	return len(manifest.Revisions), nil
}

func TestRepositoryMigrationRevision(t *testing.T) {
	for _, count := range []int{21, 22, 23} {
		directory := t.TempDir()
		rows := make([]map[string]any, count)
		for i := range rows {
			name := fmt.Sprintf("%04d_fixture.sql", i+1)
			data := []byte("SELECT 1;\n")
			if err := os.WriteFile(filepath.Join(directory, name), data, 0600); err != nil {
				t.Fatal(err)
			}
			rows[i] = map[string]any{"version": i + 1, "name": "fixture", "file": name, "sha256": digest(data)}
		}
		raw, _ := json.Marshal(map[string]any{"schema": "crawler.pg-migrations.v1", "schema_name": "crawler", "target_major": 17, "revisions": rows})
		if err := os.WriteFile(filepath.Join(directory, "manifest.json"), raw, 0600); err != nil {
			t.Fatal(err)
		}
		if got, err := migrationRevision(directory); err != nil || got != count {
			t.Fatalf("revision %d rejected: %v", count, err)
		}
		if err := os.WriteFile(filepath.Join(directory, "0001_fixture.sql"), []byte("SELECT 2;\n"), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := migrationRevision(directory); err == nil {
			t.Fatal("tampered migration accepted")
		}
	}
}

func native(t *testing.T) *fixture {
	t.Helper()
	raw := os.Getenv("CRAWLER_OWNED_PG_FIXTURE")
	if raw == "" {
		t.Skip("opt-in owned local PG17 helper required")
	}
	var c struct {
		Host                                                           string
		Port                                                           int
		Database, User, Password, Tag, DataDirectory, SystemIdentifier string
	}
	// Explicit field names match the private parent-to-child environment value.
	var fields map[string]json.RawMessage
	if json.Unmarshal([]byte(raw), &fields) != nil {
		t.Fatal("test config invalid")
	}
	for name, target := range map[string]*string{"host": &c.Host, "database": &c.Database, "user": &c.User, "password": &c.Password, "tag": &c.Tag, "data_directory": &c.DataDirectory, "system_identifier": &c.SystemIdentifier} {
		if json.Unmarshal(fields[name], target) != nil {
			t.Fatal("test config missing field")
		}
	}
	_ = json.Unmarshal(fields["port"], &c.Port)
	code, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal("workspace resolution failed")
	}
	base := filepath.Join(code, ".cache", "native-pg-sessions")
	rel, err := filepath.Rel(base, c.DataDirectory)
	if err != nil || rel == "." || strings.HasPrefix(rel, "..") || c.Host != "127.0.0.1" || c.Port < 16384 || c.Port > 65535 || c.Database != "crawler_native_utf8" || c.User != "crawler_native_probe" || !strings.HasPrefix(c.Tag, "native-") || c.Password == "" {
		t.Fatal("test config not a fresh loopback fixture")
	}
	config, err := pgxpool.ParseConfig("host=127.0.0.1 sslmode=disable")
	if err != nil {
		t.Fatal("test pool config failed")
	}
	config.ConnConfig.Port = uint16(c.Port)
	config.ConnConfig.Database = c.Database
	config.ConnConfig.User = c.User
	config.ConnConfig.Password = c.Password
	config.ConnConfig.ConnectTimeout = 3 * time.Second
	config.MaxConns = 4
	config.ConnConfig.RuntimeParams = map[string]string{"application_name": "crawler-owned-gateway-test", "client_encoding": "UTF8"}
	pool, err := pgxpool.NewWithConfig(context.Background(), config)
	if err != nil {
		t.Fatal("test pool failed")
	}
	t.Cleanup(pool.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var tag, system, address string
	var port, version, revision int
	err = pool.QueryRow(ctx, `SELECT current_setting('cluster_name'),system_identifier::text,host(inet_server_addr()),inet_server_port(),
 current_setting('server_version_num')::int,(SELECT max(version) FROM crawler_meta.schema_migrations) FROM pg_control_system()`).Scan(&tag, &system, &address, &port, &version, &revision)
	expectedRevision, migrationErr := migrationRevision(filepath.Join(code, "migrations"))
	if err != nil || migrationErr != nil || tag != c.Tag || system != c.SystemIdentifier || address != "127.0.0.1" || port != c.Port || version/10000 != 17 || revision != expectedRevision {
		t.Fatal("owned cluster identity/schema check failed")
	}
	ca, key, roots := pki(t)
	client := leaf(t, ca, key, "", false)
	id, _ := uuid()
	worker := "pg-" + id[:8]
	client = leaf(t, ca, key, worker, false)
	certificate := leaf(t, ca, key, "", true)
	hash := digest(client.Certificate[0])
	p := identity.Principal{WorkerID: worker, TrustDomain: "workers.example.invalid", CertificateSHA256: hash}
	_, err = pool.Exec(ctx, `INSERT INTO crawler.workers(worker_id,trust_domain,status,created_by) VALUES($1,$2,'ACTIVE','fixture')`, worker, p.TrustDomain)
	if err != nil {
		t.Fatal("worker fixture insert failed")
	}
	_, err = pool.Exec(ctx, `INSERT INTO crawler.worker_certificates(certificate_sha256,worker_id,not_before,not_after,registered_by)
 VALUES($1,$2,clock_timestamp()-interval '1 minute',clock_timestamp()+interval '1 hour','fixture')`, hash, worker)
	if err != nil {
		t.Fatal("certificate fixture insert failed")
	}
	s := &source{queue: make(chan string, 4)}
	// TEST ONLY validator; production must supply complete Task/Profile admission.
	b, err := New(pool, s, func(_ context.Context, body []byte, _ *v2.TaskEnvelope) error {
		if !json.Valid(body) {
			return errors.New("fixture-invalid")
		}
		return nil
	})
	if err != nil {
		t.Fatal("backend fixture rejected")
	}
	return &fixture{pool: pool, backend: b, source: s, principal: p, client: client, certificate: certificate, roots: roots}
}
func (f *fixture) assignment(t *testing.T, project string) *v2.MasterTaskMessage {
	t.Helper()
	ctx := context.Background()
	run, _ := uuid()
	attempt, _ := uuid()
	dispatch, _ := uuid()
	message, _ := uuid()
	token := "synthetic-owned-pg-lease-not-real"
	raw, err := os.ReadFile("../../../schemas/fixtures/task.valid.json")
	if err != nil {
		t.Fatal("task fixture missing")
	}
	var body map[string]any
	if json.Unmarshal(raw, &body) != nil {
		t.Fatal("task fixture malformed")
	}
	tx, err := f.pool.Begin(ctx)
	if err != nil {
		t.Fatal("fixture transaction failed")
	}
	defer rollback(tx)
	generation, stored := admitForTest(t, tx, run, project, attempt, dispatch, message,
		f.principal.WorkerID, token, 600, body)
	if tx.Commit(ctx) != nil {
		t.Fatal("assignment fixture commit failed")
	}
	e := &v2.TaskEnvelope{ProtocolVersion: "crawler.agent.v2", MessageId: message, RunId: run, AttemptId: attempt, DispatchId: dispatch,
		WorkerId: f.principal.WorkerID, LeaseToken: token, FencingGeneration: proto.Uint64(uint64(generation)), CreatedAt: timestamppb.Now()}
	return &v2.MasterTaskMessage{Envelope: e, Body: &v2.MasterTaskMessage_TaskOffer{TaskOffer: &v2.TaskOffer{TaskJson: []byte(stored)}}}
}

func admitForTest(t *testing.T, tx pgx.Tx, run, project, attempt, dispatch, message, worker, token string,
	leaseSeconds int, body map[string]any) (int64, string) {
	t.Helper()
	admission, _ := uuid()
	encoded, err := json.Marshal(body)
	if err != nil {
		t.Fatal("admission payload encoding failed")
	}
	var outAdmission, outRun, outAttempt, outWorker string
	var generation int64
	var replayed bool
	err = tx.QueryRow(context.Background(), `SELECT out_admission_id::text,out_run_id::text,out_attempt_id::text,
 out_worker_id,out_fencing_generation,out_replayed
 FROM crawler.commit_dispatch_admission($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11::jsonb)`,
		admission, run, project, attempt, dispatch, message, worker,
		"fixture-"+attempt, token, leaseSeconds, string(encoded)).
		Scan(&outAdmission, &outRun, &outAttempt, &outWorker, &generation, &replayed)
	if err != nil || replayed || outAdmission != admission || outRun != run || outAttempt != attempt || outWorker != worker {
		t.Fatalf("controlled admission fixture failed: replayed=%v err=%v", replayed, err)
	}
	var stored string
	var storedMessage, storedRun, storedAttempt, storedWorker string
	var storedGeneration int64
	err = tx.QueryRow(context.Background(), `SELECT task_payload::text,message_id::text,run_id::text,
 attempt_id::text,worker_id,fencing_generation FROM crawler.outbox_messages WHERE dispatch_id=$1`, dispatch).
		Scan(&stored, &storedMessage, &storedRun, &storedAttempt, &storedWorker, &storedGeneration)
	if err != nil || storedGeneration != generation || storedMessage != message || storedRun != run ||
		storedAttempt != attempt || storedWorker != worker {
		t.Fatalf("controlled admission projection failed: err=%v", err)
	}
	return generation, stored
}
func acceptedMessage(o *v2.MasterTaskMessage) *v2.WorkerTaskMessage {
	e := proto.Clone(o.Envelope).(*v2.TaskEnvelope)
	e.MessageId, _ = uuid()
	e.CreatedAt = timestamppb.Now()
	return &v2.WorkerTaskMessage{Envelope: e, Body: &v2.WorkerTaskMessage_TaskAccepted{TaskAccepted: &v2.TaskAccepted{WorkerId: e.WorkerId}}}
}
func expectCode(t *testing.T, err error, code string) {
	t.Helper()
	var own *Error
	if !errors.As(err, &own) || own.Code != code {
		t.Fatalf("expected %s, got %T", code, err)
	}
}
func (f *fixture) stream(t *testing.T) gw.AgentGateway_ConnectClient {
	t.Helper()
	auth, err := identity.NewAuthenticator(f.principal.TrustDomain, map[string][]string{f.principal.WorkerID: {f.principal.CertificateSHA256}})
	if err != nil {
		t.Fatal("TLS registry failed")
	}
	srv, err := server.NewServer(auth, f.certificate, f.roots, f.backend, server.DefaultLimits())
	if err != nil {
		t.Fatal("server fixture config failed")
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal("RPC loopback bind failed")
	}
	done := make(chan struct{})
	go func() { _ = srv.Serve(listener); close(done) }()
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
		RootCAs: f.roots, Certificates: []tls.Certificate{f.client}, ServerName: "gateway.example.invalid", MinVersion: tls.VersionTLS12})))
	if err != nil {
		t.Fatal("RPC client failed")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	t.Cleanup(func() {
		cancel()
		_ = conn.Close()
		srv.Stop()
		_ = listener.Close()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("RPC cleanup timeout")
		}
	})
	stream, err := gw.NewAgentGatewayClient(conn).Connect(ctx)
	if err != nil {
		t.Fatal("RPC Connect failed")
	}
	_ = stream.Send(&gw.WorkerFrame{Body: &gw.WorkerFrame_Hello{Hello: &gw.WorkerHello{ProtocolVersion: server.ProtocolVersion, WorkerId: f.principal.WorkerID}}})
	frame, err := stream.Recv()
	if err != nil || frame.GetHello() == nil {
		t.Fatal("RPC Hello failed")
	}
	return stream
}

func TestNativeGRPCOfferAcceptanceAndPersistentReplay(t *testing.T) {
	f := native(t)
	o := f.assignment(t, "native-success")
	s := f.stream(t)
	f.source.queue <- o.Envelope.DispatchId
	frame, err := s.Recv()
	if err != nil || frame.GetTask() == nil || frame.GetTask().Envelope.MessageId != o.Envelope.MessageId || frame.GetTask().Envelope.LeaseToken != o.Envelope.LeaseToken {
		t.Fatal("authoritative PG Offer not delivered")
	}
	ack := acceptedMessage(o)
	for _, duplicate := range []bool{false, true} {
		_ = s.Send(&gw.WorkerFrame{Body: &gw.WorkerFrame_Task{Task: ack}})
		frame, err = s.Recv()
		receipt := frame.GetAcceptedCommitted()
		if err != nil || receipt == nil || receipt.Duplicate != duplicate || receipt.ReportMessageId != ack.Envelope.MessageId {
			t.Fatal("PG-backed commit receipt failed")
		}
	}
	restarted, err := New(f.pool, f.source, f.backend.validate)
	if err != nil {
		t.Fatal("backend reconstruction failed")
	}
	if outcome, err := restarted.Accept(context.Background(), f.principal, ack); err != nil || outcome != server.Duplicate {
		t.Fatal("recreated backend did not use persistent Inbox")
	}
	var n, audit int
	var hash string
	err = f.pool.QueryRow(context.Background(), `SELECT count(*),min(message_sha256) FROM crawler.dispatch_inbox WHERE dispatch_id=$1`, o.Envelope.DispatchId).Scan(&n, &hash)
	if err != nil || n != 1 || len(hash) != 64 {
		t.Fatal("Inbox digest not persisted")
	}
	_ = f.pool.QueryRow(context.Background(), `SELECT count(*) FROM crawler.audit_events WHERE dispatch_id=$1`, o.Envelope.DispatchId).Scan(&audit)
	if audit != 3 {
		t.Fatal("acceptance/replay audit count wrong")
	}
}

func TestNativeFullEnvelopeAndReplayConflictsAreRejected(t *testing.T) {
	f := native(t)
	o := f.assignment(t, "native-binding")
	base := acceptedMessage(o)
	for _, change := range []func(*v2.TaskEnvelope){
		func(e *v2.TaskEnvelope) { e.RunId, _ = uuid() }, func(e *v2.TaskEnvelope) { e.AttemptId, _ = uuid() },
		func(e *v2.TaskEnvelope) { e.LeaseToken = "synthetic-wrong-lease-token" }, func(e *v2.TaskEnvelope) { e.FencingGeneration = proto.Uint64(2) },
	} {
		m := proto.Clone(base).(*v2.WorkerTaskMessage)
		change(m.Envelope)
		_, err := f.backend.Accept(context.Background(), f.principal, m)
		expectCode(t, err, "PG_ASSIGNMENT_MISMATCH")
	}
	if _, err := f.backend.Accept(context.Background(), f.principal, base); err != nil {
		t.Fatal("positive acceptance control failed")
	}
	changed := proto.Clone(base).(*v2.WorkerTaskMessage)
	changed.Envelope.TraceId = "same-id-changed-frame"
	_, err := f.backend.Accept(context.Background(), f.principal, changed)
	expectCode(t, err, "PG_ACCEPTANCE_CONFLICT")
	changed = proto.Clone(base).(*v2.WorkerTaskMessage)
	changed.Envelope.MessageId, _ = uuid()
	_, err = f.backend.Accept(context.Background(), f.principal, changed)
	expectCode(t, err, "PG_ACCEPTANCE_CONFLICT")
}

func TestNativeConcurrentAcceptanceHasOneInbox(t *testing.T) {
	f := native(t)
	ack := acceptedMessage(f.assignment(t, "native-concurrent"))
	results := make(chan server.Acceptance, 2)
	errs := make(chan error, 2)
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			result, err := f.backend.Accept(context.Background(), f.principal, ack)
			results <- result
			errs <- err
		}()
	}
	wg.Wait()
	first, second := <-results, <-results
	if <-errs != nil || <-errs != nil || first+second != server.Accepted+server.Duplicate {
		t.Fatal("concurrent commit was not accepted+duplicate")
	}
	var n int
	_ = f.pool.QueryRow(context.Background(), `SELECT count(*) FROM crawler.dispatch_inbox WHERE dispatch_id=$1`, ack.Envelope.DispatchId).Scan(&n)
	if n != 1 {
		t.Fatal("concurrent acceptance created incorrect Inbox count")
	}
}

func TestNativeGRPCReceiptOnlyAfterVisibleCommit(t *testing.T) {
	f := native(t)
	o := f.assignment(t, "native-commit-barrier")
	s := f.stream(t)
	blocker, err := f.pool.Begin(context.Background())
	if err != nil {
		t.Fatal("barrier transaction failed")
	}
	defer rollback(blocker)
	if _, err = blocker.Exec(context.Background(), `LOCK TABLE crawler.audit_events IN ACCESS EXCLUSIVE MODE`); err != nil {
		t.Fatal("barrier lock failed")
	}
	_ = s.Send(&gw.WorkerFrame{Body: &gw.WorkerFrame_Task{Task: acceptedMessage(o)}})
	deadline := time.Now().Add(3 * time.Second)
	waiting := false
	for time.Now().Before(deadline) {
		var n int
		_ = f.pool.QueryRow(context.Background(), `SELECT count(*) FROM pg_stat_activity WHERE application_name='crawler-owned-gateway-test' AND wait_event_type='Lock' AND query LIKE 'INSERT INTO crawler.audit_events%'`).Scan(&n)
		if n > 0 {
			waiting = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !waiting {
		t.Fatal("backend audit lock wait was not observed")
	}
	var visible int
	_ = f.pool.QueryRow(context.Background(), `SELECT count(*) FROM crawler.dispatch_inbox WHERE dispatch_id=$1`, o.Envelope.DispatchId).Scan(&visible)
	if visible != 0 {
		t.Fatal("uncommitted Inbox visible to second connection")
	}
	type result struct {
		frame *gw.MasterFrame
		err   error
	}
	received := make(chan result, 1)
	go func() { m, e := s.Recv(); received <- result{m, e} }()
	select {
	case <-received:
		t.Fatal("receipt arrived before PG commit")
	default:
	}
	if blocker.Commit(context.Background()) != nil {
		t.Fatal("barrier release failed")
	}
	select {
	case r := <-received:
		if r.err != nil || r.frame.GetAcceptedCommitted() == nil {
			t.Fatal("postcommit RPC receipt missing")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("postcommit RPC timeout")
	}
	_ = f.pool.QueryRow(context.Background(), `SELECT count(*) FROM crawler.dispatch_inbox WHERE dispatch_id=$1`, o.Envelope.DispatchId).Scan(&visible)
	if visible != 1 {
		t.Fatal("RPC receipt preceded visible PG commit")
	}
}

func TestNativeDeferredCommitFailureRollsBackReceiptInboxAudit(t *testing.T) {
	f := native(t)
	ctx := context.Background()
	_, err := f.pool.Exec(ctx, `CREATE FUNCTION crawler.fixture_fail_commit() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN IF EXISTS(SELECT 1 FROM crawler.runs WHERE run_id=NEW.run_id AND project_version_id='fixture-commit-fail')
 THEN RAISE EXCEPTION USING ERRCODE='23514',MESSAGE='fixture commit failure';END IF;RETURN NEW;END $$;
 CREATE CONSTRAINT TRIGGER fixture_fail_commit AFTER INSERT ON crawler.dispatch_inbox
 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION crawler.fixture_fail_commit()`)
	if err != nil {
		t.Fatal("deferred failure fixture setup failed")
	}
	defer func() {
		_, _ = f.pool.Exec(ctx, `DROP TRIGGER fixture_fail_commit ON crawler.dispatch_inbox; DROP FUNCTION crawler.fixture_fail_commit()`)
	}()
	o := f.assignment(t, "fixture-commit-fail")
	s := f.stream(t)
	_ = s.Send(&gw.WorkerFrame{Body: &gw.WorkerFrame_Task{Task: acceptedMessage(o)}})
	frame, err := s.Recv()
	if frame != nil && frame.GetTask() != nil && frame.GetTask().GetProtocolError() != nil {
		frame, err = s.Recv()
	}
	if frame != nil || status.Code(err) != codes.Unavailable || status.Convert(err).Message() != "GATEWAY_BACKEND_FAILED" {
		t.Fatal("commit failure produced receipt or exposed driver details")
	}
	var n int
	var accepted bool
	err = f.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM crawler.dispatch_inbox WHERE dispatch_id=$1)+(SELECT count(*) FROM crawler.audit_events WHERE dispatch_id=$1),accepted_at IS NOT NULL FROM crawler.run_attempts WHERE attempt_id=$2`, o.Envelope.DispatchId, o.Envelope.AttemptId).Scan(&n, &accepted)
	if err != nil || n != 0 || accepted {
		t.Fatal("COMMIT failure left partial acceptance")
	}
}

func TestNativeRevokedCertificateAndCancelledAssignmentRejected(t *testing.T) {
	f := native(t)
	o := f.assignment(t, "native-revoked")
	s := f.stream(t)
	_, err := f.pool.Exec(context.Background(), `UPDATE crawler.worker_certificates SET revoked_at=clock_timestamp() WHERE certificate_sha256=$1`, f.principal.CertificateSHA256)
	if err != nil {
		t.Fatal("revocation fixture failed")
	}
	_ = s.Send(&gw.WorkerFrame{Body: &gw.WorkerFrame_Task{Task: acceptedMessage(o)}})
	frame, err := s.Recv()
	if frame != nil && frame.GetTask() != nil && frame.GetTask().GetProtocolError() != nil {
		frame, err = s.Recv()
	}
	if frame != nil || status.Code(err) != codes.Unavailable {
		t.Fatal("live TLS connection bypassed PG certificate revocation")
	}
	f2 := native(t)
	o = f2.assignment(t, "native-cancelled")
	_, err = f2.pool.Exec(context.Background(), `UPDATE crawler.runs SET cancel_requested_at=clock_timestamp() WHERE run_id=$1`, o.Envelope.RunId)
	if err != nil {
		t.Fatal("cancel fixture failed")
	}
	_, err = f2.backend.Accept(context.Background(), f2.principal, acceptedMessage(o))
	expectCode(t, err, "PG_ASSIGNMENT_STALE")
}

func TestNativeLegacyInboxDigestIsNotInvented(t *testing.T) {
	f := native(t)
	o := f.assignment(t, "native-legacy")
	ack := acceptedMessage(o)
	ctx := context.Background()
	_, err := f.pool.Exec(ctx, `INSERT INTO crawler.dispatch_inbox(dispatch_id,message_id,run_id,attempt_id,worker_id,fencing_generation,payload_sha256,certificate_sha256)
 SELECT dispatch_id,$2,run_id,attempt_id,worker_id,fencing_generation,encode(sha256(convert_to(task_payload::text,'UTF8')),'hex'),$3
 FROM crawler.outbox_messages WHERE dispatch_id=$1`, o.Envelope.DispatchId, ack.Envelope.MessageId, f.principal.CertificateSHA256)
	if err != nil {
		t.Fatal("legacy Inbox fixture failed")
	}
	_, err = f.backend.Accept(ctx, f.principal, ack)
	expectCode(t, err, "PG_LEGACY_REPLAY_UNVERIFIABLE")
	var absent bool
	_ = f.pool.QueryRow(ctx, `SELECT message_sha256 IS NULL FROM crawler.dispatch_inbox WHERE dispatch_id=$1`, o.Envelope.DispatchId).Scan(&absent)
	if !absent {
		t.Fatal("legacy message digest was fabricated")
	}
}

func TestNativeExpiredLeaseAndSupersededGenerationAreRejected(t *testing.T) {
	f := native(t)
	o := f.assignment(t, "native-superseded")
	ctx := context.Background()
	newAttempt, _ := uuid()
	newDispatch, _ := uuid()
	newMessage, _ := uuid()
	terminal, _ := uuid()
	var body map[string]any
	if json.Unmarshal(o.GetTaskOffer().TaskJson, &body) != nil {
		t.Fatal("replacement fixture JSON failed")
	}
	body["attempt_id"] = newAttempt
	body["dispatch_id"] = newDispatch
	body["message_id"] = newDispatch
	token := "synthetic-replacement-lease-token"
	tx, err := f.pool.Begin(ctx)
	if err != nil {
		t.Fatal("replacement transaction failed")
	}
	defer rollback(tx)
	if _, err = tx.Exec(ctx, `UPDATE crawler.run_attempts SET state='LOST',finished_at=clock_timestamp(),
 terminal_message_id=$1,failure_kind='WORKER_LOST' WHERE attempt_id=$2`, terminal, o.Envelope.AttemptId); err != nil {
		t.Fatal("replacement terminal fixture failed")
	}
	generation, _ := admitForTest(t, tx, o.Envelope.RunId, "native-superseded", newAttempt,
		newDispatch, newMessage, f.principal.WorkerID, token, 1, body)
	if generation != 2 {
		t.Fatalf("replacement generation=%d", generation)
	}
	if tx.Commit(ctx) != nil {
		t.Fatal("replacement fixture commit failed")
	}
	_, err = f.backend.Accept(ctx, f.principal, acceptedMessage(o))
	expectCode(t, err, "PG_ASSIGNMENT_STALE")
	f.source.queue <- newDispatch
	replacement, err := f.backend.NextOffer(ctx, f.principal)
	if err != nil {
		t.Fatal("live replacement Offer positive control failed")
	}
	ack := acceptedMessage(replacement)
	if _, err = f.backend.Accept(ctx, f.principal, ack); err != nil {
		t.Fatal("live replacement acceptance failed")
	}
	if _, err = f.pool.Exec(ctx, `SELECT pg_sleep(1.1)`); err != nil {
		t.Fatal("expiry fixture wait failed")
	}
	_, err = f.backend.Accept(ctx, f.principal, ack)
	expectCode(t, err, "PG_ASSIGNMENT_STALE")
}

func TestNativeMessageIDCannotBeSharedAcrossDispatches(t *testing.T) {
	f := native(t)
	first := acceptedMessage(f.assignment(t, "native-message-first"))
	second := acceptedMessage(f.assignment(t, "native-message-second"))
	if _, err := f.backend.Accept(context.Background(), f.principal, first); err != nil {
		t.Fatal("first message positive control failed")
	}
	second.Envelope.MessageId = first.Envelope.MessageId
	_, err := f.backend.Accept(context.Background(), f.principal, second)
	expectCode(t, err, "PG_ACCEPTANCE_CONFLICT")
	var n int
	_ = f.pool.QueryRow(context.Background(), `SELECT count(*) FROM crawler.dispatch_inbox WHERE dispatch_id=$1`, second.Envelope.DispatchId).Scan(&n)
	if n != 0 {
		t.Fatal("message ID conflict committed another dispatch")
	}
	thirdOffer := f.assignment(t, "native-message-third")
	thirdAck := acceptedMessage(thirdOffer)
	otherOffer := f.assignment(t, "native-message-offer-collision")
	thirdAck.Envelope.MessageId = otherOffer.Envelope.MessageId
	_, err = f.backend.Accept(context.Background(), f.principal, thirdAck)
	expectCode(t, err, "PG_ACCEPTANCE_CONFLICT")
}

func TestNativeCommittedAcceptanceReplayAfterRunningDoesNotChangeState(t *testing.T) {
	f := native(t)
	o := f.assignment(t, "native-running-replay")
	ack := acceptedMessage(o)
	s := f.stream(t)
	_ = s.Send(&gw.WorkerFrame{Body: &gw.WorkerFrame_Task{Task: ack}})
	frame, err := s.Recv()
	if err != nil || frame.GetAcceptedCommitted() == nil {
		t.Fatal("initial RPC acceptance failed")
	}
	ctx := context.Background()
	tx, err := f.pool.Begin(ctx)
	if err != nil {
		t.Fatal("phase fixture transaction failed")
	}
	defer rollback(tx)
	if _, err = tx.Exec(ctx, `UPDATE crawler.run_attempts SET state='RUNNING',started_at=clock_timestamp() WHERE attempt_id=$1`, o.Envelope.AttemptId); err != nil {
		t.Fatal("phase fixture attempt update failed")
	}
	if _, err = tx.Exec(ctx, `UPDATE crawler.runs SET state='RUNNING' WHERE run_id=$1`, o.Envelope.RunId); err != nil {
		t.Fatal("phase fixture run update failed")
	}
	if tx.Commit(ctx) != nil {
		t.Fatal("phase fixture commit failed")
	}
	_ = s.Send(&gw.WorkerFrame{Body: &gw.WorkerFrame_Task{Task: ack}})
	frame, err = s.Recv()
	if err != nil || frame.GetAcceptedCommitted() == nil || !frame.GetAcceptedCommitted().Duplicate {
		t.Fatal("committed acceptance replay was rejected after phase progression")
	}
	var state string
	var n int
	err = f.pool.QueryRow(ctx, `SELECT state,(SELECT count(*) FROM crawler.dispatch_inbox WHERE dispatch_id=$2) FROM crawler.runs WHERE run_id=$1`, o.Envelope.RunId, o.Envelope.DispatchId).Scan(&state, &n)
	if err != nil || state != "RUNNING" || n != 1 {
		t.Fatal("replay rewrote running state or duplicated Inbox")
	}
}

func TestNativeHelloAuditAndIdentitySnapshotRefresh(t *testing.T) {
	f := native(t)
	ctx := context.Background()
	connectionID, err := uuid()
	if err != nil {
		t.Fatal("uuid failed")
	}
	if err = f.backend.RecordHello(ctx, f.principal, connectionID, server.ProtocolVersion); err != nil {
		t.Fatalf("hello audit rejected: %v", err)
	}
	var sessions, audits int
	err = f.pool.QueryRow(ctx, `SELECT
 (SELECT count(*) FROM crawler.worker_sessions WHERE connection_id=$1 AND worker_id=$2 AND certificate_sha256=$3),
 (SELECT count(*) FROM crawler.audit_events WHERE action='worker.hello.accepted' AND worker_id=$2 AND certificate_sha256=$3)`,
		connectionID, f.principal.WorkerID, f.principal.CertificateSHA256).Scan(&sessions, &audits)
	if err != nil || sessions != 1 || audits != 1 {
		t.Fatal("hello persistence missing")
	}
	if _, err = f.pool.Exec(ctx, `UPDATE crawler.worker_sessions SET protocol_version='changed' WHERE connection_id=$1`, connectionID); err == nil {
		t.Fatal("session update accepted")
	}
	snap, err := f.backend.RefreshIdentitySnapshot(ctx, f.principal.TrustDomain)
	if err != nil || len(snap[f.principal.WorkerID]) != 1 || snap[f.principal.WorkerID][0] != f.principal.CertificateSHA256 {
		t.Fatal("snapshot refresh mismatch")
	}
	err = f.pool.QueryRow(ctx, `SELECT count(*) FROM crawler.audit_events WHERE action='worker.identity.snapshot_refreshed' AND actor_kind='system'`).Scan(&audits)
	if err != nil || audits < 1 {
		t.Fatal("snapshot audit missing")
	}
	var gatewayInsert, adminDelete bool
	err = f.pool.QueryRow(ctx, `SELECT
 has_table_privilege('crawler_gateway','crawler.worker_sessions','INSERT'),
 has_table_privilege('crawler_registry','crawler.worker_sessions','DELETE')`).Scan(&gatewayInsert, &adminDelete)
	if err != nil || !gatewayInsert || adminDelete {
		t.Fatal("role privileges mismatch")
	}
	bad := f.principal
	bad.CertificateSHA256 = "ab"
	if err = f.backend.RecordHello(ctx, bad, connectionID, server.ProtocolVersion); err == nil {
		t.Fatal("bad hello accepted")
	}
	err = f.pool.QueryRow(ctx, `SELECT count(*) FROM crawler.worker_sessions WHERE connection_id=$1`, connectionID).Scan(&sessions)
	if err != nil || sessions != 1 {
		t.Fatal("failed hello wrote a session")
	}
}

func TestBackendRequiresExplicitPoolSourceAndValidator(t *testing.T) {
	if _, err := New(nil, nil, nil); err == nil {
		t.Fatal("nil backend config accepted")
	}
	if (&Error{Code: "PG_BACKEND_FAILED", SQLState: "23514"}).Error() != "PG_BACKEND_FAILED" {
		t.Fatal("diagnostic contains raw driver data")
	}
}

func pki(t *testing.T) (*x509.Certificate, *ecdsa.PrivateKey, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal("CA generation failed")
	}
	c := &x509.Certificate{SerialNumber: big.NewInt(1), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
	raw, err := x509.CreateCertificate(rand.Reader, c, c, &key.PublicKey, key)
	if err != nil {
		t.Fatal("CA signing failed")
	}
	ca, err := x509.ParseCertificate(raw)
	if err != nil {
		t.Fatal("CA parse failed")
	}
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	return ca, key, pool
}
func leaf(t *testing.T, ca *x509.Certificate, key *ecdsa.PrivateKey, worker string, server bool) tls.Certificate {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal("leaf generation failed")
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 120))
	if err != nil {
		t.Fatal("serial failed")
	}
	c := &x509.Certificate{SerialNumber: serial.Add(serial, big.NewInt(1)), NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature}
	if server {
		c.DNSNames = []string{"gateway.example.invalid"}
		c.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	} else {
		u, _ := url.Parse("spiffe://workers.example.invalid/workers/" + worker)
		c.URIs = []*url.URL{u}
		c.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	}
	raw, err := x509.CreateCertificate(rand.Reader, c, ca, &k.PublicKey, key)
	if err != nil {
		t.Fatal("leaf signing failed")
	}
	return tls.Certificate{Certificate: [][]byte{raw}, PrivateKey: k}
}
