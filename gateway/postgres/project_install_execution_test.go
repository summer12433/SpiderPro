package postgres

// This opt-in vertical slice is driven by an external, owned parent process:
// Python uploads/grants a project, runs the Go project-install client over the
// real Worker mTLS side listener, then creates a management Run. This test only
// supplies the real Gateway/Agent/Python execution half. It intentionally uses
// the existing explicit JSON validator fixture (not the production profile
// validator) and does not start Redis, Docker, or any remote service.

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"crawler-platform/contracts/gateway/identity"
	"crawler-platform/contracts/gateway/server"
	v2 "crawler-platform/contracts/gen/agent/v2"
	workeragent "crawler-platform/contracts/worker/agent"
	"github.com/jackc/pgx/v5"
)

type installedProjectFixture struct {
	WorkerID             string `json:"worker_id"`
	ProjectVersionID     string `json:"project_version_id"`
	ProjectRoot          string `json:"project_root"`
	VersionsFile         string `json:"versions_file"`
	RunRoot              string `json:"run_root"`
	CACertFile           string `json:"ca_file"`
	ClientCertFile       string `json:"client_cert_file"`
	ClientKeyFile        string `json:"client_key_file"`
	ServerCertFile       string `json:"server_cert_file"`
	ServerKeyFile        string `json:"server_key_file"`
	ReadyFile            string `json:"ready_file"`
	ArtifactBaseURL      string `json:"artifact_base_url"`
	StagingRoot          string `json:"staging_root"`
	WorkerBinary         string `json:"worker_binary"`
	EdgeBinary           string `json:"edge_binary"`
	EdgeReadyFile        string `json:"edge_ready_file"`
	EdgeReleaseFile      string `json:"edge_release_file"`
	ManagementUpstream   string `json:"management_upstream"`
	ManagementServerName string `json:"management_server_name"`
	ExecutionReadyFile   string `json:"execution_ready_file"`
	ExecutionReleaseFile string `json:"execution_release_file"`
}

func readInstalledFixture(t *testing.T) installedProjectFixture {
	t.Helper()
	raw := os.Getenv("CRAWLER_S5_INSTALLED_PROJECT_FIXTURE")
	if raw == "" {
		t.Skip("opt-in installed-project management fixture required")
	}
	var f installedProjectFixture
	if json.Unmarshal([]byte(raw), &f) != nil || f.WorkerID == "" || f.ProjectVersionID == "" {
		t.Fatal("installed project fixture is invalid")
	}
	for _, p := range []string{f.ProjectRoot, f.VersionsFile, f.RunRoot, f.CACertFile,
		f.ClientCertFile, f.ClientKeyFile, f.ServerCertFile, f.ServerKeyFile, f.ReadyFile} {
		if !filepath.IsAbs(p) || strings.ContainsAny(p, "\r\n\x00") {
			t.Fatal("installed project fixture path invalid")
		}
	}
	return f
}

func loadInstalledTLS(t *testing.T, f installedProjectFixture) (tls.Certificate, tls.Certificate, *x509.CertPool, string) {
	t.Helper()
	client, err := tls.LoadX509KeyPair(f.ClientCertFile, f.ClientKeyFile)
	if err != nil {
		t.Fatal("client certificate load failed")
	}
	serverCert, err := tls.LoadX509KeyPair(f.ServerCertFile, f.ServerKeyFile)
	if err != nil {
		t.Fatal("server certificate load failed")
	}
	caPEM, err := os.ReadFile(f.CACertFile)
	if err != nil {
		t.Fatal("CA read failed")
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		t.Fatal("CA parse failed")
	}
	leaf, err := x509.ParseCertificate(client.Certificate[0])
	if err != nil {
		t.Fatal("client leaf parse failed")
	}
	sum := sha256.Sum256(leaf.Raw)
	return client, serverCert, roots, fmtHex(sum[:])
}

func fmtHex(b []byte) string {
	const digits = "0123456789abcdef"
	out := make([]byte, len(b)*2)
	for i, v := range b {
		out[i*2], out[i*2+1] = digits[v>>4], digits[v&15]
	}
	return string(out)
}

func pollInstalled(ctx context.Context, f *fixture, query string, args ...any) (string, error) {
	var value string
	for {
		err := f.pool.QueryRow(ctx, query, args...).Scan(&value)
		if err == nil && value != "" {
			return value, nil
		}
		if !errors.Is(err, pgx.ErrNoRows) && err != nil {
			return "", err
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
}

func writeReady(path string) error {
	tmp := path + ".ready.tmp"
	if err := os.WriteFile(tmp, []byte("worker-agent-ready\n"), 0600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func TestNativeInstalledProjectManagementRun(t *testing.T) {
	f := native(t)
	fixture := readInstalledFixture(t)
	client, serverCert, roots, certHash := loadInstalledTLS(t, fixture)
	code, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	python := filepath.Join(code, ".venv", "Scripts", "python.exe")
	if runtime.GOOS != "windows" {
		python = filepath.Join(code, ".venv", "bin", "python")
	}
	if _, err := os.Stat(python); err != nil {
		t.Fatal("locked Python missing")
	}

	// The fixture parent registered this worker/certificate in PG. Rebuild the
	// backend using the same explicit JSON validator as the existing native
	// Agent tests; this is not a production Task/Profile validation claim.
	if _, err := f.pool.Exec(context.Background(), `SELECT 1`); err != nil {
		t.Fatal(err)
	}
	f.principal = identity.Principal{WorkerID: fixture.WorkerID, TrustDomain: "test.invalid", CertificateSHA256: certHash}
	f.client, f.certificate, f.roots = client, serverCert, roots
	auth, err := identity.NewAuthenticator(f.principal.TrustDomain, map[string][]string{f.principal.WorkerID: {certHash}})
	if err != nil {
		t.Fatal(err)
	}
	backend, err := New(f.pool, f.source, func(_ context.Context, body []byte, _ *v2.TaskEnvelope) error {
		if !json.Valid(body) {
			return errors.New("fixture-invalid")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	// Build the real Gateway/mTLS endpoint used by the Worker Agent library.
	srv, err := server.NewServer(auth, serverCert, roots, backend, server.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan struct{})
	go func() { _ = srv.Serve(listener); close(served) }()
	defer func() {
		srv.Stop()
		_ = listener.Close()
		select {
		case <-served:
		case <-time.After(3 * time.Second):
			t.Error("gateway cleanup timeout")
		}
	}()

	prepare, err := workeragent.NewMappedProjectPreparer(fixture.ProjectRoot, fixture.RunRoot, fixture.VersionsFile)
	if err != nil {
		t.Fatal(err)
	}
	handler := workeragent.JSONProcessHandler{Prepare: prepare, AllowedExecutables: []string{python}}
	dir, err := os.MkdirTemp(filepath.Dir(fixture.RunRoot), "s5-agent-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	gatewayAddress := listener.Addr().String()
	if fixture.EdgeBinary != "" {
		edgeAddress, stop := startInstalledEdgeCLI(t, fixture, gatewayAddress, dir)
		defer stop()
		gatewayAddress, fixture.ArtifactBaseURL = edgeAddress, "https://"+edgeAddress
		meta, _ := json.Marshal(map[string]string{"edge_address": edgeAddress})
		if err := os.WriteFile(fixture.EdgeReadyFile, meta, 0600); err != nil {
			t.Fatal("Edge ready write")
		}
		deadline := time.Now().Add(12 * time.Second)
		for {
			if _, err := os.Stat(fixture.EdgeReleaseFile); err == nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("Edge parent verification timeout")
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	journal, err := workeragent.OpenJournal(filepath.Join(dir, "journal.json"), fixture.WorkerID)
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()
	cfg := workeragent.Config{WorkerID: fixture.WorkerID, GatewayAddress: gatewayAddress,
		ServerName: "localhost", CATLSCertFile: fixture.CACertFile,
		ClientCertFile: fixture.ClientCertFile, ClientKeyFile: fixture.ClientKeyFile,
		HeartbeatInterval: 100 * time.Millisecond, DialTimeout: 3 * time.Second,
		ReconnectBackoffInitial: 100 * time.Millisecond, ReconnectBackoffMax: 200 * time.Millisecond,
		ManagedProjectsEnabled: true, ProjectRoot: fixture.ProjectRoot,
		ProjectVersionsFile: fixture.VersionsFile, RunRoot: fixture.RunRoot}
	if fixture.ArtifactBaseURL != "" {
		versions, err := workeragent.ReadProjectVersions(fixture.VersionsFile)
		if err != nil || len(versions) != 0 {
			t.Fatal("auto install must start from empty map")
		}
		cfg.ExecutionEnabled = true
		cfg.ProjectSync = &workeragent.ProjectSyncConfig{BaseURL: fixture.ArtifactBaseURL, ServerName: "localhost",
			StagingRoot: fixture.StagingRoot, PollInterval: time.Second, Timeout: 10 * time.Second, MaxVersions: 4}
	}
	transport, err := workeragent.NewGRPCTransport(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	done := make(chan error, 1)
	if fixture.WorkerBinary != "" {
		stop := startInstalledWorkerCLI(t, fixture, gatewayAddress, python, dir)
		defer stop()
		close(done) // CLI lifetime is owned separately by stop, not this channel.
	} else {
		worker, err := workeragent.NewWithJournal(cfg, transport, handler, journal)
		if err != nil {
			t.Fatal(err)
		}
		go func() { done <- worker.Run(ctx) }()
	}
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(4 * time.Second):
			t.Error("Agent cleanup timeout")
		}
	}()

	// Signal only after the real outbound Agent has persisted Hello/session.
	readyCtx, readyCancel := context.WithTimeout(ctx, 10*time.Second)
	defer readyCancel()
	_, err = pollInstalled(readyCtx, f, `SELECT worker_id FROM crawler.worker_presence WHERE worker_id=$1 AND state='ONLINE'`, fixture.WorkerID)
	if err != nil {
		t.Fatal("worker did not become online: ", err)
	}
	if fixture.EdgeBinary != "" {
		var sessions int
		if err := f.pool.QueryRow(ctx, `SELECT count(*) FROM crawler.worker_sessions WHERE worker_id=$1 AND certificate_sha256=$2`, fixture.WorkerID, certHash).Scan(&sessions); err != nil || sessions != 1 {
			t.Fatal("shared Edge gRPC Hello did not preserve original certificate")
		}
		if cfg.GatewayAddress != gatewayAddress || fixture.ArtifactBaseURL != "https://"+gatewayAddress {
			t.Fatal("Worker protocols do not share the same Edge endpoint")
		}
		t.Log("S5_SHARED_EDGE_GRPC_ORIGINAL_CERT_AND_SAME_ENDPOINT_VERIFIED")
	}
	if err := writeReady(fixture.ReadyFile); err != nil {
		t.Fatal("ready sentinel: ", err)
	}

	// Parent uploads/grants/installs and creates the management Run after the
	// ready sentinel. We only release the dispatch selected by that real Run.
	dispatch, err := pollInstalled(ctx, f, `SELECT dispatch_id::text FROM crawler.management_requests WHERE worker_id=$1 ORDER BY created_at DESC LIMIT 1`, fixture.WorkerID)
	if err != nil {
		t.Fatal("management Run not observed: ", err)
	}
	f.source.queue <- dispatch
	var state string
	var attempt string
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		err = f.pool.QueryRow(ctx, `SELECT r.state,a.attempt_id::text FROM crawler.runs r JOIN crawler.run_attempts a ON a.run_id=r.run_id WHERE a.dispatch_id=$1`, dispatch).Scan(&state, &attempt)
		if err == nil && state == "SUCCEEDED" {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
	if state != "SUCCEEDED" {
		t.Fatalf("managed run did not succeed: state=%s", state)
	}
	var resolutions, started, exitCode int
	if err = f.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM crawler.dispatch_resolutions WHERE dispatch_id=$1),(SELECT count(*) FROM crawler.run_attempts WHERE attempt_id=$2 AND started_at IS NOT NULL),a.exit_code FROM crawler.run_attempts a WHERE a.attempt_id=$2`, dispatch, attempt).Scan(&resolutions, &started, &exitCode); err != nil {
		t.Fatal(err)
	}
	if resolutions != 1 || started != 1 || exitCode != 0 {
		t.Fatalf("terminal evidence resolutions=%d started=%d exit=%d", resolutions, started, exitCode)
	}
	workspace := filepath.Join(fixture.RunRoot, "attempt-"+attempt)
	count, err := os.ReadFile(filepath.Join(workspace, "exec_count.txt"))
	if err != nil || string(count) != "1" {
		t.Fatalf("managed Python execution count=%q err=%v", count, err)
	}
	// stdout/stderr are durable protocol stream records, not files in the
	// attempt workspace. Read the committed PG rows to verify exact output.
	rows, err := f.pool.Query(ctx, `SELECT stream,data FROM crawler.stream_records WHERE dispatch_id=$1 ORDER BY stream,seq`, dispatch)
	if err != nil {
		t.Fatal("stream evidence query: ", err)
	}
	defer rows.Close()
	var stdout, stderr strings.Builder
	for rows.Next() {
		var stream string
		var data []byte
		if err := rows.Scan(&stream, &data); err != nil {
			t.Fatal("stream evidence scan: ", err)
		}
		switch stream {
		case "STDOUT":
			stdout.Write(data)
		case "STDERR":
			stderr.Write(data)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal("stream evidence rows: ", err)
	}
	if !strings.Contains(stdout.String(), "s5-installed-out") {
		t.Fatalf("stdout evidence=%q", stdout.String())
	}
	if !strings.Contains(stderr.String(), "s5-installed-err") {
		t.Fatalf("stderr evidence=%q", stderr.String())
	}
	if _, err := workeragent.ReadProjectVersions(fixture.VersionsFile); err != nil {
		t.Fatal("installed version map unreadable: ", err)
	}
	if fixture.ExecutionReadyFile != "" {
		if err := writeReady(fixture.ExecutionReadyFile); err != nil {
			t.Fatal("execution ready sentinel")
		}
		deadline := time.Now().Add(12 * time.Second)
		for {
			if _, err := os.Stat(fixture.ExecutionReleaseFile); err == nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("management Edge verification timeout")
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	_ = io.Discard
}
