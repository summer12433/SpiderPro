package agent

import (
	"archive/zip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	osexec "os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"crawler-platform/contracts/worker/project"
)

const (
	installTestWorker      = "install-worker-01"
	installTestGrant       = "00000000-0000-4000-8000-000000000001"
	installTestCertificate = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
)

type projectInstallFixture struct {
	root, projectRoot, stageRoot, stateRoot, runRoot string
	versionsFile                                     string
	archive                                          []byte
	digest                                           string
	server                                           *httptest.Server
	client                                           *http.Client
	gets, receipts                                   int
	archiveDelay                                     atomic.Int64
	receiptDelay                                     atomic.Int64
	replayed                                         bool
	mutateReceipt                                    func(map[string]any)
}

func newProjectInstallFilesFixture(t *testing.T) *projectInstallFixture {
	t.Helper()
	base := journalTemp(t)
	f := &projectInstallFixture{root: base}
	for _, name := range []string{"projects", "staging", "state", "runs"} {
		p := filepath.Join(base, name)
		if err := os.Mkdir(p, 0700); err != nil {
			t.Fatal("create install fixture directory")
		}
		secureManagedFixture(t, p)
		switch name {
		case "projects":
			f.projectRoot = p
		case "staging":
			f.stageRoot = p
		case "state":
			f.stateRoot = p
		case "runs":
			f.runRoot = p
		}
	}
	f.versionsFile = filepath.Join(f.stateRoot, "versions.json")
	if err := os.WriteFile(f.versionsFile, []byte("{}\n"), 0600); err != nil {
		t.Fatal("initialize empty version map")
	}
	f.archive, f.digest = downloadFixture(t)
	return f
}

func (f *projectInstallFixture) handler(t *testing.T) http.Handler {
	t.Helper()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			want := "/internal/v1/projects/demo/versions/" + f.digest + "/archive"
			if r.URL.Path != want || r.URL.RawQuery != "" {
				t.Errorf("archive request path=%q query=%q", r.URL.Path, r.URL.RawQuery)
				http.NotFound(w, r)
				return
			}
			f.gets++
			if delay := time.Duration(f.archiveDelay.Load()); delay > 0 {
				timer := time.NewTimer(delay)
				select {
				case <-timer.C:
				case <-r.Context().Done():
					timer.Stop()
					return
				}
			}
			w.Header().Set("Content-Type", "application/zip")
			w.Header().Set("Content-Length", fmt.Sprint(len(f.archive)))
			_, _ = w.Write(f.archive)
		case http.MethodPost:
			want := "/internal/v1/deployments/" + installTestGrant + "/receipt"
			if r.URL.Path != want || r.URL.RawQuery != "" {
				t.Errorf("receipt request path=%q query=%q", r.URL.Path, r.URL.RawQuery)
				http.NotFound(w, r)
				return
			}
			f.receipts++
			if delay := time.Duration(f.receiptDelay.Load()); delay > 0 {
				timer := time.NewTimer(delay)
				select {
				case <-timer.C:
				case <-r.Context().Done():
					timer.Stop()
					return
				}
			}
			var request map[string]string
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Errorf("decode receipt request: %v", err)
				http.Error(w, "invalid", http.StatusBadRequest)
				return
			}
			if request["archive_sha256"] != f.digest {
				t.Errorf("receipt archive digest=%q want %q", request["archive_sha256"], f.digest)
			}
			manifest := request["manifest_sha256"]
			response := map[string]any{
				"grant_id": installTestGrant, "worker_id": installTestWorker, "project_id": "demo",
				"archive_sha256": f.digest, "manifest_sha256": manifest,
				"certificate_sha256": installTestCertificate, "status": "WORKER_REPORTED_ARCHIVE",
				"replayed": f.replayed,
			}
			if f.mutateReceipt != nil {
				f.mutateReceipt(response)
			}
			body, err := json.Marshal(response)
			if err != nil {
				t.Errorf("marshal receipt response: %v", err)
				http.Error(w, "invalid", http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Content-Length", fmt.Sprint(len(body)))
			_, _ = w.Write(body)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	})
}

func newProjectInstallFixture(t *testing.T) *projectInstallFixture {
	t.Helper()
	f := newProjectInstallFilesFixture(t)
	f.server = httptest.NewTLSServer(f.handler(t))
	t.Cleanup(f.server.Close)
	f.client = f.server.Client()
	return f
}

func (f *projectInstallFixture) options() ProjectInstallOptions {
	return f.optionsWithClient(f.server.URL, f.client)
}

func (f *projectInstallFixture) optionsWithClient(baseURL string, client *http.Client) ProjectInstallOptions {
	return ProjectInstallOptions{
		BaseURL: baseURL, Root: f.projectRoot, StagingRoot: f.stageRoot,
		VersionsFile: f.versionsFile, WorkerID: installTestWorker, GrantID: installTestGrant,
		ProjectID: "demo", Digest: f.digest, CertificateSHA256: installTestCertificate,
		Client: client, MaxVersions: 4,
	}
}

func TestInstallProjectTLSDownloadPublishReceiptAndReplay(t *testing.T) {
	f := newProjectInstallFixture(t)
	options := f.options()
	first, err := InstallProject(context.Background(), options)
	if err != nil {
		t.Fatal("first install:", err)
	}
	if first.Status != "INSTALLED_AND_REPORTED" || first.ReceiptStatus != "WORKER_REPORTED_ARCHIVE" ||
		first.ProjectVersionID != "demo@"+f.digest || first.ArchiveSHA256 != f.digest ||
		!first.MappingUpdated || first.Replayed {
		t.Fatalf("first install result=%+v", first)
	}
	if first.ManifestSHA256 != manifestDigest(first.Manifest) {
		t.Fatalf("manifest SHA-256=%q does not bind the returned manifest", first.ManifestSHA256)
	}
	versions, err := ReadProjectVersions(f.versionsFile)
	if err != nil || len(versions) != 1 || versions[first.ProjectVersionID] != f.digest {
		t.Fatalf("installed mapping=%v err=%v", versions, err)
	}
	if got, err := os.ReadFile(filepath.Join(f.projectRoot, "versions", f.digest, "files", "main.py")); err != nil || !strings.Contains(string(got), "downloaded") {
		t.Fatalf("published project bytes=%q err=%v", got, err)
	}
	if _, err := project.Resolve(context.Background(), f.projectRoot, f.digest); err != nil {
		t.Fatal("published tree does not verify:", err)
	}
	if entries, err := os.ReadDir(f.stageRoot); err != nil || len(entries) != 0 {
		t.Fatalf("staging leftovers=%v err=%v", entries, err)
	}
	for _, lock := range []string{filepath.Join(f.projectRoot, ".project-install.lock"),
		filepath.Join(f.stageRoot, ".project-install.lock"), f.versionsFile + ".install.lock",
		f.versionsFile + ".lock"} {
		if _, err := os.Lstat(lock); !os.IsNotExist(err) {
			t.Fatalf("install lock remains at %q: %v", filepath.Base(lock), err)
		}
	}

	f.replayed = true
	second, err := InstallProject(context.Background(), options)
	if err != nil {
		t.Fatal("same-grant replay:", err)
	}
	if second.Status != first.Status || second.ReceiptStatus != first.ReceiptStatus || second.MappingUpdated || !second.Replayed {
		t.Fatalf("replayed install result=%+v", second)
	}
	if f.gets != 2 || f.receipts != 2 {
		t.Fatalf("requests: GET=%d receipt=%d", f.gets, f.receipts)
	}
}

func TestInstallProjectTimeoutsAreIndependentAcrossCalls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newProjectInstallFilesFixture(t)
		f.archiveDelay.Store(int64(600 * time.Millisecond))
		transport := &projectTimeoutTransport{handler: f.handler(t)}
		options := f.optionsWithClient("https://timeout-fixture.invalid", &http.Client{Transport: transport})
		options.Timeout = time.Second
		start := time.Now()
		for i := 0; i < 2; i++ {
			result, err := InstallProject(context.Background(), options)
			if err != nil || result.Status != "INSTALLED_AND_REPORTED" {
				t.Fatalf("install %d result=%+v err=%v", i, result, err)
			}
		}
		if elapsed := time.Since(start); elapsed != 1200*time.Millisecond {
			t.Fatalf("two independent installs virtual elapsed=%s", elapsed)
		}
		if f.gets != 2 || f.receipts != 2 || len(transport.requests) != 4 {
			t.Fatalf("requests GET=%d receipt=%d total=%d", f.gets, f.receipts, len(transport.requests))
		}
		for i, request := range transport.requests {
			want := start.Add(time.Second + time.Duration(i/2)*600*time.Millisecond)
			if request.deadline != want {
				t.Fatalf("request %d deadline=%s want=%s", i, request.deadline, want)
			}
		}
		assertProjectTimeoutClean(t, f)
	})
}

func TestInstallProjectRejectsReceiptBindingMismatchButKeepsSafePublish(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(map[string]any)
	}{
		{"grant", func(r map[string]any) { r["grant_id"] = "00000000-0000-4000-8000-000000000002" }},
		{"worker", func(r map[string]any) { r["worker_id"] = "other-worker" }},
		{"project", func(r map[string]any) { r["project_id"] = "other-project" }},
		{"archive", func(r map[string]any) { r["archive_sha256"] = strings.Repeat("b", 64) }},
		{"manifest", func(r map[string]any) { r["manifest_sha256"] = strings.Repeat("b", 64) }},
		{"certificate", func(r map[string]any) { r["certificate_sha256"] = strings.Repeat("b", 64) }},
		{"status", func(r map[string]any) { r["status"] = "INSTALLED" }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newProjectInstallFixture(t)
			f.mutateReceipt = tc.mutate
			result, err := InstallProject(context.Background(), f.options())
			if err == nil || err.Error() != "WORKER_PROJECT_RECEIPT_BINDING_MISMATCH" {
				t.Fatalf("mismatched %s receipt err=%v result=%+v", tc.name, err, result)
			}
			if result.ProjectVersionID != "demo@"+f.digest || result.ArchiveSHA256 != f.digest {
				t.Fatalf("local install result lost after receipt rejection: %+v", result)
			}
			versions, readErr := ReadProjectVersions(f.versionsFile)
			if readErr != nil || versions[result.ProjectVersionID] != f.digest {
				t.Fatalf("safe map not retained after receipt rejection: %v err=%v", versions, readErr)
			}
			if _, resolveErr := project.Resolve(context.Background(), f.projectRoot, f.digest); resolveErr != nil {
				t.Fatal("safe immutable content was rolled back or corrupted:", resolveErr)
			}
			if entries, err := os.ReadDir(f.stageRoot); err != nil || len(entries) != 0 {
				t.Fatalf("staging artifacts after receipt rejection=%v err=%v", entries, err)
			}

			// Once the server returns the exact bound receipt, retry is safe and
			// must not rewrite the already committed mapping.
			f.mutateReceipt = nil
			retried, err := InstallProject(context.Background(), f.options())
			if err != nil || retried.MappingUpdated || retried.ReceiptStatus != "WORKER_REPORTED_ARCHIVE" {
				t.Fatalf("same-grant retry result=%+v err=%v", retried, err)
			}
		})
	}
}

func TestInstallProjectQuotaRejectsBeforeNetwork(t *testing.T) {
	f := newProjectInstallFixture(t)
	versions := filepath.Join(f.projectRoot, "versions")
	if err := os.Mkdir(versions, 0700); err != nil {
		t.Fatal(err)
	}
	secureManagedFixture(t, versions)
	occupied := filepath.Join(versions, "occupied-version")
	if err := os.Mkdir(occupied, 0700); err != nil {
		t.Fatal(err)
	}
	secureManagedFixture(t, occupied)
	options := f.options()
	options.MaxVersions = 1
	if _, err := InstallProject(context.Background(), options); err == nil || err.Error() != "WORKER_PROJECT_INSTALL_QUOTA" {
		t.Fatalf("quota err=%v", err)
	}
	if f.gets != 0 || f.receipts != 0 {
		t.Fatalf("quota refusal made network requests: GET=%d receipt=%d", f.gets, f.receipts)
	}
	if entries, err := os.ReadDir(f.stageRoot); err != nil || len(entries) != 0 {
		t.Fatalf("quota refusal staging=%v err=%v", entries, err)
	}
	if versions, err := ReadProjectVersions(f.versionsFile); err != nil || len(versions) != 0 {
		t.Fatalf("quota refusal changed map=%v err=%v", versions, err)
	}
}

func TestInstallProjectHonorsSharedRootStageAndMapLeases(t *testing.T) {
	tests := []struct {
		name string
		lock func(*projectInstallFixture) string
	}{
		{"project-root", func(f *projectInstallFixture) string { return filepath.Join(f.projectRoot, ".project-install.lock") }},
		{"staging-root", func(f *projectInstallFixture) string { return filepath.Join(f.stageRoot, ".project-install.lock") }},
		{"mapping-file", func(f *projectInstallFixture) string { return f.versionsFile + ".install.lock" }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newProjectInstallFixture(t)
			lock := tc.lock(f)
			if err := os.WriteFile(lock, []byte("held by another installer"), 0600); err != nil {
				t.Fatal("create external lease:", err)
			}
			if _, err := InstallProject(context.Background(), f.options()); err == nil || err.Error() != "WORKER_PROJECT_INSTALL_BUSY" {
				t.Fatalf("held %s lease was not enforced: %v", tc.name, err)
			}
			if got, err := os.ReadFile(lock); err != nil || string(got) != "held by another installer" {
				t.Fatalf("external %s lease was altered: %q err=%v", tc.name, got, err)
			}
			for _, own := range []string{filepath.Join(f.projectRoot, ".project-install.lock"),
				filepath.Join(f.stageRoot, ".project-install.lock"), f.versionsFile + ".install.lock"} {
				if own == lock {
					continue
				}
				if _, err := os.Lstat(own); !os.IsNotExist(err) {
					t.Fatalf("partially acquired lease remains at %q: %v", filepath.Base(own), err)
				}
			}
			if f.gets != 0 || f.receipts != 0 {
				t.Fatalf("busy install made network requests: GET=%d receipt=%d", f.gets, f.receipts)
			}
		})
	}
}

func TestWriteProjectVersionsLockDuplicateJSONAndIdempotence(t *testing.T) {
	f := newProjectInstallFixture(t)
	lockPath := f.versionsFile + ".lock"
	if err := os.WriteFile(lockPath, []byte("held"), 0600); err != nil {
		t.Fatal(err)
	}
	versionID := "demo@" + f.digest
	if _, err := writeProjectVersions(context.Background(), f.versionsFile, versionID, f.digest); err == nil || err.Error() != "WORKER_PROJECT_MAP_BUSY" {
		t.Fatalf("existing map lock err=%v", err)
	}
	if raw, err := os.ReadFile(f.versionsFile); err != nil || string(raw) != "{}\n" {
		t.Fatalf("busy writer changed current map=%q err=%v", raw, err)
	}
	if err := os.Remove(lockPath); err != nil {
		t.Fatal(err)
	}
	updated, err := writeProjectVersions(context.Background(), f.versionsFile, versionID, f.digest)
	if err != nil || !updated {
		t.Fatalf("first map update updated=%v err=%v", updated, err)
	}
	updated, err = writeProjectVersions(context.Background(), f.versionsFile, versionID, f.digest)
	if err != nil || updated {
		t.Fatalf("idempotent map update updated=%v err=%v", updated, err)
	}
	if _, err = writeProjectVersions(context.Background(), f.versionsFile, versionID, strings.Repeat("b", 64)); err == nil || err.Error() != "WORKER_PROJECT_MAP_CONFLICT" {
		t.Fatalf("conflicting digest err=%v", err)
	}
	if versions, err := ReadProjectVersions(f.versionsFile); err != nil || versions[versionID] != f.digest {
		t.Fatalf("conflict changed mapping=%v err=%v", versions, err)
	}
	if err := os.WriteFile(f.versionsFile, []byte(fmt.Sprintf("{%q:%q,%q:%q}", versionID, f.digest, versionID, f.digest)), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadProjectVersions(f.versionsFile); err == nil || err.Error() != "WORKER_PROJECT_MAP_INVALID" {
		t.Fatalf("duplicate JSON map key accepted: %v", err)
	}
}

func TestMappedProjectPreparerReloadsVersionMapPerOffer(t *testing.T) {
	_, offer, root, runRoot, digest := managedFixture(t)
	stateRoot := filepath.Join(filepath.Dir(root), "install-state")
	if err := os.Mkdir(stateRoot, 0700); err != nil {
		t.Fatal(err)
	}
	secureManagedFixture(t, stateRoot)
	versionsFile := filepath.Join(stateRoot, "versions.json")
	if err := os.WriteFile(versionsFile, []byte("{}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	prepare, err := NewMappedProjectPreparer(root, runRoot, versionsFile)
	if err != nil {
		t.Fatal("create empty-map preparer:", err)
	}
	if _, err := prepare(context.Background(), offer); err == nil || err.Error() != "WORKER_PROJECT_VERSION_UNAVAILABLE" {
		t.Fatalf("empty mapping authorized version: %v", err)
	}
	if _, err := writeProjectVersions(context.Background(), versionsFile, "managed-v1", digest); err != nil {
		t.Fatal("commit install mapping:", err)
	}
	prepared, err := prepare(context.Background(), offer)
	if err != nil {
		t.Fatal("same preparer did not observe newly installed mapping:", err)
	}
	var body map[string]any
	if err := json.Unmarshal(prepared.GetTaskOffer().GetTaskJson(), &body); err != nil {
		t.Fatal("prepared task JSON:", err)
	}
	entry := body["entrypoint"].(map[string]any)
	argv := entry["argv"].([]any)
	workspace := filepath.Join(runRoot, "attempt-"+offer.GetEnvelope().GetAttemptId())
	if argv[1] != filepath.Join(workspace, "main.py") {
		t.Fatalf("mapped entrypoint=%v want workspace file=%q", argv[1], filepath.Join(workspace, "main.py"))
	}
	if _, err := os.Stat(filepath.Join(workspace, "main.py")); err != nil {
		t.Fatal("mapped version was not materialized into isolated workspace:", err)
	}
}

func TestMappedProjectPreparerRejectsDuplicateVersionMapKey(t *testing.T) {
	_, offer, root, runRoot, digest := managedFixture(t)
	stateRoot := filepath.Join(filepath.Dir(root), "duplicate-map-state")
	if err := os.Mkdir(stateRoot, 0700); err != nil {
		t.Fatal(err)
	}
	secureManagedFixture(t, stateRoot)
	versionsFile := filepath.Join(stateRoot, "versions.json")
	key := "managed-v1"
	raw := fmt.Sprintf("{%q:%q,%q:%q}", key, digest, key, digest)
	if err := os.WriteFile(versionsFile, []byte(raw), 0600); err != nil {
		t.Fatal(err)
	}
	prepare, err := NewMappedProjectPreparer(root, runRoot, versionsFile)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = prepare(context.Background(), offer); err == nil || err.Error() != "WORKER_PROJECT_MAP_INVALID" {
		t.Fatalf("duplicate version map key accepted: %v", err)
	}
	if entries, err := os.ReadDir(runRoot); err != nil || len(entries) != 0 {
		t.Fatalf("invalid map created task workspace: entries=%v err=%v", entries, err)
	}
}

func makeDistinctArchive(t *testing.T, body string) ([]byte, string) {
	t.Helper()
	var b strings.Builder
	zw := zip.NewWriter(&stringWriter{b: &b})
	entry, err := zw.Create("main.py")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := entry.Write([]byte(body)); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	raw := []byte(b.String())
	sum := sha256.Sum256(raw)
	return raw, hex.EncodeToString(sum[:])
}

func TestInstallProjectPrunesBeforeEnforcingMaxVersionsRollover(t *testing.T) {
	f := newProjectInstallFilesFixture(t)
	archives := map[string][]byte{}
	projects := map[string]string{}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/archive"):
			dig := filepath.Base(filepath.Dir(r.URL.Path))
			raw, ok := archives[dig]
			if !ok {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Type", "application/zip")
			w.Header().Set("Content-Length", fmt.Sprint(len(raw)))
			_, _ = w.Write(raw)
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/receipt"):
			var req map[string]string
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, "invalid", http.StatusBadRequest)
				return
			}
			grant := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/internal/v1/deployments/"), "/receipt")
			resp, _ := json.Marshal(map[string]any{
				"grant_id": grant, "worker_id": installTestWorker, "project_id": projects[grant],
				"archive_sha256": req["archive_sha256"], "manifest_sha256": req["manifest_sha256"],
				"certificate_sha256": installTestCertificate, "status": "WORKER_REPORTED_ARCHIVE",
				"replayed": false,
			})
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Content-Length", fmt.Sprint(len(resp)))
			_, _ = w.Write(resp)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	baseTime := time.Now().UTC().Add(-10 * time.Minute)
	var latestDigest string
	for i := 1; i <= 6; i++ {
		raw, dig := makeDistinctArchive(t, fmt.Sprintf("print('version-%d')\n", i))
		grant := fmt.Sprintf("00000000-0000-4000-8000-%012x", i)
		archives[dig] = raw
		projects[grant] = "demo"
		opts := f.optionsWithClient(server.URL, server.Client())
		opts.GrantID = grant
		opts.ProjectID = "demo"
		opts.Digest = dig
		opts.MaxVersions = 3
		res, err := InstallProject(context.Background(), opts)
		if err != nil {
			t.Fatalf("install rollover #%d failed (should have pruned before MaxVersions): %v", i, err)
		}
		if res.Status != "INSTALLED_AND_REPORTED" {
			t.Fatalf("install #%d status=%q", i, res.Status)
		}
		// Give each published version a monotonic mtime so oldest-first eviction is deterministic.
		ts := baseTime.Add(time.Duration(i) * time.Minute)
		_ = os.Chtimes(filepath.Join(f.projectRoot, "versions", dig), ts, ts)
		latestDigest = dig
	}

	entries, err := os.ReadDir(filepath.Join(f.projectRoot, "versions"))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) > 3 {
		t.Fatalf("expected versions dir bounded by MaxVersions=3, got %d", len(entries))
	}
	versions, err := ReadProjectVersions(f.versionsFile)
	if err != nil {
		t.Fatal(err)
	}
	if len(versions) > 3 || versions["demo@"+latestDigest] != latestDigest {
		t.Fatalf("expected compacted versions.json with latest version present: %v", versions)
	}
	if _, err := project.Resolve(context.Background(), f.projectRoot, latestDigest); err != nil {
		t.Fatalf("latest rolled-over version failed verification: %v", err)
	}

	// Verify quota still protects active versions of distinct projects (never evicts another project's sole active version).
	f2 := newProjectInstallFilesFixture(t)
	for idx, proj := range []string{"proj-a", "proj-b"} {
		raw, dig := makeDistinctArchive(t, "print('"+proj+"')\n")
		grant := fmt.Sprintf("00000000-0000-4000-8000-%012x", 100+idx)
		archives[dig] = raw
		projects[grant] = proj
		opts := f2.optionsWithClient(server.URL, server.Client())
		opts.GrantID, opts.ProjectID, opts.Digest, opts.MaxVersions = grant, proj, dig, 2
		if _, err := InstallProject(context.Background(), opts); err != nil {
			t.Fatalf("install distinct project %s failed: %v", proj, err)
		}
	}
	rawC, digC := makeDistinctArchive(t, "print('proj-c')\n")
	grantC := "00000000-0000-4000-8000-000000000199"
	archives[digC] = rawC
	projects[grantC] = "proj-c"
	optsC := f2.optionsWithClient(server.URL, server.Client())
	optsC.GrantID, optsC.ProjectID, optsC.Digest, optsC.MaxVersions = grantC, "proj-c", digC, 2
	if _, err := InstallProject(context.Background(), optsC); err == nil || err.Error() != "WORKER_PROJECT_INSTALL_QUOTA" {
		t.Fatalf("distinct-project full quota err=%v want WORKER_PROJECT_INSTALL_QUOTA", err)
	}
}

func TestInstallProjectRecoversStaleLocksDeadPIDAndOldMtime(t *testing.T) {
	t.Run("dead_pid", func(t *testing.T) {
		f := newProjectInstallFixture(t)
		// Spawn a short-lived no-op subprocess so we get a guaranteed-dead OS PID.
		cmd := osexec.Command(os.Args[0], "-test.run=^$")
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		deadPID := cmd.Process.Pid
		_ = cmd.Wait()

		lock := filepath.Join(f.projectRoot, ".project-install.lock")
		meta, _ := json.Marshal(projectLockMeta{PID: deadPID, CreatedAt: time.Now().UTC().Format(time.RFC3339Nano)})
		if err := os.WriteFile(lock, append(meta, '\n'), 0600); err != nil {
			t.Fatal(err)
		}
		res, err := InstallProject(context.Background(), f.options())
		if err != nil || res.Status != "INSTALLED_AND_REPORTED" {
			t.Fatalf("dead-PID stale lock was not recovered: res=%+v err=%v", res, err)
		}
	})

	t.Run("stale_mtime_legacy_empty_lock", func(t *testing.T) {
		f := newProjectInstallFixture(t)
		lock := filepath.Join(f.projectRoot, ".project-install.lock")
		if err := os.WriteFile(lock, nil, 0600); err != nil {
			t.Fatal(err)
		}
		old := time.Now().Add(-20 * time.Minute)
		if err := os.Chtimes(lock, old, old); err != nil {
			t.Fatal(err)
		}
		res, err := InstallProject(context.Background(), f.options())
		if err != nil || res.Status != "INSTALLED_AND_REPORTED" {
			t.Fatalf("stale-mtime legacy lock was not recovered: res=%+v err=%v", res, err)
		}
	})

	t.Run("live_pid_still_busy", func(t *testing.T) {
		f := newProjectInstallFixture(t)
		lock := filepath.Join(f.projectRoot, ".project-install.lock")
		meta, _ := json.Marshal(projectLockMeta{PID: os.Getpid(), CreatedAt: time.Now().UTC().Format(time.RFC3339Nano)})
		if err := os.WriteFile(lock, append(meta, '\n'), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := InstallProject(context.Background(), f.options()); err == nil || err.Error() != "WORKER_PROJECT_INSTALL_BUSY" {
			t.Fatalf("live-PID lock was stolen: err=%v", err)
		}
	})
}

func TestInstallProjectGlobalQuotaRolloverAcrossManyProjects(t *testing.T) {
	// 1) Direct 20 projects x 5 versions = 100 entries check: per-project keep=5
	// removes 0 entries, so global eviction must shrink per-project retention and
	// LRU-evict oldest surplus entries while keeping every project's latest version.
	t.Run("compact_20_projects_x_5_versions_under_100_cap", func(t *testing.T) {
		base := journalTemp(t)
		root := filepath.Join(base, "projects")
		versionsDir := filepath.Join(root, "versions")
		if err := os.MkdirAll(versionsDir, 0o700); err != nil {
			t.Fatal(err)
		}
		secureManagedFixture(t, root)
		secureManagedFixture(t, versionsDir)

		versions := map[string]string{}
		baseTime := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
		latestByProj := map[string]string{}
		var oldestKey string
		seq := 0
		for p := 1; p <= 20; p++ {
			proj := fmt.Sprintf("proj-%02d", p)
			for v := 1; v <= 5; v++ {
				seq++
				dig := fmt.Sprintf("%064x", seq)
				key := proj + "@" + dig
				versions[key] = dig
				dir := filepath.Join(versionsDir, dig)
				if err := os.MkdirAll(dir, 0o700); err != nil {
					t.Fatal(err)
				}
				ts := baseTime.Add(time.Duration(seq) * time.Minute)
				if err := os.Chtimes(dir, ts, ts); err != nil {
					t.Fatal(err)
				}
				if seq == 1 {
					oldestKey = key
				}
				if v == 5 {
					latestByProj[proj] = key
				}
			}
		}
		if len(versions) != 100 {
			t.Fatalf("setup len=%d want 100", len(versions))
		}
		removed := compactVersionMapWithLimit(versions, root, "", defaultProjectKeepPerProject, 99)
		if removed != 1 || len(versions) != 99 {
			t.Fatalf("global rollover removed=%d len=%d want removed=1 len=99", removed, len(versions))
		}
		if _, exists := versions[oldestKey]; exists {
			t.Fatalf("expected globally oldest surplus entry %s to be LRU-evicted", oldestKey)
		}
		for proj, latest := range latestByProj {
			if _, exists := versions[latest]; !exists {
				t.Fatalf("latest version for %s (%s) was wrongly evicted", proj, latest)
			}
		}
		// Tighter cap (25) shrinks all 20 projects down to ~1-2 versions while preserving
		// every project's latest active version.
		compactVersionMapWithLimit(versions, root, "", defaultProjectKeepPerProject, 25)
		if len(versions) != 25 {
			t.Fatalf("shrunk len=%d want 25", len(versions))
		}
		for proj, latest := range latestByProj {
			if _, exists := versions[latest]; !exists {
				t.Fatalf("latest active version for %s lost after shrink", proj)
			}
		}
	})

	// 2) Full InstallProject end-to-end: 4 projects x 3 versions = 12 fills MaxVersions=12
	// (every project <= defaultProjectKeepPerProject=5), then deploying project #5
	// rolls over cleanly instead of deadlocking with WORKER_PROJECT_INSTALL_QUOTA.
	t.Run("install_project_end_to_end_multi_project_rollover", func(t *testing.T) {
		f := newProjectInstallFilesFixture(t)
		archives := map[string][]byte{}
		projects := map[string]string{}
		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/archive"):
				dig := filepath.Base(filepath.Dir(r.URL.Path))
				raw, ok := archives[dig]
				if !ok {
					http.NotFound(w, r)
					return
				}
				w.Header().Set("Content-Type", "application/zip")
				w.Header().Set("Content-Length", fmt.Sprint(len(raw)))
				_, _ = w.Write(raw)
			case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/receipt"):
				var req map[string]string
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
					http.Error(w, "invalid", http.StatusBadRequest)
					return
				}
				grant := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/internal/v1/deployments/"), "/receipt")
				resp, _ := json.Marshal(map[string]any{
					"grant_id": grant, "worker_id": installTestWorker, "project_id": projects[grant],
					"archive_sha256": req["archive_sha256"], "manifest_sha256": req["manifest_sha256"],
					"certificate_sha256": installTestCertificate, "status": "WORKER_REPORTED_ARCHIVE",
					"replayed": false,
				})
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Content-Length", fmt.Sprint(len(resp)))
				_, _ = w.Write(resp)
			default:
				http.NotFound(w, r)
			}
		}))
		defer server.Close()

		const maxVer = 12
		baseTime := time.Now().UTC().Add(-2 * time.Hour)
		latestDigests := map[string]string{}
		seq := 0
		for p := 1; p <= 4; p++ {
			proj := fmt.Sprintf("multi-p%d", p)
			for v := 1; v <= 3; v++ {
				seq++
				raw, dig := makeDistinctArchive(t, fmt.Sprintf("print('%s-v%d')\n", proj, v))
				grant := fmt.Sprintf("00000000-0000-4000-8000-%012x", 1000+seq)
				archives[dig] = raw
				projects[grant] = proj
				opts := f.optionsWithClient(server.URL, server.Client())
				opts.GrantID, opts.ProjectID, opts.Digest, opts.MaxVersions = grant, proj, dig, maxVer
				if _, err := InstallProject(context.Background(), opts); err != nil {
					t.Fatalf("install %s v%d failed: %v", proj, v, err)
				}
				ts := baseTime.Add(time.Duration(seq) * time.Minute)
				_ = os.Chtimes(filepath.Join(f.projectRoot, "versions", dig), ts, ts)
				latestDigests[proj] = dig
			}
		}

		// Deploying a 5th distinct project must NOT deadlock with WORKER_PROJECT_INSTALL_QUOTA.
		raw5, dig5 := makeDistinctArchive(t, "print('multi-p5-v1')\n")
		grant5 := "00000000-0000-4000-8000-000000009999"
		archives[dig5] = raw5
		projects[grant5] = "multi-p5"
		opts5 := f.optionsWithClient(server.URL, server.Client())
		opts5.GrantID, opts5.ProjectID, opts5.Digest, opts5.MaxVersions = grant5, "multi-p5", dig5, maxVer
		res, err := InstallProject(context.Background(), opts5)
		if err != nil || res.Status != "INSTALLED_AND_REPORTED" {
			t.Fatalf("5th project install deadlocked or failed: res=%+v err=%v", res, err)
		}
		latestDigests["multi-p5"] = dig5

		entries, err := os.ReadDir(filepath.Join(f.projectRoot, "versions"))
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) > maxVer {
			t.Fatalf("versions dir count=%d exceeds MaxVersions=%d", len(entries), maxVer)
		}
		versions, err := ReadProjectVersions(f.versionsFile)
		if err != nil {
			t.Fatal(err)
		}
		if len(versions) > maxVer {
			t.Fatalf("versions.json len=%d exceeds MaxVersions=%d", len(versions), maxVer)
		}
		for proj, dig := range latestDigests {
			if versions[proj+"@"+dig] != dig {
				t.Fatalf("latest version for %s missing after rollover: %v", proj, versions)
			}
		}
	})
}
