package agent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"crawler-platform/contracts/worker/project"
)

type projectSyncCounters struct {
	polls, redirects, archiveGets, receipts atomic.Int32
	archiveDelay                            time.Duration
	paths                                   []string
	receiptsLog                             []string
	archives                                map[string][]byte
	projects                                map[string]string
}

func projectSyncPage(worker, certificate string, deployments []pendingDeployment) []byte {
	body, _ := json.Marshal(struct {
		WorkerID    string              `json:"worker_id"`
		Certificate string              `json:"certificate_sha256"`
		Deployments []pendingDeployment `json:"deployments"`
	}{WorkerID: worker, Certificate: certificate, Deployments: deployments})
	return body
}

func projectSyncGrantID(index int) string {
	return fmt.Sprintf("00000000-0000-4000-8000-%012x", index+1)
}

func projectSyncHandler(t *testing.T, f *projectInstallFixture, page []byte, status int) (http.Handler, *projectSyncCounters, <-chan struct{}) {
	t.Helper()
	counters := &projectSyncCounters{}
	requested := make(chan struct{}, 1)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/internal/v1/deployments/pending":
			counters.polls.Add(1)
			select {
			case requested <- struct{}{}:
			default:
			}
			if status == http.StatusFound {
				w.Header().Set("Location", "/redirect-target")
				w.WriteHeader(http.StatusFound)
				return
			}
			if status != http.StatusOK {
				http.Error(w, "not authorized", status)
				return
			}
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			w.Header().Set("Content-Length", fmt.Sprint(len(page)))
			_, _ = w.Write(page)
		case r.Method == http.MethodGet && r.URL.Path == "/redirect-target":
			counters.redirects.Add(1)
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/internal/v1/projects/"):
			counters.archiveGets.Add(1)
			counters.paths = append(counters.paths, r.URL.Path)
			if delay := counters.archiveDelay; delay > 0 {
				timer := time.NewTimer(delay)
				select {
				case <-timer.C:
				case <-r.Context().Done():
					timer.Stop()
					return
				}
			}
			if !strings.Contains(r.URL.Path, "/projects/demo/versions/") || !strings.HasSuffix(r.URL.Path, "/archive") {
				http.NotFound(w, r)
				return
			}
			raw := f.archive
			if counters.archives != nil {
				raw = counters.archives[filepath.Base(filepath.Dir(r.URL.Path))]
			}
			w.Header().Set("Content-Type", "application/zip")
			w.Header().Set("Content-Length", fmt.Sprint(len(raw)))
			_, _ = w.Write(raw)
		case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/internal/v1/deployments/") && strings.HasSuffix(r.URL.Path, "/receipt"):
			counters.receipts.Add(1)
			counters.receiptsLog = append(counters.receiptsLog, r.URL.Path)
			var req map[string]string
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("receipt body invalid: %v", err)
				http.Error(w, "invalid", http.StatusBadRequest)
				return
			}
			grant := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/internal/v1/deployments/"), "/receipt")
			projectID := "demo"
			if counters.projects != nil {
				projectID = counters.projects[grant]
			}
			response := map[string]any{
				"grant_id": grant, "worker_id": installTestWorker, "project_id": projectID,
				"archive_sha256": req["archive_sha256"], "manifest_sha256": req["manifest_sha256"],
				"certificate_sha256": installTestCertificate, "status": "WORKER_REPORTED_ARCHIVE", "replayed": false,
			}
			body, _ := json.Marshal(response)
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Content-Length", fmt.Sprint(len(body)))
			_, _ = w.Write(body)
		default:
			http.NotFound(w, r)
		}
	})
	return handler, counters, requested
}

func startProjectSyncServer(t *testing.T, f *projectInstallFixture, page []byte, status int) (*httptest.Server, *projectSyncCounters, <-chan struct{}) {
	t.Helper()
	handler, counters, requested := projectSyncHandler(t, f, page, status)
	server := httptest.NewTLSServer(handler)
	t.Cleanup(server.Close)
	return server, counters, requested
}

func syncFixture(t *testing.T, page []byte, status int) (*projectInstallFixture, *ProjectSynchronizer, *projectSyncCounters, <-chan struct{}) {
	t.Helper()
	f := newProjectInstallFixture(t)
	syncer, counters, requested := syncWithInstallFixture(t, f, page, status)
	return f, syncer, counters, requested
}

func syncWithInstallFixture(t *testing.T, f *projectInstallFixture, page []byte, status int) (*ProjectSynchronizer, *projectSyncCounters, <-chan struct{}) {
	t.Helper()
	server, counters, requested := startProjectSyncServer(t, f, page, status)
	options := f.options()
	options.BaseURL, options.Client = server.URL, server.Client()
	options.Timeout = 5 * time.Second
	return &ProjectSynchronizer{options: options, interval: time.Second}, counters, requested
}

func TestProjectSynchronizerValidatesEntirePageBeforeInstall(t *testing.T) {
	validDeployment := func(f *projectInstallFixture) pendingDeployment {
		return pendingDeployment{GrantID: installTestGrant, ProjectID: "demo", ArchiveSHA256: f.digest,
			ManifestSHA256: strings.Repeat("b", 64)}
	}
	tests := []struct {
		name     string
		page     func(*projectInstallFixture) []byte
		status   int
		wantCode string
	}{
		{"http_error_page", func(f *projectInstallFixture) []byte {
			return projectSyncPage(installTestWorker, installTestCertificate, []pendingDeployment{validDeployment(f)})
		}, http.StatusInternalServerError, "WORKER_PROJECT_SYNC_RESPONSE_INVALID"},
		{"wrong_worker", func(f *projectInstallFixture) []byte {
			return projectSyncPage("other-worker", installTestCertificate, []pendingDeployment{validDeployment(f)})
		}, http.StatusOK, "WORKER_PROJECT_SYNC_BINDING_INVALID"},
		{"wrong_certificate", func(f *projectInstallFixture) []byte {
			return projectSyncPage(installTestWorker, strings.Repeat("c", 64), []pendingDeployment{validDeployment(f)})
		}, http.StatusOK, "WORKER_PROJECT_SYNC_BINDING_INVALID"},
		{"17_entries", func(f *projectInstallFixture) []byte {
			entries := make([]pendingDeployment, 17)
			for i := range entries {
				entries[i] = validDeployment(f)
				entries[i].GrantID = projectSyncGrantID(i)
			}
			return projectSyncPage(installTestWorker, installTestCertificate, entries)
		}, http.StatusOK, "WORKER_PROJECT_SYNC_BINDING_INVALID"},
		{"duplicate_grant", func(f *projectInstallFixture) []byte {
			first, second := validDeployment(f), validDeployment(f)
			second.ProjectID = "demo-other"
			return projectSyncPage(installTestWorker, installTestCertificate, []pendingDeployment{first, second})
		}, http.StatusOK, "WORKER_PROJECT_SYNC_BINDING_INVALID"},
		{"invalid_last_entry_does_not_install_valid_prefix", func(f *projectInstallFixture) []byte {
			first, second := validDeployment(f), validDeployment(f)
			second.GrantID = projectSyncGrantID(1)
			second.ManifestSHA256 = "not-a-sha256"
			return projectSyncPage(installTestWorker, installTestCertificate, []pendingDeployment{first, second})
		}, http.StatusOK, "WORKER_PROJECT_SYNC_BINDING_INVALID"},
		{"unknown_field", func(f *projectInstallFixture) []byte {
			entry, _ := json.Marshal(validDeployment(f))
			return []byte(fmt.Sprintf(`{"worker_id":%q,"certificate_sha256":%q,"deployments":[%s],"unexpected":true}`,
				installTestWorker, installTestCertificate, entry))
		}, http.StatusOK, "WORKER_PROJECT_SYNC_BINDING_INVALID"},
		{"redirect", func(f *projectInstallFixture) []byte {
			return projectSyncPage(installTestWorker, installTestCertificate, []pendingDeployment{validDeployment(f)})
		}, http.StatusFound, "WORKER_PROJECT_SYNC_FETCH_FAILED"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newProjectInstallFixture(t)
			body := tc.page(f)
			syncer, calls, _ := syncWithInstallFixture(t, f, body, tc.status)
			installed, err := syncer.SyncOnce(context.Background())
			if err == nil || err.Error() != tc.wantCode || installed != 0 {
				t.Fatalf("SyncOnce installed=%d err=%v want error=%s", installed, err, tc.wantCode)
			}
			if calls.polls.Load() != 1 || calls.archiveGets.Load() != 0 || calls.receipts.Load() != 0 || calls.redirects.Load() != 0 {
				t.Fatalf("invalid page caused downstream request: polls=%d archives=%d receipts=%d redirects=%d",
					calls.polls.Load(), calls.archiveGets.Load(), calls.receipts.Load(), calls.redirects.Load())
			}
			if versions, readErr := ReadProjectVersions(f.versionsFile); readErr != nil || len(versions) != 0 {
				t.Fatalf("invalid page changed version mapping=%v err=%v", versions, readErr)
			}
			if entries, readErr := os.ReadDir(f.stageRoot); readErr != nil || len(entries) != 0 {
				t.Fatalf("invalid page left staging artifacts=%v err=%v", entries, readErr)
			}
			if _, statErr := os.Lstat(filepath.Join(f.projectRoot, "versions")); !os.IsNotExist(statErr) {
				t.Fatalf("invalid page created immutable version directory: %v", statErr)
			}
		})
	}
}

func TestProjectSynchronizerInstallsValidatedReceiptBoundPage(t *testing.T) {
	f := newProjectInstallFixture(t)
	archive := filepath.Join(f.root, "manifest-source.zip")
	if err := os.WriteFile(archive, f.archive, 0600); err != nil {
		t.Fatal("write owned manifest source")
	}
	manifest, err := project.Publish(context.Background(), f.projectRoot, archive, f.digest)
	if err != nil {
		t.Fatal("prepare expected manifest:", err)
	}
	entry := pendingDeployment{GrantID: installTestGrant, ProjectID: "demo", ArchiveSHA256: f.digest, ManifestSHA256: manifestDigest(manifest)}
	page := projectSyncPage(installTestWorker, installTestCertificate, []pendingDeployment{entry})
	syncer, calls, _ := syncWithInstallFixture(t, f, page, http.StatusOK)
	installed, err := syncer.SyncOnce(context.Background())
	if err != nil || installed != 1 {
		t.Fatalf("SyncOnce installed=%d err=%v", installed, err)
	}
	versions, err := ReadProjectVersions(f.versionsFile)
	if err != nil || len(versions) != 1 || versions["demo@"+f.digest] != f.digest {
		t.Fatalf("installed mapping=%v err=%v", versions, err)
	}
	if calls.polls.Load() != 1 || calls.archiveGets.Load() != 1 || calls.receipts.Load() != 1 {
		t.Fatalf("request counts poll=%d archive=%d receipt=%d", calls.polls.Load(), calls.archiveGets.Load(), calls.receipts.Load())
	}

	// Renewed grant for an already mapped + integrity-verified version skips archive re-download
	renewedEntry := entry
	renewedEntry.GrantID = projectSyncGrantID(9)
	renewedPage := projectSyncPage(installTestWorker, installTestCertificate, []pendingDeployment{renewedEntry})
	renewSyncer, renewCalls, _ := syncWithInstallFixture(t, f, renewedPage, http.StatusOK)
	installed2, err2 := renewSyncer.SyncOnce(context.Background())
	if err2 != nil || installed2 != 1 {
		t.Fatalf("renewed SyncOnce installed=%d err=%v", installed2, err2)
	}
	if renewCalls.polls.Load() != 1 || renewCalls.archiveGets.Load() != 0 || renewCalls.receipts.Load() != 1 {
		t.Fatalf("renewed grant should skip archive GET: poll=%d archive=%d receipt=%d",
			renewCalls.polls.Load(), renewCalls.archiveGets.Load(), renewCalls.receipts.Load())
	}
}

func TestProjectSynchronizerManifestMismatchPublishesWithoutMapOrReceipt(t *testing.T) {
	f := newProjectInstallFixture(t)
	entry := pendingDeployment{GrantID: installTestGrant, ProjectID: "demo", ArchiveSHA256: f.digest,
		ManifestSHA256: strings.Repeat("b", 64)}
	syncer, calls, _ := syncWithInstallFixture(t, f, projectSyncPage(installTestWorker, installTestCertificate,
		[]pendingDeployment{entry}), http.StatusOK)
	installed, err := syncer.SyncOnce(context.Background())
	if err == nil || err.Error() != "WORKER_PROJECT_SYNC_INSTALL_FAILED" || installed != 0 {
		t.Fatalf("manifest mismatch installed=%d err=%v", installed, err)
	}
	if calls.archiveGets.Load() != 1 || calls.receipts.Load() != 0 {
		t.Fatalf("manifest mismatch requests archive=%d receipt=%d", calls.archiveGets.Load(), calls.receipts.Load())
	}
	if _, err := project.Resolve(context.Background(), f.projectRoot, f.digest); err != nil {
		t.Fatal("safe immutable bytes were not retained:", err)
	}
	versions, err := ReadProjectVersions(f.versionsFile)
	if err != nil || len(versions) != 0 {
		t.Fatalf("manifest mismatch committed mapping=%v err=%v", versions, err)
	}
}

func TestProjectSynchronizerFirstDownloadFailureDoesNotBlockSecond(t *testing.T) {
	f := newProjectInstallFixture(t)
	secondRaw := append([]byte(nil), f.archive...)
	secondRaw = append(secondRaw, 'z')
	secondDigest := sha256Hex(secondRaw)
	secondArchive := filepath.Join(f.root, "second.zip")
	if err := os.WriteFile(secondArchive, secondRaw, 0600); err != nil {
		t.Fatal("write second archive")
	}
	secondManifest, err := project.Publish(context.Background(), f.projectRoot, secondArchive, secondDigest)
	if err != nil {
		t.Fatal("precompute second manifest:", err)
	}
	secondGrant := projectSyncGrantID(1)
	page := projectSyncPage(installTestWorker, installTestCertificate, []pendingDeployment{
		{GrantID: installTestGrant, ProjectID: "missing", ArchiveSHA256: f.digest, ManifestSHA256: strings.Repeat("b", 64)},
		{GrantID: secondGrant, ProjectID: "demo", ArchiveSHA256: secondDigest, ManifestSHA256: manifestDigest(secondManifest)},
	})
	syncer, calls, _ := syncWithInstallFixture(t, f, page, http.StatusOK)
	calls.archives = map[string][]byte{f.digest: f.archive, secondDigest: secondRaw}
	calls.projects = map[string]string{installTestGrant: "missing", secondGrant: "demo"}
	installed, err := syncer.SyncOnce(context.Background())
	if err == nil || err.Error() != "WORKER_PROJECT_SYNC_INSTALL_FAILED" || installed != 1 {
		t.Fatalf("partial page installed=%d err=%v paths=%v receipts=%v", installed, err, calls.paths, calls.receiptsLog)
	}
	if calls.archiveGets.Load() != 2 || calls.receipts.Load() != 1 {
		t.Fatalf("partial page requests archive=%d receipt=%d paths=%v", calls.archiveGets.Load(), calls.receipts.Load(), calls.paths)
	}
	versions, err := ReadProjectVersions(f.versionsFile)
	if err != nil || len(versions) != 1 || versions["demo@"+secondDigest] != secondDigest {
		t.Fatalf("second deployment mapping=%v err=%v", versions, err)
	}
	if _, exists := versions["missing@"+f.digest]; exists {
		t.Fatal("failed first deployment was mapped")
	}
}

func TestProjectSynchronizerInstallTimeoutsAreIndependent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newProjectInstallFilesFixture(t)
		secondRaw := append([]byte(nil), f.archive...)
		secondRaw = append(secondRaw, 'z')
		secondDigest := sha256Hex(secondRaw)
		firstArchive := filepath.Join(f.root, "first.zip")
		secondArchive := filepath.Join(f.root, "second.zip")
		if err := os.WriteFile(firstArchive, f.archive, 0600); err != nil {
			t.Fatal("write first archive")
		}
		if err := os.WriteFile(secondArchive, secondRaw, 0600); err != nil {
			t.Fatal("write second archive")
		}
		firstManifest, err := project.Publish(context.Background(), f.projectRoot, firstArchive, f.digest)
		if err != nil {
			t.Fatal("precompute first manifest:", err)
		}
		secondManifest, err := project.Publish(context.Background(), f.projectRoot, secondArchive, secondDigest)
		if err != nil {
			t.Fatal("precompute second manifest:", err)
		}
		page := projectSyncPage(installTestWorker, installTestCertificate, []pendingDeployment{
			{GrantID: installTestGrant, ProjectID: "demo", ArchiveSHA256: f.digest, ManifestSHA256: manifestDigest(firstManifest)},
			{GrantID: projectSyncGrantID(1), ProjectID: "demo", ArchiveSHA256: secondDigest, ManifestSHA256: manifestDigest(secondManifest)},
		})
		handler, calls, _ := projectSyncHandler(t, f, page, http.StatusOK)
		transport := &projectTimeoutTransport{handler: handler}
		options := f.optionsWithClient("https://timeout-fixture.invalid", &http.Client{Transport: transport})
		syncer := &ProjectSynchronizer{options: options, interval: time.Second}
		calls.archives = map[string][]byte{f.digest: f.archive, secondDigest: secondRaw}
		calls.projects = map[string]string{installTestGrant: "demo", projectSyncGrantID(1): "demo"}
		syncer.options.Timeout = time.Second
		calls.archiveDelay = 600 * time.Millisecond
		start := time.Now()
		installed, err := syncer.SyncOnce(context.Background())
		elapsed := time.Since(start)
		if err != nil || installed != 2 {
			t.Fatalf("independent installs installed=%d err=%v elapsed=%s", installed, err, elapsed)
		}
		if elapsed != 1200*time.Millisecond {
			t.Fatalf("independent install virtual total=%s, want 1.2s", elapsed)
		}
		if calls.archiveGets.Load() != 2 || calls.receipts.Load() != 2 {
			t.Fatalf("independent install requests archive=%d receipt=%d", calls.archiveGets.Load(), calls.receipts.Load())
		}
		versions, err := ReadProjectVersions(f.versionsFile)
		if err != nil || versions["demo@"+f.digest] != f.digest || versions["demo@"+secondDigest] != secondDigest {
			t.Fatalf("independent install mapping=%v err=%v", versions, err)
		}
		if len(transport.requests) != 5 {
			t.Fatalf("poll plus two archive/receipt pairs=%d want 5", len(transport.requests))
		}
		for i, request := range transport.requests {
			want := start.Add(time.Second)
			if i >= 3 {
				want = want.Add(600 * time.Millisecond)
			}
			if request.deadline != want {
				t.Fatalf("request %d deadline=%s want=%s", i, request.deadline, want)
			}
		}
		if transport.requests[0].ctx.Err() != context.Canceled {
			t.Fatal("discovery context was not canceled independently")
		}
		assertProjectTimeoutClean(t, f)
	})
}

func sha256Hex(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func TestProjectSynchronizerRunCancellationInterruptsPoll(t *testing.T) {
	f := newProjectInstallFixture(t)
	pollStarted := make(chan struct{}, 1)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/internal/v1/deployments/pending" {
			http.NotFound(w, r)
			return
		}
		select {
		case pollStarted <- struct{}{}:
		default:
		}
		<-r.Context().Done()
	}))
	t.Cleanup(server.Close)
	options := f.options()
	options.BaseURL, options.Client, options.Timeout = server.URL, server.Client(), 10*time.Second
	syncer := &ProjectSynchronizer{options: options, interval: 5 * time.Second}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- syncer.Run(ctx) }()
	select {
	case <-pollStarted:
		cancel()
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatal("poll was not issued")
	}
	select {
	case err := <-done:
		if err == nil || err != context.Canceled {
			t.Fatalf("Run cancellation err=%v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not stop promptly after poll cancellation")
	}
	if versions, err := ReadProjectVersions(f.versionsFile); err != nil || len(versions) != 0 {
		t.Fatalf("cancelled poll changed map=%v err=%v", versions, err)
	}
}

func TestProjectSyncDiagnosticNeverLeaksUnderlyingText(t *testing.T) {
	for _, tc := range []struct {
		err  error
		code string
	}{
		{errors.New("WORKER_PROJECT_SYNC_FETCH_FAILED"), "WORKER_PROJECT_SYNC_FETCH_FAILED"},
		{errors.New("https://private.invalid?token=secret"), "WORKER_PROJECT_SYNC_FAILED"},
		{context.DeadlineExceeded, "WORKER_PROJECT_SYNC_DEADLINE"},
		{&projectSyncInstallFailure{cause: &projectDownloadPublishFailure{code: project.ErrRootPrivate}}, "WORKER_PROJECT_DOWNLOAD_PUBLISH_ERR_ROOT_PRIVATE"},
		{&projectSyncInstallFailure{cause: &projectDownloadPublishFailure{code: "ERR_ROOT_PRIVATE\nprivate=secret"}}, "WORKER_PROJECT_DOWNLOAD_PUBLISH_FAILED"},
	} {
		if got := projectSyncErrorCode(tc.err); got != tc.code {
			t.Fatalf("diagnostic=%q want %q", got, tc.code)
		}
	}
	if got := (&projectSyncInstallFailure{cause: errors.New("private")}).Error(); got != "WORKER_PROJECT_SYNC_INSTALL_FAILED" {
		t.Fatal("public install error compatibility changed")
	}
}
