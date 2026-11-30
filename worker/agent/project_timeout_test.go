package agent

// Only time/deadline tests use this in-process HTTP transport. Production
// InstallProject/Downloader/SyncOnce are unchanged; the existing TLS tests
// retain real sockets. No fake-clock bubble starts a network listener.
import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"
)

type projectTimeoutRequest struct {
	ctx      context.Context
	deadline time.Time
}

type projectTimeoutTransport struct {
	handler  http.Handler
	requests []projectTimeoutRequest
}

func (tr *projectTimeoutTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	deadline, _ := req.Context().Deadline()
	tr.requests = append(tr.requests, projectTimeoutRequest{ctx: req.Context(), deadline: deadline})
	if err := req.Context().Err(); err != nil {
		return nil, err
	}
	recorder := httptest.NewRecorder()
	tr.handler.ServeHTTP(recorder, req)
	if err := req.Context().Err(); err != nil {
		return nil, err
	}
	response := recorder.Result()
	response.Request = req
	return response, nil
}

func assertProjectTimeoutClean(t *testing.T, f *projectInstallFixture) {
	t.Helper()
	for _, name := range []string{filepath.Join(f.projectRoot, ".project-install.lock"),
		filepath.Join(f.stageRoot, ".project-install.lock"), f.versionsFile + ".install.lock", f.versionsFile + ".lock"} {
		if _, err := os.Lstat(name); !os.IsNotExist(err) {
			t.Fatalf("timeout test install lock remains: %s err=%v", filepath.Base(name), err)
		}
	}
	if entries, err := os.ReadDir(f.stageRoot); err != nil || len(entries) != 0 {
		t.Fatalf("timeout test staging leftovers=%v err=%v", entries, err)
	}
}

func TestInstallProjectTimeoutCancelsDownloadAndAllowsFreshCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newProjectInstallFilesFixture(t)
		transport := &projectTimeoutTransport{handler: f.handler(t)}
		options := f.optionsWithClient("https://timeout-fixture.invalid", &http.Client{Transport: transport})
		options.Timeout = time.Second
		f.archiveDelay.Store(int64(2 * time.Second))
		start := time.Now()
		if _, err := InstallProject(context.Background(), options); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("download timeout err=%v want DeadlineExceeded", err)
		}
		if elapsed := time.Since(start); elapsed != time.Second || f.receipts != 0 {
			t.Fatalf("failed download virtual elapsed=%s receipt=%d", elapsed, f.receipts)
		}
		versions, err := ReadProjectVersions(f.versionsFile)
		if err != nil || len(versions) != 0 {
			t.Fatalf("failed download mapping=%v err=%v", versions, err)
		}
		assertProjectTimeoutClean(t, f)
		f.archiveDelay.Store(int64(600 * time.Millisecond))
		if result, err := InstallProject(context.Background(), options); err != nil || result.Status != "INSTALLED_AND_REPORTED" {
			t.Fatalf("fresh call after timeout result=%+v err=%v", result, err)
		}
		if elapsed := time.Since(start); elapsed != 1600*time.Millisecond || f.gets != 2 || f.receipts != 1 {
			t.Fatalf("recovery virtual elapsed=%s GET=%d receipt=%d", elapsed, f.gets, f.receipts)
		}
		if len(transport.requests) != 3 || transport.requests[0].deadline != start.Add(time.Second) ||
			transport.requests[1].deadline != start.Add(2*time.Second) || transport.requests[2].deadline != start.Add(2*time.Second) {
			t.Fatal("timed-out call budget leaked into the fresh install")
		}
		assertProjectTimeoutClean(t, f)
	})
}

func TestInstallProjectTimeoutBudgetAlsoCoversReceipt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newProjectInstallFilesFixture(t)
		f.archiveDelay.Store(int64(600 * time.Millisecond))
		f.receiptDelay.Store(int64(600 * time.Millisecond))
		transport := &projectTimeoutTransport{handler: f.handler(t)}
		options := f.optionsWithClient("https://timeout-fixture.invalid", &http.Client{Transport: transport})
		options.Timeout = time.Second
		start := time.Now()
		result, err := InstallProject(context.Background(), options)
		if err == nil || err.Error() != "WORKER_PROJECT_RECEIPT_SEND_FAILED" || result.Status != "" {
			t.Fatalf("receipt timeout result=%+v err=%v", result, err)
		}
		if elapsed := time.Since(start); elapsed != time.Second || f.gets != 1 || f.receipts != 1 {
			t.Fatalf("shared budget virtual elapsed=%s GET=%d receipt=%d", elapsed, f.gets, f.receipts)
		}
		if len(transport.requests) != 2 || transport.requests[0].deadline != start.Add(time.Second) ||
			transport.requests[1].deadline != transport.requests[0].deadline {
			t.Fatal("receipt received a fresh timeout instead of the remaining install budget")
		}
		// The archive/map committed before receipt failure is retained, never
		// falsely reported as installed-and-reported or rolled back unsafely.
		versions, readErr := ReadProjectVersions(f.versionsFile)
		if readErr != nil || versions["demo@"+f.digest] != f.digest {
			t.Fatalf("safe local mapping lost after receipt timeout: %v err=%v", versions, readErr)
		}
		assertProjectTimeoutClean(t, f)
	})
}

func TestInstallProjectParentCancellationAndDeadlineArePreserved(t *testing.T) {
	for _, mode := range []string{"cancel", "deadline"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newProjectInstallFilesFixture(t)
				f.archiveDelay.Store(int64(600 * time.Millisecond))
				transport := &projectTimeoutTransport{handler: f.handler(t)}
				options := f.optionsWithClient("https://timeout-fixture.invalid", &http.Client{Transport: transport})
				options.Timeout = time.Second
				var ctx context.Context
				var cancel context.CancelFunc
				want := context.Canceled
				if mode == "deadline" {
					ctx, cancel = context.WithTimeout(context.Background(), 250*time.Millisecond)
					want = context.DeadlineExceeded
				} else {
					ctx, cancel = context.WithCancel(context.Background())
					go func() { time.Sleep(250 * time.Millisecond); cancel() }()
				}
				defer cancel()
				start := time.Now()
				if _, err := InstallProject(ctx, options); !errors.Is(err, want) {
					t.Fatalf("upstream %s err=%v want=%v", mode, err, want)
				}
				if elapsed := time.Since(start); elapsed != 250*time.Millisecond || f.receipts != 0 {
					t.Fatalf("upstream %s virtual elapsed=%s receipts=%d", mode, elapsed, f.receipts)
				}
				if len(transport.requests) != 1 {
					t.Fatalf("upstream %s requests=%d want one download", mode, len(transport.requests))
				}
				wantDeadline := start.Add(time.Second)
				if mode == "deadline" {
					wantDeadline = start.Add(250 * time.Millisecond)
				}
				if transport.requests[0].deadline != wantDeadline {
					t.Fatalf("upstream %s download deadline=%s want=%s", mode, transport.requests[0].deadline, wantDeadline)
				}
				versions, err := ReadProjectVersions(f.versionsFile)
				if err != nil || len(versions) != 0 {
					t.Fatalf("canceled install mapped a version: %v err=%v", versions, err)
				}
				assertProjectTimeoutClean(t, f)
			})
		})
	}
}
