package agent

import (
	"archive/zip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"crawler-platform/contracts/worker/project"
)

func downloadFixture(t *testing.T) ([]byte, string) {
	t.Helper()
	var b strings.Builder
	zw := zip.NewWriter(&stringWriter{b: &b})
	entry, err := zw.Create("main.py")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = entry.Write([]byte("print('downloaded')\n")); err != nil {
		t.Fatal(err)
	}
	if err = zw.Close(); err != nil {
		t.Fatal(err)
	}
	raw := []byte(b.String())
	sum := sha256.Sum256(raw)
	return raw, hex.EncodeToString(sum[:])
}

type stringWriter struct{ b *strings.Builder }

func (w *stringWriter) Write(p []byte) (int, error) { return w.b.Write(p) }

func downloadRoot(t *testing.T) string {
	t.Helper()
	d := t.TempDir()
	root := filepath.Join(d, "projects")
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	secureManagedFixture(t, root)
	return root
}

func TestProjectDownloaderPublishesVerifiedArchive(t *testing.T) {
	raw, digest := downloadFixture(t)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/internal/v1/projects/demo/versions/"+digest+"/archive" {
			t.Errorf("path=%q", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/zip")
		w.Header().Set("Content-Length", stringInt(len(raw)))
		_, _ = w.Write(raw)
	}))
	defer server.Close()
	client := server.Client()
	manifest, err := (ProjectDownloader{BaseURL: server.URL, Client: client}).FetchAndPublish(context.Background(), downloadRoot(t), "demo", "demo@"+digest, digest)
	if err != nil {
		t.Fatal(err)
	}
	if manifest.Digest != digest {
		t.Fatalf("digest=%q", manifest.Digest)
	}
}

func TestProjectDownloaderRejectsRedirectAndBadResponse(t *testing.T) {
	raw, digest := downloadFixture(t)
	root := downloadRoot(t)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", "https://other.invalid/archive")
		w.WriteHeader(http.StatusFound)
	}))
	defer server.Close()
	_, err := (ProjectDownloader{BaseURL: server.URL, Client: server.Client()}).FetchAndPublish(context.Background(), root, "demo", "demo@"+digest, digest)
	if err == nil || !strings.Contains(err.Error(), "DOWNLOAD_FAILED") {
		t.Fatalf("err=%v", err)
	}
	_ = raw
	if _, err = (ProjectDownloader{BaseURL: "http://127.0.0.1:1"}).FetchAndPublish(context.Background(), root, "demo", "demo@"+digest, digest); err == nil {
		t.Fatal("plain HTTP accepted")
	}
}

func TestProjectDownloaderRejectsDigestMismatchWithoutPublishing(t *testing.T) {
	raw, digest := downloadFixture(t)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/zip")
		w.Header().Set("Content-Length", stringInt(len(raw)))
		_, _ = w.Write(append(raw, 'x'))
	}))
	defer server.Close()
	root := downloadRoot(t)
	if _, err := (ProjectDownloader{BaseURL: server.URL, Client: server.Client()}).FetchAndPublish(context.Background(), root, "demo", "demo@"+digest, digest); err == nil {
		t.Fatal("digest mismatch accepted")
	}
	if _, err := project.Resolve(context.Background(), root, digest); err == nil {
		t.Fatal("mismatched archive published")
	}
}

func stringInt(n int) string { return fmt.Sprintf("%d", n) }
