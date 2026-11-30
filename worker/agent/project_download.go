package agent

// This file is the first Worker-side artifact download slice. It deliberately
// stops at a strict, injectable HTTPS fetch followed by the existing immutable
// local project.Publish path. It does not add a URL to the frozen task proto,
// does not talk to PostgreSQL/Redis, and does not claim a deployment receipt.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"regexp"
	"strings"
	"time"

	"crawler-platform/contracts/worker/project"
)

const maxProjectDownloadBytes int64 = 32 << 20

var projectIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)
var projectDigestPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

// ProjectDownloader fetches one digest-addressed archive from an explicitly
// configured HTTPS endpoint. The HTTP client is injected so tests can exercise
// all response guards without opening a production connection.
type ProjectDownloader struct {
	BaseURL string
	Client  *http.Client
	Timeout time.Duration
	// StagingRoot is mandatory for installation composition; a blank value
	// retains the original library-only local fixture API.
	StagingRoot string
}

func (d ProjectDownloader) FetchAndPublish(ctx context.Context, root, projectID, versionID, archiveDigest string) (project.Manifest, error) {
	var zero project.Manifest
	if ctx == nil {
		return zero, errors.New("WORKER_PROJECT_DOWNLOAD_CONTEXT_REQUIRED")
	}
	if err := privateRunRoot(root); err != nil {
		return zero, errors.New("WORKER_PROJECT_DOWNLOAD_ROOT_INVALID")
	}
	staging := d.StagingRoot
	if staging == "" {
		staging = root
	} else {
		if privateRunRoot(staging) != nil {
			return zero, errors.New("WORKER_PROJECT_DOWNLOAD_STAGING_INVALID")
		}
		if _, ok := pathWithin(root, staging); ok {
			return zero, errors.New("WORKER_PROJECT_DOWNLOAD_STAGING_OVERLAP")
		}
		if _, ok := pathWithin(staging, root); ok {
			return zero, errors.New("WORKER_PROJECT_DOWNLOAD_STAGING_OVERLAP")
		}
	}
	bounded := d.Timeout
	if bounded == 0 {
		bounded = 120 * time.Second
	}
	if bounded < time.Second || bounded > 300*time.Second {
		return zero, errors.New("WORKER_PROJECT_DOWNLOAD_TIMEOUT_INVALID")
	}
	ctx, cancel := context.WithTimeout(ctx, bounded)
	defer cancel()
	if !projectIDPattern.MatchString(projectID) || !projectDigestPattern.MatchString(archiveDigest) || versionID != projectID+"@"+archiveDigest {
		return zero, errors.New("WORKER_PROJECT_DOWNLOAD_VERSION_INVALID")
	}
	base, err := url.Parse(d.BaseURL)
	if err != nil || base.Scheme != "https" || base.Host == "" || base.User != nil || base.RawQuery != "" || base.Fragment != "" {
		return zero, errors.New("WORKER_PROJECT_DOWNLOAD_ENDPOINT_INVALID")
	}
	// A configured base path is allowed, but it is never taken from a task.
	base.Path = path.Join(base.Path, "internal", "v1", "projects", projectID, "versions", archiveDigest, "archive")
	base.RawPath = ""
	client := d.Client
	if client == nil {
		client = &http.Client{}
	}
	copyClient := *client
	copyClient.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		return errors.New("WORKER_PROJECT_DOWNLOAD_REDIRECT_REJECTED")
	}
	if d.Timeout > 0 {
		copyClient.Timeout = d.Timeout
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base.String(), nil)
	if err != nil {
		return zero, errors.New("WORKER_PROJECT_DOWNLOAD_REQUEST_INVALID")
	}
	req.Header.Set("Accept", "application/zip")
	resp, err := copyClient.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return zero, ctx.Err()
		}
		return zero, errors.New("WORKER_PROJECT_DOWNLOAD_FAILED")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return zero, fmt.Errorf("WORKER_PROJECT_DOWNLOAD_STATUS_%d", resp.StatusCode)
	}
	if strings.TrimSpace(resp.Header.Get("Content-Type")) != "application/zip" || resp.Header.Get("Content-Encoding") != "" || resp.Header.Get("Transfer-Encoding") != "" || resp.Uncompressed || len(resp.TransferEncoding) != 0 {
		return zero, errors.New("WORKER_PROJECT_DOWNLOAD_RESPONSE_INVALID")
	}
	if resp.ContentLength < 0 || resp.ContentLength > maxProjectDownloadBytes {
		return zero, errors.New("WORKER_PROJECT_DOWNLOAD_LENGTH_INVALID")
	}

	tmp, err := os.CreateTemp(staging, ".project-download-*.zip")
	if err != nil {
		return zero, errors.New("WORKER_PROJECT_DOWNLOAD_STAGING_FAILED")
	}
	tmpName := tmp.Name()
	cleanup := func() { _ = tmp.Close(); _ = os.Remove(tmpName) }
	defer cleanup()
	hash := sha256.New()
	count, err := io.Copy(io.MultiWriter(tmp, hash), io.LimitReader(resp.Body, maxProjectDownloadBytes+1))
	if err != nil {
		return zero, errors.New("WORKER_PROJECT_DOWNLOAD_READ_FAILED")
	}
	if count > maxProjectDownloadBytes || (resp.ContentLength >= 0 && count != resp.ContentLength) {
		return zero, errors.New("WORKER_PROJECT_DOWNLOAD_LENGTH_MISMATCH")
	}
	if hex.EncodeToString(hash.Sum(nil)) != archiveDigest {
		return zero, errors.New("WORKER_PROJECT_DOWNLOAD_DIGEST_MISMATCH")
	}
	if err := tmp.Sync(); err != nil || tmp.Close() != nil {
		return zero, errors.New("WORKER_PROJECT_DOWNLOAD_SYNC_FAILED")
	}
	manifest, err := project.PublishWithLimits(ctx, root, tmpName, archiveDigest, project.Limits{
		MaxArchiveBytes: 32 << 20, MaxTotalBytes: 128 << 20, MaxFileBytes: 16 << 20,
		MaxEntryCount: 512, MaxPathLen: 4096, MaxCompressionRatio: 100,
	})
	if err != nil {
		return zero, &projectDownloadPublishFailure{code: project.CodeOf(err)}
	}
	return manifest, nil
}

type projectDownloadPublishFailure struct{ code string }

func (e *projectDownloadPublishFailure) Error() string {
	return "WORKER_PROJECT_DOWNLOAD_PUBLISH_FAILED"
}
