package agent

// Deployment discovery precedes TaskOffer: registered Run admission already
// requires a receipt. A deployment is not a task or execution authority.
import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log"
	"mime"
	"net/http"
	"net/url"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

// Keep diagnostics path/token-free. SyncOnce retains its original public
// error while the background loop may report the underlying stable code.
type projectSyncInstallFailure struct{ cause error }

func (e *projectSyncInstallFailure) Error() string { return "WORKER_PROJECT_SYNC_INSTALL_FAILED" }

var projectSyncStableCode = regexp.MustCompile(`^(?:WORKER_|ERR_)[A-Z0-9_]{1,100}$`)

func projectSyncErrorCode(err error) string {
	var install *projectSyncInstallFailure
	if errors.As(err, &install) {
		err = install.cause
	}
	var publish *projectDownloadPublishFailure
	if errors.As(err, &publish) && projectSyncStableCode.MatchString(publish.code) {
		return "WORKER_PROJECT_DOWNLOAD_PUBLISH_" + publish.code
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "WORKER_PROJECT_SYNC_DEADLINE"
	}
	if err != nil && projectSyncStableCode.MatchString(err.Error()) {
		return err.Error()
	}
	return "WORKER_PROJECT_SYNC_FAILED"
}

type ProjectSyncConfig struct {
	BaseURL, ServerName, StagingRoot string
	PollInterval, Timeout            time.Duration
	MaxVersions                      int
}

type ProjectSynchronizer struct {
	options  ProjectInstallOptions
	interval time.Duration
}

func NewProjectSynchronizer(cfg Config) (*ProjectSynchronizer, error) {
	if cfg.ProjectSync == nil {
		return nil, errors.New("WORKER_PROJECT_SYNC_NOT_CONFIGURED")
	}
	s := *cfg.ProjectSync
	if !cfg.ExecutionEnabled || !cfg.ManagedProjectsEnabled || s.PollInterval < time.Second || s.PollInterval > 5*time.Minute ||
		s.Timeout < time.Second || s.Timeout > 300*time.Second || s.MaxVersions < 1 || s.MaxVersions > 1000 {
		return nil, errors.New("WORKER_PROJECT_SYNC_CONFIG_INVALID")
	}
	if privateRunRoot(cfg.ProjectRoot) != nil {
		return nil, errors.New("WORKER_PROJECT_SYNC_PROJECT_ROOT_INVALID")
	}
	if privateRunRoot(cfg.RunRoot) != nil {
		return nil, errors.New("WORKER_PROJECT_SYNC_RUN_ROOT_INVALID")
	}
	if privateRunRoot(s.StagingRoot) != nil {
		return nil, errors.New("WORKER_PROJECT_SYNC_STAGING_ROOT_INVALID")
	}
	if validateMapPath(cfg.ProjectVersionsFile) != nil {
		return nil, errors.New("WORKER_PROJECT_SYNC_MAP_PATH_INVALID")
	}
	roots := []string{cfg.ProjectRoot, cfg.RunRoot, s.StagingRoot, filepath.Dir(cfg.ProjectVersionsFile)}
	for i, left := range roots {
		for _, right := range roots[i+1:] {
			if _, ok := pathWithin(left, right); ok {
				return nil, errors.New("WORKER_PROJECT_SYNC_PATH_OVERLAP")
			}
			if _, ok := pathWithin(right, left); ok {
				return nil, errors.New("WORKER_PROJECT_SYNC_PATH_OVERLAP")
			}
		}
	}
	u, err := url.Parse(s.BaseURL)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.Hostname() == "" || u.User != nil ||
		u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.Opaque != "" || u.RawPath != "" ||
		(u.Path != "" && u.Path != "/") || strings.ContainsAny(u.Host, "\\ \r\n\t") ||
		s.ServerName == "" || len(s.ServerName) > 253 || strings.ContainsAny(s.ServerName, " /\\?#@%\r\n\t") {
		return nil, errors.New("WORKER_PROJECT_SYNC_ENDPOINT_INVALID")
	}
	// Same Agent keypair and pinned CA; only the artifact ServerName differs.
	tlsCfg, err := clientTLSConfig(cfg)
	if err != nil {
		return nil, err
	}
	tlsCfg.ServerName, tlsCfg.NextProtos = s.ServerName, []string{"http/1.1"}
	sum := sha256.Sum256(tlsCfg.Certificates[0].Certificate[0])
	client := &http.Client{Timeout: s.Timeout, Transport: &http.Transport{
		TLSClientConfig: tlsCfg, Proxy: nil, DisableCompression: true, ForceAttemptHTTP2: false,
		TLSHandshakeTimeout: 10 * time.Second, ResponseHeaderTimeout: 15 * time.Second,
	}, CheckRedirect: func(*http.Request, []*http.Request) error { return errors.New("WORKER_PROJECT_SYNC_REDIRECT_REJECTED") }}
	return &ProjectSynchronizer{options: ProjectInstallOptions{BaseURL: s.BaseURL,
		Root: cfg.ProjectRoot, StagingRoot: s.StagingRoot, VersionsFile: cfg.ProjectVersionsFile,
		WorkerID: cfg.WorkerID, CertificateSHA256: hex.EncodeToString(sum[:]), Client: client,
		Timeout: s.Timeout, MaxVersions: s.MaxVersions}, interval: s.PollInterval}, nil
}

type pendingDeployment struct {
	GrantID        string `json:"grant_id"`
	ProjectID      string `json:"project_id"`
	ArchiveSHA256  string `json:"archive_sha256"`
	ManifestSHA256 string `json:"manifest_sha256"`
}

// SyncOnce validates the whole bounded page before writing local state.
// InstallProject still rechecks digest/grant via artifact and receipt routes.
func (s *ProjectSynchronizer) SyncOnce(ctx context.Context) (int, error) {
	if ctx == nil || s == nil || s.options.Client == nil {
		return 0, errors.New("WORKER_PROJECT_SYNC_INVALID")
	}
	pollCtx, cancel := context.WithTimeout(ctx, s.options.Timeout)
	defer cancel()
	u, err := url.Parse(s.options.BaseURL)
	if err != nil || u.Scheme != "https" || u.Host == "" {
		return 0, errors.New("WORKER_PROJECT_SYNC_ENDPOINT_INVALID")
	}
	u.Path, u.RawPath = path.Join(u.Path, "internal/v1/deployments/pending"), ""
	req, err := http.NewRequestWithContext(pollCtx, http.MethodGet, u.String(), nil)
	if err != nil {
		return 0, errors.New("WORKER_PROJECT_SYNC_REQUEST_INVALID")
	}
	req.Header.Set("Accept", "application/json")
	client := *s.options.Client
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return errors.New("WORKER_PROJECT_SYNC_REDIRECT_REJECTED") }
	resp, err := client.Do(req)
	if err != nil {
		return 0, errors.New("WORKER_PROJECT_SYNC_FETCH_FAILED")
	}
	defer resp.Body.Close()
	media, _, parseErr := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if resp.StatusCode != http.StatusOK || parseErr != nil || media != "application/json" || resp.ContentLength < 0 ||
		resp.ContentLength > 32768 || len(resp.TransferEncoding) != 0 || resp.Header.Get("Content-Encoding") != "" || resp.Uncompressed {
		return 0, errors.New("WORKER_PROJECT_SYNC_RESPONSE_INVALID")
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 32769))
	if err != nil || int64(len(raw)) != resp.ContentLength || len(raw) > 32768 || !jsonUnique(raw) {
		return 0, errors.New("WORKER_PROJECT_SYNC_RESPONSE_INVALID")
	}
	var page struct {
		WorkerID    string              `json:"worker_id"`
		Certificate string              `json:"certificate_sha256"`
		Deployments []pendingDeployment `json:"deployments"`
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&page) != nil || decoder.Decode(new(any)) != io.EOF || page.Deployments == nil || len(page.Deployments) > 16 ||
		page.WorkerID != s.options.WorkerID || page.Certificate != s.options.CertificateSHA256 {
		return 0, errors.New("WORKER_PROJECT_SYNC_BINDING_INVALID")
	}
	seen := map[string]bool{}
	for _, d := range page.Deployments {
		if !uuidPattern.MatchString(d.GrantID) || seen[d.GrantID] || !projectIDPattern.MatchString(d.ProjectID) ||
			!projectDigestPattern.MatchString(d.ArchiveSHA256) || !projectDigestPattern.MatchString(d.ManifestSHA256) {
			return 0, errors.New("WORKER_PROJECT_SYNC_BINDING_INVALID")
		}
		seen[d.GrantID] = true
	}
	cancel() // Discovery has its own timeout, independent of each install.
	installed := 0
	var firstError error
	for _, d := range page.Deployments {
		o := s.options
		o.GrantID, o.ProjectID, o.Digest, o.ManifestSHA256 = d.GrantID, d.ProjectID, d.ArchiveSHA256, d.ManifestSHA256
		if _, err := InstallProject(ctx, o); err != nil {
			// One invalid archive must not starve the remaining page entries.
			if firstError == nil {
				firstError = &projectSyncInstallFailure{cause: err}
			}
		} else {
			installed++
		}
		if ctx.Err() != nil {
			return installed, ctx.Err()
		}
	}
	if ctx.Err() == nil {
		maybePruneUnusedProjectVersions(s.options.Root, s.options.VersionsFile)
	}
	return installed, firstError
}

// Run is cancellation-bound and sequential: no overlapping polls or installs.
// Errors never produce success receipts and are retried on the fixed interval.
func (s *ProjectSynchronizer) Run(ctx context.Context) error {
	if ctx == nil || s == nil || s.interval < time.Second {
		return errors.New("WORKER_PROJECT_SYNC_INVALID")
	}
	defer s.options.Client.CloseIdleConnections()
	for {
		if _, err := s.SyncOnce(ctx); err != nil && ctx.Err() == nil {
			log.Printf("WORKER_PROJECT_SYNC_ERROR code=%s", projectSyncErrorCode(err))
		}
		if err := sleep(ctx, s.interval); err != nil {
			return err
		}
	}
}
