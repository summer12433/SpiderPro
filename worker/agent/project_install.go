package agent

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"crawler-platform/contracts/worker/project"
)

type ProjectInstallOptions struct {
	BaseURL, Root, StagingRoot, VersionsFile string
	WorkerID, GrantID, ProjectID, Digest     string
	CertificateSHA256                        string
	ManifestSHA256                           string
	Client                                   *http.Client
	Timeout                                  time.Duration
	MaxVersions                              int
}

type ProjectInstallResult struct {
	Status, ProjectVersionID, ArchiveSHA256, ManifestSHA256 string
	ReceiptStatus                                           string
	Manifest                                                project.Manifest
	MappingUpdated, Replayed                                bool
}

const defaultProjectInstallLockStaleAge = 10 * time.Minute

var (
	projectInstallLockMu       sync.Mutex
	projectInstallLockStaleAge = defaultProjectInstallLockStaleAge
)

type projectLockMeta struct {
	PID       int    `json:"pid"`
	CreatedAt string `json:"created_at,omitempty"`
}

func isStaleProjectLock(lease string, staleAge time.Duration) bool {
	info, err := os.Lstat(lease)
	if err != nil {
		return false
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return false
	}
	if raw, rErr := os.ReadFile(lease); rErr == nil && len(raw) > 0 && len(raw) <= 512 {
		var meta projectLockMeta
		if json.Unmarshal(raw, &meta) == nil && meta.PID > 0 {
			if meta.PID == os.Getpid() {
				return false
			}
			if !processAlive(meta.PID) {
				return true
			}
			return staleAge > 0 && time.Since(info.ModTime()) > staleAge
		}
	}
	return staleAge > 0 && time.Since(info.ModTime()) > staleAge
}

func acquireProjectLock(lease, busyCode, failCode string) error {
	projectInstallLockMu.Lock()
	defer projectInstallLockMu.Unlock()
	createAt := func(target string) error {
		lock, err := os.OpenFile(target, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return err
		}
		meta, _ := json.Marshal(projectLockMeta{
			PID:       os.Getpid(),
			CreatedAt: time.Now().UTC().Format(time.RFC3339Nano),
		})
		_, writeErr := lock.Write(append(meta, '\n'))
		closeErr := lock.Close()
		if writeErr != nil || closeErr != nil {
			_ = os.Remove(target)
			return errors.New(failCode)
		}
		return nil
	}
	err := createAt(lease)
	if err == nil {
		return nil
	}
	if !errors.Is(err, os.ErrExist) {
		return errors.New(busyCode)
	}
	if !isStaleProjectLock(lease, projectInstallLockStaleAge) {
		return errors.New(busyCode)
	}
	// Serialize stale-lock recovery across processes via an exclusive recovery
	// guard and rename-before-unlink so two concurrent processes observing the
	// same stale lock cannot unlink each other's freshly created lockfile.
	recoverLock := lease + ".recover"
	if rErr := createAt(recoverLock); rErr != nil {
		if !errors.Is(rErr, os.ErrExist) || !isStaleProjectLock(recoverLock, projectInstallLockStaleAge) {
			return errors.New(busyCode)
		}
		staleRecover := fmt.Sprintf("%s.stale-%d-%d", recoverLock, os.Getpid(), time.Now().UnixNano())
		if renErr := os.Rename(recoverLock, staleRecover); renErr != nil {
			return errors.New(busyCode)
		}
		_ = os.Remove(staleRecover)
		if rErr = createAt(recoverLock); rErr != nil {
			return errors.New(busyCode)
		}
	}
	defer func() { _ = os.Remove(recoverLock) }()
	if !isStaleProjectLock(lease, projectInstallLockStaleAge) {
		return errors.New(busyCode)
	}
	staleTmp := fmt.Sprintf("%s.stale-%d-%d", lease, os.Getpid(), time.Now().UnixNano())
	if renErr := os.Rename(lease, staleTmp); renErr != nil {
		if !os.IsNotExist(renErr) {
			return errors.New(busyCode)
		}
	} else {
		_ = os.Remove(staleTmp)
	}
	log.Printf("WORKER_PROJECT_LOCK_STALE_RECOVERED")
	if err = createAt(lease); err != nil {
		if err.Error() == failCode {
			return err
		}
		return errors.New(busyCode)
	}
	return nil
}

func cleanupStalePublishStaging(versionsDir string, entries []os.DirEntry) bool {
	removed := false
	for _, e := range entries {
		name := e.Name()
		if !strings.HasPrefix(name, ".tmp-publish-") {
			continue
		}
		full := filepath.Join(versionsDir, name)
		info, err := os.Lstat(full)
		if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			continue
		}
		if os.RemoveAll(full) == nil {
			removed = true
		}
	}
	return removed
}

func countQuotaVersionEntries(entries []os.DirEntry) int {
	n := 0
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".tmp-publish-") {
			continue
		}
		n++
	}
	return n
}

// InstallProject publishes and commits the local map before reporting. A
// failed receipt is not local rollback: safe installed bytes/map remain and
// the same explicit grant can be retried. No archive code is executed here.
func InstallProject(ctx context.Context, o ProjectInstallOptions) (ProjectInstallResult, error) {
	var result ProjectInstallResult
	if ctx == nil || o.Client == nil || !workerIDPattern.MatchString(o.WorkerID) ||
		!uuidPattern.MatchString(o.GrantID) || !projectIDPattern.MatchString(o.ProjectID) ||
		!projectDigestPattern.MatchString(o.Digest) || !projectDigestPattern.MatchString(o.CertificateSHA256) {
		return result, errors.New("WORKER_PROJECT_INSTALL_INVALID")
	}
	if o.ManifestSHA256 != "" && !projectDigestPattern.MatchString(o.ManifestSHA256) {
		return result, errors.New("WORKER_PROJECT_INSTALL_INVALID")
	}
	if o.Timeout == 0 {
		o.Timeout = 120 * time.Second
	}
	if o.Timeout < time.Second || o.Timeout > 300*time.Second {
		return result, errors.New("WORKER_PROJECT_INSTALL_TIMEOUT_INVALID")
	}
	ctx, cancel := context.WithTimeout(ctx, o.Timeout)
	defer cancel()
	if o.MaxVersions == 0 {
		o.MaxVersions = 100
	}
	if o.MaxVersions < 1 || o.MaxVersions > 1000 || privateRunRoot(o.Root) != nil ||
		privateRunRoot(o.StagingRoot) != nil || privateRunRoot(filepath.Dir(o.VersionsFile)) != nil {
		return result, errors.New("WORKER_PROJECT_INSTALL_PATH_INVALID")
	}
	for _, pair := range [][2]string{{o.Root, o.StagingRoot}, {o.Root, filepath.Dir(o.VersionsFile)}, {o.StagingRoot, filepath.Dir(o.VersionsFile)}} {
		if _, ok := pathWithin(pair[0], pair[1]); ok {
			return result, errors.New("WORKER_PROJECT_INSTALL_PATH_OVERLAP")
		}
		if _, ok := pathWithin(pair[1], pair[0]); ok {
			return result, errors.New("WORKER_PROJECT_INSTALL_PATH_OVERLAP")
		}
	}
	// Each shared resource has an exclusive lease. This bounds staging and
	// publication even if cooperating callers accidentally use different maps
	// or staging directories. Stale crash leftovers from dead processes (or
	// lockfiles well past max install timeout) are safely recovered.
	leases := []string{filepath.Join(o.Root, ".project-install.lock"), filepath.Join(o.StagingRoot, ".project-install.lock"), o.VersionsFile + ".install.lock"}
	owned := []string{}
	defer func() {
		for _, name := range owned {
			_ = os.Remove(name)
		}
	}()
	for _, lease := range leases {
		if err := acquireProjectLock(lease, "WORKER_PROJECT_INSTALL_BUSY", "WORKER_PROJECT_INSTALL_LOCK_FAILED"); err != nil {
			return result, err
		}
		owned = append(owned, lease)
	}
	version := o.ProjectID + "@" + o.Digest
	bindings, err := ReadProjectVersions(o.VersionsFile)
	if err != nil {
		return result, err
	}
	if old, exists := bindings[version]; exists && old != o.Digest {
		return result, errors.New("WORKER_PROJECT_MAP_CONFLICT")
	}
	versions := filepath.Join(o.Root, "versions")
	if entries, err := os.ReadDir(versions); err == nil {
		if cleanupStalePublishStaging(versions, entries) {
			if refreshed, rErr := os.ReadDir(versions); rErr == nil {
				entries = refreshed
			}
		}
		if countQuotaVersionEntries(entries) >= o.MaxVersions {
			if _, statErr := os.Lstat(filepath.Join(versions, o.Digest)); statErr != nil {
				// Before rejecting on MaxVersions quota, compact superseded version-map
				// entries and prune unreferenced cached versions so active workers roll
				// over cleanly instead of locking out permanently.
				now := time.Now().UTC()
				if o.MaxVersions > 1 {
					pruneKeep := defaultProjectKeepPerProject
					if pruneKeep >= o.MaxVersions {
						pruneKeep = o.MaxVersions - 1
					}
					if pruneKeep < 1 {
						pruneKeep = 1
					}
					_, _ = compactProjectVersionsFileWithLimit(ctx, o.VersionsFile, o.Root, pruneKeep, o.MaxVersions-1)
					_, _ = PruneUnusedProjectVersions(o.Root, o.VersionsFile, pruneKeep, defaultProjectMinAge, now)
					if after, rErr := os.ReadDir(versions); rErr == nil && countQuotaVersionEntries(after) >= o.MaxVersions {
						_, _ = PruneUnusedProjectVersions(o.Root, o.VersionsFile, pruneKeep, 0, now)
					}
					if after, rErr := os.ReadDir(versions); rErr == nil && countQuotaVersionEntries(after) >= o.MaxVersions {
						_, _ = PruneUnusedProjectVersions(o.Root, o.VersionsFile, 1, 0, now)
					}
				}
				if after, rErr := os.ReadDir(versions); rErr == nil && countQuotaVersionEntries(after) >= o.MaxVersions {
					_, _ = pruneUnusedProjectVersions(o.Root, o.VersionsFile, 0, 0, now)
				}
				if refreshed, rErr := ReadProjectVersions(o.VersionsFile); rErr == nil {
					bindings = refreshed
				}
				if after, rErr := os.ReadDir(versions); rErr == nil {
					entries = after
				}
				if countQuotaVersionEntries(entries) >= o.MaxVersions {
					return result, errors.New("WORKER_PROJECT_INSTALL_QUOTA")
				}
			}
		}
	} else if !os.IsNotExist(err) {
		return result, errors.New("WORKER_PROJECT_INSTALL_STORAGE_FAILED")
	}
	var manifest project.Manifest
	usedCached := false
	if old, mapped := bindings[version]; mapped && old == o.Digest && o.ManifestSHA256 != "" {
		if cached, rErr := project.Resolve(ctx, o.Root, o.Digest); rErr == nil && manifestDigest(cached) == o.ManifestSHA256 {
			manifest = cached
			usedCached = true
		}
	}
	if !usedCached {
		manifest, err = (ProjectDownloader{BaseURL: o.BaseURL, Client: o.Client, Timeout: o.Timeout,
			StagingRoot: o.StagingRoot}).FetchAndPublish(ctx, o.Root, o.ProjectID, version, o.Digest)
		if err != nil {
			return result, err
		}
	}
	if err = ctx.Err(); err != nil {
		return result, err
	}
	if o.ManifestSHA256 != "" && manifestDigest(manifest) != o.ManifestSHA256 {
		return result, errors.New("WORKER_PROJECT_MANIFEST_MISMATCH")
	}
	retainLimit := defaultProjectKeepPerProject
	if o.MaxVersions < retainLimit {
		retainLimit = o.MaxVersions
	}
	updated, err := writeProjectVersionsWithLimit(ctx, o.VersionsFile, o.Root, version, o.Digest, retainLimit, o.MaxVersions)
	if err != nil {
		return result, err
	}
	filesJSON, err := json.Marshal(manifest.Files)
	if err != nil {
		return result, errors.New("WORKER_PROJECT_MANIFEST_INVALID")
	}
	sum := sha256.Sum256(filesJSON)
	manifestSHA := hex.EncodeToString(sum[:])
	result = ProjectInstallResult{ProjectVersionID: version, ArchiveSHA256: o.Digest,
		ManifestSHA256: manifestSHA, Manifest: manifest, MappingUpdated: updated}
	replayed, err := reportProjectReceipt(ctx, o, manifestSHA)
	if err != nil {
		return result, err
	}
	result.Status, result.ReceiptStatus, result.Replayed = "INSTALLED_AND_REPORTED", "WORKER_REPORTED_ARCHIVE", replayed
	return result, nil
}

func reportProjectReceipt(ctx context.Context, o ProjectInstallOptions, manifest string) (bool, error) {
	base, err := url.Parse(o.BaseURL)
	if err != nil || base.Scheme != "https" || base.Host == "" || base.User != nil ||
		base.RawQuery != "" || base.Fragment != "" {
		return false, errors.New("WORKER_PROJECT_RECEIPT_ENDPOINT_INVALID")
	}
	base.Path = path.Join(base.Path, "internal", "v1", "deployments", o.GrantID, "receipt")
	base.RawPath = ""
	raw, _ := json.Marshal(map[string]string{"archive_sha256": o.Digest, "manifest_sha256": manifest})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base.String(), bytes.NewReader(raw))
	if err != nil {
		return false, errors.New("WORKER_PROJECT_RECEIPT_REQUEST_FAILED")
	}
	req.Header.Set("Content-Type", "application/json")
	client := *o.Client
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return errors.New("WORKER_PROJECT_REDIRECT_REJECTED") }
	resp, err := client.Do(req)
	if err != nil {
		return false, errors.New("WORKER_PROJECT_RECEIPT_SEND_FAILED")
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 || resp.Header.Get("Content-Encoding") != "" || resp.Uncompressed ||
		!strings.HasPrefix(resp.Header.Get("Content-Type"), "application/json") || resp.ContentLength < 0 || resp.ContentLength > 8192 || len(resp.TransferEncoding) != 0 {
		return false, errors.New("WORKER_PROJECT_RECEIPT_RESPONSE_INVALID")
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 8193))
	if err != nil || int64(len(data)) != resp.ContentLength || len(data) > 8192 || !jsonUnique(data) {
		return false, errors.New("WORKER_PROJECT_RECEIPT_RESPONSE_INVALID")
	}
	var receipt struct {
		GrantID, WorkerID, ProjectID, Archive, Manifest, Certificate, Status string
		Replayed                                                             bool
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(data, &fields) != nil {
		return false, errors.New("WORKER_PROJECT_RECEIPT_RESPONSE_INVALID")
	}
	for key, target := range map[string]*string{"grant_id": &receipt.GrantID, "worker_id": &receipt.WorkerID,
		"project_id": &receipt.ProjectID, "archive_sha256": &receipt.Archive, "manifest_sha256": &receipt.Manifest,
		"certificate_sha256": &receipt.Certificate, "status": &receipt.Status} {
		if json.Unmarshal(fields[key], target) != nil {
			return false, errors.New("WORKER_PROJECT_RECEIPT_RESPONSE_INVALID")
		}
	}
	if json.Unmarshal(fields["replayed"], &receipt.Replayed) != nil || receipt.GrantID != o.GrantID ||
		receipt.WorkerID != o.WorkerID || receipt.ProjectID != o.ProjectID || receipt.Archive != o.Digest ||
		receipt.Manifest != manifest || receipt.Certificate != o.CertificateSHA256 || receipt.Status != "WORKER_REPORTED_ARCHIVE" {
		return false, errors.New("WORKER_PROJECT_RECEIPT_BINDING_MISMATCH")
	}
	return receipt.Replayed, nil
}
