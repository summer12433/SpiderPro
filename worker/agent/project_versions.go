package agent

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	v2 "crawler-platform/contracts/gen/agent/v2"
	"crawler-platform/contracts/worker/project"
)

var mappedVersionID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:@/-]{0,255}$`)

// ReadProjectVersions reads a private, bounded project_version_id -> archive
// digest map. A missing map is an empty map; malformed or unsafe maps fail
// closed. It never follows links or accepts duplicate JSON keys.
func ReadProjectVersions(path string) (map[string]string, error) {
	if err := validateMapPath(path); err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return map[string]string{}, nil
	}
	if err != nil || len(raw) > 1<<20 || !uniqueMapJSON(raw) {
		return nil, errors.New("WORKER_PROJECT_MAP_INVALID")
	}
	var versions map[string]string
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if dec.Decode(&versions) != nil || dec.Decode(new(any)) != io.EOF || versions == nil || len(versions) > 1024 {
		return nil, errors.New("WORKER_PROJECT_MAP_INVALID")
	}
	for id, digest := range versions {
		if !mappedVersionID.MatchString(id) || !projectDigestPattern.MatchString(digest) {
			return nil, errors.New("WORKER_PROJECT_MAP_INVALID")
		}
	}
	return versions, nil
}

func validateMapPath(path string) error {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return errors.New("WORKER_PROJECT_MAP_INVALID")
	}
	parent := filepath.Dir(path)
	if err := project.CheckRoot(parent); err != nil {
		return errors.New("WORKER_PROJECT_MAP_INVALID")
	}
	if info, err := os.Lstat(path); err == nil {
		if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Size() > 1<<20 {
			return errors.New("WORKER_PROJECT_MAP_INVALID")
		}
	} else if !os.IsNotExist(err) {
		return errors.New("WORKER_PROJECT_MAP_INVALID")
	}
	return nil
}

func uniqueMapJSON(raw []byte) bool {
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil || tok != json.Delim('{') {
		return false
	}
	seen := map[string]bool{}
	for dec.More() {
		k, e := dec.Token()
		if e != nil {
			return false
		}
		key, ok := k.(string)
		if !ok || seen[key] {
			return false
		}
		seen[key] = true
		var v json.RawMessage
		if dec.Decode(&v) != nil {
			return false
		}
	}
	end, err := dec.Token()
	return err == nil && end == json.Delim('}') && dec.Decode(new(any)) == io.EOF
}

func splitCanonicalProjectVersionKey(versionID, digest string) (string, bool) {
	projID, suffix, ok := strings.Cut(versionID, "@")
	if !ok || !projectIDPattern.MatchString(projID) || suffix != digest || !projectDigestPattern.MatchString(digest) {
		return "", false
	}
	return projID, true
}

func compactVersionMap(versions map[string]string, projectRoot, protectVersionID string, keepPerProject int) int {
	return compactVersionMapWithLimit(versions, projectRoot, protectVersionID, keepPerProject, 0)
}

func compactVersionMapWithLimit(versions map[string]string, projectRoot, protectVersionID string, keepPerProject, maxTotal int) int {
	if keepPerProject < 1 {
		keepPerProject = defaultProjectKeepPerProject
	}
	type entry struct {
		versionID string
		digest    string
		protected bool
		onDisk    bool
		modTime   time.Time
	}
	byProject := map[string][]entry{}
	for id, dig := range versions {
		projID, ok := splitCanonicalProjectVersionKey(id, dig)
		if !ok {
			continue
		}
		e := entry{
			versionID: id,
			digest:    dig,
			protected: id == protectVersionID,
		}
		if projectRoot != "" {
			if info, err := os.Lstat(filepath.Join(projectRoot, "versions", dig)); err == nil && info.Mode()&os.ModeSymlink == 0 && info.IsDir() {
				e.onDisk = true
				e.modTime = info.ModTime()
			}
		}
		byProject[projID] = append(byProject[projID], e)
	}
	removed := 0
	for projID, items := range byProject {
		sort.Slice(items, func(i, j int) bool {
			if items[i].protected != items[j].protected {
				return items[i].protected
			}
			if projectRoot != "" && items[i].onDisk != items[j].onDisk {
				return items[i].onDisk
			}
			if !items[i].modTime.Equal(items[j].modTime) {
				return items[i].modTime.After(items[j].modTime)
			}
			return items[i].versionID > items[j].versionID
		})
		if len(items) > keepPerProject {
			for _, drop := range items[keepPerProject:] {
				delete(versions, drop.versionID)
				removed++
			}
			items = items[:keepPerProject]
		}
		byProject[projID] = items
	}
	if maxTotal > 0 && len(versions) > maxTotal {
		maxLen := 0
		for _, items := range byProject {
			if len(items) > maxLen {
				maxLen = len(items)
			}
		}
		// Global quota fallback: shrink per-project retention step-by-step down to 1,
		// evicting globally oldest (LRU) surplus entries at each tier while keeping
		// every project's latest active version (index 0) and protectVersionID intact.
		for tier := maxLen - 1; tier >= 1 && len(versions) > maxTotal; tier-- {
			var surplus []entry
			for _, items := range byProject {
				if len(items) > tier {
					cand := items[tier]
					if !cand.protected {
						surplus = append(surplus, cand)
					}
				}
			}
			sort.Slice(surplus, func(i, j int) bool {
				if projectRoot != "" && surplus[i].onDisk != surplus[j].onDisk {
					return !surplus[i].onDisk
				}
				if !surplus[i].modTime.Equal(surplus[j].modTime) {
					return surplus[i].modTime.Before(surplus[j].modTime)
				}
				return surplus[i].versionID < surplus[j].versionID
			})
			for _, drop := range surplus {
				if len(versions) <= maxTotal {
					break
				}
				if _, exists := versions[drop.versionID]; exists {
					delete(versions, drop.versionID)
					removed++
				}
			}
		}
	}
	return removed
}

func persistProjectVersionsLocked(path string, versions map[string]string) error {
	body := sortedMapJSON(versions)
	parent := filepath.Dir(path)
	tmp, err := os.CreateTemp(parent, ".project-versions-*.tmp")
	if err != nil {
		return errors.New("WORKER_PROJECT_MAP_WRITE_FAILED")
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if err = tmp.Chmod(0600); err == nil {
		_, err = tmp.Write(append(body, '\n'))
	}
	if err == nil {
		err = tmp.Sync()
	}
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return errors.New("WORKER_PROJECT_MAP_WRITE_FAILED")
	}
	if err = replaceProjectVersions(tmpName, path); err != nil {
		return errors.New("WORKER_PROJECT_MAP_WRITE_FAILED")
	}
	if err = syncProjectVersionsDir(parent); err != nil {
		return errors.New("WORKER_PROJECT_MAP_WRITE_FAILED")
	}
	return nil
}

func writeProjectVersions(ctx context.Context, path, versionID, archiveDigest string) (bool, error) {
	return writeProjectVersionsWithRetain(ctx, path, "", versionID, archiveDigest, defaultProjectKeepPerProject)
}

func writeProjectVersionsWithRetain(ctx context.Context, path, projectRoot, versionID, archiveDigest string, keepPerProject int) (bool, error) {
	return writeProjectVersionsWithLimit(ctx, path, projectRoot, versionID, archiveDigest, keepPerProject, 0)
}

func writeProjectVersionsWithLimit(ctx context.Context, path, projectRoot, versionID, archiveDigest string, keepPerProject, maxTotal int) (bool, error) {
	if err := validateMapPath(path); err != nil {
		return false, err
	}
	if !mappedVersionID.MatchString(versionID) || !projectDigestPattern.MatchString(archiveDigest) {
		return false, errors.New("WORKER_PROJECT_MAP_INVALID")
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	lockPath := path + ".lock"
	if err := acquireProjectLock(lockPath, "WORKER_PROJECT_MAP_BUSY", "WORKER_PROJECT_MAP_WRITE_FAILED"); err != nil {
		return false, err
	}
	defer os.Remove(lockPath)
	versions, err := ReadProjectVersions(path)
	if err != nil {
		return false, err
	}
	if old, ok := versions[versionID]; ok {
		if old != archiveDigest {
			return false, errors.New("WORKER_PROJECT_MAP_CONFLICT")
		}
		return false, nil
	}
	versions[versionID] = archiveDigest
	compactVersionMapWithLimit(versions, projectRoot, versionID, keepPerProject, maxTotal)
	if len(versions) > 1024 {
		return false, errors.New("WORKER_PROJECT_MAP_QUOTA")
	}
	if err := persistProjectVersionsLocked(path, versions); err != nil {
		return false, err
	}
	return true, nil
}

func compactProjectVersionsFile(ctx context.Context, path, projectRoot string, keepPerProject int) (int, error) {
	return compactProjectVersionsFileWithLimit(ctx, path, projectRoot, keepPerProject, 0)
}

func compactProjectVersionsFileWithLimit(ctx context.Context, path, projectRoot string, keepPerProject, maxTotal int) (int, error) {
	if err := validateMapPath(path); err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if _, err := os.Lstat(path); os.IsNotExist(err) {
		return 0, nil
	}
	lockPath := path + ".lock"
	if err := acquireProjectLock(lockPath, "WORKER_PROJECT_MAP_BUSY", "WORKER_PROJECT_MAP_WRITE_FAILED"); err != nil {
		return 0, err
	}
	defer os.Remove(lockPath)
	versions, err := ReadProjectVersions(path)
	if err != nil {
		return 0, err
	}
	removed := compactVersionMapWithLimit(versions, projectRoot, "", keepPerProject, maxTotal)
	if removed == 0 {
		return 0, nil
	}
	if err := persistProjectVersionsLocked(path, versions); err != nil {
		return 0, err
	}
	return removed, nil
}

// NewMappedProjectPreparer reloads the map for every offer, allowing a running
// Worker to observe a successful install without restarting. The initial map
// may be empty; unknown versions still fail closed in the existing preparer.
func NewMappedProjectPreparer(root, runRoot, versionsFile string) (TaskPreparer, error) {
	if err := project.CheckRoot(root); err != nil {
		return nil, errors.New("WORKER_PROJECT_ROOT_INVALID")
	}
	if err := project.CheckRoot(runRoot); err != nil {
		return nil, errors.New("WORKER_PROJECT_ROOT_INVALID")
	}
	if _, ok := pathWithin(root, runRoot); ok {
		return nil, errors.New("WORKER_PROJECT_ROOT_OVERLAP")
	}
	if _, ok := pathWithin(runRoot, root); ok {
		return nil, errors.New("WORKER_PROJECT_ROOT_OVERLAP")
	}
	if err := validateMapPath(versionsFile); err != nil {
		return nil, err
	}
	return func(ctx context.Context, msg *v2.MasterTaskMessage) (*v2.MasterTaskMessage, error) {
		versions, err := ReadProjectVersions(versionsFile)
		if err != nil {
			return nil, err
		}
		if len(versions) == 0 {
			return nil, errors.New("WORKER_PROJECT_VERSION_UNAVAILABLE")
		}
		prepare, err := NewProjectPreparer(root, runRoot, versions)
		if err != nil {
			return nil, err
		}
		return prepare(ctx, msg)
	}, nil
}

func manifestDigest(m project.Manifest) string {
	raw, _ := json.Marshal(m.Files)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func sortedMapJSON(v map[string]string) []byte {
	keys := make([]string, 0, len(v))
	for k := range v {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b bytes.Buffer
	b.WriteByte('{')
	for i, k := range keys {
		if i > 0 {
			b.WriteByte(',')
		}
		kb, _ := json.Marshal(k)
		vb, _ := json.Marshal(v[k])
		b.Write(kb)
		b.WriteByte(':')
		b.Write(vb)
	}
	b.WriteByte('}')
	return b.Bytes()
}
