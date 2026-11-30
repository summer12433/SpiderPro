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

func writeProjectVersions(ctx context.Context, path, versionID, archiveDigest string) (bool, error) {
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
	fd, err := os.OpenFile(lockPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return false, errors.New("WORKER_PROJECT_MAP_BUSY")
	}
	_ = fd.Close()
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
	if len(versions) >= 1024 {
		return false, errors.New("WORKER_PROJECT_MAP_QUOTA")
	}
	versions[versionID] = archiveDigest
	body, err := json.Marshal(versions)
	if err != nil {
		return false, errors.New("WORKER_PROJECT_MAP_INVALID")
	}
	parent := filepath.Dir(path)
	tmp, err := os.CreateTemp(parent, ".project-versions-*.tmp")
	if err != nil {
		return false, errors.New("WORKER_PROJECT_MAP_WRITE_FAILED")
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
		return false, errors.New("WORKER_PROJECT_MAP_WRITE_FAILED")
	}
	if err = replaceProjectVersions(tmpName, path); err != nil {
		return false, errors.New("WORKER_PROJECT_MAP_WRITE_FAILED")
	}
	err = syncProjectVersionsDir(parent)
	if err != nil {
		return false, errors.New("WORKER_PROJECT_MAP_WRITE_FAILED")
	}
	return true, nil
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
