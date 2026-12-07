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
	"runtime"
	"strings"

	v2 "crawler-platform/contracts/gen/agent/v2"
	"crawler-platform/contracts/worker/project"
	"google.golang.org/protobuf/proto"
)

func privateRunRoot(path string) error {
	if err := project.CheckRoot(path); err != nil {
		return errors.New("WORKER_PROJECT_ROOT_NOT_PRIVATE")
	}
	if !filepath.IsAbs(path) || filepath.Dir(filepath.Clean(path)) == filepath.Clean(path) {
		return errors.New("WORKER_PROJECT_ROOT_INVALID")
	}
	info, err := os.Lstat(path)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return errors.New("WORKER_PROJECT_ROOT_INVALID")
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil || filepath.Clean(resolved) != filepath.Clean(path) {
		return errors.New("WORKER_PROJECT_ROOT_INVALID")
	}
	if runtime.GOOS != "windows" && info.Mode().Perm()&0077 != 0 {
		return errors.New("WORKER_PROJECT_ROOT_PERMISSIONS")
	}
	return nil
}
func pathWithin(root, path string) (string, bool) {
	rel, err := filepath.Rel(root, path)
	return rel, err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel)
}

// NewProjectPreparer binds an explicit version-ID -> archive digest map. It
// verifies the immutable cache, then copies verified bytes to a fresh owned
// attempt workspace. Task code never runs inside the immutable cache itself.
func NewProjectPreparer(root, runRoot string, versions map[string]string) (TaskPreparer, error) {
	if err := privateRunRoot(root); err != nil {
		return nil, err
	}
	if err := privateRunRoot(runRoot); err != nil {
		return nil, err
	}
	if _, ok := pathWithin(root, runRoot); ok {
		return nil, errors.New("WORKER_PROJECT_ROOT_OVERLAP")
	}
	if _, ok := pathWithin(runRoot, root); ok {
		return nil, errors.New("WORKER_PROJECT_ROOT_OVERLAP")
	}
	if len(versions) == 0 || len(versions) > 1024 {
		return nil, errors.New("WORKER_PROJECT_MAP_INVALID")
	}
	bindings := make(map[string]string, len(versions))
	for id, digest := range versions {
		raw, err := hex.DecodeString(digest)
		if id == "" || len(id) > 256 || strings.ContainsAny(id, "\r\n\x00") || err != nil || len(raw) != 32 || digest != strings.ToLower(digest) {
			return nil, errors.New("WORKER_PROJECT_MAP_INVALID")
		}
		bindings[id] = digest
	}
	return func(ctx context.Context, m *v2.MasterTaskMessage) (*v2.MasterTaskMessage, error) {
		task, err := parseTaskWithCapabilities(m, true, true)
		if err != nil {
			return nil, err
		}
		digest, ok := bindings[task.Project]
		if !ok {
			return nil, errors.New("WORKER_PROJECT_VERSION_UNAVAILABLE")
		}
		manifest, err := project.Resolve(ctx, root, digest)
		if err != nil {
			return nil, errors.New("WORKER_PROJECT_CONTENT_INVALID")
		}
		source := manifest.ContentDir()
		sourceCwd := task.Entrypoint.Workdir
		if !filepath.IsAbs(sourceCwd) {
			sourceCwd = filepath.Join(source, sourceCwd)
		}
		relCwd, ok := pathWithin(source, sourceCwd)
		if !ok {
			return nil, errors.New("WORKER_PROJECT_CWD_OUTSIDE_VERSION")
		}
		if len(task.Entrypoint.Argv) < 2 || strings.HasPrefix(task.Entrypoint.Argv[1], "-") {
			return nil, errors.New("WORKER_PROJECT_ENTRY_FILE_REQUIRED")
		}
		script := task.Entrypoint.Argv[1]
		if !filepath.IsAbs(script) {
			script = filepath.Join(sourceCwd, script)
		}
		relScript, ok := pathWithin(source, script)
		if !ok {
			return nil, errors.New("WORKER_PROJECT_ENTRY_OUTSIDE_VERSION")
		}
		listed := false
		for _, f := range manifest.Files {
			if filepath.Clean(filepath.FromSlash(f.Path)) == filepath.Clean(relScript) {
				listed = true
				break
			}
		}
		if !listed {
			return nil, errors.New("WORKER_PROJECT_ENTRY_UNVERIFIED")
		}
		if err = privateRunRoot(runRoot); err != nil {
			return nil, err
		}
		maybePruneAttemptWorkspaces(runRoot, m.Envelope.AttemptId)
		workspace := filepath.Join(runRoot, "attempt-"+m.Envelope.AttemptId)
		if _, ok := pathWithin(runRoot, workspace); !ok || !uuidPattern.MatchString(m.Envelope.AttemptId) {
			return nil, errors.New("WORKER_PROJECT_ATTEMPT_INVALID")
		}
		if err = os.Mkdir(workspace, 0700); err != nil {
			return nil, errors.New("WORKER_PROJECT_WORKSPACE_EXISTS_OR_UNWRITABLE")
		}
		// Failed preparation leaves only an owned incomplete directory for
		// explicit cleanup; it never reuses a possibly half-populated attempt.
		if err = os.WriteFile(filepath.Join(workspace, ".incomplete"), []byte(digest), 0600); err != nil {
			return nil, errors.New("WORKER_PROJECT_WORKSPACE_WRITE_FAILED")
		}
		for _, file := range manifest.Files {
			if err = ctx.Err(); err != nil {
				return nil, err
			}
			from, to := filepath.Join(source, filepath.FromSlash(file.Path)), filepath.Join(workspace, filepath.FromSlash(file.Path))
			if _, ok := pathWithin(source, from); !ok {
				return nil, errors.New("WORKER_PROJECT_FILE_INVALID")
			}
			if _, ok := pathWithin(workspace, to); !ok {
				return nil, errors.New("WORKER_PROJECT_FILE_INVALID")
			}
			before, err := os.Lstat(from)
			if err != nil || !before.Mode().IsRegular() {
				return nil, errors.New("WORKER_PROJECT_CONTENT_INVALID")
			}
			if err = os.MkdirAll(filepath.Dir(to), 0700); err != nil {
				return nil, errors.New("WORKER_PROJECT_WORKSPACE_WRITE_FAILED")
			}
			in, err := os.Open(from)
			if err != nil {
				return nil, errors.New("WORKER_PROJECT_CONTENT_INVALID")
			}
			actual, err := in.Stat()
			if err != nil || !os.SameFile(before, actual) {
				in.Close()
				return nil, errors.New("WORKER_PROJECT_CONTENT_CHANGED")
			}
			out, err := os.OpenFile(to, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
			if err != nil {
				in.Close()
				return nil, errors.New("WORKER_PROJECT_WORKSPACE_WRITE_FAILED")
			}
			h := sha256.New()
			n, copyErr := io.Copy(io.MultiWriter(out, h), io.LimitReader(in, file.Size+1))
			closeIn := in.Close()
			syncErr := out.Sync()
			closeOut := out.Close()
			if copyErr != nil || closeIn != nil || syncErr != nil || closeOut != nil || n != file.Size || hex.EncodeToString(h.Sum(nil)) != file.Digest {
				return nil, errors.New("WORKER_PROJECT_CONTENT_CHANGED")
			}
		}
		cwd := filepath.Join(workspace, relCwd)
		if info, err := os.Stat(cwd); err != nil || !info.IsDir() {
			return nil, errors.New("WORKER_PROJECT_CWD_INVALID")
		}
		args := append([]string(nil), task.Entrypoint.Argv...)
		args[1] = filepath.Join(workspace, relScript)
		var doc map[string]any
		dec := json.NewDecoder(bytes.NewReader(m.GetTaskOffer().TaskJson))
		dec.UseNumber()
		if dec.Decode(&doc) != nil || doc == nil {
			return nil, errors.New("WORKER_PROJECT_TASK_INVALID")
		}
		doc["entrypoint"] = map[string]any{"mode": "argv", "argv": args, "workdir": cwd}
		data, err := json.Marshal(doc)
		if err != nil {
			return nil, errors.New("WORKER_PROJECT_TASK_INVALID")
		}
		if err = os.Remove(filepath.Join(workspace, ".incomplete")); err != nil {
			return nil, errors.New("WORKER_PROJECT_WORKSPACE_WRITE_FAILED")
		}
		prepared := proto.Clone(m).(*v2.MasterTaskMessage)
		prepared.GetTaskOffer().TaskJson = data
		return prepared, nil
	}, nil
}
