package project

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// Resolve returns the fully verified manifest of an already published
// version. digest is the lowercase hex SHA-256 of the source archive and
// names the version directory root/versions/<digest>.
//
// Resolve never trusts the manifest text alone: it re-audits the whole path
// chain (no symlink or reparse point anywhere), reads the manifest, then
// re-reads every listed file and compares size and SHA-256. Any extra file,
// missing file, unreadable file or digest mismatch is refused with
// ErrContentCorrupt / ErrUnexpectedFile rather than silently repaired.
func Resolve(ctx context.Context, root, digest string) (Manifest, error) {
	return ResolveWithLimits(ctx, root, digest, DefaultLimits())
}

// ResolveWithLimits resolves a version under explicit resource budgets.
func ResolveWithLimits(ctx context.Context, root, digest string, limits Limits) (Manifest, error) {
	const op = "Resolve"
	if err := limits.validate(); err != nil {
		return Manifest{}, err
	}
	if err := contextErr(ctx); err != nil {
		return Manifest{}, err
	}
	rootPath, err := validateRoot(op, root)
	if err != nil {
		return Manifest{}, err
	}
	want, err := normalizeExpectedDigest(op, digest)
	if err != nil {
		return Manifest{}, err
	}
	return resolveVerifiedCtx(ctx, op, rootPath, want, limits)
}

// resolveVerified performs the full audit for one digest under an already
// validated root.
func resolveVerified(op, rootPath, digest string, limits Limits) (Manifest, error) {
	return resolveVerifiedCtx(context.Background(), op, rootPath, digest, limits)
}

// resolveVerifiedCtx is the cancellation-aware audit used by Publish and
// Resolve. op is the reported operation name.
func resolveVerifiedCtx(ctx context.Context, op, rootPath, digest string, limits Limits) (Manifest, error) {
	versionsDir := versionsDirOf(rootPath)
	if _, err := walkChain(op, rootPath, versionsDir); err != nil {
		return Manifest{}, err
	}
	versionDir := VersionDir(rootPath, digest)
	fi, err := walkChain(op, rootPath, versionDir)
	if err != nil {
		if CodeOf(err) == ErrNotFound {
			return Manifest{}, &Error{Op: op, Code: ErrNotFound, Path: versionDir, Inner: errors.New("no published version for digest " + digest)}
		}
		return Manifest{}, err
	}
	if !fi.IsDir() {
		return Manifest{}, fail(op, ErrNotDirectory, versionDir, errors.New("version path is not a directory"))
	}
	manifestPath := filepath.Join(versionDir, manifestName)
	raw, err := readSmallFile(ctx, manifestPath, maxManifestFileBytes)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return Manifest{}, &Error{Op: op, Code: ErrNotFound, Path: manifestPath, Inner: err}
		}
		return Manifest{}, err
	}
	m, err := decodeManifest(raw)
	if err != nil {
		return Manifest{}, err
	}
	if m.Digest != digest {
		return Manifest{}, failf(op, ErrManifestInvalid, manifestPath, "manifest digest %s does not match the requested %s", m.Digest, digest)
	}
	if m.Root != rootPath {
		return Manifest{}, failf(op, ErrManifestInvalid, manifestPath, "manifest root %s does not match the requested root %s", m.Root, rootPath)
	}
	m.Root = rootPath
	if err := checkManifestShape(op, m); err != nil {
		return Manifest{}, err
	}
	contentDir := filepath.Join(versionDir, filesDirName)
	cfi, err := walkChain(op, rootPath, contentDir)
	if err != nil {
		return Manifest{}, err
	}
	if !cfi.IsDir() {
		return Manifest{}, fail(op, ErrNotDirectory, contentDir, errors.New("version content path is not a directory"))
	}
	if err := verifyTree(ctx, m, contentDir, limits); err != nil {
		return Manifest{}, err
	}
	return m, nil
}

func versionsDirOf(root string) string { return filepath.Join(root, versionsDirName) }

func decodeManifest(raw []byte) (Manifest, error) {
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	var m Manifest
	if err := dec.Decode(&m); err != nil {
		return Manifest{}, fail("manifest", ErrManifestInvalid, "", err)
	}
	var extra json.RawMessage
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return Manifest{}, fail("manifest", ErrManifestInvalid, "", errors.New("manifest contains trailing documents"))
	}
	if err := checkManifestShape("manifest", m); err != nil {
		return Manifest{}, err
	}
	return m, nil
}

// readSmallFile reads at most limit bytes from a real regular file. A file
// larger than the limit is refused rather than truncated.
func readSmallFile(ctx context.Context, path string, limit int64) ([]byte, error) {
	fi, err := os.Lstat(path)
	if err != nil {
		return nil, wrapFS("read", path, err)
	}
	if err := rejectLinkFor("read", path, fi); err != nil {
		return nil, err
	}
	if !fi.Mode().IsRegular() {
		return nil, fail("read", ErrManifestInvalid, path, errors.New("manifest path is not a regular file"))
	}
	if fi.Size() > limit {
		return nil, failf("read", ErrManifestInvalid, path, "manifest is %d bytes, limit is %d", fi.Size(), limit)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, wrapFS("read", path, err)
	}
	defer f.Close()
	var out []byte
	buf := make([]byte, 64*1024)
	for {
		if err := contextErr(ctx); err != nil {
			return nil, err
		}
		n, rerr := f.Read(buf)
		out = append(out, buf[:n]...)
		if int64(len(out)) > limit {
			return nil, failf("read", ErrManifestInvalid, path, "manifest exceeds %d bytes", limit)
		}
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				return out, nil
			}
			return nil, wrapFS("read", path, rerr)
		}
	}
}

// walkRegularFiles enumerates the real regular files under root in lexical
// order and reports each with its slash-separated relative path. Symlinks,
// reparse points, devices and fifos abort the walk: an unexpected object in a
// published version is corruption, not something to skip. Directories created
// by the publisher are followed; nothing outside root is ever reached.
func walkRegularFiles(root string, fn func(relSlash, full string, fi os.FileInfo) error) error {
	const op = "walk"
	var visit func(dir, rel string, depth int) error
	visit = func(dir, rel string, depth int) error {
		if depth > 64 {
			return fail(op, ErrPathUnsafe, dir, errors.New("content tree is deeper than 64 directories"))
		}
		d, err := os.Open(dir)
		if err != nil {
			return wrapFS(op, dir, err)
		}
		defer d.Close()
		names, err := d.Readdirnames(-1)
		if err != nil {
			return wrapFS(op, dir, err)
		}
		sort.Strings(names)
		for _, name := range names {
			full := filepath.Join(dir, name)
			relChild := name
			if rel != "" {
				relChild = rel + "/" + name
			}
			fi, err := os.Lstat(full)
			if err != nil {
				return wrapFS(op, full, err)
			}
			if err := rejectLinkFor(op, full, fi); err != nil {
				return err
			}
			switch {
			case fi.IsDir():
				if err := visit(full, relChild, depth+1); err != nil {
					return err
				}
			case fi.Mode().IsRegular():
				if err := fn(relChild, full, fi); err != nil {
					return err
				}
			default:
				return failf(op, ErrEntryType, full, "content tree contains %s which is not a regular file", relChild)
			}
		}
		return nil
	}
	return visit(root, "", 1)
}

// removeAllTree deletes an owned staging tree. It never follows a symlink or
// reparse point, never escapes the given directory, and only removes regular
// files plus directories that the publisher created.
func removeAllTree(dir string) error {
	const op = "cleanup"
	fi, err := os.Lstat(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return wrapFS(op, dir, err)
	}
	if err := rejectLinkFor(op, dir, fi); err != nil {
		// A link at the staging root means the path is no longer ours to own.
		return fail(op, ErrPathUnsafe, dir, errors.New("refusing to delete a path that is a link"))
	}
	if !fi.IsDir() {
		return os.Remove(dir)
	}
	var visit func(string, int) error
	visit = func(d string, depth int) error {
		if depth > 64 {
			return fail(op, ErrPathUnsafe, d, errors.New("staging tree is deeper than 64 directories"))
		}
		h, err := os.Open(d)
		if err != nil {
			return wrapFS(op, d, err)
		}
		names, err := h.Readdirnames(-1)
		h.Close()
		if err != nil {
			return wrapFS(op, d, err)
		}
		for _, name := range names {
			full := filepath.Join(d, name)
			st, err := os.Lstat(full)
			if err != nil {
				if os.IsNotExist(err) {
					continue
				}
				return wrapFS(op, full, err)
			}
			if st.IsDir() && st.Mode()&os.ModeSymlink == 0 {
				if err := visit(full, depth+1); err != nil {
					return err
				}
				continue
			}
			if err := os.Remove(full); err != nil && !os.IsNotExist(err) {
				return wrapFS(op, full, err)
			}
		}
		if err := os.Remove(d); err != nil && !os.IsNotExist(err) {
			return wrapFS(op, d, err)
		}
		return nil
	}
	return visit(dir, 1)
}
