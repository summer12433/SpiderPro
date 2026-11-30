package project

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"
)

// Publish verifies the local ZIP archive at archivePath against expectedSHA256
// and publishes its contents as an immutable version under the private root.
//
//   - root must already exist and be a real private directory (never a
//     symlink or Windows reparse point). The version tree lives under
//     root/versions/<digest>/files.
//   - archivePath must be a plain local regular file. Nothing is downloaded,
//     nothing is executed, and no metadata from the archive is trusted.
//   - expectedSHA256 is mandatory: 64 hex characters, optionally prefixed with
//     "sha256:" or "sha-256:". A mismatch aborts before any unpacking.
//
// On success the returned Manifest has absolute Root, VersionDir and
// ContentDir. ContentDir is the verified tree that the caller binds to a task
// version. Publishing the same archive bytes again is idempotent: the
// existing version is fully re-verified and returned unchanged.
//
// Any failure leaves existing versions untouched and only removes the staging
// directory this call owned. The root is never walked recursively.
func Publish(ctx context.Context, root, archivePath, expectedSHA256 string) (Manifest, error) {
	return PublishWithLimits(ctx, root, archivePath, expectedSHA256, DefaultLimits())
}

// PublishWithLimits runs Publish with explicit resource budgets.
func PublishWithLimits(ctx context.Context, root, archivePath, expectedSHA256 string, limits Limits) (Manifest, error) {
	const op = "Publish"
	var zero Manifest
	if err := limits.validate(); err != nil {
		return zero, err
	}
	if err := contextErr(ctx); err != nil {
		return zero, err
	}
	rootPath, err := validateRoot(op, root)
	if err != nil {
		return zero, err
	}
	wantDigest, err := normalizeExpectedDigest(op, expectedSHA256)
	if err != nil {
		return zero, err
	}
	archive, err := absClean(op, "archivePath", archivePath)
	if err != nil {
		return zero, err
	}
	archiveFile, fi, err := openArchiveFile(op, archive)
	if err != nil {
		return zero, err
	}
	defer archiveFile.Close()

	// Integrity first: never unpack bytes nobody asked for.
	_, got, err := copyAndHash(ctx, io.Discard, archiveFile, limits.MaxArchiveBytes)
	if err != nil {
		if CodeOf(err) == ErrBudgetExceeded {
			return zero, failf(op, ErrArchiveTooLarge, archive, "archive is larger than %d bytes", limits.MaxArchiveBytes)
		}
		return zero, err
	}
	if got != wantDigest {
		return zero, failf(op, ErrDigestMismatch, archive, "archive SHA-256 is %s, expected %s", got, wantDigest)
	}

	versionDir := VersionDir(rootPath, wantDigest)
	if _, statErr := os.Lstat(versionDir); statErr == nil {
		// An existing version is immutable: verify it and return it, or refuse.
		// A corrupted version is never repaired or overwritten.
		m, err := resolveVerifiedCtx(ctx, op, rootPath, wantDigest, limits)
		if err != nil {
			return zero, err
		}
		return m, nil
	} else if !os.IsNotExist(statErr) {
		return zero, wrapFS(op, versionDir, statErr)
	}

	if int64(fi.Size()) < 22 {
		return zero, fail(op, ErrCorrupt, archive, errors.New("archive is smaller than a ZIP end-of-central-directory record"))
	}

	versionsDir, err := ensureVersionsDir(op, rootPath)
	if err != nil {
		return zero, err
	}

	staging, err := createStaging(op, versionsDir)
	if err != nil {
		return zero, err
	}
	cleanup := func() { _ = removeAllTree(staging) }
	contentDir := filepath.Join(staging, filesDirName)
	if err := mkdirPrivate(contentDir); err != nil {
		cleanup()
		return zero, wrapFS(op, contentDir, err)
	}

	if _, err := archiveFile.Seek(0, io.SeekStart); err != nil {
		cleanup()
		return zero, wrapFS(op, archive, err)
	}
	if err := precheckCentralDirectoryCount(archiveFile, fi.Size(), limits.MaxEntryCount); err != nil {
		cleanup()
		return zero, err
	}
	reader, err := openArchiveReader(archiveFile, fi.Size())
	if err != nil {
		cleanup()
		return zero, err
	}
	entries, err := classifyEntries(reader, limits)
	if err != nil {
		cleanup()
		return zero, err
	}

	files := make([]File, 0, len(entries))
	var total int64
	for _, e := range entries {
		if err := contextErr(ctx); err != nil {
			cleanup()
			return zero, err
		}
		ex, err := extractOne(ctx, e, contentDir, limits)
		if err != nil {
			cleanup()
			return zero, err
		}
		if total > limits.MaxTotalBytes-ex.size {
			cleanup()
			return zero, failf(op, ErrBudgetExceeded, ex.path, "expanded size exceeds the %d byte budget", limits.MaxTotalBytes)
		}
		total += ex.size
		files = append(files, File{Path: ex.path, Size: ex.size, Digest: ex.digest})
	}
	manifest := Manifest{
		ManifestSchemaVersion: ManifestSchemaVersion,
		Digest:                wantDigest,
		Root:                  rootPath,
		Files:                 sortedFiles(files),
	}
	if err := checkManifestShape(op, manifest); err != nil {
		cleanup()
		return zero, err
	}
	if err := writeManifest(staging, manifest); err != nil {
		cleanup()
		return zero, err
	}
	if err := verifyTree(ctx, manifest, contentDir, limits); err != nil {
		cleanup()
		return zero, err
	}
	if err := fsyncDir(staging); err != nil {
		cleanup()
		return zero, wrapFS(op, staging, err)
	}

	if err := os.Rename(staging, versionDir); err != nil {
		// Any rename failure may still mean a concurrent publisher won the
		// race for this digest (Windows answers Access Denied for a
		// replace-directory attempt). Only a fully verified existing version
		// is accepted; a partial one is refused, never repaired.
		if _, statErr := os.Lstat(versionDir); statErr == nil {
			cleanup()
			m, verr := resolveVerifiedCtx(ctx, op, rootPath, wantDigest, limits)
			if verr != nil {
				return zero, errors.Join(verr, wrapFS(op, versionDir, err))
			}
			return m, nil
		}
		cleanup()
		return zero, wrapFS(op, versionDir, err)
	}
	if err := fsyncDir(versionsDir); err != nil {
		return zero, wrapFS(op, versionsDir, err)
	}
	return manifest, nil
}

// openArchiveFile audits and opens the caller-provided archive. Symlinks,
// reparse points, directories and other non-regular files are refused.
func openArchiveFile(op, path string) (*os.File, os.FileInfo, error) {
	fi, err := os.Lstat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil, &Error{Op: op, Code: ErrArchiveMissing, Path: path, Inner: err}
		}
		return nil, nil, wrapFS(op, path, err)
	}
	if err := rejectLinkFor(op, path, fi); err != nil {
		return nil, nil, err
	}
	if !fi.Mode().IsRegular() {
		return nil, nil, fail(op, ErrArchiveType, path, errors.New("archive path is not a regular file"))
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, wrapFS(op, path, err)
	}
	return f, fi, nil
}

func createStaging(op, versionsDir string) (string, error) {
	for attempt := 0; attempt < 8; attempt++ {
		stag := filepath.Join(versionsDir, stagingPrefix+randomToken())
		fi, err := os.Lstat(stag)
		if err == nil {
			_ = fi
			continue
		}
		if err := mkdirPrivate(stag); err != nil {
			if errors.Is(err, os.ErrExist) {
				continue
			}
			return "", wrapFS(op, stag, err)
		}
		created, err := os.Lstat(stag)
		if err != nil {
			_ = removeAllTree(stag)
			return "", wrapFS(op, stag, err)
		}
		if err := requireRealDir(op, stag, created, true); err != nil {
			_ = removeAllTree(stag)
			return "", err
		}
		return stag, nil
	}
	return "", fail(op, ErrFileSystem, versionsDir, errors.New("could not allocate a staging directory"))
}

func randomToken() string {
	var b [12]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand failure is a platform fault. Fall back to a varying
		// name so the exclusive create in the caller still decides; never a
		// constant, which would make concurrent publishers collide forever.
		return fmt.Sprintf("%x", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}

func writeManifest(staging string, m Manifest) error {
	body, err := json.Marshal(m)
	if err != nil {
		return fail("manifest", ErrManifestInvalid, "", err)
	}
	path := filepath.Join(staging, manifestName)
	if err := writeFilePrivate(path, append(body, '\n')); err != nil {
		return wrapFS("manifest", path, err)
	}
	return nil
}

// verifyTree re-reads every manifest file from disk and rejects anything the
// manifest does not account for. It is used both for a fresh staging tree and
// for an already published version.
func verifyTree(ctx context.Context, m Manifest, contentDir string, limits Limits) error {
	const op = "verify"
	if err := contextErr(ctx); err != nil {
		return err
	}
	want := make(map[string]File, len(m.Files))
	for _, f := range m.Files {
		want[f.Path] = f
	}
	seen := 0
	err := walkRegularFiles(contentDir, func(relSlash, full string, fi os.FileInfo) error {
		seen++
		if seen > limits.MaxEntryCount {
			return failf(op, ErrEntryLimit, full, "content directory holds more than %d files", limits.MaxEntryCount)
		}
		f, ok := want[relSlash]
		if !ok {
			return failf(op, ErrUnexpectedFile, full, "content directory holds %s which the manifest does not list", relSlash)
		}
		if f.Size != fi.Size() {
			return failf(op, ErrContentCorrupt, full, "file %s is %d bytes, manifest says %d", relSlash, fi.Size(), f.Size)
		}
		sum, err := SHA256File(ctx, full)
		if err != nil {
			return err
		}
		if sum != f.Digest {
			return failf(op, ErrContentCorrupt, full, "file %s digest is %s, manifest says %s", relSlash, sum, f.Digest)
		}
		delete(want, relSlash)
		return nil
	})
	if err != nil {
		return err
	}
	if len(want) > 0 {
		missing := make([]string, 0, len(want))
		for k := range want {
			missing = append(missing, k)
		}
		return failf(op, ErrContentCorrupt, contentDir, "content directory is missing %d manifest file(s), first %q", len(missing), missing[0])
	}
	if seen != len(m.Files) {
		return failf(op, ErrContentCorrupt, contentDir, "content directory has %d files, manifest lists %d", seen, len(m.Files))
	}
	return nil
}

func contextErr(ctx context.Context) error {
	if ctx == nil {
		return fail("context", ErrInvalidInput, "", errors.New("context must not be nil"))
	}
	if err := ctx.Err(); err != nil {
		return &Error{Op: "context", Code: ErrCanceled, Inner: err}
	}
	return nil
}
