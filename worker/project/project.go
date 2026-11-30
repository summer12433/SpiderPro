// Package project is a self-contained, security-hardened project release
// library. It publishes one explicitly provided local ZIP archive into an
// immutable, digest-addressed version directory under a private root, and
// resolves a previously published version back to a fully verified manifest.
//
// Guarantees:
//   - No network access, no execution of archive content, no trust in any
//     remote metadata. Only the local archive path given by the caller counts.
//   - Every accepted and returned path is absolute.
//   - The root must already exist and be a real private directory (never a
//     symlink or Windows reparse point).
//   - Archive integrity is proven by SHA-256 before anything is unpacked.
//   - Hostile entry paths (zip slip, absolute, UNC, drive letter, dot
//     segments, NTFS alternate data streams, Windows reserved names, trailing
//     dots/spaces, control/glob characters) are refused before extraction.
//   - Size, entry-count and compression-ratio budgets refuse zip bombs.
//   - Symlink, device, fifo, socket and directory entries are refused; so are
//     duplicate paths that collide after case folding. Pure directory entries
//     carry no content and are ignored; nothing about them is materialised.
//   - Publication is atomic: an owned staging directory is written, verified
//     and then renamed into versions/<digest>. Failures remove only the owned
//     staging directory; existing versions are never modified and the root is
//     never walked recursively.
//   - Re-publishing the same digest is idempotent after full content
//     re-verification; a corrupted existing version is refused, not repaired.
package project

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"unicode/utf8"
)

// ManifestSchemaVersion is the current on-disk manifest format version.
const ManifestSchemaVersion = 1

const (
	versionsDirName = "versions"
	filesDirName    = "files"
	manifestName    = "manifest.json"
	stagingPrefix   = ".tmp-publish-"
	digestLen       = 64

	// maxManifestFileBytes bounds the size of manifest.json itself.
	maxManifestFileBytes = int64(32) << 20
	// ratioMinCompressed is the floor below which the per-entry compression
	// ratio check is skipped, because a handful of bytes always inflates a lot.
	ratioMinCompressed = int64(1024)
)

// Limits bounds the work one publish may do. The zero value is not valid; use
// DefaultLimits and only relax fields deliberately.
type Limits struct {
	// MaxArchiveBytes bounds the compressed archive file on disk.
	MaxArchiveBytes int64
	// MaxTotalBytes bounds the sum of all expanded file sizes.
	MaxTotalBytes int64
	// MaxFileBytes bounds one expanded file.
	MaxFileBytes int64
	// MaxEntryCount bounds the number of archive entries.
	MaxEntryCount int
	// MaxPathLen bounds one entry path in bytes.
	MaxPathLen int
	// MaxCompressionRatio bounds expanded/compressed for one entry.
	MaxCompressionRatio int64
}

// DefaultLimits returns the production budgets: 512 MiB archive, 1 GiB
// expanded, 256 MiB per file, 2000 entries, 4096-byte paths, ratio 100.
func DefaultLimits() Limits {
	return Limits{
		MaxArchiveBytes:     512 << 20,
		MaxTotalBytes:       1 << 30,
		MaxFileBytes:        256 << 20,
		MaxEntryCount:       2000,
		MaxPathLen:          4096,
		MaxCompressionRatio: 100,
	}
}

func (l Limits) validate() error {
	if l.MaxArchiveBytes <= 0 || l.MaxTotalBytes <= 0 || l.MaxFileBytes <= 0 ||
		l.MaxEntryCount <= 0 || l.MaxPathLen <= 0 || l.MaxCompressionRatio <= 0 {
		return fail("limits", ErrInvalidInput, "", errors.New("all limits must be positive"))
	}
	if l.MaxFileBytes > l.MaxTotalBytes {
		return fail("limits", ErrInvalidInput, "", errors.New("MaxFileBytes exceeds MaxTotalBytes"))
	}
	return nil
}

// Error codes reported by *Error. Messages embed the code verbatim so logs
// and errors can never diverge.
const (
	ErrInvalidInput      = "ERR_INVALID_INPUT"
	ErrCanceled          = "ERR_CANCELED"
	ErrPathUnsafe        = "ERR_PATH_UNSAFE"
	ErrRootNotDirectory  = "ERR_ROOT_NOT_DIRECTORY"
	ErrRootVolume        = "ERR_ROOT_VOLUME"
	ErrRootPrivate       = "ERR_ROOT_PRIVATE"
	ErrNotDirectory      = "ERR_NOT_A_DIRECTORY"
	ErrSymlink           = "ERR_SYMLINK"
	ErrReparse           = "ERR_REPARSE_POINT"
	ErrArchiveMissing    = "ERR_ARCHIVE_NOT_FOUND"
	ErrArchiveType       = "ERR_ARCHIVE_TYPE"
	ErrArchiveEmpty      = "ERR_ARCHIVE_EMPTY"
	ErrArchiveTooLarge   = "ERR_ARCHIVE_TOO_LARGE"
	ErrArchiveUnreadable = "ERR_ARCHIVE_UNREADABLE"
	ErrDigestInvalid     = "ERR_DIGEST_INVALID"
	ErrDigestMismatch    = "ERR_ARCHIVE_DIGEST_MISMATCH"
	ErrHostilePath       = "ERR_HOSTILE_ENTRY_PATH"
	ErrDuplicatePath     = "ERR_DUPLICATE_ENTRY_PATH"
	ErrEntryType         = "ERR_FORBIDDEN_ENTRY_TYPE"
	ErrEntryLimit        = "ERR_ENTRY_LIMIT"
	ErrBudgetExceeded    = "ERR_BUDGET_EXCEEDED"
	ErrCorrupt           = "ERR_ARCHIVE_CORRUPT"
	ErrNotFound          = "ERR_VERSION_NOT_FOUND"
	ErrManifestInvalid   = "ERR_MANIFEST_INVALID"
	ErrContentCorrupt    = "ERR_CONTENT_CORRUPT"
	ErrUnexpectedFile    = "ERR_UNEXPECTED_FILE"
	ErrFileSystem        = "ERR_FILE_SYSTEM"
	ErrUnsupported       = "ERR_UNSUPPORTED_PLATFORM"
)

// Error is the concrete error type returned by every entry point in this
// package.
type Error struct {
	Op    string
	Code  string
	Path  string
	Inner error
}

func (e *Error) Error() string {
	var b strings.Builder
	b.WriteString("project: ")
	b.WriteString(e.Op)
	b.WriteString(": ")
	b.WriteString(e.Code)
	if e.Path != "" {
		b.WriteString(" [path=")
		b.WriteString(quoteShort(e.Path))
		b.WriteString("]")
	}
	if e.Inner != nil {
		b.WriteString(": ")
		b.WriteString(e.Inner.Error())
	}
	return b.String()
}

// Unwrap exposes the underlying filesystem or decoding cause.
func (e *Error) Unwrap() error { return e.Inner }

func quoteShort(s string) string {
	if len(s) > 512 {
		s = s[:512] + "..."
	}
	return fmt.Sprintf("%q", s)
}

func fail(op, code, path string, inner ...error) error {
	e := &Error{Op: op, Code: code, Path: path}
	if len(inner) > 0 {
		e.Inner = errors.Join(inner...)
	}
	return e
}

func failf(op, code, path, format string, args ...any) error {
	return &Error{Op: op, Code: code, Path: path, Inner: fmt.Errorf(format, args...)}
}

func wrapFS(op, path string, err error) error {
	if err == nil {
		return nil
	}
	return &Error{Op: op, Code: ErrFileSystem, Path: path, Inner: err}
}

// CodeOf reports the stable error code for err, or "" when err was not
// produced by this package.
func CodeOf(err error) string {
	var e *Error
	if errors.As(err, &e) {
		return e.Code
	}
	return ""
}

// File is one regular file inside a published version. Path is the
// cross-platform slash-separated path relative to Manifest.ContentDir.
// Digest is the lowercase hex SHA-256 of the file content.
type File struct {
	Path   string `json:"path"`
	Size   int64  `json:"size"`
	Digest string `json:"sha256"`
}

// Manifest describes one immutable published version. Every path inside it is
// absolute. ContentDir (Root/versions/Digest/files) is the verified tree the
// caller maps into a task working directory once a task is bound to Digest.
//
// The manifest carries no timestamps so that the same archive bytes always
// produce the same manifest bytes.
type Manifest struct {
	ManifestSchemaVersion int    `json:"manifest_schema_version"`
	Digest                string `json:"digest"`
	Root                  string `json:"root"`
	Files                 []File `json:"files"`
}

// VersionDir returns the absolute version directory for digest under root.
func VersionDir(root, digest string) string {
	return filepath.Join(root, versionsDirName, digest)
}

// VersionDir returns the absolute version directory of this manifest.
func (m Manifest) VersionDir() string { return VersionDir(m.Root, m.Digest) }

// ManifestPath returns the absolute path of the stored manifest document.
func (m Manifest) ManifestPath() string { return filepath.Join(m.VersionDir(), manifestName) }

// ContentDir returns the absolute directory holding the verified file tree.
func (m Manifest) ContentDir() string { return filepath.Join(m.VersionDir(), filesDirName) }

// File returns the manifest entry for a slash path, if present.
func (m Manifest) File(path string) (File, bool) {
	for _, f := range m.Files {
		if f.Path == path {
			return f, true
		}
	}
	return File{}, false
}

// TotalSize sums the expanded sizes recorded in the manifest.
func (m Manifest) TotalSize() int64 {
	var t int64
	for _, f := range m.Files {
		t += f.Size
	}
	return t
}

func isDigest(s string) bool {
	if len(s) != digestLen {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') {
			continue
		}
		return false
	}
	return true
}

// absClean requires an absolute native path and returns its cleaned form.
// Relative paths are always refused; nothing is resolved against a process
// working directory behind the caller's back.
func absClean(op, name, p string) (string, error) {
	if strings.TrimSpace(p) == "" {
		return "", failf(op, ErrInvalidInput, p, "%s must not be empty", name)
	}
	if !utf8.ValidString(p) {
		return "", failf(op, ErrInvalidInput, p, "%s must be valid UTF-8", name)
	}
	if !filepath.IsAbs(p) {
		return "", failf(op, ErrInvalidInput, p, "%s must be an absolute path: %s", name, quoteShort(p))
	}
	c := filepath.Clean(p)
	if c != p {
		// Normalise, but refuse separator games that Clean silently erases.
		if strings.Contains(p, "\x00") {
			return "", failf(op, ErrInvalidInput, p, "%s contains NUL", name)
		}
	}
	return c, nil
}

// checkPathSafety validates one archive entry path. Entry paths are the
// cross-platform slash form and must describe a plain regular file strictly
// below the version content directory on Windows, Linux and macOS alike.
func checkPathSafety(p string, maxLen int) error {
	const code = ErrHostilePath
	reject := func(reason string) error {
		return failf("path", code, p, "entry path %s: %s", quoteShort(p), reason)
	}
	if p == "" {
		return reject("is empty")
	}
	if maxLen > 0 && len(p) > maxLen {
		return reject(fmt.Sprintf("exceeds %d bytes", maxLen))
	}
	if !utf8.ValidString(p) {
		return reject("is not valid UTF-8")
	}
	for _, r := range p {
		if r < 0x20 || r == 0x7f {
			return reject(fmt.Sprintf("contains control character U+%04X", r))
		}
	}
	if strings.ContainsRune(p, '\\') {
		return reject("must not contain backslash (use forward slashes)")
	}
	if strings.ContainsRune(p, ':') {
		// Refuses drive letters and NTFS alternate-data-stream suffixes.
		return reject("must not contain a colon (drive-letter or ADS form)")
	}
	if strings.ContainsAny(p, "*?\"<>|") {
		return reject("contains a character forbidden on Windows")
	}
	if strings.HasPrefix(p, "/") {
		return reject("must be relative (leading separator)")
	}
	if filepath.VolumeName(filepath.FromSlash(p)) != "" {
		return reject("must not carry a volume or UNC prefix")
	}
	segments := strings.Split(p, "/")
	for _, seg := range segments {
		if seg == "" {
			return reject("contains an empty segment (double or trailing separator)")
		}
		if seg == "." || seg == ".." {
			return reject(fmt.Sprintf("contains the dot segment %q", seg))
		}
		if seg[len(seg)-1] == '.' {
			return reject(fmt.Sprintf("segment %q ends with a dot", seg))
		}
		if seg[len(seg)-1] == ' ' {
			return reject(fmt.Sprintf("segment %q ends with a space", seg))
		}
		if isReservedName(seg) {
			return reject(fmt.Sprintf("segment %q is a Windows reserved device name", seg))
		}
	}
	cleaned := filepath.ToSlash(filepath.Clean(filepath.FromSlash(p)))
	if cleaned != p {
		return reject(fmt.Sprintf("is not normalised (clean form is %q)", cleaned))
	}
	return nil
}

// isReservedName reports Windows reserved device names, including the
// extension-less form and COM0/LPT0 variants that Windows also blocks.
func isReservedName(seg string) bool {
	if seg == "" {
		return false
	}
	base := seg
	if i := strings.IndexByte(base, '.'); i >= 0 {
		base = base[:i]
	}
	u := strings.ToUpper(base)
	switch u {
	case "CON", "PRN", "AUX", "NUL", "CONIN$", "CONOUT$":
		return true
	}
	if len(u) == 4 && (strings.HasPrefix(u, "COM") || strings.HasPrefix(u, "LPT")) {
		if u[3] >= '0' && u[3] <= '9' {
			return true
		}
	}
	return false
}

// foldKey is the ASCII case-folded comparison key used to detect duplicate
// entry paths, i.e. the collision class that Windows filesystems enforce.
func foldKey(p string) string {
	b := []byte(p)
	for i := range b {
		if b[i] >= 'A' && b[i] <= 'Z' {
			b[i] += 'a' - 'A'
		}
	}
	return string(b)
}

// requireRealDir rejects symlink/reparse components and non-directories, then
// enforces the private-directory rule for the platform.
func requireRealDir(op, p string, fi os.FileInfo, private bool) error {
	if err := rejectLinkFor(op, p, fi); err != nil {
		return err
	}
	if !fi.IsDir() {
		return fail(op, ErrNotDirectory, p, errors.New("path component is not a directory"))
	}
	if private {
		return requirePrivateDir(op, p, fi)
	}
	return nil
}

// validateRoot resolves and audits the private storage root.
func validateRoot(op, root string) (string, error) {
	p, err := absClean(op, "root", root)
	if err != nil {
		return "", err
	}
	if p == string(filepath.Separator) {
		return "", fail(op, ErrRootVolume, p, errors.New("root must not be the filesystem root"))
	}
	if vol := filepath.VolumeName(p); vol != "" && filepath.Clean(vol) == p {
		return "", fail(op, ErrRootVolume, p, errors.New("root must not be a volume or UNC root"))
	}
	if strings.EqualFold(filepath.Base(p), versionsDirName) {
		return "", fail(op, ErrInvalidInput, p, errors.New("root must not itself be a versions directory"))
	}
	fi, err := os.Lstat(p)
	if err != nil {
		if os.IsNotExist(err) {
			return "", &Error{Op: op, Code: ErrRootNotDirectory, Path: p, Inner: err}
		}
		return "", wrapFS(op, p, err)
	}
	if err := requireRealDir(op, p, fi, true); err != nil {
		if CodeOf(err) == ErrNotDirectory {
			return "", fail(op, ErrRootNotDirectory, p, errors.New("root is not a directory"))
		}
		return "", err
	}
	return p, nil
}

// ensureVersionsDir returns root/versions, creating it when absent. Creation
// is exclusive and restrictive; an existing entry is audited, never replaced.
func ensureVersionsDir(op, root string) (string, error) {
	vd := filepath.Join(root, versionsDirName)
	fi, err := os.Lstat(vd)
	if err != nil {
		if !os.IsNotExist(err) {
			return "", wrapFS(op, vd, err)
		}
		if err := mkdirPrivate(vd); err != nil {
			_, conflict := os.Lstat(vd)
			if conflict != nil {
				return "", wrapFS(op, vd, err)
			}
			// Another publisher created it concurrently: fall through and audit.
		}
		fi, err = os.Lstat(vd)
		if err != nil {
			return "", wrapFS(op, vd, err)
		}
	}
	if err := requireRealDir(op, vd, fi, true); err != nil {
		return "", err
	}
	return vd, nil
}

// walkChain audits every component from root (inclusive) down to target
// (inclusive). Each intermediate must be a real private directory. It returns
// the Lstat information for target, which must exist.
func walkChain(op, root, target string) (os.FileInfo, error) {
	if target != root && !strings.HasPrefix(target, root+string(filepath.Separator)) {
		return nil, fail(op, ErrPathUnsafe, target, errors.New("target is not inside root"))
	}
	p := root
	var rel string
	if target != root {
		rel = target[len(root)+1:]
	}
	var fi os.FileInfo
	for {
		var err error
		fi, err = os.Lstat(p)
		if err != nil {
			if os.IsNotExist(err) {
				return nil, &Error{Op: op, Code: ErrNotFound, Path: p, Inner: err}
			}
			return nil, wrapFS(op, p, err)
		}
		if err := requireRealDir(op, p, fi, p == root); err != nil {
			return nil, err
		}
		if p == target {
			return fi, nil
		}
		if rel == "" {
			return nil, fail(op, ErrPathUnsafe, p, errors.New("target equals root"))
		}
		var seg string
		seg, rel = cutSeparator(rel)
		p = filepath.Join(p, seg)
	}
}

func cutSeparator(s string) (head, tail string) {
	if i := strings.IndexByte(s, filepath.Separator); i >= 0 {
		return s[:i], s[i+1:]
	}
	return s, ""
}

// slashJoinForContent builds the absolute native path of an entry inside a
// content directory, re-checking safety so a caller cannot smuggle a path
// around the entry validator.
func slashJoinForContent(contentDir, slashPath string, maxLen int) (string, error) {
	if err := checkPathSafety(slashPath, maxLen); err != nil {
		return "", err
	}
	native := filepath.FromSlash(slashPath)
	full := filepath.Join(contentDir, native)
	rel, err := filepath.Rel(contentDir, full)
	if err != nil || rel != native || strings.HasPrefix(rel, "..") {
		return "", failf("path", ErrPathUnsafe, full, "entry path escapes the content directory")
	}
	return full, nil
}

// sortedFiles returns a copy of files ordered by slash path; manifests are
// canonical so identical archive bytes always yield identical manifest bytes.
func sortedFiles(files []File) []File {
	out := append([]File(nil), files...)
	sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	return out
}

func checkManifestShape(op string, m Manifest) error {
	if m.ManifestSchemaVersion != ManifestSchemaVersion {
		return failf(op, ErrManifestInvalid, "", "unsupported manifest schema version %d", m.ManifestSchemaVersion)
	}
	if !isDigest(m.Digest) {
		return failf(op, ErrManifestInvalid, "", "manifest digest is not 64 lowercase hex characters")
	}
	root, err := validateRoot(op, m.Root)
	if err != nil {
		return err
	}
	if root != m.Root {
		return failf(op, ErrManifestInvalid, m.Root, "manifest root is not a cleaned absolute path")
	}
	if len(m.Files) == 0 {
		return fail(op, ErrManifestInvalid, "", errors.New("manifest lists no files"))
	}
	seen := make(map[string]struct{}, len(m.Files))
	folded := make(map[string]string, len(m.Files))
	for _, f := range m.Files {
		if err := checkPathSafety(f.Path, 0); err != nil {
			return err
		}
		if f.Size < 0 {
			return failf(op, ErrManifestInvalid, f.Path, "file size must not be negative")
		}
		if !isDigest(f.Digest) {
			return failf(op, ErrManifestInvalid, f.Path, "file digest is not 64 lowercase hex characters")
		}
		if _, dup := seen[f.Path]; dup {
			return failf(op, ErrManifestInvalid, f.Path, "manifest repeats file path %q", f.Path)
		}
		seen[f.Path] = struct{}{}
		if prev, clash := folded[foldKey(f.Path)]; clash {
			return failf(op, ErrManifestInvalid, f.Path, "manifest path %q collides case-insensitively with %q", f.Path, prev)
		}
		folded[foldKey(f.Path)] = f.Path
	}
	if !sort.SliceIsSorted(m.Files, func(i, j int) bool { return m.Files[i].Path < m.Files[j].Path }) {
		return fail(op, ErrManifestInvalid, "", errors.New("manifest files are not sorted by path"))
	}
	return nil
}
