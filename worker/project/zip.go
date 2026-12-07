package project

import (
	"archive/zip"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// entry is one validated regular file extracted from the archive.
type entry struct {
	path   string
	size   int64
	digest string
}

// openArchiveReader opens the ZIP central directory of an already audited
// regular file.
func openArchiveReader(f *os.File, size int64) (*zip.Reader, error) {
	if size < 22 {
		return nil, fail("zip", ErrCorrupt, f.Name(), errors.New("archive smaller than an end-of-central-directory record"))
	}
	r, err := zip.NewReader(f, size)
	if err != nil {
		return nil, fail("zip", ErrCorrupt, f.Name(), err)
	}
	return r, nil
}

// precheckCentralDirectoryCount reads the end-of-central-directory record and
// refuses an archive that advertises more entries than the budget allows,
// before archive/zip allocates the full directory in memory.
func precheckCentralDirectoryCount(f *os.File, size int64, maxEntries int) error {
	tailLen := int64(65557)
	if size < tailLen {
		tailLen = size
	}
	buf := make([]byte, tailLen)
	if _, err := f.ReadAt(buf, size-tailLen); err != nil && !errors.Is(err, io.EOF) {
		return wrapFS("zip", f.Name(), err)
	}
	idx := lastEOCD(buf)
	if idx < 0 {
		return fail("zip", ErrCorrupt, f.Name(), errors.New("end-of-central-directory record not found"))
	}
	total := int(binary.LittleEndian.Uint16(buf[idx+10 : idx+12]))
	if total == 0xFFFF {
		// Zip64: the real count lives in the zip64 end-of-central-directory.
		if found, ok := zip64TotalEntries(buf, idx, f, size); ok {
			total = found
		}
	}
	if total > maxEntries {
		return failf("zip", ErrEntryLimit, f.Name(), "archive advertises %d entries, limit is %d", total, maxEntries)
	}
	return nil
}

func lastEOCD(buf []byte) int {
	min := 0
	if len(buf) > 65557 {
		min = len(buf) - 65557
	}
	for i := len(buf) - 22; i >= min; i-- {
		if binary.LittleEndian.Uint32(buf[i:]) == 0x06054b50 {
			if i+22 <= len(buf) && int(binary.LittleEndian.Uint16(buf[i+20:])) == len(buf)-i-22 {
				return i
			}
		}
	}
	// Fall back to a signature hit whose extension length is inconsistent.
	for i := len(buf) - 22; i >= min; i-- {
		if binary.LittleEndian.Uint32(buf[i:]) == 0x06054b50 {
			return i
		}
	}
	return -1
}

func zip64TotalEntries(buf []byte, eocd int, f *os.File, size int64) (int, bool) {
	if eocd < 20 {
		return 0, false
	}
	if binary.LittleEndian.Uint32(buf[eocd-20:]) != 0x07064b50 {
		return 0, false
	}
	offset := int64(binary.LittleEndian.Uint64(buf[eocd-12 : eocd-4]))
	head := make([]byte, 56)
	if _, err := f.ReadAt(head, offset); err != nil {
		return 0, false
	}
	if binary.LittleEndian.Uint32(head) != 0x06064b50 {
		return 0, false
	}
	count := int(binary.LittleEndian.Uint64(head[32:40]))
	if count <= 0 || count > 1<<24 {
		return 0, false
	}
	return count, true
}

// classifyEntries validates every archive entry path and type and returns the
// regular-file entries in deterministic path order. Nothing is written.
func classifyEntries(r *zip.Reader, limits Limits) ([]*zip.File, error) {
	if len(r.File) == 0 {
		return nil, fail("zip", ErrArchiveEmpty, "", errors.New("archive contains no entries"))
	}
	if len(r.File) > limits.MaxEntryCount {
		return nil, failf("zip", ErrEntryLimit, "", "archive contains %d entries, limit is %d", len(r.File), limits.MaxEntryCount)
	}
	seenExact := make(map[string]struct{}, len(r.File))
	folded := make(map[string]string, len(r.File))
	var out []*zip.File
	var total int64
	for _, f := range r.File {
		name := f.Name
		if strings.HasSuffix(name, "/") {
			mode := f.Mode()
			if mode&os.ModeSymlink != 0 {
				return nil, failf("zip", ErrEntryType, name, "archive entry %q is a symbolic link", name)
			}
			if mode&(os.ModeDevice|os.ModeCharDevice|os.ModeNamedPipe|os.ModeSocket) != 0 {
				return nil, failf("zip", ErrEntryType, name, "archive entry %q is a device, FIFO or socket", name)
			}
			if f.UncompressedSize64 != 0 {
				return nil, failf("zip", ErrEntryType, name, "directory entry %q declares non-zero size %d", name, f.UncompressedSize64)
			}
			if err := checkPathSafety(strings.TrimSuffix(name, "/"), limits.MaxPathLen); err != nil {
				return nil, err
			}
			// A pure directory entry carries no content; ignore it rather
			// than materialise an empty directory nobody asked for.
			continue
		}
		if err := checkPathSafety(name, limits.MaxPathLen); err != nil {
			return nil, err
		}
		mode := f.Mode()
		if mode&os.ModeSymlink != 0 {
			return nil, failf("zip", ErrEntryType, name, "archive entry %q is a symbolic link", name)
		}
		if mode&(os.ModeDevice|os.ModeCharDevice|os.ModeNamedPipe|os.ModeSocket) != 0 {
			return nil, failf("zip", ErrEntryType, name, "archive entry %q is a device, FIFO or socket", name)
		}
		if mode.IsDir() {
			if f.UncompressedSize64 != 0 {
				return nil, failf("zip", ErrEntryType, name, "directory entry %q declares non-zero size %d", name, f.UncompressedSize64)
			}
			continue
		}
		if !mode.IsRegular() {
			return nil, failf("zip", ErrEntryType, name, "archive entry %q is not a regular file (mode %v)", name, mode)
		}
		switch f.Method {
		case zip.Store, zip.Deflate:
		default:
			return nil, failf("zip", ErrEntryType, name, "archive entry %q uses unsupported compression method %d", name, f.Method)
		}
		if _, dup := seenExact[name]; dup {
			return nil, failf("zip", ErrDuplicatePath, name, "archive repeats entry path %q", name)
		}
		seenExact[name] = struct{}{}
		key := foldKey(name)
		if prev, clash := folded[key]; clash {
			return nil, failf("zip", ErrDuplicatePath, name, "archive entry %q collides case-insensitively with %q", name, prev)
		}
		folded[key] = name
		size := int64(f.UncompressedSize64)
		if size < 0 {
			return nil, failf("zip", ErrCorrupt, name, "archive entry %q declares an impossible size", name)
		}
		if size > limits.MaxFileBytes {
			return nil, failf("zip", ErrBudgetExceeded, name, "archive entry %q declares %d bytes, per-file limit is %d", name, size, limits.MaxFileBytes)
		}
		if total > limits.MaxTotalBytes-size {
			return nil, failf("zip", ErrBudgetExceeded, name, "archive expanded size exceeds the %d byte budget", limits.MaxTotalBytes)
		}
		total += size
		comp := int64(f.CompressedSize64)
		if size > ratioMinCompressed {
			if comp == 0 {
				return nil, failf("zip", ErrCorrupt, name, "archive entry %q declares %d bytes with zero compressed bytes", name, size)
			}
			if size/comp > limits.MaxCompressionRatio {
				return nil, failf("zip", ErrBudgetExceeded, name, "archive entry %q expands %d bytes from %d compressed bytes (ratio over %d)", name, size, comp, limits.MaxCompressionRatio)
			}
		}
		out = append(out, f)
	}
	if len(out) == 0 {
		return nil, fail("zip", ErrArchiveEmpty, "", errors.New("archive contains no regular files"))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// extractOne writes a single archive entry under contentDir and returns its
// recorded size and digest. Existing paths are never replaced.
func extractOne(ctx context.Context, f *zip.File, contentDir string, limits Limits) (entry, error) {
	target, err := slashJoinForContent(contentDir, f.Name, limits.MaxPathLen)
	if err != nil {
		return entry{}, err
	}
	if dir := filepath.Dir(target); dir != contentDir {
		if _, err := walkExistingDirChain(ctx, contentDir, dir); err != nil {
			return entry{}, err
		}
	}
	rc, err := f.Open()
	if err != nil {
		return entry{}, fail("extract", ErrCorrupt, f.Name, err)
	}
	out, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		rc.Close()
		if errors.Is(err, os.ErrExist) {
			return entry{}, failf("extract", ErrDuplicatePath, target, "extracted path %q already exists", target)
		}
		return entry{}, wrapFS("extract", target, err)
	}
	info, sum, werr := copyAndHash(ctx, out, rc, fDeclaredLimit(f, limits))
	// archive/zip only reports a CRC mismatch when the entry reader closes.
	cerr := rc.Close()
	if werr != nil {
		_ = out.Close()
		_ = os.Remove(target)
		return entry{}, werr
	}
	if cerr != nil {
		_ = out.Close()
		_ = os.Remove(target)
		return entry{}, fail("extract", ErrCorrupt, f.Name, cerr)
	}
	if err := out.Sync(); err != nil {
		_ = out.Close()
		_ = os.Remove(target)
		return entry{}, wrapFS("extract", target, err)
	}
	if err := out.Close(); err != nil {
		_ = os.Remove(target)
		return entry{}, wrapFS("extract", target, err)
	}
	if int64(f.UncompressedSize64) != info {
		return entry{}, failf("extract", ErrCorrupt, target, "entry %q declared %d bytes but expanded to %d", f.Name, f.UncompressedSize64, info)
	}
	fi, err := os.Lstat(target)
	if err != nil {
		return entry{}, wrapFS("extract", target, err)
	}
	if err := rejectLinkFor("extract", target, fi); err != nil {
		return entry{}, err
	}
	if !fi.Mode().IsRegular() {
		return entry{}, failf("extract", ErrEntryType, target, "extracted path is not a regular file")
	}
	return entry{path: f.Name, size: info, digest: sum}, nil
}

func fDeclaredLimit(f *zip.File, limits Limits) int64 {
	declared := int64(f.UncompressedSize64)
	if declared > limits.MaxFileBytes {
		return limits.MaxFileBytes
	}
	return declared
}

// walkExistingDirChain makes sure parent directories of a target were created
// by this extraction and are real directories, then creates the next level.
func walkExistingDirChain(ctx context.Context, base, dir string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", &Error{Op: "extract", Code: ErrCanceled, Path: dir, Inner: err}
	}
	rel, err := filepath.Rel(base, dir)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", failf("extract", ErrPathUnsafe, dir, "extraction path escapes the staging content directory")
	}
	fi, err := os.Lstat(dir)
	if err == nil {
		if err := rejectLinkFor("extract", dir, fi); err != nil {
			return "", err
		}
		if !fi.IsDir() {
			return "", failf("extract", ErrNotDirectory, dir, "path component is not a directory")
		}
		return dir, nil
	}
	if !os.IsNotExist(err) {
		return "", wrapFS("extract", dir, err)
	}
	parent := filepath.Dir(dir)
	if parent == dir {
		return "", failf("extract", ErrPathUnsafe, dir, "cannot create the staging content directory itself")
	}
	if _, err := walkExistingDirChain(ctx, base, parent); err != nil {
		return "", err
	}
	if err := mkdirPrivate(dir); err != nil {
		if errors.Is(err, os.ErrExist) {
			return dir, nil
		}
		return "", wrapFS("extract", dir, err)
	}
	return dir, nil
}
