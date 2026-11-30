package project

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"strings"
)

// chunkSize bounds one copy step between the archive reader and the staged
// file. Context is polled once per chunk so a stuck reader is still bounded
// by the caller's deadline at the next chunk boundary.
const chunkSize = 1 << 20

func normalizeExpectedDigest(op, s string) (string, error) {
	if s == "" {
		return "", fail(op, ErrDigestInvalid, "", errors.New("expectedSHA256 must not be empty"))
	}
	lower := lowerHex(s)
	lower = strings.TrimPrefix(lower, "sha256:")
	lower = strings.TrimPrefix(lower, "sha-256:")
	if !isDigest(lower) {
		return "", fail(op, ErrDigestInvalid, "", errors.New("expectedSHA256 must be 64 hexadecimal characters"))
	}
	return lower, nil
}

func lowerHex(s string) string {
	b := []byte(s)
	for i := range b {
		b[i] = toLowerByte(b[i])
	}
	return string(b)
}

func toLowerByte(c byte) byte {
	if c >= 'A' && c <= 'Z' {
		return c + ('a' - 'A')
	}
	return c
}

// copyAndHash streams src into dst while counting bytes and hashing. It stops
// with ErrBudgetExceeded as soon as more than limit bytes would be written,
// so a lying central directory cannot exhaust the disk. dst is never fsynced
// here; the caller closes and syncs.
func copyAndHash(ctx context.Context, dst io.Writer, src io.Reader, limit int64) (n int64, digest string, err error) {
	h := sha256.New()
	buf := make([]byte, chunkSize)
	for {
		if err = ctx.Err(); err != nil {
			return n, "", &Error{Op: "copy", Code: ErrCanceled, Inner: err}
		}
		if limit >= 0 && n > limit {
			return n, "", failf("copy", ErrBudgetExceeded, "", "stream exceeded %d bytes", limit)
		}
		readLimit := int64(len(buf))
		if limit >= 0 && n+readLimit > limit {
			readLimit = limit - n + 1
			if readLimit <= 0 {
				readLimit = 1
			}
		}
		rn, rerr := src.Read(buf[:readLimit])
		if rn > 0 {
			wn, werr := dst.Write(buf[:rn])
			n += int64(wn)
			_, _ = h.Write(buf[:rn])
			if werr != nil {
				return n, "", wrapFS("copy", "", werr)
			}
			if n > limit && limit >= 0 {
				return n, "", failf("copy", ErrBudgetExceeded, "", "stream exceeded %d bytes", limit)
			}
		}
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				return n, hex.EncodeToString(h.Sum(nil)), nil
			}
			return n, "", fail("copy", ErrCorrupt, "", rerr)
		}
	}
}

// SHA256File returns the lowercase hex SHA-256 of a local regular file. It
// refuses symlinks and reparse points so a caller can never be talked into
// hashing a file the path does not really name.
func SHA256File(ctx context.Context, path string) (string, error) {
	const op = "SHA256File"
	p, err := absClean(op, "path", path)
	if err != nil {
		return "", err
	}
	fi, err := os.Lstat(p)
	if err != nil {
		if os.IsNotExist(err) {
			return "", &Error{Op: op, Code: ErrArchiveMissing, Path: p, Inner: err}
		}
		return "", wrapFS(op, p, err)
	}
	if err := rejectLinkFor(op, p, fi); err != nil {
		return "", err
	}
	if !fi.Mode().IsRegular() {
		return "", fail(op, ErrArchiveType, p, errors.New("path is not a regular file"))
	}
	f, err := os.Open(p)
	if err != nil {
		return "", wrapFS(op, p, err)
	}
	defer f.Close()
	_, sum, err := copyAndHash(ctx, io.Discard, f, -1)
	if err != nil {
		return "", err
	}
	return sum, nil
}
