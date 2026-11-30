package project

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

var fixtureBase string

func TestMain(m *testing.M) {
	root, err := filepath.Abs("../../.cache/s3-project-tests")
	if err != nil {
		os.Exit(2)
	}
	if err := os.MkdirAll(root, 0o700); err != nil {
		os.Exit(2)
	}
	fixtureBase = root
	_ = os.Setenv("TMP", root)
	_ = os.Setenv("TEMP", root)
	_ = os.Setenv("TMPDIR", root)
	os.Exit(m.Run())
}

func newDir(t *testing.T) string {
	t.Helper()
	d, err := os.MkdirTemp(fixtureBase, "dir-")
	if err != nil {
		t.Fatalf("mkdir temp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(d) })
	return d
}

func newRoot(t *testing.T) string {
	t.Helper()
	d := newDir(t)
	secureFixtureRoot(t, d)
	return d
}

type zipEntry struct {
	Name    string
	Content []byte
	Mode    os.FileMode
}

func writeZip(t *testing.T, entries ...zipEntry) (string, string) {
	t.Helper()
	path := filepath.Join(newDir(t), "pkg.zip")
	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	zw := zip.NewWriter(f)
	for _, e := range entries {
		fh := &zip.FileHeader{Name: e.Name, Method: zip.Deflate}
		if e.Mode != 0 {
			fh.SetMode(e.Mode)
		}
		w, err := zw.CreateHeader(fh)
		if err != nil {
			_ = f.Close()
			t.Fatalf("header %q: %v", e.Name, err)
		}
		if len(e.Content) > 0 {
			if _, err := w.Write(e.Content); err != nil {
				_ = f.Close()
				t.Fatalf("write %q: %v", e.Name, err)
			}
		}
	}
	if err := zw.Close(); err != nil {
		_ = f.Close()
		t.Fatalf("zw close: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("file close: %v", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	sum := sha256.Sum256(raw)
	return path, hex.EncodeToString(sum[:])
}

func mustPublish(t *testing.T, root, archive, sha string) Manifest {
	t.Helper()
	m, err := Publish(context.Background(), root, archive, sha)
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	return m
}

func expectCode(t *testing.T, err error, code string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected code %s, got nil", code)
	}
	if got := CodeOf(err); got != code {
		t.Fatalf("expected code %s, got %q (%v)", code, got, err)
	}
}

func goodEntries() []zipEntry {
	return []zipEntry{
		{Name: "app/main.py", Content: []byte("print('hi')\n")},
		{Name: "README.md", Content: []byte("# pkg\n")},
		{Name: "data/notes.txt", Content: []byte("l1\nl2\n")},
	}
}

// 1 publish + resolve + idempotent re-publish.
func TestPublishResolveIdempotent(t *testing.T) {
	root := newRoot(t)
	archive, sha := writeZip(t, goodEntries()...)
	m := mustPublish(t, root, archive, sha)
	if m.Digest != sha {
		t.Errorf("digest %s != %s", m.Digest, sha)
	}
	if !filepath.IsAbs(m.Root) || m.Root != root {
		t.Errorf("root not abs/correct: %q", m.Root)
	}
	if len(m.Files) != 3 {
		t.Fatalf("files=%d want 3", len(m.Files))
	}
	for i := 1; i < len(m.Files); i++ {
		if !(m.Files[i-1].Path < m.Files[i].Path) {
			t.Fatalf("not sorted: %v", m.Files)
		}
	}
	for _, f := range m.Files {
		b, err := os.ReadFile(filepath.Join(m.ContentDir(), filepath.FromSlash(f.Path)))
		if err != nil {
			t.Fatalf("read %s: %v", f.Path, err)
		}
		if int64(len(b)) != f.Size || hexOf(b) != f.Digest {
			t.Errorf("disk mismatch %s", f.Path)
		}
	}
	res, err := Resolve(context.Background(), root, sha)
	if err != nil || res.Digest != m.Digest || len(res.Files) != 3 {
		t.Fatalf("resolve mismatch: %v", err)
	}
	m2 := mustPublish(t, root, archive, sha)
	if m2.Digest != m.Digest {
		t.Fatal("not idempotent")
	}
	des, _ := os.ReadDir(filepath.Join(root, "versions"))
	if len(des) != 1 {
		t.Fatalf("versions=%d want 1", len(des))
	}
}

// 2 wrong sha aborts and leaves no version.
func TestWrongSHANoVersion(t *testing.T) {
	root := newRoot(t)
	archive, _ := writeZip(t, goodEntries()...)
	_, err := Publish(context.Background(), root, archive, strings.Repeat("ab", 32))
	expectCode(t, err, ErrDigestMismatch)
	vd := filepath.Join(root, "versions")
	if des, statErr := os.ReadDir(vd); statErr == nil && len(des) != 0 {
		t.Fatalf("left versions: %v", des)
	}
}

// 3 hostile entry paths.
func TestHostilePaths(t *testing.T) {
	paths := []string{
		"../escape.txt", "a/../../b.txt", "/etc/passwd",
		"//server/share/x.txt", "C:/Windows/x.txt", "notes.txt:secret",
		"dir\\file.txt", "wild*card?.txt", "a//b.txt",
	}
	for _, p := range paths {
		p := p
		t.Run(p, func(t *testing.T) {
			root := newRoot(t)
			archive, sha := writeZip(t, zipEntry{Name: "good.txt", Content: []byte("ok")}, zipEntry{Name: p, Content: []byte("bad")})
			_, err := Publish(context.Background(), root, archive, sha)
			expectCode(t, err, ErrHostilePath)
		})
	}
}

// 4 duplicate + casefold duplicate paths.
func TestDuplicatePaths(t *testing.T) {
	t.Run("exact", func(t *testing.T) {
		root := newRoot(t)
		archive, sha := writeZip(t, zipEntry{Name: "dup.txt", Content: []byte("1")}, zipEntry{Name: "dup.txt", Content: []byte("2")})
		_, err := Publish(context.Background(), root, archive, sha)
		expectCode(t, err, ErrDuplicatePath)
	})
	t.Run("casefold", func(t *testing.T) {
		root := newRoot(t)
		archive, sha := writeZip(t, zipEntry{Name: "Report.TXT", Content: []byte("a")}, zipEntry{Name: "report.txt", Content: []byte("b")})
		_, err := Publish(context.Background(), root, archive, sha)
		expectCode(t, err, ErrDuplicatePath)
	})
}

// 5 symlink/device entries in archive.
func TestSymlinkDeviceEntries(t *testing.T) {
	modes := []struct {
		n string
		m os.FileMode
	}{{"symlink", os.ModeSymlink | 0o777}, {"device", os.ModeDevice | 0o644}, {"fifo", os.ModeNamedPipe | 0o644}}
	for _, tc := range modes {
		tc := tc
		t.Run(tc.n, func(t *testing.T) {
			root := newRoot(t)
			archive, sha := writeZip(t, zipEntry{Name: "weird", Content: []byte("/etc/passwd"), Mode: tc.m})
			_, err := Publish(context.Background(), root, archive, sha)
			expectCode(t, err, ErrEntryType)
		})
	}
}

// 6 windows reserved names + trailing dot/space.
func TestReservedAndTrailing(t *testing.T) {
	for _, p := range []string{"CON.txt", "nul", "dir/COM1.log", "foo.", "bar "} {
		p := p
		t.Run(p, func(t *testing.T) {
			root := newRoot(t)
			archive, sha := writeZip(t, zipEntry{Name: p, Content: []byte("x")})
			_, err := Publish(context.Background(), root, archive, sha)
			expectCode(t, err, ErrHostilePath)
		})
	}
}

// 7 budgets.
func TestBudgets(t *testing.T) {
	t.Run("entry-count", func(t *testing.T) {
		root := newRoot(t)
		archive, sha := writeZip(t, zipEntry{Name: "a", Content: []byte("1")}, zipEntry{Name: "b", Content: []byte("2")}, zipEntry{Name: "c", Content: []byte("3")})
		lim := DefaultLimits()
		lim.MaxEntryCount = 2
		_, err := PublishWithLimits(context.Background(), root, archive, sha, lim)
		expectCode(t, err, ErrEntryLimit)
	})
	t.Run("per-file", func(t *testing.T) {
		root := newRoot(t)
		archive, sha := writeZip(t, zipEntry{Name: "a", Content: bytes.Repeat([]byte("y"), 8192)})
		lim := DefaultLimits()
		lim.MaxFileBytes = 4000
		lim.MaxTotalBytes = 100000
		_, err := PublishWithLimits(context.Background(), root, archive, sha, lim)
		expectCode(t, err, ErrBudgetExceeded)
	})
	t.Run("ratio", func(t *testing.T) {
		root := newRoot(t)
		archive, sha := writeZip(t, zipEntry{Name: "bomb", Content: bytes.Repeat([]byte{0}, 300000)})
		lim := DefaultLimits()
		lim.MaxCompressionRatio = 50
		_, err := PublishWithLimits(context.Background(), root, archive, sha, lim)
		expectCode(t, err, ErrBudgetExceeded)
	})
}

// 8 resolve refuses tamper and extra file.
func TestResolveTamperExtra(t *testing.T) {
	t.Run("tamper", func(t *testing.T) {
		root := newRoot(t)
		archive, sha := writeZip(t, goodEntries()...)
		m := mustPublish(t, root, archive, sha)
		if err := os.WriteFile(filepath.Join(m.ContentDir(), "README.md"), []byte("# evil\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := Resolve(context.Background(), root, sha)
		expectCode(t, err, ErrContentCorrupt)
	})
	t.Run("extra", func(t *testing.T) {
		root := newRoot(t)
		archive, sha := writeZip(t, goodEntries()...)
		m := mustPublish(t, root, archive, sha)
		if err := os.WriteFile(filepath.Join(m.ContentDir(), "sneaky.txt"), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := Resolve(context.Background(), root, sha)
		expectCode(t, err, ErrUnexpectedFile)
	})
}

// 9 cancelled context.
func TestCanceledContext(t *testing.T) {
	root := newRoot(t)
	archive, sha := writeZip(t, goodEntries()...)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := Publish(ctx, root, archive, sha)
	expectCode(t, err, ErrCanceled)
	_, err = Resolve(ctx, root, sha)
	expectCode(t, err, ErrCanceled)
}

// 10 unknown version + malformed digest.
func TestUnknownVersion(t *testing.T) {
	root := newRoot(t)
	archive, sha := writeZip(t, goodEntries()...)
	mustPublish(t, root, archive, sha)
	unknown := strings.Repeat("cd", 32)
	if unknown == sha {
		t.Fatal("collision")
	}
	_, err := Resolve(context.Background(), root, unknown)
	expectCode(t, err, ErrNotFound)
	_, err = Resolve(context.Background(), root, "not-hex")
	expectCode(t, err, ErrDigestInvalid)
}

// 11 root safety.
func TestRootSafety(t *testing.T) {
	t.Run("missing", func(t *testing.T) {
		_, err := Publish(context.Background(), filepath.Join(newDir(t), "ghost"), "x", strings.Repeat("0", 64))
		expectCode(t, err, ErrRootNotDirectory)
	})
	t.Run("is-file", func(t *testing.T) {
		d := newDir(t)
		f := filepath.Join(d, "afile")
		if err := os.WriteFile(f, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := Publish(context.Background(), f, "x", strings.Repeat("0", 64))
		expectCode(t, err, ErrRootNotDirectory)
	})
	t.Run("relative", func(t *testing.T) {
		_, err := Publish(context.Background(), "rel/dir", "x", strings.Repeat("0", 64))
		expectCode(t, err, ErrInvalidInput)
	})
	t.Run("check-root-symlink", func(t *testing.T) {
		link := makeSymlinkDir(t, newDir(t), "linkdir", newRoot(t))
		err := CheckRoot(link)
		if c := CodeOf(err); c != ErrSymlink && c != ErrReparse {
			t.Fatalf("want symlink/reparse, got %q (%v)", c, err)
		}
	})
}

// 12 archive input errors.
func TestArchiveInputErrors(t *testing.T) {
	root := newRoot(t)
	sha := strings.Repeat("0", 64)
	_, err := Publish(context.Background(), root, filepath.Join(newDir(t), "ghost.zip"), sha)
	expectCode(t, err, ErrArchiveMissing)
	_, err = Publish(context.Background(), root, newDir(t), sha)
	expectCode(t, err, ErrArchiveType)
	// a valid archive that contains no regular files -> ErrArchiveEmpty
	empty, esha := writeZip(t)
	_, err = Publish(context.Background(), root, empty, esha)
	expectCode(t, err, ErrArchiveEmpty)
}

func hexOf(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
