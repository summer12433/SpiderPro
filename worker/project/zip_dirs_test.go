package project

import (
	"archive/zip"
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestPublishAcceptsStandardDirectoryEntriesAndRejectsHostileDirs(t *testing.T) {
	t.Run("standard_directory_entries_succeed", func(t *testing.T) {
		root := newRoot(t)
		archive, sha := writeZip(t,
			zipEntry{Name: "app/", Mode: os.ModeDir | 0o755},
			zipEntry{Name: "app/sub/", Mode: os.ModeDir | 0o755},
			zipEntry{Name: "app/sub/main.py", Content: []byte("print('ok')\n")},
			zipEntry{Name: "README.md", Content: []byte("# hello\n")},
		)
		m := mustPublish(t, root, archive, sha)
		if len(m.Files) != 2 {
			t.Fatalf("files=%d want 2 (%+v)", len(m.Files), m.Files)
		}
		if m.Files[0].Path != "README.md" || m.Files[1].Path != "app/sub/main.py" {
			t.Fatalf("unexpected files: %+v", m.Files)
		}
		if _, err := Resolve(context.Background(), root, sha); err != nil {
			t.Fatalf("resolve failed: %v", err)
		}
		raw, err := os.ReadFile(filepath.Join(m.ContentDir(), "app", "sub", "main.py"))
		if err != nil || string(raw) != "print('ok')\n" {
			t.Fatalf("extracted content mismatch: %q err=%v", raw, err)
		}
	})

	t.Run("hostile_directory_paths_rejected", func(t *testing.T) {
		for _, dirName := range []string{"/", "a//", "../", "a/../", "CON/"} {
			dirName := dirName
			t.Run(dirName, func(t *testing.T) {
				root := newRoot(t)
				archive, sha := writeZip(t,
					zipEntry{Name: dirName, Mode: os.ModeDir | 0o755},
					zipEntry{Name: "good.txt", Content: []byte("ok")},
				)
				_, err := Publish(context.Background(), root, archive, sha)
				expectCode(t, err, ErrHostilePath)
			})
		}
	})

	t.Run("nonzero_size_directory_entry_rejected", func(t *testing.T) {
		// Craft a hostile central-directory header directly because Go's
		// zip.Writer itself refuses writing bytes to trailing-slash entries.
		dirHeader := zip.FileHeader{Name: "sneaky/", UncompressedSize64: 14}
		dirHeader.SetMode(os.ModeDir | 0o755)
		fileHeader := zip.FileHeader{Name: "good.txt", Method: zip.Deflate, UncompressedSize64: 2}
		fileHeader.SetMode(0o644)
		_, err := classifyEntries(&zip.Reader{File: []*zip.File{
			{FileHeader: dirHeader},
			{FileHeader: fileHeader},
		}}, DefaultLimits())
		expectCode(t, err, ErrEntryType)
	})

	t.Run("symlink_directory_entry_rejected", func(t *testing.T) {
		root := newRoot(t)
		archive, sha := writeZip(t,
			zipEntry{Name: "linkdir/", Mode: os.ModeSymlink | 0o777},
			zipEntry{Name: "good.txt", Content: []byte("ok")},
		)
		_, err := Publish(context.Background(), root, archive, sha)
		expectCode(t, err, ErrEntryType)
	})

	t.Run("only_directory_entries_is_empty", func(t *testing.T) {
		root := newRoot(t)
		archive, sha := writeZip(t,
			zipEntry{Name: "empty/", Mode: os.ModeDir | 0o755},
		)
		_, err := Publish(context.Background(), root, archive, sha)
		expectCode(t, err, ErrArchiveEmpty)
	})
}
