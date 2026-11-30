//go:build windows

package postgres

import (
	"io"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/windows"
)

// Minimize observer interference with Journal's MoveFileEx(REPLACE_EXISTING).
// Go os.Open/ReadFile lacks FILE_SHARE_DELETE. Some Windows filesystems still
// block replacement of open destinations even with delete sharing, so close
// immediately after reading; production Journal has a bounded retry as well.
func openObservedJournal(path string) (*os.File, error) {
	p, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return nil, err
	}
	h, err := windows.CreateFile(p, windows.GENERIC_READ,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		nil, windows.OPEN_EXISTING, windows.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(h), path), nil
}

func readObservedJournal(path string) ([]byte, error) {
	f, err := openObservedJournal(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(f)
}

func TestObservationJournalReaderReleasesBeforeAtomicReplace(t *testing.T) {
	dir := t.TempDir()
	target, source := filepath.Join(dir, "journal.json"), filepath.Join(dir, "next.json")
	if err := os.WriteFile(target, []byte("old-image"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(source, []byte("new-image"), 0600); err != nil {
		t.Fatal(err)
	}
	// Prove the old fixture really blocks replacement while its handle is
	// held; this is deterministic, not an attribution to a passing rerun.
	old, err := os.Open(target)
	if err != nil {
		t.Fatal(err)
	}
	from, _ := windows.UTF16PtrFromString(source)
	to, _ := windows.UTF16PtrFromString(target)
	err = windows.MoveFileEx(from, to, windows.MOVEFILE_REPLACE_EXISTING|windows.MOVEFILE_WRITE_THROUGH)
	_ = old.Close()
	// MoveFileEx reports ACCESS_DENIED for a destination lacking delete
	// sharing on this Windows host; other versions report SHARING_VIOLATION.
	if err != windows.ERROR_SHARING_VIOLATION && err != windows.ERROR_ACCESS_DENIED {
		t.Fatalf("old observer did not demonstrate sharing violation: %v", err)
	}
	reader, err := openObservedJournal(target)
	if err != nil {
		t.Fatal(err)
	}
	before, err := io.ReadAll(reader)
	_ = reader.Close()
	if err != nil || string(before) != "old-image" {
		t.Fatal("open observer lost original immutable image")
	}
	if err = windows.MoveFileEx(from, to, windows.MOVEFILE_REPLACE_EXISTING|windows.MOVEFILE_WRITE_THROUGH); err != nil {
		t.Fatalf("replacement failed after observer released: %v", err)
	}
	after, err := readObservedJournal(target)
	if err != nil || string(after) != "new-image" {
		t.Fatal("new observer did not see atomic replacement")
	}
}
