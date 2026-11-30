//go:build windows

package agent

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/windows"
)

func journalWindowsHeldImage(t *testing.T) (string, string, *os.File) {
	t.Helper()
	dir := journalTemp(t)
	target, source := filepath.Join(dir, "journal-image"), filepath.Join(dir, "next-image")
	if err := os.WriteFile(target, []byte("old-image"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(source, []byte("new-image"), 0600); err != nil {
		t.Fatal(err)
	}
	reader, err := os.Open(target)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reader.Close() })
	return source, target, reader
}

func TestJournalWindowsReplaceRetriesTransientReader(t *testing.T) {
	source, target, reader := journalWindowsHeldImage(t)
	done := make(chan error, 1)
	go func() { done <- replaceJournal(source, target) }()
	select {
	case err := <-done:
		t.Fatalf("replacement returned before held reader release: %v", err)
	case <-time.After(40 * time.Millisecond):
	}
	_ = reader.Close()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("bounded retry failed after reader released: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("replacement retry hung")
	}
	data, err := os.ReadFile(target)
	if err != nil || string(data) != "new-image" {
		t.Fatal("retry did not atomically install new image")
	}
}

func TestJournalWindowsReplacePersistentDenialIsBounded(t *testing.T) {
	source, target, _ := journalWindowsHeldImage(t)
	start := time.Now()
	err := replaceJournal(source, target)
	if (!errors.Is(err, windows.ERROR_ACCESS_DENIED) && !errors.Is(err, windows.ERROR_SHARING_VIOLATION)) || time.Since(start) > 2*time.Second {
		t.Fatalf("persistent denial not bounded/fail-closed: err=%v elapsed=%v", err, time.Since(start))
	}
	data, readErr := os.ReadFile(target)
	if readErr != nil || string(data) != "old-image" {
		t.Fatal("failed retry mutated authoritative image")
	}
	if _, statErr := os.Stat(source); statErr != nil {
		t.Fatal("failed retry consumed source despite no commit")
	}
}

func TestJournalWindowsReplaceMissingSourceFails(t *testing.T) {
	dir := journalTemp(t)
	if err := replaceJournal(filepath.Join(dir, "missing"), filepath.Join(dir, "target")); err == nil {
		t.Fatal("missing source fabricated success")
	}
}
