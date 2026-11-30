package agent

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestPruneUnusedProjectVersionsPreservesReferencedRecentAndNewest(t *testing.T) {
	base := journalTemp(t)
	secureManagedFixture(t, base)
	root := filepath.Join(base, "projects")
	if err := os.MkdirAll(root, 0o700); err != nil {
		t.Fatal(err)
	}
	secureManagedFixture(t, root)
	projDir := filepath.Join(root, "demo-spider-b")
	if err := os.MkdirAll(projDir, 0o700); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC)
	mkVer := func(idx int, age time.Duration) string {
		dig := fmt.Sprintf("%064x", idx)
		p := filepath.Join(projDir, dig)
		if err := os.MkdirAll(p, 0o700); err != nil {
			t.Fatal(err)
		}
		ts := now.Add(-age)
		if err := os.Chtimes(p, ts, ts); err != nil {
			t.Fatal(err)
		}
		return dig
	}
	newest1 := mkVer(1, 2*time.Hour)
	newest2 := mkVer(2, 4*time.Hour)
	refOld := mkVer(3, 10*24*time.Hour)
	recentExtra := mkVer(4, 6*time.Hour)
	stale1 := mkVer(5, 7*24*time.Hour)
	stale2 := mkVer(6, 14*24*time.Hour)

	verFile := filepath.Join(base, "project-versions.json")
	raw, _ := json.Marshal(map[string]string{"demo-spider-b@" + refOld: refOld})
	if err := os.WriteFile(verFile, raw, 0o600); err != nil {
		t.Fatal(err)
	}

	removed, err := PruneUnusedProjectVersions(root, verFile, 2, 24*time.Hour, now)
	if err != nil {
		t.Fatalf("prune failed: %v", err)
	}
	if removed != 2 {
		t.Fatalf("removed=%d want 2", removed)
	}
	for _, keep := range []string{newest1, newest2, refOld, recentExtra} {
		if _, err := os.Stat(filepath.Join(projDir, keep)); err != nil {
			t.Fatalf("expected %s preserved: %v", keep, err)
		}
	}
	for _, gone := range []string{stale1, stale2} {
		if _, err := os.Stat(filepath.Join(projDir, gone)); !os.IsNotExist(err) {
			t.Fatalf("expected %s pruned", gone)
		}
	}
}
