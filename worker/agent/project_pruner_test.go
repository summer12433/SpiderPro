package agent

import (
	"context"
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

func TestPruneUnusedProjectVersionsCanonicalVersionsLayout(t *testing.T) {
	base := journalTemp(t)
	secureManagedFixture(t, base)
	root := filepath.Join(base, "projects")
	versionsDir := filepath.Join(root, "versions")
	if err := os.MkdirAll(versionsDir, 0o700); err != nil {
		t.Fatal(err)
	}
	secureManagedFixture(t, root)
	secureManagedFixture(t, versionsDir)

	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	mkVer := func(idx int, age time.Duration) string {
		dig := fmt.Sprintf("%064x", idx)
		p := filepath.Join(versionsDir, dig)
		if err := os.MkdirAll(filepath.Join(p, "files"), 0o700); err != nil {
			t.Fatal(err)
		}
		ts := now.Add(-age)
		if err := os.Chtimes(p, ts, ts); err != nil {
			t.Fatal(err)
		}
		return dig
	}
	newest1 := mkVer(11, 2*time.Hour)
	newest2 := mkVer(12, 4*time.Hour)
	refOld := mkVer(13, 10*24*time.Hour)
	recentExtra := mkVer(14, 6*time.Hour)
	stale1 := mkVer(15, 7*24*time.Hour)
	stale2 := mkVer(16, 14*24*time.Hour)

	verFile := filepath.Join(base, "project-versions.json")
	raw, _ := json.Marshal(map[string]string{"demo@" + refOld: refOld})
	if err := os.WriteFile(verFile, raw, 0o600); err != nil {
		t.Fatal(err)
	}

	removed, err := PruneUnusedProjectVersions(root, verFile, 2, 24*time.Hour, now)
	if err != nil {
		t.Fatalf("prune canonical versions layout failed: %v", err)
	}
	if removed != 2 {
		t.Fatalf("removed=%d want 2", removed)
	}
	for _, keep := range []string{newest1, newest2, refOld, recentExtra} {
		if _, err := os.Stat(filepath.Join(versionsDir, keep)); err != nil {
			t.Fatalf("expected canonical version %s preserved: %v", keep, err)
		}
	}
	for _, gone := range []string{stale1, stale2} {
		if _, err := os.Stat(filepath.Join(versionsDir, gone)); !os.IsNotExist(err) {
			t.Fatalf("expected canonical version %s pruned", gone)
		}
	}
}

func TestWriteProjectVersionsCompactsSupersededPerProject(t *testing.T) {
	base := journalTemp(t)
	secureManagedFixture(t, base)
	root := filepath.Join(base, "projects")
	versionsDir := filepath.Join(root, "versions")
	stateDir := filepath.Join(base, "state")
	for _, dir := range []string{root, versionsDir, stateDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		secureManagedFixture(t, dir)
	}
	verFile := filepath.Join(stateDir, "versions.json")
	if err := os.WriteFile(verFile, []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	baseTime := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	mk := func(proj string, idx int) string {
		dig := fmt.Sprintf("%064x", idx)
		p := filepath.Join(versionsDir, dig)
		if err := os.MkdirAll(p, 0o700); err != nil {
			t.Fatal(err)
		}
		ts := baseTime.Add(time.Duration(idx) * time.Minute)
		if err := os.Chtimes(p, ts, ts); err != nil {
			t.Fatal(err)
		}
		if _, err := writeProjectVersionsWithRetain(context.Background(), verFile, root, proj+"@"+dig, dig, 3); err != nil {
			t.Fatalf("writeProjectVersionsWithRetain(%s, %d): %v", proj, idx, err)
		}
		return dig
	}
	var demoDigs []string
	for i := 1; i <= 7; i++ {
		demoDigs = append(demoDigs, mk("demo", i))
	}
	other1 := mk("other", 101)
	other2 := mk("other", 102)

	got, err := ReadProjectVersions(verFile)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 5 {
		t.Fatalf("compacted versions.json has %d entries want 5 (3 demo + 2 other): %v", len(got), got)
	}
	for _, keep := range demoDigs[len(demoDigs)-3:] {
		if got["demo@"+keep] != keep {
			t.Fatalf("expected newest demo version %s retained in %v", keep, got)
		}
	}
	for _, dropped := range demoDigs[:len(demoDigs)-3] {
		if _, exists := got["demo@"+dropped]; exists {
			t.Fatalf("expected superseded demo version %s compacted out of versions.json", dropped)
		}
	}
	if got["other@"+other1] != other1 || got["other@"+other2] != other2 {
		t.Fatalf("expected other project versions preserved: %v", got)
	}
}
