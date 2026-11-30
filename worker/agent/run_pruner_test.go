package agent

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestPruneAttemptWorkspacesPreservesCheckpointsActiveAndRecent(t *testing.T) {
	base := journalTemp(t)
	runRoot := filepath.Join(base, "runs")
	if err := os.Mkdir(runRoot, 0700); err != nil {
		t.Fatalf("mkdir runRoot: %v", err)
	}
	secureManagedFixture(t, runRoot)

	// Non-attempt persistent directory (e.g. --no-fresh checkpoints) must NEVER be pruned.
	ckptDir := filepath.Join(runRoot, "checkpoints", "demo-spider-a")
	if err := os.MkdirAll(ckptDir, 0700); err != nil {
		t.Fatalf("mkdir checkpoints: %v", err)
	}
	ckptFile := filepath.Join(ckptDir, "success.txt")
	if err := os.WriteFile(ckptFile, []byte("JFK,LAX,2026-11-28\n"), 0600); err != nil {
		t.Fatalf("write checkpoint: %v", err)
	}
	oldTime := time.Now().Add(-30 * 24 * time.Hour)
	_ = os.Chtimes(filepath.Join(runRoot, "checkpoints"), oldTime, oldTime)

	// Non-UUID attempt-* dir must also be untouched.
	customDir := filepath.Join(runRoot, "attempt-custom-keep")
	if err := os.Mkdir(customDir, 0700); err != nil {
		t.Fatalf("mkdir custom: %v", err)
	}
	_ = os.Chtimes(customDir, oldTime, oldTime)

	mkAttempt := func(id string, age time.Duration, payloadSize int) string {
		dir := filepath.Join(runRoot, "attempt-"+id)
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatalf("mkdir %s: %v", id, err)
		}
		if payloadSize > 0 {
			if err := os.WriteFile(filepath.Join(dir, "out.log"), make([]byte, payloadSize), 0600); err != nil {
				t.Fatalf("write %s: %v", id, err)
			}
		}
		mt := time.Now().Add(-age)
		if err := os.Chtimes(dir, mt, mt); err != nil {
			t.Fatalf("chtimes %s: %v", id, err)
		}
		return dir
	}

	keepID := "00000000-0000-4000-8000-000000000001"
	keepDir := mkAttempt(keepID, 20*24*time.Hour, 100)                                     // old, but active keepAttemptID
	graceDir := mkAttempt("00000000-0000-4000-8000-000000000002", 2*time.Minute, 100)       // within grace window
	newestKeep1 := mkAttempt("00000000-0000-4000-8000-000000000003", 1*time.Hour, 128)      // kept (within maxKeep=2 & <maxAge)
	excessDir := mkAttempt("00000000-0000-4000-8000-000000000004", 2*time.Hour, 512)        // pruned (index 2 >= maxKeep=2)
	expiredDir := mkAttempt("00000000-0000-4000-8000-000000000005", 10*24*time.Hour, 1024)  // pruned (older than maxAge=7d)

	removed, freed := PruneAttemptWorkspaces(runRoot, keepID, 7*24*time.Hour, 2, 10*time.Minute)
	if removed != 2 {
		t.Fatalf("expected 2 removed attempt dirs, got %d", removed)
	}
	if freed != 512+1024 {
		t.Fatalf("expected 1536 freed bytes, got %d", freed)
	}

	for _, mustExist := range []string{ckptFile, customDir, keepDir, graceDir, newestKeep1} {
		if _, err := os.Stat(mustExist); err != nil {
			t.Fatalf("expected path to be preserved: %s (%v)", mustExist, err)
		}
	}
	for _, mustBeGone := range []string{excessDir, expiredDir} {
		if _, err := os.Stat(mustBeGone); !os.IsNotExist(err) {
			t.Fatalf("expected attempt dir to be pruned: %s (err=%v)", mustBeGone, err)
		}
	}
}
