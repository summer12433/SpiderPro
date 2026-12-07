package agent

import (
	"fmt"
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

func TestPruneAttemptWorkspacesProtectsAllConcurrentActiveAttempts(t *testing.T) {
	base := journalTemp(t)
	runRoot := filepath.Join(base, "runs")
	if err := os.Mkdir(runRoot, 0700); err != nil {
		t.Fatalf("mkdir runRoot: %v", err)
	}
	secureManagedFixture(t, runRoot)

	mkAttempt := func(id string, age time.Duration) string {
		dir := filepath.Join(runRoot, "attempt-"+id)
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatalf("mkdir %s: %v", id, err)
		}
		if err := os.WriteFile(filepath.Join(dir, "main.py"), []byte("print('ok')\n"), 0600); err != nil {
			t.Fatalf("write %s: %v", id, err)
		}
		mt := time.Now().Add(-age)
		if err := os.Chtimes(dir, mt, mt); err != nil {
			t.Fatalf("chtimes %s: %v", id, err)
		}
		return dir
	}

	// Two long-running attempts that are older than both graceAge (10m) and all
	// 65 completed short tasks (one even older than maxAge=7d).
	longActive1 := "11111111-1111-4111-8111-000000000001"
	longActive2 := "11111111-1111-4111-8111-000000000002"
	incomingID := "11111111-1111-4111-8111-000000000099"
	longDir1 := mkAttempt(longActive1, 12*time.Hour)
	longDir2 := mkAttempt(longActive2, 10*24*time.Hour)

	for i := 1; i <= 65; i++ {
		id := fmt.Sprintf("22222222-2222-4222-8222-%012x", i)
		mkAttempt(id, time.Duration(20+i)*time.Minute)
	}

	release1 := registerActiveAttempt(longActive1)
	defer release1()
	release2 := registerActiveAttempt(longActive2)
	defer release2()

	removed, _ := PruneAttemptWorkspaces(runRoot, incomingID, defaultAttemptMaxAge, defaultAttemptMaxKeep, defaultAttemptGraceAge)
	if removed != 5 {
		t.Fatalf("expected 5 excess completed attempts pruned (65 - 60), got %d", removed)
	}
	for _, mustExist := range []string{longDir1, longDir2} {
		if _, err := os.Stat(mustExist); err != nil {
			t.Fatalf("active concurrent attempt workspace was deleted mid-run: %s (%v)", mustExist, err)
		}
	}

	// Once longActive2 finishes and releases its pin, its expired workspace can be pruned
	// while longActive1 remains protected.
	release2()
	removed2, _ := PruneAttemptWorkspaces(runRoot, incomingID, defaultAttemptMaxAge, defaultAttemptMaxKeep, defaultAttemptGraceAge)
	if removed2 != 1 {
		t.Fatalf("expected released expired attempt to be pruned, got %d", removed2)
	}
	if _, err := os.Stat(longDir2); !os.IsNotExist(err) {
		t.Fatalf("released expired attempt still exists: %s (err=%v)", longDir2, err)
	}
	if _, err := os.Stat(longDir1); err != nil {
		t.Fatalf("still-active attempt workspace was deleted: %s (%v)", longDir1, err)
	}
}
