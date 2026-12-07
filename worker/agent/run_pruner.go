package agent

import (
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	defaultAttemptMaxAge    = 7 * 24 * time.Hour
	defaultAttemptMaxKeep   = 60
	defaultAttemptGraceAge  = 10 * time.Minute
	defaultPruneMinInterval = 10 * time.Minute
)

var (
	attemptPruneMu   sync.Mutex
	attemptLastPrune = map[string]time.Time{}
	activeAttemptsMu sync.RWMutex
	activeAttempts   = map[string]int{}
)

// registerActiveAttempt pins attemptID against workspace pruning until the
// returned release function is called. Safe for concurrent and nested calls.
func registerActiveAttempt(attemptID string) func() {
	if attemptID == "" {
		return func() {}
	}
	activeAttemptsMu.Lock()
	activeAttempts[attemptID]++
	activeAttemptsMu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			activeAttemptsMu.Lock()
			if n := activeAttempts[attemptID]; n <= 1 {
				delete(activeAttempts, attemptID)
			} else {
				activeAttempts[attemptID] = n - 1
			}
			activeAttemptsMu.Unlock()
		})
	}
}

func snapshotActiveAttempts(extra ...string) map[string]struct{} {
	activeAttemptsMu.RLock()
	protected := make(map[string]struct{}, len(activeAttempts)+len(extra))
	for id, count := range activeAttempts {
		if count > 0 && id != "" {
			protected[id] = struct{}{}
		}
	}
	activeAttemptsMu.RUnlock()
	for _, id := range extra {
		if id != "" {
			protected[id] = struct{}{}
		}
	}
	return protected
}

type attemptDirEntry struct {
	name    string
	path    string
	modTime time.Time
}

func dirSizeBytes(root string) int64 {
	var total int64
	_ = filepath.WalkDir(root, func(_ string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || d.Type()&os.ModeSymlink != 0 {
			return nil
		}
		if info, statErr := d.Info(); statErr == nil && info.Mode().IsRegular() {
			total += info.Size()
		}
		return nil
	})
	return total
}

// PruneAttemptWorkspaces removes expired or excess completed attempt-<uuid>
// directories directly beneath runRoot while strictly preserving non-attempt
// directories (such as persistent crawler checkpoints/), symlinks, keepAttemptID,
// all currently executing active attempts, and any attempt modified within graceAge.
func PruneAttemptWorkspaces(runRoot, keepAttemptID string, maxAge time.Duration, maxKeep int, graceAge time.Duration) (int, int64) {
	if err := privateRunRoot(runRoot); err != nil {
		return 0, 0
	}
	entries, err := os.ReadDir(runRoot)
	if err != nil {
		return 0, 0
	}
	now := time.Now()
	protected := snapshotActiveAttempts(keepAttemptID)
	var candidates []attemptDirEntry
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, "attempt-") {
			continue
		}
		suffix := strings.TrimPrefix(name, "attempt-")
		if !uuidPattern.MatchString(suffix) {
			continue
		}
		if _, isActive := protected[suffix]; isActive {
			continue
		}
		full := filepath.Join(runRoot, name)
		if _, ok := pathWithin(runRoot, full); !ok {
			continue
		}
		info, lerr := os.Lstat(full)
		if lerr != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			continue
		}
		candidates = append(candidates, attemptDirEntry{
			name:    name,
			path:    full,
			modTime: info.ModTime(),
		})
	}
	if len(candidates) == 0 {
		return 0, 0
	}
	sort.Slice(candidates, func(i, j int) bool {
		if !candidates[i].modTime.Equal(candidates[j].modTime) {
			return candidates[i].modTime.After(candidates[j].modTime)
		}
		return candidates[i].name > candidates[j].name
	})

	removed := 0
	var freed int64
	for idx, cand := range candidates {
		age := now.Sub(cand.modTime)
		if graceAge > 0 && age < graceAge {
			continue
		}
		expired := maxAge > 0 && age > maxAge
		excess := maxKeep > 0 && idx >= maxKeep
		if !expired && !excess {
			continue
		}
		sz := dirSizeBytes(cand.path)
		if err := os.RemoveAll(cand.path); err == nil {
			removed++
			freed += sz
		}
	}
	return removed, freed
}

func maybePruneAttemptWorkspaces(runRoot, keepAttemptID string) {
	cleanRoot := filepath.Clean(runRoot)
	now := time.Now()
	attemptPruneMu.Lock()
	if prev, ok := attemptLastPrune[cleanRoot]; ok && now.Sub(prev) < defaultPruneMinInterval {
		attemptPruneMu.Unlock()
		return
	}
	attemptLastPrune[cleanRoot] = now
	attemptPruneMu.Unlock()
	_, _ = PruneAttemptWorkspaces(cleanRoot, keepAttemptID, defaultAttemptMaxAge, defaultAttemptMaxKeep, defaultAttemptGraceAge)
}
