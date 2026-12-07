package agent

import (
	"context"
	"log"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

const (
	defaultProjectKeepPerProject = 5
	defaultProjectMinAge         = 24 * time.Hour
	projectPruneMinInterval      = 15 * time.Minute
)

var (
	projectPruneMu   sync.Mutex
	projectPruneLast = map[string]time.Time{}
)

func pruneDigestDir(dir string, referenced map[string]bool, keep int, minAge time.Duration, now time.Time) int {
	info, err := os.Lstat(dir)
	if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return 0
	}
	verEntries, err := os.ReadDir(dir)
	if err != nil {
		return 0
	}
	type verCand struct {
		name    string
		path    string
		modTime time.Time
	}
	var cands []verCand
	for _, ve := range verEntries {
		name := ve.Name()
		if !projectDigestPattern.MatchString(name) {
			continue
		}
		vPath := filepath.Join(dir, name)
		vInfo, err := os.Lstat(vPath)
		if err != nil || vInfo.Mode()&os.ModeSymlink != 0 || !vInfo.IsDir() {
			continue
		}
		cands = append(cands, verCand{name: name, path: vPath, modTime: vInfo.ModTime()})
	}
	sort.Slice(cands, func(i, j int) bool {
		if !cands[i].modTime.Equal(cands[j].modTime) {
			return cands[i].modTime.After(cands[j].modTime)
		}
		return cands[i].name > cands[j].name
	})
	removed := 0
	for idx, c := range cands {
		if idx < keep {
			continue
		}
		if referenced[c.name] {
			continue
		}
		if minAge > 0 && now.Sub(c.modTime) < minAge {
			continue
		}
		if rmErr := os.RemoveAll(c.path); rmErr == nil {
			removed++
		}
	}
	return removed
}

// PruneUnusedProjectVersions removes old unreferenced SHA-256 project version
// directories under projectRoot/versions/<sha256> (matching worker/project/publish.go)
// as well as any legacy <projectRoot>/<projectId>/<sha256> subdirectories, while
// strictly preserving every version referenced in versionsFile, any version
// newer than minAge, and at least the newest keepPerProject versions.
func PruneUnusedProjectVersions(projectRoot, versionsFile string, keepPerProject int, minAge time.Duration, now time.Time) (int, error) {
	if keepPerProject < 1 {
		keepPerProject = defaultProjectKeepPerProject
	}
	return pruneUnusedProjectVersions(projectRoot, versionsFile, keepPerProject, minAge, now)
}

func pruneUnusedProjectVersions(projectRoot, versionsFile string, keepPerProject int, minAge time.Duration, now time.Time) (int, error) {
	if err := privateRunRoot(projectRoot); err != nil {
		return 0, err
	}
	if keepPerProject < 0 {
		keepPerProject = 0
	}
	if minAge < 0 {
		minAge = defaultProjectMinAge
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	referenced := map[string]bool{}
	if versionsFile != "" {
		m, err := ReadProjectVersions(versionsFile)
		if err != nil {
			// Fail closed: never prune project versions if the active version map cannot be verified.
			return 0, err
		}
		for _, dig := range m {
			if projectDigestPattern.MatchString(dig) {
				referenced[dig] = true
			}
		}
	}
	removed := pruneDigestDir(filepath.Join(projectRoot, "versions"), referenced, keepPerProject, minAge, now)
	projDirs, err := os.ReadDir(projectRoot)
	if err != nil {
		return removed, err
	}
	for _, pe := range projDirs {
		if pe.Name() == "versions" || !projectIDPattern.MatchString(pe.Name()) {
			continue
		}
		removed += pruneDigestDir(filepath.Join(projectRoot, pe.Name()), referenced, keepPerProject, minAge, now)
	}
	return removed, nil
}

func maybePruneUnusedProjectVersions(projectRoot, versionsFile string) {
	if projectRoot == "" {
		return
	}
	now := time.Now().UTC()
	projectPruneMu.Lock()
	last := projectPruneLast[projectRoot]
	if !last.IsZero() && now.Sub(last) < projectPruneMinInterval {
		projectPruneMu.Unlock()
		return
	}
	projectPruneLast[projectRoot] = now
	projectPruneMu.Unlock()
	if versionsFile != "" {
		_, _ = compactProjectVersionsFile(context.Background(), versionsFile, projectRoot, defaultProjectKeepPerProject)
	}
	if removed, err := PruneUnusedProjectVersions(projectRoot, versionsFile, defaultProjectKeepPerProject, defaultProjectMinAge, now); err == nil && removed > 0 {
		log.Printf("WORKER_PROJECT_CACHE_PRUNED removed=%d keep=%d", removed, defaultProjectKeepPerProject)
	}
}
