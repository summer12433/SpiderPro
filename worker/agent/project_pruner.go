package agent

import (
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

// PruneUnusedProjectVersions removes old unreferenced SHA-256 project version
// directories under projectRoot while strictly preserving every version
// referenced in versionsFile, any version newer than minAge, and at least the
// newest keepPerProject versions per project.
func PruneUnusedProjectVersions(projectRoot, versionsFile string, keepPerProject int, minAge time.Duration, now time.Time) (int, error) {
	if err := privateRunRoot(projectRoot); err != nil {
		return 0, err
	}
	if keepPerProject < 1 {
		keepPerProject = defaultProjectKeepPerProject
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
	projDirs, err := os.ReadDir(projectRoot)
	if err != nil {
		return 0, err
	}
	removed := 0
	for _, pe := range projDirs {
		if !projectIDPattern.MatchString(pe.Name()) {
			continue
		}
		pPath := filepath.Join(projectRoot, pe.Name())
		pInfo, err := os.Lstat(pPath)
		if err != nil || pInfo.Mode()&os.ModeSymlink != 0 || !pInfo.IsDir() {
			continue
		}
		verEntries, err := os.ReadDir(pPath)
		if err != nil {
			continue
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
			vPath := filepath.Join(pPath, name)
			vInfo, err := os.Lstat(vPath)
			if err != nil || vInfo.Mode()&os.ModeSymlink != 0 || !vInfo.IsDir() {
				continue
			}
			cands = append(cands, verCand{name: name, path: vPath, modTime: vInfo.ModTime()})
		}
		sort.Slice(cands, func(i, j int) bool {
			return cands[i].modTime.After(cands[j].modTime)
		})
		for idx, c := range cands {
			if idx < keepPerProject {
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
	if removed, err := PruneUnusedProjectVersions(projectRoot, versionsFile, defaultProjectKeepPerProject, defaultProjectMinAge, now); err == nil && removed > 0 {
		log.Printf("WORKER_PROJECT_CACHE_PRUNED removed=%d keep=%d", removed, defaultProjectKeepPerProject)
	}
}
