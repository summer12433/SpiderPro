//go:build !windows

package project

import (
	"os"
	"path/filepath"
	"testing"
)

// secureFixtureRoot tightens the DACL/mode of an owned fixture root so the
// library's requirePrivateDir audit passes on the current platform. On POSIX
// this is just a 0700 chmod on the root the test just created.
func secureFixtureRoot(t *testing.T, root string) {
	t.Helper()
	if err := os.Chmod(root, 0o700); err != nil {
		t.Fatalf("chmod fixture root: %v", err)
	}
}

// makeSymlinkDir creates a symlink pointing at target under parent and returns
// its path, or skips the test when the platform will not let us make one.
func makeSymlinkDir(t *testing.T, parent, name, target string) string {
	t.Helper()
	link := filepath.Join(parent, name)
	if err := os.Symlink(target, link); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	return link
}
