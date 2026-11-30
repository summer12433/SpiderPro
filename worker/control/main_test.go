package control

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// All new tests and helper process files stay inside code/.cache.
func TestMain(m *testing.M) {
	root, err := filepath.Abs("../../.cache/worker-control-tests")
	if err != nil {
		panic(err)
	}
	if err := os.MkdirAll(root, 0o700); err != nil {
		panic(err)
	}
	for _, name := range []string{"TMP", "TEMP", "TMPDIR"} {
		if err := os.Setenv(name, root); err != nil {
			panic(err)
		}
	}
	os.Exit(m.Run())
}

func ownedTempDir(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs("../../.cache/worker-control-tests")
	if err != nil {
		t.Fatal(err)
	}
	dir, err := os.MkdirTemp(root, "case-")
	if err != nil {
		t.Fatal(err)
	}
	rel, err := filepath.Rel(root, dir)
	if err != nil || rel == "." || strings.HasPrefix(rel, "..") || filepath.IsAbs(rel) {
		t.Fatal("unsafe test cleanup")
	}
	t.Cleanup(func() {
		var err error
		for i := 0; i < 20; i++ {
			err = os.RemoveAll(dir)
			if err == nil {
				return
			}
			time.Sleep(25 * time.Millisecond)
		}
		t.Error(err)
	})
	return dir
}
