//go:build !windows

package project

import "os"

// fsyncDir flushes a directory entry so a rename survives a crash. On unix
// this is an open + fsync; failures are reported to the caller.
func fsyncDir(p string) error {
	f, err := os.Open(p)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}
