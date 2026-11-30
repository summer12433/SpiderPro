//go:build windows

package project

// fsyncDir is a no-op on Windows: NTFS metadata for a directory rename is
// committed by the kernel and FlushFileBuffers cannot target a directory
// handle opened this way. File contents are fsynced individually.
func fsyncDir(string) error { return nil }
