//go:build !windows

package postgres

import "os"

func readObservedJournal(path string) ([]byte, error) { return os.ReadFile(path) }
