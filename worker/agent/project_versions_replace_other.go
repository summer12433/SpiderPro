//go:build !windows

package agent

import "os"

func replaceProjectVersions(source, target string) error { return os.Rename(source, target) }
