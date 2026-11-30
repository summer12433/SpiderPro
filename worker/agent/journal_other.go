//go:build !linux && !windows

package agent

import "errors"

func lockJournal(string) (func() error, error) {
	return nil, errors.New("WORKER_JOURNAL_PLATFORM_UNSUPPORTED")
}
func replaceJournal(string, string) error { return errors.New("WORKER_JOURNAL_PLATFORM_UNSUPPORTED") }
