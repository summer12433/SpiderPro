//go:build !windows

package postgres

import (
	workeragent "crawler-platform/contracts/worker/agent"
	"testing"
)

func nativeManagedRunnerHandler(t *testing.T, dir, python string) workeragent.TaskHandler {
	t.Helper()
	t.Fatal("Windows Session Runner is unavailable on this OS")
	return nil
}
