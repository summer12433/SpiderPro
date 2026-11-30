//go:build windows

package agent

// The temporary file was synced before MoveFileEx(WRITE_THROUGH). There is
// no portable directory Sync on Windows; this is not a guarantee against
// physical power loss or controller/OS cache loss.
func syncProjectVersionsDir(string) error { return nil }
