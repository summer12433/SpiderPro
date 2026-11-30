//go:build windows

package agent

import (
	"time"

	"golang.org/x/sys/windows"
)

// MoveFileEx is the Windows atomic replace primitive. Antivirus/indexer
// readers can transiently hold the destination; retry only bounded sharing
// errors and fail closed otherwise.
func replaceProjectVersions(source, target string) error {
	s, err := windows.UTF16PtrFromString(source)
	if err != nil {
		return err
	}
	t, err := windows.UTF16PtrFromString(target)
	if err != nil {
		return err
	}
	for attempt := 0; ; attempt++ {
		err = windows.MoveFileEx(s, t, windows.MOVEFILE_REPLACE_EXISTING|windows.MOVEFILE_WRITE_THROUGH)
		if err == nil || attempt == 19 || (err != windows.ERROR_ACCESS_DENIED && err != windows.ERROR_SHARING_VIOLATION) {
			return err
		}
		time.Sleep(10 * time.Millisecond)
	}
}
