//go:build windows

package agent

import (
	"errors"
	"time"

	"golang.org/x/sys/windows"
)

func lockJournal(path string) (func() error, error) {
	p, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return nil, err
	}
	h, err := windows.CreateFile(p, windows.GENERIC_READ|windows.GENERIC_WRITE, 0, nil, windows.OPEN_ALWAYS, windows.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		return nil, err
	}
	return func() error { return windows.CloseHandle(h) }, nil
}
func replaceJournal(source, target string) error {
	s, err := windows.UTF16PtrFromString(source)
	if err != nil {
		return err
	}
	t, err := windows.UTF16PtrFromString(target)
	if err != nil {
		return err
	}
	// A short-lived reader (including an observer/antivirus) can prevent
	// replacing an existing Windows file even while delete sharing is set.
	// Retry only these pre-replacement access/sharing errors, with a strict
	// attempt cap. No speculative image/ACK is published while retrying;
	// persistent denial still returns an error and poisons the Journal.
	for attempt := 0; ; attempt++ {
		err = windows.MoveFileEx(s, t, windows.MOVEFILE_REPLACE_EXISTING|windows.MOVEFILE_WRITE_THROUGH)
		if err == nil || attempt == 19 || (!errors.Is(err, windows.ERROR_ACCESS_DENIED) && !errors.Is(err, windows.ERROR_SHARING_VIOLATION)) {
			return err
		}
		time.Sleep(10 * time.Millisecond)
	}
}
