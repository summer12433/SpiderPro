//go:build windows

package interactive

import (
	"fmt"
	"strings"
	"unsafe"

	"golang.org/x/sys/windows"
)

// currentIdentity returns the token SID string and session id of the process
// running the Runner. The SID comes from the live primary token, never from
// an environment variable.
func currentIdentity() (string, uint32, error) {
	token, err := windows.OpenCurrentProcessToken()
	if err != nil {
		return "", 0, fmt.Errorf("RUNNER_TOKEN_READ_FAILED: %w", err)
	}
	defer token.Close()
	user, err := token.GetTokenUser()
	if err != nil {
		return "", 0, fmt.Errorf("RUNNER_TOKEN_USER_FAILED: %w", err)
	}
	sidString := user.User.Sid.String()
	sessionID, err := processSessionID(currentPID())
	if err != nil {
		return "", 0, err
	}
	return sidString, sessionID, nil
}

func processSessionID(pid uint32) (uint32, error) {
	var sessionID uint32
	if err := windows.ProcessIdToSessionId(pid, &sessionID); err != nil {
		return 0, fmt.Errorf("RUNNER_SESSION_LOOKUP_FAILED: %w", err)
	}
	return sessionID, nil
}

// enumerateSessions is a read-only WTS enumeration. It never queries a user
// token, never sends input, and never changes any session state.
func enumerateSessions() ([]SessionInfo, error) {
	var ptr *windows.WTS_SESSION_INFO
	var count uint32
	// WTS_CURRENT_SERVER_HANDLE is 0: the local machine only.
	if err := windows.WTSEnumerateSessions(0, 0, 1, &ptr, &count); err != nil {
		return nil, fmt.Errorf("RUNNER_WTS_ENUMERATE_FAILED: %w", err)
	}
	defer windows.WTSFreeMemory(uintptr(unsafe.Pointer(ptr)))
	out := make([]SessionInfo, 0, count)
	slice := unsafe.Slice(ptr, count)
	for _, item := range slice {
		station := winStationName(item.WindowStationName)
		out = append(out, SessionInfo{
			SessionID:   item.SessionID,
			State:       mapWTSState(item.State),
			WinStation:  station,
			Interactive: isInteractiveStation(station),
		})
	}
	return out, nil
}

func mapWTSState(state uint32) SessionState {
	switch state {
	case windows.WTSActive:
		return SessionActive
	case windows.WTSDisconnected:
		return SessionDisconnected
	default:
		return SessionOther
	}
}

// winStationName is best effort; a missing name is not a security signal.
func winStationName(raw *uint16) string {
	if raw == nil {
		return ""
	}
	return windows.UTF16PtrToString(raw)
}

// isInteractiveStation accepts only the physical console station plus the
// RDP stations the operator explicitly allowed. Session 0 (services) and any
// WinSta with a non-standard name never count as interactive.
func isInteractiveStation(station string) bool {
	if station == "" {
		return false
	}
	if strings.EqualFold(station, "WinSta0") || strings.EqualFold(station, "Console") || strings.HasPrefix(strings.ToLower(station), "rdp-tcp") {
		return true
	}
	return false
}

// currentPID returns the process id of the Runner.
func currentPID() uint32 { return uint32(windows.GetCurrentProcessId()) }

// equalSIDStrings compares two SID strings canonically. It re-parses both
// sides so "S-1-5-21-1" and any hand-edited casing cannot slip through.
func equalSIDStrings(a, b string) bool {
	if a == "" || b == "" {
		return false
	}
	sa, err1 := windows.StringToSid(a)
	sb, err2 := windows.StringToSid(b)
	if err1 != nil || err2 != nil {
		return false
	}
	return sa.Equals(sb)
}
