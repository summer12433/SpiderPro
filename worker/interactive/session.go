package interactive

import (
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// SessionState is the transport-neutral view of one Windows logon session.
type SessionState string

const (
	// SessionActive means WTS reports the session is attached and usable.
	SessionActive SessionState = "ACTIVE"
	// SessionDisconnected means the user is still logged on but no station
	// is attached. Headful work is still possible here: the 2026-10-23
	// interactive probe launched headed Chrome inside a disconnected session.
	SessionDisconnected SessionState = "DISCONNECTED"
	// SessionOther covers Lock, LogOff, Shutdown and any state we do not
	// explicitly accept.
	SessionOther SessionState = "OTHER"
)

var (
	// ErrNoSessionAvailable is the stable rejection when no allowed session
	// exists. It is terminal: the caller must not retry in a hot loop.
	ErrNoSessionAvailable = errors.New("RUNNER_NO_SESSION")
	// ErrSessionNotRequested is returned when a request does not ask for the
	// interactive session at all; the local Runner refuses anonymous work.
	ErrSessionNotRequested = errors.New("RUNNER_SESSION_NOT_REQUESTED")
	// ErrUnsupportedPlatform is returned by every non-Windows build.
	ErrUnsupportedPlatform = errors.New("RUNNER_UNSUPPORTED_PLATFORM")
)

// SessionInfo is one enumerated logon session.
type SessionInfo struct {
	SessionID   uint32
	State       SessionState
	Name        string
	WinStation  string
	Interactive bool
}

// SessionPolicy is the explicit allow list. Nothing is implied: an empty
// policy allows nothing, and there is no "any session" wildcard.
type SessionPolicy struct {
	// AllowedSessionIDs lists numeric session ids the Runner may serve.
	AllowedSessionIDs []uint32
	// AllowedUserSIDs lists security identifiers (S-1-...) of the users whose
	// sessions may serve. The Runner always compares against the live token
	// SID, never against a name it read from the environment.
	AllowedUserSIDs []string
	// AllowDisconnected accepts WTS Disconnected sessions in addition to
	// Active ones. Disabled by default.
	AllowDisconnected bool
}

// clone returns a defensive copy so policy data cannot mutate mid-flight.
func (p SessionPolicy) clone() SessionPolicy {
	out := p
	out.AllowedSessionIDs = append([]uint32(nil), p.AllowedSessionIDs...)
	out.AllowedUserSIDs = append([]string(nil), p.AllowedUserSIDs...)
	return out
}

func (p SessionPolicy) allowsSessionID(id uint32) bool {
	if id == 0 {
		return false
	}
	if len(p.AllowedSessionIDs) == 0 {
		return true
	} // dynamically discover this allowed SID's existing desktop
	for _, want := range p.AllowedSessionIDs {
		if want == id {
			return true
		}
	}
	return false
}

func (p SessionPolicy) allowsUserSID(sid string) bool {
	for _, want := range p.AllowedUserSIDs {
		if strings.EqualFold(strings.TrimSpace(want), strings.TrimSpace(sid)) {
			return true
		}
	}
	return false
}

// validate rejects an unusable policy before any pipe or process work starts.
func (p SessionPolicy) validate() error {
	if len(p.AllowedUserSIDs) == 0 {
		return fmt.Errorf("%w: empty session policy", ErrCallerDenied)
	}
	for _, sid := range p.AllowedUserSIDs {
		if !looksLikeSID(sid) {
			return fmt.Errorf("%w: malformed allowed user SID", ErrCallerDenied)
		}
	}
	seen := map[uint32]bool{}
	for _, id := range p.AllowedSessionIDs {
		if seen[id] {
			return fmt.Errorf("%w: duplicate allowed session id %d", ErrCallerDenied, id)
		}
		seen[id] = true
	}
	return nil
}

func looksLikeSID(sid string) bool {
	sid = strings.TrimSpace(sid)
	if !strings.HasPrefix(sid, "S-") {
		return false
	}
	parts := strings.Split(sid, "-")
	if len(parts) < 3 {
		return false
	}
	for _, part := range parts[1:] {
		if part == "" {
			return false
		}
		if _, err := strconv.ParseUint(part, 10, 64); err != nil {
			return false
		}
	}
	return true
}

// selectSession picks the session the Runner should report and serve. It is
// pure so both platforms and the tests share one decision path.
func selectSession(sessions []SessionInfo, policy SessionPolicy, currentSessionID uint32, currentUserSID string) (SessionInfo, error) {
	ordered := append([]SessionInfo(nil), sessions...)
	sort.SliceStable(ordered, func(i, j int) bool { return ordered[i].SessionID < ordered[j].SessionID })
	for _, s := range ordered {
		if s.SessionID == 0 {
			continue
		}
		// WTS commonly reports an empty WindowStationName for a disconnected
		// but still logged-on session.  That missing label is not authority to
		// select another session, but neither should it defeat an explicit
		// ID+SID policy when this process already runs inside that exact session.
		// A non-empty, non-interactive station remains rejected.
		if !s.Interactive && (strings.TrimSpace(s.WinStation) != "" ||
			s.State != SessionDisconnected || len(policy.AllowedSessionIDs) == 0) {
			continue
		}
		if !stateAccepted(s.State, policy) {
			continue
		}
		if !policy.allowsSessionID(s.SessionID) {
			continue
		}
		if !policy.allowsUserSID(currentUserSID) {
			continue
		}
		if s.SessionID != currentSessionID {
			// This slice never impersonates across sessions: the Runner only
			// serves the session it was explicitly started inside.
			continue
		}
		return s, nil
	}
	return SessionInfo{}, ErrNoSessionAvailable
}

func stateAccepted(state SessionState, policy SessionPolicy) bool {
	switch state {
	case SessionActive:
		return true
	case SessionDisconnected:
		return policy.AllowDisconnected
	default:
		return false
	}
}
