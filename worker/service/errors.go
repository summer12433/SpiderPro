package service

import (
	"errors"
	"fmt"
	"strings"
	"unicode"
)

// Stable error codes. They are the only identity the lifecycle exposes, so a
// caller can log the code without ever leaking configuration or credentials.
const (
	CodeOK                  = "SERVICE_OK"
	CodeContextRequired     = "SERVICE_CONTEXT_REQUIRED"
	CodeRunnerRequired      = "SERVICE_RUNNER_REQUIRED"
	CodeNameInvalid         = "SERVICE_NAME_INVALID"
	CodeStopTimeoutInvalid  = "SERVICE_STOP_TIMEOUT_INVALID"
	CodeBackendDetectFailed = "SERVICE_BACKEND_DETECT_FAILED"
	CodeBackendRunFailed    = "SERVICE_BACKEND_RUN_FAILED"
	CodeAlreadyRunning      = "SERVICE_ALREADY_RUNNING"
	CodeRunnerFailed        = "SERVICE_RUNNER_FAILED"
	CodeRunnerPanicked      = "SERVICE_RUNNER_PANICKED"
	CodeStopTimeout         = "SERVICE_STOP_TIMEOUT"
)

// Sentinel causes. They never carry configuration values.
var (
	ErrContextRequired     = errors.New(CodeContextRequired)
	ErrRunnerRequired      = errors.New(CodeRunnerRequired)
	ErrNameRequired        = errors.New("service name is required")
	ErrNameTooLong         = errors.New("service name is too long")
	ErrNameCharsInvalid    = errors.New("service name has invalid characters")
	ErrStopTimeoutInvalid  = errors.New("stop timeout must not be negative")
	ErrStopTimeoutTooLarge = errors.New("stop timeout exceeds the maximum")
	ErrAlreadyRunning      = errors.New(CodeAlreadyRunning)
	ErrStopTimeout         = errors.New(CodeStopTimeout)
	ErrRunnerPanicked      = errors.New(CodeRunnerPanicked)
	ErrBackendUnsupported  = errors.New("service backend is unavailable")
)

// Failure is the coded lifecycle outcome. It satisfies error, so Run returns it
// directly and callers reach the code and exit status with errors.As.
type Failure struct {
	Code  string
	State State
	Err   error
}

// Error renders only the stable code. The CLI prints this string straight to
// stderr and a service backend may surface it, so it must never carry a
// runner's error text, a path, or credential material. The cause stays
// reachable through Unwrap for in-process debugging only.
func (f *Failure) Error() string {
	if f == nil {
		return CodeOK
	}
	if f.Code == "" {
		return CodeRunnerFailed
	}
	return f.Code
}

// Unwrap exposes the local cause for errors.Is/errors.As. It is deliberately
// kept out of Error, so a caller that logs err.Error() prints nothing a runner
// or a TLS stack may have put into its own message.
func (f *Failure) Unwrap() error {
	if f == nil {
		return nil
	}
	return f.Err
}

// asFailure keeps an existing *Failure, codes a foreign error once, and records
// the state the machine was in when the outcome was produced.
func asFailure(err error, state State) *Failure {
	if err == nil {
		return nil
	}
	var f *Failure
	if errors.As(err, &f) && f != nil {
		if f.State == "" {
			f.State = state
		}
		return f
	}
	code := CodeRunnerFailed
	switch {
	case errors.Is(err, ErrContextRequired):
		code = CodeContextRequired
	case errors.Is(err, ErrRunnerRequired):
		code = CodeRunnerRequired
	case errors.Is(err, ErrStopTimeoutInvalid), errors.Is(err, ErrStopTimeoutTooLarge):
		code = CodeStopTimeoutInvalid
	case errors.Is(err, ErrAlreadyRunning):
		code = CodeAlreadyRunning
	case errors.Is(err, ErrStopTimeout):
		code = CodeStopTimeout
	case errors.Is(err, ErrRunnerPanicked):
		code = CodeRunnerPanicked
	case errors.Is(err, ErrNameRequired), errors.Is(err, ErrNameTooLong), errors.Is(err, ErrNameCharsInvalid):
		code = CodeNameInvalid
	case errors.Is(err, ErrBackendUnsupported):
		code = CodeBackendRunFailed
	}
	return &Failure{Code: code, State: state, Err: err}
}

// ExitCode is the process/service exit status for an outcome. nil is 0 and
// every failure, including a stop timeout, is non-zero.
func ExitCode(err error) int {
	if err == nil {
		return 0
	}
	var f *Failure
	if errors.As(err, &f) && f != nil {
		if f.Code == CodeStopTimeout {
			return 6
		}
		return 1
	}
	return 1
}

// validateName accepts the names a service backend can actually carry while
// rejecting anything that could smuggle arguments or control characters.
func validateName(name string) error {
	if name == "" {
		return ErrNameRequired
	}
	if len(name) > MaxNameLength {
		return ErrNameTooLong
	}
	if strings.TrimSpace(name) != name || strings.HasPrefix(name, "-") || strings.HasPrefix(name, "/") {
		return ErrNameCharsInvalid
	}
	for _, r := range name {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			continue
		}
		switch r {
		case '-', '_', '.', ' ':
			continue
		}
		return ErrNameCharsInvalid
	}
	return nil
}

// ValidateName reports whether name is usable as a service name. It never
// touches the system.
func ValidateName(name string) error {
	if err := validateName(name); err != nil {
		return &Failure{Code: CodeNameInvalid, State: StateStopped, Err: err}
	}
	return nil
}

// FormatStatus renders a status line that is safe to log: it carries no
// configuration, paths, or credentials.
func FormatStatus(st Status) string {
	return fmt.Sprintf("state=%s accepts=%d checkpoint=%d wait_hint_ms=%d exit_code=%d",
		st.State, st.Accepts, st.CheckPoint, st.WaitHint.Milliseconds(), st.ExitCode)
}
