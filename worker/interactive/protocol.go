// Package interactive implements the local Windows Interactive Runner link:
// a user explicitly starts the Runner inside an already-logged-on desktop
// session, and the Worker service on the SAME machine drives it over a
// locked-down local named pipe. There is no network listener, no PG/Redis
// access, and no cross-session process creation in this slice: without an
// allowed logged-on session the chain rejects with a stable error.
package interactive

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"
)

// ProtocolVersion is the only wire version this build speaks.
const ProtocolVersion = 1

// Frame limits. Every message is length-prefixed; oversized or unknown
// messages are rejected and the connection is dropped.
const (
	MaxMessageBytes           = 4 << 20
	MaxFrameOverhead          = 8
	MaxChunksPerRun           = 1 << 24
	MaxArgvCount              = 256
	MaxArgLength              = 32768
	MaxEnvCount               = 256
	MaxEnvPairLength          = 32768
	MaxStdinFrameBytes        = 1 << 20
	MinRequestID              = uint64(1)
	MaxRequestID       uint64 = 1 << 53
)

// Frame kinds. Exactly one JSON object per frame.
const (
	KindHello        = "HELLO"
	KindReady        = "READY"
	KindRequest      = "REQUEST"
	KindStarted      = "RUN_STARTED"
	KindChunk        = "OUTPUT_CHUNK"
	KindFinished     = "RUN_FINISHED"
	KindCancel       = "RUN_CANCEL"
	KindReject       = "REJECT"
	KindPing         = "PING"
	KindPong         = "PONG"
	KindProtocolErrs = "PROTOCOL_ERROR"
	KindDeliveryAck  = "DELIVERY_ACK"
)

type DeliveryAckFrame struct {
	RequestID uint64 `json:"request_id"`
	Kind      string `json:"kind"`
	Seq       uint64 `json:"seq"`
}

var (
	ErrProtocol        = errors.New("RUNNER_PROTOCOL_INVALID")
	ErrProtocolVersion = errors.New("RUNNER_PROTOCOL_VERSION_UNSUPPORTED")
	ErrFrameTooLarge   = errors.New("RUNNER_FRAME_TOO_LARGE")
	ErrFrameBudget     = errors.New("RUNNER_FRAME_BUDGET_EXCEEDED")
	ErrRemoteClient    = errors.New("RUNNER_REMOTE_CLIENT_REJECTED")
	ErrCallerDenied    = errors.New("RUNNER_CALLER_NOT_ALLOWED")
	ErrRequestDenied   = errors.New("RUNNER_REQUEST_POLICY_DENIED")
	ErrRequestUnknown  = errors.New("RUNNER_REQUEST_ID_UNKNOWN")
	ErrRunFailed       = errors.New("RUNNER_EXEC_FAILED")
	ErrDeliveryFailed  = errors.New("RUNNER_OUTPUT_DELIVERY_FAILED")
	ErrNonceMismatch   = errors.New("RUNNER_NONCE_MISMATCH")
)

// ErrorStableName maps an error to a wire-safe code, never a stack or path.
func ErrorStableName(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, ErrProtocol):
		return "RUNNER_PROTOCOL_INVALID"
	case errors.Is(err, ErrProtocolVersion):
		return "RUNNER_PROTOCOL_VERSION_UNSUPPORTED"
	case errors.Is(err, ErrFrameTooLarge):
		return "RUNNER_FRAME_TOO_LARGE"
	case errors.Is(err, ErrFrameBudget):
		return "RUNNER_FRAME_BUDGET_EXCEEDED"
	case errors.Is(err, ErrRemoteClient):
		return "RUNNER_REMOTE_CLIENT_REJECTED"
	case errors.Is(err, ErrCallerDenied):
		return "RUNNER_CALLER_NOT_ALLOWED"
	case errors.Is(err, ErrRequestDenied):
		return "RUNNER_REQUEST_POLICY_DENIED"
	case errors.Is(err, ErrNoSessionAvailable):
		return "RUNNER_NO_SESSION"
	case errors.Is(err, ErrSessionNotRequested):
		return "RUNNER_SESSION_NOT_REQUESTED"
	case errors.Is(err, ErrUnsupportedPlatform):
		return "RUNNER_UNSUPPORTED_PLATFORM"
	case errors.Is(err, ErrRunFailed):
		return "RUNNER_EXEC_FAILED"
	case errors.Is(err, ErrDeliveryFailed):
		return "RUNNER_OUTPUT_DELIVERY_FAILED"
	case errors.Is(err, ErrNonceMismatch):
		return "RUNNER_NONCE_MISMATCH"
	}
	return "RUNNER_INTERNAL_ERROR"
}

type HelloFrame struct {
	ProtocolVersion uint32 `json:"protocol_version"`
	Nonce           string `json:"nonce"`
}

type ReadyFrame struct {
	ProtocolVersion     uint32 `json:"protocol_version"`
	Nonce               string `json:"nonce"`
	SessionID           uint32 `json:"session_id"`
	RunnerPID           uint32 `json:"runner_pid"`
	SessionInteractive  bool   `json:"session_interactive"`
	MaxMessageBytes     uint32 `json:"max_message_bytes"`
	MaxConcurrentRuns   uint32 `json:"max_concurrent_runs"`
	AcceptedInteractive bool   `json:"accepted_interactive"`
}

type RequestFrame struct {
	RequestID   uint64   `json:"request_id"`
	Argv        []string `json:"argv"`
	Dir         string   `json:"dir"`
	Env         []string `json:"env,omitempty"`
	Stdin       []byte   `json:"stdin,omitempty"`
	TimeoutMS   int64    `json:"timeout_ms"`
	MaxOutput   int64    `json:"max_output_bytes"`
	Interactive bool     `json:"interactive"`
	Session     string   `json:"session"`
	// Streaming selects the synchronous dual-stream delivery mode: the Runner
	// forwards every stdout/stderr byte as OUTPUT_CHUNK and FINISHED carries
	// only byte counts, never a second copy of the log body.
	Streaming        bool `json:"streaming"`
	DropExcessOutput bool `json:"drop_excess_output,omitempty"`
}

type StartedFrame struct {
	RequestID uint64 `json:"request_id"`
	PID       uint32 `json:"pid"`
}

type ChunkFrame struct {
	RequestID uint64 `json:"request_id"`
	Seq       uint64 `json:"seq"`
	Stream    string `json:"stream"`
	Data      []byte `json:"data"`
}

// ResultJSON is the transport mirror of worker/exec.Result. Times are UTC
// RFC3339Nano strings. Stdout/Stderr are only present in non-streaming mode.
type ResultJSON struct {
	PID             uint32 `json:"pid"`
	Outcome         string `json:"outcome"`
	ExitCode        uint32 `json:"exit_code"`
	ExitCodeValid   bool   `json:"exit_code_valid"`
	Signal          string `json:"signal,omitempty"`
	SignalNo        int    `json:"signal_no,omitempty"`
	CoreDumped      bool   `json:"core_dumped"`
	Terminated      bool   `json:"terminated"`
	Stdout          []byte `json:"stdout,omitempty"`
	Stderr          []byte `json:"stderr,omitempty"`
	StdoutTruncated bool   `json:"stdout_truncated"`
	StderrTruncated bool   `json:"stderr_truncated"`
	StdoutBytes     int64  `json:"stdout_bytes"`
	StderrBytes     int64  `json:"stderr_bytes"`
	CallbackFailed  bool   `json:"callback_failed"`
	TimedOut        bool   `json:"timed_out"`
	Canceled        bool   `json:"canceled"`
	StdinErrorName  string `json:"stdin_error,omitempty"`
	StartedAt       string `json:"started_at,omitempty"`
	FinishedAt      string `json:"finished_at,omitempty"`
}

type FinishedFrame struct {
	RequestID uint64      `json:"request_id"`
	Error     string      `json:"error,omitempty"`
	Result    *ResultJSON `json:"result,omitempty"`
}

type CancelFrame struct {
	RequestID uint64 `json:"request_id"`
}

type RejectFrame struct {
	RequestID uint64 `json:"request_id"`
	Code      string `json:"code"`
}

type PingFrame struct {
	PingID uint64 `json:"ping_id"`
}

type PongFrame struct {
	PingID uint64 `json:"ping_id"`
}

type ProtocolErrorFrame struct {
	Code string `json:"code"`
}

type frameEnvelope struct {
	Kind string          `json:"kind"`
	Body json.RawMessage `json:"body"`
}

// MarshalFrame encodes one frame as [BE length][json envelope].
func MarshalFrame(kind string, body any) ([]byte, error) {
	if kind == "" {
		return nil, ErrProtocol
	}
	raw, err := json.Marshal(body)
	if err != nil {
		return nil, ErrProtocol
	}
	env, err := json.Marshal(frameEnvelope{Kind: kind, Body: raw})
	if err != nil {
		return nil, ErrProtocol
	}
	total := len(env) + MaxFrameOverhead
	if len(env) > MaxMessageBytes || total < 0 {
		return nil, ErrFrameTooLarge
	}
	out := make([]byte, 4+len(env))
	binary.BigEndian.PutUint32(out[:4], uint32(len(env)))
	copy(out[4:], env)
	return out, nil
}

// ReadFrame reads one length-prefixed envelope. A length above the cap is
// refused without allocating the body.
func ReadFrame(r io.Reader) (string, json.RawMessage, error) {
	var head [4]byte
	if _, err := io.ReadFull(r, head[:]); err != nil {
		return "", nil, err
	}
	n := binary.BigEndian.Uint32(head[:])
	if n == 0 || int(n) > MaxMessageBytes {
		return "", nil, ErrFrameTooLarge
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return "", nil, err
	}
	if !json.Valid(buf) || !jsonNoDuplicateKeys(buf) {
		return "", nil, ErrProtocol
	}
	dec := json.NewDecoder(bytes.NewReader(buf))
	dec.DisallowUnknownFields()
	var env frameEnvelope
	if err := dec.Decode(&env); err != nil {
		return "", nil, ErrProtocol
	}
	if dec.Decode(new(any)) != io.EOF {
		return "", nil, ErrProtocol
	}
	if env.Kind == "" || len(env.Body) == 0 {
		return "", nil, ErrProtocol
	}
	return env.Kind, env.Body, nil
}

// DecodeBody strict-decodes a frame body; unknown fields fail closed.
func DecodeBody(raw json.RawMessage, target any) error {
	if len(raw) > MaxMessageBytes || !jsonNoDuplicateKeys(raw) {
		return ErrProtocol
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(target); err != nil {
		return ErrProtocol
	}
	if dec.Decode(new(any)) != io.EOF {
		return ErrProtocol
	}
	return nil
}

func jsonNoDuplicateKeys(raw []byte) bool {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var value func(depth int) bool
	value = func(depth int) bool {
		if depth > 32 {
			return false
		}
		t, err := d.Token()
		if err != nil {
			return false
		}
		delim, ok := t.(json.Delim)
		if !ok {
			return true
		}
		switch delim {
		case '{':
			seen := map[string]bool{}
			for d.More() {
				k, err := d.Token()
				if err != nil {
					return false
				}
				s, ok := k.(string)
				if !ok || seen[s] {
					return false
				}
				seen[s] = true
				if !value(depth + 1) {
					return false
				}
			}
			end, err := d.Token()
			return err == nil && end == json.Delim('}')
		case '[':
			for d.More() {
				if !value(depth + 1) {
					return false
				}
			}
			end, err := d.Token()
			return err == nil && end == json.Delim(']')
		default:
			return false
		}
	}
	if !value(0) {
		return false
	}
	_, err := d.Token()
	return err == io.EOF
}

// ParseTime decodes a transport timestamp, tolerating the zero value.
func ParseTime(value string) (time.Time, error) {
	if value == "" {
		return time.Time{}, nil
	}
	t, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return time.Time{}, ErrProtocol
	}
	return t, nil
}

// FormatTime encodes a transport timestamp.
func FormatTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339Nano)
}

func init() {
	// Guard the framing contract against accidental constant edits.
	if MaxFrameOverhead < 4 {
		panic(fmt.Sprintf("frame overhead %d", MaxFrameOverhead))
	}
}
