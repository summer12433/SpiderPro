// Package agent is the production Worker-side initiator: it dials out to the
// Master Gateway over mTLS, performs the frozen crawler.gateway.v1 handshake,
// keeps heartbeats, receives TaskOffer frames, and drives the frozen
// crawler.agent.v2 task lifecycle upward.
//
// Boundaries that must not be blurred:
//   - It never connects to PostgreSQL or Redis directly.
//   - It never listens on an inbound port; every connection is outbound.
//   - It never invents wire messages. The frozen v2 contract has no
//     Worker-to-Master ControlAck, so local control results stay local.
//   - It never claims a task finished unless the injected TaskHandler actually
//     returned a terminal outcome.
package agent

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	defaultDialTimeout     = 15 * time.Second
	defaultWriteTimeout    = 15 * time.Second
	defaultSendTimeout     = 10 * time.Second
	defaultRecvTimeout     = 120 * time.Second
	defaultBackoffInitial  = time.Second
	defaultBackoffMax      = 60 * time.Second
	defaultAcceptedTimeout = 60 * time.Second
	defaultMaxConcurrent   = 1
	maxAllowedConcurrent   = 16
	maxSendBytes           = 2 * 1024 * 1024
	maxTaskJSONBytes       = 1024 * 1024
)

var workerIDPattern = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)

// Config is fully explicit. Nothing here is discovered, defaulted to an
// insecure transport, or read from an ambient environment variable.
type Config struct {
	ProjectSync                               *ProjectSyncConfig
	ExecutionEnabled                          bool
	ControlsEnabled                           bool
	ControlFile                               string
	ServiceName                               string
	ServiceStopTimeout                        time.Duration
	ManagedProjectsEnabled                    bool
	ProjectRoot, ProjectVersionsFile, RunRoot string
	RuntimeExecutables                        []string
	ManagedRuntimeDir                         string
	InteractiveEnabled                        bool
	InteractivePipe, InteractiveRunnerSID     string
	// StreamingEnabled opts into durable live output; a Journal and a
	// StreamingTaskHandler are mandatory. Default retains completed output.
	StreamingEnabled bool
	// JournalFile is provisioned in an existing private directory; the CLI
	// requires it for execution. Check-config does not create or lock it.
	JournalFile string
	// WorkerID must equal the SPIFFE worker identity in the client
	// certificate SAN, which the Gateway compares against the TLS principal.
	WorkerID string
	// GatewayAddress is the Master host:port this Agent dials out to.
	GatewayAddress string
	// ServerName is the explicit TLS ServerName used for certificate identity
	// verification against the pinned CA. It is never derived from
	// GatewayAddress, never left empty, and verification is never disabled.
	ServerName string
	// CATLSCertFile, ClientCertFile and ClientKeyFile are PEM paths. Private
	// key material is read once at validation time and never logged.
	CATLSCertFile  string
	ClientCertFile string
	ClientKeyFile  string

	// HeartbeatInterval drives Heartbeat frames. The Gateway enforces a strict
	// per-connection seq starting at zero, so the interval must leave room for
	// its idle timeout.
	HeartbeatInterval time.Duration
	// ReconnectBackoffInitial/Max bound the outbound redial schedule.
	ReconnectBackoffInitial time.Duration
	ReconnectBackoffMax     time.Duration

	DialTimeout  time.Duration
	WriteTimeout time.Duration
	SendTimeout  time.Duration
	RecvTimeout  time.Duration
	// AcceptedTimeout bounds how long the Agent waits for the Master
	// AcceptedCommitted receipt before failing closed on a dispatch.
	AcceptedTimeout time.Duration
	// MaxConcurrentTasks bounds simultaneously running task handlers.
	MaxConcurrentTasks int
	// MaxReconnects stops the run loop after N failed sessions. Zero or a
	// negative value means unbounded, which is the production default.
	MaxReconnects int
}

func (c Config) withDefaults() Config {
	if c.HeartbeatInterval == 0 {
		c.HeartbeatInterval = 20 * time.Second
	}
	if c.ReconnectBackoffInitial == 0 {
		c.ReconnectBackoffInitial = defaultBackoffInitial
	}
	if c.ReconnectBackoffMax == 0 {
		c.ReconnectBackoffMax = defaultBackoffMax
	}
	if c.DialTimeout == 0 {
		c.DialTimeout = defaultDialTimeout
	}
	if c.WriteTimeout == 0 {
		c.WriteTimeout = defaultWriteTimeout
	}
	if c.SendTimeout == 0 {
		c.SendTimeout = defaultSendTimeout
	}
	if c.RecvTimeout == 0 {
		c.RecvTimeout = defaultRecvTimeout
	}
	if c.AcceptedTimeout == 0 {
		c.AcceptedTimeout = defaultAcceptedTimeout
	}
	if c.MaxConcurrentTasks == 0 {
		c.MaxConcurrentTasks = defaultMaxConcurrent
	}
	return c
}

// WithDefaults returns the effective values used by the transport/runtime.
func (c Config) WithDefaults() Config { return c.withDefaults() }

// Validate is fail-closed: an incomplete or ambiguous identity configuration
// never starts a connection attempt.
func (c Config) Validate() error {
	c = c.withDefaults()
	if !workerIDPattern.MatchString(c.WorkerID) {
		return errors.New("WORKER_AGENT_WORKER_ID_INVALID")
	}
	host, port, err := net.SplitHostPort(c.GatewayAddress)
	n, portErr := strconv.Atoi(port)
	if err != nil || portErr != nil || n < 1 || n > 65535 || host == "" || strings.ContainsAny(host, " /\\?#@\r\n\t") || utf8.RuneCountInString(c.GatewayAddress) > 300 {
		return errors.New("WORKER_AGENT_GATEWAY_ADDRESS_INVALID")
	}
	if c.ServerName == "" || len(c.ServerName) > 253 || strings.ContainsAny(c.ServerName, " /\\?#@\r\n\t") {
		return errors.New("WORKER_AGENT_SERVER_NAME_INVALID")
	}
	for _, path := range []string{c.CATLSCertFile, c.ClientCertFile, c.ClientKeyFile} {
		if path == "" || !filepath.IsAbs(path) {
			return errors.New("WORKER_AGENT_TLS_MATERIAL_REQUIRED")
		}
		info, err := os.Stat(path)
		if err != nil || !info.Mode().IsRegular() {
			return errors.New("WORKER_AGENT_TLS_MATERIAL_UNREADABLE")
		}
		if path == c.ClientKeyFile && os.PathSeparator != '\\' && info.Mode().Perm()&0077 != 0 {
			return errors.New("WORKER_AGENT_KEY_PERMISSIONS_INVALID")
		}
	}
	if c.ReconnectBackoffInitial <= 0 || c.ReconnectBackoffMax < c.ReconnectBackoffInitial ||
		c.ReconnectBackoffMax > 30*time.Minute {
		return errors.New("WORKER_AGENT_BACKOFF_INVALID")
	}
	for _, value := range []time.Duration{c.DialTimeout, c.WriteTimeout, c.SendTimeout, c.RecvTimeout, c.AcceptedTimeout} {
		if value <= 0 || value > 30*time.Minute {
			return errors.New("WORKER_AGENT_TIMEOUT_INVALID")
		}
	}
	if c.HeartbeatInterval <= 0 || c.HeartbeatInterval > 5*time.Minute || c.HeartbeatInterval >= c.RecvTimeout {
		return errors.New("WORKER_AGENT_HEARTBEAT_INTERVAL_INVALID")
	}
	if c.MaxConcurrentTasks < 1 || c.MaxConcurrentTasks > maxAllowedConcurrent {
		return errors.New("WORKER_AGENT_CONCURRENCY_INVALID")
	}
	if c.MaxReconnects < 0 {
		return errors.New("WORKER_AGENT_RECONNECT_LIMIT_INVALID")
	}
	return nil
}

func sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type reconnectBackoff struct {
	initial time.Duration
	max     time.Duration
	current time.Duration
	attempt int
}

func newBackoff(initial, max time.Duration) *reconnectBackoff {
	return &reconnectBackoff{initial: initial, max: max}
}

// Next returns the deterministic exponential schedule. Jitter is intentionally
// absent so reconnect timing is unit-testable; the Master, not the Agent, owns
// any admission throttle.
func (b *reconnectBackoff) Next() time.Duration {
	b.attempt++
	if b.attempt == 1 {
		b.current = b.initial
	} else {
		next := b.current * 2
		if next <= 0 || next > b.max {
			next = b.max
		}
		b.current = next
	}
	return b.current
}

func (b *reconnectBackoff) Reset() {
	b.current = 0
	b.attempt = 0
}

func (b *reconnectBackoff) Attempts() int { return b.attempt }
