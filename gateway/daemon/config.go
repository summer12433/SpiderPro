package daemon

import (
	"crypto/tls"
	"crypto/x509"
	"net"
	"strconv"
	"strings"
	"time"

	"crawler-platform/contracts/gateway/server"
)

const (
	minRefreshInterval = 5 * time.Second
	maxRefreshInterval = 24 * time.Hour
	defaultRefresh     = 30 * time.Second
)

type Error struct{ Code string }

func (e *Error) Error() string { return e.Code }

func fail(code string) error { return &Error{Code: code} }

// Config is an explicit process plan. It never reads the environment, never
// dials PostgreSQL or Redis, and never starts a listener by itself.
type Config struct {
	ListenNetwork    string
	ListenHost       string
	ListenPort       int
	TrustDomain      string
	ServerCertPEM    []byte
	ServerKeyPEM     []byte
	ClientCAPEM      []byte
	PostgresDSN      string
	RedisAddress     string
	RedisDB          int
	StreamName       string
	ConsumerGroup    string
	ConsumerName     string
	RelayBatch       int
	RelayLease       time.Duration
	SourceBlock      time.Duration
	SourceMinIdle    time.Duration
	RefreshInterval  time.Duration
	RefreshFailLimit int
	Limits           server.Limits
}

// Plan is the validated, non-secret projection used by tests and operators.
// DSNs, passwords, and PEM private keys are intentionally absent.
type Plan struct {
	ListenNetwork     string
	ListenAddress     string
	TrustDomain       string
	GatewayRole       string
	RelayRole         string
	RedisAddress      string
	RedisDB           int
	StreamName        string
	ConsumerGroup     string
	ConsumerName      string
	RelayBatch        int
	RelayLease        time.Duration
	SourceBlock       time.Duration
	SourceMinIdle     time.Duration
	RefreshInterval   time.Duration
	RefreshFailLimit  int
	Limits            server.Limits
	ConnectsOnPlan    bool
	StartsRedisOnPlan bool
}

var hostPattern = regexpHost()
var namePattern = regexpName()

func regexpHost() interface{ MatchString(string) bool } { return hostMatcher{} }
func regexpName() interface{ MatchString(string) bool } { return nameMatcher{} }

type hostMatcher struct{}
type nameMatcher struct{}

func (hostMatcher) MatchString(value string) bool {
	if value == "" || len(value) > 253 || strings.HasPrefix(value, ".") || strings.HasSuffix(value, ".") {
		return false
	}
	for _, label := range strings.Split(value, ".") {
		if label == "" || len(label) > 63 || strings.HasPrefix(label, "-") || strings.HasSuffix(label, "-") {
			return false
		}
		for _, r := range label {
			if (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (r < '0' || r > '9') && r != '-' {
				return false
			}
		}
	}
	return true
}

func (nameMatcher) MatchString(value string) bool {
	if value == "" || len(value) > 128 {
		return false
	}
	for _, r := range value {
		if (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (r < '0' || r > '9') && r != '.' && r != '_' && r != ':' && r != '-' {
			return false
		}
	}
	return true
}

func (c Config) Plan() (Plan, error) {
	network := c.ListenNetwork
	if network == "" {
		network = "tcp"
	}
	if network != "tcp" && network != "tcp4" && network != "tcp6" {
		return Plan{}, fail("GATEWAY_DAEMON_NETWORK_INVALID")
	}
	if strings.TrimSpace(c.ListenHost) == "" {
		return Plan{}, fail("GATEWAY_DAEMON_HOST_REQUIRED")
	}
	if net.ParseIP(c.ListenHost) == nil && !hostPattern.MatchString(c.ListenHost) {
		return Plan{}, fail("GATEWAY_DAEMON_HOST_INVALID")
	}
	if c.ListenPort < 0 || c.ListenPort > 65535 {
		return Plan{}, fail("GATEWAY_DAEMON_PORT_INVALID")
	}
	if strings.TrimSpace(c.TrustDomain) == "" || strings.TrimSpace(c.PostgresDSN) == "" || strings.TrimSpace(c.RedisAddress) == "" {
		return Plan{}, fail("GATEWAY_DAEMON_CONFIG_INVALID")
	}
	if _, _, err := net.SplitHostPort(c.RedisAddress); err != nil {
		return Plan{}, fail("GATEWAY_DAEMON_REDIS_ADDRESS_INVALID")
	}
	if c.RedisDB < 0 || c.RedisDB > 15 {
		return Plan{}, fail("GATEWAY_DAEMON_REDIS_DB_INVALID")
	}
	for _, value := range []string{c.StreamName, c.ConsumerGroup, c.ConsumerName} {
		if !namePattern.MatchString(value) {
			return Plan{}, fail("GATEWAY_DAEMON_STREAM_CONFIG_INVALID")
		}
	}
	if c.RelayBatch < 1 || c.RelayBatch > 256 || c.RelayLease < 5*time.Second || c.RelayLease > 10*time.Minute {
		return Plan{}, fail("GATEWAY_DAEMON_RELAY_CONFIG_INVALID")
	}
	if c.SourceBlock < 0 || c.SourceMinIdle < 0 {
		return Plan{}, fail("GATEWAY_DAEMON_SOURCE_CONFIG_INVALID")
	}
	interval := c.RefreshInterval
	if interval == 0 {
		interval = defaultRefresh
	}
	if interval < minRefreshInterval || interval > maxRefreshInterval {
		return Plan{}, fail("GATEWAY_DAEMON_REFRESH_INTERVAL_INVALID")
	}
	limit := c.RefreshFailLimit
	if limit == 0 {
		limit = 3
	}
	if limit < 1 || limit > 100 {
		return Plan{}, fail("GATEWAY_DAEMON_REFRESH_LIMIT_INVALID")
	}
	defaults := server.DefaultLimits()
	limits := c.Limits
	if limits.HelloTimeout == 0 {
		limits.HelloTimeout = defaults.HelloTimeout
	}
	if limits.IdleTimeout == 0 {
		limits.IdleTimeout = defaults.IdleTimeout
	}
	if limits.MaxSessions == 0 {
		limits.MaxSessions = defaults.MaxSessions
	}
	if limits.MaxConcurrentOffers == 0 {
		limits.MaxConcurrentOffers = defaults.MaxConcurrentOffers
	}
	if limits.HelloTimeout <= 0 || limits.IdleTimeout <= 0 || limits.MaxSessions < 1 || limits.MaxSessions > 10000 ||
		limits.MaxConcurrentOffers < 1 || limits.MaxConcurrentOffers > 16 {
		return Plan{}, fail("GATEWAY_DAEMON_LIMITS_INVALID")
	}
	if len(c.ServerCertPEM) == 0 || len(c.ServerKeyPEM) == 0 || len(c.ClientCAPEM) == 0 {
		return Plan{}, fail("GATEWAY_DAEMON_TLS_MATERIAL_REQUIRED")
	}
	if _, err := tls.X509KeyPair(c.ServerCertPEM, c.ServerKeyPEM); err != nil {
		return Plan{}, fail("GATEWAY_DAEMON_TLS_MATERIAL_INVALID")
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(c.ClientCAPEM) {
		return Plan{}, fail("GATEWAY_DAEMON_CLIENT_CA_INVALID")
	}
	return Plan{
		ListenNetwork:     network,
		ListenAddress:     net.JoinHostPort(c.ListenHost, strconv.Itoa(c.ListenPort)),
		TrustDomain:       strings.TrimSpace(c.TrustDomain),
		GatewayRole:       "crawler_gateway",
		RelayRole:         "crawler_relay",
		RedisAddress:      c.RedisAddress,
		RedisDB:           c.RedisDB,
		StreamName:        c.StreamName,
		ConsumerGroup:     c.ConsumerGroup,
		ConsumerName:      c.ConsumerName,
		RelayBatch:        c.RelayBatch,
		RelayLease:        c.RelayLease,
		SourceBlock:       c.SourceBlock,
		SourceMinIdle:     c.SourceMinIdle,
		RefreshInterval:   interval,
		RefreshFailLimit:  limit,
		Limits:            limits,
		ConnectsOnPlan:    false,
		StartsRedisOnPlan: false,
	}, nil
}

// ParseListenPort accepts only a canonical decimal port. Zero is explicit and
// means the caller asked for an ephemeral port; nothing is inferred.
func ParseListenPort(value string) (int, error) {
	port, err := strconv.Atoi(value)
	if err != nil || strconv.Itoa(port) != value || port < 0 || port > 65535 {
		return 0, fail("GATEWAY_DAEMON_PORT_INVALID")
	}
	return port, nil
}
