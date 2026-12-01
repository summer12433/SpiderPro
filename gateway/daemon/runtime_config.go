package daemon

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"crawler-platform/contracts/gateway/controlplane"
	"crawler-platform/contracts/gateway/identity"
	"crawler-platform/contracts/gateway/postgres"
	redisstream "crawler-platform/contracts/gateway/redis"
	"crawler-platform/contracts/gateway/server"
	taskvalidator "crawler-platform/contracts/gateway/validator"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	maxRuntimeConfigBytes = 1 << 20
	maxCredentialBytes    = 64 << 10
	maxMaterialBytes      = 1 << 20
	maxProfileBytes       = 4 << 20
	defaultConnectTimeout = 5 * time.Second
	defaultStartupTimeout = 30 * time.Second
	defaultShutdown       = 15 * time.Second
	defaultRelayInterval  = time.Second
)

// RedisTLSFile is an optional explicit Redis TLS configuration. It never
// contains inline credentials, and there is deliberately no insecure skip.
type RedisTLSFile struct {
	CAFile     string `json:"ca_file"`
	CertFile   string `json:"cert_file"`
	KeyFile    string `json:"key_file"`
	ServerName string `json:"server_name"`
}

// RuntimeFile is the operator-facing JSON document. Every path must be
// absolute; there is no environment, default DSN, or implicit secret lookup.
type RuntimeFile struct {
	ListenNetwork      string        `json:"listen_network"`
	ListenHost         string        `json:"listen_host"`
	ListenPort         int           `json:"listen_port"`
	TrustDomain        string        `json:"trust_domain"`
	ServerCertFile     string        `json:"server_cert_file"`
	ServerKeyFile      string        `json:"server_key_file"`
	ClientCAFile       string        `json:"client_ca_file"`
	GatewayDSNFile     string        `json:"gateway_postgres_dsn_file"`
	RelayDSNFile       string        `json:"relay_postgres_dsn_file"`
	RedisAddress       string        `json:"redis_address"`
	RedisDB            int           `json:"redis_db"`
	RedisUsername      string        `json:"redis_username"`
	RedisPasswordFile  string        `json:"redis_password_file"`
	RedisTLS           *RedisTLSFile `json:"redis_tls"`
	StreamName         string        `json:"stream_name"`
	ConsumerGroup      string        `json:"consumer_group"`
	ConsumerName       string        `json:"consumer_name"`
	RelayBatch         int           `json:"relay_batch"`
	RelayLeaseSec      int           `json:"relay_lease_seconds"`
	SourceBlockMS      int           `json:"source_block_milliseconds"`
	SourceMinIdleMS    int           `json:"source_min_idle_milliseconds"`
	RefreshInterval    int           `json:"refresh_interval_seconds"`
	RefreshFailLimit   int           `json:"refresh_fail_limit"`
	HelloTimeoutSec     int           `json:"hello_timeout_seconds"`
	IdleTimeoutSec      int           `json:"idle_timeout_seconds"`
	MaxSessions         int           `json:"max_sessions"`
	MaxConcurrentOffers int           `json:"max_concurrent_offers"`
	RuntimeProfiles    string        `json:"runtime_profiles_file"`
	BrowserProfiles    string        `json:"browser_profiles_file"`
	ConnectTimeoutSec  int           `json:"connect_timeout_seconds"`
	StartupTimeoutSec  int           `json:"startup_timeout_seconds"`
	ShutdownTimeoutSec int           `json:"shutdown_timeout_seconds"`
	RelayIntervalMS    int           `json:"relay_interval_milliseconds"`
	MaxPostgresConns   int32         `json:"max_postgres_connections"`
	ControlSocket      string        `json:"control_socket"`
	OperatorUIDs       []uint32      `json:"operator_uids"`
	AdminUIDs          []uint32      `json:"admin_uids"`
	OperatorGIDs       []uint32      `json:"operator_gids"`
	AdminGIDs          []uint32      `json:"admin_gids"`
}

type runtimeMaterial struct {
	Config           Config
	Plan             Plan
	RelayDSN         string
	RedisUsername    string
	RedisPassword    string
	RedisTLS         *tls.Config
	RuntimeProfiles  []byte
	BrowserProfiles  []byte
	ConnectTimeout   time.Duration
	StartupTimeout   time.Duration
	ShutdownTimeout  time.Duration
	RelayInterval    time.Duration
	MaxPostgresConns int32
	ControlSocket    string
	OperatorPolicy   controlplane.OperatorPolicy
}

func decodeRuntimeFile(data []byte) (RuntimeFile, error) {
	var file RuntimeFile
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&file); err != nil {
		return RuntimeFile{}, fail("GATEWAY_DAEMON_CONFIG_FILE_INVALID")
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return RuntimeFile{}, fail("GATEWAY_DAEMON_CONFIG_FILE_INVALID")
	}
	return file, nil
}

// CheckConfiguration validates all explicit files and the non-secret plan
// without opening PostgreSQL, Redis, or a socket.
func CheckConfiguration(path string) (Plan, error) {
	material, err := loadRuntimeMaterial(path)
	if err != nil {
		return Plan{}, err
	}
	if _, err := taskvalidator.NewSnapshotJSON(material.RuntimeProfiles, material.BrowserProfiles); err != nil {
		return Plan{}, fail("GATEWAY_DAEMON_PROFILE_SNAPSHOT_INVALID")
	}
	if _, err := pgxpool.ParseConfig(material.Config.PostgresDSN); err != nil {
		return Plan{}, fail("GATEWAY_DAEMON_GATEWAY_PG_DSN_INVALID")
	}
	if _, err := pgxpool.ParseConfig(material.RelayDSN); err != nil {
		return Plan{}, fail("GATEWAY_DAEMON_RELAY_PG_DSN_INVALID")
	}
	return material.Plan, nil
}

func loadRuntimeMaterial(path string) (runtimeMaterial, error) {
	if strings.TrimSpace(path) == "" || !filepath.IsAbs(path) {
		return runtimeMaterial{}, fail("GATEWAY_DAEMON_CONFIG_PATH_INVALID")
	}
	data, err := readRegularFile(path, maxRuntimeConfigBytes, false)
	if err != nil {
		return runtimeMaterial{}, err
	}
	file, err := decodeRuntimeFile(data)
	if err != nil {
		return runtimeMaterial{}, err
	}
	certPEM, err := readPath(file.ServerCertFile, maxMaterialBytes, false)
	if err != nil {
		return runtimeMaterial{}, err
	}
	keyPEM, err := readPath(file.ServerKeyFile, maxMaterialBytes, true)
	if err != nil {
		return runtimeMaterial{}, err
	}
	caPEM, err := readPath(file.ClientCAFile, maxMaterialBytes, false)
	if err != nil {
		return runtimeMaterial{}, err
	}
	gatewayDSN, err := readSecretText(file.GatewayDSNFile)
	if err != nil {
		return runtimeMaterial{}, err
	}
	relayDSN, err := readSecretText(file.RelayDSNFile)
	if err != nil {
		return runtimeMaterial{}, err
	}
	var redisPassword string
	if strings.TrimSpace(file.RedisPasswordFile) != "" {
		redisPassword, err = readSecretText(file.RedisPasswordFile)
		if err != nil {
			return runtimeMaterial{}, err
		}
	}
	runtimesJSON, err := readPath(file.RuntimeProfiles, maxProfileBytes, false)
	if err != nil {
		return runtimeMaterial{}, err
	}
	browsersJSON, err := readPath(file.BrowserProfiles, maxProfileBytes, false)
	if err != nil {
		return runtimeMaterial{}, err
	}
	connectTimeout := durationSeconds(file.ConnectTimeoutSec, defaultConnectTimeout)
	startupTimeout := durationSeconds(file.StartupTimeoutSec, defaultStartupTimeout)
	shutdownTimeout := durationSeconds(file.ShutdownTimeoutSec, defaultShutdown)
	relayInterval := durationMilliseconds(file.RelayIntervalMS, defaultRelayInterval)
	if connectTimeout <= 0 || startupTimeout <= 0 || shutdownTimeout <= 0 || relayInterval <= 0 {
		return runtimeMaterial{}, fail("GATEWAY_DAEMON_TIMEOUT_INVALID")
	}
	maxConns := file.MaxPostgresConns
	if maxConns == 0 {
		maxConns = 8
	}
	if maxConns < 1 || maxConns > 128 {
		return runtimeMaterial{}, fail("GATEWAY_DAEMON_POSTGRES_POOL_INVALID")
	}
	cfg := Config{
		ListenNetwork:    file.ListenNetwork,
		ListenHost:       file.ListenHost,
		ListenPort:       file.ListenPort,
		TrustDomain:      file.TrustDomain,
		ServerCertPEM:    certPEM,
		ServerKeyPEM:     keyPEM,
		ClientCAPEM:      caPEM,
		PostgresDSN:      gatewayDSN,
		RedisAddress:     file.RedisAddress,
		RedisDB:          file.RedisDB,
		StreamName:       file.StreamName,
		ConsumerGroup:    file.ConsumerGroup,
		ConsumerName:     file.ConsumerName,
		RelayBatch:       file.RelayBatch,
		RelayLease:       time.Duration(file.RelayLeaseSec) * time.Second,
		SourceBlock:      time.Duration(file.SourceBlockMS) * time.Millisecond,
		SourceMinIdle:    time.Duration(file.SourceMinIdleMS) * time.Millisecond,
		RefreshInterval:  time.Duration(file.RefreshInterval) * time.Second,
		RefreshFailLimit: file.RefreshFailLimit,
		Limits: server.Limits{
			HelloTimeout:        time.Duration(file.HelloTimeoutSec) * time.Second,
			IdleTimeout:         time.Duration(file.IdleTimeoutSec) * time.Second,
			MaxSessions:         file.MaxSessions,
			MaxConcurrentOffers: file.MaxConcurrentOffers,
		},
	}
	plan, err := cfg.Plan()
	if err != nil {
		return runtimeMaterial{}, err
	}
	redisTLS, err := loadRedisTLS(file.RedisTLS, plan.RedisAddress)
	if err != nil {
		return runtimeMaterial{}, err
	}
	return runtimeMaterial{
		Config:           cfg,
		Plan:             plan,
		RelayDSN:         relayDSN,
		RedisUsername:    strings.TrimSpace(file.RedisUsername),
		RedisPassword:    redisPassword,
		RedisTLS:         redisTLS,
		RuntimeProfiles:  runtimesJSON,
		BrowserProfiles:  browsersJSON,
		ConnectTimeout:   connectTimeout,
		StartupTimeout:   startupTimeout,
		ShutdownTimeout:  shutdownTimeout,
		RelayInterval:    relayInterval,
		MaxPostgresConns: maxConns,
		ControlSocket:    strings.TrimSpace(file.ControlSocket),
		OperatorPolicy: controlplane.OperatorPolicy{
			OperatorUIDs: append([]uint32(nil), file.OperatorUIDs...),
			AdminUIDs:    append([]uint32(nil), file.AdminUIDs...),
			OperatorGIDs: append([]uint32(nil), file.OperatorGIDs...),
			AdminGIDs:    append([]uint32(nil), file.AdminGIDs...),
		},
	}, nil
}

func loadRedisTLS(file *RedisTLSFile, address string) (*tls.Config, error) {
	if file == nil {
		return nil, nil
	}
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return nil, fail("GATEWAY_DAEMON_REDIS_ADDRESS_INVALID")
	}
	serverName := strings.TrimSpace(file.ServerName)
	if serverName == "" {
		serverName = host
	}
	if serverName == "" {
		return nil, fail("GATEWAY_DAEMON_REDIS_TLS_INVALID")
	}
	config := &tls.Config{ServerName: serverName, MinVersion: tls.VersionTLS12}
	if strings.TrimSpace(file.CAFile) != "" {
		caPEM, err := readPath(file.CAFile, maxMaterialBytes, false)
		if err != nil {
			return nil, err
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(caPEM) {
			return nil, fail("GATEWAY_DAEMON_REDIS_TLS_INVALID")
		}
		config.RootCAs = roots
	}
	certFile := strings.TrimSpace(file.CertFile)
	keyFile := strings.TrimSpace(file.KeyFile)
	if (certFile == "") != (keyFile == "") {
		return nil, fail("GATEWAY_DAEMON_REDIS_TLS_INVALID")
	}
	if certFile != "" {
		certPEM, err := readPath(certFile, maxMaterialBytes, false)
		if err != nil {
			return nil, err
		}
		keyPEM, err := readPath(keyFile, maxMaterialBytes, true)
		if err != nil {
			return nil, err
		}
		certificate, err := tls.X509KeyPair(certPEM, keyPEM)
		if err != nil {
			return nil, fail("GATEWAY_DAEMON_REDIS_TLS_INVALID")
		}
		config.Certificates = []tls.Certificate{certificate}
	}
	return config, nil
}

func readPath(path string, limit int64, secret bool) ([]byte, error) {
	if strings.TrimSpace(path) == "" || !filepath.IsAbs(path) {
		return nil, fail("GATEWAY_DAEMON_CONFIG_PATH_INVALID")
	}
	return readRegularFile(path, limit, secret)
}

func readSecretText(path string) (string, error) {
	data, err := readPath(path, maxCredentialBytes, true)
	if err != nil {
		return "", err
	}
	value := strings.TrimRight(string(data), "\r\n")
	if strings.TrimSpace(value) == "" {
		return "", fail("GATEWAY_DAEMON_SECRET_EMPTY")
	}
	return value, nil
}

func readRegularFile(path string, limit int64, secret bool) ([]byte, error) {
	if strings.TrimSpace(path) == "" || !filepath.IsAbs(path) {
		return nil, fail("GATEWAY_DAEMON_CONFIG_PATH_INVALID")
	}
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() {
		return nil, fail("GATEWAY_DAEMON_CONFIG_FILE_INVALID")
	}
	if info.Size() < 0 || info.Size() > limit {
		return nil, fail("GATEWAY_DAEMON_CONFIG_FILE_INVALID")
	}
	if secret && runtime.GOOS != "windows" && info.Mode().Perm()&0o077 != 0 {
		return nil, fail("GATEWAY_DAEMON_SECRET_PERMISSIONS")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, fail("GATEWAY_DAEMON_CONFIG_FILE_INVALID")
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil || int64(len(data)) > limit {
		return nil, fail("GATEWAY_DAEMON_CONFIG_FILE_INVALID")
	}
	return data, nil
}

func durationSeconds(value int, fallback time.Duration) time.Duration {
	if value == 0 {
		return fallback
	}
	return time.Duration(value) * time.Second
}

func durationMilliseconds(value int, fallback time.Duration) time.Duration {
	if value == 0 {
		return fallback
	}
	return time.Duration(value) * time.Millisecond
}

// ErrorCode returns only a stable, non-secret diagnostic token. Unknown
// errors are collapsed rather than interpolated into logs.
func ErrorCode(err error) string {
	if err == nil {
		return ""
	}
	var own *Error
	if errors.As(err, &own) && stableCode(own.Code) {
		return own.Code
	}
	var pg *postgres.Error
	if errors.As(err, &pg) && stableCode(pg.Code) {
		return pg.Code
	}
	var redisErr *redisstream.Error
	if errors.As(err, &redisErr) && stableCode(redisErr.Code) {
		return redisErr.Code
	}
	var identityErr *identity.Error
	if errors.As(err, &identityErr) && stableCode(identityErr.Code) {
		return identityErr.Code
	}
	var validatorErr *taskvalidator.Error
	if errors.As(err, &validatorErr) && stableCode(validatorErr.Code) {
		return validatorErr.Code
	}
	return "GATEWAY_DAEMON_INTERNAL_ERROR"
}

func stableCode(value string) bool {
	if len(value) < 3 || len(value) > 96 || value[0] < 'A' || value[0] > 'Z' {
		return false
	}
	allowedPrefix := false
	for _, prefix := range []string{"GATEWAY_", "PG_", "REDIS_", "IDENTITY_", "TASK_", "PROFILE_", "BROWSER_", "RUNTIME_", "WORKER_", "INTERACTIVE_", "CONTROL_"} {
		if strings.HasPrefix(value, prefix) {
			allowedPrefix = true
			break
		}
	}
	if !allowedPrefix {
		return false
	}
	for _, char := range value {
		if (char < 'A' || char > 'Z') && (char < '0' || char > '9') && char != '_' {
			return false
		}
	}
	return true
}
