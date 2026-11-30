// Package edge routes one TLS listener by ClientHello ALPN. This file owns
// only explicit configuration and validation; it never dials or listens.
package edge

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"time"
)

const maxConfigBytes = 64 << 10

var reservedPorts = map[int]bool{8000: true, 5432: true, 6379: true}

type Error struct{ Code string }

func (e *Error) Error() string { return e.Code }

func fail(code string) error { return &Error{Code: code} }

// Config is fully explicit. Zero values are invalid and never become hidden
// defaults, listeners, or network connections.
type Config struct {
	ListenAddress        string
	WorkerServerName     string
	GRPCUpstream         string
	ArtifactUpstream     string
	ManagementServerName string
	ManagementUpstream   string
	HelloTimeout         time.Duration
	DialTimeout          time.Duration
	MaxConnections       int
}

type fileConfig struct {
	ListenAddress        string  `json:"listen_address"`
	WorkerServerName     string  `json:"worker_server_name"`
	GRPCUpstream         string  `json:"grpc_upstream"`
	ArtifactUpstream     string  `json:"artifact_upstream"`
	ManagementServerName *string `json:"management_server_name"`
	ManagementUpstream   *string `json:"management_upstream"`
	HelloTimeoutSeconds  int     `json:"hello_timeout_seconds"`
	DialTimeoutSeconds   int     `json:"dial_timeout_seconds"`
	MaxConnections       int     `json:"max_connections"`
}

func (c Config) Validate() error {
	listen, err := endpoint(c.ListenAddress, false)
	if err != nil {
		return fail("EDGE_LISTEN_INVALID")
	}
	if !serverName(c.WorkerServerName) {
		return fail("EDGE_SERVER_NAME_INVALID")
	}
	grpc, err := endpoint(c.GRPCUpstream, true)
	if err != nil {
		return fail("EDGE_GRPC_UPSTREAM_INVALID")
	}
	artifact, err := endpoint(c.ArtifactUpstream, true)
	if err != nil {
		return fail("EDGE_ARTIFACT_UPSTREAM_INVALID")
	}
	if listen == grpc || listen == artifact || grpc == artifact {
		return fail("EDGE_ENDPOINTS_COLLIDE")
	}
	if (c.ManagementServerName == "") != (c.ManagementUpstream == "") {
		return fail("EDGE_MANAGEMENT_CONFIG_PARTIAL")
	}
	if c.ManagementServerName != "" {
		if !serverName(c.ManagementServerName) || c.ManagementServerName == c.WorkerServerName {
			return fail("EDGE_MANAGEMENT_SERVER_NAME_INVALID")
		}
		management, err := endpoint(c.ManagementUpstream, true)
		if err != nil {
			return fail("EDGE_MANAGEMENT_UPSTREAM_INVALID")
		}
		if management == listen || management == grpc || management == artifact {
			return fail("EDGE_ENDPOINTS_COLLIDE")
		}
	}
	if c.HelloTimeout < time.Second || c.HelloTimeout > 10*time.Second ||
		c.DialTimeout < time.Second || c.DialTimeout > 10*time.Second ||
		c.MaxConnections < 1 || c.MaxConnections > 256 {
		return fail("EDGE_LIMITS_INVALID")
	}
	return nil
}

// Load reads one absolute private JSON file. It performs no DNS, bind, or
// dial and reports only stable configuration errors.
func Load(path string) (Config, error) {
	var zero Config
	checked, err := checkedFile(path)
	if err != nil {
		return zero, fail("EDGE_CONFIG_FILE_INVALID")
	}
	f, err := os.Open(checked)
	if err != nil {
		return zero, fail("EDGE_CONFIG_FILE_INVALID")
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, maxConfigBytes+1))
	if err != nil || len(raw) > maxConfigBytes || !uniqueJSON(raw) {
		return zero, fail("EDGE_CONFIG_INVALID")
	}
	var file fileConfig
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&file) != nil || decoder.Decode(new(any)) != io.EOF {
		return zero, fail("EDGE_CONFIG_INVALID")
	}
	if file.HelloTimeoutSeconds < 1 || file.HelloTimeoutSeconds > 10 || file.DialTimeoutSeconds < 1 || file.DialTimeoutSeconds > 10 {
		return zero, fail("EDGE_LIMITS_INVALID")
	}
	managementName, managementUpstream := "", ""
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil {
		return zero, fail("EDGE_CONFIG_INVALID")
	}
	_, hasName := fields["management_server_name"]
	_, hasUpstream := fields["management_upstream"]
	if hasName || hasUpstream {
		if !hasName || !hasUpstream || file.ManagementServerName == nil || file.ManagementUpstream == nil ||
			*file.ManagementServerName == "" || *file.ManagementUpstream == "" {
			return zero, fail("EDGE_MANAGEMENT_CONFIG_PARTIAL")
		}
		managementName, managementUpstream = *file.ManagementServerName, *file.ManagementUpstream
	}
	cfg := Config{
		ListenAddress: file.ListenAddress, WorkerServerName: file.WorkerServerName,
		GRPCUpstream: file.GRPCUpstream, ArtifactUpstream: file.ArtifactUpstream,
		ManagementServerName: managementName, ManagementUpstream: managementUpstream,
		HelloTimeout:   time.Duration(file.HelloTimeoutSeconds) * time.Second,
		DialTimeout:    time.Duration(file.DialTimeoutSeconds) * time.Second,
		MaxConnections: file.MaxConnections,
	}
	if err := cfg.Validate(); err != nil {
		return zero, err
	}
	return cfg, nil
}

type parsedEndpoint struct{ address netip.AddrPort }

func endpoint(value string, loopbackOnly bool) (parsedEndpoint, error) {
	host, portText, err := net.SplitHostPort(value)
	if err != nil || host == "" || strings.ContainsAny(value, " \t\r\n") {
		return parsedEndpoint{}, errors.New("invalid")
	}
	port, err := strconv.Atoi(portText)
	canonical := err == nil && strconv.Itoa(port) == portText
	allowedPort := canonical && port >= 1024 && port <= 65535 && !reservedPorts[port]
	if port == 443 && !loopbackOnly && canonical {
		allowedPort = true
	}
	if !allowedPort {
		return parsedEndpoint{}, errors.New("invalid")
	}
	addr, err := netip.ParseAddr(host)
	if err != nil || addr.String() != host || addr != addr.Unmap() || addr.IsMulticast() || addr.IsUnspecified() {
		return parsedEndpoint{}, errors.New("invalid")
	}
	if loopbackOnly && !addr.IsLoopback() {
		return parsedEndpoint{}, errors.New("invalid")
	}
	return parsedEndpoint{address: netip.AddrPortFrom(addr, uint16(port))}, nil
}

func serverName(value string) bool {
	if value == "" || value != strings.ToLower(value) || len(value) > 253 || strings.ContainsAny(value, " /\\?#@%:\r\n\t") {
		return false
	}
	if value == "localhost" {
		return true
	}
	if _, err := netip.ParseAddr(value); err == nil {
		return false
	}
	for _, label := range strings.Split(value, ".") {
		if label == "" || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for _, r := range label {
			if !((r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-') {
				return false
			}
		}
	}
	return true
}

func uniqueJSON(raw []byte) bool {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	token, err := decoder.Token()
	if err != nil || token != json.Delim('{') {
		return false
	}
	seen := map[string]bool{}
	for decoder.More() {
		token, err = decoder.Token()
		key, ok := token.(string)
		if err != nil || !ok || seen[key] {
			return false
		}
		seen[key] = true
		var value json.RawMessage
		if decoder.Decode(&value) != nil {
			return false
		}
	}
	token, err = decoder.Token()
	return err == nil && token == json.Delim('}') && decoder.Decode(new(any)) == io.EOF
}

func checkedFile(path string) (string, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return "", errors.New("invalid")
	}
	for current := path; ; current = filepath.Dir(current) {
		info, err := os.Lstat(current)
		if err != nil || info.Mode()&os.ModeSymlink != 0 || reparse(info) {
			return "", errors.New("invalid")
		}
		if current == filepath.Dir(current) {
			break
		}
	}
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() > maxConfigBytes || info.Sys() == nil {
		return "", errors.New("invalid")
	}
	if links, ok := hardLinkCount(info); ok && links != 1 {
		return "", errors.New("invalid")
	}
	if os.PathSeparator != '\\' && info.Mode().Perm()&0o077 != 0 {
		return "", errors.New("invalid")
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil || filepath.Clean(resolved) != path {
		return "", errors.New("invalid")
	}
	return path, nil
}

func reparse(info os.FileInfo) bool {
	value := reflect.ValueOf(info.Sys())
	if value.IsValid() && value.Kind() == reflect.Ptr && !value.IsNil() {
		value = value.Elem()
	}
	if !value.IsValid() || value.Kind() != reflect.Struct {
		return false
	}
	field := value.FieldByName("FileAttributes")
	return field.IsValid() && field.CanUint() && field.Uint()&0x400 != 0
}

func hardLinkCount(info os.FileInfo) (uint32, bool) {
	value := reflect.ValueOf(info.Sys())
	if value.IsValid() && value.Kind() == reflect.Ptr && !value.IsNil() {
		value = value.Elem()
	}
	if !value.IsValid() || value.Kind() != reflect.Struct {
		return 0, false
	}
	field := value.FieldByName("Nlink")
	if !field.IsValid() {
		field = value.FieldByName("NumberOfLinks")
	}
	if !field.IsValid() || !field.CanUint() {
		return 0, false
	}
	return uint32(field.Uint()), true
}
