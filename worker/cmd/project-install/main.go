// project-install downloads one explicitly granted project version and reports
// a Worker archive receipt. It never executes archive contents, connects to
// PG/Redis, or writes credentials into output. The install core owns all
// staging, publishing, mapping, and receipt semantics.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"time"

	"crawler-platform/contracts/worker/agent"
	"crawler-platform/contracts/worker/project"
)

const (
	maxConfigBytes  = 1 << 20
	defaultTimeout  = 120
	maxTimeout      = 300
	defaultVersions = 100
	maxVersions     = 1000
)

var (
	workerIDPattern  = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)
	projectIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)
	digestPattern    = regexp.MustCompile(`^[0-9a-f]{64}$`)
	grantIDPattern   = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
)

type fileConfig struct {
	BaseURL             string `json:"base_url"`
	ServerName          string `json:"server_name"`
	TrustDomain         string `json:"trust_domain"`
	CACertFile          string `json:"ca_cert_file"`
	ClientCertFile      string `json:"client_cert_file"`
	ClientKeyFile       string `json:"client_key_file"`
	ProjectRoot         string `json:"project_root"`
	StagingRoot         string `json:"staging_root"`
	ProjectVersionsFile string `json:"project_versions_file"`
	WorkerID            string `json:"worker_id"`
	GrantID             string `json:"grant_id"`
	ProjectID           string `json:"project_id"`
	ArchiveSHA256       string `json:"archive_sha256"`
	TimeoutSeconds      int    `json:"timeout_seconds"`
	MaxVersions         int    `json:"max_versions"`
}

type commandOutput struct {
	Status           string `json:"status"`
	WorkerID         string `json:"worker_id"`
	ProjectVersionID string `json:"project_version_id"`
	ArchiveSHA256    string `json:"archive_sha256"`
	ManifestSHA256   string `json:"manifest_sha256"`
	FileCount        int    `json:"file_count"`
	TotalBytes       int64  `json:"total_bytes"`
	ReceiptStatus    string `json:"receipt_status"`
	Replayed         bool   `json:"replayed"`
}

func load(path string) (fileConfig, error) {
	var cfg fileConfig
	if path == "" || !filepath.IsAbs(path) {
		return cfg, errors.New("WORKER_PROJECT_INSTALL_CONFIG_REQUIRED")
	}
	checked, err := checkedFile(path, false)
	if err != nil {
		return cfg, errors.New("WORKER_PROJECT_INSTALL_CONFIG_INVALID")
	}
	f, err := os.Open(checked)
	if err != nil {
		return cfg, errors.New("WORKER_PROJECT_INSTALL_CONFIG_INVALID")
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, maxConfigBytes+1))
	if err != nil || len(raw) > maxConfigBytes || !uniqueJSON(raw) {
		return cfg, errors.New("WORKER_PROJECT_INSTALL_CONFIG_INVALID")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if dec.Decode(&cfg) != nil || dec.Decode(new(any)) != io.EOF {
		return cfg, errors.New("WORKER_PROJECT_INSTALL_CONFIG_INVALID")
	}
	if cfg.TimeoutSeconds == 0 {
		cfg.TimeoutSeconds = defaultTimeout
	}
	if cfg.MaxVersions == 0 {
		cfg.MaxVersions = defaultVersions
	}
	if cfg.TimeoutSeconds < 1 || cfg.TimeoutSeconds > maxTimeout || cfg.MaxVersions < 1 || cfg.MaxVersions > maxVersions {
		return cfg, errors.New("WORKER_PROJECT_INSTALL_LIMIT_INVALID")
	}
	if !workerIDPattern.MatchString(cfg.WorkerID) || !projectIDPattern.MatchString(cfg.ProjectID) ||
		!digestPattern.MatchString(cfg.ArchiveSHA256) || !grantIDPattern.MatchString(cfg.GrantID) {
		return cfg, errors.New("WORKER_PROJECT_INSTALL_ID_INVALID")
	}
	if !validTrustDomain(cfg.TrustDomain) || cfg.ServerName == "" || len(cfg.ServerName) > 253 ||
		strings.ContainsAny(cfg.ServerName, " /\\?#@%\r\n\t") {
		return cfg, errors.New("WORKER_PROJECT_INSTALL_TLS_IDENTITY_INVALID")
	}
	parsed, err := url.Parse(cfg.BaseURL)
	if err != nil || parsed.Scheme != "https" || parsed.Host == "" || parsed.User != nil ||
		parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" || parsed.Opaque != "" {
		return cfg, errors.New("WORKER_PROJECT_INSTALL_ENDPOINT_INVALID")
	}
	if parsed.Hostname() == "" || parsed.Port() == "" || strings.ContainsAny(parsed.Hostname(), " \r\n\t") {
		return cfg, errors.New("WORKER_PROJECT_INSTALL_ENDPOINT_INVALID")
	}
	for _, p := range []string{cfg.CACertFile, cfg.ClientCertFile, cfg.ClientKeyFile} {
		if _, err := checkedFile(p, p == cfg.ClientKeyFile); err != nil {
			return cfg, errors.New("WORKER_PROJECT_INSTALL_TLS_PATH_INVALID")
		}
	}
	for _, p := range []string{cfg.ProjectRoot, cfg.StagingRoot, filepath.Dir(cfg.ProjectVersionsFile)} {
		if _, err := checkedDirectory(p); err != nil {
			return cfg, errors.New("WORKER_PROJECT_INSTALL_PRIVATE_DIR_INVALID")
		}
	}
	if !filepath.IsAbs(cfg.ProjectVersionsFile) || filepath.Clean(cfg.ProjectVersionsFile) != cfg.ProjectVersionsFile {
		return cfg, errors.New("WORKER_PROJECT_INSTALL_MAP_PATH_INVALID")
	}
	if _, err := os.Lstat(cfg.ProjectVersionsFile); err == nil {
		if _, err = checkedFile(cfg.ProjectVersionsFile, false); err != nil {
			return cfg, errors.New("WORKER_PROJECT_INSTALL_MAP_PATH_INVALID")
		}
	} else if !os.IsNotExist(err) {
		return cfg, errors.New("WORKER_PROJECT_INSTALL_MAP_PATH_INVALID")
	}
	if overlaps(cfg.ProjectRoot, cfg.StagingRoot) || overlaps(cfg.ProjectRoot, filepath.Dir(cfg.ProjectVersionsFile)) ||
		overlaps(cfg.StagingRoot, filepath.Dir(cfg.ProjectVersionsFile)) {
		return cfg, errors.New("WORKER_PROJECT_INSTALL_PATH_OVERLAP")
	}
	return cfg, nil
}

func buildTLSConfig(cfg fileConfig) (*tls.Config, string, error) {
	caPEM, err := os.ReadFile(cfg.CACertFile)
	if err != nil {
		return nil, "", errors.New("WORKER_PROJECT_INSTALL_CA_INVALID")
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		return nil, "", errors.New("WORKER_PROJECT_INSTALL_CA_INVALID")
	}
	pair, err := tls.LoadX509KeyPair(cfg.ClientCertFile, cfg.ClientKeyFile)
	if err != nil || len(pair.Certificate) == 0 {
		return nil, "", errors.New("WORKER_PROJECT_INSTALL_CLIENT_CERT_INVALID")
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil || !time.Now().Before(leaf.NotAfter) || time.Now().Before(leaf.NotBefore) {
		return nil, "", errors.New("WORKER_PROJECT_INSTALL_CLIENT_CERT_INVALID")
	}
	if len(leaf.URIs) != 1 || leaf.URIs[0].String() != "spiffe://"+cfg.TrustDomain+"/workers/"+cfg.WorkerID {
		return nil, "", errors.New("WORKER_PROJECT_INSTALL_CLIENT_IDENTITY_INVALID")
	}
	usageAllowed := false
	for _, usage := range leaf.ExtKeyUsage {
		if usage == x509.ExtKeyUsageClientAuth {
			usageAllowed = true
		}
	}
	if !usageAllowed {
		return nil, "", errors.New("WORKER_PROJECT_INSTALL_CLIENT_USAGE_INVALID")
	}
	pair.Leaf = leaf
	derDigest := sha256.Sum256(leaf.Raw)
	return &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots, ServerName: cfg.ServerName,
		Certificates: []tls.Certificate{pair}, NextProtos: []string{"http/1.1"}}, hex.EncodeToString(derDigest[:]), nil
}

func safeHTTPClient(tlsConfig *tls.Config, timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout: timeout,
		Transport: &http.Transport{
			TLSClientConfig: tlsConfig, Proxy: nil, DisableCompression: true,
			ForceAttemptHTTP2: false, TLSHandshakeTimeout: 10 * time.Second,
			ResponseHeaderTimeout: 15 * time.Second, ExpectContinueTimeout: time.Second,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return errors.New("WORKER_PROJECT_INSTALL_REDIRECT_REJECTED")
		},
	}
}

func run(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("project-install", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	configPath := flags.String("config", "", "absolute private JSON config")
	check := flags.Bool("check-config", false, "validate config and TLS material only; no network or writes")
	if flags.Parse(args) != nil || flags.NArg() != 0 {
		fmt.Fprintln(stderr, "WORKER_PROJECT_INSTALL_ARGUMENT_INVALID")
		return 2
	}
	cfg, err := load(*configPath)
	if err != nil {
		fmt.Fprintln(stderr, err.Error())
		return 2
	}
	tlsConfig, certificateSHA256, err := buildTLSConfig(cfg)
	if err != nil {
		fmt.Fprintln(stderr, err.Error())
		return 2
	}
	if *check {
		return 0
	}
	timeout := time.Duration(cfg.TimeoutSeconds) * time.Second
	client := safeHTTPClient(tlsConfig, timeout)
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	result, err := agent.InstallProject(ctx, agent.ProjectInstallOptions{
		BaseURL: cfg.BaseURL, Root: cfg.ProjectRoot, StagingRoot: cfg.StagingRoot,
		VersionsFile: cfg.ProjectVersionsFile, WorkerID: cfg.WorkerID, GrantID: cfg.GrantID,
		ProjectID: cfg.ProjectID, Digest: cfg.ArchiveSHA256, Client: client,
		Timeout: timeout, MaxVersions: cfg.MaxVersions, CertificateSHA256: certificateSHA256,
	})
	if err != nil {
		// Core errors may contain paths or transport details. CLI output exposes
		// only a stable generic result; it never prints config or TLS material.
		// The install core deliberately returns stable WORKER_* error codes. Keep
		// that code in diagnostics (never paths, URLs, or certificate material)
		// so operators can distinguish a rejected response from a local guard.
		code := err.Error()
		if i := strings.IndexByte(code, ':'); i >= 0 {
			code = code[:i]
		}
		if len(code) > 96 || !strings.HasPrefix(code, "WORKER_") {
			code = "WORKER_PROJECT_INSTALL_FAILED"
		}
		fmt.Fprintln(stderr, code)
		return 1
	}
	output := struct {
		Status           string `json:"status"`
		WorkerID         string `json:"worker_id"`
		ProjectVersionID string `json:"project_version_id"`
		ArchiveSHA256    string `json:"archive_sha256"`
		ManifestSHA256   string `json:"manifest_sha256"`
		FileCount        int    `json:"file_count"`
		TotalBytes       int64  `json:"total_bytes"`
		ReceiptStatus    string `json:"receipt_status"`
		MappingUpdated   bool   `json:"mapping_updated"`
		Replayed         bool   `json:"replayed"`
	}{Status: result.Status, WorkerID: cfg.WorkerID, ProjectVersionID: result.ProjectVersionID,
		ArchiveSHA256: result.ArchiveSHA256, ManifestSHA256: result.ManifestSHA256,
		FileCount: len(result.Manifest.Files), TotalBytes: result.Manifest.TotalSize(),
		ReceiptStatus: result.ReceiptStatus, MappingUpdated: result.MappingUpdated, Replayed: result.Replayed}
	if err := json.NewEncoder(stdout).Encode(output); err != nil {
		fmt.Fprintln(stderr, "WORKER_PROJECT_INSTALL_OUTPUT_FAILED")
		return 1
	}
	return 0
}

func checkedFile(path string, secret bool) (string, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return "", errors.New("INVALID")
	}
	for p := path; ; p = filepath.Dir(p) {
		info, err := os.Lstat(p)
		if err != nil || info.Mode()&os.ModeSymlink != 0 || reparse(info) {
			return "", errors.New("INVALID")
		}
		if p == filepath.Dir(p) {
			break
		}
	}
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() > maxConfigBytes || info.Sys() == nil {
		return "", errors.New("INVALID")
	}
	if nlink, ok := hardLinkCount(info); ok && nlink != 1 {
		return "", errors.New("INVALID")
	}
	if secret && os.PathSeparator != '\\' && info.Mode().Perm()&0o077 != 0 {
		return "", errors.New("INVALID")
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil || filepath.Clean(resolved) != path {
		return "", errors.New("INVALID")
	}
	return path, nil
}

func checkedDirectory(path string) (string, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || project.CheckRoot(path) != nil {
		return "", errors.New("INVALID")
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

func overlaps(left, right string) bool {
	left, right = filepath.Clean(left), filepath.Clean(right)
	rel, err := filepath.Rel(left, right)
	if err == nil && (rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)))) {
		return true
	}
	rel, err = filepath.Rel(right, left)
	return err == nil && (rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))))
}

func validTrustDomain(value string) bool {
	if value == "" || strings.TrimSpace(value) != value || strings.ContainsAny(value, "/:?#@%") {
		return false
	}
	for _, label := range strings.Split(value, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for _, r := range label {
			if !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '-') {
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
	seen := make(map[string]bool)
	for decoder.More() {
		token, err = decoder.Token()
		if err != nil {
			return false
		}
		key, ok := token.(string)
		if !ok || seen[key] {
			return false
		}
		seen[key] = true
		var rawValue json.RawMessage
		if decoder.Decode(&rawValue) != nil {
			return false
		}
	}
	token, err = decoder.Token()
	return err == nil && token == json.Delim('}') && decoder.Decode(new(any)) == io.EOF
}

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }
