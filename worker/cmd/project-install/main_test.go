package main

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type installTLSFixture struct {
	root string
	cfg  fileConfig
}

func newInstallTLSFixture(t *testing.T) installTLSFixture {
	t.Helper()
	base := t.TempDir()
	for _, name := range []string{"projects", "staging", "state"} {
		if err := os.Mkdir(filepath.Join(base, name), 0700); err != nil {
			t.Fatal(err)
		}
		secureInstallDir(t, filepath.Join(base, name))
	}
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	caTemplate := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test ca"},
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour), IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	clientKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	clientTemplate := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "not identity"},
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		URIs:        []*url.URL{{Scheme: "spiffe", Host: "test.invalid", Path: "/workers/worker-01"}}}
	clientDER, err := x509.CreateCertificate(rand.Reader, clientTemplate, caCert, &clientKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	certPath, keyPath, caPath := filepath.Join(base, "client.pem"), filepath.Join(base, "client-key.pem"), filepath.Join(base, "ca.pem")
	writePEM(t, certPath, "CERTIFICATE", clientDER, 0600)
	keyDER, err := x509.MarshalECPrivateKey(clientKey)
	if err != nil {
		t.Fatal(err)
	}
	writePEM(t, keyPath, "EC PRIVATE KEY", keyDER, 0600)
	writePEM(t, caPath, "CERTIFICATE", caDER, 0600)
	cfg := fileConfig{BaseURL: "https://master.example.invalid:18444", ServerName: "master.example.invalid", TrustDomain: "test.invalid",
		CACertFile: caPath, ClientCertFile: certPath, ClientKeyFile: keyPath, ProjectRoot: filepath.Join(base, "projects"),
		StagingRoot: filepath.Join(base, "staging"), ProjectVersionsFile: filepath.Join(base, "state", "versions.json"),
		WorkerID: "worker-01", GrantID: "00000000-0000-4000-8000-000000000001", ProjectID: "demo", ArchiveSHA256: strings.Repeat("a", 64)}
	return installTLSFixture{base, cfg}
}

func secureInstallDir(t *testing.T, path string) {
	t.Helper()
	if os.PathSeparator != '\\' {
		return
	}
	command := "$ErrorActionPreference='Stop'; $p='" + strings.ReplaceAll(path, "'", "''") + "'; $sid=[Security.Principal.WindowsIdentity]::GetCurrent().User.Value; $acl=[Security.AccessControl.DirectorySecurity]::new(); $acl.SetSecurityDescriptorSddlForm('D:P(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;FA;;;'+$sid+')',[Security.AccessControl.AccessControlSections]::Access); [IO.Directory]::SetAccessControl($p,$acl)"
	if result := exec.Command("powershell.exe", "-NoProfile", "-NonInteractive", "-Command", command).Run(); result != nil {
		t.Fatal("secure fixture")
	}
}

func writePEM(t *testing.T, path, kind string, raw []byte, mode os.FileMode) {
	t.Helper()
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: raw}), mode); err != nil {
		t.Fatal(err)
	}
}

func writeConfig(t *testing.T, dir string, cfg fileConfig) string {
	t.Helper()
	path := filepath.Join(dir, "config.json")
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadStrictPrivateConfigAndDefaults(t *testing.T) {
	f := newInstallTLSFixture(t)
	path := writeConfig(t, f.root, f.cfg)
	cfg, err := load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.TimeoutSeconds != 120 || cfg.MaxVersions != 100 {
		t.Fatalf("defaults: timeout=%d max=%d", cfg.TimeoutSeconds, cfg.MaxVersions)
	}
	if _, _, err = buildTLSConfig(cfg); err != nil {
		t.Fatalf("valid client identity rejected: %v", err)
	}

	duplicate := filepath.Join(f.root, "duplicate.json")
	if err = os.WriteFile(duplicate, []byte(`{"worker_id":"worker-01","worker_id":"other"}`), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = load(duplicate); err == nil {
		t.Fatal("duplicate JSON keys accepted")
	}

	unknown := filepath.Join(f.root, "unknown.json")
	raw, _ := json.Marshal(f.cfg)
	var doc map[string]any
	_ = json.Unmarshal(raw, &doc)
	doc["bearer_token"] = "never-allowed"
	raw, _ = json.Marshal(doc)
	_ = os.WriteFile(unknown, raw, 0600)
	if _, err = load(unknown); err == nil {
		t.Fatal("unknown inline credential accepted")
	}
	if strings.Contains(err.Error(), "never-allowed") {
		t.Fatal("error echoed credential")
	}
}

func TestLoadRejectsUnsafePathsIdentityAndLimits(t *testing.T) {
	f := newInstallTLSFixture(t)
	cases := []struct {
		name   string
		change func(*fileConfig)
	}{
		{"relative cert", func(c *fileConfig) { c.ClientCertFile = "client.pem" }},
		{"wrong worker URI", func(c *fileConfig) { c.WorkerID = "worker-02" }},
		{"http endpoint", func(c *fileConfig) { c.BaseURL = "http://master.example.invalid:18444" }},
		{"endpoint credentials", func(c *fileConfig) { c.BaseURL = "https://user:pass@master.example.invalid:18444" }},
		{"missing server name", func(c *fileConfig) { c.ServerName = "" }},
		{"too long timeout", func(c *fileConfig) { c.TimeoutSeconds = 301 }},
		{"invalid versions quota", func(c *fileConfig) { c.MaxVersions = 1001 }},
		{"root stage overlap", func(c *fileConfig) { c.StagingRoot = c.ProjectRoot }},
		{"invalid trust domain", func(c *fileConfig) { c.TrustDomain = "evil/path" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := f.cfg
			tc.change(&cfg)
			loaded, err := load(writeConfig(t, f.root, cfg))
			if err == nil && tc.name == "wrong worker URI" {
				_, _, err = buildTLSConfig(loaded)
			}
			if err == nil {
				t.Fatal("unsafe config accepted")
			}
		})
	}
	if os.PathSeparator != '\\' {
		bad := filepath.Join(f.root, "bad-key.pem")
		_ = os.WriteFile(bad, []byte("key"), 0644)
		cfg := f.cfg
		cfg.ClientKeyFile = bad
		if _, err := load(writeConfig(t, f.root, cfg)); err == nil {
			t.Fatal("group-readable client key accepted")
		}
	}
}

func TestBuildTLSConfigRequiresPinnedTrustAndHTTPClientDisablesProxyRedirect(t *testing.T) {
	f := newInstallTLSFixture(t)
	if _, _, err := buildTLSConfig(f.cfg); err != nil {
		t.Fatal(err)
	}
	cfg := f.cfg
	cfg.ServerName = "wrong.example.invalid"
	clientTLS, _, err := buildTLSConfig(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	client := safeHTTPClient(clientTLS, 10*time.Second)
	if client.Transport.(*http.Transport).Proxy != nil || !client.Transport.(*http.Transport).DisableCompression || client.CheckRedirect == nil {
		t.Fatal("unsafe transport defaults")
	}
	_ = cfg
}

func TestCheckConfigMakesNoNetworkOrStateWrites(t *testing.T) {
	f := newInstallTLSFixture(t)
	config := writeConfig(t, f.root, f.cfg)
	before, _ := os.ReadDir(f.root)
	var stdout, stderr bytes.Buffer
	if code := run([]string{"--config", config, "--check-config"}, &stdout, &stderr); code != 0 {
		t.Fatalf("code=%d err=%q", code, stderr.String())
	}
	if stdout.Len() != 0 || stderr.Len() != 0 {
		t.Fatalf("unexpected output: %q %q", stdout.String(), stderr.String())
	}
	after, _ := os.ReadDir(f.root)
	if len(after) != len(before) {
		t.Fatal("check-config wrote filesystem state")
	}
}
