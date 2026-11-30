package edge

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func validConfig() Config {
	return Config{
		ListenAddress: "127.0.0.1:8443", WorkerServerName: "worker.example.invalid",
		GRPCUpstream: "127.0.0.1:18443", ArtifactUpstream: "127.0.0.1:18444",
		HelloTimeout: time.Second, DialTimeout: time.Second, MaxConnections: 1,
	}
}

func TestConfigAcceptsCanonicalLoopbackAndStandardPort(t *testing.T) {
	cfg := validConfig()
	cfg.ListenAddress = "127.0.0.1:443"
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestConfigRejectsEndpointsLimitsAndServerNames(t *testing.T) {
	for name, change := range map[string]func(*Config){
		"wildcard":      func(c *Config) { c.ListenAddress = "0.0.0.0:8443" },
		"multicast":     func(c *Config) { c.ListenAddress = "224.0.0.1:8443" },
		"alias":         func(c *Config) { c.ListenAddress = "127.1:8443" },
		"hostname":      func(c *Config) { c.ListenAddress = "localhost:8443" },
		"reserved":      func(c *Config) { c.ListenAddress = "127.0.0.1:8000" },
		"low-port":      func(c *Config) { c.ListenAddress = "127.0.0.1:1023" },
		"public-grpc":   func(c *Config) { c.GRPCUpstream = "10.0.0.1:18443" },
		"same-upstream": func(c *Config) { c.ArtifactUpstream = c.GRPCUpstream },
		"listen-loop":   func(c *Config) { c.GRPCUpstream = c.ListenAddress },
		"uppercase":     func(c *Config) { c.WorkerServerName = "Worker.example.invalid" },
		"trailing-dot":  func(c *Config) { c.WorkerServerName += "." },
		"ip-name":       func(c *Config) { c.WorkerServerName = "127.0.0.1" },
		"url-name":      func(c *Config) { c.WorkerServerName = "https://worker.example.invalid" },
		"short-hello":   func(c *Config) { c.HelloTimeout = time.Second - time.Nanosecond },
		"long-dial":     func(c *Config) { c.DialTimeout = 11 * time.Second },
		"zero-conn":     func(c *Config) { c.MaxConnections = 0 },
		"too-many":      func(c *Config) { c.MaxConnections = 257 },
		"partial-name":  func(c *Config) { c.ManagementServerName = "admin.example.invalid" },
		"same-name":     func(c *Config) { c.ManagementServerName, c.ManagementUpstream = c.WorkerServerName, "127.0.0.1:18445" },
		"same-backend": func(c *Config) {
			c.ManagementServerName, c.ManagementUpstream = "admin.example.invalid", c.ArtifactUpstream
		},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := validConfig()
			change(&cfg)
			if err := cfg.Validate(); err == nil {
				t.Fatal("invalid configuration accepted")
			}
		})
	}
}

func TestLoadRejectsUnsafeJSONAndNonCanonicalFiles(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "edge.json")
	valid := `{"listen_address":"127.0.0.1:8443","worker_server_name":"localhost","grpc_upstream":"127.0.0.1:18443","artifact_upstream":"127.0.0.1:18444","hello_timeout_seconds":1,"dial_timeout_seconds":10,"max_connections":256}`
	if err := os.WriteFile(path, []byte(valid), 0600); err != nil {
		t.Fatal(err)
	}
	if cfg, err := Load(path); err != nil || cfg.WorkerServerName != "localhost" || cfg.MaxConnections != 256 {
		t.Fatalf("cfg=%+v err=%v", cfg, err)
	}
	management := strings.TrimSuffix(valid, "}") + `,"management_server_name":"admin.example.invalid","management_upstream":"127.0.0.1:18445"}`
	if err := os.WriteFile(path, []byte(management), 0600); err != nil {
		t.Fatal(err)
	}
	if cfg, err := Load(path); err != nil || cfg.ManagementServerName != "admin.example.invalid" || cfg.ManagementUpstream != "127.0.0.1:18445" {
		t.Fatalf("management cfg=%+v err=%v", cfg, err)
	}
	for name, raw := range map[string]string{
		"duplicate":        strings.Replace(valid, `"max_connections":256`, `"max_connections":256,"max_connections":1`, 1),
		"unknown":          strings.TrimSuffix(valid, "}") + `,"secret":"must-not-load"}`,
		"trailing":         valid + " {}",
		"overflow":         strings.Replace(valid, `"hello_timeout_seconds":1`, `"hello_timeout_seconds":9223372036854775807`, 1),
		"null":             strings.TrimSuffix(valid, "}") + `,"management_server_name":null,"management_upstream":"127.0.0.1:18445"}`,
		"partial":          strings.TrimSuffix(valid, "}") + `,"management_server_name":"admin.example.invalid","management_upstream":""}`,
		"missing-upstream": strings.TrimSuffix(valid, "}") + `,"management_server_name":"admin.example.invalid"}`,
		"missing-name":     strings.TrimSuffix(valid, "}") + `,"management_upstream":"127.0.0.1:18445"}`,
		"both-null":        strings.TrimSuffix(valid, "}") + `,"management_server_name":null,"management_upstream":null}`,
		"both-empty":       strings.TrimSuffix(valid, "}") + `,"management_server_name":"","management_upstream":""}`,
	} {
		t.Run(name, func(t *testing.T) {
			bad := filepath.Join(t.TempDir(), "edge.json")
			if os.WriteFile(bad, []byte(raw), 0600) != nil {
				t.Fatal("write")
			}
			want := "EDGE_CONFIG_INVALID"
			if name == "overflow" || name == "partial" {
				want = "EDGE_LIMITS_INVALID"
			}
			if name == "partial" || name == "null" || name == "missing-name" || name == "missing-upstream" || name == "both-null" || name == "both-empty" {
				want = "EDGE_MANAGEMENT_CONFIG_PARTIAL"
			}
			if _, err := Load(bad); err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("err=%v", err)
			}
		})
	}
	if _, err := Load("relative-edge.json"); err == nil {
		t.Fatal("relative path accepted")
	}
}
