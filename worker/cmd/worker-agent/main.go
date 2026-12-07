// worker-agent is the native Worker process. It only initiates an mTLS
// connection to the configured Gateway; it does not listen, connect to PG or
// Redis, or store credentials in logs.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"crawler-platform/contracts/worker/agent"
	"crawler-platform/contracts/worker/control"
	"crawler-platform/contracts/worker/service"
)

type fileConfig struct {
	ProjectSync            *projectSyncFileConfig `json:"project_sync"`
	ControlsEnabled        bool                   `json:"controls_enabled"`
	ControlFile            string                 `json:"control_file"`
	ServiceName            string                 `json:"service_name"`
	ServiceStopSeconds     int                    `json:"service_stop_seconds"`
	ManagedProjectsEnabled bool                   `json:"managed_projects_enabled"`
	ProjectRoot            string                 `json:"project_root"`
	ProjectVersionsFile    string                 `json:"project_versions_file"`
	RunRoot                string                 `json:"run_root"`
	RuntimeExecutables     []string               `json:"runtime_executables"`
	ManagedRuntimeDir      string                 `json:"managed_runtime_dir"`
	InteractivePipe        string                 `json:"interactive_pipe"`
	InteractiveRunnerSID   string                 `json:"interactive_runner_sid"`
	JournalFile            string                 `json:"journal_file"`
	ExecutionEnabled       bool                   `json:"execution_enabled"`
	StreamingEnabled       bool                   `json:"streaming_enabled"`
	WorkerID               string                 `json:"worker_id"`
	GatewayAddress         string                 `json:"gateway_address"`
	ServerName             string                 `json:"server_name"`
	CACertFile             string                 `json:"ca_cert_file"`
	ClientCertFile         string                 `json:"client_cert_file"`
	ClientKeyFile          string                 `json:"client_key_file"`
	HeartbeatSeconds       int                    `json:"heartbeat_seconds"`
	BackoffInitialMs       int                    `json:"backoff_initial_ms"`
	BackoffMaxMs           int                    `json:"backoff_max_ms"`
	DialSeconds            int                    `json:"dial_seconds"`
	AcceptedSeconds        int                    `json:"accepted_seconds"`
	MaxConcurrentTasks     int                    `json:"max_concurrent_tasks"`
	MaxReconnects          int                    `json:"max_reconnects"`
}

type projectSyncFileConfig struct {
	BaseURL        string `json:"base_url"`
	ServerName     string `json:"server_name"`
	StagingRoot    string `json:"staging_root"`
	PollSeconds    int    `json:"poll_seconds"`
	TimeoutSeconds int    `json:"timeout_seconds"`
	MaxVersions    int    `json:"max_versions"`
}

func load(path string) (agent.Config, error) {
	if path == "" || !filepath.IsAbs(path) {
		return agent.Config{}, errors.New("WORKER_AGENT_CONFIG_REQUIRED")
	}
	f, err := os.Open(path)
	if err != nil {
		return agent.Config{}, errors.New("WORKER_AGENT_CONFIG_READ_FAILED")
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, (1<<20)+1))
	if err != nil || len(raw) > 1<<20 {
		return agent.Config{}, errors.New("WORKER_AGENT_CONFIG_TOO_LARGE")
	}
	var file fileConfig
	if !uniqueJSON(raw) {
		return agent.Config{}, errors.New("WORKER_AGENT_CONFIG_INVALID")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&file); err != nil {
		return agent.Config{}, errors.New("WORKER_AGENT_CONFIG_INVALID")
	}
	if decoder.Decode(new(any)) != io.EOF {
		return agent.Config{}, errors.New("WORKER_AGENT_CONFIG_INVALID")
	}
	if file.HeartbeatSeconds < 0 || file.BackoffInitialMs < 0 || file.BackoffMaxMs < 0 || file.DialSeconds < 0 || file.AcceptedSeconds < 0 || file.MaxConcurrentTasks < 0 || file.MaxReconnects < 0 {
		return agent.Config{}, errors.New("WORKER_AGENT_CONFIG_INVALID")
	}
	cfg := agent.Config{
		ControlsEnabled: file.ControlsEnabled, ControlFile: file.ControlFile,
		ServiceName: file.ServiceName, ServiceStopTimeout: seconds(file.ServiceStopSeconds),
		ManagedProjectsEnabled: file.ManagedProjectsEnabled, ProjectRoot: file.ProjectRoot, ProjectVersionsFile: file.ProjectVersionsFile, RunRoot: file.RunRoot,
		RuntimeExecutables: append([]string(nil), file.RuntimeExecutables...),
		ManagedRuntimeDir:  file.ManagedRuntimeDir,
		InteractiveEnabled: file.InteractivePipe != "", InteractivePipe: file.InteractivePipe, InteractiveRunnerSID: file.InteractiveRunnerSID,
		JournalFile:      file.JournalFile,
		ExecutionEnabled: file.ExecutionEnabled,
		StreamingEnabled: file.StreamingEnabled,
		WorkerID:         file.WorkerID, GatewayAddress: file.GatewayAddress, ServerName: file.ServerName,
		CATLSCertFile: file.CACertFile, ClientCertFile: file.ClientCertFile, ClientKeyFile: file.ClientKeyFile,
		HeartbeatInterval: seconds(file.HeartbeatSeconds), ReconnectBackoffInitial: milliseconds(file.BackoffInitialMs),
		ReconnectBackoffMax: milliseconds(file.BackoffMaxMs), DialTimeout: seconds(file.DialSeconds),
		AcceptedTimeout: seconds(file.AcceptedSeconds), MaxConcurrentTasks: file.MaxConcurrentTasks, MaxReconnects: file.MaxReconnects,
	}
	for _, item := range []string{cfg.CATLSCertFile, cfg.ClientCertFile, cfg.ClientKeyFile} {
		if !filepath.IsAbs(item) {
			return agent.Config{}, errors.New("WORKER_AGENT_TLS_PATH_NOT_ABSOLUTE")
		}
	}
	if file.ProjectSync != nil {
		s := file.ProjectSync
		// Explicit feature: omitted is disabled. Invalid/zero limits do not
		// silently become default-enabled network behavior.
		if !cfg.ExecutionEnabled || !cfg.ManagedProjectsEnabled || s.PollSeconds < 1 || s.PollSeconds > 300 ||
			s.TimeoutSeconds < 1 || s.TimeoutSeconds > 300 || s.MaxVersions < 1 || s.MaxVersions > 1000 {
			return agent.Config{}, errors.New("WORKER_PROJECT_SYNC_CONFIG_INVALID")
		}
		cfg.ProjectSync = &agent.ProjectSyncConfig{BaseURL: s.BaseURL, ServerName: s.ServerName, StagingRoot: s.StagingRoot,
			PollInterval: seconds(s.PollSeconds), Timeout: seconds(s.TimeoutSeconds), MaxVersions: s.MaxVersions}
	}
	if cfg.ExecutionEnabled && !filepath.IsAbs(cfg.JournalFile) {
		return agent.Config{}, errors.New("WORKER_JOURNAL_REQUIRED")
	}
	if cfg.JournalFile != "" && !filepath.IsAbs(cfg.JournalFile) {
		return agent.Config{}, errors.New("WORKER_JOURNAL_PATH_INVALID")
	}
	if cfg.ServiceName == "" {
		cfg.ServiceName = "crawler-worker"
	}
	if file.ServiceStopSeconds < 0 || file.ServiceStopSeconds > 300 {
		return agent.Config{}, errors.New("WORKER_AGENT_SERVICE_TIMEOUT_INVALID")
	}
	if cfg.ExecutionEnabled && (!cfg.ControlsEnabled || !filepath.IsAbs(cfg.ControlFile)) {
		return agent.Config{}, errors.New("WORKER_CONTROL_STORE_REQUIRED")
	}
	if cfg.ExecutionEnabled && (!cfg.ManagedProjectsEnabled || !filepath.IsAbs(cfg.ProjectRoot) || !filepath.IsAbs(cfg.ProjectVersionsFile) || !filepath.IsAbs(cfg.RunRoot) || len(cfg.RuntimeExecutables) == 0) {
		return agent.Config{}, errors.New("WORKER_MANAGED_PROJECT_CONFIG_REQUIRED")
	}
	for _, path := range cfg.RuntimeExecutables {
		if !filepath.IsAbs(path) {
			return agent.Config{}, errors.New("WORKER_RUNTIME_PATH_INVALID")
		}
	}
	if cfg.ManagedRuntimeDir != "" && !filepath.IsAbs(cfg.ManagedRuntimeDir) {
		return agent.Config{}, errors.New("WORKER_RUNTIME_PATH_INVALID")
	}
	if cfg.InteractiveEnabled && (!strings.HasPrefix(cfg.InteractivePipe, `\\.\pipe\crawler-`) || strings.ContainsAny(cfg.InteractivePipe, "\r\n\x00") || !strings.HasPrefix(cfg.InteractiveRunnerSID, "S-1-")) {
		return agent.Config{}, errors.New("WORKER_INTERACTIVE_CONFIGURATION_INVALID")
	}
	if err := (service.Options{Name: cfg.ServiceName, StopTimeout: cfg.ServiceStopTimeout}).Validate(); err != nil {
		return agent.Config{}, errors.New("WORKER_SERVICE_CONFIG_INVALID")
	}
	return cfg, nil
}

func uniqueJSON(raw []byte) bool {
	d := json.NewDecoder(bytes.NewReader(raw))
	token, err := d.Token()
	if err != nil || token != json.Delim('{') {
		return false
	}
	keys := map[string]bool{}
	for d.More() {
		k, err := d.Token()
		if err != nil {
			return false
		}
		key, ok := k.(string)
		if !ok || keys[key] {
			return false
		}
		keys[key] = true
		var value json.RawMessage
		if d.Decode(&value) != nil {
			return false
		}
	}
	end, err := d.Token()
	if err != nil || end != json.Delim('}') {
		return false
	}
	return d.Decode(new(any)) == io.EOF
}

func seconds(value int) time.Duration {
	if value <= 0 {
		return 0
	}
	return time.Duration(value) * time.Second
}

func milliseconds(value int) time.Duration {
	if value <= 0 {
		return 0
	}
	return time.Duration(value) * time.Millisecond
}

func stableWorkerError(err error, fallback string) string {
	if err == nil {
		return fallback
	}
	value := err.Error()
	if len(value) < len("WORKER_X") || len(value) > 100 || !strings.HasPrefix(value, "WORKER_") {
		return fallback
	}
	for _, r := range value {
		if (r < 'A' || r > 'Z') && (r < '0' || r > '9') && r != '_' {
			return fallback
		}
	}
	return value
}

func main() { os.Exit(run(os.Args[1:], os.Stderr)) }
func run(args []string, stderr io.Writer) int {
	flags := flag.NewFlagSet("worker-agent", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	configPath := flags.String("config", "", "absolute JSON worker agent configuration")
	check := flags.Bool("check-config", false, "validate configuration/TLS only; no network")
	if err := flags.Parse(args); err != nil || flags.NArg() != 0 {
		fmt.Fprintln(stderr, "WORKER_AGENT_ARGUMENT_INVALID")
		return 2
	}
	cfg, err := load(*configPath)
	if err != nil {
		fmt.Fprintln(stderr, err.Error())
		return 2
	}
	transport, err := agent.NewGRPCTransport(cfg)
	if err != nil {
		fmt.Fprintln(stderr, err.Error())
		return 2
	}
	if _, err = transport.ClientTLSConfig(); err != nil {
		fmt.Fprintln(stderr, "WORKER_AGENT_TLS_INVALID")
		return 2
	}
	if cfg.ProjectSync != nil {
		_, err = agent.NewProjectSynchronizer(cfg)
		if err != nil {
			fmt.Fprintln(stderr, stableWorkerError(err, "WORKER_PROJECT_SYNC_CONFIG_INVALID"))
			return 2
		}
	}
	if *check {
		if cfg.ExecutionEnabled {
			if _, err := configuredHandler(cfg); err != nil {
				fmt.Fprintln(stderr, err.Error())
				return 2
			}
		}
		return 0
	}
	if !cfg.ExecutionEnabled {
		fmt.Fprintln(stderr, "WORKER_AGENT_EXECUTION_DISABLED")
		return 2
	}
	if !filepath.IsAbs(cfg.JournalFile) {
		fmt.Fprintln(stderr, "WORKER_JOURNAL_REQUIRED")
		return 2
	}
	handler, err := configuredHandler(cfg)
	if err != nil {
		fmt.Fprintln(stderr, err.Error())
		return 2
	}
	journal, err := agent.OpenJournal(cfg.JournalFile, cfg.WorkerID)
	if err != nil {
		fmt.Fprintln(stderr, err.Error())
		return 2
	}
	defer journal.Close()
	journal.SetStreaming(cfg.StreamingEnabled)
	if pruned, pruneErr := journal.PruneStaleExecuting(context.Background(), 36*time.Hour); pruneErr == nil && pruned > 0 {
		fmt.Fprintf(stderr, "WORKER_JOURNAL_STALE_PRUNED count=%d\n", pruned)
	}
	controlStore, err := control.OpenFileStore(cfg.ControlFile)
	if err != nil {
		fmt.Fprintln(stderr, err.Error())
		return 2
	}
	defer controlStore.Close()
	runner, err := agent.NewControlled(cfg, transport, handler, journal, controlStore)
	if err != nil {
		fmt.Fprintln(stderr, err.Error())
		return 2
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := service.Run(ctx, service.Options{Name: cfg.ServiceName, StopTimeout: cfg.ServiceStopTimeout}, func(c context.Context) error {
		err := runner.Run(c)
		if err != nil && c.Err() == nil {
			fmt.Fprintln(os.Stderr, "WORKER_AGENT_SESSION_ERROR", err.Error())
		}
		return err
	}); err != nil {
		fmt.Fprintln(stderr, err.Error())
		return service.ExitCode(err)
	}
	return 0
}
