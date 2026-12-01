// interactive-runner must be explicitly started by an already logged-on
// allowed user. It never logs on, changes sessions, installs services or opens
// a network listener.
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
	"syscall"

	"crawler-platform/contracts/worker/interactive"
)

type fileConfig struct {
	PipeName          string   `json:"pipe_name"`
	RunnerID          string   `json:"runner_id"`
	AllowedSessionIDs []uint32 `json:"allowed_session_ids"`
	AllowedUserSIDs   []string `json:"allowed_user_sids"`
	AllowedCallerSIDs []string `json:"allowed_caller_sids"`
	AllowDisconnected bool     `json:"allow_disconnected"`
	MaxConcurrentRuns int      `json:"max_concurrent_runs"`
}

func load(path string) (interactive.RunnerConfig, error) {
	if !filepath.IsAbs(path) {
		return interactive.RunnerConfig{}, errors.New("RUNNER_CONFIG_ABSOLUTE_REQUIRED")
	}
	f, err := os.Open(path)
	if err != nil {
		return interactive.RunnerConfig{}, errors.New("RUNNER_CONFIG_READ_FAILED")
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, (1<<20)+1))
	if err != nil || len(data) > 1<<20 {
		return interactive.RunnerConfig{}, errors.New("RUNNER_CONFIG_INVALID")
	}
	var cfg fileConfig
	// Public strict body decoder rejects duplicate/unknown nested fields.
	if interactive.DecodeBody(json.RawMessage(data), &cfg) != nil {
		return interactive.RunnerConfig{}, errors.New("RUNNER_CONFIG_INVALID")
	}
	return interactive.RunnerConfig{PipeName: cfg.PipeName, RunnerID: cfg.RunnerID, AllowedCallerSIDs: cfg.AllowedCallerSIDs, MaxConcurrentRuns: cfg.MaxConcurrentRuns, Policy: interactive.SessionPolicy{AllowedSessionIDs: cfg.AllowedSessionIDs, AllowedUserSIDs: cfg.AllowedUserSIDs, AllowDisconnected: cfg.AllowDisconnected}}, nil
}
func run(args []string, stderr io.Writer) int {
	fs := flag.NewFlagSet("interactive-runner", flag.ContinueOnError)
	fs.SetOutput(&bytes.Buffer{})
	path := fs.String("config", "", "absolute JSON Runner configuration")
	check := fs.Bool("check-config", false, "read-only session/config checks, no pipe/listener")
	if fs.Parse(args) != nil || fs.NArg() != 0 {
		fmt.Fprintln(stderr, "RUNNER_ARGUMENT_INVALID")
		return 2
	}
	cfg, err := load(*path)
	if err != nil {
		fmt.Fprintln(stderr, err.Error())
		return 2
	}
	runner, err := interactive.New(cfg)
	if err != nil {
		fmt.Fprintln(stderr, interactive.ErrorStableName(err))
		return 2
	}
	if *check {
		return 0
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err = runner.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(stderr, interactive.ErrorStableName(err))
		return 1
	}
	return 0
}
func main() { os.Exit(run(os.Args[1:], os.Stderr)) }
