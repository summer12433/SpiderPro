package main

import (
	"errors"
	"os"
	"path/filepath"

	"crawler-platform/contracts/worker/agent"
	"crawler-platform/contracts/worker/interactive"
	"crawler-platform/contracts/worker/project"
)

func configuredHandler(cfg agent.Config) (agent.TaskHandler, error) {
	if cfg.ExecutionEnabled {
		if filepath.Clean(cfg.JournalFile) == filepath.Clean(cfg.ControlFile) {
			return nil, errors.New("WORKER_STATE_FILES_MUST_DIFFER")
		}
		for _, path := range []string{cfg.JournalFile, cfg.ControlFile} {
			if !filepath.IsAbs(path) || project.CheckRoot(filepath.Dir(path)) != nil {
				return nil, errors.New("WORKER_STATE_DIRECTORY_NOT_PRIVATE")
			}
		}
	}
	h := agent.JSONProcessHandler{
		AllowedExecutables: append([]string(nil), cfg.RuntimeExecutables...),
		ManagedRuntimeDir:  cfg.ManagedRuntimeDir,
	}
	for _, program := range cfg.RuntimeExecutables {
		info, err := os.Stat(program)
		if err != nil || !info.Mode().IsRegular() {
			return nil, errors.New("WORKER_RUNTIME_UNAVAILABLE")
		}
	}
	if cfg.ManagedProjectsEnabled {
		if !filepath.IsAbs(cfg.ProjectVersionsFile) {
			return nil, errors.New("WORKER_PROJECT_MAP_INVALID")
		}
		// The installer publishes a complete atomic snapshot. Reload on each
		// offer so a running Agent can consume a newly installed version without
		// restarting or retaining a stale mutable map in a closure.
		prepare, err := agent.NewMappedProjectPreparer(cfg.ProjectRoot, cfg.RunRoot, cfg.ProjectVersionsFile)
		if err != nil {
			return nil, errors.New("WORKER_PROJECT_CONFIGURATION_INVALID")
		}
		h.Prepare = prepare
	}
	if cfg.InteractiveEnabled {
		client, err := interactive.NewClient(interactive.ClientConfig{PipeName: cfg.InteractivePipe, ExpectedRunnerSID: cfg.InteractiveRunnerSID})
		if err != nil {
			return nil, errors.New("WORKER_INTERACTIVE_CONFIGURATION_INVALID")
		}
		h.Interactive = client
	}
	return h, nil
}
