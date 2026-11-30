package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestRunnerCLIRejectsUnknownDuplicateAndRelative(t *testing.T) {
	root, _ := filepath.Abs("../../../.cache/s3-runner-cli-tests")
	if os.MkdirAll(root, 0700) != nil {
		t.Fatal("owned root")
	}
	dir, err := os.MkdirTemp(root, "owned-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	for _, raw := range []string{`{"pipe_name":"one","pipe_name":"two"}`, `{"session_password":"must-not-be-supported"}`, `{} {}`} {
		path := filepath.Join(dir, "runner.json")
		if os.WriteFile(path, []byte(raw), 0600) != nil {
			t.Fatal("write")
		}
		if _, err := load(path); err == nil {
			t.Fatal("ambiguous/private Runner config accepted")
		}
	}
	if _, err := load("relative.json"); err == nil {
		t.Fatal("relative config accepted")
	}
	var stderr bytes.Buffer
	if run([]string{"--unknown-secret=must-not-leak"}, &stderr) == 0 || bytes.Contains(stderr.Bytes(), []byte("must-not-leak")) {
		t.Fatal("Runner CLI reflected unknown input")
	}
}
