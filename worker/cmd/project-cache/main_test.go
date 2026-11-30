package main

import (
	"bytes"
	"testing"
)

func TestProjectCLIRequiresExplicitActionAndNoImplicitDownload(t *testing.T) {
	for _, args := range [][]string{nil, {"--publish", "--verify"}, {"--verify", "--archive", "https://example.invalid/source.zip"}} {
		var out, errout bytes.Buffer
		if run(args, &out, &errout) == 0 || out.Len() != 0 {
			t.Fatal("implicit or conflicting project-cache action accepted")
		}
	}
}
