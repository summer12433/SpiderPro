package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"crawler-platform/contracts/worker/project"
)

func TestManagementMetadataIsPathFreeAndCanonical(t *testing.T) {
	m := project.Manifest{Root: "/private/no-echo", Digest: strings.Repeat("a", 64),
		Files: []project.File{{Path: "main.py", Size: 3, Digest: strings.Repeat("b", 64)}}}
	var out bytes.Buffer
	if err := writeManifestMetadata(&out, m); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out.String(), m.Root) || strings.Contains(out.String(), "content_dir") {
		t.Fatal("private root leaked into metadata")
	}
	var got metadataOutput
	if err := json.Unmarshal(out.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(m.Files)
	want := sha256.Sum256(raw)
	if got.ManifestSHA256 != hex.EncodeToString(want[:]) || got.FileCount != 1 || got.TotalBytes != 3 || got.Files[0].Path != "main.py" {
		t.Fatalf("metadata mismatch: %+v", got)
	}
	m.Root = "/other/private/path"
	var second bytes.Buffer
	if writeManifestMetadata(&second, m) != nil || !bytes.Equal(out.Bytes(), second.Bytes()) {
		t.Fatal("root relocation changed content-only manifest identity")
	}
}

func TestManagementLimitsAndOperationTimeoutAreBounded(t *testing.T) {
	l := managementLimits()
	if l.MaxArchiveBytes != 32<<20 || l.MaxTotalBytes != 128<<20 || l.MaxFileBytes != 16<<20 ||
		l.MaxEntryCount != 512 || l.MaxCompressionRatio != 100 || operationTimeout != 120*time.Second {
		t.Fatalf("management limits changed: %+v timeout=%s", l, operationTimeout)
	}
}

func TestCheckRootCannotCombineWithPublishOrMetadata(t *testing.T) {
	for _, args := range [][]string{
		{"--check-root", "--publish", "--root", "/private"},
		{"--check-root", "--root", "/private", "--metadata-json"},
		{"--check-root", "--root", "/private", "--sha256", strings.Repeat("a", 64)},
		{"--check-root", "--root", "/private", "--management-limits"},
	} {
		var out, stderr bytes.Buffer
		if run(args, &out, &stderr) != 2 || out.Len() != 0 {
			t.Fatalf("invalid action mix accepted: %v", args)
		}
	}
}
