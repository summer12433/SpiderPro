// project-cache publishes explicitly provided local ZIPs. It never downloads,
// starts tasks, connects to Master/PG/Redis, or installs anything.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"crawler-platform/contracts/worker/project"
)

const operationTimeout = 120 * time.Second

func managementLimits() project.Limits {
	return project.Limits{
		MaxArchiveBytes:     32 << 20,
		MaxTotalBytes:       128 << 20,
		MaxFileBytes:        16 << 20,
		MaxEntryCount:       512,
		MaxPathLen:          4096,
		MaxCompressionRatio: 100,
	}
}

type metadataFile struct {
	Path   string `json:"path"`
	Size   int64  `json:"size"`
	Digest string `json:"sha256"`
}

type metadataOutput struct {
	Digest         string         `json:"digest"`
	FileCount      int            `json:"file_count"`
	TotalBytes     int64          `json:"total_bytes"`
	ManifestSHA256 string         `json:"manifest_sha256"`
	Files          []metadataFile `json:"files"`
}

func writeManifestMetadata(out io.Writer, m project.Manifest) error {
	if len(m.Files) > 2000 {
		return fmt.Errorf("PROJECT_CACHE_METADATA_ENTRY_LIMIT")
	}
	manifestJSON, err := json.Marshal(m.Files)
	if err != nil {
		return fmt.Errorf("PROJECT_CACHE_METADATA_INVALID")
	}
	sum := sha256.Sum256(manifestJSON)
	metadata := metadataOutput{
		Digest: m.Digest, FileCount: len(m.Files), TotalBytes: m.TotalSize(),
		ManifestSHA256: hex.EncodeToString(sum[:]), Files: make([]metadataFile, 0, len(m.Files)),
	}
	for _, file := range m.Files {
		metadata.Files = append(metadata.Files, metadataFile{Path: file.Path, Size: file.Size, Digest: file.Digest})
	}
	return json.NewEncoder(out).Encode(metadata)
}

func run(args []string, out, stderr io.Writer) int {
	flags := flag.NewFlagSet("project-cache", flag.ContinueOnError)
	flags.SetOutput(stderr)
	root := flags.String("root", "", "existing absolute private project cache")
	archive := flags.String("archive", "", "explicit absolute local ZIP path")
	digest := flags.String("sha256", "", "expected archive SHA-256")
	verify := flags.Bool("verify", false, "verify existing version only")
	publish := flags.Bool("publish", false, "publish the explicit local ZIP")
	checkRoot := flags.Bool("check-root", false, "verify an existing private project root only")
	metadataJSON := flags.Bool("metadata-json", false, "emit path-free manifest metadata JSON")
	management := flags.Bool("management-limits", false, "use the tighter management upload budgets")
	if flags.Parse(args) != nil || flags.NArg() != 0 ||
		boolCount(*verify, *publish, *checkRoot) != 1 {
		fmt.Fprintln(stderr, "PROJECT_CACHE_EXPLICIT_ACTION_REQUIRED")
		return 2
	}
	if *checkRoot {
		if *root == "" || *archive != "" || *digest != "" || *metadataJSON || *management {
			fmt.Fprintln(stderr, "PROJECT_CACHE_ARGUMENT_INVALID")
			return 2
		}
		if err := project.CheckRoot(*root); err != nil {
			fmt.Fprintln(stderr, project.CodeOf(err))
			return 1
		}
		if err := json.NewEncoder(out).Encode(map[string]bool{"root_verified": true}); err != nil {
			return 1
		}
		return 0
	}
	if *root == "" {
		fmt.Fprintln(stderr, "PROJECT_CACHE_ARGUMENT_INVALID")
		return 2
	}
	var m project.Manifest
	var err error
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	limits := project.DefaultLimits()
	if *management {
		limits = managementLimits()
	}
	if *verify {
		if *archive != "" || *digest == "" {
			fmt.Fprintln(stderr, "PROJECT_CACHE_ARGUMENT_INVALID")
			return 2
		}
		m, err = project.ResolveWithLimits(ctx, *root, *digest, limits)
	} else {
		if *archive == "" || *digest == "" {
			fmt.Fprintln(stderr, "PROJECT_CACHE_ARGUMENT_INVALID")
			return 2
		}
		m, err = project.PublishWithLimits(ctx, *root, *archive, *digest, limits)
	}
	if err != nil {
		fmt.Fprintln(stderr, project.CodeOf(err))
		return 1
	}
	if *metadataJSON {
		if err := writeManifestMetadata(out, m); err != nil {
			fmt.Fprintln(stderr, "PROJECT_CACHE_METADATA_INVALID")
			return 1
		}
		return 0
	}
	if json.NewEncoder(out).Encode(map[string]any{"digest": m.Digest, "files": len(m.Files), "content_dir": m.ContentDir()}) != nil {
		return 1
	}
	return 0
}

func boolCount(values ...bool) int {
	count := 0
	for _, value := range values {
		if value {
			count++
		}
	}
	return count
}

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }
