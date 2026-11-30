package agent

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	v2 "crawler-platform/contracts/gen/agent/v2"
)

// The execution adapter accepts a deliberately narrow task.v2 subset: explicit
// absolute argv/cwd (or verified managed workspaces), no shell or unresolved
// profiles. Headed tasks require a configured Windows Interactive Runner.
type taskDocument struct {
	Schema     string `json:"schema"`
	RunID      string `json:"run_id"`
	AttemptID  string `json:"attempt_id"`
	DispatchID string `json:"dispatch_id"`
	MessageID  string `json:"message_id"`
	WorkerID   string `json:"worker_id"`
	LeaseToken string `json:"lease_token"`
	Generation uint64 `json:"fencing_generation"`
	CreatedAt  string `json:"created_at"`
	Project    string `json:"project_version_id"`
	Entrypoint struct {
		Mode    string   `json:"mode"`
		Argv    []string `json:"argv"`
		Workdir string   `json:"workdir"`
	} `json:"entrypoint"`
	Env            map[string]string `json:"env"`
	TimeoutSec     int               `json:"timeout_sec"`
	MaxRetries     *int              `json:"max_retries"`
	RuntimeProfile string            `json:"runtime_profile"`
	BrowserProfile string            `json:"browser_profile"`
	Browser        json.RawMessage   `json:"browser"`
	Metrics        json.RawMessage   `json:"metrics"`
	headed         bool
	WorkerSelector struct {
		WorkerID    string   `json:"worker_id"`
		OS          string   `json:"os"`
		Arch        string   `json:"arch"`
		Interactive bool     `json:"interactive"`
		Browser     string   `json:"browser"`
		Labels      []string `json:"labels"`
	} `json:"worker_selector"`
}

func parseTask(m *v2.MasterTaskMessage) (taskDocument, error) {
	return parseTaskWithCapabilities(m, false, false)
}
func parseTaskWithCapabilities(m *v2.MasterTaskMessage, interactive, managed bool) (taskDocument, error) {
	var task taskDocument
	bad := func() (taskDocument, error) { return taskDocument{}, errors.New("WORKER_AGENT_TASK_INVALID") }
	if m == nil || m.Envelope == nil || m.GetTaskOffer() == nil {
		return bad()
	}
	raw := m.GetTaskOffer().TaskJson
	if len(raw) > maxTaskJSONBytes || !jsonUnique(raw) {
		return bad()
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(&task) != nil || d.Decode(new(any)) != io.EOF {
		return bad()
	}
	e := m.Envelope
	if task.Schema != "crawler.task.v2" || task.RunID != e.RunId || task.AttemptID != e.AttemptId || task.DispatchID != e.DispatchId || task.MessageID != e.DispatchId || task.WorkerID != e.WorkerId || task.LeaseToken != e.LeaseToken || task.Generation != e.GetFencingGeneration() || task.Project == "" || task.TimeoutSec < 1 || task.TimeoutSec > 86400 {
		return bad()
	}
	if _, err := time.Parse(time.RFC3339Nano, task.CreatedAt); err != nil {
		return bad()
	}
	if task.MaxRetries != nil && (*task.MaxRetries < 0 || *task.MaxRetries > 20) {
		return bad()
	}
	validCwd := filepath.IsAbs(task.Entrypoint.Workdir)
	if managed && task.Entrypoint.Workdir != "" && !filepath.IsAbs(task.Entrypoint.Workdir) && filepath.VolumeName(task.Entrypoint.Workdir) == "" {
		clean := filepath.Clean(task.Entrypoint.Workdir)
		validCwd = clean != ".." && !strings.HasPrefix(clean, ".."+string(filepath.Separator))
	}
	if task.Entrypoint.Mode != "argv" || len(task.Entrypoint.Argv) == 0 || len(task.Entrypoint.Argv) > 256 || !filepath.IsAbs(task.Entrypoint.Argv[0]) || !validCwd {
		return bad()
	}
	for _, arg := range task.Entrypoint.Argv {
		if strings.ContainsRune(arg, 0) || len(arg) > 32768 {
			return bad()
		}
	}
	if len(task.Env) > 256 {
		return bad()
	}
	for k, v := range task.Env {
		if k == "" || strings.ContainsAny(k, "=\x00") || strings.ContainsRune(v, 0) || len(k)+len(v) > 32768 {
			return bad()
		}
	}
	s := task.WorkerSelector
	if (s.WorkerID != "" && s.WorkerID != e.WorkerId) || (s.OS != "" && s.OS != runtime.GOOS) || (s.Arch != "" && s.Arch != runtime.GOARCH) || (s.Interactive && !interactive) || s.Browser != "" || len(s.Labels) > 0 {
		return bad()
	}
	// Never silently execute a headed/browser/profile task in the Service
	// session. Profile artifact/session resolution has not been implemented.
	if len(task.Browser) > 0 && interactive {
		var browser struct {
			Required          bool   `json:"required"`
			Mode              string `json:"mode"`
			Session           string `json:"session"`
			ScreenshotOnError bool   `json:"screenshot_on_error"`
		}
		decoder := json.NewDecoder(bytes.NewReader(task.Browser))
		decoder.DisallowUnknownFields()
		if decoder.Decode(&browser) != nil || !browser.Required || browser.Mode != "headful" || browser.Session != "interactive" || runtime.GOOS != "windows" {
			return taskDocument{}, errors.New("WORKER_AGENT_CAPABILITY_UNSUPPORTED")
		}
		task.headed = true
	} else if len(task.Browser) == 0 && s.Interactive && interactive && runtime.GOOS == "windows" {
		// An explicit interactive selector is also a Runner request without a
		// browser/profile block. This does not resolve any profile or permit a
		// fallback to the service session when the Runner has no user session.
		task.headed = true
	}
	if task.RuntimeProfile != "" || task.BrowserProfile != "" || (len(task.Browser) > 0 && !task.headed) || len(task.Metrics) > 0 || (s.Interactive && !task.headed) {
		return taskDocument{}, errors.New("WORKER_AGENT_CAPABILITY_UNSUPPORTED")
	}
	return task, nil
}

func jsonUnique(raw []byte) bool {
	d := json.NewDecoder(bytes.NewReader(raw))
	var value func(int) bool
	value = func(depth int) bool {
		if depth > 32 {
			return false
		}
		t, err := d.Token()
		if err != nil {
			return false
		}
		delim, ok := t.(json.Delim)
		if !ok {
			return true
		}
		switch delim {
		case '{':
			seen := map[string]bool{}
			for d.More() {
				k, e := d.Token()
				if e != nil {
					return false
				}
				s, ok := k.(string)
				if !ok || seen[s] {
					return false
				}
				seen[s] = true
				if !value(depth + 1) {
					return false
				}
			}
			end, e := d.Token()
			return e == nil && end == json.Delim('}')
		case '[':
			for d.More() {
				if !value(depth + 1) {
					return false
				}
			}
			end, e := d.Token()
			return e == nil && end == json.Delim(']')
		default:
			return false
		}
	}
	if !value(0) {
		return false
	}
	_, err := d.Token()
	return err == io.EOF
}
