// Package validator provides the explicit Task v2 + Runtime/Profile admission
// boundary for the PG Gateway. It is a snapshot validator: it does not prove
// that a worker is online or that a desktop session currently exists.
package validator

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"regexp"
	"strconv"
	"strings"
	"time"

	v2 "crawler-platform/contracts/gen/agent/v2"
)

var uuidPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

type Error struct {
	Code string
	Path string
}

func (e *Error) Error() string { return e.Code }

func fail(code, path string) error { return &Error{Code: code, Path: path} }

type RuntimeProfile struct {
	ProfileID       string   `json:"profile_id"`
	OS              string   `json:"os"`
	Arch            string   `json:"arch"`
	MaxConcurrency  int      `json:"max_concurrency"`
	BrowserProfiles []string `json:"browser_profiles"`
	Labels          []string `json:"labels"`
}

type BrowserProfile struct {
	BrowserID     string   `json:"browser_id"`
	Kind          string   `json:"kind"`
	BinaryPath    string   `json:"binary_path"`
	Protocol      string   `json:"protocol"`
	Version       string   `json:"version"`
	DriverPath    string   `json:"driver_path"`
	DriverVersion string   `json:"driver_version"`
	Headful       bool     `json:"headful"`
	Platform      string   `json:"platform"`
	Labels        []string `json:"labels"`
}

type Snapshot struct {
	runtimes map[string]RuntimeProfile
	browsers map[string]BrowserProfile
}

func NewSnapshot(runtimes []RuntimeProfile, browsers []BrowserProfile) (*Snapshot, error) {
	s := &Snapshot{runtimes: make(map[string]RuntimeProfile), browsers: make(map[string]BrowserProfile)}
	for i, runtime := range runtimes {
		if runtime.ProfileID == "" || runtime.OS != "linux" && runtime.OS != "windows" || runtime.Arch != "amd64" && runtime.Arch != "arm64" || runtime.MaxConcurrency < 1 || runtime.MaxConcurrency > 100 || duplicate(runtime.Labels) {
			return nil, fail("PROFILE_INVALID", "/runtimes/"+strconv.Itoa(i))
		}
		if _, exists := s.runtimes[runtime.ProfileID]; exists {
			return nil, fail("PROFILE_DUPLICATE_ID", "/runtimes/"+strconv.Itoa(i)+"/profile_id")
		}
		if duplicate(runtime.BrowserProfiles) {
			return nil, fail("PROFILE_INVALID", "/runtimes/"+strconv.Itoa(i)+"/browser_profiles")
		}
		s.runtimes[runtime.ProfileID] = runtime
	}
	for i, browser := range browsers {
		if browser.BrowserID == "" || browser.Kind == "" || browser.BinaryPath == "" || browser.Version == "" || browser.Platform != "linux" && browser.Platform != "windows" || browser.Protocol != "cdp" && browser.Protocol != "webdriver" && browser.Protocol != "custom" || duplicate(browser.Labels) {
			return nil, fail("PROFILE_INVALID", "/browsers/"+strconv.Itoa(i))
		}
		if browser.Protocol == "webdriver" && (browser.DriverPath == "" || browser.DriverVersion == "") {
			return nil, fail("PROFILE_INVALID", "/browsers/"+strconv.Itoa(i)+"/driver_path")
		}
		if browser.Headful && browser.Platform == "windows" && !contains(browser.Labels, "interactive") {
			return nil, fail("PROFILE_INVALID", "/browsers/"+strconv.Itoa(i)+"/labels")
		}
		if _, exists := s.browsers[browser.BrowserID]; exists {
			return nil, fail("PROFILE_DUPLICATE_ID", "/browsers/"+strconv.Itoa(i)+"/browser_id")
		}
		s.browsers[browser.BrowserID] = browser
	}
	for runtimeID, runtime := range s.runtimes {
		for i, browserID := range runtime.BrowserProfiles {
			browser, exists := s.browsers[browserID]
			if !exists {
				return nil, fail("BROWSER_NOT_FOUND", "/runtimes/"+runtimeID+"/browser_profiles/"+strconv.Itoa(i))
			}
			if browser.Platform != runtime.OS {
				return nil, fail("PROFILE_PLATFORM_MISMATCH", "/runtimes/"+runtimeID+"/browser_profiles/"+strconv.Itoa(i))
			}
		}
	}
	return s, nil
}

// NewSnapshotJSON is the boundary used by configuration loaders. The caller
// supplies already selected, versioned profile snapshots; no filesystem or
// network lookup occurs here.
func NewSnapshotJSON(runtimesJSON, browsersJSON []byte) (*Snapshot, error) {
	var runtimes []RuntimeProfile
	var browsers []BrowserProfile
	if json.Unmarshal(runtimesJSON, &runtimes) != nil || json.Unmarshal(browsersJSON, &browsers) != nil {
		return nil, fail("PROFILE_INVALID", "")
	}
	return NewSnapshot(runtimes, browsers)
}

// Validate is suitable for postgres.Backend's injected Validator signature.
func (s *Snapshot) Validate(_ context.Context, body []byte, envelope *v2.TaskEnvelope) error {
	if s == nil || envelope == nil {
		return fail("TASK_VALIDATOR_CONFIG_INVALID", "")
	}
	var value map[string]json.RawMessage
	decoder := json.NewDecoder(bytes.NewReader(body))
	if err := decoder.Decode(&value); err != nil {
		return fail("TASK_INVALID", "")
	}
	var extra any
	if decoder.Decode(&extra) != io.EOF {
		return fail("TASK_INVALID", "")
	}
	if err := validateShape(value); err != nil {
		return err
	}
	if err := validateEnvelopeBindings(value, envelope); err != nil {
		return err
	}
	return s.validateProfiles(value)
}

var allowed = map[string]bool{
	"schema": true, "run_id": true, "attempt_id": true, "message_id": true, "lease_token": true,
	"created_at": true, "project_version_id": true, "worker_selector": true, "runtime_profile": true,
	"browser_profile": true, "entrypoint": true, "env": true, "browser": true, "timeout_sec": true,
	"max_retries": true, "metrics": true, "dispatch_id": true, "fencing_generation": true, "worker_id": true,
}

func validateShape(value map[string]json.RawMessage) error {
	for key := range value {
		if !allowed[key] {
			return fail("TASK_INVALID", "/"+key)
		}
	}
	for _, key := range []string{"schema", "run_id", "attempt_id", "message_id", "lease_token", "created_at", "project_version_id", "entrypoint", "timeout_sec", "dispatch_id", "fencing_generation", "worker_id"} {
		if _, ok := value[key]; !ok {
			return fail("TASK_INVALID", "/"+key)
		}
	}
	var schema string
	if !readString(value, "schema", &schema) || schema != "crawler.task.v2" {
		return fail("TASK_INVALID", "/schema")
	}
	for _, key := range []string{"run_id", "attempt_id", "message_id", "dispatch_id"} {
		var id string
		if !readString(value, key, &id) || !uuidPattern.MatchString(id) {
			return fail("TASK_INVALID", "/"+key)
		}
	}
	var token, project, worker, created string
	if !readString(value, "lease_token", &token) || len(token) < 16 {
		return fail("TASK_INVALID", "/lease_token")
	}
	if !readString(value, "project_version_id", &project) || project == "" {
		return fail("TASK_INVALID", "/project_version_id")
	}
	if !readString(value, "worker_id", &worker) || worker == "" || !readString(value, "created_at", &created) {
		return fail("TASK_INVALID", "/worker_id")
	}
	if _, err := time.Parse(time.RFC3339Nano, created); err != nil {
		return fail("TASK_INVALID", "/created_at")
	}
	var timeout int64
	if !readInt(value, "timeout_sec", &timeout) || timeout < 1 || timeout > 86400 {
		return fail("TASK_INVALID", "/timeout_sec")
	}
	var generation int64
	if !readInt(value, "fencing_generation", &generation) || generation < 1 {
		return fail("TASK_INVALID", "/fencing_generation")
	}
	if max, ok := value["max_retries"]; ok {
		var retries int64
		if !decodeInt(max, &retries) || retries < 0 || retries > 20 {
			return fail("TASK_INVALID", "/max_retries")
		}
	}
	if err := validateEntrypoint(value["entrypoint"]); err != nil {
		return err
	}
	if raw, ok := value["worker_selector"]; ok {
		if err := validateSelector(raw); err != nil {
			return err
		}
	}
	if raw, ok := value["browser"]; ok {
		if err := validateBrowser(raw); err != nil {
			return err
		}
	}
	if raw, ok := value["metrics"]; ok {
		var metrics map[string]json.RawMessage
		if json.Unmarshal(raw, &metrics) != nil || !onlyKeys(metrics, map[string]bool{"enabled": true, "event_protocol": true}) {
			return fail("TASK_INVALID", "/metrics")
		}
	}
	if raw, ok := value["env"]; ok {
		var env map[string]json.RawMessage
		if json.Unmarshal(raw, &env) != nil {
			return fail("TASK_INVALID", "/env")
		}
		for key, item := range env {
			var text string
			if !readRawString(item, &text) || key == "" {
				return fail("TASK_INVALID", "/env/"+key)
			}
		}
	}
	return nil
}

func validateEnvelopeBindings(value map[string]json.RawMessage, envelope *v2.TaskEnvelope) error {
	var fields = []struct {
		key, expected string
	}{
		{"run_id", envelope.GetRunId()}, {"attempt_id", envelope.GetAttemptId()}, {"dispatch_id", envelope.GetDispatchId()}, {"worker_id", envelope.GetWorkerId()},
	}
	for _, field := range fields {
		var actual string
		if !readString(value, field.key, &actual) || actual != field.expected {
			return fail("TASK_ENVELOPE_MISMATCH", "/"+field.key)
		}
	}
	var messageID string
	if !readString(value, "message_id", &messageID) || messageID != envelope.GetDispatchId() {
		return fail("TASK_MESSAGE_ID_ALIAS_INVALID", "/message_id")
	}
	var token string
	if !readString(value, "lease_token", &token) || token != envelope.GetLeaseToken() {
		return fail("TASK_ENVELOPE_MISMATCH", "/lease_token")
	}
	var generation int64
	if !readInt(value, "fencing_generation", &generation) || generation != int64(envelope.GetFencingGeneration()) {
		return fail("TASK_ENVELOPE_MISMATCH", "/fencing_generation")
	}
	return nil
}

func (s *Snapshot) validateProfiles(value map[string]json.RawMessage) error {
	var runtimeID, browserID string
	_ = readOptionalString(value, "runtime_profile", &runtimeID)
	_ = readOptionalString(value, "browser_profile", &browserID)
	var browser map[string]json.RawMessage
	if raw, ok := value["browser"]; ok {
		if json.Unmarshal(raw, &browser) != nil {
			return fail("TASK_INVALID", "/browser")
		}
	}
	needsBrowser := boolValue(browser, "required") || stringValue(browser, "mode") == "headful"
	if needsBrowser && browserID == "" {
		return fail("BROWSER_PROFILE_REQUIRED", "/browser_profile")
	}
	if browserID != "" && runtimeID == "" {
		return fail("RUNTIME_PROFILE_REQUIRED", "/runtime_profile")
	}
	if runtimeID == "" {
		return nil
	}
	runtime, ok := s.runtimes[runtimeID]
	if !ok {
		return fail("RUNTIME_NOT_FOUND", "/runtime_profile")
	}
	selector := map[string]json.RawMessage{}
	if raw, ok := value["worker_selector"]; ok {
		if json.Unmarshal(raw, &selector) != nil {
			return fail("TASK_INVALID", "/worker_selector")
		}
	}
	if v := stringValue(selector, "os"); v != "" && v != runtime.OS {
		return fail("WORKER_PLATFORM_MISMATCH", "/worker_selector/os")
	}
	if v := stringValue(selector, "arch"); v != "" && v != runtime.Arch {
		return fail("WORKER_PLATFORM_MISMATCH", "/worker_selector/arch")
	}
	if browserID == "" {
		return nil
	}
	browserProfile, ok := s.browsers[browserID]
	if !ok {
		return fail("BROWSER_NOT_FOUND", "/browser_profile")
	}
	if !contains(runtime.BrowserProfiles, browserID) {
		return fail("BROWSER_NOT_IN_RUNTIME", "/browser_profile")
	}
	if v := stringValue(selector, "browser"); v != "" && v != browserProfile.Kind {
		return fail("BROWSER_KIND_MISMATCH", "/worker_selector/browser")
	}
	mode := stringValue(browser, "mode")
	if mode != "" && (mode == "headful") != browserProfile.Headful {
		return fail("BROWSER_MODE_MISMATCH", "/browser/mode")
	}
	if browserProfile.Headful {
		if mode != "headful" || stringValue(browser, "session") != "interactive" {
			return fail("INTERACTIVE_SESSION_REQUIRED", "/browser")
		}
		if !boolValue(selector, "interactive") {
			return fail("INTERACTIVE_WORKER_REQUIRED", "/worker_selector/interactive")
		}
		if !contains(runtime.Labels, "interactive") {
			return fail("INTERACTIVE_CAPABILITY_REQUIRED", "/runtime_profile")
		}
	}
	return nil
}

func validateEntrypoint(raw json.RawMessage) error {
	var value map[string]json.RawMessage
	if json.Unmarshal(raw, &value) != nil || !onlyKeys(value, map[string]bool{"mode": true, "argv": true, "workdir": true, "command": true, "shell": true}) {
		return fail("TASK_INVALID", "/entrypoint")
	}
	mode := stringValue(value, "mode")
	switch mode {
	case "argv":
		var argv []string
		if raw, ok := value["argv"]; !ok || json.Unmarshal(raw, &argv) != nil || len(argv) == 0 {
			return fail("TASK_INVALID", "/entrypoint/argv")
		}
	case "shell":
		if stringValue(value, "command") == "" || !contains([]string{"sh", "powershell", "cmd"}, stringValue(value, "shell")) {
			return fail("TASK_INVALID", "/entrypoint")
		}
	default:
		return fail("TASK_INVALID", "/entrypoint/mode")
	}
	// A Worker resolves the task cwd inside its managed project version and
	// rejects an absent or empty workdir before it can acknowledge the Offer.
	// Admitting such a payload only produced a dispatch that no Worker could
	// ever accept, so it stalled in LEASED with no terminal state. Enforce the
	// same bounded, non-escaping cwd here instead of failing silently later.
	var workdir string
	if _, ok := value["workdir"]; !ok || !readString(value, "workdir", &workdir) ||
		workdir == "" || len(workdir) > 4096 || strings.ContainsRune(workdir, 0) ||
		escapingWorkdir(workdir) {
		return fail("TASK_INVALID", "/entrypoint/workdir")
	}
	return nil
}

// escapingWorkdir rejects an explicit parent-directory hop on either separator.
func escapingWorkdir(workdir string) bool {
	for _, part := range strings.FieldsFunc(workdir, func(r rune) bool { return r == '/' || r == '\\' }) {
		if part == ".." {
			return true
		}
	}
	return false
}

func validateSelector(raw json.RawMessage) error {
	var value map[string]json.RawMessage
	if json.Unmarshal(raw, &value) != nil || !onlyKeys(value, map[string]bool{"worker_id": true, "os": true, "arch": true, "interactive": true, "browser": true, "labels": true}) {
		return fail("TASK_INVALID", "/worker_selector")
	}
	if v := stringValue(value, "os"); v != "" && v != "linux" && v != "windows" {
		return fail("TASK_INVALID", "/worker_selector/os")
	}
	if v := stringValue(value, "arch"); v != "" && v != "amd64" && v != "arm64" {
		return fail("TASK_INVALID", "/worker_selector/arch")
	}
	if raw, ok := value["labels"]; ok {
		var labels []string
		if json.Unmarshal(raw, &labels) != nil || duplicate(labels) {
			return fail("TASK_INVALID", "/worker_selector/labels")
		}
	}
	return nil
}

func validateBrowser(raw json.RawMessage) error {
	var value map[string]json.RawMessage
	if json.Unmarshal(raw, &value) != nil || !onlyKeys(value, map[string]bool{"required": true, "mode": true, "session": true, "screenshot_on_error": true}) {
		return fail("TASK_INVALID", "/browser")
	}
	if mode := stringValue(value, "mode"); mode != "" && mode != "headless" && mode != "headful" {
		return fail("TASK_INVALID", "/browser/mode")
	}
	if session := stringValue(value, "session"); session != "" && session != "service" && session != "interactive" {
		return fail("TASK_INVALID", "/browser/session")
	}
	return nil
}

func readString(value map[string]json.RawMessage, key string, target *string) bool {
	raw, ok := value[key]
	return ok && readRawString(raw, target)
}
func readOptionalString(value map[string]json.RawMessage, key string, target *string) bool {
	raw, ok := value[key]
	if !ok {
		return false
	}
	return readRawString(raw, target)
}
func readRawString(raw json.RawMessage, target *string) bool {
	return json.Unmarshal(raw, target) == nil
}
func readInt(value map[string]json.RawMessage, key string, target *int64) bool {
	raw, ok := value[key]
	return ok && decodeInt(raw, target)
}
func decodeInt(raw json.RawMessage, target *int64) bool {
	var number json.Number
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if decoder.Decode(&number) != nil {
		return false
	}
	parsed, err := strconv.ParseInt(number.String(), 10, 64)
	if err != nil {
		return false
	}
	*target = parsed
	return true
}
func stringValue(value map[string]json.RawMessage, key string) string {
	var result string
	_ = readOptionalString(value, key, &result)
	return result
}
func boolValue(value map[string]json.RawMessage, key string) bool {
	var result bool
	raw, ok := value[key]
	return ok && json.Unmarshal(raw, &result) == nil && result
}
func onlyKeys(value map[string]json.RawMessage, allowed map[string]bool) bool {
	for key := range value {
		if !allowed[key] {
			return false
		}
	}
	return true
}
func duplicate(values []string) bool {
	seen := make(map[string]bool, len(values))
	for _, value := range values {
		if seen[value] {
			return true
		}
		seen[value] = true
	}
	return false
}
func contains(values []string, wanted string) bool {
	for _, value := range values {
		if value == wanted {
			return true
		}
	}
	return false
}
