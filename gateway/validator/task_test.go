package validator

import (
	"context"
	"encoding/json"
	"testing"

	v2 "crawler-platform/contracts/gen/agent/v2"
)

const (
	runID      = "00000000-0000-4000-8000-000000000001"
	attemptID  = "00000000-0000-4000-8000-000000000002"
	dispatchID = "00000000-0000-4000-8000-000000000003"
)

func snapshot(t *testing.T) *Snapshot {
	t.Helper()
	s, err := NewSnapshot([]RuntimeProfile{{ProfileID: "runtime-win", OS: "windows", Arch: "amd64", MaxConcurrency: 2, BrowserProfiles: []string{"chrome"}, Labels: []string{"windows", "interactive"}}}, []BrowserProfile{{BrowserID: "chrome", Kind: "chrome", BinaryPath: "C:/Chrome/chrome.exe", Protocol: "cdp", Version: "fixture", Headful: true, Platform: "windows", Labels: []string{"interactive"}}})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func envelope() *v2.TaskEnvelope {
	generation := uint64(1)
	return &v2.TaskEnvelope{ProtocolVersion: "crawler.agent.v2", MessageId: "00000000-0000-4000-8000-000000000004", RunId: runID, AttemptId: attemptID, DispatchId: dispatchID, WorkerId: "worker-01", LeaseToken: "synthetic-validator-token", FencingGeneration: &generation}
}

func taskValue() map[string]any {
	return map[string]any{
		"schema": "crawler.task.v2", "run_id": runID, "attempt_id": attemptID, "message_id": dispatchID,
		"lease_token": "synthetic-validator-token", "created_at": "2026-10-23T04:00:00Z", "project_version_id": "demo@1",
		"entrypoint":      map[string]any{"mode": "argv", "argv": []string{"python.exe", "hello.py"}, "workdir": "project"},
		"runtime_profile": "runtime-win", "browser_profile": "chrome", "worker_id": "worker-01",
		"worker_selector": map[string]any{"os": "windows", "arch": "amd64", "interactive": true, "browser": "chrome", "labels": []string{"interactive"}},
		"browser":         map[string]any{"required": true, "mode": "headful", "session": "interactive", "screenshot_on_error": true},
		"timeout_sec":     60, "max_retries": 1,
		"metrics": map[string]any{"enabled": true, "event_protocol": "crawler.event.v1"}, "dispatch_id": dispatchID, "fencing_generation": 1,
	}
}

func encodeTask(t *testing.T, value map[string]any) []byte {
	t.Helper()
	body, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func expectCode(t *testing.T, err error, code string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected %s", code)
	}
	var own *Error
	if !asError(err, &own) || own.Code != code {
		t.Fatalf("error=%v want=%s", err, code)
	}
}

func asError(err error, target **Error) bool {
	if own, ok := err.(*Error); ok {
		*target = own
		return true
	}
	return false
}

func TestValidateTaskAndProfileBindings(t *testing.T) {
	s := snapshot(t)
	if err := s.Validate(context.Background(), encodeTask(t, taskValue()), envelope()); err != nil {
		t.Fatal(err)
	}
}

func TestRejectsEnvelopeAliasAndUnknownFields(t *testing.T) {
	s := snapshot(t)
	value := taskValue()
	value["message_id"] = "00000000-0000-4000-8000-000000000004"
	expectCode(t, s.Validate(context.Background(), encodeTask(t, value), envelope()), "TASK_MESSAGE_ID_ALIAS_INVALID")
	value = taskValue()
	value["not_allowed"] = true
	expectCode(t, s.Validate(context.Background(), encodeTask(t, value), envelope()), "TASK_INVALID")
}

func TestRejectsProfileMismatchAndInteractiveCapability(t *testing.T) {
	s := snapshot(t)
	value := taskValue()
	value["runtime_profile"] = "missing"
	expectCode(t, s.Validate(context.Background(), encodeTask(t, value), envelope()), "RUNTIME_NOT_FOUND")
	value = taskValue()
	value["browser"] = map[string]any{"required": true, "mode": "headless", "session": "service"}
	expectCode(t, s.Validate(context.Background(), encodeTask(t, value), envelope()), "BROWSER_MODE_MISMATCH")
	value = taskValue()
	value["worker_selector"] = map[string]any{"os": "windows", "arch": "amd64", "interactive": false, "browser": "chrome"}
	expectCode(t, s.Validate(context.Background(), encodeTask(t, value), envelope()), "INTERACTIVE_WORKER_REQUIRED")
}

func TestUnboundNonBrowserTaskIsAllowedButBrowserRequiresProfiles(t *testing.T) {
	s := snapshot(t)
	value := taskValue()
	delete(value, "runtime_profile")
	delete(value, "browser_profile")
	delete(value, "browser")
	delete(value, "worker_selector")
	if err := s.Validate(context.Background(), encodeTask(t, value), envelope()); err != nil {
		t.Fatal(err)
	}
	value = taskValue()
	delete(value, "browser_profile")
	expectCode(t, s.Validate(context.Background(), encodeTask(t, value), envelope()), "BROWSER_PROFILE_REQUIRED")
}

func TestProfileFreeExplicitInteractiveSelectorDoesNotRequireBrowserProfile(t *testing.T) {
	s := snapshot(t)
	value := taskValue()
	delete(value, "runtime_profile")
	delete(value, "browser_profile")
	delete(value, "browser")
	delete(value, "metrics")
	value["entrypoint"] = map[string]any{"mode": "argv", "argv": []string{"C:/controlled/node.exe", "browser_local.cjs"}, "workdir": "."}
	value["worker_selector"] = map[string]any{"worker_id": "worker-01", "os": "windows", "arch": "amd64", "interactive": true}
	if err := s.Validate(context.Background(), encodeTask(t, value), envelope()); err != nil {
		t.Fatalf("explicit interactive argv incorrectly requires browser profiles: %v", err)
	}
	// The selector must not bypass the original browser-block requirement.
	value["browser"] = map[string]any{"required": true, "mode": "headful", "session": "interactive"}
	expectCode(t, s.Validate(context.Background(), encodeTask(t, value), envelope()), "BROWSER_PROFILE_REQUIRED")
}

func TestRejectsWorkdirThatNoWorkerCanResolve(t *testing.T) {
	// The Worker requires a bounded, non-empty task cwd before it can ever
	// acknowledge an Offer. Admitting a payload without one produced a dispatch
	// that stalled in LEASED forever, so the control plane must reject it here.
	s := snapshot(t)
	value := taskValue()
	delete(value["entrypoint"].(map[string]any), "workdir")
	expectCode(t, s.Validate(context.Background(), encodeTask(t, value), envelope()), "TASK_INVALID")
	for _, workdir := range []string{"", "..", "../outside", "sub/../../x"} {
		value = taskValue()
		value["entrypoint"] = map[string]any{"mode": "argv", "argv": []string{"/usr/bin/python3", "main.py"}, "workdir": workdir}
		expectCode(t, s.Validate(context.Background(), encodeTask(t, value), envelope()), "TASK_INVALID")
	}
	for _, workdir := range []string{".", "project", "/srv/crawler/work", "C:/crawler"} {
		value = taskValue()
		delete(value, "runtime_profile")
		delete(value, "browser_profile")
		delete(value, "browser")
		delete(value, "worker_selector")
		delete(value, "metrics")
		value["entrypoint"] = map[string]any{"mode": "argv", "argv": []string{"/usr/bin/python3", "main.py"}, "workdir": workdir}
		if err := s.Validate(context.Background(), encodeTask(t, value), envelope()); err != nil {
			t.Fatalf("workdir %q rejected: %v", workdir, err)
		}
	}
}

func TestSnapshotRejectsCrossPlatformBrowserAndDuplicateIDs(t *testing.T) {
	if _, err := NewSnapshot([]RuntimeProfile{{ProfileID: "runtime", OS: "linux", Arch: "amd64", MaxConcurrency: 1, BrowserProfiles: []string{"chrome"}}}, []BrowserProfile{{BrowserID: "chrome", Kind: "chrome", BinaryPath: "/chrome", Protocol: "cdp", Version: "fixture", Platform: "windows"}}); err == nil {
		t.Fatal("cross-platform snapshot accepted")
	}
	if _, err := NewSnapshot([]RuntimeProfile{{ProfileID: "runtime", OS: "linux", Arch: "amd64", MaxConcurrency: 1}, {ProfileID: "runtime", OS: "linux", Arch: "amd64", MaxConcurrency: 1}}, nil); err == nil {
		t.Fatal("duplicate runtime accepted")
	}
}

func TestSnapshotJSONAndTypedEnvelopeGeneration(t *testing.T) {
	s, err := NewSnapshotJSON([]byte(`[{"profile_id":"runtime","os":"linux","arch":"amd64","max_concurrency":1,"browser_profiles":[],"labels":[]}]`), []byte(`[]`))
	if err != nil {
		t.Fatal(err)
	}
	value := taskValue()
	delete(value, "runtime_profile")
	delete(value, "browser_profile")
	delete(value, "browser")
	delete(value, "worker_selector")
	if err := s.Validate(context.Background(), encodeTask(t, value), envelope()); err != nil {
		t.Fatal(err)
	}
}
