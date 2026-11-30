package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	osexec "os/exec"
	"path/filepath"
	"strings"
	"testing"

	v2 "crawler-platform/contracts/gen/agent/v2"
	"google.golang.org/protobuf/proto"
)

func TestJSONHandlerOwnedHelper(t *testing.T) {
	if os.Getenv("CRAWLER_AGENT_HANDLER_HELPER") != "1" {
		return
	}
	if os.Getenv("AGENT_SECRET_NOT_FOR_CHILD") != "" {
		os.Exit(11)
	}
	_, _ = os.Stdout.WriteString("handler-out")
	_, _ = os.Stderr.WriteString("handler-err")
	os.Exit(0)
}
func updateTask(t *testing.T, m *v2.MasterTaskMessage, change func(map[string]any)) {
	t.Helper()
	var doc map[string]any
	if json.Unmarshal(m.GetTaskOffer().TaskJson, &doc) != nil {
		t.Fatal("fixture malformed")
	}
	change(doc)
	raw, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	m.GetTaskOffer().TaskJson = raw
}
func TestJSONProcessHandlerRunsStructuredArgvAndCapturesOutput(t *testing.T) {
	o := testOffer()
	t.Setenv("AGENT_SECRET_NOT_FOR_CHILD", "hidden")
	updateTask(t, o, func(d map[string]any) {
		d["entrypoint"] = map[string]any{"mode": "argv", "argv": []string{os.Args[0], "-test.run=^TestJSONHandlerOwnedHelper$"}, "workdir": t.TempDir()}
		d["env"] = map[string]string{"CRAWLER_AGENT_HANDLER_HELPER": "1"}
	})
	started := 0
	r, err := (JSONProcessHandler{}).Handle(context.Background(), o, func() error { started++; return nil })
	if err != nil || r.Status != v2.TerminalStatus_SUCCEEDED || r.ExitCode == nil || *r.ExitCode != 0 || started != 1 || string(r.Stdout) != "handler-out" || string(r.Stderr) != "handler-err" {
		t.Fatalf("handler err=%v status=%v started=%d stdout=%q stderr=%q", err, r.Status, started, r.Stdout, r.Stderr)
	}
}
func TestJSONProcessHandlerRejectsUnsupportedOrAmbiguousTasks(t *testing.T) {
	for name, change := range map[string]func(map[string]any){"shell": func(d map[string]any) {
		d["entrypoint"] = map[string]any{"mode": "shell", "command": "echo test", "shell": "sh"}
	}, "headful": func(d map[string]any) {
		d["browser"] = map[string]any{"required": true, "mode": "headful", "session": "interactive"}
	}, "timeout_zero": func(d map[string]any) { d["timeout_sec"] = 0 }, "wrong_run": func(d map[string]any) { d["run_id"] = "bad" }, "relative_executable": func(d map[string]any) {
		d["entrypoint"] = map[string]any{"mode": "argv", "argv": []string{"python"}, "workdir": filepath.Dir(os.Args[0])}
	}, "unknown": func(d map[string]any) { d["not_supported"] = true }} {
		t.Run(name, func(t *testing.T) {
			o := testOffer()
			updateTask(t, o, change)
			if _, err := parseTask(o); err == nil {
				t.Fatal("unsupported task accepted")
			}
		})
	}
	o := testOffer()
	o.GetTaskOffer().TaskJson = []byte(`{"schema":"x","schema":"crawler.task.v2"}`)
	if _, err := parseTask(o); err == nil {
		t.Fatal("duplicate JSON accepted")
	}
}
func TestTerminalShapeRejectsLOSTAndInvalidSuccess(t *testing.T) {
	for _, r := range []RunResult{{Status: v2.TerminalStatus_LOST}, {Status: v2.TerminalStatus_SUCCEEDED}, {Status: v2.TerminalStatus_SUCCEEDED, ExitCode: proto.Int64(7)}, {Status: v2.TerminalStatus_FAILED, Failure: v2.FailureKind_EXECUTION_FAILURE, ExitCode: proto.Int64(0)}, {Status: v2.TerminalStatus_CANCELLED}} {
		if validateRunResult(r) == nil {
			t.Fatal("invalid result accepted")
		}
	}
}

func resolveTestPython(codeRoot string) string {
	venv := filepath.Join(codeRoot, ".venv", "Scripts", "python.exe")
	if os.PathSeparator != '\\' {
		venv = filepath.Join(codeRoot, ".venv", "bin", "python")
	}
	if _, err := os.Stat(venv); err == nil {
		return venv
	}
	names := []string{"python3", "python"}
	if os.PathSeparator == '\\' {
		names = []string{"python", "python3"}
	}
	for _, name := range names {
		if found, err := osexec.LookPath(name); err == nil {
			if strings.Contains(strings.ToLower(found), "windowsapps") {
				continue
			}
			return found
		}
	}
	return venv
}

func TestJSONProcessHandlerRealPythonAndNode(t *testing.T) {
	codeRoot, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	python := resolveTestPython(codeRoot)
	if _, err := os.Stat(python); err != nil {
		t.Skip("locked Python runtime unavailable")
	}
	variants := []struct {
		name, program string
		args          []string
	}{{"python", python, []string{"-c", "import sys; print('python-out'); print('python-err', file=sys.stderr); sys.exit(7)"}}}
	if node, err := osexec.LookPath("node"); err == nil {
		variants = append(variants, struct {
			name, program string
			args          []string
		}{"node", node, []string{"-e", "process.stdout.write('node-out');process.stderr.write('node-err');process.exit(7)"}})
	} else {
		t.Run("node", func(t *testing.T) { t.Skip("Node runtime unavailable") })
	}
	for _, test := range variants {
		t.Run(test.name, func(t *testing.T) {
			o := testOffer()
			updateTask(t, o, func(d map[string]any) {
				d["entrypoint"] = map[string]any{"mode": "argv", "argv": append([]string{test.program}, test.args...), "workdir": t.TempDir()}
			})
			started := 0
			r, err := (JSONProcessHandler{}).Handle(context.Background(), o, func() error { started++; return nil })
			if err != nil || r.Status != v2.TerminalStatus_FAILED || r.ExitCode == nil || *r.ExitCode != 7 || started != 1 || !bytes.Contains(r.Stdout, []byte(test.name+"-out")) || !bytes.Contains(r.Stderr, []byte(test.name+"-err")) {
				t.Fatalf("runtime=%s err=%v status=%v exit=%v started=%d", test.name, err, r.Status, r.ExitCode, started)
			}
		})
	}
}
