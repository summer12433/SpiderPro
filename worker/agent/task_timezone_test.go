package agent

import (
	"context"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	v2 "crawler-platform/contracts/gen/agent/v2"
)

func TestTaskTimezoneInheritsWorkerAndAllowsExplicitOverride(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("TZ", "Asia/Shanghai")
	t.Setenv("SPIDERPRO_UNRELATED_FIXTURE", "private-fixture")
	const program = `import os,time,datetime as d
if hasattr(time,'tzset'): time.tzset()
print(os.getenv('TZ','missing'),os.getenv('SPIDERPRO_UNRELATED_FIXTURE','absent'),d.datetime.fromtimestamp(1735689600).strftime('%H:%M'),flush=True)`
	for _, tc := range []struct{ name, override, zone, clock string }{
		{"inherited", "", "Asia/Shanghai", "08:00"}, {"explicit_utc", "UTC", "UTC", "00:00"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := testOffer()
			updateTask(t, o, func(d map[string]any) {
				d["entrypoint"] = map[string]any{"mode": "argv", "argv": []string{resolveTestPython(root), "-c", program}, "workdir": t.TempDir()}
				d["env"] = map[string]string{}
				if tc.override != "" {
					d["env"] = map[string]string{"TZ": tc.override}
				}
			})
			r, err := (JSONProcessHandler{}).Handle(context.Background(), o, func() error { return nil })
			fields := strings.Fields(string(r.Stdout))
			if err != nil || r.Status != v2.TerminalStatus_SUCCEEDED || len(fields) != 3 || fields[0] != tc.zone || fields[1] != "absent" {
				t.Fatalf("unexpected child environment result=%q status=%v err=%v", r.Stdout, r.Status, err)
			}
			if runtime.GOOS == "linux" && fields[2] != tc.clock {
				t.Fatalf("Linux child wall clock = %q, want %q", fields[2], tc.clock)
			}
		})
	}
}
