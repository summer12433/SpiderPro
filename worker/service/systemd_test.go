package service

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func baseUnit() UnitOptions {
	uid, gid := 45001, 45001
	return UnitOptions{
		Name:        "crawler-worker",
		Description: "Crawler monitoring platform Worker agent",
		Binary:      "/opt/crawler-worker/bin/worker-agent",
		Config:      "/opt/crawler-worker/etc/agent.json",
		Root:        "/opt/crawler-worker",
		User:        "crawlerworker",
		Group:       "crawlerworker",
		UID:         &uid,
		GID:         &gid,
		StopTimeout: 40 * time.Second,
	}
}

func TestRenderUnitIsPureAndExplicit(t *testing.T) {
	t.Parallel()
	text, err := RenderUnit(baseUnit())
	if err != nil {
		t.Fatalf("RenderUnit = %v", err)
	}
	mustContain := []string{
		"[Unit]", "[Service]", "[Install]",
		"WorkingDirectory=/opt/crawler-worker",
		"ExecStart=/opt/crawler-worker/bin/worker-agent --config /opt/crawler-worker/etc/agent.json",
		"User=45001",
		"Group=45001",
		"TimeoutStopSec=40s",
		"Restart=on-failure",
		"NoNewPrivileges=true",
		"KillSignal=SIGTERM",
		"ReadWritePaths=/opt/crawler-worker",
		"WantedBy=multi-user.target",
	}
	for _, want := range mustContain {
		if !strings.Contains(text, want) {
			t.Errorf("unit missing %q\n%s", want, text)
		}
	}
	// No implicit identity: the unit never runs as root and never inherits a
	// caller-supplied working directory.
	if strings.Contains(text, "User=root") || strings.Contains(text, "User=0\n") {
		t.Fatalf("unit defaults to root:\n%s", text)
	}
	// WorkingDirectory must be explicit, never a bare "~" or omitted.
	if !strings.Contains(text, "WorkingDirectory=/") {
		t.Fatal("WorkingDirectory not explicit")
	}
	if strings.Contains(strings.ToLower(text), "password") || strings.Contains(strings.ToLower(text), "token") {
		t.Fatalf("unit text carries credential-like material:\n%s", text)
	}
	// The renderer documents that it is a plan, not an action.
	if !strings.Contains(text, "Plan only") {
		t.Fatal("unit does not declare plan-only intent")
	}
}

func TestRenderUnitNameNormalisation(t *testing.T) {
	t.Parallel()
	opts := baseUnit()
	opts.Name = "crawler-worker.service"
	text, err := RenderUnit(opts)
	if err != nil {
		t.Fatalf("suffix form rejected: %v", err)
	}
	if !strings.Contains(text, "# Unit: crawler-worker.service") {
		t.Fatalf("unit header wrong:\n%s", text)
	}
	for _, bad := range []string{"", " ", "system", "-rm", "../etc/passwd", "a\nb", "svc;reboot"} {
		o := baseUnit()
		o.Name = bad
		if _, err := RenderUnit(o); err == nil {
			t.Errorf("unit name %q accepted", bad)
		}
	}
	if name, err := UnitFileName("crawler-worker"); err != nil || name != "crawler-worker.service" {
		t.Fatalf("UnitFileName = %q, %v", name, err)
	}
}

func TestRenderUnitPathOwnershipGuard(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		mutate func(*UnitOptions)
		want   error
	}{
		{"relative binary", func(o *UnitOptions) { o.Binary = "bin/worker-agent" }, ErrUnitBinaryNotAbsolute},
		{"relative config", func(o *UnitOptions) { o.Config = "etc/agent.json" }, ErrUnitConfigNotAbsolute},
		{"config outside root", func(o *UnitOptions) { o.Config = "/etc/cron.d/agent.json" }, ErrUnitConfigOutsideRoot},
		{"binary outside root", func(o *UnitOptions) { o.Binary = "/usr/local/bin/whatever" }, ErrUnitBinaryOutsideRoot},
		{"root not absolute", func(o *UnitOptions) { o.Root = "opt/crawler-worker" }, ErrUnitRootNotAbsolute},
		{"missing root", func(o *UnitOptions) { o.Root = "" }, ErrUnitRootRequired},
		{"missing config", func(o *UnitOptions) { o.Config = "" }, ErrUnitConfigRequired},
		{"missing binary", func(o *UnitOptions) { o.Binary = "" }, ErrUnitBinaryRequired},
		{"traversal", func(o *UnitOptions) { o.Config = "/opt/crawler-worker/../../etc/shadow" }, ErrUnitConfigOutsideRoot},
		{"null byte", func(o *UnitOptions) { o.Config = "/opt/crawler-worker/etc/a\x00.json" }, ErrUnitValueUnsafe},
		// Unit injection: a newline opens a new directive, % expands a specifier,
		// a backslash starts an escape, and whitespace splits an ExecStart token.
		{"newline injected into root", func(o *UnitOptions) { o.Root = "/opt/crawler-worker\nExecStart=/bin/sh" }, ErrUnitValueUnsafe},
		{"newline injected into config", func(o *UnitOptions) { o.Config = "/opt/crawler-worker/etc/a.json\nRestart=always" }, ErrUnitValueUnsafe},
		{"carriage return in binary", func(o *UnitOptions) { o.Binary = "/opt/crawler-worker/bin/a\r.exe" }, ErrUnitValueUnsafe},
		{"specifier in root", func(o *UnitOptions) { o.Root = "/opt/%i/crawler-worker" }, ErrUnitValueUnsafe},
		{"specifier in config", func(o *UnitOptions) { o.Config = "/opt/crawler-worker/etc/%n.json" }, ErrUnitValueUnsafe},
		{"backslash in config", func(o *UnitOptions) { o.Config = "/opt/crawler-worker\\etc\\a.json" }, ErrUnitValueUnsafe},
		{"whitespace in binary token", func(o *UnitOptions) { o.Binary = "/opt/crawler-worker/bin/worker agent" }, ErrUnitValueUnsafe},
		{"tab in config", func(o *UnitOptions) { o.Config = "/opt/crawler-worker/etc/a\tb.json" }, ErrUnitValueUnsafe},
		{"quote in root", func(o *UnitOptions) { o.Root = "/opt/\"crawler-worker\"" }, ErrUnitValueUnsafe},
		{"semicolon in binary", func(o *UnitOptions) { o.Binary = "/opt/crawler-worker/bin/a;rm" }, ErrUnitValueUnsafe},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			o := baseUnit()
			tc.mutate(&o)
			_, err := RenderUnit(o)
			if err == nil {
				t.Fatalf("accepted: %v", o)
			}
			if !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestRenderUnitIdentityGuard(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		mutate func(*UnitOptions)
	}{
		{"empty user", func(o *UnitOptions) { o.User = "" }},
		{"empty group", func(o *UnitOptions) { o.Group = "" }},
		{"root user", func(o *UnitOptions) { o.User = "root"; o.UID = nil }},
		{"root uid", func(o *UnitOptions) { zero := 0; o.UID = &zero }},
		{"uid below range", func(o *UnitOptions) { low := 500; o.UID = &low }},
		{"gid out of range", func(o *UnitOptions) { high := 70000; o.GID = &high }},
		{"injected user", func(o *UnitOptions) { o.User = "a;rm -rf" }},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			o := baseUnit()
			tc.mutate(&o)
			if _, err := RenderUnit(o); err == nil {
				t.Fatalf("identity accepted: user=%q uid=%v", o.User, o.UID)
			}
		})
	}
}

func TestRenderUnitNameIdentityStillRendered(t *testing.T) {
	t.Parallel()
	o := baseUnit()
	o.UID, o.GID = nil, nil
	text, err := RenderUnit(o)
	if err != nil {
		t.Fatalf("named identity rejected: %v", err)
	}
	if !strings.Contains(text, "User=crawlerworker") || !strings.Contains(text, "Group=crawlerworker") {
		t.Fatalf("named identity not rendered:\n%s", text)
	}
}

func TestRenderUnitExtraSettingsGate(t *testing.T) {
	t.Parallel()
	o := baseUnit()
	o.ExtraSettings = []string{"--check-config"}
	if _, err := RenderUnit(o); !errors.Is(err, ErrUnitExtraNotAllowed) {
		t.Fatalf("unapproved extras accepted: %v", err)
	}
	o.AllowExtras = true
	text, err := RenderUnit(o)
	if err != nil {
		t.Fatalf("approved flag rejected: %v", err)
	}
	if !strings.Contains(text, "--check-config") {
		t.Fatalf("extra not applied:\n%s", text)
	}
	for _, bad := range []string{"-x", "config", "--a=b", "--a b", "--a;rm", "--a|b", "--$IFS", "--a`b", "--a\nb", strings.Repeat("a", 300)} {
		e := baseUnit()
		e.AllowExtras = true
		e.ExtraSettings = []string{bad}
		if _, err := RenderUnit(e); err == nil {
			t.Errorf("extra %q accepted", bad)
		}
	}
}

func TestRenderUnitStopTimeoutBounds(t *testing.T) {
	t.Parallel()
	o := baseUnit()
	o.StopTimeout = MaxUnitStopTimeout + time.Second
	if _, err := RenderUnit(o); !errors.Is(err, ErrUnitStopTimeoutBound) {
		t.Fatalf("oversized stop timeout accepted: %v", err)
	}
	o = baseUnit()
	o.StopTimeout = 0
	text, err := RenderUnit(o)
	if err != nil {
		t.Fatalf("zero timeout rejected: %v", err)
	}
	if !strings.Contains(text, "TimeoutStopSec=40s") {
		t.Fatalf("default timeout not applied:\n%s", text)
	}
}

// A rendered unit must expose no injection surface: exactly one ExecStart, no
// specifier, no escape character, and every directive value a bare token.
func TestRenderUnitHasNoInjectionSurface(t *testing.T) {
	t.Parallel()
	text, err := RenderUnit(baseUnit())
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Count(text, "\nExecStart="); got != 1 {
		t.Fatalf("ExecStart lines = %d, want exactly 1\n%s", got, text)
	}
	if strings.Contains(text, "%") {
		t.Fatalf("rendered unit contains a systemd specifier:\n%s", text)
	}
	if strings.Contains(text, "\\") {
		t.Fatalf("rendered unit contains an escape character:\n%s", text)
	}
	for _, line := range strings.Split(text, "\n") {
		for _, key := range []string{"WorkingDirectory=", "ReadWritePaths=", "ExecStart=", "User=", "Group=", "Description="} {
			if !strings.HasPrefix(line, key) {
				continue
			}
			value := strings.TrimPrefix(line, key)
			if strings.ContainsAny(value, "\"'`$;|&<>\\") {
				t.Fatalf("unsafe value in %q", line)
			}
			if (key == "WorkingDirectory=" || key == "ReadWritePaths=" || key == "User=" || key == "Group=") && strings.ContainsAny(value, " \t") {
				t.Fatalf("token not unambiguously single-valued: %q", line)
			}
		}
	}
}

// Description must stay one line: a newline would open a new directive.
func TestRenderUnitDescriptionIsSingleLine(t *testing.T) {
	t.Parallel()
	for _, bad := range []string{
		"ok\nExecStart=/bin/sh",
		"ok\rRestart=always",
		"spec %i here",
		"quote \" inside",
		"tab\there",
		strings.Repeat("d", MaxDescriptionLength+1),
		" leading space",
		"trailing space ",
		"double  space",
	} {
		o := baseUnit()
		o.Description = bad
		if _, err := RenderUnit(o); !errors.Is(err, ErrUnitValueUnsafe) {
			t.Errorf("description %q accepted (err=%v)", bad, err)
		}
	}
	o := baseUnit()
	o.Description = "Crawler Worker agent on host-01"
	text, err := RenderUnit(o)
	if err != nil {
		t.Fatalf("ordinary spaced description rejected: %v", err)
	}
	if strings.Count(text, "Description=") != 1 {
		t.Fatalf("description not single line:\n%s", text)
	}
}

func TestRenderUnitRejectsNegativeStopTimeout(t *testing.T) {
	t.Parallel()
	o := baseUnit()
	o.StopTimeout = -time.Second
	if _, err := RenderUnit(o); !errors.Is(err, ErrUnitStopTimeoutNegative) {
		t.Fatalf("negative stop timeout = %v, want %v", err, ErrUnitStopTimeoutNegative)
	}
	o.StopTimeout = 0
	if _, err := RenderUnit(o); err != nil {
		t.Fatalf("zero timeout must still default, got %v", err)
	}
}

// % expands inside ExecStart, so an approved flag name may not smuggle one.
func TestRenderUnitExtraRejectsSpecifiers(t *testing.T) {
	t.Parallel()
	for _, bad := range []string{"--%i", "--a%b", "--check-config%n"} {
		e := baseUnit()
		e.AllowExtras = true
		e.ExtraSettings = []string{bad}
		if _, err := RenderUnit(e); !errors.Is(err, ErrUnitExtraNotAllowed) {
			t.Errorf("extra %q accepted (err=%v)", bad, err)
		}
	}
}

func TestRenderUnitRejectsSpecifierDependencies(t *testing.T) {
	t.Parallel()
	o := baseUnit()
	o.After = []string{"%i.target"}
	if _, err := RenderUnit(o); err == nil {
		t.Fatal("specifier dependency accepted")
	}
}

func TestRenderUnitRejectsUnsafeDependencies(t *testing.T) {
	t.Parallel()
	o := baseUnit()
	o.After = []string{"evil.target; reboot now"}
	if _, err := RenderUnit(o); err == nil {
		t.Fatal("injected dependency accepted")
	}
	o = baseUnit()
	o.Wants = []string{"not-a-unit"}
	if _, renderErr := RenderUnit(o); renderErr == nil {
		t.Fatal("unit-less dependency accepted")
	}
	o = baseUnit()
	o.After = []string{"network-online.target", "network-online.target"}
	text, err := RenderUnit(o)
	if err != nil {
		t.Fatalf("duplicate dependency rejected: %v", err)
	}
	if strings.Count(text, "After=network-online.target") != 1 {
		t.Fatalf("dependency not de-duplicated:\n%s", text)
	}
}

func TestRenderUnitIsDeterministic(t *testing.T) {
	t.Parallel()
	first, err := RenderUnit(baseUnit())
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		again, err := RenderUnit(baseUnit())
		if err != nil {
			t.Fatal(err)
		}
		if again != first {
			t.Fatal("renderer is not deterministic")
		}
	}
}

func TestRenderUnitNeverTouchesSystem(t *testing.T) {
	t.Parallel()
	// The renderer has no file, process, or socket imports reachable from it; a
	// unit string is all it can produce. Guard the contract textually.
	text, err := RenderUnit(baseUnit())
	if err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range []string{"systemctl enable", "systemctl start", "sc create", "New-Service"} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("unit suggests an automatic action: %q", forbidden)
		}
	}
}

func TestDefaultUnitOptionsNeedsExplicitFields(t *testing.T) {
	t.Parallel()
	opts := DefaultUnitOptions("crawler-worker")
	if _, err := RenderUnit(opts); err == nil {
		t.Fatal("default options rendered without explicit paths/identity")
	}
	if opts.Binary != "" || opts.Config != "" || opts.Root != "" || opts.User != "" || opts.Group != "" {
		t.Fatal("defaults must stay empty so nothing is guessed")
	}
}
