package service

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

// recorder captures the neutral status stream a backend would see. No test in
// this file reaches a real SCM: the backend hooks are always faked.
type recorder struct {
	mu      sync.Mutex
	states  []State
	reports []Status
}

func (r *recorder) report(st Status) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.states = append(r.states, st.State)
	r.reports = append(r.reports, st)
}

func (r *recorder) snapshotStates() []State {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]State(nil), r.states...)
}

func (r *recorder) lastReport() Status {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.reports) == 0 {
		return Status{}
	}
	return r.reports[len(r.reports)-1]
}

func equalStates(got, want []State) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

// fakeBackend replaces the platform backend hooks so the SCM path is exercised
// without ever touching a service control manager.
type fakeBackend struct {
	launched bool
	detectOK bool
	detectEr error
	runEr    error

	mu       sync.Mutex
	names    []string
	handlers []Handler
}

func (f *fakeBackend) install(t *testing.T) {
	t.Helper()
	origDetect, origRun := detectBackendService, runBackendService
	detectBackendService = func() (bool, error) {
		if f.detectEr != nil {
			return false, f.detectEr
		}
		return f.launched, nil
	}
	runBackendService = func(ctx context.Context, name string, h Handler) error {
		f.mu.Lock()
		f.names = append(f.names, name)
		f.handlers = append(f.handlers, h)
		f.mu.Unlock()
		if f.runEr != nil {
			return f.runEr
		}
		<-ctx.Done()
		return nil
	}
	t.Cleanup(func() { detectBackendService, runBackendService = origDetect, origRun })
}

func (f *fakeBackend) handler() Handler {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.handlers) == 0 {
		return nil
	}
	return f.handlers[len(f.handlers)-1]
}

func testOptions(name string) Options {
	return Options{Name: name, StopTimeout: 200 * time.Millisecond}
}

// blockingRunner waits for cancellation and reports how it settled.
func blockingRunner(settled chan<- struct{}) Runner {
	return func(ctx context.Context) error {
		<-ctx.Done()
		if settled != nil {
			close(settled)
		}
		return ctx.Err()
	}
}

func TestValidateOptions(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		opts Options
		code string
	}{
		{"leading dash", Options{Name: "-sneaky"}, CodeNameInvalid},
		{"leading slash", Options{Name: "/svc"}, CodeNameInvalid},
		{"control char", Options{Name: "svc\nrm"}, CodeNameInvalid},
		{"too long", Options{Name: strings.Repeat("s", MaxNameLength+1)}, CodeNameInvalid},
		{"negative timeout", Options{Name: "svc", StopTimeout: -time.Second}, CodeStopTimeoutInvalid},
		{"oversized timeout", Options{Name: "svc", StopTimeout: MaxStopTimeout + time.Second}, CodeStopTimeoutInvalid},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			err := tc.opts.Validate()
			var f *Failure
			if !errors.As(err, &f) || f.Code != tc.code {
				t.Fatalf("Validate() = %v, want code %s", err, tc.code)
			}
			if ExitCode(err) == 0 {
				t.Fatalf("ExitCode(%v) = 0, want non-zero", err)
			}
		})
	}
	if err := (Options{Name: "Crawler Monitor Worker 1.0"}).Validate(); err != nil {
		t.Fatalf("legal name rejected: %v", err)
	}
	// A plain run may carry no service name at all: the CLI is allowed to run
	// the same lifecycle without ever naming a service.
	if err := (Options{}).Validate(); err != nil {
		t.Fatalf("empty name must stay legal for a plain run: %v", err)
	}
	if err := ValidateName("ok_svc"); err != nil {
		t.Fatalf("ValidateName legal = %v", err)
	}
}

// The SCM path is the only place a name is mandatory, because the backend
// request that launched the process carries it.
func TestScmPathRequiresName(t *testing.T) {
	fake := &fakeBackend{launched: true}
	fake.install(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := Run(ctx, Options{StopTimeout: 100 * time.Millisecond}, func(context.Context) error { return nil })
	var f *Failure
	if !errors.As(err, &f) || f.Code != CodeNameInvalid {
		t.Fatalf("unnamed SCM run = %v, want %s", err, CodeNameInvalid)
	}
	if ExitCode(err) == 0 {
		t.Fatal("unnamed SCM run reported exit 0")
	}
	if len(fake.names) != 0 || fake.handler() != nil {
		t.Fatalf("backend was reached with no name: names=%v handler=%v", fake.names, fake.handler())
	}
}

func TestRunGuardsInputs(t *testing.T) {
	t.Parallel()
	fake := &fakeBackend{}
	fake.install(t)

	if err := Run(nil, testOptions("svc"), func(context.Context) error { return nil }); err == nil {
		t.Fatal("nil ctx accepted")
	} else if ExitCode(err) == 0 {
		t.Fatalf("nil ctx exit %d", ExitCode(err))
	}
	err := Run(context.Background(), testOptions("svc"), nil)
	var f *Failure
	if !errors.As(err, &f) || f.Code != CodeRunnerRequired {
		t.Fatalf("nil runner = %v, want %s", err, CodeRunnerRequired)
	}
}

func TestForegroundRunReportsNothingAndHonoursContext(t *testing.T) {
	fake := &fakeBackend{launched: false}
	fake.install(t)

	var seen []State
	var mu sync.Mutex
	opts := testOptions("svc")
	opts.Observer = func(s State) {
		mu.Lock()
		seen = append(seen, s)
		mu.Unlock()
	}

	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan struct{})
	runner := func(ctx context.Context) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	}
	done := make(chan error, 1)
	go func() { done <- Run(ctx, opts, runner) }()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("runner never started")
	}
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("clean stop returned %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not settle after cancel")
	}

	mu.Lock()
	got := append([]State(nil), seen...)
	mu.Unlock()
	want := []State{StateStartPending, StateRunning, StateStopPending, StateStopped}
	if !equalStates(got, want) {
		t.Fatalf("state stream = %v, want %v", got, want)
	}
	if len(fake.names) != 0 {
		t.Fatalf("foreground path touched backend names %v", fake.names)
	}
}

func TestForegroundRunnerErrorIsNonZero(t *testing.T) {
	fake := &fakeBackend{launched: false}
	fake.install(t)

	boom := errors.New("WORKER_AGENT_DIAL_FAILED")
	err := Run(context.Background(), testOptions("svc"), func(context.Context) error { return boom })
	var f *Failure
	if !errors.As(err, &f) {
		t.Fatalf("error = %v, want *Failure", err)
	}
	if f.Code != CodeRunnerFailed || f.State != StateStopped {
		t.Fatalf("failure = %+v", f)
	}
	if ExitCode(err) == 0 {
		t.Fatal("runner failure reported exit code 0")
	}
	// The printed form must stay the stable code; the cause is only reachable
	// through Unwrap for in-process debugging.
	if err.Error() != CodeRunnerFailed {
		t.Fatalf("Error() = %q, want the bare code %q", err.Error(), CodeRunnerFailed)
	}
	if !errors.Is(err, boom) {
		t.Fatal("cause is no longer reachable through errors.Is")
	}
}

func TestForegroundRunnerPanicIsCoded(t *testing.T) {
	fake := &fakeBackend{launched: false}
	fake.install(t)

	err := Run(context.Background(), testOptions("svc"), func(context.Context) error {
		panic("boom")
	})
	var f *Failure
	if !errors.As(err, &f) || f.Code != CodeRunnerPanicked {
		t.Fatalf("panic outcome = %v", err)
	}
	if ExitCode(err) == 0 {
		t.Fatal("panic reported exit code 0")
	}
}

// serve drives the neutral Handler the way a backend would, so the full
// START_PENDING/RUNNING/STOP_PENDING/STOPPED contract is checked without SCM.
func serve(t *testing.T, runner Runner, opts Options, cmds []Command) (*recorder, *Failure) {
	t.Helper()
	rec := &recorder{}
	c := newController(opts, runner)
	stream := make(chan Command, len(cmds)+1)
	for _, cmd := range cmds {
		stream <- cmd
	}
	f := c.Serve(context.Background(), rec.report, stream)
	return rec, f
}

func TestHandlerStopSequence(t *testing.T) {
	settled := make(chan struct{})
	rec, f := serve(t, blockingRunner(settled), testOptions("svc"), []Command{CommandStop})

	want := []State{StateStartPending, StateRunning, StateStopPending, StateStopped}
	if !equalStates(rec.snapshotStates(), want) {
		t.Fatalf("states = %v, want %v", rec.snapshotStates(), want)
	}
	if f != nil {
		t.Fatalf("clean stop failure = %+v", f)
	}
	select {
	case <-settled:
	default:
		t.Fatal("runner was not cancelled by stop")
	}
}

func TestHandlerInterrogateKeepsRunning(t *testing.T) {
	rec := &recorder{}
	c := newController(testOptions("svc"), func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	})
	stream := make(chan Command, 4)
	go func() {
		stream <- CommandInterrogate
		stream <- CommandUnknown
		stream <- CommandStop
	}()
	f := c.Serve(context.Background(), rec.report, stream)
	if f != nil {
		t.Fatalf("stop failure = %+v", f)
	}
	states := rec.snapshotStates()
	var running int
	for _, s := range states {
		if s == StateRunning {
			running++
		}
	}
	if running < 3 {
		t.Fatalf("interrogate/unknown did not re-report RUNNING: %v", states)
	}
}

func TestHandlerStopTimeoutIsBoundedAndNonZero(t *testing.T) {
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	stubborn := func(context.Context) error {
		<-release
		return errors.New("WORKER_AGENT_STUCK")
	}
	opts := Options{Name: "svc", StopTimeout: 60 * time.Millisecond}

	started := time.Now()
	rec, f := serve(t, stubborn, opts, []Command{CommandStop})
	elapsed := time.Since(started)

	if f == nil || f.Code != CodeStopTimeout {
		t.Fatalf("timeout outcome = %+v", f)
	}
	if ExitCode(f) == 0 {
		t.Fatal("stop timeout reported exit code 0")
	}
	if elapsed > 5*time.Second {
		t.Fatalf("stop wait was not bounded: %v", elapsed)
	}
	states := rec.snapshotStates()
	if states[len(states)-1] != StateStopped {
		t.Fatalf("did not land on STOPPED: %v", states)
	}
	var checkpointed bool
	for _, s := range rec.snapshotStates() {
		if s == StateStopPending {
			checkpointed = true
		}
	}
	if !checkpointed {
		t.Fatalf("no STOP_PENDING reported: %v", states)
	}
	if rec.lastReport().State != StateStopped {
		t.Fatalf("last report state = %s", rec.lastReport().State)
	}
}

func TestHandlerReportsCheckpointWhileStopping(t *testing.T) {
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	opts := Options{Name: "svc", StopTimeout: 300 * time.Millisecond}
	rec := &recorder{}
	c := newController(opts, func(context.Context) error { <-release; return errors.New("stuck") })
	stream := make(chan Command, 1)
	stream <- CommandStop
	f := c.Serve(context.Background(), rec.report, stream)
	if f == nil || f.Code != CodeStopTimeout {
		t.Fatalf("outcome = %+v", f)
	}
	var maxCheckpoint uint32
	for _, st := range rec.reports {
		if st.State == StateStopPending && st.CheckPoint > maxCheckpoint {
			maxCheckpoint = st.CheckPoint
		}
	}
	if maxCheckpoint < 2 {
		t.Fatalf("no progress checkpoints reported (max=%d)", maxCheckpoint)
	}
}

func TestHandlerAlreadyRunningGuard(t *testing.T) {
	c := newController(testOptions("svc"), func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	first := make(chan *Failure, 1)
	go func() { first <- c.Serve(ctx, nil, nil) }()

	deadline := time.Now().Add(2 * time.Second)
	for c.State() != StateRunning && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if c.State() != StateRunning {
		t.Fatalf("first Serve never reached RUNNING (state %s)", c.State())
	}
	// A second concurrent Serve must refuse instead of double-starting.
	if f := c.Serve(ctx, nil, nil); f == nil || f.Code != CodeAlreadyRunning {
		t.Fatalf("second Serve = %+v, want %s", f, CodeAlreadyRunning)
	}
	if c.State() != StateRunning {
		t.Fatalf("rejected Serve mutated state to %s", c.State())
	}

	cancel()
	select {
	case f := <-first:
		if f != nil {
			t.Fatalf("first Serve outcome = %+v", f)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first Serve did not settle")
	}
	if c.State() != StateStopped {
		t.Fatalf("final state %s", c.State())
	}
}

func TestScmPathUsesFakedBackendOnly(t *testing.T) {
	fake := &fakeBackend{launched: true}
	origDetect, origRun := detectBackendService, runBackendService
	t.Cleanup(func() { detectBackendService, runBackendService = origDetect, origRun })

	settled := make(chan struct{})
	detectBackendService = func() (bool, error) { return true, nil }
	runBackendService = func(ctx context.Context, name string, h Handler) error {
		fake.names = append(fake.names, name)
		fake.mu.Lock()
		fake.handlers = append(fake.handlers, h)
		fake.mu.Unlock()
		rec := &recorder{}
		stream := make(chan Command, 1)
		stream <- CommandStop
		f := h.Serve(ctx, rec.report, stream)
		fake.mu.Lock()
		fake.runEr = f
		fake.mu.Unlock()
		<-settled
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		time.Sleep(20 * time.Millisecond)
		close(settled)
	}()

	err := Run(ctx, testOptions("svc"), blockingRunner(nil))
	if len(fake.names) != 1 || fake.names[0] != "svc" {
		t.Fatalf("backend names = %v", fake.names)
	}
	if err != nil {
		t.Fatalf("clean SCM stop = %v", err)
	}
}

func TestScmBackendFailuresAreCoded(t *testing.T) {
	t.Run("detect failure", func(t *testing.T) {
		fake := &fakeBackend{detectEr: errors.New("scm unavailable")}
		fake.install(t)
		err := Run(context.Background(), testOptions("svc"), func(context.Context) error { return nil })
		var f *Failure
		if !errors.As(err, &f) || f.Code != CodeBackendDetectFailed {
			t.Fatalf("err = %v want %s", err, CodeBackendDetectFailed)
		}
		if ExitCode(err) == 0 {
			t.Fatal("detect failure exit 0")
		}
	})
	t.Run("run failure", func(t *testing.T) {
		fake := &fakeBackend{launched: true, runEr: errors.New("scm rejected")}
		fake.install(t)
		err := Run(context.Background(), testOptions("svc"), func(context.Context) error { return nil })
		var f *Failure
		if !errors.As(err, &f) || f.Code != CodeBackendRunFailed {
			t.Fatalf("err = %v want %s", err, CodeBackendRunFailed)
		}
		if ExitCode(err) == 0 {
			t.Fatal("run failure exit 0")
		}
	})
}

func TestOutcomeNeverReturnsTypedNil(t *testing.T) {
	if got := outcome(nil); got != nil {
		t.Fatalf("outcome(nil) = %#v", got)
	}
}

func TestExitCodesAreStable(t *testing.T) {
	t.Parallel()
	cases := map[string]int{
		CodeStopTimeout:    6,
		CodeRunnerFailed:   1,
		CodeRunnerPanicked: 1,
		CodeNameInvalid:    1,
	}
	for code, want := range cases {
		if got := ExitCode(&Failure{Code: code}); got != want {
			t.Errorf("ExitCode(%s) = %d want %d", code, got, want)
		}
	}
	if ExitCode(nil) != 0 {
		t.Error("ExitCode(nil) != 0")
	}
	if ExitCode(errors.New("foreign")) == 0 {
		t.Error("foreign error reported exit 0")
	}
}

func TestFailureMessagesCarryNoConfiguration(t *testing.T) {
	t.Parallel()
	secret := "hunter2-client-key-material"
	cause := errors.New("dial " + secret + " at /etc/crawler/agent.json")
	f := &Failure{Code: CodeRunnerFailed, State: StateRunning, Err: cause}
	// A caller that prints err.Error() (the CLI does exactly this) must never see
	// the secret, the path, or any part of the runner's own message.
	if got := f.Error(); got != CodeRunnerFailed {
		t.Fatalf("Error() = %q, want the bare stable code", got)
	}
	if strings.Contains(f.Error(), secret) || strings.Contains(f.Error(), "/etc/") {
		t.Fatalf("failure message leaked: %q", f.Error())
	}
	if !errors.Is(f, cause) {
		t.Fatal("Unwrap no longer exposes the cause for local debugging")
	}
	// A wrapped Run outcome must print the same code, not the joined text.
	wrapped := &Failure{Code: CodeRunnerFailed, State: StateStopped, Err: fmt.Errorf("wrap: %w", cause)}
	if wrapped.Error() != CodeRunnerFailed {
		t.Fatalf("wrapped Error() = %q", wrapped.Error())
	}
	if strings.Contains(wrapped.Error(), secret) {
		t.Fatalf("wrapped message leaked: %q", wrapped.Error())
	}
	if got := (&Failure{}).Error(); got == "" {
		t.Fatal("zero Failure renders empty")
	}
	if got := (&Failure{}).Error(); got != CodeRunnerFailed {
		t.Fatalf("codeless Failure Error() = %q, want %q", got, CodeRunnerFailed)
	}
	var nilFailure *Failure
	if nilFailure.Unwrap() != nil {
		t.Fatal("nil Failure unwrap must be nil")
	}
	if nilFailure.Error() != CodeOK {
		t.Fatalf("nil Failure Error() = %q", nilFailure.Error())
	}
}

// The CLI path the mainline uses: print(err.Error()) must show only a code.
func TestPrintedFailureIsStableCodeOnly(t *testing.T) {
	t.Parallel()
	secret := "PRIVATE-BLOB-should-never-be-printed"
	for _, f := range []*Failure{
		{Code: CodeStopTimeout, State: StateStopPending, Err: errors.New("runner stuck holding " + secret)},
		{Code: CodeRunnerPanicked, State: StateRunning, Err: errors.New(secret)},
		{Code: CodeBackendRunFailed, State: StateStopped, Err: errors.New(secret)},
	} {
		if strings.Contains(f.Error(), secret) {
			t.Fatalf("printed failure leaked secret: %q", f.Error())
		}
		if f.Error() != f.Code {
			t.Fatalf("Error() = %q want %q", f.Error(), f.Code)
		}
	}
}

func TestFormatStatusIsCompact(t *testing.T) {
	t.Parallel()
	line := FormatStatus(Status{State: StateStopPending, CheckPoint: 3, WaitHint: 1500 * time.Millisecond})
	if !strings.Contains(line, "state=STOP_PENDING") || !strings.Contains(line, "checkpoint=3") {
		t.Fatalf("FormatStatus = %q", line)
	}
}

func TestCommandString(t *testing.T) {
	t.Parallel()
	for cmd, want := range map[Command]string{
		CommandStop:        "STOP",
		CommandShutdown:    "SHUTDOWN",
		CommandInterrogate: "INTERROGATE",
		CommandUnknown:     "UNKNOWN",
	} {
		if got := cmd.String(); got != want {
			t.Errorf("Command(%d).String() = %s want %s", cmd, got, want)
		}
	}
}

func TestStateString(t *testing.T) {
	t.Parallel()
	if StateStopPending.String() != "STOP_PENDING" {
		t.Fatal("State.String")
	}
}

func TestClassifyTreatsParentCancelAsClean(t *testing.T) {
	c := newController(testOptions("svc"), nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if f := c.classify(ctx, ctx.Err()); f != nil {
		t.Fatalf("canceled runner reported failure: %+v", f)
	}
	if f := c.classify(context.Background(), errors.New("dial failed")); f == nil || f.Code != CodeRunnerFailed {
		t.Fatalf("real error misclassified: %+v", f)
	}
	if f := c.classify(context.Background(), nil); f != nil {
		t.Fatalf("nil error must not be a failure")
	}
	if f := c.classify(context.Background(), ErrRunnerPanicked); f == nil || f.Code != CodeRunnerPanicked {
		t.Fatalf("panic not coded: %+v", f)
	}
}
