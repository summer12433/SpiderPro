package controlplane

import (
	"context"
	"errors"
	"testing"
	"time"

	"crawler-platform/contracts/gateway/identity"
	agentv2 "crawler-platform/contracts/gen/agent/v2"
)

type fakeBackend struct {
	principal identity.Principal
	operator  OperatorPrincipal
	called    string
}

func (*fakeBackend) ControlBinding(_ context.Context, _ identity.Principal, _ string) (AssignmentBinding, error) {
	return AssignmentBinding{
		RunID: "11111111-1111-4111-8111-111111111111", AttemptID: "22222222-2222-4222-8222-222222222222",
		DispatchID: "33333333-3333-4333-8333-333333333333", WorkerID: "worker-01",
		LeaseToken: "control-plane-synthetic-lease", FencingGeneration: 1, CreatedAt: time.Unix(123, 0),
	}, nil
}

type fakeDownstream struct {
	task *agentv2.MasterTaskMessage
	err  error
}

func (d *fakeDownstream) SendTask(_ context.Context, _ string, task *agentv2.MasterTaskMessage) error {
	d.task = task
	return d.err
}

func (f *fakeBackend) RequestCancel(_ context.Context, p identity.Principal, _, _ string) error {
	f.called, f.principal = "cancel", p
	return nil
}

func (f *fakeBackend) RequestCancelOperator(_ context.Context, p OperatorPrincipal, _, _ string) error {
	f.called, f.operator = "operator-cancel", p
	return nil
}

func (*fakeBackend) ControlBindingOperator(_ context.Context, _ OperatorPrincipal, _ string) (AssignmentBinding, error) {
	return AssignmentBinding{
		RunID: "11111111-1111-4111-8111-111111111111", AttemptID: "22222222-2222-4222-8222-222222222222",
		DispatchID: "33333333-3333-4333-8333-333333333333", WorkerID: "worker-01",
		LeaseToken: "control-plane-synthetic-lease", FencingGeneration: 1, CreatedAt: time.Unix(123, 0),
	}, nil
}

func (f *fakeBackend) RenewLease(_ context.Context, p identity.Principal, _, _ string, _ int64, _ int) (time.Time, error) {
	f.called, f.principal = "renew", p
	return time.Unix(123, 0), nil
}

func (f *fakeBackend) ReplaceExpiredDispatch(_ context.Context, p identity.Principal, _, _, _, _, _, _, _, _ string, _ int, _ []byte) (ReplacementCommit, error) {
	f.called, f.principal = "replace", p
	return ReplacementCommit{Generation: 2, DispatchID: "new-dispatch"}, nil
}

func TestServiceDelegatesAllDurableControls(t *testing.T) {
	fake := &fakeBackend{}
	service, err := New(fake)
	if err != nil {
		t.Fatal(err)
	}
	principal := identity.Principal{WorkerID: "worker-01"}
	if err := service.RequestCancel(context.Background(), principal, "dispatch", "USER_CANCELLED"); err != nil || fake.called != "cancel" {
		t.Fatalf("cancel called=%s err=%v", fake.called, err)
	}
	if expires, err := service.RenewLease(context.Background(), principal, "dispatch", "digest", 1, 60); err != nil || expires.Unix() != 123 || fake.called != "renew" {
		t.Fatalf("renew called=%s expires=%v err=%v", fake.called, expires, err)
	}
	result, err := service.ReplaceExpiredDispatch(context.Background(), principal, "old", "loss", "admission", "attempt", "dispatch", "message", "idem", "lease", 60, []byte(`{}`))
	if err != nil || result.Generation != 2 || result.DispatchID != "new-dispatch" || fake.called != "replace" {
		t.Fatalf("replace called=%s result=%+v err=%v", fake.called, result, err)
	}
}

func TestServiceRejectsMissingBackend(t *testing.T) {
	if _, err := New(nil); err == nil {
		t.Fatal("nil backend accepted")
	}
	var service *Service
	if err := service.RequestCancel(context.Background(), identity.Principal{}, "", ""); err == nil {
		t.Fatal("nil service accepted")
	}
}

func TestServiceSendsDownstreamOnlyAfterDurableControlReturns(t *testing.T) {
	fake := &fakeBackend{}
	downstream := &fakeDownstream{}
	service, err := NewWithDownstream(fake, downstream)
	if err != nil {
		t.Fatal(err)
	}
	principal := identity.Principal{WorkerID: "worker-01"}
	if err := service.RequestCancel(context.Background(), principal, "33333333-3333-4333-8333-333333333333", "USER_CANCELLED"); err != nil {
		t.Fatal(err)
	}
	if downstream.task == nil || downstream.task.GetCancelTask() == nil || downstream.task.GetCancelTask().ReasonCode != "USER_CANCELLED" {
		t.Fatalf("missing downstream cancel task: %v", downstream.task)
	}
	if downstream.task.Envelope.WorkerId != principal.WorkerID || downstream.task.Envelope.LeaseToken == "" {
		t.Fatalf("downstream envelope binding invalid: %v", downstream.task.Envelope)
	}
	if _, err := service.RenewLease(context.Background(), principal, "33333333-3333-4333-8333-333333333333", "digest", 1, 30); err != nil {
		t.Fatal(err)
	}
	if downstream.task.GetLeaseRenew() == nil || downstream.task.GetLeaseRenew().LeaseSeconds != 30 {
		t.Fatalf("missing downstream renew task: %v", downstream.task)
	}
}

func TestServiceOperatorCancelUsesIndependentPrincipalAndBoundDownstream(t *testing.T) {
	fake := &fakeBackend{}
	downstream := &fakeDownstream{}
	service, err := NewWithDownstream(fake, downstream)
	if err != nil {
		t.Fatal(err)
	}
	principal := OperatorPrincipal{ID: "uid:1001", Role: OperatorRole, UID: 1001, GID: 1001}
	if err := service.RequestCancelOperator(context.Background(), principal,
		"33333333-3333-4333-8333-333333333333", "USER_CANCELLED"); err != nil {
		t.Fatal(err)
	}
	if fake.called != "operator-cancel" || fake.operator != principal {
		t.Fatalf("operator principal not persisted: called=%s principal=%+v", fake.called, fake.operator)
	}
	if downstream.task == nil || downstream.task.GetCancelTask() == nil || downstream.task.Envelope.WorkerId != "worker-01" {
		t.Fatalf("missing bound downstream task: %v", downstream.task)
	}
}

func TestOperatorPolicyHasNoImplicitRootOrCurrentUserGrant(t *testing.T) {
	policy := OperatorPolicy{}
	if _, err := policy.Principal(PeerCredentials{UID: 0, GID: 0}); err == nil {
		t.Fatal("empty operator policy implicitly granted root")
	}
	principal, err := (OperatorPolicy{OperatorUIDs: []uint32{1001}}).Principal(PeerCredentials{UID: 1001, GID: 1002})
	if err != nil || principal.ID != "uid:1001" || principal.Role != OperatorRole {
		t.Fatalf("operator policy result=%+v err=%v", principal, err)
	}
	admin, err := (OperatorPolicy{OperatorUIDs: []uint32{1001}, AdminUIDs: []uint32{1001}}).Principal(PeerCredentials{UID: 1001})
	if err != nil || admin.Role != AdminRole {
		t.Fatalf("admin precedence result=%+v err=%v", admin, err)
	}
}

type retryStore struct {
	intent     ControlIntent
	claimed    bool
	released   bool
	delivered  bool
	staled     bool
	lastTaskID string
	lastDelay  time.Duration
	bind       AssignmentBinding
	downstream *fakeDownstream
}

func (r *retryStore) RequestCancel(_ context.Context, _ identity.Principal, _, _ string) error {
	return errors.New("not used")
}
func (r *retryStore) RenewLease(_ context.Context, _ identity.Principal, _, _ string, _ int64, _ int) (time.Time, error) {
	return time.Time{}, errors.New("not used")
}
func (r *retryStore) ReplaceExpiredDispatch(_ context.Context, _ identity.Principal, _, _, _, _, _, _, _, _ string, _ int, _ []byte) (ReplacementCommit, error) {
	return ReplacementCommit{}, errors.New("not used")
}
func (r *retryStore) EnqueueOperatorCancelIntent(_ context.Context, _ OperatorPrincipal, _, _ string) (ControlIntent, error) {
	return r.intent, nil
}
func (r *retryStore) ClaimNextControlIntent(_ context.Context, claim string, _ time.Duration) (ControlIntent, bool, error) {
	if r.claimed {
		return ControlIntent{}, false, nil
	}
	r.claimed = true
	r.intent.ClaimID = claim
	r.intent.AttemptCount++
	return r.intent, true, nil
}
func (r *retryStore) ReleaseControlIntent(_ context.Context, intentID, claim string, delay time.Duration, _ string) (bool, error) {
	if intentID != r.intent.IntentID || claim != r.intent.ClaimID {
		return false, errors.New("claim mismatch")
	}
	r.released = true
	r.lastDelay = delay
	r.claimed = false
	return true, nil
}
func (r *retryStore) MarkControlIntentDelivered(_ context.Context, intentID, claim string) (bool, error) {
	if intentID != r.intent.IntentID || claim != r.intent.ClaimID {
		return false, errors.New("claim mismatch")
	}
	r.delivered = true
	return true, nil
}
func (r *retryStore) MarkControlIntentStale(_ context.Context, intentID, claim, _ string) (bool, error) {
	if intentID != r.intent.IntentID || claim != r.intent.ClaimID {
		return false, errors.New("claim mismatch")
	}
	r.staled = true
	return true, nil
}
func (r *retryStore) ControlBindingForIntent(_ context.Context, intent ControlIntent) (AssignmentBinding, error) {
	if intent.IntentID != r.intent.IntentID {
		return AssignmentBinding{}, errors.New("intent mismatch")
	}
	return r.bind, nil
}

func TestRetryOnceReusesStableMessageIDAndMarksDelivered(t *testing.T) {
	store := &retryStore{
		intent: ControlIntent{IntentID: "11111111-1111-4111-8111-111111111111", MessageID: "22222222-2222-4222-8222-222222222222", ReasonCode: "USER_CANCELLED"},
		bind:   AssignmentBinding{RunID: "33333333-3333-4333-8333-333333333333", AttemptID: "44444444-4444-4444-8444-444444444444", DispatchID: "55555555-5555-4555-8555-555555555555", WorkerID: "worker-01", LeaseToken: "stable-control-lease-token", FencingGeneration: 1, CreatedAt: time.Unix(123, 0)},
	}
	downstream := &fakeDownstream{}
	service, err := NewWithDownstream(store, downstream)
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := service.RetryOnce(context.Background(), 30*time.Second, time.Second)
	if err != nil || !claimed || !store.delivered {
		t.Fatalf("claimed=%v delivered=%v err=%v", claimed, store.delivered, err)
	}
	if downstream.task == nil || downstream.task.Envelope.MessageId != store.intent.MessageID || downstream.task.GetCancelTask() == nil {
		t.Fatalf("retry task=%v", downstream.task)
	}
}

func TestRetryOnceReleasesOnDownstreamFailure(t *testing.T) {
	store := &retryStore{
		intent: ControlIntent{IntentID: "11111111-1111-4111-8111-111111111111", MessageID: "22222222-2222-4222-8222-222222222222", ReasonCode: "USER_CANCELLED"},
		bind:   AssignmentBinding{RunID: "33333333-3333-4333-8333-333333333333", AttemptID: "44444444-4444-4444-8444-444444444444", DispatchID: "55555555-5555-4555-8555-555555555555", WorkerID: "worker-01", LeaseToken: "stable-control-lease-token", FencingGeneration: 1, CreatedAt: time.Unix(123, 0)},
	}
	downstream := &fakeDownstream{err: errors.New("send failed")}
	service, err := NewWithDownstream(store, downstream)
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := service.RetryOnce(context.Background(), 30*time.Second, time.Second)
	if !claimed || err == nil || !store.released || store.delivered {
		t.Fatalf("claimed=%v err=%v released=%v delivered=%v", claimed, err, store.released, store.delivered)
	}
	if store.lastDelay != time.Second {
		t.Fatalf("first failure delay=%v want 1s", store.lastDelay)
	}
}

func TestRetryOnceAppliesBoundedExponentialBackoffOnRepeatedFailure(t *testing.T) {
	if got := controlRetryDelay(5*time.Second, 1); got != 5*time.Second {
		t.Fatalf("attempt 1 delay=%v want 5s", got)
	}
	if got := controlRetryDelay(5*time.Second, 2); got != 10*time.Second {
		t.Fatalf("attempt 2 delay=%v want 10s", got)
	}
	if got := controlRetryDelay(5*time.Second, 3); got != 20*time.Second {
		t.Fatalf("attempt 3 delay=%v want 20s", got)
	}
	if got := controlRetryDelay(5*time.Second, 4); got != 40*time.Second {
		t.Fatalf("attempt 4 delay=%v want 40s", got)
	}
	if got := controlRetryDelay(5*time.Second, 5); got != 60*time.Second {
		t.Fatalf("attempt 5 delay=%v want 60s cap", got)
	}
	if got := controlRetryDelay(0, 5); got != 0 {
		t.Fatalf("zero base delay=%v want 0", got)
	}

	store := &retryStore{
		intent: ControlIntent{IntentID: "11111111-1111-4111-8111-111111111111", MessageID: "22222222-2222-4222-8222-222222222222", ReasonCode: "USER_CANCELLED"},
		bind:   AssignmentBinding{RunID: "33333333-3333-4333-8333-333333333333", AttemptID: "44444444-4444-4444-8444-444444444444", DispatchID: "55555555-5555-4555-8555-555555555555", WorkerID: "worker-01", LeaseToken: "stable-control-lease-token", FencingGeneration: 1, CreatedAt: time.Unix(123, 0)},
	}
	downstream := &fakeDownstream{err: errors.New("send failed")}
	service, err := NewWithDownstream(store, downstream)
	if err != nil {
		t.Fatal(err)
	}
	wantDelays := []time.Duration{5 * time.Second, 10 * time.Second, 20 * time.Second, 40 * time.Second, 60 * time.Second, 60 * time.Second}
	for i, want := range wantDelays {
		claimed, retryErr := service.RetryOnce(context.Background(), 30*time.Second, 5*time.Second)
		if !claimed || retryErr == nil || store.lastDelay != want {
			t.Fatalf("attempt %d: claimed=%v err=%v delay=%v want %v", i+1, claimed, retryErr, store.lastDelay, want)
		}
	}
}
