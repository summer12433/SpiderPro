package controlplane

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"crawler-platform/contracts/gateway/identity"
	agentv2 "crawler-platform/contracts/gen/agent/v2"
)

type multiIntentStore struct {
	mu        sync.Mutex
	intents   []ControlIntent
	available map[string]time.Time
	delivered map[string]bool
	released  map[string]int
	bindings  map[string]AssignmentBinding
}

func (m *multiIntentStore) RequestCancel(context.Context, identity.Principal, string, string) error {
	return errors.New("unused")
}
func (m *multiIntentStore) RenewLease(context.Context, identity.Principal, string, string, int64, int) (time.Time, error) {
	return time.Time{}, errors.New("unused")
}
func (m *multiIntentStore) ReplaceExpiredDispatch(context.Context, identity.Principal, string, string, string, string, string, string, string, string, int, []byte) (ReplacementCommit, error) {
	return ReplacementCommit{}, errors.New("unused")
}

func (m *multiIntentStore) EnqueueOperatorCancelIntent(_ context.Context, _ OperatorPrincipal, dispatchID, reason string) (ControlIntent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b := m.bindings[dispatchID]
	intent := ControlIntent{
		IntentID:          "99999999-9999-4999-8999-999999999999",
		MessageID:         "88888888-8888-4888-8888-888888888888",
		RunID:             b.RunID,
		AttemptID:         b.AttemptID,
		DispatchID:        dispatchID,
		WorkerID:          b.WorkerID,
		FencingGeneration: int64(b.FencingGeneration),
		ReasonCode:        reason,
	}
	m.intents = append(m.intents, intent)
	m.available[intent.IntentID] = time.Now().Add(-time.Second)
	return intent, nil
}

func (m *multiIntentStore) ClaimNextControlIntent(_ context.Context, claim string, _ time.Duration) (ControlIntent, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	for i := range m.intents {
		it := &m.intents[i]
		if m.delivered[it.IntentID] {
			continue
		}
		if avail, ok := m.available[it.IntentID]; ok && avail.After(now) {
			continue
		}
		it.ClaimID = claim
		it.AttemptCount++
		return *it, true, nil
	}
	return ControlIntent{}, false, nil
}

func (m *multiIntentStore) ReleaseControlIntent(_ context.Context, intentID, _ string, delay time.Duration, _ string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.released[intentID]++
	if delay <= 0 {
		delay = time.Second
	}
	m.available[intentID] = time.Now().Add(delay)
	return true, nil
}

func (m *multiIntentStore) MarkControlIntentDelivered(_ context.Context, intentID, _ string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.delivered[intentID] = true
	return true, nil
}

func (m *multiIntentStore) MarkControlIntentStale(context.Context, string, string, string) (bool, error) {
	return true, nil
}

func (m *multiIntentStore) ControlBindingForIntent(_ context.Context, intent ControlIntent) (AssignmentBinding, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.bindings[intent.DispatchID], nil
}

type perWorkerDownstream struct {
	mu      sync.Mutex
	offline map[string]bool
	sent    []string
}

func (d *perWorkerDownstream) SendTask(_ context.Context, worker string, task *agentv2.MasterTaskMessage) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.offline[worker] {
		return errors.New("worker offline")
	}
	d.sent = append(d.sent, worker+":"+task.Envelope.DispatchId)
	return nil
}

func TestRequestCancelOperatorDeliversTargetBehindOfflineWorkerIntent(t *testing.T) {
	offlineDisp := "11111111-1111-4111-8111-111111111111"
	onlineDisp := "22222222-2222-4222-8222-222222222222"
	offlineIntentID := "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"

	store := &multiIntentStore{
		intents: []ControlIntent{
			{
				IntentID:          offlineIntentID,
				MessageID:         "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
				RunID:             "33333333-3333-4333-8333-333333333333",
				AttemptID:         "44444444-4444-4444-8444-444444444444",
				DispatchID:        offlineDisp,
				WorkerID:          "worker-offline",
				FencingGeneration: 1,
				ReasonCode:        "USER_CANCELLED",
			},
		},
		available: map[string]time.Time{offlineIntentID: time.Now().Add(-time.Minute)},
		delivered: map[string]bool{},
		released:  map[string]int{},
		bindings: map[string]AssignmentBinding{
			offlineDisp: {
				RunID: "33333333-3333-4333-8333-333333333333", AttemptID: "44444444-4444-4444-8444-444444444444",
				DispatchID: offlineDisp, WorkerID: "worker-offline", LeaseToken: "offline-lease-token-1234",
				FencingGeneration: 1, CreatedAt: time.Now().UTC(),
			},
			onlineDisp: {
				RunID: "55555555-5555-4555-8555-555555555555", AttemptID: "66666666-6666-4666-8666-666666666666",
				DispatchID: onlineDisp, WorkerID: "worker-online", LeaseToken: "online-lease-token-1234",
				FencingGeneration: 1, CreatedAt: time.Now().UTC(),
			},
		},
	}
	ds := &perWorkerDownstream{offline: map[string]bool{"worker-offline": true}}
	svc, err := NewWithDownstream(store, ds)
	if err != nil {
		t.Fatal(err)
	}

	err = svc.RequestCancelOperator(context.Background(), OperatorPrincipal{ID: "admin", Role: AdminRole}, onlineDisp, "USER_CANCELLED")
	if err != nil {
		t.Fatalf("online cancel blocked by older offline worker intent: %v", err)
	}
	if !store.delivered["99999999-9999-4999-8999-999999999999"] {
		t.Fatal("target online intent was not marked delivered")
	}
	if store.released[offlineIntentID] != 1 {
		t.Fatalf("expected offline intent released with backoff once, got %d", store.released[offlineIntentID])
	}
	if len(ds.sent) != 1 || ds.sent[0] != "worker-online:"+onlineDisp {
		t.Fatalf("unexpected downstream deliveries: %v", ds.sent)
	}
}

func TestLocalServerCloseDrainsActiveHandlers(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &LocalServer{
		listener: ln,
		done:     make(chan struct{}),
		ctx:      ctx,
		cancel:   cancel,
		sem:      make(chan struct{}, 2),
	}
	go s.acceptLoop()

	// Open a stalled connection that never sends bytes and verify Close()
	// cancels context, unblocks handler deadline, and returns cleanly.
	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	time.Sleep(40 * time.Millisecond)

	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("Close returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("LocalServer.Close() hung waiting for stalled handler")
	}
}
