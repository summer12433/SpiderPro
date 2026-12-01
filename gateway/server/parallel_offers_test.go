package server

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"
	"time"

	"crawler-platform/contracts/gateway/identity"
	agentv2 "crawler-platform/contracts/gen/agent/v2"
	gw "crawler-platform/contracts/gen/gateway/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func uniqueOffer(t *testing.T, worker, dispatchID, runID, attemptID, msgID string) *agentv2.MasterTaskMessage {
	t.Helper()
	o := offer(t, worker)
	o.Envelope.DispatchId = dispatchID
	o.Envelope.RunId = runID
	o.Envelope.AttemptId = attemptID
	o.Envelope.MessageId = msgID
	return o
}

func terminalFrame(o *agentv2.MasterTaskMessage, msgID string) *gw.WorkerFrame {
	e := proto.Clone(o.Envelope).(*agentv2.TaskEnvelope)
	e.MessageId = msgID
	e.CreatedAt = timestamppb.Now()
	return &gw.WorkerFrame{Body: &gw.WorkerFrame_Task{Task: &agentv2.WorkerTaskMessage{
		Envelope: e,
		Body: &agentv2.WorkerTaskMessage_TerminalReport{
			TerminalReport: &agentv2.TerminalReport{
				Status:   agentv2.TerminalStatus_SUCCEEDED,
				ExitCode: proto.Int64(0),
			},
		},
	}}}
}

func TestGatewayLimitsValidateMaxConcurrentOffersBounds(t *testing.T) {
	ca, caKey, pool := testCA(t)
	cert := testCert(t, ca, caKey, "", true)
	wcert := testCert(t, ca, caKey, "worker-01", false)
	sum := sha256.Sum256(wcert.Certificate[0])
	auth, err := identity.NewAuthenticator("workers.example.invalid", map[string][]string{
		"worker-01": {hex.EncodeToString(sum[:])},
	})
	if err != nil {
		t.Fatal(err)
	}
	b := newBackend()
	for _, bad := range []int{-1, maxAllowedConcurrentOffers + 1} {
		lim := testLimits()
		lim.MaxConcurrentOffers = bad
		if _, err := NewServer(auth, cert, pool, b, lim); err == nil {
			t.Fatalf("expected invalid MaxConcurrentOffers=%d to be rejected", bad)
		}
	}
	lim := testLimits()
	lim.MaxConcurrentOffers = 4
	if _, err := NewServer(auth, cert, pool, b, lim); err != nil {
		t.Fatalf("expected valid MaxConcurrentOffers=4 to pass, got %v", err)
	}
}

func TestGatewayDispatchesMultipleConcurrentOffersAndReleasesOutOfOrder(t *testing.T) {
	b := newBackend()
	lim := testLimits()
	lim.MaxConcurrentOffers = 2
	h := newHarness(t, b, lim)
	s := h.stream(t, "worker-01")
	hello(t, s, "worker-01")

	o1 := uniqueOffer(t, "worker-01",
		"11111111-1111-4111-8111-111111111101",
		"21111111-1111-4111-8111-111111111101",
		"31111111-1111-4111-8111-111111111101",
		"41111111-1111-4111-8111-111111111101",
	)
	o2 := uniqueOffer(t, "worker-01",
		"11111111-1111-4111-8111-111111111102",
		"21111111-1111-4111-8111-111111111102",
		"31111111-1111-4111-8111-111111111102",
		"41111111-1111-4111-8111-111111111102",
	)
	o3 := uniqueOffer(t, "worker-01",
		"11111111-1111-4111-8111-111111111103",
		"21111111-1111-4111-8111-111111111103",
		"31111111-1111-4111-8111-111111111103",
		"41111111-1111-4111-8111-111111111103",
	)
	b.queues["worker-01"] <- o1
	b.queues["worker-01"] <- o2
	b.queues["worker-01"] <- o3

	// Both o1 and o2 must arrive BEFORE either sends TerminalReport.
	got1, err := s.Recv()
	if err != nil || got1.GetTask().GetTaskOffer() == nil || got1.GetTask().Envelope.DispatchId != o1.Envelope.DispatchId {
		t.Fatalf("expected offer 1, got frame=%v err=%v", got1, err)
	}
	got2, err := s.Recv()
	if err != nil || got2.GetTask().GetTaskOffer() == nil || got2.GetTask().Envelope.DispatchId != o2.Envelope.DispatchId {
		t.Fatalf("expected offer 2 concurrently before offer 1 finished, got frame=%v err=%v", got2, err)
	}

	// Offer 3 must NOT arrive yet while 2 slots are occupied.
	recv3 := make(chan *gw.MasterFrame, 1)
	recvErr := make(chan error, 1)
	go func() {
		f, e := s.Recv()
		if e != nil {
			recvErr <- e
			return
		}
		recv3 <- f
	}()
	select {
	case f := <-recv3:
		t.Fatalf("offer 3 arrived before any concurrent slot freed: %v", f)
	case e := <-recvErr:
		t.Fatalf("unexpected recv error while waiting for slot bound: %v", e)
	case <-time.After(120 * time.Millisecond):
	}

	// Finish o2 OUT-OF-ORDER (while o1 is still running): must commit o2 and immediately unlock o3.
	if err := s.Send(terminalFrame(o2, "51111111-1111-4111-8111-111111111102")); err != nil {
		t.Fatalf("send terminal o2 failed: %v", err)
	}
	var gotTerm2, gotOffer3 bool
	for !(gotTerm2 && gotOffer3) {
		var f *gw.MasterFrame
		if recv3 != nil {
			select {
			case f = <-recv3:
				recv3 = nil
			case e := <-recvErr:
				t.Fatalf("recv failed: %v", e)
			case <-time.After(3 * time.Second):
				t.Fatal("timed out waiting for TerminalCommitted(o2) and Offer(o3)")
			}
		} else {
			f, err = s.Recv()
			if err != nil {
				t.Fatalf("recv failed: %v", err)
			}
		}
		switch {
		case f.GetTask().GetTerminalCommitted() != nil && f.GetTask().Envelope.DispatchId == o2.Envelope.DispatchId:
			gotTerm2 = true
		case f.GetTask().GetTaskOffer() != nil && f.GetTask().Envelope.DispatchId == o3.Envelope.DispatchId:
			gotOffer3 = true
		default:
			t.Fatalf("unexpected frame: %v", f)
		}
	}
}
