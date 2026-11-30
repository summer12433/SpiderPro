package agent

import (
	"context"
	"fmt"
	"testing"

	v2 "crawler-platform/contracts/gen/agent/v2"
	"google.golang.org/protobuf/proto"
)

func eventJSON(o *v2.MasterTaskMessage, eventID string, seq uint64) []byte {
	return []byte(fmt.Sprintf(`{"run_id":%q,"attempt_id":%q,"event_id":%q,"seq":%d,"kind":"item_succeeded"}`,
		o.Envelope.RunId, o.Envelope.AttemptId, eventID, seq))
}

func TestLiveEventPersistsAndAcksItsOwnStreamPrefix(t *testing.T) {
	j, path := openTestJournal(t)
	o := testOffer()
	journalAdmit(t, j, o)
	liveStart(t, j, o)
	eventID := "55555555-5555-4555-8555-555555555555"
	m := liveAppend(t, j, o, v2.StreamKind_EVENT, eventJSON(o, eventID, 0))
	record := m.GetDataBatch().Records[0]
	if m.GetDataBatch().Stream != v2.StreamKind_EVENT || record.GetEventId() != eventID || record.GetSeq() != 0 {
		t.Fatalf("event identity drifted: %#v", m.GetDataBatch())
	}
	if err := j.recordSent(context.Background(), o.Envelope.DispatchId, m.Envelope.MessageId); err != nil {
		t.Fatal(err)
	}
	if err := j.ackData(context.Background(), o.Envelope.DispatchId, &v2.DurableAck{
		Stream: v2.StreamKind_EVENT, AckThrough: proto.Uint64(0), BoundarySha256: record.Sha256,
	}); err != nil {
		t.Fatal(err)
	}
	stored := spoolRecord(t, j, o.Envelope.DispatchId)
	frame := spoolFrame(stored.Data[0]).Records[0]
	if !stored.Data[0].Acked || len(frame.Data) != 0 || frame.GetEventId() != eventID {
		t.Fatalf("event ACK cropped identity or failed to mark frame: %#v", stored.Data[0])
	}
	_ = j.Close()
	reopened, err := OpenJournal(path, "worker-01")
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if got := spoolFrame(spoolRecord(t, reopened, o.Envelope.DispatchId).Data[0]).Records[0].GetEventId(); got != eventID {
		t.Fatalf("reopened event id=%q want %q", got, eventID)
	}
}

func TestLiveEventRequiresBoundJSONIdentity(t *testing.T) {
	j, _ := openTestJournal(t)
	o := testOffer()
	journalAdmit(t, j, o)
	liveStart(t, j, o)
	for _, data := range [][]byte{
		eventJSON(o, "55555555-5555-4555-8555-555555555555", 1),
		eventJSON(o, "not-a-uuid", 0),
		[]byte(`{"run_id":"different","attempt_id":"33333333-3333-4333-8333-333333333333","event_id":"55555555-5555-4555-8555-555555555555","seq":0}`),
	} {
		if got := liveErrAppend(j, o, v2.StreamKind_EVENT, data); got != "WORKER_EVENT_RECORD_INVALID" {
			t.Fatalf("invalid event accepted: %s", got)
		}
	}
}
