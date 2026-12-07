package redisstream

import (
	"context"
	"reflect"
	"testing"
)

func TestSourceAckResolvedRunsXDelEvenWhenXAckReturnsZero(t *testing.T) {
	stream := &fakeStream{ackZero: true}
	source, err := NewSource(stream, DefaultStream, DefaultGroup, "gateway-01", 1, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	delivery := Delivery{
		StreamEntryID:     "1700000000000-7",
		AdmissionID:       uuid6,
		DispatchID:        uuid2,
		RunID:             uuid4,
		AttemptID:         uuid5,
		WorkerID:          "worker-01",
		FencingGeneration: 1,
		PayloadSHA256:     "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
	}
	acked, err := source.AckResolved(context.Background(), delivery, fakeResolution{resolved: true})
	if err != nil || acked {
		t.Fatalf("acked=%v err=%v want (false, nil)", acked, err)
	}
	if !reflect.DeepEqual(stream.deleted, []string{"1700000000000-7"}) {
		t.Fatalf("expected best-effort XDel on zero XACK after confirmed resolution, deleted=%v", stream.deleted)
	}
}
