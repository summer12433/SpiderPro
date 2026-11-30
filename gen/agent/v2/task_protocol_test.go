package agentv2

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type golden struct {
	Boundary string            `json:"boundary_sha256"`
	Wire     map[string]string `json:"wire_hex"`
}

func fixtures(t *testing.T) golden {
	t.Helper()
	_, file, _, _ := runtime.Caller(0)
	data, err := os.ReadFile(filepath.Join(filepath.Dir(file), "../../../tests/fixtures/protocol-golden.json"))
	if err != nil {
		t.Fatal(err)
	}
	var g golden
	if err := json.Unmarshal(data, &g); err != nil {
		t.Fatal(err)
	}
	return g
}

func compareWire(t *testing.T, expected string, value proto.Message) {
	t.Helper()
	wire, err := proto.MarshalOptions{Deterministic: true}.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	want, err := hex.DecodeString(expected)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(wire, want) {
		t.Fatalf("wire mismatch: got %x want %x", wire, want)
	}
}

func TestAckZeroPresenceAndPythonGolden(t *testing.T) {
	g := fixtures(t)
	zero := uint64(0)
	compareWire(t, g.Wire["ack_zero"], &DurableAck{Stream: StreamKind_STDOUT, AckThrough: &zero, BoundarySha256: g.Boundary})
	compareWire(t, g.Wire["ack_absent"], &DurableAck{Stream: StreamKind_STDOUT, BoundarySha256: g.Boundary})
	for name, present := range map[string]bool{"ack_zero": true, "ack_absent": false} {
		wire, _ := hex.DecodeString(g.Wire[name])
		var ack DurableAck
		if err := proto.Unmarshal(wire, &ack); err != nil {
			t.Fatal(err)
		}
		if (ack.AckThrough != nil) != present {
			t.Fatal("cursor presence lost")
		}
		compareWire(t, g.Wire[name], &ack)
	}
}

func TestTerminalZeroExitIsNotMissing(t *testing.T) {
	g := fixtures(t)
	zero := int64(0)
	compareWire(t, g.Wire["success_zero"], &TerminalReport{Status: TerminalStatus_SUCCEEDED, ExitCode: &zero})
	compareWire(t, g.Wire["success_absent"], &TerminalReport{Status: TerminalStatus_SUCCEEDED})
	windowsExit := int64(0xC000013A)
	compareWire(t, g.Wire["windows_failure"], &TerminalReport{Status: TerminalStatus_FAILED, ExitCode: &windowsExit, Failure: FailureKind_EXECUTION_FAILURE})
}

func TestEnvelopeIndependentConstructionMatchesPython(t *testing.T) {
	g := fixtures(t)
	generation := uint64(1)
	envelope := &TaskEnvelope{
		ProtocolVersion: "crawler.agent.v2", MessageId: "00000000-0000-4000-8000-000000000004",
		RunId: "00000000-0000-4000-8000-000000000001", AttemptId: "00000000-0000-4000-8000-000000000002",
		DispatchId: "00000000-0000-4000-8000-000000000003", WorkerId: "fixture-worker",
		LeaseToken: "fixture-only-not-a-credential", FencingGeneration: &generation,
		CreatedAt: timestamppb.New(time.Date(2026, 10, 23, 12, 0, 0, 0, time.UTC)),
	}
	compareWire(t, g.Wire["envelope"], envelope)
	var parsed TaskEnvelope
	wire, _ := hex.DecodeString(g.Wire["envelope"])
	if err := proto.Unmarshal(wire, &parsed); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(envelope, &parsed) {
		t.Fatal("cross-language envelope mismatch")
	}
}

func TestRecordZeroAndDescriptorIdentity(t *testing.T) {
	g := fixtures(t)
	zero := uint64(0)
	compareWire(t, g.Wire["record_zero"], &StreamRecord{Seq: &zero, Data: []byte("hello\n"), Sha256: g.Boundary})
	if File_crawler_agent_v2_task_protocol_proto.Package() != "crawler.agent.v2" {
		t.Fatal("wrong package")
	}
	if (&DurableAck{}).ProtoReflect().Descriptor().Fields().ByName("ack_through").HasPresence() != true {
		t.Fatal("ACK cursor must preserve presence")
	}
}
