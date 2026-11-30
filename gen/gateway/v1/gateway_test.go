package gatewayv1

import (
	"encoding/hex"
	"encoding/json"
	"os"
	"testing"

	agentv2 "crawler-platform/contracts/gen/agent/v2"
	"google.golang.org/protobuf/proto"
)

func TestPythonGoGatewayWireGoldens(t *testing.T) {
	load := func(path string) map[string]string {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal("wire fixture missing")
		}
		var value struct {
			WireHex map[string]string `json:"wire_hex"`
		}
		if json.Unmarshal(raw, &value) != nil {
			t.Fatal("wire fixture invalid")
		}
		return value.WireHex
	}
	frozen := load("../../../tests/fixtures/protocol-golden.json")
	envelopeBytes, err := hex.DecodeString(frozen["envelope"])
	if err != nil {
		t.Fatal("frozen envelope invalid")
	}
	e := &agentv2.TaskEnvelope{}
	if proto.Unmarshal(envelopeBytes, e) != nil {
		t.Fatal("frozen envelope unreadable")
	}
	messages := map[string]proto.Message{
		"worker_hello":       &WorkerFrame{Body: &WorkerFrame_Hello{Hello: &WorkerHello{ProtocolVersion: "crawler.gateway.v1", WorkerId: "fixture-worker"}}},
		"master_hello":       &MasterFrame{Body: &MasterFrame_Hello{Hello: &MasterHello{ProtocolVersion: "crawler.gateway.v1", WorkerId: "fixture-worker", ConnectionId: "00000000-0000-4000-8000-000000000009"}}},
		"heartbeat_zero":     &WorkerFrame{Body: &WorkerFrame_Heartbeat{Heartbeat: &Heartbeat{Seq: proto.Uint64(0)}}},
		"heartbeat_absent":   &WorkerFrame{Body: &WorkerFrame_Heartbeat{Heartbeat: &Heartbeat{}}},
		"heartbeat_ack_zero": &MasterFrame{Body: &MasterFrame_HeartbeatAck{HeartbeatAck: &HeartbeatAck{Seq: proto.Uint64(0)}}},
		"accepted_task":      &WorkerFrame{Body: &WorkerFrame_Task{Task: &agentv2.WorkerTaskMessage{Envelope: e, Body: &agentv2.WorkerTaskMessage_TaskAccepted{TaskAccepted: &agentv2.TaskAccepted{WorkerId: "fixture-worker"}}}}},
		"accepted_committed": &MasterFrame{Body: &MasterFrame_AcceptedCommitted{AcceptedCommitted: &AcceptedCommitted{ReportMessageId: e.MessageId, DispatchId: e.DispatchId, RunId: e.RunId, AttemptId: e.AttemptId, FencingGeneration: 1, Duplicate: true}}},
	}
	want := load("../../../tests/fixtures/gateway-golden.json")
	if len(want) != len(messages) {
		t.Fatal("fixture set mismatch")
	}
	for name, message := range messages {
		raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(message)
		if err != nil || hex.EncodeToString(raw) != want[name] {
			t.Errorf("wire mismatch: %s", name)
		}
	}
}
