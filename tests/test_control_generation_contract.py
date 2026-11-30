"""Forward control contract checks; frozen v2/v1 bytes remain separate."""
import hashlib
from pathlib import Path
import sys
import unittest

CODE=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(CODE/"src"))
from crawler.control.v1 import execution_control_pb2 as control
from crawler.agent.v2 import task_protocol_pb2 as task

class ControlContractTests(unittest.TestCase):
    def test_independent_service_has_no_offer_or_durable_log_ack(self):
        service=control.DESCRIPTOR.services_by_name["ExecutionControl"]
        self.assertEqual([m.name for m in service.methods],["Bind","Confirm"])
        names={f.name for f in control.BindResponse.DESCRIPTOR.fields}
        self.assertNotIn("task_offer",names)
        self.assertNotIn("task_json",names)
        self.assertNotIn("durable_ack",names)

    def test_receipt_does_not_carry_plain_lease_token(self):
        fields={f.name for f in control.BindRequest.DESCRIPTOR.fields}
        self.assertIn("token_sha256",fields)
        self.assertNotIn("lease_token",fields)
        self.assertEqual(control.ControlReceipt.DESCRIPTOR.fields_by_name["binding"].message_type.full_name,"crawler.control.v1.BindRequest")

    def test_frozen_worker_oneof_did_not_gain_control_ack(self):
        self.assertEqual({f.name for f in task.WorkerTaskMessage.DESCRIPTOR.oneofs_by_name["body"].fields},
                         {"task_accepted","task_started","data_batch","terminal_report"})
        for path,sha in {"proto/crawler/agent/v2/task_protocol.proto":"58b6cb568274cbddb3881a148e1222c43864c206dbae1eeb6598982420a61c35",
                         "proto/crawler/gateway/v1/gateway.proto":"a90d58b2dec1e999281a4526f861808df23863763c55a12801f7f250fa78df21"}.items():
            self.assertEqual(hashlib.sha256((CODE/path).read_bytes()).hexdigest(),sha)

    def test_receipt_roundtrip_preserves_independent_commit(self):
        message=control.ControlReceipt(binding=control.BindRequest(worker_id="worker-01",fencing_generation=2),control_message_id="stable-id",kind=control.CANCEL,status=control.APPLIED)
        self.assertEqual(control.ControlReceipt.FromString(message.SerializeToString()),message)

if __name__=="__main__":unittest.main()
