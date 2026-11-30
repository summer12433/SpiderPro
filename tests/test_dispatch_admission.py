"""Pure input guards for the controlled S2 dispatch admission entry point."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock

import psycopg
from psycopg import pq

CODE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CODE / "src"))
from crawler_storage.dispatch import DispatchStoreError, PsycopgDispatchStore


class DispatchAdmissionValidationTests(unittest.TestCase):
    def setUp(self):
        self.connection = MagicMock(spec=psycopg.Connection)
        self.connection.closed = self.connection.broken = False
        self.connection.cursor_factory = psycopg.Cursor
        self.connection.info = SimpleNamespace(
            transaction_status=pq.TransactionStatus.IDLE,
            pipeline_status=pq.PipelineStatus.OFF,
        )
        self.store = PsycopgDispatchStore(self.connection)
        self.transaction = MagicMock(side_effect=AssertionError("invalid input reached database"))
        self.store._adapter.transaction = self.transaction

    def reject(self, code, **kwargs):
        with self.assertRaises(DispatchStoreError) as raised:
            self.store.commit_dispatch_admission(**kwargs)
        self.assertEqual(raised.exception.code, code)
        self.transaction.assert_not_called()

    def kwargs(self):
        now = datetime.now(timezone.utc)
        return dict(
            admission_id="00000000-0000-4000-8000-000000000001",
            run_id="00000000-0000-4000-8000-000000000002",
            project_version_id="project@1",
            attempt_id="00000000-0000-4000-8000-000000000003",
            dispatch_id="00000000-0000-4000-8000-000000000004",
            message_id="00000000-0000-4000-8000-000000000005",
            worker_id="worker-01",
            idempotency_key="run-once-1",
            lease_token="synthetic-admission-token",
            lease_seconds=60,
            task_payload={"schema": "crawler.task.v2", "created_at": now.isoformat()},
        )

    def test_bad_ids_are_rejected_before_transaction(self):
        values = self.kwargs()
        values["admission_id"] = "bad"
        self.reject("DISPATCH_ADMISSION_ID_INVALID", **values)

    def test_bad_idempotency_and_lease_are_rejected_before_transaction(self):
        values = self.kwargs()
        values["idempotency_key"] = "bad key"
        self.reject("DISPATCH_ADMISSION_INVALID", **values)
        values = self.kwargs()
        values["lease_seconds"] = 0
        self.reject("DISPATCH_ADMISSION_INVALID", **values)

    def test_bad_worker_and_payload_are_rejected_before_transaction(self):
        values = self.kwargs()
        values["worker_id"] = "../worker"
        self.reject("DISPATCH_ADMISSION_INVALID", **values)
        values = self.kwargs()
        values["task_payload"] = []
        self.reject("DISPATCH_ADMISSION_INVALID", **values)


if __name__ == "__main__":
    unittest.main(verbosity=2)
