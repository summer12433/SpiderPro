"""Storage API validation. SQL execution is covered by the isolated PG17 harness."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

CODE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CODE / "src"))
import psycopg
from psycopg import pq
from crawler_storage.dispatch import DispatchStoreError, PsycopgDispatchStore, RelayMessage


class DispatchStoreValidationTests(unittest.TestCase):
    def setUp(self):
        self.connection = MagicMock(spec=psycopg.Connection)
        self.connection.closed = self.connection.broken = False
        self.connection.cursor_factory = psycopg.Cursor
        self.connection.info = SimpleNamespace(
            transaction_status=pq.TransactionStatus.IDLE,
            pipeline_status=pq.PipelineStatus.OFF,
        )
        self.store = PsycopgDispatchStore(self.connection)

    def reject(self, code, callback):
        with self.assertRaises(DispatchStoreError) as raised:
            callback()
        self.assertEqual(raised.exception.code, code)

    def test_constructor_uses_only_a_supplied_connection(self):
        with patch("psycopg.connect", side_effect=AssertionError("no connection factory")) as connect:
            PsycopgDispatchStore(self.connection)
            connect.assert_not_called()
        self.reject("DISPATCH_CONNECTION_INVALID", lambda: PsycopgDispatchStore(object()))

    def test_registration_input_validation_fails_before_database_transaction(self):
        transaction = MagicMock(side_effect=AssertionError("no transaction expected"))
        self.store._adapter.transaction = transaction
        now = datetime.now(timezone.utc)
        for kwargs, code in (
            (dict(worker_id="../worker", trust_domain="workers.example.invalid", certificate_sha256="a" * 64,
                  not_before=now - timedelta(minutes=1), not_after=now + timedelta(minutes=1), actor_id="operator"),
             "IDENTITY_WORKER_ID_INVALID"),
            (dict(worker_id="worker-01", trust_domain="workers.example.invalid", certificate_sha256="A" * 64,
                  not_before=now - timedelta(minutes=1), not_after=now + timedelta(minutes=1), actor_id="operator"),
             "IDENTITY_CERTIFICATE_INVALID"),
            (dict(worker_id="worker-01", trust_domain="workers.example.invalid", certificate_sha256="a" * 64,
                  not_before=now, not_after=now, actor_id="operator"),
             "IDENTITY_CERTIFICATE_INVALID"),
        ):
            self.reject(code, lambda kwargs=kwargs: self.store.register_worker(**kwargs))
        transaction.assert_not_called()

    def test_legacy_or_non_spiffe_worker_ids_cannot_be_reactivated(self):
        transaction = MagicMock(side_effect=AssertionError("no transaction expected"))
        self.store._adapter.transaction = transaction
        self.reject("IDENTITY_WORKER_ID_INVALID", lambda: self.store.add_worker_certificate(
            worker_id="..", certificate_sha256="a" * 64,
            not_before=datetime.now(timezone.utc) - timedelta(minutes=1),
            not_after=datetime.now(timezone.utc) + timedelta(minutes=1), actor_id="operator"))
        self.reject("IDENTITY_WORKER_ID_INVALID", lambda: self.store.set_worker_enabled(
            worker_id="bad%id", enabled=True, actor_id="operator"))
        transaction.assert_not_called()

    def test_relay_limits_and_identifiers_are_checked_before_database_io(self):
        transaction = MagicMock(side_effect=AssertionError("no transaction expected"))
        self.store._adapter.transaction = transaction
        self.reject("OUTBOX_BATCH_INVALID", lambda: self.store.claim_outbox(batch_size=0))
        self.reject("OUTBOX_LEASE_INVALID", lambda: self.store.claim_outbox(lease_seconds=1))
        self.reject("OUTBOX_CLAIM_ID_INVALID", lambda: self.store.claim_outbox(claim_id="not-a-uuid"))
        self.reject("DISPATCH_ID_INVALID", lambda: self.store.mark_outbox_published(dispatch_id="bad", claim_id="00000000-0000-4000-8000-000000000001"))
        transaction.assert_not_called()

    def test_relay_payload_is_not_rendered_in_dataclass_repr(self):
        value = RelayMessage(
            claim_id="00000000-0000-4000-8000-000000000001",
            admission_id="00000000-0000-4000-8000-000000000006",
            dispatch_id="00000000-0000-4000-8000-000000000002",
            message_id="00000000-0000-4000-8000-000000000003",
            run_id="00000000-0000-4000-8000-000000000004",
            attempt_id="00000000-0000-4000-8000-000000000005",
            worker_id="worker-01", fencing_generation=1, payload_sha256="a" * 64,
            publication_attempts=1, payload={"lease_token": "synthetic-secret-fixture"},
        )
        self.assertNotIn("synthetic-secret-fixture", repr(value))
        self.assertIn(value.dispatch_id, repr(value))

    def test_storage_errors_never_echo_sqlstate_or_input_values(self):
        error = DispatchStoreError("DISPATCH_DATABASE_FAILURE", "sensitive-connection-string")
        self.assertEqual(str(error), "DISPATCH_DATABASE_FAILURE")
        self.assertEqual(error.sqlstate, "")
        self.assertNotIn("sensitive-connection-string", str(error))
        safe = DispatchStoreError("DISPATCH_DATABASE_FAILURE", "23505")
        self.assertEqual(safe.sqlstate, "23505")


if __name__ == "__main__":
    unittest.main(verbosity=2)
