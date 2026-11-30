"""Unit boundary tests for the append-only project deployment ledger."""
from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
import unittest
from uuid import uuid4

CODE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CODE / "src"))
from crawler_management.deployments import DeploymentLedger, WorkerPrincipal
from crawler_management.service import ManagementError


WORKER = "worker-01"
CERT = "a" * 64
ARCHIVE = "b" * 64
MANIFEST = "c" * 64
GRANT = str(uuid4())
NOW = datetime.now(timezone.utc)


class Cursor:
    def __init__(self, scripted=None):
        self.scripted = list(scripted or [])
        self.current = None
        self.sql = []

    def execute(self, sql, params=None):
        self.sql.append((sql, params))
        if self.scripted:
            self.current = self.scripted.pop(0)
        else:
            self.current = None

    def fetchone(self):
        return self.current

    def fetchall(self):
        return self.current or []


class Service:
    def __init__(self, cursor):
        self.cursor = cursor
        self.committed = False

    @contextmanager
    def transaction(self):
        try:
            yield self.cursor
        except Exception:
            raise
        else:
            self.committed = True


class DeploymentLedgerTests(unittest.TestCase):
    def test_worker_principal_requires_valid_worker_and_certificate(self):
        self.assertEqual(WorkerPrincipal(WORKER, CERT).certificate_sha256, CERT)
        for worker, cert in (("../worker", CERT), (WORKER, "A" * 64), (WORKER, "bad")):
            with self.assertRaises(ManagementError):
                WorkerPrincipal(worker, cert)

    def test_authorize_checks_exact_current_certificate_and_live_grant(self):
        cur = Cursor([
            {"ok": 1},
            {"allowed": True},
        ])
        ledger = DeploymentLedger(Service(cur))
        self.assertTrue(ledger.authorize(WORKER, "demo", ARCHIVE, certificate_sha256=CERT))
        cert_sql, cert_args = cur.sql[0]
        grant_sql, grant_args = cur.sql[1]
        self.assertIn("c.certificate_sha256=%s", cert_sql)
        self.assertIn("c.revoked_at IS NULL", cert_sql)
        self.assertEqual(cert_args, (WORKER, CERT))
        self.assertIn("g.expires_at>clock_timestamp()", grant_sql)
        self.assertIn("x.grant_id IS NULL", grant_sql)
        self.assertEqual(grant_args, (WORKER, "demo", ARCHIVE))

    def test_admission_receipt_path_locks_grant_then_rechecks_registered_state(self):
        cur = Cursor([
            [{"grant_id": GRANT}],  # candidate discovery
            None,                   # advisory transaction lock
            {"installed": True},   # post-lock authorization recheck
        ])
        ledger = DeploymentLedger(Service(cur))
        self.assertTrue(ledger.has_receipt(cur, WORKER, "demo@" + ARCHIVE))
        self.assertIn("LIMIT 64", cur.sql[0][0])
        self.assertIn("pg_advisory_xact_lock", cur.sql[1][0])
        self.assertIn("project_deployment_revocations", cur.sql[2][0])
        self.assertIn("c.revoked_at IS NULL", cur.sql[2][0])
        self.assertIn("r.manifest_sha256=v.manifest_sha256", cur.sql[2][0])
        self.assertEqual(cur.sql[1][1], (GRANT,))

    def test_receipt_is_certificate_bound_and_db_manifest_must_match(self):
        cur = Cursor([
            None,  # grant lock
            {"ok": 1},  # exact valid certificate
            {"project_id": "demo", "worker_id": WORKER, "archive_sha256": ARCHIVE,
             "expires_at": NOW + timedelta(hours=1), "manifest_sha256": MANIFEST, "revoked": None},
            {"active": True},
            None,  # no existing receipt
            {"reported_at": NOW},
        ])
        service = Service(cur)
        result = DeploymentLedger(service).record_receipt(
            WORKER, GRANT, ARCHIVE, MANIFEST, certificate_sha256=CERT)
        self.assertTrue(service.committed)
        self.assertEqual(result["status"], "WORKER_REPORTED_ARCHIVE")
        cert_checks = [q for q, _ in cur.sql if "worker_certificates" in q]
        self.assertEqual(len(cert_checks), 1)
        self.assertIn("c.certificate_sha256=%s", cert_checks[0])
        insert_sql, insert_args = cur.sql[-1]
        self.assertIn("certificate_sha256", insert_sql)
        self.assertEqual(insert_args, (GRANT, WORKER, ARCHIVE, CERT, MANIFEST))

    def test_receipt_rejects_manifest_mismatch_before_insert(self):
        cur = Cursor([
            None,
            {"ok": 1},
            {"project_id": "demo", "worker_id": WORKER, "archive_sha256": ARCHIVE,
             "expires_at": NOW + timedelta(hours=1), "manifest_sha256": "d" * 64, "revoked": None},
            {"active": True},
        ])
        with self.assertRaisesRegex(ManagementError, "MANAGEMENT_PROJECT_MANIFEST_MISMATCH"):
            DeploymentLedger(Service(cur)).record_receipt(
                WORKER, GRANT, ARCHIVE, MANIFEST, certificate_sha256=CERT)
        self.assertFalse(any("INSERT INTO crawler.project_deployment_receipts" in q for q, _ in cur.sql))


if __name__ == "__main__":
    unittest.main(verbosity=2)
