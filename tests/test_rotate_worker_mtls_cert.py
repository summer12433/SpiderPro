import importlib.util
from pathlib import Path
import unittest
from unittest.mock import patch

CODE = Path(__file__).resolve().parents[1]
MOD_PATH = CODE / "deploy/scripts/rotate_worker_mtls_cert.py"
spec = importlib.util.spec_from_file_location("rotate_worker_mtls_cert_mod", MOD_PATH)
rot = importlib.util.module_from_spec(spec)
spec.loader.exec_module(rot)


class RotateWorkerMtlsCertTests(unittest.TestCase):
    def test_parse_openssl_dates_and_ext_config(self):
        nb, na = rot.parse_openssl_dates(
            "notBefore=Nov 26 15:00:00 2026 GMT\nnotAfter=Nov 26 15:00:00 2027 GMT\n"
        )
        self.assertEqual(nb, "2026-11-26T15:00:00+00:00")
        self.assertEqual(na, "2027-11-26T15:00:00+00:00")

        ext = rot.build_cert_ext_config("master-node-01")
        self.assertIn("CN = master-node-01", ext)
        self.assertIn("URI:spiffe://crawler.internal/workers/master-node-01", ext)
        self.assertIn("extendedKeyUsage = clientAuth", ext)

        with self.assertRaises(ValueError):
            rot.build_cert_ext_config("bad;id")

    def test_audit_and_revoke_refuses_active_workers_and_revokes_disabled_only(self):
        sha_active = "a" * 64
        sha_stale = "b" * 64
        fake_rows = "\n".join([
            f"master-node-01|ACTIVE|ONLINE|{sha_active}|{sha_active}|2026-11-04 11:24:29+00|2026-12-10 11:24:29+00|",
            f"r62node-tmp|DISABLED|NEVER||{sha_stale}|2026-11-16 05:18:19+00|2027-11-16 05:23:19+00|",
        ]) + "\n"
        executed = []

        def fake_psql(container, user, db, sql):
            executed.append(sql)
            if sql.lstrip().startswith("SELECT"):
                return fake_rows
            return ""

        with patch.object(rot, "psql_exec", side_effect=fake_psql):
            aud = rot.audit_certificates(warn_days=30)
            self.assertEqual(len(aud["expiring_active_certs"]), 1)
            self.assertEqual(aud["expiring_active_certs"][0]["worker_id"], "master-node-01")
            self.assertEqual(len(aud["stale_disabled_valid_certs"]), 1)
            self.assertEqual(aud["stale_disabled_valid_certs"][0]["worker_id"], "r62node-tmp")

            # Attempting to revoke both master-node-01 (ACTIVE) and r62node-tmp (DISABLED)
            res = rot.revoke_disabled_worker_certs(worker_ids=["master-node-01", "r62node-tmp"], dry_run=False)
            self.assertEqual(len(res["revoked"]), 1)
            self.assertEqual(res["revoked"][0]["worker_id"], "r62node-tmp")
            self.assertEqual(len(res["skipped"]), 1)
            self.assertIn("REFUSED_NON_DISABLED", res["skipped"][0]["reason"])
            # Confirm UPDATE + audit INSERT were issued only for r62node-tmp
            update_sql = executed[-1]
            self.assertIn(sha_stale, update_sql)
            self.assertNotIn(sha_active, update_sql)
            self.assertIn("worker.registry.certificate_revoked", update_sql)

    def test_audit_parses_postgres_short_utc_offset(self):
        sha = "c" * 64
        fake_rows = f"master-node-01|ACTIVE|ONLINE|{sha}|{sha}|2026-11-26 15:19:29+00|2027-11-26 15:19:29+00|\n"
        with patch.object(rot, "psql_exec", return_value=fake_rows):
            aud = rot.audit_certificates(warn_days=30)
        days = aud["workers"][0]["certificates"][0]["days_remaining"]
        self.assertIsInstance(days, int)
        self.assertGreater(days, 300)


if __name__ == "__main__":
    unittest.main()
