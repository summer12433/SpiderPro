import hashlib
import importlib.util
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

CODE = Path(__file__).resolve().parents[1]
MOD_PATH = CODE / "deploy/scripts/pg_restore_drill.py"
spec = importlib.util.spec_from_file_location("pg_restore_drill_mod", MOD_PATH)
drill = importlib.util.module_from_spec(spec)
spec.loader.exec_module(drill)


class PgRestoreDrillTests(unittest.TestCase):
    def test_select_latest_dump_and_verify_sidecar_sha256(self):
        (CODE / ".cache").mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=CODE / ".cache") as raw:
            root = Path(raw)
            d1 = root / "crawler_platform_20261125T033000Z.dump"
            d2 = root / "crawler_platform_20261126T033000Z.dump"
            d1.write_bytes(b"old-dump-" * 200)
            d2.write_bytes(b"new-dump-" * 200)
            h2 = hashlib.sha256(d2.read_bytes()).hexdigest()
            (root / (d2.name + ".sha256")).write_text(f"{h2}  {d2.name}\n", encoding="utf-8")

            chosen = drill.select_latest_dump(root)
            self.assertEqual(chosen, d2)
            got_sha, sidecar_ok = drill.verify_sidecar_sha256(chosen)
            self.assertEqual(got_sha, h2)
            self.assertTrue(sidecar_ok)

            # Tampered dump fails closed on sidecar mismatch
            d2.write_bytes(b"tampered-" * 200)
            with self.assertRaisesRegex(RuntimeError, "SIDECAR_SHA256_MISMATCH"):
                drill.verify_sidecar_sha256(d2)

    def test_run_restore_drill_isolated_network_and_guaranteed_cleanup(self):
        (CODE / ".cache").mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=CODE / ".cache") as raw:
            root = Path(raw)
            dump = root / "crawler_platform_20261126T103526Z.dump"
            dump.write_bytes(b"PGDMP" + b"\x00" * 2048)
            h = hashlib.sha256(dump.read_bytes()).hexdigest()
            (root / (dump.name + ".sha256")).write_text(f"{h}  {dump.name}\n", encoding="utf-8")

            cmds = []

            def fake_run(argv, **kw):
                cmds.append(list(argv))
                if argv[:2] == ["docker", "run"]:
                    return subprocess.CompletedProcess(argv, 0, stdout="cid123\n", stderr="")
                if "pg_isready" in argv:
                    return subprocess.CompletedProcess(argv, 0, stdout="accepting connections\n", stderr="")
                if "pg_restore" in argv:
                    return subprocess.CompletedProcess(argv, 0, stdout="", stderr="")
                if "psql" in argv and "schema_version|" in argv[-1]:
                    lines = ["schema_version|44", "migrations_count|44"]
                    lines.extend(f"{tbl}|5" for tbl in drill.CRITICAL_TABLES)
                    return subprocess.CompletedProcess(argv, 0, stdout="\n".join(lines) + "\n", stderr="")
                return subprocess.CompletedProcess(argv, 0, stdout="", stderr="")

            with patch.object(drill.subprocess, "run", side_effect=fake_run), \
                 patch.object(drill, "register_recovery_drill_checkpoint", return_value={"registered": True, "status": 201}) as reg_mock:
                res = drill.run_restore_drill(dump_path=dump, min_schema_version=43)

            self.assertTrue(res["pass"])
            self.assertEqual(res["schema_version"], 44)
            self.assertTrue(res["sidecar_verified"])
            self.assertTrue(res["container_cleaned"])
            self.assertTrue(res["checkpoint_registered"])
            self.assertEqual(res["table_counts"]["crawler.runs"], 5)
            # Verify --network none and read-only dump mount and forced rm cleanup
            docker_run_cmd = cmds[0]
            self.assertIn("--network", docker_run_cmd)
            self.assertEqual(docker_run_cmd[docker_run_cmd.index("--network") + 1], "none")
            self.assertTrue(any(arg.endswith(":/backup/target.dump:ro") for arg in docker_run_cmd))
            self.assertEqual(cmds[-1][:3], ["docker", "rm", "-f"])
            reg_mock.assert_called_once()

    def test_run_restore_drill_cleans_container_even_on_restore_failure(self):
        (CODE / ".cache").mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=CODE / ".cache") as raw:
            dump = Path(raw) / "crawler_platform_20261126T103526Z.dump"
            dump.write_bytes(b"PGDMP" + b"\x00" * 2048)
            cmds = []

            def fake_run(argv, **kw):
                cmds.append(list(argv))
                if argv[:2] == ["docker", "run"]:
                    return subprocess.CompletedProcess(argv, 0, stdout="cid999\n", stderr="")
                if "pg_isready" in argv:
                    return subprocess.CompletedProcess(argv, 0, stdout="ok\n", stderr="")
                if "pg_restore" in argv:
                    return subprocess.CompletedProcess(argv, 1, stdout="", stderr="corrupt archive")
                return subprocess.CompletedProcess(argv, 0, stdout="", stderr="")

            with patch.object(drill.subprocess, "run", side_effect=fake_run):
                with self.assertRaisesRegex(RuntimeError, "PG_RESTORE_FAILED"):
                    drill.run_restore_drill(dump_path=dump, skip_register=True)
            self.assertEqual(cmds[-1][:3], ["docker", "rm", "-f"])


if __name__ == "__main__":
    unittest.main()
