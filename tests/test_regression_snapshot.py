"""Keep new Go Gateway sources in the before/after regression inventory."""
import importlib.util
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

CODE = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("regression_entry", CODE / "run_regressions.py")
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)


class RegressionSnapshotTests(unittest.TestCase):
    def test_actual_gateway_sources_are_registered(self):
        snapshot = runner.source_snapshot()
        self.assertIn("gateway/identity/mtls.go", snapshot)
        self.assertIn("gateway/identity/mtls_test.go", snapshot)
        self.assertIn("gateway/server/server.go", snapshot)
        self.assertIn("gen/gateway/v1/gateway_grpc.pb.go", snapshot)
        self.assertIn("worker/control/control.go", snapshot)
        self.assertIn("worker/control/store_windows.go", snapshot)
        self.assertIn("worker/control/store_linux.go", snapshot)
        self.assertIn("src/crawler_management/spiderpro/index.html", snapshot)
        self.assertIn("src/crawler_management/spiderpro/app.js", snapshot)
        self.assertIn("src/crawler_management/spiderpro/app.css", snapshot)

    def test_gateway_mutation_changes_snapshot_but_secret_and_cache_do_not(self):
        cache = CODE / ".cache/regression-snapshot-tests"
        cache.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=cache) as temp:
            root = Path(temp)
            source = root / "gateway/identity/mtls.go"
            source.parent.mkdir(parents=True)
            source.write_text("package identity\n", encoding="utf-8")
            excluded_cache = root / ".cache/fixture.json"
            excluded_cache.parent.mkdir(parents=True)
            excluded_cache.write_text("synthetic-excluded", encoding="utf-8")
            secret = root / "gateway/secrets/fixture.json"
            secret.parent.mkdir(parents=True)
            secret.write_text("synthetic-excluded", encoding="utf-8")
            with patch.object(runner, "CODE", root):
                before = runner.source_snapshot()
                self.assertEqual(list(before), ["gateway/identity/mtls.go"])
                excluded_cache.write_text("changed-synthetic-excluded", encoding="utf-8")
                secret.write_text("changed-synthetic-excluded", encoding="utf-8")
                self.assertEqual(before, runner.source_snapshot())
                source.write_text("package changed\n", encoding="utf-8")
                self.assertNotEqual(before, runner.source_snapshot())
