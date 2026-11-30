"""Linux Worker binary/pin rollout with offline controlled I/O only."""
import importlib.util
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

CODE = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("worker_increment", CODE / "deploy/scripts/worker_increment.py")
rollout = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(rollout)


class WorkerIncrementTests(unittest.TestCase):
    def fixture(self, raw):
        root = Path(raw) / "worker"
        binary, pin = root / "bin/worker-agent", root / "deploy/preflight/check.sh"
        binary.parent.mkdir(parents=True); pin.parent.mkdir(parents=True)
        source = Path(raw) / "new-agent"
        binary.write_bytes(b"old"); source.write_bytes(b"new")
        old, new = rollout.sha(binary), rollout.sha(source)
        pin.write_bytes(b'checked_hash "$binary" ' + old.encode() + b'\nchecked_hash "$config" ' + b"c" * 64 + b"\n")
        healthy = {"MainPID": "123", "NRestarts": "0", "ActiveState": "active", "SubState": "running"}
        return root, binary, pin, source, old, new, healthy

    def test_only_binary_and_pin_replaced_with_backup(self):
        with tempfile.TemporaryDirectory() as raw:
            root, binary, pin, source, old, new, healthy = self.fixture(raw)
            originals = binary.read_bytes(), pin.read_bytes()
            with patch.multiple(rollout, ROOT=root, BINARY=binary, PIN=pin), patch.object(rollout, "plain"), \
                    patch.object(rollout, "state", return_value=healthy), patch.object(Path, "read_text", return_value=""), \
                    patch.object(rollout, "preflight", return_value="LINUX_SERVICE_PREFLIGHT_OK"), \
                    patch.object(rollout, "command") as command, patch.object(rollout.time, "sleep"), \
                    patch.object(rollout, "atomic", side_effect=lambda p, data, mode: p.write_bytes(data)):
                receipt = rollout.deploy(source, new, old)
            self.assertTrue(receipt["pass"])
            self.assertFalse(receipt["state_files_modified"])
            backup = Path(receipt["backup"])
            self.assertEqual((backup / "worker-agent").read_bytes(), originals[0])
            self.assertEqual((backup / "worker-preflight.sh").read_bytes(), originals[1])
            self.assertEqual(rollout.sha(binary), new)
            self.assertIn(b'checked_hash "$config" ' + b"c" * 64, pin.read_bytes())
            self.assertEqual([c.args[0][1] for c in command.call_args_list], ["stop", "start"])

    def test_preflight_failure_restores_exact_old_binary_and_pin(self):
        with tempfile.TemporaryDirectory() as raw:
            root, binary, pin, source, old, new, healthy = self.fixture(raw)
            originals = binary.read_bytes(), pin.read_bytes()
            with patch.multiple(rollout, ROOT=root, BINARY=binary, PIN=pin), patch.object(rollout, "plain"), \
                    patch.object(rollout, "state", return_value=healthy), patch.object(Path, "read_text", return_value=""), \
                    patch.object(rollout, "preflight", side_effect=["OK", RuntimeError("NEW_PREFLIGHT_FAILED"), "OK"]), \
                    patch.object(rollout, "command"), patch.object(rollout.time, "sleep"), \
                    patch.object(rollout, "atomic", side_effect=lambda p, data, mode: p.write_bytes(data)):
                receipt = rollout.deploy(source, new, old)
            self.assertFalse(receipt["pass"])
            self.assertTrue(receipt["rollback"])
            self.assertEqual((binary.read_bytes(), pin.read_bytes()), originals)

    def test_hash_drift_does_not_stop_worker(self):
        with tempfile.TemporaryDirectory() as raw:
            root, binary, pin, source, old, new, healthy = self.fixture(raw)
            source.write_bytes(b"corrupt")
            with patch.multiple(rollout, ROOT=root, BINARY=binary, PIN=pin), patch.object(rollout, "plain"), patch.object(rollout, "command") as command:
                with self.assertRaisesRegex(RuntimeError, "WORKER_BASELINE_HASH_MISMATCH"):
                    rollout.deploy(source, new, old)
            command.assert_not_called()

    def test_active_child_blocks_rollout(self):
        with tempfile.TemporaryDirectory() as raw:
            root, binary, pin, source, old, new, healthy = self.fixture(raw)
            with patch.multiple(rollout, ROOT=root, BINARY=binary, PIN=pin), patch.object(rollout, "plain"), \
                    patch.object(rollout, "state", return_value=healthy), patch.object(Path, "read_text", return_value="456"), \
                    patch.object(rollout, "command") as command:
                with self.assertRaisesRegex(RuntimeError, "WORKER_CHILDREN_ACTIVE"):
                    rollout.deploy(source, new, old)
            command.assert_not_called()


if __name__ == "__main__":
    unittest.main()
