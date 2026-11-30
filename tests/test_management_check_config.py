"""Offline management CLI checks must never connect, bind, or run a server."""
import contextlib
import io
import json
from pathlib import Path
import sys
import unittest
from unittest.mock import MagicMock, patch

CODE = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(CODE), str(CODE / "src")]
import management_api as cli


class ManagementCheckConfigTests(unittest.TestCase):
    def files(self, **extra):
        config = {"port": 18446, "dsn_file": "dsn", "credentials_file": "credentials", "templates_file": "templates"}
        config.update(extra)
        return {"config": json.dumps(config), "dsn": "host=127.0.0.1 port=54321 dbname=crawler user=limited",
                "credentials": json.dumps([{"actor_id": "operator", "role": "operator", "token_sha256": "a" * 64}]),
                "templates": json.dumps([{"template_id": "demo", "project_version_id": "demo@" + "b" * 64,
                    "worker_ids": ["worker-01"], "task": {"entrypoint": {"mode": "argv", "argv": ["python", "main.py"], "workdir": "."}, "timeout_sec": 15}}])}

    def run_check(self, mode=None, files=None):
        files = files or self.files()
        stdout, stderr = io.StringIO(), io.StringIO()
        factory = MagicMock(return_value=MagicMock(side_effect=AssertionError("DB connect")))
        management, worker = MagicMock(), MagicMock()
        with patch.object(cli, "read_private", side_effect=lambda path: files[str(path)]), \
                patch.object(cli, "management_connection_factory", factory), \
                patch("crawler_management.management_listener.build_management_server", management), \
                patch("crawler_management.worker_listener.build_worker_server", worker), \
                patch.object(cli, "ProjectStore", return_value=MagicMock()), \
                patch("uvicorn.run", side_effect=AssertionError("serve")), \
                patch("socket.socket", side_effect=AssertionError("socket")), \
                contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            code = cli.main(["--config", "config", "--check-config", *([mode] if mode else [])])
        factory.return_value.assert_not_called()
        management.return_value.run.assert_not_called()
        worker.return_value.run.assert_not_called()
        return code, stdout.getvalue(), stderr.getvalue(), management, worker

    def test_default_checks_without_database_or_socket(self):
        code, stdout, stderr, _, _ = self.run_check()
        self.assertEqual((code, stdout, stderr), (0, "MANAGEMENT_CONFIG_OK\n", ""))

    def test_https_checks_selected_builder_without_running_it(self):
        files = self.files(management_https={"port": 18447})
        code, stdout, stderr, management, worker = self.run_check("--management-https", files)
        self.assertEqual((code, stdout, stderr), (0, "MANAGEMENT_CONFIG_OK\n", ""))
        management.assert_called_once()
        worker.assert_not_called()

    def test_worker_checks_selected_builder_requires_projects(self):
        files = self.files(worker_artifacts={"port": 18448}, projects={"synthetic": "fixture"})
        code, stdout, stderr, management, worker = self.run_check("--worker-artifacts", files)
        self.assertEqual((code, stdout, stderr), (0, "MANAGEMENT_CONFIG_OK\n", ""))
        worker.assert_called_once()
        management.assert_not_called()
        code, stdout, stderr, _, _ = self.run_check("--worker-artifacts", self.files(worker_artifacts={"port": 18448}))
        self.assertEqual((code, stdout, stderr), (1, "", "MANAGEMENT_START_FAILED\n"))

    def test_bad_dsn_and_empty_credential_list_fail_without_connect(self):
        for key, value in (("dsn", "not-a-valid-dsn"), ("credentials", "[]")):
            files = self.files()
            files[key] = value
            code, stdout, stderr, _, _ = self.run_check(files=files)
            self.assertEqual((code, stdout, stderr), (1, "", "MANAGEMENT_START_FAILED\n"))

    def test_startup_keeps_live_database_guard_after_offline_validation(self):
        files = self.files()
        conn = MagicMock()
        conn.__enter__.return_value.execute.return_value.fetchone.return_value = (True, False, False, False, 170011, 22)
        factory = MagicMock(return_value=lambda: conn)
        stderr = io.StringIO()
        with patch.object(cli, "read_private", side_effect=lambda path: files[str(path)]), \
                patch.object(cli, "management_connection_factory", factory), \
                patch("uvicorn.run") as serve, contextlib.redirect_stderr(stderr):
            code = cli.main(["--config", "config"])
        self.assertEqual(code, 1)
        serve.assert_not_called()
        conn.__enter__.return_value.execute.assert_called_once()
        self.assertEqual(stderr.getvalue(), "MANAGEMENT_START_FAILED\n")


if __name__ == "__main__":
    unittest.main()
