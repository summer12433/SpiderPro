"""CLI boundary for optional management HTTPS; no listener, database, or TLS."""
from __future__ import annotations

import contextlib
import io
import json
from pathlib import Path
import sys
import types
import unittest
from unittest.mock import patch
from types import SimpleNamespace

CODE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CODE))
import management_api


class Connection:
    def __enter__(self): return self
    def __exit__(self, *_): return False
    def execute(self, _query): return self
    def fetchone(self):
        expected = max(revision.version for revision in management_api.load_migrations())
        return (False, False, False, False, 170011, expected)


class Server:
    def __init__(self): self.ran = False
    def run(self): self.ran = True


class CLITests(unittest.TestCase):
    def config(self, **extra):
        base = {"port": 18443, "dsn_file": "dsn", "credentials_file": "credentials", "templates_file": "templates"}
        base.update(extra)
        return json.dumps(base)

    def files(self):
        return {
            "dsn": "postgresql://management@127.0.0.1/crawler",
            "credentials": json.dumps([{"actor_id": "operator", "role": "operator", "token_sha256": "a" * 64}]),
            "templates": json.dumps([{"template_id": "demo", "project_version_id": "demo@bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", "worker_ids": ["worker-01"], "task": {"entrypoint": {"mode": "argv", "argv": ["python", "main.py"], "workdir": "."}, "timeout_sec": 15}}]),
        }

    def run_cli(self, arguments, config, *, server=None):
        files = self.files()
        calls = {}
        output = io.StringIO()
        def read_private(path):
            return config if Path(path).name == "config.json" else files[Path(path).name]
        def build(app, options):
            calls["options"] = options
            return server
        module = types.ModuleType("crawler_management.management_listener")
        module.build_management_server = build
        with patch.object(sys, "argv", ["management_api.py", "--config", str(Path.cwd() / "config.json"), *arguments]), \
             patch.object(management_api, "read_private", read_private), \
             patch.object(management_api, "management_connection_factory", lambda _dsn: (lambda: Connection())), \
             patch.object(management_api, "ProjectStore", lambda **_kwargs: object()), \
             patch.object(management_api, "ManagementService", lambda *args, **kwargs: object()), \
             patch.dict(sys.modules, {"crawler_management.management_listener": module}), \
             patch("uvicorn.run") as plain, contextlib.redirect_stderr(output):
            code = management_api.main()
        return code, output.getvalue(), calls, plain

    def test_default_stays_loopback_without_implicit_tls(self):
        code, error, calls, plain = self.run_cli([], self.config())
        self.assertEqual((code, error, calls), (0, "", {}))
        self.assertEqual(plain.call_args.kwargs["host"], "127.0.0.1")
        self.assertFalse(plain.call_args.kwargs.get("ssl_certfile"))

    def test_management_https_uses_explicit_builder(self):
        server = Server()
        options = {"host": "127.0.0.1", "port": 18444, "server_cert_file": "cert", "server_key_file": "key"}
        code, error, calls, plain = self.run_cli(["--management-https"], self.config(management_https=options), server=server)
        self.assertEqual((code, error, calls["options"], server.ran), (0, "", options, True))
        plain.assert_not_called()

    def test_https_and_worker_modes_are_mutually_exclusive(self):
        with patch.object(sys, "argv", ["management_api.py", "--config", "config.json", "--management-https", "--worker-artifacts"]):
            with self.assertRaises(SystemExit) as caught:
                management_api.main()
        self.assertEqual(caught.exception.code, 2)

    def test_https_port_conflict_is_rejected(self):
        options = {"port": 18443}
        code, error, calls, plain = self.run_cli(["--management-https"], self.config(management_https=options))
        self.assertEqual(code, 1)
        self.assertIn("MANAGEMENT_START_FAILED", error)
        self.assertEqual(calls, {})
        plain.assert_not_called()

    def test_stale_schema_revision_is_rejected(self):
        class StaleConnection(Connection):
            def fetchone(self): return (False, False, False, False, 170011, 21)

        files = self.files()
        output = io.StringIO()
        with patch.object(sys, "argv", ["management_api.py", "--config", str(Path.cwd() / "config.json")]), \
             patch.object(management_api, "read_private", lambda path: self.config() if Path(path).name == "config.json" else files[Path(path).name]), \
             patch.object(management_api, "management_connection_factory", lambda _dsn: (lambda: StaleConnection())), \
             patch.object(management_api, "ProjectStore", lambda **_kwargs: object()), \
             patch.object(management_api, "ManagementService", lambda *args, **kwargs: object()), \
             patch("uvicorn.run"), contextlib.redirect_stderr(output):
            code = management_api.main()
        self.assertEqual(code, 1)
        self.assertEqual(output.getvalue(), "MANAGEMENT_START_FAILED\n")

    def test_schema_guard_tracks_future_release_manifest_instead_of_literal_22(self):
        with patch.object(management_api, "load_migrations", return_value=(SimpleNamespace(version=42),)), \
             patch.object(Connection, "fetchone", return_value=(False, False, False, False, 170011, 42)):
            code, error, _, plain = self.run_cli([], self.config())
        self.assertEqual((code, error), (0, ""))
        plain.assert_called_once()

    def test_database_newer_than_release_is_still_rejected(self):
        newer = max(revision.version for revision in management_api.load_migrations()) + 1
        with patch.object(Connection, "fetchone", return_value=(False, False, False, False, 170011, newer)):
            code, error, _, plain = self.run_cli([], self.config())
        self.assertEqual((code, error), (1, "MANAGEMENT_START_FAILED\n"))
        plain.assert_not_called()


if __name__ == "__main__":
    unittest.main()
