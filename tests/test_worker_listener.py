"""Worker listener/DB role config guards; mocked TLS and uvicorn, no sockets/PG."""
from __future__ import annotations

import hashlib
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch, MagicMock

CODE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CODE / "src"))
sys.path.insert(0, str(CODE))
from crawler_management.service import ManagementError
from crawler_management.worker_listener import build_worker_server


class WorkerListenerTests(unittest.TestCase):
    def setUp(self):
        (CODE / ".cache").mkdir(parents=True, exist_ok=True)
        self.temp = tempfile.TemporaryDirectory(dir=CODE / ".cache")
        self.root = Path(self.temp.name)
        self.cert = self.root / "server.crt"
        self.key = self.root / "server.key"
        self.ca = self.root / "worker-ca.crt"
        self.cert.write_bytes(b"certificate fixture")
        self.key.write_bytes(b"private key fixture")
        self.ca.write_bytes(b"ca fixture")
        if os.name != "nt":
            self.key.chmod(0o600)
        self.options = {"host": "127.0.0.1", "port": 18444, "trust_domain": "workers.example.invalid",
            "server_cert_file": str(self.cert), "server_key_file": str(self.key), "client_ca_file": str(self.ca)}
        self.app = object()

    def tearDown(self):
        self.temp.cleanup()

    def run_server(self, options=None, *, ssl_context_factory=None):
        context = MagicMock()
        if ssl_context_factory is None:
            ssl_context_factory = MagicMock(return_value=context)
        protocol = type("Protocol", (), {})
        config = MagicMock()
        server = MagicMock()
        with patch("crawler_management.worker_listener.make_worker_http_protocol", return_value=protocol), \
             patch("crawler_management.worker_listener.ssl.SSLContext", ssl_context_factory), \
             patch("crawler_management.worker_listener.uvicorn.Config", return_value=config) as config_factory, \
             patch("crawler_management.worker_listener.uvicorn.Server", return_value=server):
            result = build_worker_server(self.app, options or self.options)
        return result, context, config, config_factory

    def assert_rejected(self, options):
        with self.assertRaises(ManagementError) as raised:
            build_worker_server(self.app, options)
        self.assertEqual(raised.exception.code, "MANAGEMENT_WORKER_TLS_CONFIG_INVALID")

    def test_build_uses_required_tls_and_locked_uvicorn_surface(self):
        server, context, config, factory = self.run_server()
        self.assertIsNotNone(server)
        self.assertTrue(context.load_verify_locations.called)
        self.assertEqual(context.verify_mode, __import__("ssl").CERT_REQUIRED)
        self.assertEqual(context.minimum_version, __import__("ssl").TLSVersion.TLSv1_2)
        self.assertEqual(context.set_alpn_protocols.call_args.args, (["http/1.1"],))
        kwargs = factory.call_args.kwargs
        self.assertFalse(kwargs["proxy_headers"])
        self.assertEqual(kwargs["ws"], "none")
        self.assertEqual(kwargs["lifespan"], "off")
        self.assertEqual(kwargs["http"].__name__, "Protocol")
        self.assertEqual(kwargs["host"], "127.0.0.1")
        self.assertEqual(kwargs["port"], 18444)

    def test_exact_required_keys_and_unsafe_hosts_or_ports_rejected(self):
        self.assert_rejected({k: v for k, v in self.options.items() if k != "client_ca_file"})
        self.assert_rejected(dict(self.options, extra="forbidden"))
        for host in ("0.0.0.0", "224.0.0.1", "localhost", "127.000.0.1"):
            self.assert_rejected(dict(self.options, host=host))
        for port in (8000, 5432, 6379, 1023, 65536, True):
            self.assert_rejected(dict(self.options, port=port))

    def test_missing_relative_reparse_and_unreadable_paths_fail_closed(self):
        self.assert_rejected(dict(self.options, server_cert_file=str(self.root / "missing.crt")))
        self.assert_rejected(dict(self.options, server_key_file="relative.key"))
        directory = self.root / "not-a-file"
        directory.mkdir()
        self.assert_rejected(dict(self.options, server_cert_file=str(directory)))
        if os.name != "nt":
            self.key.chmod(0o644)
            self.assert_rejected(self.options)

    def test_symlink_certificate_rejected_if_host_supports_it(self):
        link = self.root / "linked-ca.crt"
        try:
            link.symlink_to(self.ca)
        except (OSError, NotImplementedError):
            self.skipTest("symlink creation unavailable")
        self.assert_rejected(dict(self.options, client_ca_file=str(link)))

    def test_tls_context_load_failures_do_not_produce_server(self):
        context = MagicMock()
        context.load_cert_chain.side_effect = OSError("bad fake pair")
        with self.assertRaises(ManagementError):
            self.run_server(ssl_context_factory=MagicMock(return_value=context))


class ManagementConnectionFactoryTests(unittest.TestCase):
    class Connection:
        def __init__(self, flags=None, row=None):
            self.flags = flags
            self.row = row
            self.closed = False
            self.calls = []
        def execute(self, sql):
            self.calls.append(sql)
            if "pg_roles" in sql:
                return type("Cursor", (), {"fetchone": lambda _: self.row})()
            return None
        def close(self): self.closed = True

    def test_each_login_rejects_privileged_roles_closes_and_never_set_role(self):
        from management_api import management_connection_factory
        for flags in ((True, False, False, False), (False, True, False, False),
                      (False, False, True, False), (False, False, False, True), None):
            conn = self.Connection(flags=flags, row=flags)
            psycopg = MagicMock()
            psycopg.connect.return_value = conn
            with patch.dict(sys.modules, {"psycopg": psycopg}):
                factory = management_connection_factory("private-dsn-fixture")
                with self.assertRaises(ValueError):
                    factory()
            self.assertTrue(conn.closed)
            self.assertFalse(any(call.startswith("SET ROLE") for call in conn.calls))

    def test_valid_login_sets_only_restricted_role_each_new_connection(self):
        from management_api import management_connection_factory
        connections = [self.Connection(row=(False, False, False, False)) for _ in range(2)]
        psycopg = MagicMock()
        psycopg.connect.side_effect = connections
        with patch.dict(sys.modules, {"psycopg": psycopg}):
            factory = management_connection_factory("private-dsn-fixture")
            self.assertIs(factory(), connections[0])
            self.assertIs(factory(), connections[1])
        for conn in connections:
            self.assertIn("SET ROLE crawler_management", conn.calls)
            self.assertEqual(sum("pg_roles" in c for c in conn.calls), 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
