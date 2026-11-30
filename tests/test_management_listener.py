"""Management listener ASGI/TLS guard tests; no sockets or database."""
from __future__ import annotations

import asyncio
import ssl
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

CODE = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(CODE), str(CODE / "src")]
from crawler_management.management_listener import build_management_server, management_only
from crawler_management.service import ManagementError


async def _app(scope, receive, send):
    scope.setdefault("seen", 0)
    scope["seen"] += 1
    await send({"type": "http.response.start", "status": 204, "headers": []})
    await send({"type": "http.response.body", "body": b"", "more_body": False})


class ManagementListenerTests(unittest.TestCase):
    def invoke(self, path, *, host=b"admin.test.invalid", scheme="https", query=b"", principal=False):
        scope = {"type": "http", "scheme": scheme, "path": path, "raw_path": path.encode(),
                 "query_string": query, "headers": [(b"host", host)]}
        if principal:
            scope["crawler.worker_principal"] = object()
        events = []
        async def receive(): return {"type": "http.request", "body": b"", "more_body": False}
        async def send(message): events.append(message)
        asyncio.run(management_only(_app, server_name="admin.test.invalid")(scope, receive, send))
        return scope, events

    def test_path_host_and_scope_guards(self):
        scope, events = self.invoke("/api/v1/me", principal=True)
        self.assertEqual(scope.get("seen"), 1)
        self.assertEqual(next(m["status"] for m in events if m["type"] == "http.response.start"), 204)
        cases = (("/internal/v1/deployments/pending", b"admin.test.invalid", b"", "https"),
                 ("/docs", b"admin.test.invalid", b"", "https"),
                 ("/api/v1/%6de", b"admin.test.invalid", b"", "https"),
                 ("/api/v1/me", b"worker.test", b"", "https"),
                 ("/api/v1/me", b"admin.test.invalid", b"", "http"),
                 ("/api/v1/me", b"admin.test.invalid", b"x=1", "http"))
        for path, host, query, scheme in cases:
            scope, events = self.invoke(path, host=host, query=query, scheme=scheme)
            self.assertIsNone(scope.get("seen"))
            self.assertEqual(next(m["status"] for m in events if m["type"] == "http.response.start"), 404)

    def test_build_requires_tls12_cert_none_and_http1(self):
        (CODE / ".cache").mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=CODE / ".cache") as raw:
            root = Path(raw); cert, key = root / "cert.pem", root / "key.pem"
            cert.write_bytes(b"cert"); key.write_bytes(b"key"); key.chmod(0o600)
            options = {"host": "127.0.0.1", "port": 18445, "server_name": "admin.test.invalid",
                       "server_cert_file": str(cert), "server_key_file": str(key)}
            context, server = MagicMock(), MagicMock()
            with patch("crawler_management.management_listener.ssl.SSLContext", return_value=context), \
                 patch("crawler_management.management_listener.uvicorn.Config", return_value=MagicMock()), \
                 patch("crawler_management.management_listener.uvicorn.Server", return_value=server):
                self.assertIs(build_management_server(_app, options), server)
            self.assertEqual(context.verify_mode, ssl.CERT_NONE)
            self.assertEqual(context.minimum_version, ssl.TLSVersion.TLSv1_2)
            self.assertEqual(context.set_alpn_protocols.call_args.args, (["http/1.1"],))
            self.assertTrue(context.set_servername_callback.called)

    def test_build_rejects_non_loopback_or_unknown_keys(self):
        base = {"host": "127.0.0.1", "port": 18445, "server_name": "admin.test.invalid",
                "server_cert_file": "C:/missing-cert", "server_key_file": "C:/missing-key"}
        for bad in (dict(base, host="0.0.0.0"), dict(base, extra=True)):
            with self.assertRaises(ManagementError): build_management_server(_app, bad)


if __name__ == "__main__":
    unittest.main()
