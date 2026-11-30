"""Worker TLS principal adapter tests; mocked TLS object, no listener/network."""
from __future__ import annotations

import asyncio
import hashlib
import ssl
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

CODE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CODE / "src"))
from crawler_management.deployments import WorkerPrincipal
from crawler_management.mtls import (
    WORKER_PRINCIPAL_SCOPE_KEY, internal_only, make_worker_http_protocol,
    normalize_trust_domain, principal_from_tls_object, worker_from_tls,
)


class TLSContext:
    verify_mode = ssl.CERT_REQUIRED


class TLSObject:
    context = TLSContext()

    def __init__(self, uris=("spiffe://workers.example.invalid/workers/worker-01",),
                 der=b"client-cert", version="TLSv1.3"):
        self.uris = uris
        self.der = der
        self.tls_version = version

    def version(self):
        return self.tls_version

    def getpeercert(self, binary_form=False):
        return self.der if binary_form else {"subjectAltName": [("URI", uri) for uri in self.uris]}


class Request:
    def __init__(self, scope):
        self.scope = scope
        self.url = type("URL", (), {"scheme": scope.get("scheme")})()


class Transport:
    def __init__(self, tls):
        self.tls = tls
        self.closed = False
    def get_extra_info(self, name):
        if name == "sslcontext":
            return object()
        if name == "ssl_object":
            return self.tls
        return None
    def close(self):
        self.closed = True


class WorkerMTLSTests(unittest.TestCase):
    def test_principal_hashes_peer_certificate_and_exact_uri(self):
        tls = TLSObject()
        principal = principal_from_tls_object(tls, "workers.example.invalid")
        self.assertEqual(principal, WorkerPrincipal("worker-01", hashlib.sha256(b"client-cert").hexdigest()))
        self.assertEqual(normalize_trust_domain("Workers.Example.Invalid."), "workers.example.invalid")

    def test_rejects_unverified_tls_bad_version_and_noncanonical_sans(self):
        for tls, domain in [
            (None, "workers.example.invalid"),
            (TLSObject(version="TLSv1.1"), "workers.example.invalid"),
            (TLSObject(uris=("spiffe://workers.example.invalid/workers/worker-01", "spiffe://workers.example.invalid/workers/worker-02")), "workers.example.invalid"),
            (TLSObject(uris=("spiffe://workers.example.invalid/workers/../evil",)), "workers.example.invalid"),
            (TLSObject(uris=("spiffe://workers.example.invalid:443/workers/worker-01",)), "workers.example.invalid"),
            (TLSObject(uris=("spiffe://other.example.invalid/workers/worker-01",)), "workers.example.invalid"),
        ]:
            with self.assertRaises(ValueError):
                principal_from_tls_object(tls, domain)
        unverified = TLSObject()
        unverified.context = type("Ctx", (), {"verify_mode": ssl.CERT_NONE})()
        with self.assertRaisesRegex(ValueError, "WORKER_MTLS_VERIFIED_TLS_REQUIRED"):
            principal_from_tls_object(unverified, "workers.example.invalid")

    def test_worker_from_tls_ignores_headers_and_requires_private_scope_principal(self):
        scope = {"scheme": "https", "headers": [(b"x-worker-id", b"forged")],
                 WORKER_PRINCIPAL_SCOPE_KEY: WorkerPrincipal("worker-01", "a" * 64)}
        self.assertEqual(worker_from_tls(Request(scope)).worker_id, "worker-01")
        with self.assertRaises(ValueError):
            worker_from_tls(Request({"scheme": "https", "headers": [(b"x-worker-id", b"worker-01")]}))
        with self.assertRaises(ValueError):
            worker_from_tls(Request({"scheme": "http", WORKER_PRINCIPAL_SCOPE_KEY: scope[WORKER_PRINCIPAL_SCOPE_KEY]}))

    def test_internal_listener_hides_management_and_rejects_encoded_or_other_routes(self):
        calls = []
        async def app(scope, receive, send):
            calls.append(scope["path"])
            await send({"type": "http.response.start", "status": 204, "headers": []})
            await send({"type": "http.response.body", "body": b""})
        wrapped = internal_only(app)

        async def call(path, method="GET", query=b"", raw_path=None, scheme="https"):
            events = []
            scope = {"type": "http", "scheme": scheme, "method": method, "path": path,
                     "raw_path": raw_path if raw_path is not None else path.encode(), "query_string": query}
            async def receive(): return {"type": "http.request", "body": b"", "more_body": False}
            async def send(message): events.append(message)
            await wrapped(scope, receive, send)
            return next(m["status"] for m in events if m["type"] == "http.response.start")

        self.assertEqual(asyncio.run(call("/internal/v1/projects/demo/versions/" + "a"*64 + "/archive")), 204)
        self.assertEqual(asyncio.run(call("/api/v1/me")), 404)
        self.assertEqual(asyncio.run(call("/internal/v1/projects/demo/versions/" + "a"*64 + "/archive", query=b"x=1")), 404)
        self.assertEqual(asyncio.run(call("/internal/v1/projects/%64emo/versions/" + "a"*64 + "/archive", raw_path=b"/internal/v1/projects/%64emo/versions/" + b"a"*64 + b"/archive")), 404)
        self.assertEqual(asyncio.run(call("/internal/v1/projects/demo/versions/" + "a"*64 + "/archive", method="POST")), 404)
        self.assertEqual(calls, ["/internal/v1/projects/demo/versions/" + "a"*64 + "/archive"])

    def test_protocol_rejects_non_pinned_uvicorn_and_closes_bad_peer(self):
        with patch("crawler_management.mtls.importlib.metadata.version", return_value="0.99.0"):
            with self.assertRaisesRegex(RuntimeError, "UVICORN_VERSION_UNSUPPORTED"):
                make_worker_http_protocol("workers.example.invalid")
        protocol_type = make_worker_http_protocol("workers.example.invalid")
        # Exercise connection_made with a deliberately non-TLS transport. The
        # base protocol accepts it; the mTLS adapter must close before ASGI.
        from uvicorn.config import Config
        from uvicorn.server import ServerState
        loop = asyncio.new_event_loop()
        try:
            protocol = protocol_type(Config(lambda scope, receive, send: None), ServerState(), {}, loop)
            transport = Transport(None)
            protocol.connection_made(transport)
            self.assertTrue(transport.closed)
            with patch("crawler_management.mtls.H11Protocol.data_received") as base:
                protocol.data_received(b"GET /internal/v1/projects/demo/versions/" + b"a"*64 + b"/archive HTTP/1.1\r\n\r\n")
                base.assert_not_called()
        finally:
            loop.close()

    def test_verified_connection_overwrites_spoofed_scope_principal(self):
        from uvicorn.config import Config
        from uvicorn.server import ServerState
        seen = []
        async def app(scope, receive, send):
            seen.append(scope[WORKER_PRINCIPAL_SCOPE_KEY])
        loop = asyncio.new_event_loop()
        try:
            protocol = make_worker_http_protocol("workers.example.invalid")(Config(app), ServerState(), {}, loop)
            transport = Transport(TLSObject())
            protocol.connection_made(transport)
            forged = WorkerPrincipal("evil", "f"*64)
            async def receive(): return {"type": "http.disconnect"}
            async def send(message): pass
            asyncio.run(protocol.app({"type": "http", WORKER_PRINCIPAL_SCOPE_KEY: forged}, receive, send))
            self.assertFalse(transport.closed)
            self.assertEqual(seen, [WorkerPrincipal("worker-01", hashlib.sha256(b"client-cert").hexdigest())])
            with patch("crawler_management.mtls.H11Protocol.data_received") as base:
                protocol.data_received(b"verified bytes")
                base.assert_called_once_with(b"verified bytes")
        finally:
            loop.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
