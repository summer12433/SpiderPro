"""Explicit loopback HTTPS for management; never a Worker identity source.

The Edge only passes through TLS. This backend independently verifies SNI,
TLS/ALPN, canonical Host and management-only paths before Bearer validation.
"""
from __future__ import annotations

import importlib.metadata
import ipaddress
import os
import re
import ssl
import stat

import uvicorn
from uvicorn.protocols.http.h11_impl import H11Protocol

from .mtls import normalize_trust_domain
from .projects import checked_path
from .service import ManagementError
_SEGMENT = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._@-]{0,127}$")


def _path_allowed(path):
    if path == "/healthz":
        return True
    if path == "/spiderpro" or path.startswith("/spiderpro/"):
        return True
    prefix = "/api/v1"
    if path == prefix:
        return True
    if not path.startswith(prefix + "/"):
        return False
    parts = path[len(prefix)+1:].split("/")
    return bool(parts) and all(_SEGMENT.fullmatch(part) for part in parts)


def _not_found():
    from starlette.responses import JSONResponse
    headers = {"Cache-Control": "no-store", "X-Content-Type-Options": "nosniff"}
    return JSONResponse({"code": "NOT_FOUND"}, status_code=404, headers=headers)


def _allowed_host(values, server_name):
    if len(values) != 1:
        return False
    try:
        raw = values[0].decode("ascii")
    except UnicodeError:
        return False
    if raw.startswith("[") or "@" in raw:
        return False
    host, separator, raw_port = raw.rpartition(":")
    if not separator:
        host, raw_port = raw, None
    if raw.count(":") != (0 if raw_port is None else 1) or host != server_name:
        return False
    if raw_port is None:
        return True
    if not raw_port.isascii() or not raw_port.isdigit() or len(raw_port) > 5:
        return False
    value = int(raw_port)
    return str(value) == raw_port and 1 <= value <= 65535


def _raw_path_matches(raw_path, path: str) -> bool:
    if not isinstance(raw_path, bytes) or not isinstance(path, str) or not path.isascii():
        return False
    expected = path.encode("ascii")
    if raw_path == expected:
        return True
    try:
        raw_ascii = raw_path.decode("ascii")
    except UnicodeError:
        return False
    # Permit percent-encoded '@' (%40) used by email-style usernames while still
    # rejecting arbitrary percent-encoding (%6d, %2f, %2e, %25, etc.).
    normalized = raw_ascii.replace("%40", "@")
    return "%" not in normalized and normalized.encode("ascii") == expected


def management_only(app, *, server_name):
    async def wrapped(scope, receive, send):
        scope.pop("crawler.worker_principal", None)
        path = scope.get("path", "")
        raw_path = scope.get("raw_path", b"")
        hosts = [v for k, v in scope.get("headers", []) if k.lower() == b"host"]
        allowed = (scope.get("type") == "http" and scope.get("scheme") == "https" and
                   _raw_path_matches(raw_path, path) and
                   _path_allowed(path) and _allowed_host(hosts, server_name))
        if not allowed:
            response = _not_found()
            await response(scope, receive, send)
            return
        await app(scope, receive, send)
    return wrapped


def _server_name(value):
    name = normalize_trust_domain(value)
    if name != value:
        raise ValueError
    try:
        ipaddress.ip_address(name)
    except ValueError:
        return name
    raise ValueError


def make_management_http_protocol():
    try:
        version = importlib.metadata.version("uvicorn")
    except importlib.metadata.PackageNotFoundError:
        raise RuntimeError("MANAGEMENT_HTTP_UVICORN_UNAVAILABLE") from None
    if version != "0.34.2":
        raise RuntimeError("MANAGEMENT_HTTP_UVICORN_VERSION_UNSUPPORTED")

    class ManagementHTTPH11Protocol(H11Protocol):
        def connection_made(self, transport):
            self._management_tls_accepted = False
            super().connection_made(transport)
            try:
                tls_object = transport.get_extra_info("ssl_object")
                context = tls_object.context
                version = tls_object.version()
                protocol = tls_object.selected_alpn_protocol()
            except Exception:
                self.transport.close()
                return
            if (context is None or context.verify_mode != ssl.CERT_NONE
                    or version not in {"TLSv1.2", "TLSv1.3"} or protocol != "http/1.1"):
                self.transport.close()
                return
            self._management_tls_accepted = True

        def data_received(self, data):
            if not getattr(self, "_management_tls_accepted", False):
                self.transport.close()
                return
            super().data_received(data)

    ManagementHTTPH11Protocol.__name__ = "ManagementHTTPH11Protocol"
    return ManagementHTTPH11Protocol


def build_management_server(app, options):
    """Validate and load TLS before opening a listening socket."""
    try:
        keys = {"host", "port", "server_name", "server_cert_file", "server_key_file"}
        if not isinstance(options, dict) or set(options) != keys:
            raise ValueError
        address = ipaddress.ip_address(options["host"])
        if (not address.is_loopback or address.is_unspecified or address.is_multicast
                or str(address) != options["host"] or getattr(address, "ipv4_mapped", None) is not None):
            raise ValueError
        port = options["port"]
        if type(port) is not int or not 1024 <= port <= 65535 or port in {8000, 5432, 6379}:
            raise ValueError
        server_name = _server_name(options["server_name"])
        paths = {}
        for name in ("server_cert_file", "server_key_file"):
            file = checked_path(options[name])
            info = file.stat()
            if info.st_size > 1 << 20 or info.st_nlink != 1:
                raise ValueError
            if name == "server_key_file" and os.name == "posix" and stat.S_IMODE(info.st_mode) & 0o077:
                raise ValueError
            paths[name] = str(file)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.verify_mode = ssl.CERT_NONE
        context.load_cert_chain(paths["server_cert_file"], paths["server_key_file"], password=lambda: "")
        context.set_alpn_protocols(["http/1.1"])
        if hasattr(ssl, "OP_NO_TICKET"):
            context.options |= ssl.OP_NO_TICKET

        def check_sni(ssl_socket, name, initial_context):
            if not isinstance(name, str) or name != server_name:
                return ssl.ALERT_DESCRIPTION_UNRECOGNIZED_NAME
            return None

        context.set_servername_callback(check_sni)
        protocol = make_management_http_protocol()
        config = uvicorn.Config(
            management_only(app, server_name=server_name), host=str(address), port=port, http=protocol,
            ws="none", lifespan="off", proxy_headers=False, access_log=False,
            server_header=False, date_header=False, log_level="warning", limit_concurrency=128,
            timeout_keep_alive=5, timeout_graceful_shutdown=10, h11_max_incomplete_event_size=8192)
        config.load()
        config.ssl = context
        config.ssl_certfile, config.ssl_keyfile = paths["server_cert_file"], paths["server_key_file"]

        server = uvicorn.Server(config)
        starter = getattr(getattr(app, "state", None), "start_background_patrol", None)
        stopper = getattr(getattr(app, "state", None), "stop_background_patrol", None)
        if callable(starter) or callable(stopper):
            orig_run = server.run

            def _run_with_patrol(sockets=None):
                if callable(starter):
                    starter()
                try:
                    return orig_run(sockets=sockets)
                finally:
                    if callable(stopper):
                        stopper()

            server.run = _run_with_patrol
        return server
    except Exception:
        raise ManagementError("MANAGEMENT_HTTPS_CONFIG_INVALID", 503) from None
