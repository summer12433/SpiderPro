"""Explicit opt-in Worker-only HTTPS/mTLS side listener, not a shared Edge.

The pinned Uvicorn H11 adapter carries identity from the TLS socket. This
listener never accepts proxy identity headers and never exposes management
Bearer routes. The existing management process remains loopback-only.
"""
from __future__ import annotations

import ipaddress
import os
import ssl
import stat

import uvicorn

from .mtls import internal_only, make_worker_http_protocol
from .projects import checked_path
from .service import ManagementError


def build_worker_server(app, options):
    """Validate all input and load TLS before creating/binding any socket."""
    try:
        keys = {"host", "port", "trust_domain", "server_cert_file", "server_key_file", "client_ca_file"}
        if not isinstance(options, dict) or set(options) != keys:
            raise ValueError
        host, port = options["host"], options["port"]
        address = ipaddress.ip_address(host)
        if address.is_unspecified or address.is_multicast or str(address) != host:
            raise ValueError
        if type(port) is not int or not 1024 <= port <= 65535 or port in {8000, 5432, 6379}:
            raise ValueError
        paths = {}
        for name in ("server_cert_file", "server_key_file", "client_ca_file"):
            file = checked_path(options[name])
            info = file.stat()
            if info.st_size > 1 << 20 or info.st_nlink != 1:
                raise ValueError
            if name == "server_key_file" and os.name == "posix" and stat.S_IMODE(info.st_mode) & 0o077:
                raise ValueError
            paths[name] = str(file)
        protocol = make_worker_http_protocol(options["trust_domain"])
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.verify_mode = ssl.CERT_REQUIRED
        context.load_verify_locations(cafile=paths["client_ca_file"])
        # An empty callable prevents an encrypted key from opening a terminal
        # password prompt. Credential input is not part of this service path.
        context.load_cert_chain(paths["server_cert_file"], paths["server_key_file"], password=lambda: "")
        context.set_alpn_protocols(["http/1.1"])
        if hasattr(ssl, "OP_NO_TICKET"):
            context.options |= ssl.OP_NO_TICKET
        config = uvicorn.Config(internal_only(app), host=host, port=port, http=protocol,
            ws="none", lifespan="off", proxy_headers=False, access_log=False,
            server_header=False, date_header=False, log_level="warning", limit_concurrency=64,
            timeout_keep_alive=5, timeout_graceful_shutdown=10, h11_max_incomplete_event_size=8192)
        config.load()
        config.ssl = context
        # is_ssl is also used for informational URL display; TLS itself is
        # bound by Server.startup using config.ssl above.
        config.ssl_certfile, config.ssl_keyfile = paths["server_cert_file"], paths["server_key_file"]
        return uvicorn.Server(config)
    except Exception:
        raise ManagementError("MANAGEMENT_WORKER_TLS_CONFIG_INVALID", 503) from None
