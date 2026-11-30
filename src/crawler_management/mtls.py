"""Worker-only HTTP/1.1 mTLS adapter for the internal artifact endpoints.

This is a dedicated TLS listener adapter, not an Edge/shared-443 integration.
It obtains identity solely from the TLS peer certificate exposed by the
Uvicorn transport; HTTP headers, proxy headers, CNs, and request bodies never
establish a WorkerPrincipal.
"""
from __future__ import annotations

import hashlib
import importlib.metadata
import ipaddress
import re
import ssl
from typing import Any

from uvicorn.protocols.http.h11_impl import H11Protocol

from .deployments import WorkerPrincipal


WORKER_PRINCIPAL_SCOPE_KEY = "crawler.worker_principal"
_WORKER_ID = re.compile(r"^[A-Za-z0-9._-]{1,128}$")
_ARCHIVE_PATH = re.compile(
    r"^/internal/v1/projects/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/versions/[0-9a-f]{64}/archive$"
)
_RECEIPT_PATH = re.compile(
    r"^/internal/v1/deployments/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/receipt$"
)
_PENDING_PATH = "/internal/v1/deployments/pending"


def normalize_trust_domain(value: str) -> str:
    if not isinstance(value, str) or not value or value != value.strip() or any(c in value for c in "/:?#@%"):
        raise ValueError("WORKER_MTLS_TRUST_DOMAIN_INVALID")
    try:
        return ipaddress.ip_address(value).compressed
    except ValueError:
        domain = value.lower().removesuffix(".")
        if not domain or len(domain) > 253:
            raise ValueError("WORKER_MTLS_TRUST_DOMAIN_INVALID") from None
        for label in domain.split("."):
            if (not label or len(label) > 63 or label[0] == "-" or label[-1] == "-"
                    or any(not ("a" <= c <= "z" or "0" <= c <= "9" or c == "-") for c in label)):
                raise ValueError("WORKER_MTLS_TRUST_DOMAIN_INVALID")
        return domain


def _worker_uri(value: str, trust_domain: str) -> str | None:
    """Accept only the exact canonical SPIFFE URI form, never URL aliases."""
    if not isinstance(value, str) or "%" in value or "\\" in value:
        return None
    prefix = f"spiffe://{trust_domain}/workers/"
    if not value.startswith(prefix):
        return None
    worker_id = value[len(prefix):]
    if not _WORKER_ID.fullmatch(worker_id) or worker_id in {".", ".."}:
        return None
    if value != prefix + worker_id:
        return None
    return worker_id


def principal_from_tls_object(tls_object: Any, trust_domain: str) -> WorkerPrincipal:
    """Build a principal only from a completed, certificate-required TLS peer."""
    domain = normalize_trust_domain(trust_domain)
    if tls_object is None:
        raise ValueError("WORKER_MTLS_TLS_REQUIRED")
    try:
        context = tls_object.context
        version = tls_object.version()
        der = tls_object.getpeercert(binary_form=True)
        decoded = tls_object.getpeercert()
    except Exception:
        raise ValueError("WORKER_MTLS_PEER_CERTIFICATE_REQUIRED") from None
    if context is None or context.verify_mode != ssl.CERT_REQUIRED or version not in {"TLSv1.2", "TLSv1.3"}:
        raise ValueError("WORKER_MTLS_VERIFIED_TLS_REQUIRED")
    if not isinstance(der, bytes) or not der or not isinstance(decoded, dict):
        raise ValueError("WORKER_MTLS_PEER_CERTIFICATE_REQUIRED")
    sans = decoded.get("subjectAltName", ())
    uris = [value for kind, value in sans if kind == "URI"]
    if len(uris) != 1:
        raise ValueError("WORKER_MTLS_URI_SAN_INVALID")
    worker_id = _worker_uri(uris[0], domain)
    if worker_id is None:
        raise ValueError("WORKER_MTLS_URI_SAN_INVALID")
    return WorkerPrincipal(worker_id, hashlib.sha256(der).hexdigest())


def worker_from_tls(request) -> WorkerPrincipal:
    """ASGI dependency that accepts only the private scope value from adapter."""
    if getattr(getattr(request, "url", None), "scheme", None) != "https":
        raise ValueError("WORKER_MTLS_HTTPS_REQUIRED")
    principal = request.scope.get(WORKER_PRINCIPAL_SCOPE_KEY)
    if not isinstance(principal, WorkerPrincipal):
        raise ValueError("WORKER_MTLS_PRINCIPAL_REQUIRED")
    return principal


def _not_found():
    from starlette.responses import JSONResponse

    return JSONResponse({"code": "NOT_FOUND"}, status_code=404,
                        headers={"Cache-Control": "no-store", "X-Content-Type-Options": "nosniff"})


def internal_worker_only(app):
    """Expose only GET archive and POST deployment receipt on this listener."""
    async def wrapped(scope, receive, send):
        if scope.get("type") != "http" or scope.get("scheme") != "https":
            response = _not_found()
            await response(scope, receive, send)
            return
        path = scope.get("path", "")
        raw_path = scope.get("raw_path", b"")
        method = scope.get("method")
        allowed = ((method == "GET" and (_ARCHIVE_PATH.fullmatch(path) or path == _PENDING_PATH)) or
                   (method == "POST" and _RECEIPT_PATH.fullmatch(path)))
        if (not allowed or scope.get("query_string", b"") or
                not isinstance(raw_path, bytes) or raw_path != path.encode("ascii", errors="ignore")):
            response = _not_found()
            await response(scope, receive, send)
            return
        await app(scope, receive, send)
    return wrapped


def make_worker_http_protocol(trust_domain: str):
    """Return Uvicorn's H11 protocol subclass bound to a fixed trust domain.

    Uvicorn's TLS server must independently be configured with
    CERT_REQUIRED, TLSv1.2+, and the operator-provided client CA. This protocol
    verifies those settings again and rejects the connection before ASGI if
    the TLS peer identity cannot be extracted.
    """
    try:
        uvicorn_version = importlib.metadata.version("uvicorn")
    except importlib.metadata.PackageNotFoundError:
        raise RuntimeError("WORKER_MTLS_UVICORN_UNAVAILABLE") from None
    if uvicorn_version != "0.34.2":
        raise RuntimeError("WORKER_MTLS_UVICORN_VERSION_UNSUPPORTED")
    domain = normalize_trust_domain(trust_domain)

    class WorkerMTLSH11Protocol(H11Protocol):
        def connection_made(self, transport):
            self._worker_peer_verified = False
            super().connection_made(transport)
            try:
                tls_object = transport.get_extra_info("ssl_object")
                principal = principal_from_tls_object(tls_object, domain)
            except Exception:
                self.transport.close()
                return

            inner = self.app

            async def authenticated_app(scope, receive, send):
                # Copy the scope, overwrite rather than preserve any caller
                # value, and do not consult HTTP headers/proxy metadata.
                authenticated_scope = dict(scope)
                authenticated_scope[WORKER_PRINCIPAL_SCOPE_KEY] = principal
                await inner(authenticated_scope, receive, send)

            self.app = authenticated_app
            self._worker_peer_verified = True

        def data_received(self, data):
            # Transport.close() is asynchronous. Buffered HTTP bytes must not
            # reach the base ASGI app after a failed peer-identity check.
            if not getattr(self, "_worker_peer_verified", False):
                self.transport.close()
                return
            super().data_received(data)

    WorkerMTLSH11Protocol.__name__ = "WorkerMTLSH11Protocol"
    return WorkerMTLSH11Protocol


# Name used by the listener composition root.
internal_only = internal_worker_only
