"""Persistent SpiderPro UI access proxy with verified loopback upstream HTTPS.

Browser URL http://<bind-host>:<port>/spiderpro. Upstream always uses verified HTTPS to
local management listener with manage.crawler.internal SNI/Host and http/1.1 ALPN.

Optional --token-stdin lets the operator credential stay in process memory: the
bridge then attaches it to /api/v1/* calls so the browser never holds a real
token. The token is never logged, printed, written to disk or echoed back, and
the browser's own Authorization value is never forwarded upstream.
"""
import argparse
import gzip
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import http.client
import os
from pathlib import Path
import re
import socket
import ssl
import sys
import threading
import time
from urllib.parse import unquote

UPSTREAM_IP = os.environ.get('SPIDERPRO_UPSTREAM_IP', '127.0.0.1')
UPSTREAM_PORT = int(os.environ.get('SPIDERPRO_UPSTREAM_PORT', '18445'))
UPSTREAM_NAME = os.environ.get('SPIDERPRO_UPSTREAM_SNI', 'manage.crawler.internal')
CLIENT_SOCKET_TIMEOUT_SEC = float(os.environ.get('SPIDERPRO_UI_CLIENT_TIMEOUT_SEC', '60.0'))
UPSTREAM_TIMEOUT_SEC = max(90.0, float(os.environ.get('SPIDERPRO_UPSTREAM_TIMEOUT_SEC', '660.0')))
MAX_CONCURRENT_REQUESTS = max(16, int(os.environ.get('SPIDERPRO_UI_MAX_CONCURRENCY', '128')))
MAX_UPSTREAM_RESPONSE_BYTES = max(16 * 1024**2, int(os.environ.get('SPIDERPRO_UI_MAX_RESPONSE_BYTES', str(64 * 1024**2))))


def _detect_primary_ipv4(*, ignore_bind_env: bool = False) -> str:
    if not ignore_bind_env:
        env_host = os.environ.get('SPIDERPRO_UI_BIND', '').strip()
        if env_host:
            return env_host
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.connect(('10.255.255.255', 1))
        ip = sock.getsockname()[0]
        if ip and not ip.startswith('127.'):
            return ip
    except Exception:
        pass
    finally:
        sock.close()
    return '127.0.0.1'


def _collect_local_hosts() -> set[str]:
    hosts = {'127.0.0.1', 'localhost'}
    primary = _detect_primary_ipv4(ignore_bind_env=True)
    if primary and primary != '0.0.0.0':
        hosts.add(primary)
    try:
        hn = socket.gethostname()
        if hn:
            hosts.add(hn)
            for info in socket.getaddrinfo(hn, None, socket.AF_INET):
                if info[4] and info[4][0]:
                    hosts.add(info[4][0])
    except Exception:
        pass
    return hosts


POST_PATHS = (
    re.compile(r'/api/v1/metrics/deletions/preview'),
    re.compile(r'/api/v1/metrics/deletions/confirm'),
    re.compile(r'/api/v1/projects/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/versions'),
    re.compile(r'/api/v1/projects/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/versions/[a-f0-9]{64}/deployments'),
    re.compile(r'/api/v1/deployments/[0-9a-f-]{36}/revoke'),
    re.compile(r'/api/v1/deployments/renew-active'),
    re.compile(r'/api/v1/runs'),
    re.compile(r'/api/v1/runs/[0-9a-f-]{36}/cancel'),
    re.compile(r'/api/v1/schedules'),
    re.compile(r'/api/v1/schedules/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/state'),
    re.compile(r'/api/v1/schedules/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/trigger'),
    re.compile(r'/api/v1/environments/browsers'),
    re.compile(r'/api/v1/environments/runtimes'),
    re.compile(r'/api/v1/environments/runtimes/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/state'),
    re.compile(r'/api/v1/environments/runtimes/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/probe'),
    re.compile(r'/api/v1/environments/runtimes/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/provision'),
    re.compile(r'/api/v1/environments/runtimes/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/packages'),
    re.compile(r'/api/v1/environments/runtimes/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/packages/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/delete'),
    re.compile(r'/api/v1/environments/runtimes/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/npm-packages'),
    re.compile(r'/api/v1/environments/runtimes/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/npm-packages/delete'),
    re.compile(r'/api/v1/environments/runtimes/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/sync-nodes'),
    re.compile(r'/api/v1/environments/runtimes/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/shell'),
    re.compile(r'/api/v1/environments/runtimes/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/debug-code'),
    re.compile(r'/api/v1/environments/runtimes/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/admin'),
    re.compile(r'/api/v1/environments/mirrors'),
    re.compile(r'/api/v1/environments/mirrors/delete'),
    re.compile(r'/api/v1/environments/mirrors/speed-test'),
    re.compile(r'/api/v1/environments/distributed'),
    re.compile(r'/api/v1/environments/discover'),
    re.compile(r'/api/v1/environments/python-versions'),
    re.compile(r'/api/v1/environments/workers/[A-Za-z0-9._-]{1,128}/disks'),
    re.compile(r'/api/v1/environments/install-options'),
    re.compile(r'/api/v1/environments/install-options/[0-9a-f-]{36}/lifecycle'),
    re.compile(r'/api/v1/environments/install-options/[0-9a-f-]{36}/stage-cache'),
    re.compile(r'/api/v1/alerts/rules'),
    re.compile(r'/api/v1/alerts/rules/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/state'),
    re.compile(r'/api/v1/alerts/rules/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/evaluate'),
    re.compile(r'/api/v1/alerts/events/[0-9a-f-]{36}/ack'),
    re.compile(r'/api/v1/notifications/channels'),
    re.compile(r'/api/v1/notifications/channels/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/state'),
    re.compile(r'/api/v1/notifications/channels/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/test'),
    re.compile(r'/api/v1/notifications/retry-queue/process'),
    re.compile(r'/api/v1/access/policies'),
    re.compile(r'/api/v1/access/policies/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/state'),
    re.compile(r'/api/v1/access/check'),
    re.compile(r'/api/v1/access/credentials/rotate'),
    re.compile(r'/api/v1/files'),
    re.compile(r'/api/v1/files/runs/[0-9a-f-]{36}/archive'),
    re.compile(r'/api/v1/files/[0-9a-f-]{36}/state'),
    re.compile(r'/api/v1/settings/checkpoints'),
    re.compile(r'/api/v1/settings/check-update'),
    re.compile(r'/api/v1/settings/releases'),
    re.compile(r'/api/v1/settings/releases/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/stage'),
    re.compile(r'/api/v1/templates/catalog'),
    re.compile(r'/api/v1/templates/catalog/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/state'),
    re.compile(r'/api/v1/schedules/due/run'),
    re.compile(r'/api/v1/runs/reconcile-expired'),
    re.compile(r'/api/v1/workers/register'),
    re.compile(r'/api/v1/workers/probe-connectivity'),
    re.compile(r'/api/v1/workers/bootstrap-package'),
    re.compile(r'/api/v1/workers/[A-Za-z0-9._-]{1,128}/bootstrap-complete'),
    re.compile(r'/api/v1/workers/schedule-check'),
    re.compile(r'/api/v1/workers/join-tokens'),
    re.compile(r'/api/v1/workers/[A-Za-z0-9._-]{1,128}/join'),
    re.compile(r'/api/v1/workers/[A-Za-z0-9._-]{1,128}/poll'),
    re.compile(r'/api/v1/workers/[A-Za-z0-9._-]{1,128}/probe-result'),
    re.compile(r'/api/v1/workers/[A-Za-z0-9._-]{1,128}/state'),
    re.compile(r'/api/v1/workers/[A-Za-z0-9._-]{1,128}/delete'),
    re.compile(r'/api/v1/workers/[A-Za-z0-9._-]{1,128}/telemetry'),
    re.compile(r'/api/v1/workers/[A-Za-z0-9._-]{1,128}/telemetry/collect'),
    re.compile(r'/api/v1/workers/[A-Za-z0-9._-]{1,128}/journal-maintenance'),
    re.compile(r'/api/v1/projects/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/pointers'),
    re.compile(r'/api/v1/projects/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/versions/from-edits'),
    re.compile(r'/api/v1/projects/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/debug-run'),
    re.compile(r'/api/v1/projects/git-sync'),
    re.compile(r'/api/v1/projects/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/git-pull'),
    re.compile(r'/api/v1/workflows'),
    re.compile(r'/api/v1/workflows/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/trigger'),
    re.compile(r'/api/v1/workflows/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/webhook'),
    re.compile(r'/api/v1/workflows/hooks/[A-Za-z0-9_-]{20,128}'),
    re.compile(r'/api/v1/schedules/automation/tick'),
    re.compile(r'/api/v1/schedules/unattended/config'),
    re.compile(r'/api/v1/schedules/unattended/patrol'),
    re.compile(r'/api/v1/files/purge-expired'),
    re.compile(r'/api/v1/audit/export'),
    re.compile(r'/api/v1/users'),
    re.compile(r'/api/v1/users/login'),
    re.compile(r'/api/v1/users/logout'),
    re.compile(r'/api/v1/users/bridge-resume'),
    re.compile(r'/api/v1/users/me/password'),
    re.compile(r'/api/v1/users/[A-Za-z0-9](?:[A-Za-z0-9._@-]|%40){0,63}/update'),
    re.compile(r'/api/v1/users/[A-Za-z0-9](?:[A-Za-z0-9._@-]|%40){0,63}/delete'),
    re.compile(r'/api/v1/settings/env-vars'),
    re.compile(r'/api/v1/settings/env-vars/[A-Z][A-Z0-9_]{0,63}/delete'),
    re.compile(r'/api/v1/logs/cleanup'),
    re.compile(r'/api/v1/ai/settings'),
    re.compile(r'/api/v1/ai/bots'),
    re.compile(r'/api/v1/ai/chat'),
    re.compile(r'/api/v1/ai/messages/clear'),
    re.compile(r'/api/v1/ai/models'),
    re.compile(r'/api/v1/settings/email'),
    re.compile(r'/api/v1/settings/email/test'),
    re.compile(r'/api/v1/spiderpro/entities'),
    re.compile(r'/api/v1/spiderpro/tasks'),
    re.compile(r'/api/v1/spiderpro/workflows/save'),
    re.compile(r'/api/v1/spiderpro/workflows/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/run'),
    re.compile(r'/api/v1/spiderpro/alerts-action'),
    re.compile(r'/api/v1/taskpyro/entities'),
    re.compile(r'/api/v1/taskpyro/tasks'),
    re.compile(r'/api/v1/taskpyro/workflows/save'),
    re.compile(r'/api/v1/taskpyro/workflows/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/run'),
    re.compile(r'/api/v1/taskpyro/alerts-action'),
)


class Upstream(http.client.HTTPSConnection):
    def connect(self):
        raw = socket.create_connection((UPSTREAM_IP, UPSTREAM_PORT), timeout=self.timeout)
        self.sock = self._context.wrap_socket(raw, server_hostname=UPSTREAM_NAME)


_REAL_UPSTREAM = Upstream
_UPSTREAM_POOL_LOCK = threading.Lock()
_UPSTREAM_POOL: list[tuple[float, http.client.HTTPSConnection]] = []
_UPSTREAM_POOL_MAX = 12
_UPSTREAM_POOL_TTL = 4.0
_GZIP_CONTENT_PREFIXES = (
    'text/',
    'application/json',
    'application/javascript',
    'application/x-javascript',
)


def _prune_expired_locked(now: float) -> list[http.client.HTTPSConnection]:
    stale: list[http.client.HTTPSConnection] = []
    fresh: list[tuple[float, http.client.HTTPSConnection]] = []
    for ts, conn in _UPSTREAM_POOL:
        if (now - ts) <= _UPSTREAM_POOL_TTL and getattr(conn, 'sock', None) is not None:
            fresh.append((ts, conn))
        else:
            stale.append(conn)
    _UPSTREAM_POOL[:] = fresh
    return stale


def _checkout_upstream(ctx, timeout: float, allow_pool: bool):
    stale: list[http.client.HTTPSConnection] = []
    chosen = None
    if allow_pool and Upstream is _REAL_UPSTREAM:
        now = time.monotonic()
        with _UPSTREAM_POOL_LOCK:
            stale = _prune_expired_locked(now)
            if _UPSTREAM_POOL:
                _ts, chosen = _UPSTREAM_POOL.pop()
    for c in stale:
        try:
            c.close()
        except Exception:
            pass
    if chosen is not None:
        chosen.timeout = timeout
        return chosen, True
    return Upstream(UPSTREAM_NAME, context=ctx, timeout=timeout), False


def _return_upstream(conn, reusable: bool) -> None:
    if reusable and Upstream is _REAL_UPSTREAM and getattr(conn, 'sock', None) is not None:
        now = time.monotonic()
        to_close: list[http.client.HTTPSConnection] = []
        with _UPSTREAM_POOL_LOCK:
            to_close = _prune_expired_locked(now)
            if len(_UPSTREAM_POOL) < _UPSTREAM_POOL_MAX:
                _UPSTREAM_POOL.append((now, conn))
            else:
                to_close.append(conn)
        for c in to_close:
            try:
                c.close()
            except Exception:
                pass
        return
    try:
        conn.close()
    except Exception:
        pass


def _ensure_secure_cookie(set_cookie_val: str) -> str:
    if '; secure' in set_cookie_val.lower() or set_cookie_val.lower().endswith(';secure'):
        return set_cookie_val
    return set_cookie_val + '; Secure'


_HOST_HEADER_RE = re.compile(r'[A-Za-z0-9._:\[\]-]{1,128}')


def _split_host_port(host_lower: str) -> tuple[str, int | None]:
    if host_lower.startswith('['):
        if ']:' in host_lower:
            h, p = host_lower.rsplit(':', 1)
            return h, (int(p) if p.isdigit() else None)
        return host_lower, None
    if host_lower.count(':') == 1:
        h, p = host_lower.rsplit(':', 1)
        return h, (int(p) if p.isdigit() else None)
    return host_lower, None


def _origin_matches_host(origin: str, matched_host: str) -> bool:
    origin_l = (origin or '').strip().lower()
    scheme, sep, origin_netloc = origin_l.partition('://')
    if sep != '://' or scheme not in ('http', 'https') or not _HOST_HEADER_RE.fullmatch(origin_netloc):
        return False
    default_port = 443 if scheme == 'https' else 80
    o_host, o_port = _split_host_port(origin_netloc)
    h_host, h_port = _split_host_port((matched_host or '').strip().lower())
    return o_host == h_host and (o_port if o_port is not None else default_port) == (h_port if h_port is not None else default_port)


def _sanitize_redirect_path(raw_path: str) -> str:
    if (
        not raw_path.startswith('/')
        or raw_path.startswith('//')
        or '#' in raw_path
        or '\\' in raw_path
        or '..' in raw_path
    ):
        return '/spiderpro'
    out: list[str] = []
    for ch in raw_path:
        code = ord(ch)
        if code <= 0x1F or code == 0x7F or ch in (' ', '\t'):
            return '/spiderpro'
        if code >= 0x80:
            out.append(f'%{code:02X}')
        else:
            out.append(ch)
    sanitized = ''.join(out)
    if len(sanitized) > 2048:
        return '/spiderpro'
    return sanitized


def _resolve_fallback_host(bind_host: str, listen_port: int) -> str:
    port_env = os.environ.get('SPIDERPRO_UI_PORT', '').strip()
    eff_port = int(port_env) if (port_env.isdigit() and 1 <= int(port_env) <= 65535) else int(listen_port)
    host = (bind_host or '').strip()
    if not host or host in ('0.0.0.0', '::', '[::]'):
        pub_raw = os.environ.get('SPIDERPRO_PUBLIC_HOST', '').strip()
        cand = ''
        if pub_raw:
            for item in pub_raw.split(','):
                h = item.strip()
                if h and h not in ('0.0.0.0', '::', '[::]') and _HOST_HEADER_RE.fullmatch(h):
                    cand = h
                    break
        if not cand:
            detected = _detect_primary_ipv4(ignore_bind_env=True)
            cand = detected if detected and detected not in ('0.0.0.0', '::') else '127.0.0.1'
        host = cand
    if host.startswith('['):
        return host if ']:' in host else f'{host}:{eff_port}'
    if host.count(':') > 1:
        return f'[{host}]:{eff_port}'
    if ':' in host:
        return host
    return f'{host}:{eff_port}'


def _build_https_redirect_response(
    raw_head: bytes,
    fallback_host: str,
    allowed_host_headers=None,
    *,
    allow_any_host: bool = False,
) -> bytes:
    text = raw_head.decode('latin-1', 'replace')
    lines = text.split('\r\n')
    req_line = lines[0] if lines else ''
    parts = req_line.split(' ')
    raw_path = _sanitize_redirect_path(parts[1]) if len(parts) >= 2 else '/spiderpro'
    host_val = fallback_host if (fallback_host and _HOST_HEADER_RE.fullmatch(fallback_host)) else '127.0.0.1'
    allowed_lower = {str(h).lower() for h in allowed_host_headers} if allowed_host_headers is not None else None
    for ln in lines[1:]:
        if ln.lower().startswith('host:'):
            cand = ln.split(':', 1)[1].strip()
            if cand and _HOST_HEADER_RE.fullmatch(cand):
                cand_l = cand.lower()
                if allow_any_host or (allowed_lower is not None and cand_l in allowed_lower):
                    host_val = cand_l
                elif allowed_lower is None and cand_l == host_val.lower():
                    host_val = cand_l
            break
    loc = f'https://{host_val}{raw_path}'
    return (
        'HTTP/1.1 308 Permanent Redirect\r\n'
        f'Location: {loc}\r\n'
        'Content-Length: 0\r\n'
        'Cache-Control: no-store\r\n'
        'Connection: close\r\n\r\n'
    ).encode('ascii')


class TLSAutoUpgradeHTTPServer(ThreadingHTTPServer):
    """ThreadingHTTPServer with native TLS 1.2+, bounded concurrency, and HTTP->HTTPS 308 upgrade."""

    def __init__(self, server_address, handler_cls, *, tls_context=None, fallback_host='127.0.0.1'):
        self.tls_context = tls_context
        self.fallback_host = fallback_host
        self._conn_sem = threading.BoundedSemaphore(MAX_CONCURRENT_REQUESTS)
        self._socket_sem = threading.BoundedSemaphore(max(512, MAX_CONCURRENT_REQUESTS * 4))
        super().__init__(server_address, handler_cls)

    def _reject_overloaded_socket(self, request, *, is_tls: bool) -> None:
        try:
            if not is_tls:
                request.settimeout(2.0)
                request.sendall(
                    b'HTTP/1.1 503 Service Unavailable\r\n'
                    b'Content-Type: application/json\r\n'
                    b'Content-Length: 36\r\n'
                    b'Connection: close\r\n\r\n'
                    b'{"code":"PROXY_CONCURRENCY_LIMITED"}'
                )
        except Exception:
            pass
        finally:
            self.shutdown_request(request)

    def process_request_thread(self, request, client_address):
        is_tls = getattr(self, 'tls_context', None) is not None
        sock_sem = getattr(self, '_socket_sem', None)
        conn_sem = getattr(self, '_conn_sem', None)
        if sock_sem is not None and not sock_sem.acquire(blocking=False):
            self._reject_overloaded_socket(request, is_tls=is_tls)
            return
        try:
            # Bound handshake / immediate overload with _conn_sem, then release before keep-alive idle loop;
            # Handler.forward() acquires _conn_sem around actual upstream forwarding.
            if conn_sem is not None and not conn_sem.acquire(blocking=False):
                self._reject_overloaded_socket(request, is_tls=is_tls)
                return
            try:
                if is_tls:
                    try:
                        request.settimeout(5.0)
                        first = request.recv(1, socket.MSG_PEEK)
                        if not first:
                            self.shutdown_request(request)
                            return
                        if first != b'\x16':
                            # Plain HTTP hit an HTTPS port: issue a clean 308 upgrade redirect without accepting credentials
                            raw_head = request.recv(4096)
                            resp = _build_https_redirect_response(
                                raw_head,
                                self.fallback_host,
                                allowed_host_headers=getattr(self, 'allowed_host_headers', None),
                                allow_any_host=bool(getattr(self, 'allow_any_host', False)),
                            )
                            request.sendall(resp)
                            self.shutdown_request(request)
                            return
                        tls_sock = self.tls_context.wrap_socket(request, server_side=True)
                        tls_sock.settimeout(CLIENT_SOCKET_TIMEOUT_SEC)
                        request = tls_sock
                    except Exception:
                        self.shutdown_request(request)
                        return
                else:
                    try:
                        request.settimeout(CLIENT_SOCKET_TIMEOUT_SEC)
                    except Exception:
                        pass
            finally:
                if conn_sem is not None:
                    conn_sem.release()
            super().process_request_thread(request, client_address)
        finally:
            if sock_sem is not None:
                sock_sem.release()


class Handler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'
    server_version = 'CrawlerAcceptanceLoopback'

    def log_message(self, *_args):
        pass

    def send_error_code(self, code, body=b'{"code":"LOCAL_BRIDGE_REQUEST_REJECTED"}'):
        try:
            self.send_response(code)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(body)))
            self.send_header('Cache-Control', 'no-store')
            self.send_header('X-Content-Type-Options', 'nosniff')
            self.send_header('X-Frame-Options', 'DENY')
            self.send_header('Referrer-Policy', 'no-referrer')
            if getattr(self.server, 'tls_context', None) is not None:
                self.send_header('Strict-Transport-Security', 'max-age=31536000; includeSubDomains')
            self.send_header('Connection', 'close')
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, ssl.SSLError, OSError):
            pass
        finally:
            self.close_connection = True

    def forward(self):
        host_headers = self.headers.get_all('Host') or []
        allow_any_host = bool(getattr(self.server, 'allow_any_host', False))
        if len(host_headers) != 1:
            return self.send_error_code(403)
        matched_host = host_headers[0].strip()
        if not _HOST_HEADER_RE.fullmatch(matched_host):
            return self.send_error_code(403)
        matched_host_lower = matched_host.lower()
        if not allow_any_host:
            allowed_set = getattr(self.server, 'allowed_host_headers', ())
            if matched_host_lower not in allowed_set and matched_host_lower not in {str(h).lower() for h in allowed_set}:
                return self.send_error_code(403)
        origin = self.headers.get('Origin')
        if origin and not _origin_matches_host(origin, matched_host_lower):
            return self.send_error_code(403)
        if self.headers.get('Sec-Fetch-Site') == 'cross-site': return self.send_error_code(403)
        if '#' in self.path or '\\' in self.path or '..' in self.path or len(self.path) > 2048:
            return self.send_error_code(400)
        raw_read, sep, raw_query = self.path.partition('?')
        if '%' in raw_read:
            decoded_read = unquote(raw_read)
            if '..' in decoded_read or '\\' in decoded_read or '\x00' in decoded_read or '#' in decoded_read:
                return self.send_error_code(400)
        read = raw_read.replace('%40', '@') if '%40' in raw_read else raw_read
        upstream_path = f'{read}?{raw_query}' if sep else read
        require_auth = bool(getattr(self.server, 'require_auth', False))
        is_tls = getattr(self.server, 'tls_context', None) is not None
        if require_auth and read == '/api/v1/users/bridge-resume':
            return self.send_error_code(403)
        if self.command == 'GET':
            if read in ('/', '/spiderpro/'):
                self.send_response(302)
                self.send_header('Location', '/spiderpro')
                self.send_header('Content-Length', '0')
                self.send_header('Cache-Control', 'no-store')
                self.end_headers()
                return
            if read == '/favicon.ico':
                self.send_response(204)
                self.send_header('Content-Length', '0')
                self.send_header('Cache-Control', 'no-store')
                self.end_headers()
                return
            if read not in ('/spiderpro', '/spiderpro/app.js', '/spiderpro/app.css', '/spiderpro/redesign.css', '/healthz') and not re.fullmatch(r'/api/v1/(?:[A-Za-z0-9_./@-]|%[0-9A-Fa-f]{2})+', read):
                return self.send_error_code(404)
        elif self.command == 'POST':
            if not any(pattern.fullmatch(raw_read) or pattern.fullmatch(read) for pattern in POST_PATHS):
                return self.send_error_code(405)
        else:
            return self.send_error_code(405)
        lengths = self.headers.get_all('Content-Length') or []
        if self.headers.get('Transfer-Encoding') or len(lengths) > 1 or (lengths and not re.fullmatch('[0-9]{1,10}', lengths[0])):
            return self.send_error_code(400)
        size = int(lengths[0]) if lengths else 0
        if size > 32 * 1024**2: return self.send_error_code(413)
        body = self.rfile.read(size) if size else None
        headers = {
            'Host': UPSTREAM_NAME,
            'X-Forwarded-Host': matched_host_lower,
            'X-Forwarded-Proto': 'https' if is_tls else 'http',
            'X-Forwarded-For': str(self.client_address[0]) if self.client_address else '127.0.0.1',
        }
        for name in ('Authorization', 'Content-Type', 'Idempotency-Key', 'X-Archive-SHA256'):
            values = self.headers.get_all(name) or []
            if len(values) > 1: return self.send_error_code(400)
            if values: headers[name] = values[0]
        if 'gzip' in (self.headers.get('Accept-Encoding') or '').lower() and read != '/spiderpro':
            headers['Accept-Encoding'] = 'gzip'
        cookie_raw = '; '.join(self.headers.get_all('Cookie') or [])
        cookie_match = re.search(r'(?:^|;\s*)tp_session=([A-Za-z0-9_-]{3,160})(?:;|$)', cookie_raw)
        cookie_tp_ses = cookie_match.group(1) if cookie_match else ''
        has_valid_cookie_sess = bool(re.fullmatch(r'tpsess_[A-Za-z0-9_-]{32,128}', cookie_tp_ses))
        is_logged_out = (cookie_tp_ses == 'logged_out')
        token = '' if require_auth else getattr(self.server, 'operator_token', '')
        if token and read.startswith('/api/v1/') and not is_logged_out:
            headers['Authorization'] = 'Bearer ' + token
        if has_valid_cookie_sess and read.startswith('/api/v1/') and read not in ('/api/v1/users/login', '/api/v1/users/bridge-resume'):
            headers['Authorization'] = 'Bearer ' + cookie_tp_ses
        sp_ses = (self.headers.get_all('X-SpiderPro-Session') or []) + (self.headers.get_all('X-TaskPyro-Session') or [])
        if len(sp_ses) > 1: return self.send_error_code(400)
        if len(sp_ses) == 1 and read.startswith('/api/v1/'):
            if not re.fullmatch(r'tpsess_[A-Za-z0-9_-]{32,128}', sp_ses[0]):
                return self.send_error_code(400)
            headers['Authorization'] = 'Bearer ' + sp_ses[0]
        conn_sem = getattr(self.server, '_conn_sem', None)
        if conn_sem is not None and not conn_sem.acquire(blocking=False):
            return self.send_error_code(503, body=b'{"code":"PROXY_CONCURRENCY_LIMITED"}')
        allow_pool = (self.command == 'GET')
        connection = None
        reusable = False
        try:
            connection, from_pool = _checkout_upstream(self.server.upstream_context, UPSTREAM_TIMEOUT_SEC, allow_pool)
            try:
                try:
                    connection.request(self.command, upstream_path, body=body, headers=headers)
                    response = connection.getresponse()
                    payload = response.read(MAX_UPSTREAM_RESPONSE_BYTES + 1)
                except (
                    http.client.HTTPException,
                    ssl.SSLError,
                    BrokenPipeError,
                    ConnectionResetError,
                    ConnectionAbortedError,
                ):
                    if not from_pool:
                        raise
                    try:
                        connection.close()
                    except Exception:
                        pass
                    connection = Upstream(UPSTREAM_NAME, context=self.server.upstream_context, timeout=UPSTREAM_TIMEOUT_SEC)
                    from_pool = False
                    connection.request(self.command, upstream_path, body=body, headers=headers)
                    response = connection.getresponse()
                    payload = response.read(MAX_UPSTREAM_RESPONSE_BYTES + 1)
                if len(payload) > MAX_UPSTREAM_RESPONSE_BYTES:
                    reusable = False
                    self.send_error_code(502)
                    return
                resp_status = response.status
                resp_conn_hdr = (response.getheader('Connection') or '').lower()
                reusable = allow_pool and (not getattr(response, 'will_close', True)) and ('close' not in resp_conn_hdr)
                upstream_enc = response.getheader('Content-Encoding')
                ctype = (response.getheader('Content-Type') or '').lower()
                forwarded_headers = []
                for name in ('Content-Type', 'Content-Disposition', 'Content-Security-Policy', 'X-Content-Type-Options', 'WWW-Authenticate'):
                    value = response.getheader(name)
                    if value:
                        forwarded_headers.append((name, value))
                set_cookies = list(response.msg.get_all('Set-Cookie') or [])
            except Exception:
                reusable = False
                self.send_error_code(502)
                return
            finally:
                if connection is not None:
                    _return_upstream(connection, reusable)
        finally:
            if conn_sem is not None:
                conn_sem.release()

        if read == '/spiderpro' and resp_status == 200:
            if require_auth:
                sess_mode = b'session' if has_valid_cookie_sess else b'auth_required'
                marker = b'<meta name="crawler-bridge-session" content="' + sess_mode + b'">'
                if b'</head>' in payload:
                    payload = payload.replace(b'</head>', marker + b'</head>', 1)
            elif getattr(self.server, 'operator_token', ''):
                sess_mode = b'logged_out' if is_logged_out else b'operator'
                marker = b'<meta name="crawler-bridge-session" content="' + sess_mode + b'">'
                if b'</head>' in payload:
                    payload = payload.replace(b'</head>', marker + b'</head>', 1)
        client_accept_gzip = 'gzip' in (self.headers.get('Accept-Encoding') or '').lower()
        out_enc = upstream_enc
        if (
            client_accept_gzip
            and not upstream_enc
            and resp_status == 200
            and len(payload) >= 1024
            and any(ctype.startswith(p) for p in _GZIP_CONTENT_PREFIXES)
        ):
            gz_payload = gzip.compress(payload, compresslevel=5)
            if len(gz_payload) < len(payload):
                payload = gz_payload
                out_enc = 'gzip'
        # Downstream response write is isolated from upstream 502 error handling so a client
        # disconnect never emits corrupt 502 bytes after headers or drops a healthy upstream socket.
        try:
            self.send_response(resp_status)
            for name, value in forwarded_headers:
                self.send_header(name, value)
            if out_enc:
                self.send_header('Content-Encoding', out_enc)
            if any(ctype.startswith(p) for p in _GZIP_CONTENT_PREFIXES):
                self.send_header('Vary', 'Accept-Encoding')
            self.send_header('X-Frame-Options', 'DENY')
            self.send_header('Referrer-Policy', 'no-referrer')
            if is_tls:
                self.send_header('Strict-Transport-Security', 'max-age=31536000; includeSubDomains')
            for set_cookie in set_cookies:
                self.send_header('Set-Cookie', _ensure_secure_cookie(set_cookie) if is_tls else set_cookie)
            self.send_header('Cache-Control', 'no-store')
            self.send_header('Content-Length', str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, ssl.SSLError, OSError):
            self.close_connection = True

    do_GET = forward
    do_POST = forward
    do_PUT = forward
    do_DELETE = forward
    do_PATCH = forward


def _build_server_tls_context(cert_path: Path, key_path: Path) -> ssl.SSLContext:
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    ctx.load_cert_chain(certfile=str(cert_path), keyfile=str(key_path))
    ctx.set_alpn_protocols(['http/1.1'])
    return ctx


def _build_allowed_host_headers(
    allowed_hosts: set[str],
    listen_port: int,
    external_ui_port: str = '',
) -> set[str]:
    """Expand configured allowed hosts to cover :443/:80 reverse proxies, listen port, and custom SPIDERPRO_UI_PORT."""
    ports: set[int] = {int(listen_port), 443, 80}
    ext_raw = str(external_ui_port or '').strip()
    if ext_raw.isdigit() and 1 <= int(ext_raw) <= 65535:
        ports.add(int(ext_raw))
    headers: set[str] = set()
    for raw in allowed_hosts:
        h = str(raw or '').strip().lower()
        if not h or not _HOST_HEADER_RE.fullmatch(h):
            continue
        if h.startswith('['):
            if ']:' in h:
                headers.add(h)
                base_h, port_v = _split_host_port(h)
                if port_v in (443, 80):
                    headers.add(base_h)
            else:
                headers.add(h)
                for p in ports:
                    headers.add(f'{h}:{p}')
        elif h.count(':') > 1:
            bracketed = f'[{h}]'
            headers.add(bracketed)
            for p in ports:
                headers.add(f'{bracketed}:{p}')
        elif ':' in h:
            headers.add(h)
            base_h, port_v = _split_host_port(h)
            if port_v in (443, 80):
                headers.add(base_h)
        else:
            headers.add(h)
            for p in ports:
                headers.add(f'{h}:{p}')
    return headers


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--ca', type=Path, required=True)
    parser.add_argument('--bind', default='', help='bind address (defaults to SPIDERPRO_UI_BIND or primary host IPv4)')
    parser.add_argument('--port', type=int, default=18446)
    parser.add_argument('--token-stdin', action='store_true',
                        help='read the operator token from stdin once and keep it in memory only')
    parser.add_argument('--require-auth', action='store_true',
                        help='disable bridge auto-admin token injection and require interactive user login')
    parser.add_argument('--tls-cert', type=Path, default=None, help='PEM certificate file to serve native HTTPS')
    parser.add_argument('--tls-key', type=Path, default=None, help='PEM private key file to serve native HTTPS')
    args = parser.parse_args()
    if not 1024 <= args.port <= 65535: raise ValueError('LOCAL_PORT_INVALID')
    require_auth = bool(args.require_auth or os.environ.get('SPIDERPRO_REQUIRE_AUTH', '').strip().lower() in ('1', 'true', 'yes'))
    tls_cert = args.tls_cert or (Path(os.environ['SPIDERPRO_TLS_CERT']) if os.environ.get('SPIDERPRO_TLS_CERT', '').strip() else None)
    tls_key = args.tls_key or (Path(os.environ['SPIDERPRO_TLS_KEY']) if os.environ.get('SPIDERPRO_TLS_KEY', '').strip() else None)
    if bool(tls_cert) != bool(tls_key):
        raise SystemExit('LOCAL_BRIDGE_TLS_PAIR_REQUIRED')
    server_tls_ctx = _build_server_tls_context(tls_cert, tls_key) if (tls_cert and tls_key) else None
    bind_host = (args.bind or _detect_primary_ipv4()).strip()
    token = ''
    if args.token_stdin and not require_auth:
        raw = sys.stdin.readline().strip() if not sys.stdin.closed else ''
        if not re.fullmatch(r'[A-Za-z0-9_-]{32,256}', raw):
            raise SystemExit('LOCAL_BRIDGE_TOKEN_INVALID')
        token = raw
        # Drop the only copy that lived in the launcher pipe.
        raw = ''
    try:
        sys.stdin.close()
    except Exception:
        pass
    context = ssl.create_default_context(cafile=str(args.ca))
    context.set_alpn_protocols(['http/1.1'])
    fallback_host = _resolve_fallback_host(bind_host, args.port)
    server = TLSAutoUpgradeHTTPServer((bind_host, args.port), Handler, tls_context=server_tls_ctx, fallback_host=fallback_host)
    server.upstream_context = context
    server.operator_token = token
    server.require_auth = require_auth
    allowed_hosts = _collect_local_hosts()
    if bind_host and bind_host != '0.0.0.0':
        allowed_hosts.add(bind_host)
    extra_public = os.environ.get('SPIDERPRO_ALLOWED_HOSTS', '').strip()
    server.allow_any_host = (extra_public == '*')
    if extra_public and extra_public != '*':
        for h in extra_public.split(','):
            if h.strip():
                allowed_hosts.add(h.strip())
    server.allowed_host_headers = _build_allowed_host_headers(
        allowed_hosts,
        args.port,
        os.environ.get('SPIDERPRO_UI_PORT', '').strip(),
    )
    scheme = 'https' if server_tls_ctx is not None else 'http'
    mode = 'mandatory user login (RBAC)' if require_auth else ('operator session attached' if token else 'anonymous (read-only upstream)')
    print(f'PUBLIC_UI_PROXY {scheme}://{bind_host}:{args.port}/spiderpro (verified upstream HTTPS, {mode})', flush=True)
    try: server.serve_forever()
    except KeyboardInterrupt: pass
    finally: server.server_close()


if __name__ == '__main__':
    main()
