"""Focused regression tests for v1.0.31 deployment, proxy, quickstart, scripts, and docs fixes."""
from __future__ import annotations

import base64
from datetime import datetime, timedelta, timezone
import email.message
import http.client
import importlib.util
import io
import json
import os
from pathlib import Path
import ssl
import subprocess
import tempfile
import threading
import time
import types
import unittest
from unittest import mock
import zipfile

CODE_ROOT = Path(__file__).resolve().parents[1]
REPO_ROOT = CODE_ROOT.parent
RELEASE_ROOT = REPO_ROOT / "github-release" / "crawler-monitor"


def _load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class PublicUiProxyV1031Tests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.proxy = _load_module(
            "public_ui_proxy_v1031",
            CODE_ROOT / "deploy" / "scripts" / "public_ui_proxy.py",
        )

    def _make_handler(
        self,
        *,
        method: str = "GET",
        path: str = "/api/v1/runs",
        host: str = "127.0.0.1:18446",
        origin: str | None = None,
        allowed_hosts: set[str] | None = None,
        allow_any_host: bool = False,
        conn_sem: threading.BoundedSemaphore | None = None,
        wfile=None,
    ):
        sent_codes: list[int] = []
        sent_headers: list[tuple[str, str]] = []
        hdrs = email.message.Message()
        hdrs["Host"] = host
        if origin is not None:
            hdrs["Origin"] = origin
        h = object.__new__(self.proxy.Handler)
        h.command = method
        h.path = path
        h.headers = hdrs
        h.client_address = ("127.0.0.1", 51000)
        h.rfile = io.BytesIO()
        h.wfile = wfile if wfile is not None else io.BytesIO()
        h.close_connection = False
        srv = types.SimpleNamespace(
            allowed_host_headers=allowed_hosts if allowed_hosts is not None else {host.lower()},
            allow_any_host=allow_any_host,
            upstream_context=None,
            require_auth=False,
            operator_token="",
            tls_context=None,
        )
        if conn_sem is not None:
            srv._conn_sem = conn_sem
        h.server = srv
        h.send_response = lambda code: sent_codes.append(code)
        h.send_header = lambda k, v: sent_headers.append((k, v))
        h.end_headers = lambda: None
        h.log_message = lambda *a: None
        return h, sent_codes, sent_headers

    def test_email_username_percent40_post_allowed_and_normalized_upstream(self):
        forwarded_paths: list[str] = []

        class _Resp:
            status = 200
            will_close = True
            msg = email.message.Message()

            def getheader(self, name, default=None):
                return "application/json" if name.lower() == "content-type" else default

            def read(self, n=-1):
                return b'{"ok":true}'

        class _Up:
            def __init__(self, *a, **kw):
                pass

            def request(self, method, path, body=None, headers=None):
                forwarded_paths.append(path)

            def getresponse(self):
                return _Resp()

            def close(self):
                pass

        for suffix in ("update", "delete"):
            p = f"/api/v1/users/alice%40example.com/{suffix}"
            self.assertTrue(any(rx.fullmatch(p) for rx in self.proxy.POST_PATHS), f"POST_PATHS rejected {p}")
            h, codes, _ = self._make_handler(method="POST", path=p + "?dry=1")
            with mock.patch.object(self.proxy, "Upstream", _Up):
                h.forward()
            self.assertEqual(codes, [200])
            self.assertEqual(forwarded_paths[-1], f"/api/v1/users/alice@example.com/{suffix}?dry=1")

        # Encoded traversal still rejected with 400
        h_bad, codes_bad, _ = self._make_handler(method="POST", path="/api/v1/users/alice%40..%2f/update")
        with mock.patch.object(self.proxy, "Upstream", _Up):
            h_bad.forward()
        self.assertEqual(codes_bad, [400])

    def test_upstream_pool_ttl_pruning_and_ssl_retry(self):
        self.assertLessEqual(self.proxy._UPSTREAM_POOL_TTL, 4.0)

        class _FakeConn:
            def __init__(self, name):
                self.name = name
                self.sock = object()
                self.closed = False
                self.timeout = 10.0

            def close(self):
                self.closed = True
                self.sock = None

        now = time.monotonic()
        stale_bottom = _FakeConn("stale-bottom")
        fresh_top = _FakeConn("fresh-top")
        with self.proxy._UPSTREAM_POOL_LOCK:
            saved_pool = list(self.proxy._UPSTREAM_POOL)
            self.proxy._UPSTREAM_POOL[:] = [
                (now - 10.0, stale_bottom),
                (now - 0.5, fresh_top),
            ]
        try:
            conn, from_pool = self.proxy._checkout_upstream(None, 30.0, True)
            self.assertTrue(from_pool)
            self.assertIs(conn, fresh_top)
            # Bottom expired entry must have been pruned and closed instead of leaking CLOSE_WAIT
            self.assertTrue(stale_bottom.closed)
            with self.proxy._UPSTREAM_POOL_LOCK:
                self.assertEqual(self.proxy._UPSTREAM_POOL, [])

            # Return also prunes expired bottom entries
            stale_again = _FakeConn("stale-again")
            with self.proxy._UPSTREAM_POOL_LOCK:
                self.proxy._UPSTREAM_POOL[:] = [(now - 10.0, stale_again)]
            self.proxy._return_upstream(fresh_top, True)
            self.assertTrue(stale_again.closed)
            with self.proxy._UPSTREAM_POOL_LOCK:
                self.assertEqual(len(self.proxy._UPSTREAM_POOL), 1)
                self.assertIs(self.proxy._UPSTREAM_POOL[0][1], fresh_top)
        finally:
            with self.proxy._UPSTREAM_POOL_LOCK:
                self.proxy._UPSTREAM_POOL[:] = saved_pool

        # Pooled socket hitting ssl.SSLEOFError retries cleanly on a fresh Upstream
        class _RespOk:
            status = 200
            will_close = True
            msg = email.message.Message()

            def getheader(self, name, default=None):
                return "application/json" if name.lower() == "content-type" else default

            def read(self, n=-1):
                return b'{"retried":true}'

        class _PooledBroken:
            sock = object()

            def __init__(self, exc):
                self.exc = exc
                self.closed = False

            def request(self, *a, **kw):
                raise self.exc

            def close(self):
                self.closed = True

        class _FreshUp:
            def __init__(self, *a, **kw):
                pass

            def request(self, *a, **kw):
                pass

            def getresponse(self):
                return _RespOk()

            def close(self):
                pass

        for exc in (ssl.SSLEOFError("eof"), http.client.CannotSendRequest("stale")):
            broken = _PooledBroken(exc)
            h, codes, _ = self._make_handler(method="GET", path="/api/v1/runs")
            with mock.patch.object(self.proxy, "_checkout_upstream", return_value=(broken, True)), \
                 mock.patch.object(self.proxy, "_return_upstream"), \
                 mock.patch.object(self.proxy, "Upstream", _FreshUp):
                h.forward()
            self.assertEqual(codes, [200])
            self.assertTrue(broken.closed)

    def test_concurrency_semaphore_not_held_across_keepalive_tls_silent_close_and_downstream_write_isolation(self):
        # 1. TLS overload closes silently without writing plaintext HTTP 503
        tls_sent = bytearray()
        tls_closed = []

        class _FakeTlsSock:
            def settimeout(self, t):
                pass

            def sendall(self, data):
                tls_sent.extend(data)

            def close(self):
                tls_closed.append(True)

        srv_tls = object.__new__(self.proxy.TLSAutoUpgradeHTTPServer)
        srv_tls.tls_context = object()
        srv_tls._conn_sem = threading.BoundedSemaphore(1)
        self.assertTrue(srv_tls._conn_sem.acquire(blocking=False))
        srv_tls.shutdown_request = lambda req: req.close()
        srv_tls.process_request_thread(_FakeTlsSock(), ("127.0.0.1", 55001))
        self.assertEqual(bytes(tls_sent), b"")
        self.assertEqual(tls_closed, [True])

        # 2. _conn_sem is released BEFORE super().process_request_thread keep-alive loop
        sem_free_in_keepalive = []
        srv_plain = object.__new__(self.proxy.TLSAutoUpgradeHTTPServer)
        srv_plain.tls_context = None
        srv_plain._conn_sem = threading.BoundedSemaphore(1)
        srv_plain._socket_sem = threading.BoundedSemaphore(4)
        srv_plain.shutdown_request = lambda req: None

        def _fake_super_process(self_srv, request, client_address):
            acquired = self_srv._conn_sem.acquire(blocking=False)
            sem_free_in_keepalive.append(acquired)
            if acquired:
                self_srv._conn_sem.release()

        with mock.patch.object(self.proxy.ThreadingHTTPServer, "process_request_thread", _fake_super_process):
            srv_plain.process_request_thread(_FakeTlsSock(), ("127.0.0.1", 55002))
        self.assertEqual(sem_free_in_keepalive, [True])

        # 3. Handler.forward rejects with 503 when _conn_sem is saturated
        sat_sem = threading.BoundedSemaphore(1)
        self.assertTrue(sat_sem.acquire(blocking=False))
        h_503, codes_503, _ = self._make_handler(conn_sem=sat_sem)
        h_503.forward()
        self.assertEqual(codes_503, [503])
        self.assertIn(b"PROXY_CONCURRENCY_LIMITED", h_503.wfile.getvalue())

        # 4. Downstream BrokenPipeError does NOT emit 502 and preserves healthy upstream reusable=True
        returned: list[bool] = []

        class _RespKeepAlive:
            status = 200
            will_close = False
            msg = email.message.Message()

            def getheader(self, name, default=None):
                return "application/json" if name.lower() == "content-type" else default

            def read(self, n=-1):
                return b'{"ok":true}'

        class _HealthyUp:
            sock = object()

            def request(self, *a, **kw):
                pass

            def getresponse(self):
                return _RespKeepAlive()

            def close(self):
                pass

        class _BrokenDownstream:
            def write(self, data):
                raise BrokenPipeError("client gone")

        h_bp, codes_bp, _ = self._make_handler(method="GET", path="/api/v1/runs", wfile=_BrokenDownstream())
        with mock.patch.object(self.proxy, "_checkout_upstream", return_value=(_HealthyUp(), False)), \
             mock.patch.object(self.proxy, "_return_upstream", side_effect=lambda c, r: returned.append(r)):
            h_bp.forward()
        self.assertEqual(codes_bp, [200])
        self.assertTrue(h_bp.close_connection)
        self.assertEqual(returned, [True])

    def test_origin_default_ports_case_normalization_nonascii_308_and_fallback_host(self):
        # _build_allowed_host_headers lowercases and covers bare host for :443/:80
        allowed = self.proxy._build_allowed_host_headers(
            {"Example.COM:443", "Mixed.Host"},
            listen_port=18446,
            external_ui_port="28446",
        )
        self.assertIn("example.com", allowed)
        self.assertIn("example.com:443", allowed)
        self.assertIn("mixed.host", allowed)
        self.assertIn("mixed.host:443", allowed)
        self.assertIn("mixed.host:80", allowed)
        self.assertIn("mixed.host:28446", allowed)

        # Origin matching normalizes default :443 / :80 and case
        self.assertTrue(self.proxy._origin_matches_host("https://example.com", "Example.COM:443"))
        self.assertTrue(self.proxy._origin_matches_host("https://Example.COM:443", "example.com"))
        self.assertTrue(self.proxy._origin_matches_host("http://example.com", "example.com:80"))
        self.assertTrue(self.proxy._origin_matches_host("https://[2001:db8::1]", "[2001:DB8::1]:443"))
        self.assertFalse(self.proxy._origin_matches_host("http://example.com", "example.com:443"))
        self.assertFalse(self.proxy._origin_matches_host("https://example.com", "example.com:18446"))
        self.assertFalse(self.proxy._origin_matches_host("https://evil.com", "example.com"))

        # Mixed-case Host + stripped :443 Origin passes forward()
        class _Resp:
            status = 200
            will_close = True
            msg = email.message.Message()

            def getheader(self, name, default=None):
                return "application/json" if name.lower() == "content-type" else default

            def read(self, n=-1):
                return b'{"ok":true}'

        class _Up:
            def __init__(self, *a, **kw):
                pass

            def request(self, *a, **kw):
                pass

            def getresponse(self):
                return _Resp()

            def close(self):
                pass

        h_ok, codes_ok, _ = self._make_handler(
            method="POST",
            path="/api/v1/users/login",
            host="Example.COM:443",
            origin="https://example.com",
            allowed_hosts=allowed,
        )
        with mock.patch.object(self.proxy, "Upstream", _Up):
            h_ok.forward()
        self.assertEqual(codes_ok, [200])

        # Non-ASCII bytes in 308 redirect path do not raise UnicodeEncodeError
        raw_non_ascii = b"GET /\xc3\xa9?q=1 HTTP/1.1\r\nHost: Mixed.Host:18446\r\n\r\n"
        resp_bytes = self.proxy._build_https_redirect_response(raw_non_ascii, "192.0.2.10:18446", allowed)
        resp_txt = resp_bytes.decode("ascii")
        self.assertIn("308 Permanent Redirect", resp_txt)
        self.assertIn("Location: https://mixed.host:18446/%C3%A9?q=1\r\n", resp_txt)

        # Control bytes sanitized to /spiderpro
        raw_ctrl = b"GET /foo\x00bar HTTP/1.1\r\nHost: mixed.host:18446\r\n\r\n"
        ctrl_txt = self.proxy._build_https_redirect_response(raw_ctrl, "192.0.2.10:18446", allowed).decode("ascii")
        self.assertIn("Location: https://mixed.host:18446/spiderpro\r\n", ctrl_txt)

        # Fallback host never returns 0.0.0.0:port
        with mock.patch.dict(os.environ, {"SPIDERPRO_PUBLIC_HOST": "ui.example.com,192.0.2.10", "SPIDERPRO_UI_PORT": "28446"}, clear=False):
            self.assertEqual(self.proxy._resolve_fallback_host("0.0.0.0", 18446), "ui.example.com:28446")
        with mock.patch.dict(os.environ, {"SPIDERPRO_PUBLIC_HOST": "", "SPIDERPRO_UI_PORT": "18446", "SPIDERPRO_UI_BIND": "0.0.0.0"}, clear=False), \
             mock.patch.object(self.proxy, "_detect_primary_ipv4", return_value="192.0.2.55"):
            fb = self.proxy._resolve_fallback_host("0.0.0.0", 18446)
            self.assertEqual(fb, "192.0.2.55:18446")
            self.assertNotIn("0.0.0.0", fb)


class EntrypointIdempotencyAndOnboardingTests(unittest.TestCase):
    def test_entrypoint_unique_idempotency_key_and_replay_recovery(self):
        ep = _load_module(
            "quickstart_entrypoint_v1031",
            CODE_ROOT / "deploy" / "quickstart" / "entrypoint.py",
        )
        k1 = ep._make_local_worker_idempotency_key("master-local")
        k2 = ep._make_local_worker_idempotency_key("master-local")
        self.assertNotEqual(k1, k2)
        self.assertTrue(k1.startswith("quickstart-local-worker-master-local-"))
        self.assertLessEqual(len(ep._make_local_worker_idempotency_key("w" * 128)), 128)

        # Build a minimal valid worker ZIP bundle for the second attempt
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as zf:
            zf.writestr("etc/worker.json", json.dumps({"worker_id": "master-local", "project_sync": {}}))
            zf.writestr("tls/ca.pem", "SYNTHETIC-CA-CERT\n")
            zf.writestr("tls/worker.pem", "SYNTHETIC-WORKER-CERT\n")
            zf.writestr("tls/worker-key.pem", "SYNTHETIC-WORKER-KEY-PLACEHOLDER\n")
            zf.writestr("worker_daemon.py", "CERT_SHA256 = '" + ("a" * 64) + "'\n")
            zf.writestr(".env", "WORKER_ID=master-local\nMASTER_URL=https://127.0.0.1:18446\n")
        b64_zip = base64.b64encode(buf.getvalue()).decode("ascii")

        seen_keys: list[str] = []

        class _FakeResp:
            def __init__(self, status: int, body: dict):
                self.status = status
                self._raw = json.dumps(body).encode("utf-8")

            def read(self):
                return self._raw

        class _FakeHttpsConn:
            def __init__(self, *a, **kw):
                self.sock = None

            def request(self, method, path, body=None, headers=None):
                seen_keys.append((headers or {}).get("Idempotency-Key", ""))

            def getresponse(self):
                if len(seen_keys) == 1:
                    return _FakeResp(200, {"worker_id": "master-local", "replayed": True})
                return _FakeResp(201, {"worker_id": "master-local", "linux_bundle_base64": b64_zip})

            def close(self):
                pass

        class _FakeCtx:
            minimum_version = None

            def set_alpn_protocols(self, protos):
                pass

            def wrap_socket(self, raw_sock, server_hostname=None):
                return raw_sock

        with tempfile.TemporaryDirectory(prefix="sp_ep_idem_") as td:
            root = Path(td)
            app_root = root / "app"
            (app_root / "worker-bins").mkdir(parents=True)
            for arch in ("amd64", "arm64"):
                (app_root / "worker-bins" / f"worker-agent-linux-{arch}").write_bytes(b"ELF")
            data_dir = root / "data"
            data_dir.mkdir()
            ca_crt = root / "ca.crt"
            ca_crt.write_text("SYNTHETIC-CA\n", encoding="utf-8")
            tok_file = root / "op.token"
            tok_file.write_text("a" * 40 + "\n", encoding="utf-8")

            with mock.patch.object(ep, "APP_ROOT", app_root), \
                 mock.patch.object(ep, "_refresh_local_worker_runtime_files", return_value={}), \
                 mock.patch("ssl.create_default_context", return_value=_FakeCtx()), \
                 mock.patch("socket.create_connection", return_value=mock.MagicMock()), \
                 mock.patch("http.client.HTTPSConnection", _FakeHttpsConn), \
                 mock.patch("time.sleep"), \
                 mock.patch("subprocess.run", return_value=subprocess.CompletedProcess([], 0, stdout="OK", stderr="")):
                res = ep._provision_builtin_local_worker(
                    data_dir=data_dir,
                    pki={"ca_crt": ca_crt},
                    operator_token_file=tok_file,
                    edge_ip="192.0.2.10",
                    trust_domain="crawler.internal",
                    local_worker_id="master-local",
                )
            self.assertIsNotNone(res)
            self.assertEqual(len(seen_keys), 2)
            self.assertNotEqual(seen_keys[0], seen_keys[1])

    def test_onboard_worker_node_windows_stop_before_copy_quotes_and_linux_restart(self):
        mod = _load_module(
            "onboard_worker_node_v1031",
            CODE_ROOT / "deploy" / "scripts" / "onboard_worker_node.py",
        )
        ps1 = mod._render_windows_install_ps1("C:/Program Files/Crawler Worker")
        stop_idx = ps1.find("Stop-Service -Name 'CrawlerWorkerAgent' -Force")
        copy_idx = ps1.find("Copy-Item -Force (Join-Path $ScriptDir 'bin\\worker-agent.exe')")
        self.assertGreater(stop_idx, 0)
        self.assertGreater(copy_idx, stop_idx, "CrawlerWorkerAgent must be stopped before copying worker-agent.exe")
        self.assertIn('binPath= "\\`"$Bin\\`" --config \\`"$Cfg\\`""', ps1)
        self.assertIn("sc.exe config CrawlerWorkerAgent failed ($LASTEXITCODE)", ps1)
        self.assertIn("sc.exe create CrawlerWorkerAgent failed ($LASTEXITCODE)", ps1)
        self.assertIn("sc.exe failure CrawlerWorkerAgent failed ($LASTEXITCODE)", ps1)

        sh = mod._render_linux_install_sh("/home/crawler-platform-worker", "crawler-platform-worker")
        self.assertIn(
            "systemctl enable crawler-platform-worker-worker.service && systemctl restart crawler-platform-worker-worker.service",
            sh,
        )
        self.assertNotIn("systemctl enable --now", sh)


class OpsScriptsAndDocsV1031Tests(unittest.TestCase):
    def test_nightly_run_audit_sni_strict_tls_and_pg_cli_args(self):
        audit = _load_module(
            "nightly_run_audit_v1031",
            CODE_ROOT / "deploy" / "scripts" / "nightly_run_audit.py",
        )
        # Only port 18445 or explicit --sni-host uses manage.crawler.internal SNI/Host override
        self.assertIsNone(audit._resolve_sni_target("https://127.0.0.1:18446"))
        self.assertEqual(
            audit._resolve_sni_target("https://127.0.0.1:18445"),
            ("127.0.0.1", 18445, "manage.crawler.internal"),
        )
        self.assertEqual(
            audit._resolve_sni_target("https://127.0.0.1:18446", "ui.internal"),
            ("127.0.0.1", 18446, "ui.internal"),
        )

        # --strict-tls builds a verified SSLContext on the opener used for loopback too
        strict_op = audit.build_opener(insecure=False)
        self.assertEqual(strict_op._spiderpro_ssl_context.verify_mode, ssl.CERT_REQUIRED)
        self.assertTrue(strict_op._spiderpro_ssl_context.check_hostname)

        # Loopback :18446 goes through opener.open() instead of forcing Host: manage.crawler.internal
        seen_urls: list[str] = []

        class _FakeResp:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def read(self):
                return b'{"ok":true}'

        class _FakeOpener:
            _spiderpro_sni_host = ""
            _spiderpro_ssl_context = None

            def open(self, req, timeout=20):
                seen_urls.append(req.full_url)
                self.last_headers = dict(req.header_items())
                return _FakeResp()

        op = _FakeOpener()
        res = audit.fetch_json(op, "https://127.0.0.1:18446", "/api/v1/settings")
        self.assertEqual(res, {"ok": True})
        self.assertEqual(seen_urls, ["https://127.0.0.1:18446/api/v1/settings"])
        self.assertNotIn("Host", op.last_headers)

        # --notify-wecom forwards --container / --db-user / --db-name
        wecom_calls = []
        with mock.patch.object(audit, "fetch_json", return_value={}), \
             mock.patch.object(audit, "send_wecom_digest", side_effect=lambda rep, **kw: wecom_calls.append(kw) or {"sent": True}):
            rc = audit.main([
                "--base-url", "https://127.0.0.1:18446",
                "--notify-wecom",
                "--container", "spiderpro-master-postgres-1",
                "--db-user", "crawler_admin",
                "--db-name", "crawler",
            ])
        self.assertEqual(rc, 0)
        self.assertEqual(
            wecom_calls,
            [{"container": "spiderpro-master-postgres-1", "db_user": "crawler_admin", "db_name": "crawler"}],
        )

    def test_pg_backup_daily_db_name_filename_and_restore_drill_default_48(self):
        bak = _load_module(
            "pg_backup_daily_v1031",
            CODE_ROOT / "deploy" / "scripts" / "pg_backup_daily.py",
        )
        drill = _load_module(
            "pg_restore_drill_v1031",
            CODE_ROOT / "deploy" / "scripts" / "pg_restore_drill.py",
        )
        with tempfile.TemporaryDirectory(prefix="sp_pg_bak_") as td:
            bdir = Path(td)
            good_toc = "\n".join([
                "1; 0 1 TABLE DATA crawler runs crawler_admin",
                "2; 0 2 TABLE DATA crawler stream_records crawler_admin",
                "3; 0 3 TABLE DATA crawler schedules crawler_admin",
                "4; 0 4 TABLE DATA crawler alert_rules crawler_admin",
            ]).encode("utf-8")

            def _fake_subproc(cmd, **kw):
                if "pg_dump" in cmd:
                    kw["stdout"].write(b"PGDMP" + b"0" * 2048)
                    return subprocess.CompletedProcess(cmd, 0, stdout=None, stderr=b"")
                if "pg_restore" in cmd:
                    return subprocess.CompletedProcess(cmd, 0, stdout=good_toc, stderr=b"")
                return subprocess.CompletedProcess(cmd, 0, stdout=b"", stderr=b"")

            with mock.patch.object(bak.subprocess, "run", side_effect=_fake_subproc):
                out = bak.run_backup(
                    container="spiderpro-master-postgres-1",
                    db_user="crawler_admin",
                    db_name="crawler",
                    backup_dir=bdir,
                    keep_count=5,
                    api_base="https://127.0.0.1:18446",
                    token_file=bdir / "none",
                    skip_register=True,
                )
            dump_name = Path(out["backup_file"]).name
            self.assertTrue(dump_name.startswith("crawler_"), dump_name)
            self.assertFalse(dump_name.startswith("crawler_platform_"), dump_name)
            # pg_restore_drill.select_latest_dump discovers custom db_name dumps
            self.assertEqual(drill.select_latest_dump(bdir).name, dump_name)

        # pg_restore_drill default min_schema_version is 48
        import inspect
        self.assertEqual(inspect.signature(drill.run_restore_drill).parameters["min_schema_version"].default, 48)
        drill_src = (CODE_ROOT / "deploy" / "scripts" / "pg_restore_drill.py").read_text(encoding="utf-8")
        self.assertIn('"--min-schema-version", type=int, default=48', drill_src)

    def test_rotate_worker_mtls_cert_expiry_under_24h_worker_json_fallback_and_privdrop(self):
        rot = _load_module(
            "rotate_worker_mtls_cert_v1031",
            CODE_ROOT / "deploy" / "scripts" / "rotate_worker_mtls_cert.py",
        )
        now = datetime.now(timezone.utc)
        in_6h = (now + timedelta(hours=6)).strftime("%Y-%m-%d %H:%M:%S+00")
        ago_1m = (now - timedelta(minutes=1)).strftime("%Y-%m-%d %H:%M:%S+00")
        sha1, sha2 = "1" * 64, "2" * 64
        rows = "\n".join([
            f"w-soon|ACTIVE|ONLINE|{sha1}|{sha1}|2025-01-01 00:00:00+00|{in_6h}|",
            f"w-dead|ACTIVE|OFFLINE|{sha2}|{sha2}|2025-01-01 00:00:00+00|{ago_1m}|",
        ]) + "\n"
        with mock.patch.object(rot, "psql_exec", return_value=rows):
            aud = rot.audit_certificates(warn_days=30)
        by_w = {w["worker_id"]: w["certificates"][0] for w in aud["workers"]}
        self.assertEqual(by_w["w-soon"]["status"], "VALID")
        self.assertEqual(by_w["w-soon"]["days_remaining"], 0)
        self.assertEqual(by_w["w-dead"]["status"], "EXPIRED")

        # install_cert_on_local_worker: fallback etc/worker.json, skip missing preflight, pass user/group when root
        with tempfile.TemporaryDirectory(prefix="sp_rot_local_") as td:
            wdir = Path(td)
            (wdir / "tls").mkdir()
            (wdir / "etc").mkdir()
            (wdir / "bin").mkdir()
            (wdir / "state").mkdir()
            (wdir / "tls" / "worker.pem").write_text("OLD-CERT\n", encoding="utf-8")
            (wdir / "tls" / "worker-key.pem").write_text("OLD-KEY-PLACEHOLDER\n", encoding="utf-8")
            (wdir / "etc" / "worker.json").write_text("{}\n", encoding="utf-8")
            (wdir / "bin" / "worker-agent").write_bytes(b"BIN")
            new_crt = wdir / "new.pem"
            new_key = wdir / "new.key"
            new_crt.write_text("NEW-CERT\n", encoding="utf-8")
            new_key.write_text("NEW-KEY-PLACEHOLDER\n", encoding="utf-8")

            calls: list[tuple[list[str], dict]] = []

            def _fake_run(argv, **kw):
                calls.append((list(argv), dict(kw)))
                return subprocess.CompletedProcess(argv, 0, stdout="OK", stderr="")

            with mock.patch.object(rot, "_resolve_local_worker_run_as", return_value=(10001, 10001)), \
                 mock.patch.object(rot.subprocess, "run", side_effect=_fake_run), \
                 mock.patch.object(rot, "psql_exec", return_value=f"ONLINE|{sha1}\n"), \
                 mock.patch.object(rot.time, "sleep"):
                res = rot.install_cert_on_local_worker(
                    worker_id="w-1",
                    new_cert_path=new_crt,
                    new_key_path=new_key,
                    expected_sha256=sha1,
                    worker_dir=wdir,
                )
            self.assertTrue(res["installed_local"])
            chk_call = next(c for c in calls if "--check-config" in c[0])
            self.assertTrue(chk_call[0][2].endswith("worker.json"))
            self.assertEqual(chk_call[1].get("user"), 10001)
            self.assertEqual(chk_call[1].get("group"), 10001)
            # Missing preflight script must not be executed
            self.assertFalse(any("/bin/bash" in c[0] for c in calls))

    def test_pg_archive_stream_records_no_dash_i_devnull_and_cleanup_on_error(self):
        arch = _load_module(
            "pg_archive_stream_records_v1031",
            CODE_ROOT / "deploy" / "scripts" / "pg_archive_stream_records.py",
        )
        seen_calls: list[tuple[list[str], dict]] = []

        class _ExplodingStdout:
            def __iter__(self):
                yield b'{"seq":1}\n'
                raise OSError("disk full mid-stream")

            def close(self):
                pass

        class _FakeProc:
            def __init__(self, argv, **kw):
                seen_calls.append((list(argv), dict(kw)))
                self.stdout = _ExplodingStdout()
                self._killed = False

            def poll(self):
                return None if not self._killed else -9

            def kill(self):
                self._killed = True

            def wait(self, timeout=None):
                return -9

        with tempfile.TemporaryDirectory(prefix="sp_arch_") as td:
            adir = Path(td)
            with mock.patch.object(arch.subprocess, "Popen", side_effect=lambda argv, **kw: _FakeProc(argv, **kw)):
                with self.assertRaises(OSError):
                    arch.export_aged_stream_records("pg", "u", "db", 90, adir)
            self.assertEqual(list(adir.glob("*.jsonl.gz")), [], "Partial archive must be unlinked on mid-stream error")
            argv, kw = seen_calls[0]
            self.assertNotIn("-i", argv)
            self.assertEqual(kw.get("stdin"), subprocess.DEVNULL)
            self.assertNotEqual(kw.get("stderr"), subprocess.PIPE)

    def test_upgrade_scripts_dockerfile_and_release_docs_contracts(self):
        master_sh = (CODE_ROOT / "deploy" / "scripts" / "upgrade-master.sh").read_bytes()
        worker_sh = (CODE_ROOT / "deploy" / "scripts" / "upgrade-worker.sh").read_bytes()
        self.assertNotIn(b"\r\n", master_sh)
        self.assertNotIn(b"\r\n", worker_sh)
        m_txt = master_sh.decode("utf-8")
        w_txt = worker_sh.decode("utf-8")

        # #2 & #8 & #9 in upgrade-master.sh
        self.assertIn("PROXY_OWNER", m_txt)
        self.assertIn("AUDIT_OWNER", m_txt)
        self.assertIn('chown "$owner" "$tmp"', m_txt)
        rb_block = m_txt.split("rollback() {", 1)[1].split("trap 'rollback' ERR", 1)[0]
        self.assertIn("crawler-platform-master-worker-artifacts.service", rb_block)
        self.assertIn("$_UPG_PROXY_OWNER", rb_block)
        self.assertIn("$_UPG_AUDIT_OWNER", rb_block)
        self.assertIn("systemctl is-active --quiet crawler-platform-master-public-ui.service", m_txt)
        self.assertIn("curl --noproxy '*'", m_txt)
        self.assertIn('RESOLVED_TAG="$TARGET_VER"', m_txt)

        # #1 & #9 in upgrade-worker.sh
        self.assertIn("run_worker_check_config", w_txt)
        self.assertIn("systemctl show \"$svc_unit\" -p User --value", w_txt)
        self.assertIn("runuser -u", w_txt)
        src_idx = w_txt.find('if [[ -n "$SOURCE_DIR" && -f "$SOURCE_DIR/go.mod" ]]')
        gh_idx = w_txt.find("https://github.com/${REPO}/releases/latest")
        self.assertGreater(src_idx, 0)
        self.assertGreater(gh_idx, src_idx, "--source-dir local build must precede GitHub latest lookup")

        # #8 in Dockerfile
        df_txt = (CODE_ROOT / "deploy" / "quickstart" / "Dockerfile").read_text(encoding="utf-8")
        self.assertIn("curl --noproxy '*' -skf https://127.0.0.1:18446/healthz", df_txt)

        # #18 in release docs & .env.example
        if RELEASE_ROOT.is_dir():
            doc02 = (RELEASE_ROOT / "docs" / "guide" / "02-install.md").read_text(encoding="utf-8")
            self.assertNotIn("`operator` 或 `viewer`", doc02)
            self.assertIn("`user`", doc02)
            self.assertIn("`readonly`", doc02)

            doc12 = (RELEASE_ROOT / "docs" / "guide" / "12-alerts-notifications.md").read_text(encoding="utf-8")
            self.assertNotIn("[DEGRADED]", doc12)
            self.assertIn("WARN", doc12)
            self.assertIn("CRITICAL", doc12)

            doc16 = (RELEASE_ROOT / "docs" / "guide" / "16-ops-upgrade-faq.md").read_text(encoding="utf-8")
            self.assertNotIn("[DEGRADED]", doc16)
            self.assertIn("WARN", doc16)
            self.assertIn("CRITICAL", doc16)

            env_ex = (RELEASE_ROOT / ".env.example").read_text(encoding="utf-8")
            for k in (
                "SPIDERPRO_ENABLE_LOCAL_WORKER",
                "SPIDERPRO_LOCAL_WORKER_ID",
                "SPIDERPRO_PUBLIC_URL",
                "SPIDERPRO_MASTER_TLS_ENDPOINT",
                "GOPROXY",
                "PIP_INDEX_URL",
            ):
                self.assertIn(k, env_ex, f".env.example missing {k}")


if __name__ == "__main__":
    unittest.main()
