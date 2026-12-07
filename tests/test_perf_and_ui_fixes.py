"""Regression tests for post-login performance optimizations and UI/CSS fixes."""
from __future__ import annotations

import email.message
import gzip
import hashlib
import io
import re
import sys
import threading
import time
import types
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

import psycopg

CODE_ROOT = Path(__file__).resolve().parents[1]
SRC_ROOT = CODE_ROOT / "src"
SCRIPTS_ROOT = CODE_ROOT / "deploy" / "scripts"
for p in (str(CODE_ROOT), str(SRC_ROOT), str(SCRIPTS_ROOT)):
    if p not in sys.path:
        sys.path.insert(0, p)

from fastapi.testclient import TestClient  # noqa: E402
import management_api  # noqa: E402
import public_ui_proxy  # noqa: E402
from crawler_management import api as mgmt_api  # noqa: E402
from crawler_management import service as mgmt_service  # noqa: E402


class FakePsycopgConn:
    def __init__(self, *, healthy=True):
        self.closed = False
        self.broken = False
        self.autocommit = True
        self.info = types.SimpleNamespace(transaction_status=psycopg.pq.TransactionStatus.IDLE)
        self.close_calls = 0
        self.healthy = healthy

    def execute(self, sql, params=None):
        row = (False, False, False, False) if self.healthy else (True, False, False, False)
        return types.SimpleNamespace(fetchone=lambda: row)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()
        return False

    def close(self):
        self.close_calls += 1
        self.closed = True


class ConnectionPoolTests(unittest.TestCase):
    def test_pool_is_lazy_reuses_healthy_and_evicts_failed_connections(self):
        created: list[FakePsycopgConn] = []

        def fake_connect(*args, **kwargs):
            conn = FakePsycopgConn()
            created.append(conn)
            return conn

        with mock.patch.object(psycopg, "connect", side_effect=fake_connect):
            factory = management_api.management_connection_factory("postgresql://crawler_management@127.0.0.1/crawler")
            # Lazy: zero connections opened at factory creation
            self.assertEqual(len(created), 0)

            with factory() as c1:
                self.assertIs(c1._raw, created[0])
            self.assertEqual(len(created), 1)
            self.assertEqual(created[0].close_calls, 0)

            # Reuse same healthy connection
            with factory() as c2:
                self.assertIs(c2._raw, created[0])
            self.assertEqual(len(created), 1)

            # Exception inside caller discards the connection instead of reusing it
            with self.assertRaises(RuntimeError):
                with factory() as c3:
                    self.assertIs(c3._raw, created[0])
                    raise RuntimeError("boom")
            self.assertEqual(created[0].close_calls, 1)

            # Next checkout opens a fresh connection
            with factory() as c4:
                self.assertEqual(len(created), 2)
                self.assertIs(c4._raw, created[1])

            # close_pool cleans up idle connections
            factory.close_pool()
            self.assertEqual(created[1].close_calls, 1)


class ApiGzipAndStaticCacheTests(unittest.TestCase):
    _TOKEN = "unit-test-token-0123456789abcdef0123456789"

    def _build_client(self):
        svc = mock.MagicMock()
        svc.list_workers.return_value = [
            {"worker_id": f"worker-node-{i:02d}", "status": "ACTIVE", "online": True, "padding": "x" * 32}
            for i in range(40)
        ]
        cred = mgmt_api.Credential("ops", "operator", hashlib.sha256(self._TOKEN.encode()).hexdigest())
        app = mgmt_api.create_app(svc, (cred,))
        return TestClient(app)

    def test_spiderpro_assets_gzip_and_keep_no_store(self):
        client = self._build_client()
        raw_disk = (SRC_ROOT / "crawler_management" / "spiderpro" / "app.js").read_bytes()

        res_plain = client.get("/spiderpro/app.js", headers={"Accept-Encoding": "identity"})
        self.assertEqual(res_plain.status_code, 200)
        self.assertEqual(res_plain.headers.get("cache-control"), "no-store")
        self.assertIsNone(res_plain.headers.get("content-encoding"))
        self.assertEqual(res_plain.content, raw_disk)

        res_gz = client.get("/spiderpro/app.js", headers={"Accept-Encoding": "gzip, deflate"})
        self.assertEqual(res_gz.status_code, 200)
        self.assertEqual(res_gz.headers.get("cache-control"), "no-store")
        self.assertEqual(res_gz.headers.get("content-encoding"), "gzip")
        self.assertIn("Accept-Encoding", res_gz.headers.get("vary", ""))
        self.assertEqual(res_gz.content, raw_disk)

    def test_large_json_response_compresses_when_gzip_accepted(self):
        client = self._build_client()
        res_gz = client.get(
            "/api/v1/workers",
            headers={"Authorization": f"Bearer {self._TOKEN}", "Accept-Encoding": "gzip"},
        )
        self.assertEqual(res_gz.status_code, 200)
        self.assertEqual(res_gz.headers.get("cache-control"), "no-store")
        self.assertEqual(res_gz.headers.get("content-encoding"), "gzip")
        self.assertEqual(len(res_gz.json()["workers"]), 40)


class PublicUiProxyGzipTests(unittest.TestCase):
    def test_proxy_compresses_eligible_response_and_preserves_no_store(self):
        payload = b'{"items":[' + b'{"k":"value"},' * 120 + b'{"k":"end"}]}'

        class DummyResp:
            status = 200
            reason = "OK"
            will_close = True

            def __init__(self, body: bytes):
                self._body = body
                self._hdrs = {"content-type": "application/json; charset=utf-8"}
                self.msg = email.message.Message()

            def getheader(self, name, default=None):
                return self._hdrs.get(name.lower(), default)

            def getheaders(self):
                return [("Content-Type", "application/json; charset=utf-8")]

            def read(self, n=-1):
                return self._body

        class DummyUpstream:
            def __init__(self, *args, **kwargs):
                pass

            def request(self, *args, **kwargs):
                pass

            def getresponse(self):
                return DummyResp(payload)

            def close(self):
                pass

        captured_headers: list[tuple[str, str]] = []
        captured_body = io.BytesIO()

        hdrs = email.message.Message()
        hdrs["Host"] = "127.0.0.1:18446"
        hdrs["Accept-Encoding"] = "gzip, br"

        handler = object.__new__(public_ui_proxy.Handler)
        handler.command = "GET"
        handler.path = "/api/v1/runs?limit=50"
        handler.headers = hdrs
        handler.client_address = ("127.0.0.1", 51234)
        handler.wfile = captured_body
        handler.rfile = io.BytesIO()
        handler.server = types.SimpleNamespace(
            allowed_host_headers={"127.0.0.1:18446"},
            allow_any_host=False,
            upstream_context=None,
            require_auth=False,
            operator_token="",
            tls_context=None,
        )
        handler.send_response = mock.MagicMock()
        handler.send_header = lambda k, v: captured_headers.append((k, v))
        handler.end_headers = mock.MagicMock()
        handler.log_message = mock.MagicMock()

        with mock.patch.object(public_ui_proxy, "Upstream", DummyUpstream):
            handler.forward()

        hdr_map = {k.lower(): v for k, v in captured_headers}
        self.assertEqual(hdr_map.get("content-encoding"), "gzip")
        self.assertEqual(hdr_map.get("cache-control"), "no-store")
        self.assertIn("Accept-Encoding", hdr_map.get("vary", ""))
        self.assertEqual(gzip.decompress(captured_body.getvalue()), payload)


class ServicePerformanceTests(unittest.TestCase):
    def test_prometheus_stale_while_revalidate_returns_cached_without_blocking(self):
        blocker = threading.Event()
        fetch_started = threading.Event()
        fetch_calls = []

        def slow_fetch(base_url, matchers):
            fetch_calls.append(base_url)
            fetch_started.set()
            blocker.wait(timeout=2.0)
            return {"w1": {"cpu_percent": 42.0, "source": "prometheus"}}

        saved_cache = dict(mgmt_service._PROM_LIVE_CACHE)
        try:
            # Verify fresh-boot monotonic clock (< 60s uptime) does NOT falsely trigger 60s fail backoff
            mgmt_service._PROM_LIVE_CACHE.update(
                {
                    "ts": 5.0,
                    "fail_ts": 0.0,
                    "data": {"w1": {"cpu_percent": 12.5, "source": "prometheus"}},
                    "refreshing": False,
                }
            )
            with mock.patch.dict("os.environ", {"SPIDERPRO_PROMETHEUS_URL": "http://127.0.0.1:9090"}):
                with mock.patch.object(mgmt_service.time, "monotonic", return_value=30.0):
                    with mock.patch.object(mgmt_service, "_fetch_prometheus_workers_live_locked", side_effect=slow_fetch):
                        t0 = time.monotonic()
                        res1 = mgmt_service._sample_prometheus_workers_live([{"worker_id": "w1", "ips": set(), "hosts": set()}])
                        res2 = mgmt_service._sample_prometheus_workers_live([{"worker_id": "w1", "ips": set(), "hosts": set()}])
                        elapsed = time.monotonic() - t0
                        self.assertLess(elapsed, 0.5, "stale-while-revalidate must return immediately")
                        self.assertEqual(res1["w1"]["cpu_percent"], 12.5)
                        self.assertEqual(res2["w1"]["cpu_percent"], 12.5)
                        self.assertTrue(fetch_started.wait(timeout=1.0))
                        self.assertEqual(len(fetch_calls), 1, "concurrent stale reads must spawn only 1 background refresh")
                        blocker.set()
        finally:
            blocker.set()
            time.sleep(0.05)
            mgmt_service._PROM_LIVE_CACHE.clear()
            mgmt_service._PROM_LIVE_CACHE.update(saved_cache)

    def test_list_workers_overview_batches_journal_counts_without_n_plus_1(self):
        executed_sql: list[tuple[str, object]] = []
        now = datetime.now(timezone.utc)
        workers_rows = [
            {
                "worker_id": f"w-{i}",
                "status": "ACTIVE",
                "trust_domain": "crawler.internal",
                "created_by": "ops",
                "created_at": now,
                "presence_state": "ONLINE",
                "last_heartbeat_at": now,
                "heartbeat_age_seconds": 3,
                "online": True,
            }
            for i in range(5)
        ]

        class FakeCursor:
            def __init__(self):
                self._res = []

            def execute(self, sql, params=None):
                executed_sql.append((sql, params))
                if "FROM crawler.workers w" in sql:
                    self._res = list(workers_rows)
                elif "FROM crawler.operations_hub_audit" in sql:
                    self._res = [{"worker_id": "w-1", "last_maintained_at": now}]
                elif "FROM crawler.run_attempts a" in sql and "unnest(" in sql:
                    self._res = [{"worker_id": "w-0", "cnt": 7}, {"worker_id": "w-1", "cnt": 3}]
                else:
                    self._res = []

            def fetchall(self):
                return list(self._res)

            def fetchone(self):
                return self._res[0] if self._res else None

        svc = mgmt_service.ManagementService(lambda: None, (types.SimpleNamespace(template_id="tpl-1"),))
        fake_cur = FakeCursor()

        class FakeTx:
            def __enter__(self):
                return fake_cur

            def __exit__(self, *_):
                return False

        with (
            mock.patch.object(svc, "transaction", return_value=FakeTx()),
            mock.patch.object(svc, "_latest_entity_map", return_value={}),
            mock.patch.object(mgmt_service, "_sample_master_host_live", return_value={}),
            mock.patch.object(mgmt_service, "_sample_prometheus_workers_live", return_value={}),
        ):
            result = svc.list_workers_overview()

        attempt_queries = [sql for sql, _ in executed_sql if "FROM crawler.run_attempts" in sql]
        self.assertEqual(len(attempt_queries), 1, f"expected single batched journal query, got {len(attempt_queries)}")
        self.assertIn("unnest(", attempt_queries[0])
        by_id = {w["worker_id"]: w for w in result["workers"]}
        self.assertEqual(by_id["w-0"]["journal_used"], 7)
        self.assertEqual(by_id["w-1"]["journal_used"], 3)
        self.assertEqual(by_id["w-2"]["journal_used"], 0)


class CssAndHtmlUiInvariantTests(unittest.TestCase):
    def test_css_balance_no_fixed_background_attachment_and_zindex_order(self):
        ui_dir = SRC_ROOT / "crawler_management" / "spiderpro"
        redesign = (ui_dir / "redesign.css").read_text(encoding="utf-8")
        app_css = (ui_dir / "app.css").read_text(encoding="utf-8")
        index_html = (ui_dir / "index.html").read_text(encoding="utf-8")
        app_js = (ui_dir / "app.js").read_text(encoding="utf-8")

        for name, txt in (("redesign.css", redesign), ("app.css", app_css)):
            nc = re.sub(r"/\*.*?\*/", "", txt, flags=re.S)
            self.assertEqual(nc.count("{"), nc.count("}"), f"unbalanced braces in {name}")

        self.assertNotIn("background-attachment: fixed", redesign)

        def last_z(css_text: str, selector_pattern: str) -> int:
            matches = re.findall(selector_pattern + r"\s*\{[^}]*z-index\s*:\s*(\d+)", css_text, flags=re.S)
            self.assertTrue(matches, f"missing z-index for {selector_pattern}")
            return int(matches[-1])

        toast_z = last_z(redesign, r"#error\.toast")
        login_z = last_z(redesign, r"\.tp-login-screen")
        drawer_z = last_z(redesign, r"\.tp-drawer-backdrop")
        modal_z = last_z(redesign, r"\.tp-modal-backdrop")
        island_z = last_z(redesign, r"#sp-island-bar\.sp-island-bar")
        popover_z = last_z(redesign, r"\.tp-row-popover")
        add_pyver_z = last_z(redesign, r"#tp-add-pyver-modal")
        tooltip_z = last_z(app_css, r"\.svg-hover-tooltip")

        self.assertGreater(toast_z, login_z, "#error.toast must stack above .tp-login-screen")
        self.assertGreater(modal_z, island_z, ".tp-modal-backdrop must stack above #sp-island-bar")
        self.assertGreater(drawer_z, modal_z, ".tp-drawer-backdrop must stack above .tp-modal-backdrop")
        self.assertGreater(popover_z, drawer_z, ".tp-row-popover must stack above .tp-drawer-backdrop")
        self.assertGreater(add_pyver_z, drawer_z, "#tp-add-pyver-modal must stack above drawers")
        self.assertGreater(tooltip_z, drawer_z, ".svg-hover-tooltip must stack above modals and drawers")

        subnav_block = re.search(r"#sp-island-bar\s+#tp-settings-subnav\s*\{([^}]+)\}", redesign)
        self.assertIsNotNone(subnav_block, "missing #sp-island-bar #tp-settings-subnav block")
        self.assertRegex(subnav_block.group(1), r"top\s*:\s*62px\s*!important")

        user_pop_block = re.search(
            r"#sp-island-bar\s+\.tp-user-popover\.tp-user-popover-top,\s*\.tp-user-popover\.tp-user-popover-top\s*\{([^}]+)\}",
            redesign,
        )
        self.assertIsNotNone(user_pop_block, "missing #sp-island-bar .tp-user-popover.tp-user-popover-top block")
        self.assertRegex(user_pop_block.group(1), r"top\s*:\s*62px\s*!important")
        self.assertRegex(user_pop_block.group(1), r"right\s*:\s*6px\s*!important")

        self.assertRegex(index_html, r'id="sp-pulse-detail"[^>]*class="[^"]*sp-sr-only')
        self.assertRegex(index_html, r'id="sp-heat-detail"[^>]*class="[^"]*sp-sr-only')
        self.assertRegex(redesign, r"\.sp-bento-row-top\s*>\s*\.sp-island\s*\{[^}]*height\s*:\s*318px")
        self.assertRegex(redesign, r"\.sp-bento-row-bot\s*>\s*\.sp-island\s*\{[^}]*height\s*:\s*398px")
        self.assertRegex(redesign, r"\.sp-tile-stream\s+#tp-daily-trend-chart\s*\{[^}]*height\s*:\s*256px")
        self.assertRegex(redesign, r"\.sp-heatmap-grid\s*\{[^}]*height\s*:\s*145px")
        self.assertRegex(redesign, r"#sp-pulse-freshness\s*\{[^}]*white-space\s*:\s*nowrap")
        self.assertRegex(redesign, r"--sp-muted\s*:\s*#9ca3af")
        self.assertRegex(redesign, r"#app-shell:not\(\.light-theme\)\s+\.sp-hm-cell\.sp-hm-lv4\s*\{[^}]*color\s*:\s*#052e23")
        self.assertRegex(redesign, r"#app-shell:not\(\.light-theme\)\s+\.tp-dots-btn\s*\{[^}]*color\s*:\s*#cbd5e1")
        self.assertRegex(redesign, r"#app-shell:not\(\.light-theme\)\s+td\s+code\s*\{[^}]*color\s*:\s*#93c5fd")
        self.assertRegex(app_js, r"dashInspect\([^\n]*!IS_REAL_BROWSER")
        self.assertIn('m.id === "tp-confirm-modal"', app_js)

        self.assertNotIn("三台节点", index_html)
        self.assertNotIn("三节点", index_html)
        self.assertNotIn("三台节点", app_js)
        self.assertNotIn("三节点", app_js)

        # v1.0.26 Apple HIG layout & non-overview fast-reload invariants
        self.assertRegex(index_html, r'id="sp-boot-splash"[^>]*\bhidden\b')
        self.assertIn("applyInitialHashRouteVisualOnly", app_js)
        self.assertIn("sp-metrics-trend-svg", app_js)
        self.assertRegex(redesign, r"\.sp-metrics-bento-84,\s*#sp-dash-metrics-mount\s+\.sp-metrics-bento-84\s*\{[^}]*grid-template-columns\s*:\s*minmax\(0,\s*1fr\)\s*!important")
        self.assertRegex(redesign, r"#sp-dash-metrics-mount\s+\.equal-grid\s*\{[^}]*grid-template-columns\s*:\s*minmax\(0,\s*1fr\)\s*!important")
        self.assertRegex(redesign, r"#app-shell:not\(\.light-theme\)\s+\.panel\s+h4,\s*#app-shell:not\(\.light-theme\)\s+\.detail-box\s+h4\s*\{[^}]*color\s*:\s*#f5f5f7\s*!important")
        self.assertRegex(redesign, r"#app-shell\s+label\.tp-chk-row\s*\{[^}]*display\s*:\s*inline-flex\s*!important")
        self.assertRegex(redesign, r"@media\s*\(prefers-reduced-motion:\s*reduce\)\s*\{\s*#app-shell#app-shell#app-shell\s+\*")

    def test_favicon_returns_204_without_auth(self):
        svc = mock.MagicMock()
        cred = mgmt_api.Credential("ops", "operator", hashlib.sha256(b"unit-test-token-favicon-0123456789abcdef").hexdigest())
        client = TestClient(mgmt_api.create_app(svc, (cred,)))
        res = client.get("/favicon.ico")
        self.assertEqual(res.status_code, 204)


class ProjectsAndTasksPerfTests(unittest.TestCase):
    def _sample_schedules(self) -> list[dict]:
        return [
            {
                "schedule_id": "sched-alpha",
                "worker_id": "w-1",
                "template_id": "tpl-1",
                "project_version_id": "proj-alpha@v1",
                "trigger_kind": "CRON",
                "cron_expr": "0 * * * *",
                "enabled": True,
            },
            {
                "schedule_id": "sched-beta",
                "worker_id": "w-1",
                "template_id": "tpl-1",
                "project_version_id": "proj-beta@v1",
                "trigger_kind": "INTERVAL",
                "interval_seconds": 60,
                "enabled": True,
            },
        ]

    def _sample_task_meta(self) -> dict[str, dict]:
        return {
            "sched-alpha": {
                "action": "UPSERT",
                "payload": {"project_id": "proj-alpha", "env_id": "env-py", "active_schedule_id": "sched-alpha"},
            },
            "sched-beta": {
                "action": "UPSERT",
                "payload": {"project_id": "proj-beta", "env_id": "env-py", "active_schedule_id": "sched-beta"},
            },
            "meta-alpha-2": {
                "action": "UPSERT",
                "payload": {"project_id": "proj-alpha", "worker_id": "w-1", "env_id": "env-py"},
            },
        }

    def test_list_taskpyro_tasks_include_runs_false_skips_run_scans_and_keeps_project_ids(self):
        svc = mgmt_service.ManagementService(lambda: None, (types.SimpleNamespace(template_id="tpl-1"),))
        with (
            mock.patch.object(svc, "list_schedules", return_value={"schedules": self._sample_schedules()}),
            mock.patch.object(svc, "_latest_entity_map", return_value=self._sample_task_meta()),
            mock.patch.object(svc, "_task_card_run_candidates", side_effect=AssertionError("unexpected run scan")),
            mock.patch.object(svc, "_get_runs_telemetry_cached", side_effect=AssertionError("unexpected telemetry scan")),
        ):
            res = svc.list_taskpyro_tasks(include_runs=False)

        counts: dict[str, int] = {}
        for task in res.get("tasks", []):
            pid = task["project_id"]
            counts[pid] = counts.get(pid, 0) + 1
            self.assertIsNone(task.get("last_run"))
            self.assertIsNone(task.get("active_run"))
        self.assertEqual(counts, {"proj-alpha": 2, "proj-beta": 1})

    def test_list_projects_enriched_calls_include_runs_false_without_run_or_extra_schedule_scans(self):
        svc = mgmt_service.ManagementService(lambda: None, (types.SimpleNamespace(template_id="tpl-1"),))

        class EmptyCur:
            def execute(self, sql, params=None):
                return None

            def fetchall(self):
                return []

        class FakeTx:
            def __enter__(self):
                return EmptyCur()

            def __exit__(self, *_):
                return False

        def latest_entity(kind: str):
            return self._sample_task_meta() if kind == "task" else {}

        with (
            mock.patch.object(
                svc,
                "list_projects",
                return_value={
                    "projects": [
                        {"project_id": "proj-alpha", "versions": 2, "latest": "v2"},
                        {"project_id": "proj-beta", "versions": 1, "latest": "v1"},
                    ]
                },
            ),
            mock.patch.object(
                svc,
                "list_platform_users",
                return_value={"users": [{"username": "admin", "role": "admin", "allowed_projects": ["*"]}]},
            ),
            mock.patch.object(svc, "list_schedules", return_value={"schedules": self._sample_schedules()}) as sched_mock,
            mock.patch.object(svc, "_latest_entity_map", side_effect=latest_entity),
            mock.patch.object(svc, "transaction", return_value=FakeTx()),
            mock.patch.object(svc, "_task_card_run_candidates", side_effect=AssertionError("unexpected run scan")),
            mock.patch.object(svc, "_get_runs_telemetry_cached", side_effect=AssertionError("unexpected telemetry scan")),
            mock.patch.object(svc, "list_taskpyro_tasks", wraps=svc.list_taskpyro_tasks) as tasks_spy,
        ):
            res = svc.list_projects_enriched()

        tasks_spy.assert_called_once_with(include_runs=False)
        self.assertEqual(sched_mock.call_count, 1)
        by_pid = {p["project_id"]: p["task_count"] for p in res["projects"]}
        self.assertEqual(by_pid, {"proj-alpha": 2, "proj-beta": 1})


class ProxyAllowlistAndLogScopePerfTests(unittest.TestCase):
    def test_public_ui_proxy_allowed_host_headers_supports_443_custom_ui_port_and_ipv6(self):
        headers = public_ui_proxy._build_allowed_host_headers(
            {"127.0.0.1", "spiderpro.example.com", "2001:db8::1", "bad host/inject"},
            listen_port=18446,
            external_ui_port="28446",
        )
        # Bare hostname (reverse proxy :443), explicit :443, internal :18446, and custom SPIDERPRO_UI_PORT :28446
        self.assertIn("spiderpro.example.com", headers)
        self.assertIn("spiderpro.example.com:443", headers)
        self.assertIn("spiderpro.example.com:18446", headers)
        self.assertIn("spiderpro.example.com:28446", headers)
        self.assertIn("127.0.0.1:28446", headers)
        self.assertIn("[2001:db8::1]", headers)
        self.assertIn("[2001:db8::1]:28446", headers)
        # Invalid host syntax and unconfigured ports/domains are excluded
        self.assertNotIn("bad host/inject", headers)
        self.assertNotIn("spiderpro.example.com:9999", headers)
        self.assertNotIn("evil.example.com", headers)

    def test_non_admin_logs_endpoint_uses_lightweight_get_run_project_scope(self):
        user_tok = "tpsess_" + ("f" * 40)
        admin_tok = "a" * 40
        run_id = "11111111-1111-4111-8111-111111111111"
        att_id = "22222222-2222-4222-8222-222222222222"

        class LightScopeService:
            def __init__(self, proj_id: str):
                self.proj_id = proj_id
                self.scope_calls = 0

            def authenticate_session_token(self, tok):
                return {
                    "username": "op1",
                    "name": "Ops1",
                    "role": "user",
                    "allowed_paths": ["/", "/tasks", "/logs"],
                    "allowed_projects": ["proj-allowed"],
                    "allowed_environments": ["*"],
                }

            def get_run_project_scope(self, rid):
                self.scope_calls += 1
                return self.proj_id

            def get_run(self, rid):
                raise AssertionError("GET /logs must NOT call heavy get_run() when get_run_project_scope exists")

            def logs(self, rid, aid, stream, after, limit, **kw):
                return {"run_id": rid, "attempt_id": aid, "stream": stream, "records": [], "next_after": after}

        cred = mgmt_api.Credential("admin", "operator", hashlib.sha256(admin_tok.encode()).hexdigest())
        # Authorized project -> 200 without touching get_run()
        svc_ok = LightScopeService("proj-allowed")
        client_ok = TestClient(mgmt_api.create_app(svc_ok, (cred,)))
        r_ok = client_ok.get(
            f"/api/v1/runs/{run_id}/logs?attempt_id={att_id}&stream=STDOUT",
            headers={"Authorization": f"Bearer {user_tok}"},
        )
        self.assertEqual(r_ok.status_code, 200)
        self.assertEqual(svc_ok.scope_calls, 1)

        # Unauthorized project -> 403 without touching get_run()
        svc_deny = LightScopeService("proj-secret")
        client_deny = TestClient(mgmt_api.create_app(svc_deny, (cred,)))
        r_deny = client_deny.get(
            f"/api/v1/runs/{run_id}/logs?attempt_id={att_id}&stream=STDOUT",
            headers={"Authorization": f"Bearer {user_tok}"},
        )
        self.assertEqual(r_deny.status_code, 403)
        self.assertEqual(svc_deny.scope_calls, 1)

    def test_telemetry_cache_uses_attempt_id_pk_prefix_on_delta_reads(self):
        from collections import OrderedDict

        svc = object.__new__(mgmt_service.ManagementService)
        svc._telemetry_cache = OrderedDict()
        svc._telemetry_cache_lock = threading.Lock()
        svc._telemetry_cache_max = 16
        delta_sqls: list[tuple[str, tuple]] = []

        rows_v1 = [
            {"run_id": "run-att", "attempt_id": "att-2", "stream": "STDOUT", "seq": 0,
             "data": b"progress=1/4\n"},
        ]
        rows_v2 = rows_v1 + [
            {"run_id": "run-att", "attempt_id": "att-2", "stream": "STDOUT", "seq": 1,
             "data": b"progress=2/4\n"},
        ]

        class _AttCur:
            def __init__(self, rows):
                self.rows = rows
                self._res = []

            def execute(self, sql, params=None):
                if "COUNT(*) AS rec_cnt" in sql:
                    self._res = [{
                        "run_id": "run-att",
                        "attempt_id": "att-2",
                        "stream": "STDOUT",
                        "rec_cnt": len(self.rows),
                        "min_seq": 0,
                        "max_seq": len(self.rows) - 1,
                    }]
                elif "AND attempt_id = %s AND stream = %s AND seq > %s" in sql:
                    delta_sqls.append((sql, params))
                    rid, att_id, st, old_max = params
                    self._res = [r for r in self.rows if r["attempt_id"] == att_id and r["stream"] == st and r["seq"] > old_max]
                else:
                    self._res = list(self.rows)

            def fetchall(self):
                return list(self._res)

        t1 = svc._get_runs_telemetry_cached(_AttCur(rows_v1), ["run-att"])["run-att"]
        self.assertEqual(t1["progress_current"], 1)
        t2 = svc._get_runs_telemetry_cached(_AttCur(rows_v2), ["run-att"])["run-att"]
        self.assertEqual(t2["progress_current"], 2)
        self.assertEqual(len(delta_sqls), 1)
        self.assertEqual(delta_sqls[0][1], ("run-att", "att-2", "STDOUT", 0))

    def test_terminal_sealed_telemetry_cache_zero_sql_on_warm_calls(self):
        from collections import OrderedDict
        from datetime import datetime, timedelta, timezone

        svc = object.__new__(mgmt_service.ManagementService)
        svc._telemetry_cache = OrderedDict()
        svc._telemetry_cache_lock = threading.Lock()
        svc._telemetry_cache_max = 4096

        old_done = datetime.now(timezone.utc) - timedelta(seconds=30)
        run_meta = {
            "run-sealed-1": {"state": "SUCCEEDED", "finished_at": old_done, "attempt_id": "att-1"},
            "run-sealed-empty": {"state": "FAILED", "finished_at": old_done, "attempt_id": "att-2"},
        }

        class _ColdCur:
            def __init__(self):
                self.sqls = []
                self._res = []

            def execute(self, sql, params=None):
                self.sqls.append((sql, params))
                if "COUNT(*) AS rec_cnt" in sql:
                    self._res = [{
                        "run_id": "run-sealed-1",
                        "attempt_id": "att-1",
                        "stream": "STDOUT",
                        "rec_cnt": 1,
                        "min_seq": 0,
                        "max_seq": 0,
                    }]
                else:
                    self._res = [{
                        "run_id": "run-sealed-1",
                        "stream": "STDOUT",
                        "seq": 0,
                        "data": b"progress=3/5\n",
                    }]

            def fetchall(self):
                return list(self._res)

        cold_cur = _ColdCur()
        t1 = svc._get_runs_telemetry_cached(
            cold_cur, ["run-sealed-1", "run-sealed-empty"], run_meta=run_meta,
        )
        self.assertEqual(t1["run-sealed-1"]["progress_current"], 3)
        self.assertEqual(t1["run-sealed-1"]["progress_total"], 5)
        self.assertGreaterEqual(len(cold_cur.sqls), 1)
        # Both runs (with rows and with zero rows) must be sealed without storing _RunTelemetryAccumulator.
        for rk in ("run-sealed-1", "run-sealed-empty"):
            entry = svc._telemetry_cache[(rk, ("STDOUT", "STDERR", "EVENT"))]
            self.assertEqual(entry[0], "SEALED")
            self.assertFalse(any(isinstance(x, mgmt_service._RunTelemetryAccumulator) for x in entry))

        class _ZeroSqlCur:
            def execute(self, sql, params=None):
                raise AssertionError(f"Expected 0 SQL on warm sealed terminal runs, got: {sql}")

            def fetchall(self):
                return []

        stats = {}
        t2 = svc._get_runs_telemetry_cached(
            _ZeroSqlCur(), ["run-sealed-1", "run-sealed-empty"],
            run_meta=run_meta, stats_out=stats,
        )
        self.assertEqual(t2["run-sealed-1"]["progress_current"], 3)
        self.assertFalse(stats["hydrating"])
        self.assertEqual(stats["hydrated_count"], 2)
        self.assertEqual(stats["total_count"], 2)

    def test_bounded_cold_hydration_defers_older_runs_and_schedules_bg(self):
        from collections import OrderedDict
        from datetime import datetime, timedelta, timezone

        svc = object.__new__(mgmt_service.ManagementService)
        svc._telemetry_cache = OrderedDict()
        svc._telemetry_cache_lock = threading.Lock()
        svc._telemetry_cache_max = 4096
        scheduled_batches = []
        svc._schedule_telemetry_hydration = lambda ids, *, include_stderr=True, run_meta=None: scheduled_batches.append(
            (list(ids), include_stderr, dict(run_meta or {}))
        )

        old_done = datetime.now(timezone.utc) - timedelta(seconds=30)
        run_ids = ["run-cold-1", "run-cold-2", "run-cold-3"]
        run_meta = {
            rid: {"state": "SUCCEEDED", "finished_at": old_done, "attempt_id": f"att-{idx}"}
            for idx, rid in enumerate(run_ids, 1)
        }

        class _FetchManyCur:
            def __init__(self):
                self._res = []
                self._consumed = False

            def execute(self, sql, params=None):
                self._consumed = False
                if "COUNT(*) AS rec_cnt" in sql:
                    self._res = [
                        {
                            "run_id": rid,
                            "attempt_id": run_meta[rid]["attempt_id"],
                            "stream": "STDOUT",
                            "rec_cnt": 1,
                            "min_seq": 0,
                            "max_seq": 0,
                        }
                        for rid in run_ids
                    ]
                else:
                    rid = params[0]
                    self._res = [{
                        "run_id": rid,
                        "stream": "STDOUT",
                        "seq": 0,
                        "data": b"progress=1/2\n",
                    }]

            def fetchall(self):
                return list(self._res)

            def fetchmany(self, size=512):
                if self._consumed:
                    return []
                self._consumed = True
                return list(self._res)

        stats = {}
        out = svc._get_runs_telemetry_cached(
            _FetchManyCur(), run_ids,
            run_meta=run_meta, max_cold_seconds=0.0, stats_out=stats,
        )
        # First run parsed immediately; remaining 2 deferred to single-flight background hydrator.
        self.assertIn("run-cold-1", out)
        self.assertNotIn("run-cold-2", out)
        self.assertTrue(stats["hydrating"])
        self.assertEqual(stats["hydrated_count"], 1)
        self.assertEqual(stats["total_count"], 3)
        self.assertEqual(len(scheduled_batches), 1)
        self.assertEqual([item[0] for item in scheduled_batches[0][0]], ["run-cold-2", "run-cold-3"])

    def test_unified_audit_prunes_branches_and_pushes_sql_filters(self):
        from contextlib import contextmanager

        svc = object.__new__(mgmt_service.ManagementService)
        captured = []

        class _AuditCur:
            def execute(self, sql, params=None):
                captured.append((sql, params))

            def fetchall(self):
                return []

        @contextmanager
        def fake_tx():
            yield _AuditCur()

        svc.transaction = fake_tx
        rows = svc.list_unified_audit(limit=20, module="SETTINGS", actor_id="alice", q="smtp_100%")
        self.assertEqual(rows["events"], [])
        self.assertEqual(len(captured), 1)
        sql, params = captured[0]
        self.assertIn("crawler.system_settings_audit", sql)
        self.assertNotIn("UNION ALL", sql)
        self.assertNotIn("crawler.management_audit", sql)
        self.assertIn("b.actor_id = %s", sql)
        self.assertIn("LIKE %s ESCAPE '!'", sql)
        self.assertLess(sql.index("b.actor_id = %s"), sql.index("LIMIT %s"))
        self.assertIn("alice", params)
        self.assertIn("%smtp!_100!%%", params)


class V1030CachePoolAndTelemetryHardeningTests(unittest.TestCase):
    def test_latest_entity_map_excludes_runtpl_and_never_caches_empty_on_db_error(self):
        from collections import OrderedDict
        from contextlib import contextmanager

        svc = object.__new__(mgmt_service.ManagementService)
        svc._cache_lock = threading.Lock()
        svc._entity_map_cache = OrderedDict()
        svc._entity_map_cache_enabled = True
        seen_sqls: list[str] = []

        class _OkCur:
            def execute(self, sql, params=None):
                seen_sqls.append(" ".join(sql.split()))

            def fetchall(self):
                return [{"entity_id": "alert_policy:default", "action": "UPSERT", "payload_json": {"enabled": True}, "recorded_at": None}]

        @contextmanager
        def ok_tx():
            yield _OkCur()

        svc.transaction = ok_tx
        res = svc._latest_entity_map("notification_config")
        self.assertIn("alert_policy:default", res)
        self.assertIn("NOT LIKE 'runtpl:%%'", seen_sqls[-1])
        self.assertIn("NOT LIKE 'tpl_args:%%'", seen_sqls[-1])

        # Force cache expiry, then simulate DB error -> must preserve stale cache and NEVER cache {}
        svc._entity_map_cache["notification_config"] = (time.monotonic() - 30.0, dict(res))

        @contextmanager
        def fail_tx():
            raise RuntimeError("pg timeout")
            yield

        svc.transaction = fail_tx
        fallback = svc._latest_entity_map("notification_config")
        self.assertIn("alert_policy:default", fallback)

        # Uncached entity type failing SQL must NOT poison _entity_map_cache with {}
        empty_err = svc._latest_entity_map("task")
        self.assertEqual(empty_err, {})
        self.assertNotIn("task", svc._entity_map_cache)

    def test_live_pkg_cache_generation_drops_stale_swr_and_skips_exception_caching(self):
        from collections import OrderedDict

        svc = object.__new__(mgmt_service.ManagementService)
        svc._cache_lock = threading.Lock()
        svc._live_pkg_cache = OrderedDict()
        svc._live_pkg_inflight = set()
        svc._live_pkg_gen = {}
        svc._is_local_master_worker = lambda wid: True

        # 1) Stale SWR thread invalidated mid-flight must NOT overwrite _live_pkg_cache
        started = threading.Event()
        release = threading.Event()

        def slow_probe():
            started.set()
            release.wait(timeout=2.0)
            return [{"name": "stale-pkg", "version": "1.0"}]

        svc._schedule_live_pkg_refresh("pip:rt-gen", slow_probe)
        self.assertTrue(started.wait(timeout=1.0))
        svc._invalidate_live_pkg_cache("pip:rt-gen")
        release.set()
        for _ in range(40):
            if "pip:rt-gen" not in svc._live_pkg_inflight:
                break
            time.sleep(0.02)
        self.assertIsNone(svc._cache_get("_live_pkg_cache", "pip:rt-gen"))

        # 2) Probe raising exception must NOT cache []
        svc._run_live_pip_probe = lambda rt, **kw: (_ for _ in ()).throw(RuntimeError("pip timeout"))
        out = svc._probe_live_pip_packages("rt-err", {"worker_id": "master-node-01"}, cold_swr=False)
        self.assertEqual(out, [])
        self.assertIsNone(svc._cache_get("_live_pkg_cache", "pip:rt-err"))

    def test_telemetry_truncation_breaks_and_caches_sealed_truncated_summary(self):
        from collections import OrderedDict
        from datetime import timedelta

        svc = object.__new__(mgmt_service.ManagementService)
        svc._telemetry_cache = OrderedDict()
        svc._telemetry_cache_lock = threading.Lock()
        svc._telemetry_cache_max = 64

        old_done = datetime.now(timezone.utc) - timedelta(seconds=30)
        run_meta = {"run-big": {"state": "SUCCEEDED", "finished_at": old_done, "attempt_id": "att-big"}}
        big_chunk = b"x" * (33 * 1024 * 1024)
        batches_fetched = 0

        class _BigCur:
            def __init__(self):
                self._step = 0

            def execute(self, sql, params=None):
                self._is_sig = "COUNT(*) AS rec_cnt" in sql
                self._step = 0

            def fetchall(self):
                return [{
                    "run_id": "run-big", "attempt_id": "att-big", "stream": "STDOUT",
                    "rec_cnt": 10, "min_seq": 0, "max_seq": 9,
                }]

            def fetchmany(self, size=2048):
                nonlocal batches_fetched
                if self._step >= 5:
                    return []
                self._step += 1
                batches_fetched += 1
                return [
                    {"run_id": "run-big", "stream": "STDOUT", "seq": self._step * 2, "data": big_chunk},
                    {"run_id": "run-big", "stream": "STDOUT", "seq": self._step * 2 + 1, "data": big_chunk},
                    {"run_id": "run-big", "stream": "STDOUT", "seq": self._step * 2 + 2, "data": big_chunk},
                ]

        out = svc._get_runs_telemetry_cached(_BigCur(), ["run-big"], run_meta=run_meta)
        self.assertTrue(out["run-big"].get("truncated"))
        # Must break immediately after exceeding 64 MiB on batch 1, never fetching remaining batches
        self.assertEqual(batches_fetched, 1)
        # Sealed truncated summary IS cached so subsequent calls execute 0 SQL
        ck = ("run-big", ("STDOUT", "STDERR", "EVENT"))
        self.assertIn(ck, svc._telemetry_cache)
        self.assertEqual(svc._telemetry_cache[ck][0], "SEALED")

    def test_log_bytes_cache_waits_10s_grace_before_caching_terminal_run(self):
        from collections import OrderedDict
        from contextlib import contextmanager
        from datetime import timedelta

        now = datetime.now(timezone.utc)
        fresh_done = now - timedelta(seconds=2)
        sealed_done = now - timedelta(seconds=30)

        class _LogCur:
            def __init__(self):
                self._one = None
                self._all = []

            def execute(self, sql, params=None):
                self._one = None
                self._all = []
                if "FROM crawler.platform_log_cleanups" in sql and "LIMIT 1" in sql:
                    self._one = {"retention_days": 7, "auto_clean_enabled": True}
                elif "SUM(pg_column_size(data))" in sql:
                    self._all = [{"rid": rid, "total_bytes": 128} for rid in params[0]]

            def fetchone(self):
                return self._one

            def fetchall(self):
                return list(self._all)

        @contextmanager
        def tx_log():
            yield _LogCur()

        svc = object.__new__(mgmt_service.ManagementService)
        svc._cache_lock = threading.Lock()
        svc._run_log_bytes_cache = OrderedDict()
        svc._run_log_bytes_cache_max = 64
        svc.transaction = tx_log
        svc.list_schedules = lambda limit=100: {"schedules": []}
        svc._resolve_runs_ownership = lambda runs: ({}, {})
        svc.list_runs = lambda limit=100: [
            {"run_id": "run-fresh", "state": "SUCCEEDED", "finished_at": fresh_done, "created_at": fresh_done, "worker_id": "w1", "project_version_id": "p@1"},
            {"run_id": "run-sealed", "state": "SUCCEEDED", "finished_at": sealed_done, "created_at": sealed_done, "worker_id": "w1", "project_version_id": "p@1"},
        ]

        svc.list_task_log_files()
        self.assertNotIn("run-fresh", svc._run_log_bytes_cache)
        self.assertEqual(svc._run_log_bytes_cache.get("run-sealed"), 128)

    def test_v1031_management_listener_percent_40_and_startup_diag(self):
        import asyncio
        import contextlib
        import os
        from crawler_management.management_listener import management_only

        async def _ok_app(scope, receive, send):
            scope["seen"] = True
            await send({"type": "http.response.start", "status": 204, "headers": []})
            await send({"type": "http.response.body", "body": b"", "more_body": False})

        def _invoke(path: str, raw_path: bytes):
            scope = {
                "type": "http", "scheme": "https", "path": path, "raw_path": raw_path,
                "query_string": b"", "headers": [(b"host", b"admin.test.invalid")],
            }
            events = []
            async def recv(): return {"type": "http.request", "body": b"", "more_body": False}
            async def send(msg): events.append(msg)
            asyncio.run(management_only(_ok_app, server_name="admin.test.invalid")(scope, recv, send))
            return scope, next(m["status"] for m in events if m["type"] == "http.response.start")

        # Email username encoded with %40 is accepted
        sc_ok, st_ok = _invoke(
            "/api/v1/users/alice@example.com/update",
            b"/api/v1/users/alice%40example.com/update",
        )
        self.assertTrue(sc_ok.get("seen"))
        self.assertEqual(st_ok, 204)

        # Other percent encodings (%6d, %2f, %2540) remain strictly rejected with 404
        for dec_p, raw_p in (
            ("/api/v1/me", b"/api/v1/%6de"),
            ("/api/v1/users/a/b", b"/api/v1/users/a%2fb"),
            ("/api/v1/users/alice%40example.com/update", b"/api/v1/users/alice%2540example.com/update"),
        ):
            sc_bad, st_bad = _invoke(dec_p, raw_p)
            self.assertIsNone(sc_bad.get("seen"))
            self.assertEqual(st_bad, 404)

        # management_api._format_startup_failure emits safe class+code without leaking DSN/secrets
        self.assertEqual(
            management_api._format_startup_failure(ValueError("MANAGEMENT_DATABASE_ROLE_INVALID")),
            "ValueError:MANAGEMENT_DATABASE_ROLE_INVALID",
        )
        self.assertEqual(
            management_api._format_startup_failure(RuntimeError("postgresql://user:supersecret@127.0.0.1/db")),
            "RuntimeError",
        )
        err_buf = io.StringIO()
        with mock.patch.dict(os.environ, {"SPIDERPRO_STARTUP_DIAG": "1"}), \
             mock.patch.object(management_api, "read_private", side_effect=ValueError("MANAGEMENT_PRIVATE_FILE_INVALID")), \
             contextlib.redirect_stderr(err_buf):
            rc = management_api.main(["--config", "missing.json"])
        self.assertEqual(rc, 1)
        self.assertEqual(err_buf.getvalue(), "MANAGEMENT_START_FAILED ValueError:MANAGEMENT_PRIVATE_FILE_INVALID\n")


if __name__ == "__main__":
    unittest.main()
