"""Static guards and Node/DOM-mock behavior tests, not live browser E2E."""
from html.parser import HTMLParser
from pathlib import Path
import re
import shutil
import subprocess
import unittest


CODE = Path(__file__).resolve().parents[1]
UI = CODE / "src/crawler_management/spiderpro"


class Elements(HTMLParser):
    def __init__(self):
        super().__init__()
        self.elements = []

    def handle_starttag(self, tag, attrs):
        self.elements.append((tag, dict(attrs)))


class ManagementUITests(unittest.TestCase):
    def test_js_element_ids_exist_in_html(self):
        js = (UI / "app.js").read_text(encoding="utf-8")
        html = (UI / "index.html").read_text(encoding="utf-8")
        used = set(re.findall(r'\$\("([A-Za-z0-9_-]+)"\)', js))
        defined = set(re.findall(r'id="([A-Za-z0-9_-]+)"', html))
        missing = sorted(used - defined)
        self.assertEqual(missing, [], "app.js references ids missing from index.html")

    def test_assets_exist_and_are_wired(self):
        html = (UI / "index.html").read_text(encoding="utf-8")
        self.assertIn('/spiderpro/app.js', html)
        self.assertIn('/spiderpro/app.css', html)
        self.assertTrue((UI / "app.js").is_file())
        self.assertTrue((UI / "app.css").is_file())

    def test_ui_javascript_uses_only_allowlisted_writes(self):
        source = (UI / "app.js").read_text(encoding="utf-8")
        for endpoint in ("/api/v1/workers", "/api/v1/templates", "/api/v1/runs"):
            self.assertIn(endpoint, source)
        self.assertIn('"/cancel"', source)
        self.assertIn("WRITE_PATHS.some", source)
        self.assertNotIn('method: "DELETE"', source)
        self.assertNotIn('method: "PUT"', source)
        self.assertNotIn('method: "PATCH"', source)
        for write in ("/versions", "/deployments"):
            self.assertIn(write, source)
        for forbidden in ("/internal/", "localStorage", "sessionStorage", "console.log", "innerHTML"):
            self.assertNotIn(forbidden, source)

    def test_upload_and_deploy_elements_are_wired(self):
        html = (UI / "index.html").read_text(encoding="utf-8")
        for element in ("project-id", "project-zip", "upload-version", "versions"):
            self.assertIn('id="' + element + '"', html)
        source = (UI / "app.js").read_text(encoding="utf-8")
        self.assertIn("crypto.subtle.digest", source)
        self.assertIn("x-archive-sha256", source)
        self.assertIn("WORKER_REPORTED_ARCHIVE", source)

    def test_no_inline_script_or_style_in_html(self):
        html = (UI / "index.html").read_text(encoding="utf-8")
        parser = Elements()
        parser.feed(html)
        for tag, attrs in parser.elements:
            self.assertNotEqual(tag, "style")
            self.assertNotIn("style", attrs)
            self.assertFalse(any(name.startswith("on") for name in attrs))
            if tag == "script":
                self.assertEqual(attrs.get("src"), "/spiderpro/app.js")

    def test_structure_unique_ids_title_and_cancel_controls(self):
        html = (UI / "index.html").read_text(encoding="utf-8")
        parser = Elements()
        parser.feed(html)
        ids = [attrs["id"] for _, attrs in parser.elements if "id" in attrs]
        self.assertEqual(len(ids), len(set(ids)))
        self.assertEqual(ids.count("versions"), 1)
        self.assertNotIn("只读查看器", html)
        self.assertIn("爬虫任务管理系统", html)
        for page in ("dashboard", "projects", "runs", "schedules", "environments", "files",
                     "logs", "metrics", "alerts", "workers", "templates", "access",
                     "audit", "settings"):
            self.assertIn('data-page="' + page + '"', html)
        self.assertNotIn('data-page="notifications"', html)
        self.assertIn('class="sidebar"', html)
        self.assertIn('id="dashboard-runs"', html)
        self.assertIn('id="worker-cards"', html)
        self.assertIn('id="log-runs"', html)
        self.assertIn('id="version-detail"', html)
        self.assertIn('id="log-event"', html)
        self.assertIn('id="stat-health"', html)
        self.assertIn('class="feature-card"', html)
        self.assertIn('class="pending-badge"', html)
        self.assertIn('id="cancel-run"', html)
        self.assertIn('id="cancel-confirm"', html)
        self.assertIn('id="cancel-confirm-yes"', html)
        self.assertIn('id="error"', html)
        self.assertIn('role="alert"', html)
        self.assertIn('id="detail-status"', html)

    def test_templates_are_explicitly_read_only_and_logs_have_feedback(self):
        html = (UI / "index.html").read_text(encoding="utf-8")
        for element in ("template-note", "template-detail", "log-status-stdout", "log-status-stderr"):
            self.assertIn('id="' + element + '"', html)
        self.assertIn("当前 API 只有查询", html)
        for text in ("阶段3", "阶段5", "阶段6", "阶段7", "阶段9", "待联调"):
            self.assertIn(text, html)
        js = (UI / "app.js").read_text(encoding="utf-8")
        for text in ("Idempotency-Key", "CANCEL_REQUESTED", "TextDecoder", "next_after", "authEpoch", "redirect: \"error\"", "/healthz", "/revoke", "EVENT"):
            self.assertIn(text, js)

    def test_executable_dom_mock_scenarios(self):
        node = shutil.which("node")
        self.assertIsNotNone(node, "Node runtime required for UI behavior tests")
        result = subprocess.run([node, "--test", str(CODE / "tests/management_ui_behavior.cjs")],
                                capture_output=True, text=True, encoding="utf-8", timeout=60)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_runs_filters_and_auto_refresh_are_wired(self):
        html = (UI / "index.html").read_text(encoding="utf-8")
        for element in ("filter-state", "filter-worker", "auto-refresh", "run-meta"):
            self.assertIn('id="' + element + '"', html)
        source = (UI / "app.js").read_text(encoding="utf-8")
        self.assertIn("setInterval", source)
        self.assertIn("limit=16", source)
        self.assertIn("loadMore", source)

    def test_api_exposes_ui_routes_and_runs_list(self):
        source = (CODE / "src/crawler_management/api.py").read_text(encoding="utf-8")
        self.assertIn('"/spiderpro"', source)
        self.assertIn('"/spiderpro/app.js"', source)
        self.assertIn('"/spiderpro/app.css"', source)
        self.assertIn('"/api/v1/runs"', source)
        self.assertIn("script-src 'self'", source)

    def test_management_listener_allows_ui_paths(self):
        source = (CODE / "src/crawler_management/management_listener.py").read_text(encoding="utf-8")
        self.assertIn('path.startswith("/spiderpro/")', source)
        self.assertIn('path == "/spiderpro"', source)

    def test_r59_layout_guards_dist_grid_pager_and_removed_settings_sections(self):
        html = (UI / "index.html").read_text(encoding="utf-8")
        js = (UI / "app.js").read_text(encoding="utf-8")
        redesign = (UI / "redesign.css").read_text(encoding="utf-8")
        for removed_id in ("tp-nav-sub-license", "tp-nav-sub-email", "tp-license-settings-panel", "tp-smtp-settings-panel"):
            self.assertNotIn(removed_id, html)
            self.assertNotIn(removed_id, js)
        self.assertIn('id="tp-dist-cols-select"', html)
        self.assertIn('id="tp-dist-nodes-pager"', html)
        for opt in ('value="3"', 'value="4"', 'value="6"'):
            self.assertIn(opt, html)
        self.assertIn('.tp-dist-progress-fill[data-pct="38"]', redesign)
        self.assertIn('.tp-dist-progress-fill[data-pct="100"]', redesign)
        self.assertIn(".tp-node-card.node-row", redesign)
        self.assertIn(".tp-users-toolbar > select", redesign)
        self.assertIn(".tp-std-pager-right select", redesign)
        # r60: environment auto-discovery, uniform node card buttons, Windows platform icon & OS filter
        self.assertIn('id="tp-node-env-scan-banner"', html)
        self.assertIn('id="tp-discover-envs-top-btn"', html)
        self.assertIn("环境类型与版本", html)
        self.assertIn("可执行路径", html)
        self.assertNotIn("🪟", html)
        self.assertNotIn("🪟", js)
        self.assertIn("/api/v1/environments/discover", js)
        self.assertIn("tp-dist-act-btn", js)
        self.assertIn("createTpPlatformBadge", js)
        self.assertIn("resolveTpNodeOs", js)
        proxy_src = (CODE / "deploy/scripts/public_ui_proxy.py").read_text(encoding="utf-8")
        self.assertIn("/api/v1/environments/discover", proxy_src)
        self.assertIn("/api/v1/workers/[A-Za-z0-9._-]{1,128}/delete", proxy_src)
        docker_compose = (CODE / "deploy/docker-worker/docker-compose.yml").read_text(encoding="utf-8")
        docker_daemon = (CODE / "deploy/docker-worker/worker_daemon.py").read_text(encoding="utf-8")
        for docker_src in (docker_compose, docker_daemon):
            self.assertIsNone(re.search(r"\b10\.178\.\d+\.\d+\b", docker_src))
        self.assertIn("MASTER_URL=${MASTER_URL:?", docker_compose)
        self.assertIn('os.environ.get("MASTER_URL", "")', docker_daemon)
        self.assertIn("parsed_master.netloc", docker_daemon)
        # r61: open-source readiness — forbid hardcoded cluster IPs and specific host/worker literals
        svc_src = (CODE / "src/crawler_management/service.py").read_text(encoding="utf-8")
        api_src = (CODE / "src/crawler_management/api.py").read_text(encoding="utf-8")
        for name, content in (
            ("service.py", svc_src),
            ("api.py", api_src),
            ("public_ui_proxy.py", proxy_src),
            ("app.js", js),
            ("index.html", html),
        ):
            for forbidden_pattern in (
                r"\b10\.178\.\d+\.\d+\b",
                r"\bi-[a-z0-9]{8}\b",
                r"\bI-[A-Z0-9]{8}\b",
            ):
                self.assertIsNone(
                    re.search(forbidden_pattern, content),
                    f"hardcoded internal pattern {forbidden_pattern!r} found in {name}",
                )
            for forbidden_literal in (
                "linux-207",
                "linux-211",
                "windows-102",
                "windows-103",
                "windows-104",
                "google_flight",
                "expedia_off",
            ):
                self.assertNotIn(forbidden_literal, content, f"hardcoded literal {forbidden_literal!r} found in {name}")

    def test_r62_no_dead_static_buttons_no_blank_settings_toggle_and_zip_upload_uses_request(self):
        html = (UI / "index.html").read_text(encoding="utf-8")
        js = (UI / "app.js").read_text(encoding="utf-8")
        proxy_src = (CODE / "deploy/scripts/public_ui_proxy.py").read_text(encoding="utf-8")
        parser = Elements()
        parser.feed(html)
        static_btn_ids = [attrs["id"] for tag, attrs in parser.elements if tag == "button" and "id" in attrs]
        unwired = [bid for bid in static_btn_ids if bid not in js]
        self.assertEqual(unwired, [], f"Static buttons unreferenced in app.js: {unwired}")
        self.assertNotIn("rawBody: true", js)
        self.assertIn("if (node.dataset && node.dataset.page) showPage(node.dataset.page);", js)
        self.assertIn("tpEnvShellAbortCtrl", js)
        self.assertIn("read == '/favicon.ico'", proxy_src)
        self.assertIn('typeof fb.text === "string"', js)
        svc_src = (CODE / "src/crawler_management/service.py").read_text(encoding="utf-8")
        api_src = (CODE / "src/crawler_management/api.py").read_text(encoding="utf-8")
        self.assertIn('strategy_token.upper() == "SPECIFIC"', svc_src)
        self.assertIn("deployment_ledger.issue(", api_src)
        self.assertIn('tpProIdeState.activePath = "";', js)
        self.assertIn("MANAGEMENT_ENVIRONMENT_PROTECTED_PATH", svc_src)
        self.assertIn("重新创建分布式环境", svc_src)
        self.assertIn('row["project_id"] not in deleted', svc_src)
        self.assertIn('"physical_provisioned": physical_provisioned', svc_src)
        self.assertIn("res.physical_provisioned === false", js)
        self.assertIn("include_deleted: bool = False", svc_src)
        self.assertIn("min(600", svc_src)
        self.assertIn("if (target) {", js)
        self.assertNotIn("target !== currentPage", js)
        self.assertIn("批量暂停完成，失败", js)
        # Preserve each task's newest manual cutoff, even after many unrelated
        # policy revisions. The retention integration test exercises its effect.
        listing = svc_src.split("def list_task_log_files(", 1)[1].split("def cleanup_task_log_files(", 1)[0]
        watermark_queries = [" ".join(sql.lower().split()) for sql in re.findall(r'"""(.*?)"""', listing, re.S)
                             if "platform_log_cleanups" in sql and "purged_before" in sql]
        self.assertEqual(len(watermark_queries), 1)
        query = watermark_queries[0]
        self.assertRegex(query, r"\bmax\s*\(\s*purged_before\s*\)")
        self.assertRegex(query, r"\bgroup by\s+target_task\b")
        self.assertRegex(query, r"target_task\s*(?:<>|!=)\s*''\s+or\s+retention_days\s*=\s*0\b")
        self.assertNotRegex(query, r"\blimit\b")

    def test_r63_streamlined_six_nav_ia_and_drawers(self):
        html = (UI / "index.html").read_text(encoding="utf-8")
        js = (UI / "app.js").read_text(encoding="utf-8")
        redesign = (UI / "redesign.css").read_text(encoding="utf-8")
        # Strictly 6 visible top-level nav buttons & 4 system dropdown items
        nav_start = html.index('<nav class="nav-list"')
        nav_end = html.index('</nav>', nav_start)
        nav_html = html[nav_start:nav_end]
        compat_idx = nav_html.index('class="sp-legacy-nav-compat"')
        active_nav = nav_html[:compat_idx]
        self.assertNotIn('data-page="schedules"', active_nav)
        self.assertNotIn('data-page="chat"', active_nav)
        self.assertNotIn('data-page="files"', active_nav)
        self.assertNotIn('data-page="logs"', active_nav)
        self.assertIn('id="sp-nav-sub-maint"', active_nav)
        # 4 pills in system floating subnav
        gov_start = html.index('id="sp-gov-subnav"')
        gov_end = html.index('</div>', gov_start)
        gov_html = html[gov_start:gov_end]
        self.assertEqual(gov_html.count('class="sp-subnav-pill"'), 4)
        # Drawers & merged sub-tabs wired
        for required_id in (
            "sp-dash-metrics-mount",
            "sp-open-pyver-drawer-btn",
            "sp-alerts-subtab-rules",
            "sp-alerts-subtab-bots",
            "sp-alerts-bots-mount",
            "sp-sec-subtab-users",
            "sp-sec-subtab-audit",
            "sp-sec-audit-mount",
            "sp-maintenance-panel",
            "sp-maint-purge-files-btn",
            "sp-ai-drawer",
            "sp-pyver-drawer",
            "sp-profile-drawer",
        ):
            self.assertIn(f'id="{required_id}"', html)
            self.assertIn(required_id, js)
        self.assertIn(".sp-retired-nav", redesign)
        self.assertIn("#sp-ai-drawer", redesign)


if __name__ == "__main__":
    unittest.main()
