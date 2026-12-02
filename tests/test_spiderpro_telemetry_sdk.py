import io
import json
import os
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

CODE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CODE / "src"))
sys.path.insert(0, str(CODE / "sdk"))

from crawler_management.service import ManagementService
from crawler_management.telemetry import parse_run_telemetry
from spiderpro_telemetry import SpiderProReporter


class SpiderProTelemetrySdkTests(unittest.TestCase):
    def test_reporter_emits_domain_neutral_spiderpro_events_and_round_trips(self):
        buf = io.StringIO()
        rep = SpiderProReporter(total_tasks=10, target_label="ecommerce-catalog", stream=buf)
        rep.start()
        for i in range(6):
            rep.record_success(f"SKU-{i:03d}", items=3)
        for i in range(3):
            # Arbitrary non-flight empty reason must NEVER be misclassified as technical_failure
            rep.record_empty(f"SKU-EMPTY-{i}", reason="页面无在售商品")
        rep.record_tech_failure("SKU-ERR-0", reason="curl: (28) Connection timed out", retried=True)
        rep.record_stored(records=18, payload_bytes=65432)
        rep.finish()

        text = buf.getvalue()
        for forbidden in ("航线", "航班", "无直达", "首屏未解析到直达航班"):
            self.assertNotIn(forbidden, text)
        self.assertIn("SPIDERPRO-EVENT ", text)

        raw = text.encode("utf-8")
        # Even with legacy_compat disabled, standard protocol parses everything cleanly
        parsed = parse_run_telemetry([{"stream": "STDOUT", "seq": 0, "data": raw}], adapters={"standard"})
        self.assertEqual(parsed["progress_total"], 10)
        self.assertEqual(parsed["progress_current"], 10)
        self.assertEqual(parsed["requests_succeeded"], 6)
        self.assertEqual(parsed["requests_failed"], 4)
        self.assertEqual(parsed["empty_results"], 3)
        self.assertEqual(parsed["no_nonstop_routes"], 3)  # deprecated alias
        self.assertEqual(parsed["technical_failures"], 1)
        self.assertEqual(parsed["items_succeeded"], 18)
        self.assertEqual(parsed["stored_succeeded"], 18)
        self.assertEqual(parsed["bytes_crawled"], 65432)
        self.assertEqual(parsed["task_success_rate_pct"], 60.0)
        self.assertEqual(parsed["route_success_rate_pct"], 60.0)  # deprecated alias
        self.assertEqual(parsed["request_health_rate_pct"], 90.0)

    def test_legacy_compat_adapter_can_be_disabled_via_env(self):
        legacy_log = (
            "2026-11-26 07:51:16 | INFO | MainThread | 采集任务启动 | 航线数=10\n"
            "2026-11-26 07:51:17 | INFO | MainThread | 采集成功 | 航线=A-B | 航班数=4\n"
        ).encode("utf-8")
        with patch.dict(os.environ, {"SPIDERPRO_TELEMETRY_ADAPTERS": "standard,generic"}, clear=False):
            parsed = ManagementService._parse_run_telemetry([{"stream": "STDOUT", "seq": 0, "data": legacy_log}])
        self.assertEqual(parsed["tasks_succeeded"], 0)
        self.assertEqual(parsed["items_succeeded"], 0)
        self.assertEqual(parsed["progress_total"], 0)

    def test_custom_declarative_regex_rules_parse_arbitrary_project_logs(self):
        rules = json.dumps([
            {"pattern": r"SAVED_PRODUCTS=(\d+)", "field": "items_succeeded", "mode": "add", "group": 1},
            {"pattern": r"STORED_ROWS=(\d+)", "field": "stored_succeeded", "mode": "add", "group": 1},
            {"pattern": r"OUT_OF_STOCK", "field": "empty_results", "mode": "inc"},
            {"pattern": r"STEP\s+(\d+)/(\d+)", "field": "progress_current", "mode": "max", "group": 1, "total_group": 2},
        ])
        sample = (
            "STEP 1/5 SAVED_PRODUCTS=12 STORED_ROWS=12\n"
            "STEP 2/5 OUT_OF_STOCK\n"
            "STEP 3/5 SAVED_PRODUCTS=8 STORED_ROWS=8\n"
        ).encode("utf-8")
        with patch.dict(
            os.environ,
            {
                "SPIDERPRO_TELEMETRY_ADAPTERS": "standard,custom",
                "SPIDERPRO_TELEMETRY_RULES_JSON": rules,
            },
            clear=False,
        ):
            parsed = ManagementService._parse_run_telemetry([{"stream": "STDOUT", "seq": 0, "data": sample}])
        self.assertEqual(parsed["items_succeeded"], 20)
        self.assertEqual(parsed["stored_succeeded"], 20)
        self.assertEqual(parsed["empty_results"], 1)
        self.assertEqual(parsed["technical_failures"], 0)
        self.assertEqual(parsed["progress_current"], 3)
        self.assertEqual(parsed["progress_total"], 5)

    def test_platform_core_files_contain_no_domain_hardcoding(self):
        forbidden = ("航线", "航班", "无直达", "FLIGHT_LIVE_STREAM", "PROD-MONITOR-ITEMS", "tpl-prod-monitor", "--no-fresh")
        core_files = [
            CODE / "src/crawler_management/service.py",
            CODE / "src/crawler_management/telemetry.py",
            CODE / "sdk/spiderpro_telemetry.py",
            CODE / "src/crawler_management/spiderpro/app.js",
            CODE / "src/crawler_management/spiderpro/index.html",
        ]
        preview_fp = CODE / "src/crawler_management/spiderpro/preview.js"
        if preview_fp.exists():
            core_files.append(preview_fp)
        for fp in core_files:
            content = fp.read_text(encoding="utf-8")
            for term in forbidden:
                self.assertNotIn(term, content, f"Domain-specific term {term!r} leaked into {fp.name}")


if __name__ == "__main__":
    unittest.main()
