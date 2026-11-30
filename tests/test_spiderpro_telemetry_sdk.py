import io
from pathlib import Path
import sys
import unittest

CODE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CODE / "src"))
sys.path.insert(0, str(CODE / "sdk"))

from crawler_management.service import ManagementService
from spiderpro_telemetry import SpiderProReporter


class SpiderProTelemetrySdkTests(unittest.TestCase):
    def test_reporter_output_round_trips_through_master_telemetry_parser(self):
        buf = io.StringIO()
        rep = SpiderProReporter(total_tasks=10, target_label="demo-eu", stream=buf)
        rep.start()
        for i in range(6):
            rep.record_success(f"LHR->CDG-{i}", items=3)
        for i in range(3):
            rep.record_empty(f"AMS->MAD-{i}")
        rep.record_tech_failure("FRA->FCO-0", reason="网络请求失败：curl: (28) Connection timed out", retried=True)
        rep.record_stored(records=18, payload_bytes=65432)
        rep.finish()

        raw = buf.getvalue().encode("utf-8")
        parsed = ManagementService._parse_run_telemetry([{"stream": "STDOUT", "seq": 0, "data": raw}])
        self.assertEqual(parsed["progress_total"], 10)
        self.assertEqual(parsed["progress_current"], 10)
        self.assertEqual(parsed["requests_succeeded"], 6)
        self.assertEqual(parsed["requests_failed"], 4)
        self.assertEqual(parsed["no_nonstop_routes"], 3)
        self.assertEqual(parsed["technical_failures"], 1)
        self.assertEqual(parsed["items_succeeded"], 18)
        self.assertEqual(parsed["stored_succeeded"], 18)
        self.assertEqual(parsed["bytes_crawled"], 65432)
        self.assertEqual(parsed["route_success_rate_pct"], 60.0)
        self.assertEqual(parsed["request_health_rate_pct"], 90.0)


if __name__ == "__main__":
    unittest.main()
