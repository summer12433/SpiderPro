"""Unit and API boundary tests for crawler metrics aggregation and alerts management."""
from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import sys
import unittest
from uuid import uuid4

from fastapi.testclient import TestClient

CODE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CODE / "src"))
from crawler_management.api import Credential, create_app
from crawler_management.service import ManagementService, TaskTemplate


class TelemetryParserTests(unittest.TestCase):
    def test_parses_real_crawl_stdout_and_structured_event_records(self):
        stdout_raw = (
            'CRAWL-REPORT {"external_reachable": true, "ok": true, "pages_fetched": 2, "pages_total": 3, "platform": "linux"}\n'
            "CRAWLED 200 https://example.com bytes=1256 title=Example Domain\n"
            "CRAWLED 200 https://example.com/about bytes=2048 title=About\n"
            "CRAWLED 503 https://example.com/down bytes=0 title=-\n"
            "REAL-CRAWL-DONE\n"
        ).encode("utf-8")
        event_raw = (
            json.dumps({"schema": "crawler.event.v1", "type": "request_retried"}) + "\n"
            + json.dumps({"schema": "crawler.event.v1", "type": "parse_error"}) + "\n"
            + json.dumps({"schema": "crawler.event.v1", "type": "pipeline_error"}) + "\n"
        ).encode("utf-8")
        res = ManagementService._parse_run_telemetry([
            {"stream": "STDOUT", "seq": 0, "data": stdout_raw[:40]},
            {"stream": "STDOUT", "seq": 1, "data": stdout_raw[40:]},
            {"stream": "EVENT", "seq": 0, "data": event_raw},
        ])
        self.assertEqual(res["requests_succeeded"], 2)
        self.assertEqual(res["requests_failed"], 1)
        self.assertEqual(res["requests_retried"], 1)
        self.assertEqual(res["items_succeeded"], 2)
        self.assertEqual(res["items_failed"], 1)
        self.assertEqual(res["parse_errors"], 1)
        self.assertEqual(res["pipeline_errors"], 1)
        self.assertEqual(res["bytes_crawled"], 3304)
        self.assertIs(res["report_ok"], True)


class InMemoryMetricsAlertsService(ManagementService):
    """In-memory SQL mock for metrics and alerts API boundary tests."""

    def __init__(self):
        tpl = TaskTemplate(
            template_id="crawl-tpl",
            project_version_id="real-crawl@" + "a" * 64,
            worker_ids=("linux-worker-01",),
            task={"entrypoint": {"mode": "argv", "argv": ["/usr/bin/python3", "main.py"], "workdir": "."}, "timeout_sec": 60},
        )
        super().__init__(lambda: None, (tpl,))
        self.rules_by_id = {}
        self.rules_by_key = {}
        self.state_by_key = {}
        self.events_by_id = {}
        self.events_by_key = {}
        self.acks_by_alert = {}
        self.acks_by_key = {}
        self.sample_run_id = str(uuid4())

    @contextmanager
    def transaction(self):
        yield self._Cursor(self)

    class _Cursor:
        def __init__(self, svc):
            self.svc = svc
            self._one = None
            self._all = []

        def execute(self, sql, params=()):
            s = " ".join(sql.split())
            self._one = None
            self._all = []
            now = datetime.now(timezone.utc)
            if "FROM crawler.workers w LEFT JOIN crawler.worker_presence p" in s and "ORDER BY w.worker_id LIMIT 200" in s:
                self._all = [{"worker_id": "linux-worker-01", "status": "ACTIVE", "online": True}]
            elif "FROM crawler.runs r LEFT JOIN crawler.run_attempts a" in s and "is_backlog" in s:
                self._all = [{
                    "run_id": self.svc.sample_run_id,
                    "project_version_id": "real-crawl@" + "a" * 64,
                    "state": "SUCCEEDED",
                    "created_at": now - timedelta(seconds=5),
                    "finished_at": now,
                    "is_backlog": False,
                    "attempt_id": str(uuid4()),
                    "worker_id": "linux-worker-01",
                    "started_at": now - timedelta(seconds=4),
                    "exit_code": 0,
                    "failure_kind": None,
                }]
            elif "FROM crawler.stream_records WHERE run_id = ANY(" in s:
                self._all = [{
                    "run_id": self.svc.sample_run_id,
                    "stream": "STDOUT",
                    "seq": 0,
                    "data": b'CRAWL-REPORT {"ok": true, "pages_fetched": 2, "pages_total": 2}\nCRAWLED 200 https://example.com bytes=1024 title=Ex\nCRAWLED 200 https://example.com/2 bytes=2048 title=Ex2\n',
                }]
            elif "FROM crawler.alert_rules WHERE actor_id=" in s:
                row = self.svc.rules_by_key.get(params)
                self._one = dict(row) if row else None
            elif "SELECT 1 FROM crawler.alert_rules WHERE rule_id=" in s:
                self._one = {"1": 1} if params[0] in self.svc.rules_by_id else None
            elif "SELECT 1 FROM crawler.workers WHERE worker_id=" in s:
                self._one = {"1": 1} if params[0] == "linux-worker-01" else None
            elif s.startswith("INSERT INTO crawler.alert_rules("):
                rid, name, cond, thresh, win, sev, wid, pid, enabled, actor, key_hash, req_hash = params
                row = {
                    "rule_id": rid, "name": name, "condition_kind": cond,
                    "threshold": thresh, "window_minutes": win, "severity": sev,
                    "worker_id": wid, "project_id": pid, "initial_enabled": enabled,
                    "created_by": actor, "created_at": now, "state_enabled": None,
                    "last_alert_id": None, "last_alert_status": None,
                    "last_observed_value": None, "last_evaluated_at": None,
                    "firing_count": 0, "eval_count": 0,
                }
                self.svc.rules_by_id[rid] = row
                self.svc.rules_by_key[(actor, key_hash)] = {"rule_id": rid, "request_sha256": req_hash}
            elif "FROM crawler.alert_rules r" in s and "WHERE r.rule_id =" in s:
                row = self.svc.rules_by_id.get(params[0])
                self._one = dict(row) if row else None
            elif "FROM crawler.alert_rules r" in s and "ORDER BY r.created_at DESC" in s:
                self._all = [dict(r) for r in list(self.svc.rules_by_id.values())[:params[0]]]
            elif "FROM crawler.alert_events e JOIN crawler.alert_rules r" in s and "ORDER BY e.evaluated_at DESC" in s:
                self._all = [dict(e) for e in list(self.svc.events_by_id.values())[:params[0]]]
            elif "FROM crawler.alert_rule_state_events WHERE actor_id=" in s:
                row = self.svc.state_by_key.get(params)
                self._one = dict(row) if row else None
            elif s.startswith("INSERT INTO crawler.alert_rule_state_events("):
                _, rid, enabled, actor, key_hash, req_hash = params
                self.svc.rules_by_id[rid]["state_enabled"] = enabled
                self.svc.state_by_key[(actor, key_hash)] = {"rule_id": rid, "request_sha256": req_hash}
            elif "FROM crawler.alert_events e JOIN crawler.alert_rules r" in s and "WHERE e.actor_id=" in s:
                row = self.svc.events_by_key.get(params)
                self._one = dict(row) if row else None
            elif "FROM crawler.runs r LEFT JOIN crawler.run_attempts a" in s and "WHERE r.state = 'LEASED'" in s:
                self._all = [{"run_id": self.svc.sample_run_id, "worker_id": "linux-worker-01"}] * 3
            elif s.startswith("INSERT INTO crawler.alert_events("):
                aid, rid, status, sev, obs, thresh, summary, srun, swrk, actor, key_hash, req_hash = params
                rule = self.svc.rules_by_id[rid]
                rule["last_alert_id"] = str(aid)
                rule["last_alert_status"] = status
                rule["last_observed_value"] = obs
                rule["last_evaluated_at"] = now
                rule["eval_count"] += 1
                if status == "FIRING":
                    rule["firing_count"] += 1
                ev_row = {
                    "alert_id": str(aid), "rule_id": rid, "rule_name": rule["name"],
                    "condition_kind": rule["condition_kind"], "status": status,
                    "severity": sev, "observed_value": obs, "threshold": thresh,
                    "summary": summary, "sample_run_id": srun, "sample_worker_id": swrk,
                    "evaluated_at": now, "ack_id": None, "ack_note": None,
                    "ack_actor_id": None, "acknowledged_at": None,
                }
                self.svc.events_by_id[str(aid)] = ev_row
                self.svc.events_by_key[(actor, key_hash)] = dict(ev_row, request_sha256=req_hash)
                self._one = {"evaluated_at": now}
            elif "FROM crawler.alert_acknowledgements WHERE actor_id=" in s:
                row = self.svc.acks_by_key.get(params)
                self._one = dict(row) if row else None
            elif "SELECT alert_id, rule_id FROM crawler.alert_events WHERE alert_id =" in s:
                ev = self.svc.events_by_id.get(str(params[0]))
                self._one = {"alert_id": ev["alert_id"], "rule_id": ev["rule_id"]} if ev else None
            elif "SELECT 1 FROM crawler.alert_acknowledgements WHERE alert_id =" in s:
                self._one = {"1": 1} if str(params[0]) in self.svc.acks_by_alert else None
            elif s.startswith("INSERT INTO crawler.alert_acknowledgements("):
                ack_id, aid, note, actor, key_hash, req_hash = params
                aid_s = str(aid)
                ev = self.svc.events_by_id[aid_s]
                ev["ack_id"] = str(ack_id)
                ev["ack_note"] = note
                ev["ack_actor_id"] = actor
                ev["acknowledged_at"] = now
                self.svc.acks_by_alert[aid_s] = str(ack_id)
                self.svc.acks_by_key[(actor, key_hash)] = {"ack_id": str(ack_id), "alert_id": aid_s, "request_sha256": req_hash}
            elif "FROM crawler.alert_events e JOIN crawler.alert_rules r" in s and "WHERE e.alert_id =" in s:
                self._one = dict(self.svc.events_by_id[str(params[0])])

        def fetchone(self):
            return self._one

        def fetchall(self):
            return self._all


class MetricsAndAlertsAPITests(unittest.TestCase):
    def setUp(self):
        self.operator = "operator-ma-token-01234567890123456789"
        self.viewer = "viewer-ma-token-012345678901234567890"
        self.service = InMemoryMetricsAlertsService()
        app = create_app(
            self.service,
            (
                Credential("alice", "operator", hashlib.sha256(self.operator.encode()).hexdigest()),
                Credential("bob", "viewer", hashlib.sha256(self.viewer.encode()).hexdigest()),
            ),
        )
        self.client = TestClient(app)
        self.op_headers = {"Authorization": "Bearer " + self.operator}
        self.vw_headers = {"Authorization": "Bearer " + self.viewer}

    def test_metrics_aggregation_and_filter_validation(self):
        self.assertEqual(self.client.get("/api/v1/metrics").status_code, 401)
        res = self.client.get("/api/v1/metrics?project_id=real-crawl&worker_id=linux-worker-01", headers=self.vw_headers)
        self.assertEqual(res.status_code, 200, res.text)
        body = res.json()
        self.assertEqual(body["summary"]["total_runs"], 1)
        self.assertEqual(body["telemetry"]["items_succeeded"], 2)
        self.assertEqual(body["telemetry"]["bytes_crawled"], 3072)
        bad = self.client.get("/api/v1/metrics?project_id=../bad", headers=self.vw_headers)
        self.assertEqual(bad.status_code, 400)

    def test_alerts_rule_evaluate_and_acknowledge_lifecycle(self):
        self.assertEqual(self.client.get("/api/v1/alerts").status_code, 401)
        payload = {
            "rule_id": "leased-backlog-1",
            "name": "LEASED Backlog Rule",
            "condition_kind": "LEASED_BACKLOG",
            "threshold": 2,
            "window_minutes": 30,
            "severity": "WARNING",
            "worker_id": "linux-worker-01",
        }
        vw_post = self.client.post("/api/v1/alerts/rules", headers={**self.vw_headers, "Idempotency-Key": "vw-1"}, json=payload)
        self.assertEqual(vw_post.status_code, 403)
        r1 = self.client.post("/api/v1/alerts/rules", headers={**self.op_headers, "Idempotency-Key": "rule-k1"}, json=payload)
        self.assertEqual(r1.status_code, 201, r1.text)
        self.assertFalse(r1.json()["replayed"])
        r_rep = self.client.post("/api/v1/alerts/rules", headers={**self.op_headers, "Idempotency-Key": "rule-k1"}, json=payload)
        self.assertEqual(r_rep.status_code, 201)
        self.assertTrue(r_rep.json()["replayed"])
        # Disable rule -> evaluate rejected with 409
        dis = self.client.post("/api/v1/alerts/rules/leased-backlog-1/state", headers={**self.op_headers, "Idempotency-Key": "st-1"}, json={"enabled": False})
        self.assertEqual(dis.status_code, 200)
        self.assertEqual(dis.json()["status"], "DISABLED")
        ev_dis = self.client.post("/api/v1/alerts/rules/leased-backlog-1/evaluate", headers={**self.op_headers, "Idempotency-Key": "ev-dis"}, json={})
        self.assertEqual(ev_dis.status_code, 409)
        self.assertEqual(ev_dis.json()["code"], "MANAGEMENT_ALERT_RULE_DISABLED")
        # Re-enable rule -> evaluate produces FIRING alert (observed 3 >= threshold 2)
        en = self.client.post("/api/v1/alerts/rules/leased-backlog-1/state", headers={**self.op_headers, "Idempotency-Key": "st-2"}, json={"enabled": True})
        self.assertEqual(en.status_code, 200)
        ev = self.client.post("/api/v1/alerts/rules/leased-backlog-1/evaluate", headers={**self.op_headers, "Idempotency-Key": "ev-1"}, json={})
        self.assertEqual(ev.status_code, 201, ev.text)
        self.assertEqual(ev.json()["status"], "FIRING")
        self.assertEqual(ev.json()["observed_value"], 3)
        alert_id = ev.json()["alert_id"]
        # Acknowledge alert + replay + conflict on second ack
        ack = self.client.post(f"/api/v1/alerts/events/{alert_id}/ack", headers={**self.op_headers, "Idempotency-Key": "ack-1"}, json={"note": "investigated"})
        self.assertEqual(ack.status_code, 200, ack.text)
        self.assertTrue(ack.json()["acknowledged"])
        self.assertEqual(ack.json()["ack_note"], "investigated")
        ack_rep = self.client.post(f"/api/v1/alerts/events/{alert_id}/ack", headers={**self.op_headers, "Idempotency-Key": "ack-1"}, json={"note": "investigated"})
        self.assertEqual(ack_rep.status_code, 200)
        self.assertTrue(ack_rep.json()["replayed"])
        ack_dup = self.client.post(f"/api/v1/alerts/events/{alert_id}/ack", headers={**self.op_headers, "Idempotency-Key": "ack-2"}, json={"note": "second ack"})
        self.assertEqual(ack_dup.status_code, 409)
        self.assertEqual(ack_dup.json()["code"], "MANAGEMENT_ALERT_ALREADY_ACKNOWLEDGED")

    def test_native_scrapy_feapder_logging_loguru_print_telemetry_parsing(self):
        parse = self.service._parse_run_telemetry
        # 1. Scrapy stats on STDERR
        scrapy_logs = (
            "2026-11-17 15:50:00 [scrapy.core.engine] DEBUG: Crawled (200) <GET https://example.com>\n"
            "2026-11-17 15:50:01 [scrapy.statscollectors] INFO: Dumping Scrapy stats:\n"
            "{'downloader/response_status_count/200': 15,\n"
            " 'downloader/response_status_count/403': 2,\n"
            " 'downloader/exception_count': 1,\n"
            " 'downloader/response_bytes': 45000,\n"
            " 'item_scraped_count': 12,\n"
            " 'item_dropped_count': 1,\n"
            " 'retry/count': 3,\n"
            " 'spider_exceptions/ValueError': 1}\n"
        ).encode("utf-8")
        sc = parse([{"stream": "STDERR", "data": scrapy_logs}])
        self.assertEqual(sc["requests_succeeded"], 15)
        self.assertEqual(sc["requests_failed"], 3)
        self.assertEqual(sc["items_succeeded"], 12)
        self.assertEqual(sc["items_failed"], 1)
        self.assertEqual(sc["requests_retried"], 3)
        self.assertEqual(sc["parse_errors"], 1)
        self.assertEqual(sc["bytes_crawled"], 45000)

        # 2. Feapder loguru/batch logs
        feapder_logs = (
            "2026-11-17 15:51:00 | INFO | feapder.db: 共插入 25 条数据\n"
            "2026-11-17 15:51:01 | INFO | feapder: 成功请求数: 28\n"
            "2026-11-17 15:51:02 | ERROR | feapder: 入库失败 2 条\n"
        ).encode("utf-8")
        fp = parse([{"stream": "STDERR", "data": feapder_logs}])
        self.assertEqual(fp["items_succeeded"], 25)
        self.assertEqual(fp["items_failed"], 2)
        self.assertEqual(fp["stored_succeeded"], 25)
        self.assertEqual(fp["requests_succeeded"], 28)
        self.assertEqual(fp["requests_failed"], 2)

        # 3. Plain Python logging / loguru / httpx / print logs
        plain_stdout = (
            'INFO:urllib3.connectionpool:HTTP/1.1" 200\n'
            '2026-11-17 15:52:00 | INFO | status_code=200 ok\n'
            '2026-11-17 15:52:01 | ERROR | status_code=503 upstream busy\n'
        ).encode("utf-8")
        pl = parse([{"stream": "STDOUT", "data": plain_stdout}])
        self.assertEqual(pl["requests_succeeded"], 2)
        self.assertEqual(pl["requests_failed"], 1)


if __name__ == "__main__":
    unittest.main()
