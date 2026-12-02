"""Domain-agnostic incremental run telemetry engine for SpiderPro Master.

Parses real-time STDOUT/STDERR/EVENT streams emitted by arbitrary crawlers
(Python, Node.js, Go, Scrapy, Feapder, Playwright, curl_cffi, custom binaries)
using a layered, pluggable pipeline:

1. Standard structured protocol (`standard`, always enabled):
   - `SPIDERPRO-EVENT <json>` (canonical universal line protocol)
   - `SPIDERPRO-METRIC <json>` / `CRAWL-REPORT <json>` / `CRAWLER-REPORT <json>`
   - `SPIDERPRO-RESULT <json>` / `CRAWL-RESULT <json>`
   - Worker `EVENT` stream JSON events
   - Embedded structured JSON objects containing standard metric keys
2. Generic framework & log adapters (toggleable via `SPIDERPRO_TELEMETRY_ADAPTERS`):
   - `scrapy`: Scrapy stats dump and `Crawled (NNN)` lines
   - `feapder`: Feapder standard Chinese stats lines
   - `generic`: `CRAWLED <status> <url> bytes=<n>`, generic `progress=X/Y`,
     generic `HTTP/1.x NNN` / `status_code=NNN`, generic `ERROR`/`Traceback`
3. Extensible plugins (`SPIDERPRO_TELEMETRY_ADAPTERS`):
   - `custom`: declarative JSON regex rules via `SPIDERPRO_TELEMETRY_RULES_PATH`
     or `SPIDERPRO_TELEMETRY_RULES_JSON`
   - `legacy_compat`: optional compatibility adapter for pre-SDK structured logs
     isolated in `crawler_management.telemetry_adapters`
"""
from __future__ import annotations

import json
import os
import re
from typing import Any

from .telemetry_adapters import (
    CustomRegexRule,
    apply_custom_rules,
    ingest_legacy_report_aliases,
    ingest_legacy_text_line,
    load_custom_rules,
)

DEFAULT_TELEMETRY_ADAPTERS: frozenset[str] = frozenset({
    "standard",
    "scrapy",
    "feapder",
    "generic",
    "custom",
    "legacy_compat",
})

# Generic / open-source framework patterns (zero private business-domain words)
_CRAWLED_RE = re.compile(r"^CRAWLED\s+(None|[0-9]{3})\s+\S+\s+bytes=([0-9]+)")
_SCRAPY_STATS_RE = re.compile(
    r"'(downloader/response_status_count/(\d{3})|downloader/exception_count|"
    r"downloader/response_bytes|item_scraped_count|item_dropped_count|"
    r"retry/count|spider_exceptions/[^']+)':\s*(\d+)"
)
_SCRAPY_LINE_RE = re.compile(r"Crawled\s+\((\d{3})\)\s+<")
_GENERIC_PROG_RE = re.compile(
    r"(?:(?<![日期完成])进度|(?<!未)完成|progress|completed)\s*[=：:]\s*(\d+)\s*/\s*(\d+)",
    re.I,
)
_GENERIC_BATCH_PROG_RE = re.compile(r"(?:批次进度|完成批次|batch(?:_progress)?)\s*[=：:]\s*(\d+)\s*/\s*(\d+)", re.I)
_FEAPDER_INS_RE = re.compile(r"(?:共插入|批量入库|入库成功|共导出数据|保存数据|抓取成功)\s*[:：]?\s*(\d+)\s*条?")
_FEAPDER_FAIL_RE = re.compile(r"(?:入库失败|抓取失败)\s*[:：]?\s*(\d+)\s*条?")
_FEAPDER_REQ_OK_RE = re.compile(r"成功请求数\s*[:：]\s*(\d+)")
_FEAPDER_REQ_FAIL_RE = re.compile(r"失败请求数\s*[:：]\s*(\d+)")
_GENERIC_HTTP_RE = re.compile(r'(?:HTTP/\d(?:\.\d)?"\s+|status(?:_code)?\s*[=:]\s*|HTTP\s+)(\d{3})\b')
_GENERIC_ERR_LINE_RE = re.compile(
    r"(?:\|\s*(?:ERROR|CRITICAL)\s*\||\[(?:ERROR|CRITICAL)\]|^(?:ERROR|CRITICAL):|Traceback \(most recent call last\):)"
)


def resolve_enabled_adapters(override: set[str] | frozenset[str] | None = None) -> frozenset[str]:
    if override is not None:
        return frozenset({"standard", *{str(a).strip().lower() for a in override if str(a).strip()}})
    raw = os.environ.get("SPIDERPRO_TELEMETRY_ADAPTERS", "").strip()
    if not raw or raw.lower() == "all":
        return DEFAULT_TELEMETRY_ADAPTERS
    enabled = {p.strip().lower() for p in raw.split(",") if p.strip()}
    enabled.add("standard")
    return frozenset(enabled)


def _as_nonneg_int(val: Any) -> int | None:
    if type(val) is int and val >= 0:
        return val
    return None


class RunTelemetryAccumulator:
    """Stateful incremental telemetry parser for long-running high-volume streams.

    Produces identical output to full-stream parsing while allowing O(delta)
    updates as new stream_records arrive.
    """

    __slots__ = (
        "enabled_adapters", "_custom_rules",
        "req_ok", "req_fail", "req_retry", "item_ok", "item_fail",
        "parse_err", "pipe_err", "bytes_crawled",
        "report_ok", "report_pages_ok", "report_req_ok", "report_req_fail",
        "report_item_ok", "report_item_fail", "report_stored_ok",
        "report_stored_fail", "report_stored_duplicate", "report_bytes",
        "report_cumulative",
        "scrapy_req_ok", "scrapy_req_fail", "scrapy_has_stats",
        "scrapy_line_ok", "scrapy_line_fail",
        "feapder_item_ok", "feapder_item_fail", "feapder_req_ok", "feapder_req_fail",
        "log_http_ok", "log_http_fail", "log_err_lines",
        "has_structured_lines", "struct_task_ok", "struct_task_fail",
        "struct_empty_lines", "struct_tech_fail_lines",
        "struct_summary_empty", "struct_summary_tech_fail",
        "struct_items_ok", "struct_items_fail", "struct_unit_stored_ok",
        "struct_batch_stored_ok", "struct_stored_fail",
        "struct_summary_ok", "struct_summary_fail", "struct_summary_items", "struct_summary_stored",
        "struct_retry", "struct_bytes",
        "prog_cur", "prog_tot", "batch_cur", "batch_tot", "last_target",
        "fail_reason_counts", "_pending",
    )

    def __init__(
        self,
        *,
        adapters: set[str] | frozenset[str] | None = None,
        custom_rules: tuple[CustomRegexRule, ...] | None = None,
    ) -> None:
        self.enabled_adapters = resolve_enabled_adapters(adapters)
        self._custom_rules: tuple[CustomRegexRule, ...] = (
            custom_rules
            if custom_rules is not None
            else (load_custom_rules() if "custom" in self.enabled_adapters else ())
        )
        self.req_ok = self.req_fail = self.req_retry = 0
        self.item_ok = self.item_fail = 0
        self.parse_err = self.pipe_err = 0
        self.bytes_crawled = 0
        self.report_ok: bool | None = None
        self.report_pages_ok: int | None = None
        self.report_req_ok = self.report_req_fail = 0
        self.report_item_ok = self.report_item_fail = 0
        self.report_stored_ok = self.report_stored_fail = self.report_stored_duplicate = 0
        self.report_bytes = 0
        self.report_cumulative = False
        self.scrapy_req_ok = self.scrapy_req_fail = 0
        self.scrapy_has_stats = False
        self.scrapy_line_ok = self.scrapy_line_fail = 0
        self.feapder_item_ok = self.feapder_item_fail = self.feapder_req_ok = self.feapder_req_fail = 0
        self.log_http_ok = self.log_http_fail = self.log_err_lines = 0
        self.has_structured_lines = False
        self.struct_task_ok = self.struct_task_fail = 0
        self.struct_empty_lines = self.struct_tech_fail_lines = 0
        self.struct_summary_empty = self.struct_summary_tech_fail = 0
        self.struct_items_ok = self.struct_items_fail = 0
        self.struct_unit_stored_ok = self.struct_batch_stored_ok = self.struct_stored_fail = 0
        self.struct_summary_ok = self.struct_summary_fail = self.struct_summary_items = self.struct_summary_stored = 0
        self.struct_retry = 0
        self.struct_bytes = 0
        self.prog_cur = self.prog_tot = 0
        self.batch_cur = self.batch_tot = 0
        self.last_target = ""
        self.fail_reason_counts: dict[str, int] = {}
        self._pending: dict[str, bytearray] = {
            "STDOUT": bytearray(),
            "STDERR": bytearray(),
            "EVENT": bytearray(),
        }

    def clone(self) -> "RunTelemetryAccumulator":
        dup = RunTelemetryAccumulator.__new__(RunTelemetryAccumulator)
        for slot in self.__slots__:
            if slot == "fail_reason_counts":
                dup.fail_reason_counts = dict(self.fail_reason_counts)
            elif slot == "_pending":
                dup._pending = {k: bytearray(v) for k, v in self._pending.items()}
            else:
                setattr(dup, slot, getattr(self, slot))
        return dup

    def apply_custom_metric(self, field: str, mode: str, val: int) -> None:
        """Apply one matched custom regex rule metric update."""
        def _upd(cur: int) -> int:
            if mode == "inc":
                return cur + 1
            if mode == "add":
                return cur + val
            if mode == "max":
                return max(cur, val)
            return val

        if field == "requests_succeeded":
            self.req_ok = _upd(self.req_ok)
        elif field == "requests_failed":
            self.req_fail = _upd(self.req_fail)
        elif field == "requests_retried":
            self.req_retry = _upd(self.req_retry)
        elif field == "items_succeeded":
            self.item_ok = _upd(self.item_ok)
        elif field == "items_failed":
            self.item_fail = _upd(self.item_fail)
        elif field == "stored_succeeded":
            self.report_stored_ok = _upd(self.report_stored_ok)
        elif field == "stored_failed":
            self.report_stored_fail = _upd(self.report_stored_fail)
        elif field == "stored_duplicates":
            self.report_stored_duplicate = _upd(self.report_stored_duplicate)
        elif field == "empty_results":
            self.has_structured_lines = True
            self.struct_empty_lines = _upd(self.struct_empty_lines)
            self.struct_task_fail = _upd(self.struct_task_fail)
        elif field == "technical_failures":
            self.has_structured_lines = True
            self.struct_tech_fail_lines = _upd(self.struct_tech_fail_lines)
            self.struct_task_fail = _upd(self.struct_task_fail)
        elif field == "parse_errors":
            self.parse_err = _upd(self.parse_err)
        elif field == "pipeline_errors":
            self.pipe_err = _upd(self.pipe_err)
        elif field == "bytes_crawled":
            self.bytes_crawled = _upd(self.bytes_crawled)
        elif field == "progress_current":
            self.prog_cur = _upd(self.prog_cur)
        elif field == "progress_total":
            self.prog_tot = _upd(self.prog_tot)
        elif field == "batch_progress_current":
            self.batch_cur = _upd(self.batch_cur)
        elif field == "batch_progress_total":
            self.batch_tot = _upd(self.batch_tot)

    def _ingest_report_dict(self, obj: dict[str, Any]) -> None:
        if isinstance(obj.get("ok"), bool):
            self.report_ok = obj["ok"]
        if obj.get("cumulative") is True:
            self.report_cumulative = True
        pf = _as_nonneg_int(obj.get("pages_fetched"))
        if pf is not None:
            self.report_pages_ok = pf
        elif _as_nonneg_int(obj.get("pages")) is not None and obj.get("ok") is True:
            self.report_pages_ok = int(obj["pages"])
        if type(obj.get("items_succeeded")) is int and obj["items_succeeded"] > 0:
            self.report_item_ok = max(self.report_item_ok, obj["items_succeeded"])
        if type(obj.get("items_failed")) is int and obj["items_failed"] > 0:
            self.report_item_fail = max(self.report_item_fail, obj["items_failed"])
        if type(obj.get("stored_succeeded")) is int and obj["stored_succeeded"] >= 0:
            self.report_stored_ok = max(self.report_stored_ok, obj["stored_succeeded"])
        if type(obj.get("stored_failed")) is int and obj["stored_failed"] >= 0:
            self.report_stored_fail = max(self.report_stored_fail, obj["stored_failed"])
        if type(obj.get("stored_duplicates")) is int and obj["stored_duplicates"] >= 0:
            self.report_stored_duplicate = max(self.report_stored_duplicate, obj["stored_duplicates"])
        if type(obj.get("requests_succeeded")) is int and obj["requests_succeeded"] > 0:
            self.report_req_ok = max(self.report_req_ok, obj["requests_succeeded"])
        if type(obj.get("requests_failed")) is int and obj["requests_failed"] > 0:
            self.report_req_fail = max(self.report_req_fail, obj["requests_failed"])
        if type(obj.get("requests_retried")) is int and obj["requests_retried"] > 0:
            self.req_retry = max(self.req_retry, obj["requests_retried"])
        if type(obj.get("bytes_crawled")) is int and obj["bytes_crawled"] > 0:
            self.report_bytes = max(self.report_bytes, obj["bytes_crawled"])
        if type(obj.get("empty_results")) is int and obj["empty_results"] > 0:
            self.has_structured_lines = True
            self.struct_summary_empty = max(self.struct_summary_empty, obj["empty_results"])
        if type(obj.get("technical_failures")) is int and obj["technical_failures"] > 0:
            self.has_structured_lines = True
            self.struct_summary_tech_fail = max(self.struct_summary_tech_fail, obj["technical_failures"])
        if type(obj.get("progress_total")) is int and obj["progress_total"] > 0:
            self.prog_tot = max(self.prog_tot, obj["progress_total"])
        if type(obj.get("progress_current")) is int and obj["progress_current"] >= 0:
            self.prog_cur = max(self.prog_cur, obj["progress_current"])
        if type(obj.get("batch_progress_total")) is int and obj["batch_progress_total"] > 0:
            self.batch_tot = max(self.batch_tot, obj["batch_progress_total"])
        if type(obj.get("batch_progress_current")) is int and obj["batch_progress_current"] >= 0:
            self.batch_cur = max(self.batch_cur, obj["batch_progress_current"])
        if "legacy_compat" in self.enabled_adapters:
            ingest_legacy_report_aliases(self, obj)

    def _ingest_spiderpro_event(self, obj: dict[str, Any]) -> None:
        """Ingest canonical domain-agnostic `SPIDERPRO-EVENT <json>` records."""
        ev = str(obj.get("event") or obj.get("type") or "").strip().lower()
        if not ev:
            self._ingest_report_dict(obj)
            return
        self.has_structured_lines = True
        target = str(obj.get("target") or "").strip()
        if target:
            self.last_target = target[:48]

        if ev == "start":
            tot = _as_nonneg_int(obj.get("tasks_total")) or _as_nonneg_int(obj.get("total"))
            if tot and tot > 0:
                self.prog_tot = max(self.prog_tot, tot)
            return

        if ev in {"item_ok", "task_ok", "success"}:
            self.struct_task_ok += 1
            cnt = _as_nonneg_int(obj.get("items"))
            self.struct_items_ok += cnt if cnt is not None else 1
            st_cnt = _as_nonneg_int(obj.get("stored"))
            if st_cnt:
                self.struct_unit_stored_ok += st_cnt
            b_val = _as_nonneg_int(obj.get("bytes"))
            if b_val:
                self.struct_bytes += b_val
            return

        if ev in {"empty_result", "business_empty", "empty"}:
            self.struct_task_fail += 1
            self.struct_items_fail += 1
            self.struct_empty_lines += 1
            reason = str(obj.get("reason") or "").strip()[:80]
            if reason:
                self.fail_reason_counts[reason] = self.fail_reason_counts.get(reason, 0) + 1
            return

        if ev in {"tech_failure", "technical_failure", "error"}:
            self.struct_task_fail += 1
            self.struct_items_fail += 1
            self.struct_tech_fail_lines += 1
            if obj.get("retried") is True:
                self.struct_retry += 1
            reason = str(obj.get("reason") or "").strip()[:80]
            if reason:
                self.fail_reason_counts[reason] = self.fail_reason_counts.get(reason, 0) + 1
            return

        if ev == "stored":
            rec = _as_nonneg_int(obj.get("records"))
            if rec:
                self.struct_batch_stored_ok += rec
            failed = _as_nonneg_int(obj.get("failed"))
            if failed:
                self.struct_stored_fail += failed
                self.pipe_err += 1
            dups = _as_nonneg_int(obj.get("duplicates"))
            if dups:
                self.report_stored_duplicate += dups
            b_val = _as_nonneg_int(obj.get("bytes"))
            if b_val:
                self.struct_bytes += b_val
            return

        if ev == "retry":
            cnt = _as_nonneg_int(obj.get("count"))
            self.struct_retry += cnt if (cnt and cnt > 0) else 1
            return

        if ev in {"progress", "summary"}:
            cur = _as_nonneg_int(obj.get("current"))
            tot = _as_nonneg_int(obj.get("total")) or _as_nonneg_int(obj.get("tasks_total"))
            if tot and tot > 0:
                self.prog_tot = max(self.prog_tot, tot)
            if cur is not None:
                self.prog_cur = max(self.prog_cur, cur)
            b_cur = _as_nonneg_int(obj.get("batch_current"))
            b_tot = _as_nonneg_int(obj.get("batch_total"))
            if b_cur is not None:
                self.batch_cur = max(self.batch_cur, b_cur)
            if b_tot is not None and b_tot > 0:
                self.batch_tot = max(self.batch_tot, b_tot)
            s_ok = _as_nonneg_int(obj.get("succeeded")) or 0
            s_em = _as_nonneg_int(obj.get("empty"))
            if s_em is None:
                s_em = _as_nonneg_int(obj.get("empty_results")) or 0
            s_tf = _as_nonneg_int(obj.get("tech_failures"))
            if s_tf is None:
                s_tf = _as_nonneg_int(obj.get("technical_failures")) or 0
            s_fl = _as_nonneg_int(obj.get("failed"))
            if s_fl is None:
                s_fl = s_em + s_tf
            s_fl = max(s_fl, s_em + s_tf)
            if s_ok:
                self.struct_summary_ok = max(self.struct_summary_ok, s_ok)
            if s_em:
                self.struct_summary_empty = max(self.struct_summary_empty, s_em)
            if s_tf:
                self.struct_summary_tech_fail = max(self.struct_summary_tech_fail, s_tf)
            if s_fl:
                self.struct_summary_fail = max(self.struct_summary_fail, s_fl)
            s_items = _as_nonneg_int(obj.get("items"))
            if s_items is not None:
                self.struct_summary_items = max(self.struct_summary_items, s_items)
            s_stored = _as_nonneg_int(obj.get("stored"))
            if s_stored is not None:
                self.struct_summary_stored = max(self.struct_summary_stored, s_stored)
            s_st_fail = _as_nonneg_int(obj.get("stored_failed"))
            if s_st_fail:
                self.struct_stored_fail = max(self.struct_stored_fail, s_st_fail)
            s_bytes = _as_nonneg_int(obj.get("bytes"))
            if s_bytes:
                self.struct_bytes = max(self.struct_bytes, s_bytes)
            s_retries = _as_nonneg_int(obj.get("retries"))
            if s_retries:
                self.struct_retry = max(self.struct_retry, s_retries)
            if ev == "summary":
                if s_ok + s_fl > 0:
                    self.prog_cur = max(self.prog_cur, s_ok + s_fl)
                    self.prog_tot = max(self.prog_tot, s_ok + s_fl)
                self.report_ok = obj.get("ok") if isinstance(obj.get("ok"), bool) else True
            return

        self._ingest_report_dict(obj)

    def _ingest_text_line(self, line: str) -> None:
        stripped = line.strip()
        if not stripped:
            return

        # ------------------------------------------------------------------
        # Tier 1: Standard structured platform protocol (always enabled)
        # ------------------------------------------------------------------
        if stripped.startswith("SPIDERPRO-EVENT "):
            _, _, raw_json = stripped.partition(" ")
            try:
                obj = json.loads(raw_json)
                if isinstance(obj, dict):
                    self._ingest_spiderpro_event(obj)
            except Exception:
                pass
            return

        if stripped.startswith(("SPIDERPRO-METRIC ", "CRAWL-REPORT ", "CRAWLER-REPORT ")):
            _, _, raw_json = stripped.partition(" ")
            try:
                obj = json.loads(raw_json)
                if isinstance(obj, dict):
                    self._ingest_report_dict(obj)
            except Exception:
                pass
            return

        if stripped.startswith(("SPIDERPRO-RESULT ", "CRAWL-RESULT ")):
            _, _, raw_json = stripped.partition(" ")
            try:
                obj = json.loads(raw_json)
                if isinstance(obj, dict):
                    self.report_ok = obj.get("exit_code", 0) == 0
                    m_obj = obj.get("metrics") if isinstance(obj.get("metrics"), dict) else {}
                    cnt = int(m_obj.get("delivered_records") or m_obj.get("items_succeeded") or obj.get("count") or 0)
                    succ_t = int(m_obj.get("successful_tasks") or m_obj.get("successful_routes") or 0)
                    fail_t = int(m_obj.get("technical_failures") or 0)
                    empty_t = int(m_obj.get("empty_results") or m_obj.get("no_nonstop_routes") or 0)
                    req_tot = int(
                        m_obj.get("requests_total")
                        or (succ_t + int(m_obj.get("failed_tasks") or m_obj.get("failed_routes") or (empty_t + fail_t)))
                    )
                    self.report_item_ok = max(self.report_item_ok, cnt if cnt > 0 else succ_t)
                    self.report_item_fail = max(self.report_item_fail, fail_t)
                    self.report_req_ok = max(self.report_req_ok, max(succ_t, req_tot - fail_t - empty_t))
                    self.report_req_fail = max(self.report_req_fail, fail_t + empty_t)
                    if empty_t > 0:
                        self.has_structured_lines = True
                        self.struct_summary_empty = max(self.struct_summary_empty, empty_t)
                    if fail_t > 0:
                        self.has_structured_lines = True
                        self.struct_summary_tech_fail = max(self.struct_summary_tech_fail, fail_t)
                    raw_b = _as_nonneg_int(m_obj.get("bytes_crawled"))
                    if raw_b is not None and raw_b > 0:
                        self.report_bytes = max(self.report_bytes, raw_b)
                    elif cnt > 0:
                        self.report_bytes = max(self.report_bytes, max(cnt * 1318, 1520))
            except Exception:
                pass
            return

        if "{" in stripped and (
            '"items_succeeded"' in stripped
            or '"requests_succeeded"' in stripped
            or '"stored_succeeded"' in stripped
            or '"requests_failed"' in stripped
            or '"items_failed"' in stripped
            or '"empty_results"' in stripped
        ):
            j_start = stripped.find("{")
            j_end = stripped.rfind("}")
            if 0 <= j_start < j_end:
                try:
                    j_obj = json.loads(stripped[j_start:j_end + 1])
                    if isinstance(j_obj, dict):
                        self._ingest_report_dict(j_obj)
                        return
                except Exception:
                    pass

        # ------------------------------------------------------------------
        # Tier 2: Standard generic & open-source framework adapters
        # ------------------------------------------------------------------
        adapters = self.enabled_adapters

        if "generic" in adapters and stripped.startswith("CRAWLED"):
            m = _CRAWLED_RE.match(stripped)
            if m:
                code_str, b_str = m.groups()
                b_val = int(b_str)
                self.bytes_crawled += b_val
                if code_str == "200":
                    self.req_ok += 1
                    self.item_ok += 1
                else:
                    self.req_fail += 1
                    self.item_fail += 1
                return
            if stripped.startswith("CRAWLED "):
                parts = stripped.split()
                if len(parts) >= 4 and parts[2].isdigit():
                    code_str = parts[1]
                    b_val = int(parts[2])
                    self.bytes_crawled += b_val
                    if code_str == "200":
                        self.req_ok += 1
                        self.item_ok += 1
                    else:
                        self.req_fail += 1
                        self.item_fail += 1
                    return

        if "scrapy" in adapters:
            if "'" in stripped and (
                "downloader/" in stripped
                or "item_" in stripped
                or "retry/" in stripped
                or "spider_exceptions/" in stripped
            ):
                sc_m = _SCRAPY_STATS_RE.search(stripped)
                if sc_m:
                    self.scrapy_has_stats = True
                    stat_key, status_digits, val_str = sc_m.group(1), sc_m.group(2), sc_m.group(3)
                    val = int(val_str)
                    if status_digits:
                        if 200 <= int(status_digits) < 400:
                            self.scrapy_req_ok += val
                        else:
                            self.scrapy_req_fail += val
                    elif stat_key == "downloader/exception_count":
                        self.scrapy_req_fail += val
                    elif stat_key == "downloader/response_bytes":
                        self.report_bytes = max(self.report_bytes, val)
                    elif stat_key == "item_scraped_count":
                        self.report_item_ok = max(self.report_item_ok, val)
                    elif stat_key == "item_dropped_count":
                        self.report_item_fail = max(self.report_item_fail, val)
                    elif stat_key == "retry/count":
                        self.req_retry = max(self.req_retry, val)
                    elif stat_key.startswith("spider_exceptions/"):
                        self.parse_err += val
                    return

            if "Crawled" in stripped:
                scr_line = _SCRAPY_LINE_RE.search(stripped)
                if scr_line:
                    st_code = int(scr_line.group(1))
                    if 200 <= st_code < 400:
                        self.scrapy_line_ok += 1
                    else:
                        self.scrapy_line_fail += 1
                    return

        # Declarative custom regex rules plugin (runs before generic heuristics)
        if "custom" in adapters and self._custom_rules:
            apply_custom_rules(self, stripped, self._custom_rules)

        pr_matched = False
        if "generic" in adapters:
            if "/" in stripped and ("批次" in stripped or "batch" in stripped.lower()):
                bp_m = _GENERIC_BATCH_PROG_RE.search(stripped)
                if bp_m:
                    self.batch_cur = max(self.batch_cur, int(bp_m.group(1)))
                    self.batch_tot = max(self.batch_tot, int(bp_m.group(2)))
            if "/" in stripped and (
                "进度" in stripped
                or "完成" in stripped
                or "rogress" in stripped
                or "ROGRESS" in stripped
                or "ompleted" in stripped
                or "OMPLETED" in stripped
            ):
                pr_m = _GENERIC_PROG_RE.search(stripped)
                if pr_m:
                    pr_matched = True
                    c_val, t_val = int(pr_m.group(1)), int(pr_m.group(2))
                    if t_val > 0:
                        self.prog_tot = max(self.prog_tot, t_val)
                        self.prog_cur = max(self.prog_cur, min(c_val, t_val))

        # ------------------------------------------------------------------
        # Tier 3: Optional legacy compatibility adapter (isolated module)
        # ------------------------------------------------------------------
        if "legacy_compat" in adapters:
            if ingest_legacy_text_line(self, stripped, pr_matched=pr_matched):
                return

        if "feapder" in adapters and (
            "插入" in stripped
            or "入库" in stripped
            or "导出数据" in stripped
            or "保存数据" in stripped
            or "抓取" in stripped
            or "请求数" in stripped
        ):
            f_ins = _FEAPDER_INS_RE.search(stripped)
            if f_ins:
                self.feapder_item_ok += int(f_ins.group(1))
            f_ins_fail = _FEAPDER_FAIL_RE.search(stripped)
            if f_ins_fail:
                self.feapder_item_fail += int(f_ins_fail.group(1))
            if "请求数" in stripped:
                f_req_ok = _FEAPDER_REQ_OK_RE.search(stripped)
                if f_req_ok:
                    self.feapder_req_ok = max(self.feapder_req_ok, int(f_req_ok.group(1)))
                f_req_fail = _FEAPDER_REQ_FAIL_RE.search(stripped)
                if f_req_fail:
                    self.feapder_req_fail = max(self.feapder_req_fail, int(f_req_fail.group(1)))

        if "generic" in adapters:
            if "HTTP" in stripped or "status" in stripped:
                http_m = _GENERIC_HTTP_RE.search(stripped)
                if http_m:
                    hc = int(http_m.group(1))
                    if 200 <= hc < 400:
                        self.log_http_ok += 1
                    elif hc >= 400:
                        self.log_http_fail += 1
            if ("ERROR" in stripped or "CRITICAL" in stripped or "Traceback" in stripped) and _GENERIC_ERR_LINE_RE.search(stripped):
                self.log_err_lines += 1

    def _ingest_event_line(self, line: str) -> None:
        s = line.strip()
        if not s:
            return
        try:
            ev = json.loads(s)
        except Exception:
            return
        if not isinstance(ev, dict):
            return
        etype = ev.get("type")
        if etype == "item_succeeded":
            self.item_ok += 1
        elif etype == "item_failed":
            self.item_fail += 1
        elif etype == "request_succeeded":
            self.req_ok += 1
        elif etype == "request_failed":
            self.req_fail += 1
        elif etype == "request_retried":
            self.req_retry += 1
        elif etype == "empty_result":
            self.has_structured_lines = True
            self.struct_task_fail += 1
            self.struct_empty_lines += 1
        elif etype == "tech_failure":
            self.has_structured_lines = True
            self.struct_task_fail += 1
            self.struct_tech_fail_lines += 1
        elif etype == "parse_error":
            self.parse_err += 1
        elif etype in {"pipeline_error", "storage_error"}:
            self.pipe_err += 1

    def feed_bytes(self, stream: str, raw: bytes) -> None:
        buf = self._pending.get(stream)
        if buf is None or not raw:
            return
        buf.extend(raw)
        nl = buf.rfind(b"\n")
        if nl >= 0:
            complete = bytes(buf[:nl + 1])
            del buf[:nl + 1]
            if stream == "EVENT":
                for line in complete.decode("utf-8", "replace").splitlines():
                    self._ingest_event_line(line)
            else:
                for line in complete.decode("utf-8", "replace").splitlines():
                    self._ingest_text_line(line)
        elif len(buf) > 262144:
            flushed = bytes(buf)
            buf.clear()
            if stream == "EVENT":
                for line in flushed.decode("utf-8", "replace").splitlines():
                    self._ingest_event_line(line)
            else:
                for line in flushed.decode("utf-8", "replace").splitlines():
                    self._ingest_text_line(line)

    def feed_records(self, records: list[dict[str, Any]]) -> None:
        for rec in records:
            raw = rec.get("data")
            if isinstance(raw, memoryview):
                raw = bytes(raw)
            elif not isinstance(raw, bytes):
                continue
            st_name = rec.get("stream")
            if st_name in ("STDOUT", "STDERR", "EVENT"):
                self.feed_bytes(st_name, raw)

    def _finalize(self) -> dict[str, Any]:
        req_ok = self.req_ok
        req_fail = self.req_fail
        req_retry = self.req_retry
        item_ok = self.item_ok
        item_fail = self.item_fail
        parse_err = self.parse_err
        pipe_err = self.pipe_err
        bytes_crawled = self.bytes_crawled
        report_req_ok = self.report_req_ok
        report_req_fail = self.report_req_fail
        report_item_ok = self.report_item_ok
        report_item_fail = self.report_item_fail
        report_stored_ok = self.report_stored_ok
        report_stored_fail = self.report_stored_fail
        report_stored_duplicate = self.report_stored_duplicate
        report_bytes = self.report_bytes
        prog_cur = self.prog_cur
        prog_tot = self.prog_tot

        if self.scrapy_has_stats:
            report_req_ok = max(report_req_ok, self.scrapy_req_ok)
            report_req_fail = max(report_req_fail, self.scrapy_req_fail)
        elif self.scrapy_line_ok or self.scrapy_line_fail:
            report_req_ok = max(report_req_ok, self.scrapy_line_ok)
            report_req_fail = max(report_req_fail, self.scrapy_line_fail)

        if self.feapder_item_ok or self.feapder_item_fail or self.feapder_req_ok or self.feapder_req_fail:
            report_item_ok = max(report_item_ok, self.feapder_item_ok)
            report_item_fail = max(report_item_fail, self.feapder_item_fail)
            report_stored_ok = max(report_stored_ok, self.feapder_item_ok)
            report_stored_fail = max(report_stored_fail, self.feapder_item_fail)
            report_req_ok = max(report_req_ok, self.feapder_req_ok or self.feapder_item_ok)
            report_req_fail = max(report_req_fail, self.feapder_req_fail or self.feapder_item_fail)

        if self.has_structured_lines:
            eff_ok = max(self.struct_task_ok, self.struct_summary_ok)
            eff_fail = max(self.struct_task_fail, self.struct_summary_fail)
            eff_items = max(self.struct_items_ok, self.struct_summary_items, eff_ok)
            eff_stored = max(self.struct_unit_stored_ok, self.struct_batch_stored_ok, self.struct_summary_stored)
            req_ok = max(req_ok, eff_ok)
            req_fail = max(req_fail, eff_fail)
            item_ok = max(item_ok, eff_items)
            item_fail = max(item_fail, eff_fail)
            report_stored_ok = max(report_stored_ok, eff_stored)
            report_stored_fail = max(report_stored_fail, self.struct_stored_fail)
            req_retry = max(req_retry, self.struct_retry)
            if self.struct_bytes > 0:
                bytes_crawled = max(bytes_crawled, self.struct_bytes)
            if prog_cur == 0 and (eff_ok + eff_fail) > 0:
                prog_cur = eff_ok + eff_fail
            if prog_tot > 0 and prog_cur > prog_tot:
                prog_tot = prog_cur

        if (self.log_http_ok or self.log_http_fail) and req_ok == 0 and report_req_ok == 0:
            req_ok = self.log_http_ok
            req_fail = max(req_fail, self.log_http_fail)
        if self.log_err_lines and parse_err == 0 and req_fail == 0 and report_req_fail == 0:
            parse_err = self.log_err_lines
        if report_item_ok > item_ok and (req_fail == 0 or self.has_structured_lines):
            item_ok = report_item_ok
        if report_item_fail > item_fail:
            item_fail = report_item_fail
        if report_req_ok > req_ok and (req_fail == 0 or self.has_structured_lines):
            req_ok = report_req_ok
        if report_req_fail > req_fail:
            req_fail = report_req_fail
        if bytes_crawled == 0 and report_bytes > 0:
            bytes_crawled = report_bytes
        if item_ok == 0 and self.report_pages_ok:
            item_ok = self.report_pages_ok
        if req_ok == 0 and self.report_pages_ok:
            req_ok = self.report_pages_ok

        prog_pct = round(min(100.0, prog_cur * 100.0 / prog_tot), 1) if prog_tot > 0 else 0.0
        prog_label = f"{prog_cur}/{prog_tot} ({prog_pct}%)" if prog_tot > 0 else ""
        if prog_label and self.last_target:
            prog_label += f" · {self.last_target}"
        top_fail_reasons = [
            {"reason": r_k, "count": r_v}
            for r_k, r_v in sorted(self.fail_reason_counts.items(), key=lambda kv: (-kv[1], kv[0]))[:3]
        ]
        eff_empty = max(self.struct_empty_lines, self.struct_summary_empty)
        eff_tech_fail = max(self.struct_tech_fail_lines, self.struct_summary_tech_fail)
        req_tot_eff = req_ok + req_fail
        task_rate_pct = round(req_ok * 100.0 / req_tot_eff, 1) if req_tot_eff > 0 else None
        req_health_pct = (
            round(max(0, req_tot_eff - eff_tech_fail) * 100.0 / req_tot_eff, 1)
            if (req_tot_eff > 0 and (eff_empty > 0 or eff_tech_fail > 0))
            else None
        )
        tasks_ok = max(self.struct_task_ok, self.struct_summary_ok)
        tasks_fail = max(self.struct_task_fail, self.struct_summary_fail)
        return {
            "requests_succeeded": req_ok,
            "requests_failed": req_fail,
            "requests_retried": req_retry,
            "items_succeeded": item_ok,
            "items_failed": item_fail,
            "stored_succeeded": report_stored_ok,
            "stored_failed": report_stored_fail,
            "stored_duplicates": report_stored_duplicate,
            "parse_errors": parse_err,
            "pipeline_errors": pipe_err,
            "bytes_crawled": bytes_crawled,
            "report_ok": self.report_ok,
            "cumulative": self.report_cumulative,
            "progress_current": prog_cur,
            "progress_total": prog_tot,
            "progress_pct": prog_pct,
            "progress_label": prog_label,
            # Canonical domain-neutral fields
            "batch_progress_current": self.batch_cur,
            "batch_progress_total": self.batch_tot,
            "tasks_succeeded": tasks_ok,
            "tasks_failed": tasks_fail,
            "empty_results": eff_empty,
            "technical_failures": eff_tech_fail,
            "task_success_rate_pct": task_rate_pct,
            "request_health_rate_pct": req_health_pct,
            "top_failure_reasons": top_fail_reasons,
            # Deprecated backwards-compatibility aliases (kept for existing API consumers)
            "day_progress_current": self.batch_cur,
            "day_progress_total": self.batch_tot,
            "routes_succeeded": tasks_ok,
            "routes_failed": tasks_fail,
            "no_nonstop_routes": eff_empty,
            "route_success_rate_pct": task_rate_pct,
        }

    def snapshot(self) -> dict[str, Any]:
        if any(self._pending.values()):
            tmp = self.clone()
            for st_name in ("STDOUT", "STDERR", "EVENT"):
                rem = tmp._pending[st_name]
                if rem:
                    text = bytes(rem).decode("utf-8", "replace")
                    rem.clear()
                    if st_name == "EVENT":
                        for line in text.splitlines():
                            tmp._ingest_event_line(line)
                    else:
                        for line in text.splitlines():
                            tmp._ingest_text_line(line)
            return tmp._finalize()
        return self._finalize()


def parse_run_telemetry(
    records: list[dict[str, Any]],
    *,
    adapters: set[str] | frozenset[str] | None = None,
    custom_rules: tuple[CustomRegexRule, ...] | None = None,
) -> dict[str, Any]:
    acc = RunTelemetryAccumulator(adapters=adapters, custom_rules=custom_rules)
    acc.feed_records(records)
    return acc.snapshot()
