"""Pluggable telemetry adapters for SpiderPro Master.

This module intentionally isolates two non-core parser layers away from the
domain-agnostic telemetry engine (`crawler_management.telemetry`):

1. Declarative user-defined regex rules loaded from environment configuration
   (`SPIDERPRO_TELEMETRY_RULES_PATH` or `SPIDERPRO_TELEMETRY_RULES_JSON`),
   allowing any team/project to extract progress, item counts, empty results,
   or errors from custom log formats without editing platform code.
2. An optional `legacy_compat` adapter for pre-SDK structured Chinese pipe logs
   (kept solely for backwards compatibility with older deployed crawlers and
   toggleable via `SPIDERPRO_TELEMETRY_ADAPTERS`).
"""
from __future__ import annotations

from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import threading
from typing import Any

# ---------------------------------------------------------------------------
# 1. Declarative custom regex rule plugin (configured via env/JSON file)
# ---------------------------------------------------------------------------

MAX_CUSTOM_RULES = 64
MAX_CUSTOM_PATTERN_LEN = 256
VALID_CUSTOM_FIELDS = frozenset({
    "requests_succeeded",
    "requests_failed",
    "requests_retried",
    "items_succeeded",
    "items_failed",
    "stored_succeeded",
    "stored_failed",
    "stored_duplicates",
    "empty_results",
    "technical_failures",
    "parse_errors",
    "pipeline_errors",
    "bytes_crawled",
    "progress_current",
    "progress_total",
    "batch_progress_current",
    "batch_progress_total",
})
VALID_CUSTOM_MODES = frozenset({"inc", "add", "max", "set"})


@dataclass(frozen=True)
class CustomRegexRule:
    pattern: re.Pattern[str]
    field: str
    mode: str = "add"
    group: int = 1
    contains: str = ""
    total_group: int = 0  # optional second capture group for X/Y progress rules


_CUSTOM_RULES_LOCK = threading.Lock()
_CUSTOM_RULES_CACHE: dict[str, Any] = {
    "key": None,
    "rules": (),
}


def compile_custom_rules(raw_items: Any) -> tuple[CustomRegexRule, ...]:
    if not isinstance(raw_items, list):
        return ()
    compiled: list[CustomRegexRule] = []
    for item in raw_items[:MAX_CUSTOM_RULES]:
        if not isinstance(item, dict):
            continue
        pat = item.get("pattern")
        field = str(item.get("field") or "").strip()
        mode = str(item.get("mode") or "add").strip().lower()
        if (
            not isinstance(pat, str)
            or not 1 <= len(pat) <= MAX_CUSTOM_PATTERN_LEN
            or field not in VALID_CUSTOM_FIELDS
            or mode not in VALID_CUSTOM_MODES
        ):
            continue
        flags = re.IGNORECASE if item.get("ignore_case") else 0
        try:
            rx = re.compile(pat, flags)
        except re.error:
            continue
        group = item.get("group", 1)
        if type(group) is not int or group < 0 or group > 8:
            group = 1
        total_group = item.get("total_group", 0)
        if type(total_group) is not int or total_group < 0 or total_group > 8:
            total_group = 0
        contains = str(item.get("contains") or "")[:64]
        compiled.append(CustomRegexRule(
            pattern=rx,
            field=field,
            mode=mode,
            group=group,
            contains=contains,
            total_group=total_group,
        ))
    return tuple(compiled)


def load_custom_rules() -> tuple[CustomRegexRule, ...]:
    """Load and cache declarative custom telemetry rules from env/JSON file."""
    rules_path = os.environ.get("SPIDERPRO_TELEMETRY_RULES_PATH", "").strip()
    rules_json = os.environ.get("SPIDERPRO_TELEMETRY_RULES_JSON", "").strip()
    if not rules_path and not rules_json:
        return ()
    mtime_ns = 0
    if rules_path:
        try:
            mtime_ns = Path(rules_path).stat().st_mtime_ns
        except OSError:
            mtime_ns = -1
    cache_key = (rules_path, mtime_ns, rules_json)
    with _CUSTOM_RULES_LOCK:
        if _CUSTOM_RULES_CACHE["key"] == cache_key:
            return _CUSTOM_RULES_CACHE["rules"]
    raw_items: list[Any] = []
    if rules_path and mtime_ns >= 0:
        try:
            data = json.loads(Path(rules_path).read_text(encoding="utf-8"))
            if isinstance(data, dict) and isinstance(data.get("rules"), list):
                raw_items.extend(data["rules"])
            elif isinstance(data, list):
                raw_items.extend(data)
        except Exception:
            pass
    if rules_json:
        try:
            data = json.loads(rules_json)
            if isinstance(data, dict) and isinstance(data.get("rules"), list):
                raw_items.extend(data["rules"])
            elif isinstance(data, list):
                raw_items.extend(data)
        except Exception:
            pass
    compiled = compile_custom_rules(raw_items)
    with _CUSTOM_RULES_LOCK:
        _CUSTOM_RULES_CACHE["key"] = cache_key
        _CUSTOM_RULES_CACHE["rules"] = compiled
    return compiled


def apply_custom_rules(acc: Any, line: str, rules: tuple[CustomRegexRule, ...]) -> bool:
    """Apply user-configured declarative regex rules to one log line."""
    if not rules:
        return False
    matched_any = False
    for rule in rules:
        if rule.contains and rule.contains not in line:
            continue
        m = rule.pattern.search(line)
        if not m:
            continue
        matched_any = True
        if rule.mode == "inc":
            val = 1
        else:
            try:
                raw_val = m.group(rule.group) if rule.group > 0 else m.group(0)
                val = int(raw_val)
            except (IndexError, ValueError, TypeError):
                continue
            if val < 0:
                continue
        acc.apply_custom_metric(rule.field, rule.mode, val)
        if rule.field == "progress_current" and rule.total_group > 0:
            try:
                tot = int(m.group(rule.total_group))
                if tot > 0:
                    acc.apply_custom_metric("progress_total", "max", tot)
            except (IndexError, ValueError, TypeError):
                pass
    return matched_any


# ---------------------------------------------------------------------------
# 2. Optional legacy structured Chinese pipe-log compatibility adapter
# ---------------------------------------------------------------------------

_DEFAULT_EMPTY_KEYWORDS = (
    "无数据",
    "空结果",
    "无匹配",
    "无结果",
    "已下架",
    "无库存",
    "no_data",
    "empty_result",
    "not_found",
    # Backwards-compatible legacy keywords for pre-SDK crawlers:
    "直达",
    "no_nonstop",
    "nonstop",
)

_LEG_DAY_PROG_RE = re.compile(r"(?:日期进度|完成日期)\s*[=：:]\s*(\d+)\s*/\s*(\d+)")
_LEG_TOT_HINT_RE = re.compile(r"(?:当日选中|当日航线|待采集总数|任务总数)\s*[=：:]\s*(\d+)")
_LEG_TOT_UNIT_RE = re.compile(r"(?:航线数|目标数)\s*[=：:]\s*(\d+)")
_LEG_PROG_RE = re.compile(r"(?:\|\s*采集进度\s*\||^采集进度\b)")
_LEG_OK_RE = re.compile(r"(?:\|\s*采集成功\s*\||^采集成功\b)")
_LEG_FAIL_RE = re.compile(r"(?:\|\s*采集失败\s*\||^采集失败\b)")
_LEG_BATCH_OK_RE = re.compile(r"\|\s*HTTP入库批次成功\s*\|")
_LEG_BATCH_FAIL_RE = re.compile(r"\|\s*HTTP入库批次失败\s*\|")
_LEG_RETRY_RE = re.compile(r"(?:触发HTTP\s*\d+\s*退避重试|退避重试|换会话重试|网络异常[，,]?\s*准备重试|准备重试\s*\|)")
_LEG_SUMMARY_RE = re.compile(r"(?:\|\s*(?:采集任务完成|单日采集完成|滚动采集完成)\s*\|)")
_LEG_PERF_RE = re.compile(r"(?:阶段耗时与异常汇总|全轮性能汇总)")
_LEG_VAL_OK_RE = re.compile(r"成功\s*[=：:]\s*(\d+)")
_LEG_VAL_EMPTY_RE = re.compile(r"(?:业务空结果|空结果|无直达)\s*[=：:]\s*(\d+)")
_LEG_VAL_TF_RE = re.compile(r"技术失败\s*[=：:]\s*(\d+)")
_LEG_VAL_IT_RE = re.compile(r"(?:收到航班|采集条数|数据条数)\s*[=：:]\s*(\d+)")
_LEG_VAL_ST_RE = re.compile(r"(?:已入库|入库记录)\s*[=：:]\s*(\d+)")
_LEG_VAL_CNT_RE = re.compile(r"(?:航班数|条数|记录数|数据数|items)\s*[=：:]\s*(\d+)", re.I)
_LEG_VAL_UNIT_ST_RE = re.compile(r"(?:HTTP接口入库数|入库记录|入库数|入库条数)\s*[=：:]\s*(\d+)")
_LEG_VAL_TARGET_RE = re.compile(r"(?:航线|目标|URL|任务)\s*[=：:]\s*([^\s|]+)", re.I)
_LEG_VAL_REASON_RE = re.compile(r"原因\s*[=：:]\s*([^|\r\n]+)")
_LEG_VAL_BATCH_REC_RE = re.compile(r"(?:航班记录数|记录数|入库数)\s*[=：:]\s*(\d+)")
_LEG_VAL_BATCH_BYTES_RE = re.compile(r"请求体\s*[=：:]\s*(\d+)\s*bytes?", re.I)
_LEG_VAL_SUM_OK_RE = re.compile(r"(?:成功航线|成功任务)\s*[=：:]\s*(\d+)")
_LEG_VAL_SUM_FL_RE = re.compile(r"(?:失败航线|失败任务)\s*[=：:]\s*(\d+)")
_LEG_VAL_SUM_HF_RE = re.compile(r"HTTP失败\s*[=：:]\s*(\d+)")
_LEG_VAL_SUM_ST_RE = re.compile(r"(?:HTTP航班提交|入库提交|入库记录|已入库)\s*[=：:]\s*(\d+)")
_LEG_VAL_429_RE = re.compile(r"HTTP429\s*[=：:]\s*(\d+)")
_LEG_VAL_TR_RE = re.compile(r"传输重试\s*[=：:]\s*(\d+)")


def get_empty_result_keywords() -> tuple[str, ...]:
    raw = os.environ.get("SPIDERPRO_EMPTY_RESULT_KEYWORDS", "").strip()
    if not raw:
        return _DEFAULT_EMPTY_KEYWORDS
    parts = tuple(p.strip().lower() for p in raw.split(",") if p.strip())
    return parts or _DEFAULT_EMPTY_KEYWORDS


def ingest_legacy_report_aliases(acc: Any, obj: dict[str, Any]) -> None:
    """Ingest legacy report dictionary keys into the universal accumulator."""
    for legacy_items_key in ("flight_records",):
        v = obj.get(legacy_items_key)
        if type(v) is int and v > 0:
            acc.report_item_ok = max(acc.report_item_ok, v)
    v_empty = obj.get("no_nonstop_routes")
    if type(v_empty) is int and v_empty > 0:
        acc.struct_summary_empty = max(acc.struct_summary_empty, v_empty)
        acc.has_structured_lines = True


def ingest_legacy_text_line(acc: Any, stripped: str, *, pr_matched: bool) -> bool:
    """Parse pre-SDK legacy log lines. Returns True if line was fully consumed."""
    # Legacy multi-item JSON prefix
    if stripped.startswith("PROD-MONITOR-ITEMS "):
        _, _, raw_json = stripped.partition(" ")
        try:
            arr = json.loads(raw_json)
            if isinstance(arr, list) and arr:
                acc.report_ok = True
                acc.report_item_ok = max(acc.report_item_ok, len(arr))
                acc.report_req_ok = max(acc.report_req_ok, len(arr))
                acc.report_bytes = max(
                    acc.report_bytes,
                    sum(int(x.get("bytes") or 128) for x in arr if isinstance(x, dict)),
                )
        except Exception:
            pass
        return True

    if "日期进度" in stripped or "完成日期" in stripped:
        dp_m = _LEG_DAY_PROG_RE.search(stripped)
        if dp_m:
            acc.batch_cur = max(acc.batch_cur, int(dp_m.group(1)))
            acc.batch_tot = max(acc.batch_tot, int(dp_m.group(2)))

    if not pr_matched and (
        "当日选中" in stripped
        or "当日航线" in stripped
        or "待采集总数" in stripped
        or "任务总数" in stripped
        or "采集任务启动" in stripped
    ):
        tot_hint = _LEG_TOT_HINT_RE.search(stripped)
        if not tot_hint and "采集任务启动" in stripped:
            tot_hint = _LEG_TOT_UNIT_RE.search(stripped)
        if tot_hint:
            t_hint = int(tot_hint.group(1))
            if t_hint > 0:
                acc.prog_tot = max(acc.prog_tot, t_hint)

    if "采集进度" in stripped and _LEG_PROG_RE.search(stripped):
        acc.has_structured_lines = True
        m_ok = _LEG_VAL_OK_RE.search(stripped)
        m_em = _LEG_VAL_EMPTY_RE.search(stripped)
        m_tf = _LEG_VAL_TF_RE.search(stripped)
        m_it = _LEG_VAL_IT_RE.search(stripped)
        m_st = _LEG_VAL_ST_RE.search(stripped)
        if m_ok:
            acc.struct_summary_ok = max(acc.struct_summary_ok, int(m_ok.group(1)))
        p_em = int(m_em.group(1)) if m_em else 0
        p_tf = int(m_tf.group(1)) if m_tf else 0
        if p_em:
            acc.struct_summary_empty = max(acc.struct_summary_empty, p_em)
        if p_tf:
            acc.struct_summary_tech_fail = max(acc.struct_summary_tech_fail, p_tf)
        if p_em + p_tf > 0:
            acc.struct_summary_fail = max(acc.struct_summary_fail, p_em + p_tf)
        if m_it:
            acc.struct_summary_items = max(acc.struct_summary_items, int(m_it.group(1)))
        if m_st:
            acc.struct_summary_stored = max(acc.struct_summary_stored, int(m_st.group(1)))
        return True

    if "采集成功" in stripped and _LEG_OK_RE.search(stripped):
        acc.has_structured_lines = True
        acc.struct_task_ok += 1
        m_cnt = _LEG_VAL_CNT_RE.search(stripped)
        acc.struct_items_ok += int(m_cnt.group(1)) if m_cnt else 1
        if "入库" in stripped:
            m_st = _LEG_VAL_UNIT_ST_RE.search(stripped)
            if m_st:
                acc.struct_unit_stored_ok += int(m_st.group(1))
        m_tg = _LEG_VAL_TARGET_RE.search(stripped)
        if m_tg:
            acc.last_target = m_tg.group(1)[:48]
        return True

    if "采集失败" in stripped and _LEG_FAIL_RE.search(stripped):
        acc.has_structured_lines = True
        acc.struct_task_fail += 1
        acc.struct_items_fail += 1
        m_tg = _LEG_VAL_TARGET_RE.search(stripped)
        if m_tg:
            acc.last_target = m_tg.group(1)[:48]
        m_rs = _LEG_VAL_REASON_RE.search(stripped) if "原因" in stripped else None
        if m_rs:
            rs_clean = m_rs.group(1).strip()[:80]
            if rs_clean:
                acc.fail_reason_counts[rs_clean] = acc.fail_reason_counts.get(rs_clean, 0) + 1
            rs_low = rs_clean.lower()
            if any(kw in rs_low for kw in get_empty_result_keywords()):
                acc.struct_empty_lines += 1
            else:
                acc.struct_tech_fail_lines += 1
        else:
            acc.struct_tech_fail_lines += 1
        return True

    if "HTTP入库批次成功" in stripped and _LEG_BATCH_OK_RE.search(stripped):
        acc.has_structured_lines = True
        m_fl = _LEG_VAL_BATCH_REC_RE.search(stripped)
        if m_fl:
            acc.struct_batch_stored_ok += int(m_fl.group(1))
        m_by = _LEG_VAL_BATCH_BYTES_RE.search(stripped)
        if m_by:
            acc.struct_bytes += int(m_by.group(1))
        return True

    if "HTTP入库批次失败" in stripped and _LEG_BATCH_FAIL_RE.search(stripped):
        acc.has_structured_lines = True
        m_rn = _LEG_TOT_UNIT_RE.search(stripped)
        acc.struct_stored_fail += int(m_rn.group(1)) if m_rn else 1
        acc.pipe_err += 1
        return True

    if "重试" in stripped and _LEG_RETRY_RE.search(stripped):
        acc.has_structured_lines = True
        acc.struct_retry += 1
        return True

    if ("采集完成" in stripped or "采集任务完成" in stripped) and _LEG_SUMMARY_RE.search(stripped):
        acc.has_structured_lines = True
        m_ok = _LEG_VAL_SUM_OK_RE.search(stripped)
        m_fl = _LEG_VAL_SUM_FL_RE.search(stripped)
        m_em = _LEG_VAL_EMPTY_RE.search(stripped)
        m_tf = _LEG_VAL_TF_RE.search(stripped)
        m_hf = _LEG_VAL_SUM_HF_RE.search(stripped)
        m_it = _LEG_VAL_IT_RE.search(stripped)
        m_st = _LEG_VAL_SUM_ST_RE.search(stripped)
        s_ok = int(m_ok.group(1)) if m_ok else 0
        s_em = int(m_em.group(1)) if m_em else 0
        s_tf = int(m_tf.group(1)) if m_tf else 0
        s_hf = int(m_hf.group(1)) if m_hf else 0
        s_fl = int(m_fl.group(1)) if m_fl else (s_em + s_tf + s_hf)
        if s_em + s_tf + s_hf > s_fl:
            s_fl = s_em + s_tf + s_hf
        acc.struct_summary_ok = max(acc.struct_summary_ok, s_ok)
        acc.struct_summary_fail = max(acc.struct_summary_fail, s_fl)
        if s_em:
            acc.struct_summary_empty = max(acc.struct_summary_empty, s_em)
        if s_tf:
            acc.struct_summary_tech_fail = max(acc.struct_summary_tech_fail, s_tf)
        if m_it:
            acc.struct_summary_items = max(acc.struct_summary_items, int(m_it.group(1)))
        if m_st:
            acc.struct_summary_stored = max(acc.struct_summary_stored, int(m_st.group(1)))
        if s_ok + s_fl > 0:
            acc.prog_cur = max(acc.prog_cur, s_ok + s_fl)
            acc.prog_tot = max(acc.prog_tot, s_ok + s_fl)
        acc.report_ok = True
        return True

    if ("阶段耗时与异常汇总" in stripped or "全轮性能汇总" in stripped) and _LEG_PERF_RE.search(stripped):
        m_429 = _LEG_VAL_429_RE.search(stripped)
        m_tr = _LEG_VAL_TR_RE.search(stripped)
        if m_429 or m_tr:
            acc.struct_retry = max(
                acc.struct_retry,
                (int(m_429.group(1)) if m_429 else 0) + (int(m_tr.group(1)) if m_tr else 0),
            )
        return True

    return False
