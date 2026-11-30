"""SpiderPro Zero-Dependency Crawler Telemetry SDK.

Drop-in Python helper so any Scrapy, Feapder, curl_cffi, Playwright, or custom
crawler emits structured stdout lines automatically parsed by SpiderPro Master
(`ManagementService._parse_run_telemetry`) for:
- Real-time 2.5s dashboard & task-card progress bar (`current / total`)
- Request health rate vs business empty-result split (prevents false alarms)
- Items crawled, HTTP/DB stored records, retry count, and payload bytes
- Automatic `--no-fresh` partial-failure backfill eligibility (`ON_PARTIAL_TECH_FAIL`)

Usage:
    from spiderpro_telemetry import SpiderProReporter

    rep = SpiderProReporter(total_tasks=500, target_label="example-site")
    rep.start()
    rep.record_success("item-001", items=12)
    rep.record_empty("item-002", reason="首屏未解析到直达航班")
    rep.record_tech_failure("item-003", reason="curl: (28) Connection timed out")
    rep.record_stored(records=12, payload_bytes=48210)
    rep.finish()
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import sys
import threading
import time
from typing import TextIO


def _cst_now() -> str:
    return (datetime.now(timezone.utc) + timedelta(hours=8)).strftime("%Y-%m-%d %H:%M:%S")


class SpiderProReporter:
    """Thread-safe structured telemetry emitter compatible with SpiderPro Master."""

    def __init__(
        self,
        total_tasks: int = 0,
        *,
        target_label: str = "task",
        stream: TextIO | None = None,
        auto_flush: bool = True,
    ) -> None:
        self.total_tasks = max(0, int(total_tasks))
        self.target_label = str(target_label or "task").strip()
        self._stream = stream if stream is not None else sys.stdout
        self._auto_flush = auto_flush
        self._lock = threading.Lock()
        self._t0 = time.monotonic()
        self.succeeded = 0
        self.empty_results = 0
        self.tech_failures = 0
        self.items_total = 0
        self.stored_total = 0
        self.bytes_total = 0
        self.retries = 0

    def _emit(self, level: str, message: str) -> str:
        thread_name = threading.current_thread().name or "MainThread"
        line = f"{_cst_now()} | {level} | {thread_name} | {message}"
        with self._lock:
            self._stream.write(line + "\n")
            if self._auto_flush:
                self._stream.flush()
        return line

    def start(self, *, total_tasks: int | None = None) -> str:
        if total_tasks is not None:
            self.total_tasks = max(0, int(total_tasks))
        self._t0 = time.monotonic()
        return self._emit("INFO", f"采集任务启动 | 目标={self.target_label} | 航线数={self.total_tasks}")

    def record_success(self, key: str, *, items: int = 1) -> str:
        cnt = max(0, int(items))
        with self._lock:
            self.succeeded += 1
            self.items_total += cnt
        clean_key = str(key).replace("|", "/").strip()
        return self._emit("INFO", f"采集成功 | 航线={clean_key} | 航班数={cnt}")

    def record_empty(self, key: str, *, reason: str = "首屏未解析到直达航班") -> str:
        """Record a healthy business-empty result (counted separately from technical errors)."""
        with self._lock:
            self.empty_results += 1
        clean_key = str(key).replace("|", "/").strip()
        clean_reason = str(reason or "无数据").replace("|", "/").strip()
        return self._emit("INFO", f"采集失败 | 航线={clean_key} | 原因={clean_reason}")

    def record_tech_failure(self, key: str, *, reason: str = "网络请求失败", retried: bool = False) -> str:
        """Record a real network/protocol/parse failure (counts toward technical_failures)."""
        with self._lock:
            self.tech_failures += 1
            if retried:
                self.retries += 1
        clean_key = str(key).replace("|", "/").strip()
        clean_reason = str(reason or "网络请求失败").replace("|", "/").strip()
        return self._emit("WARNING", f"采集失败 | 航线={clean_key} | 原因={clean_reason}")

    def record_stored(self, *, records: int, payload_bytes: int = 0) -> str:
        rec = max(0, int(records))
        b = max(0, int(payload_bytes))
        with self._lock:
            self.stored_total += rec
            self.bytes_total += b
        return self._emit("INFO", f"HTTP入库批次成功 | 航班记录数={rec} | 请求体={b} bytes")

    def finish(self, *, completed_batches: int = 1, total_batches: int = 1) -> str:
        elapsed = round(max(0.0, time.monotonic() - self._t0), 1)
        with self._lock:
            processed = self.succeeded + self.empty_results + self.tech_failures
            failed_all = self.empty_results + self.tech_failures
            pending = max(0, self.total_tasks - processed) if self.total_tasks > 0 else 0
            msg = (
                f"滚动采集完成 | 完成日期={completed_batches}/{total_batches} | "
                f"处理航线日期任务={processed} | 成功任务={self.succeeded} | "
                f"失败任务={failed_all} | 无直达={self.empty_results} | "
                f"技术失败={self.tech_failures} | 未完成={pending} | "
                f"收到航班={self.items_total} | 入库记录={self.stored_total} | 总用时={elapsed}秒"
            )
        return self._emit("INFO", msg)
