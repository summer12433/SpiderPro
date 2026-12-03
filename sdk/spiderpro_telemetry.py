"""SpiderPro Zero-Dependency Universal Crawler Telemetry SDK.

Drop-in Python helper so any Scrapy, Feapder, curl_cffi, Playwright, Selenium,
or custom crawler emits standard, domain-agnostic `SPIDERPRO-EVENT <json>` lines
parsed automatically by SpiderPro Master (`crawler_management.telemetry`) for:
- Real-time dashboard & task-card progress bar (`current / total`)
- Request health rate vs business empty-result split (prevents false alarms
  across any domain: out-of-stock products, empty search pages, expired jobs, etc.)
- Items crawled, DB/HTTP stored records, retry count, and payload bytes
- Automatic partial-failure backfill eligibility (`ON_PARTIAL_TECH_FAIL`)

Usage:
    from spiderpro_telemetry import SpiderProReporter

    rep = SpiderProReporter(total_tasks=500, target_label="example-site")
    rep.start()
    rep.record_success("item-001", items=12)
    rep.record_empty("item-002", reason="out_of_stock")
    rep.record_tech_failure("item-003", reason="curl: (28) Connection timed out")
    rep.record_stored(records=12, payload_bytes=48210)
    rep.finish()
"""
from __future__ import annotations

import atexit
import json
import sys
import threading
import time
from typing import Any, TextIO


class SpiderProReporter:
    """Thread-safe universal telemetry emitter for SpiderPro Master."""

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
        self._finished = False
        self.succeeded = 0
        self.empty_results = 0
        self.tech_failures = 0
        self.items_total = 0
        self.stored_total = 0
        self.stored_failed = 0
        self.bytes_total = 0
        self.retries = 0
        if stream is None:
            atexit.register(self._flush_on_exit)

    def __enter__(self) -> "SpiderProReporter":
        self.start()
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        if not self._finished:
            self.finish(ok=(exc_type is None))

    def _flush_on_exit(self) -> None:
        with self._lock:
            if self._finished:
                return
            has_work = (self.succeeded + self.empty_results + self.tech_failures + self.stored_total) > 0
        if has_work:
            try:
                self.finish(ok=True)
            except Exception:
                pass

    def _emit_event(self, payload: dict[str, Any]) -> str:
        line = "SPIDERPRO-EVENT " + json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        with self._lock:
            self._stream.write(line + "\n")
            if self._auto_flush:
                self._stream.flush()
        return line

    def start(self, *, total_tasks: int | None = None) -> str:
        if total_tasks is not None:
            self.total_tasks = max(0, int(total_tasks))
        self._t0 = time.monotonic()
        return self._emit_event({
            "event": "start",
            "target": self.target_label,
            "tasks_total": self.total_tasks,
        })

    def record_success(self, key: str, *, items: int = 1, stored: int = 0, payload_bytes: int = 0) -> str:
        cnt = max(0, int(items))
        st = max(0, int(stored))
        b = max(0, int(payload_bytes))
        with self._lock:
            self.succeeded += 1
            self.items_total += cnt
            self.stored_total += st
            self.bytes_total += b
        ev: dict[str, Any] = {
            "event": "item_ok",
            "target": str(key).strip()[:128],
            "items": cnt,
        }
        if st > 0:
            ev["stored"] = st
        if b > 0:
            ev["bytes"] = b
        return self._emit_event(ev)

    def record_empty(self, key: str, *, reason: str = "no_data") -> str:
        """Record a healthy business-empty result (counted separately from technical failures)."""
        with self._lock:
            self.empty_results += 1
        return self._emit_event({
            "event": "empty_result",
            "target": str(key).strip()[:128],
            "reason": str(reason or "no_data").strip()[:120],
        })

    def record_tech_failure(self, key: str, *, reason: str = "request_failed", retried: bool = False) -> str:
        """Record a real network/protocol/parse failure (counts toward technical_failures)."""
        with self._lock:
            self.tech_failures += 1
            if retried:
                self.retries += 1
        ev: dict[str, Any] = {
            "event": "tech_failure",
            "target": str(key).strip()[:128],
            "reason": str(reason or "request_failed").strip()[:120],
        }
        if retried:
            ev["retried"] = True
        return self._emit_event(ev)

    def record_stored(self, *, records: int, payload_bytes: int = 0, failed: int = 0, duplicates: int = 0) -> str:
        rec = max(0, int(records))
        b = max(0, int(payload_bytes))
        fl = max(0, int(failed))
        dup = max(0, int(duplicates))
        with self._lock:
            self.stored_total += rec
            self.stored_failed += fl
            self.bytes_total += b
        ev: dict[str, Any] = {
            "event": "stored",
            "records": rec,
            "bytes": b,
        }
        if fl > 0:
            ev["failed"] = fl
        if dup > 0:
            ev["duplicates"] = dup
        return self._emit_event(ev)

    def record_retry(self, count: int = 1) -> str:
        cnt = max(1, int(count))
        with self._lock:
            self.retries += cnt
        return self._emit_event({"event": "retry", "count": cnt})

    def finish(self, *, completed_batches: int = 1, total_batches: int = 1, ok: bool = True) -> str:
        elapsed = round(max(0.0, time.monotonic() - self._t0), 1)
        with self._lock:
            self._finished = True
            processed = self.succeeded + self.empty_results + self.tech_failures
            failed_all = self.empty_results + self.tech_failures
            payload: dict[str, Any] = {
                "event": "summary",
                "ok": bool(ok),
                "target": self.target_label,
                "tasks_total": max(self.total_tasks, processed),
                "current": processed,
                "batch_current": max(0, int(completed_batches)),
                "batch_total": max(0, int(total_batches)),
                "succeeded": self.succeeded,
                "failed": failed_all,
                "empty": self.empty_results,
                "tech_failures": self.tech_failures,
                "items": self.items_total,
                "stored": self.stored_total,
                "stored_failed": self.stored_failed,
                "bytes": self.bytes_total,
                "retries": self.retries,
                "elapsed_sec": elapsed,
            }
        return self._emit_event(payload)
