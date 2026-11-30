# 爬虫代码接入与遥测 SDK 规范

> **SDK 路径**：[sdk/spiderpro_telemetry.py](../../sdk/spiderpro_telemetry.py) | **依赖要求**：Python 标准库（零第三方依赖） | **预计阅读**：10 分钟

**此页内容**
- [为什么需要结构化遥测 SDK](#为什么需要结构化遥测-sdk)
- [业务空结果 vs 技术失败分离原理](#业务空结果-vs-技术失败分离原理)
- [SpiderProReporter 完整 API 参考](#spiderproreporter-完整-api-参考)
- [实战示例一：标准 Python / curl_cffi 爬虫（含断点与自动补采）](#实战示例一标准-python--curl_cffi-爬虫含断点与自动补采)
- [实战示例二：Scrapy / Feapder 爬虫接入](#实战示例二scrapy--feapder-爬虫接入)
- [实战示例三：Playwright 浏览器爬虫接入](#实战示例三playwright-浏览器爬虫接入)
- [实战示例四：Node.js 爬虫标准协议输出](#实战示例四nodejs-爬虫标准协议输出)

---

## 为什么需要结构化遥测 SDK

普通的 `print("done")` 日志只能让监控平台知道“进程退出码为 0”，却无法回答四个关键业务问题：
1. 当前到底抓到了第几条、还剩多少（**2.5s 实时进度条**）？
2. 抓不到数据是因为目标页面本身没货/无直达（**业务正常空结果**），还是代理超时/反爬封禁（**技术失败**）？
3. 本次究竟产出并成功入库了多少条数据、多少字节？
4. 跑完后如果只有 1% 的偶发超时，是否满足 **自动 `--no-fresh` 补采** 条件？

将零依赖的 [sdk/spiderpro_telemetry.py](../../sdk/spiderpro_telemetry.py) 拷贝至您的项目目录后，只需 5 行代码即可让 **总览大盘、任务卡片、采集指标页 SVG 趋势图、告警守卫与自动补采巡检** 全部自动生效。

---

## 业务空结果 vs 技术失败分离原理

SpiderPro 主控内置 `ManagementService._parse_run_telemetry()` 自动解析 Worker 实时回传的标准输出流：

- **有数据成功（`succeeded`）**：目标接口正常返回且解析到有效业务数据；
- **业务正常空结果（`empty_results`）**：接口返回正常但业务上确实无记录（例如“某航线当日无直达航班”、“某商品已下架”）。这类记录**不计入技术失败**，绝不会误拉低请求健康率或误发告警；
- **真实技术失败（`tech_failures`）**：网络超时、TLS 握手失败、HTTP 403/429/5xx、验证码拦截、JSON/DOM 解析异常等真实故障。

计算公式如下：
- **有数据命中率** = `succeeded / (succeeded + empty_results + tech_failures)`
- **请求健康率** = `(succeeded + empty_results) / (succeeded + empty_results + tech_failures)`
- **自动补采资格（`ON_PARTIAL_TECH_FAIL`）**：当 `tech_failures > 0` 且请求健康率 `>= 80%` 时，平台判定为“局部偶发技术抖动”并自动幂等拉起一次 `--no-fresh` 补采。

---

## `SpiderProReporter` 完整 API 参考

`SpiderProReporter` 线程安全（内置 `threading.Lock()`）并默认每条日志立即 `flush()`，完美适配多线程/线程池爬虫：

### 构造函数
```python
SpiderProReporter(
    total_tasks: int = 0,        # 本次计划处理的总单元数（用于计算实时百分比进度条）
    *,
    target_label: str = "task",  # 业务目标标识（如 "flights-eu" / "jd-price"）
    stream: TextIO | None = None,# 输出流，默认 sys.stdout
    auto_flush: bool = True,     # 每次输出立即刷新，保证 2.5s 实时大盘无缓冲延迟
)
```

### 核心方法列表

| 方法 | 作用 | 触发的平台能力 |
| --- | --- | --- |
| `start(total_tasks=None)` | 宣告任务启动并登记总单元数 | 初始化任务进度条分母与耗时计时器 |
| `record_success(key, items=1)` | 记录单个目标抓取成功及解析出的条目数 | 推进进度条、`succeeded + 1`、`items_total += items` |
| `record_empty(key, reason="...")` | 记录健康业务空结果（如无直达/无库存） | 推进进度条、`empty_results + 1`，**不计入技术失败** |
| `record_tech_failure(key, reason="...", retried=False)` | 记录真实网络/反爬/解析失败 | 推进进度条、`tech_failures + 1`，用于健康率告警与自动补采判断 |
| `record_stored(records, payload_bytes=0)` | 记录一个批次的数据写入 DB/HTTP 成功 | 累计入库记录数与字节吞吐量，渲染指标页入库统计 |
| `finish(completed_batches=1, total_batches=1)` | 结束时输出完整汇总摘要与总耗时 | 最终定格任务卡片统计、触发自动补采资格判定 |

---

## 实战示例一：标准 Python / `curl_cffi` 爬虫（含断点与自动补采）

以下为可直接投入生产的完整模板，同时支持 **`--fresh`（全量新跑）** 与 **`--no-fresh`（仅补采残留失败项）**，并将断点安全存放在 Worker 受保护目录 `checkpoints/` 中：

```python
import argparse
import os
from pathlib import Path
from spiderpro_telemetry import SpiderProReporter

# 将断点目录放在受 Worker 清理器硬保护的持久化路径
CHECKPOINT_DIR = Path(
    os.environ.get("SPIDERPRO_CHECKPOINT_DIR", "/home/crawler-platform-worker/runs/checkpoints/demo-spider")
)
CHECKPOINT_DIR.mkdir(parents=True, exist_ok=True)
FAILED_FILE = CHECKPOINT_DIR / "failed.txt"


def load_all_jobs() -> list[str]:
    return [f"SKU-{i:04d}" for i in range(1, 501)]


def crawl_one(job_id: str) -> tuple[str, list[dict], str]:
    """返回 (status, rows, reason): status in {'ok', 'empty', 'tech_fail'}"""
    # TODO: 替换为真实 curl_cffi / httpx 采集逻辑
    return "ok", [{"sku": job_id, "price": 99.0}], ""


def main() -> None:
    parser = argparse.ArgumentParser()
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--fresh", action="store_true", help="全量重跑所有任务")
    group.add_argument("--no-fresh", action="store_true", help="仅读取断点 failed.txt 补采")
    args = parser.parse_args()

    if args.no_fresh and FAILED_FILE.exists():
        jobs = [line.strip() for line in FAILED_FILE.read_text(encoding="utf-8").splitlines() if line.strip()]
    else:
        jobs = load_all_jobs()

    rep = SpiderProReporter(total_tasks=len(jobs), target_label="demo-spider")
    rep.start()

    remaining_failed: list[str] = []
    batch_rows: list[dict] = []

    for job_id in jobs:
        status, rows, reason = crawl_one(job_id)
        if status == "ok":
            rep.record_success(job_id, items=len(rows))
            batch_rows.extend(rows)
        elif status == "empty":
            rep.record_empty(job_id, reason=reason or "目标页面无有效数据")
        else:
            rep.record_tech_failure(job_id, reason=reason or "网络请求超时")
            remaining_failed.append(job_id)

        if len(batch_rows) >= 100:
            # TODO: 批量写入业务数据库或 HTTP 接口
            rep.record_stored(records=len(batch_rows), payload_bytes=len(str(batch_rows).encode("utf-8")))
            batch_rows.clear()

    if batch_rows:
        rep.record_stored(records=len(batch_rows), payload_bytes=len(str(batch_rows).encode("utf-8")))

    # 持久化本轮残留技术失败队列，供 --no-fresh 自动/手动补采读取
    FAILED_FILE.write_text("\n".join(remaining_failed), encoding="utf-8")
    rep.finish()


if __name__ == "__main__":
    main()
```

---

## 实战示例二：Scrapy / Feapder 爬虫接入

在 Scrapy 的 `Spider` 或 Feapder 的 `AirSpider` / `BatchSpider` 中，只需在初始化时实例化一次 `SpiderProReporter`：

```python
from spiderpro_telemetry import SpiderProReporter

class MyProductSpider:
    def __init__(self, seeds: list[str]):
        self.rep = SpiderProReporter(total_tasks=len(seeds), target_label="feapder-products")
        self.rep.start()

    def parse(self, key: str, response):
        if response.status_code != 200:
            self.rep.record_tech_failure(key, reason=f"HTTP {response.status_code}")
            return
        items = self.extract_items(response)
        if not items:
            self.rep.record_empty(key, reason="页面无在售商品")
            return
        self.rep.record_success(key, items=len(items))
        self.save_to_db(items)
        self.rep.record_stored(records=len(items), payload_bytes=len(response.content))

    def on_close(self):
        self.rep.finish()
```

---

## 实战示例三：Playwright 浏览器爬虫接入

```python
from playwright.sync_api import sync_playwright, TimeoutError as PWTimeout
from spiderpro_telemetry import SpiderProReporter

def run_browser_crawl(urls: list[str]) -> None:
    rep = SpiderProReporter(total_tasks=len(urls), target_label="playwright-catalog")
    rep.start()
    with sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_page()
        for url in urls:
            try:
                page.goto(url, timeout=30_000, wait_until="domcontentloaded")
                cards = page.locator(".item-card").count()
                if cards == 0:
                    rep.record_empty(url, reason="列表为空")
                else:
                    rep.record_success(url, items=cards)
                    rep.record_stored(records=cards, payload_bytes=len(page.content().encode("utf-8")))
            except PWTimeout:
                rep.record_tech_failure(url, reason="Playwright 页面加载超时")
        browser.close()
    rep.finish()
```

---

## 实战示例四：Node.js 爬虫标准协议输出

Node.js 爬虫无需额外依赖，直接按相同协议格式向 `stdout` 输出即可被 SpiderPro 主控实时解析：

```javascript
function cstNow() {
  const d = new Date(Date.now() + 8 * 3600 * 1000);
  return d.toISOString().replace("T", " ").slice(0, 19);
}

function emit(level, msg) {
  process.stdout.write(`${cstNow()} | ${level} | MainThread | ${msg}\n`);
}

async function main() {
  const keys = ["item-1", "item-2", "item-3"];
  emit("INFO", `采集任务启动 | 目标=node-spider | 航线数=${keys.length}`);
  emit("INFO", `采集成功 | 航线=item-1 | 航班数=15`);
  emit("INFO", `采集失败 | 航线=item-2 | 原因=首屏无匹配记录`);
  emit("WARNING", `采集失败 | 航线=item-3 | 原因=ETIMEDOUT`);
  emit("INFO", `HTTP入库批次成功 | 航班记录数=15 | 请求体=8192 bytes`);
  emit(
    "INFO",
    "滚动采集完成 | 完成日期=1/1 | 处理航线日期任务=3 | 成功任务=1 | 失败任务=2 | 无直达=1 | 技术失败=1 | 未完成=0 | 收到航班=15 | 入库记录=15 | 总用时=4.2秒"
  );
}

main();
```

---

[← 上一页：可视化流程编排（DAG & Webhook）](09-workflow.md) | [目录](README.md) | [下一页：实时日志管理与采集性能指标 →](11-logs-metrics.md)
