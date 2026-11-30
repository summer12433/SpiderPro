# 任务管理、定时调度与自动补采

> **UI 入口**：左侧导航栏 **任务 (`runs`)** 与 **流程 (`schedules`)** | **核心接口**：`GET/POST /api/v1/spiderpro/tasks`、`POST /api/v1/runs`、`POST /api/v1/runs/{run_id}/cancel`、`GET/POST /api/v1/schedules`、`POST /api/v1/schedules/{schedule_id}/trigger`、`POST /api/v1/schedules/unattended/patrol` | **预计阅读**：10 分钟

**此页内容**
- [任务全生命周期与状态机](#任务全生命周期与状态机)
- [创建与编辑任务（含并发与 24 小时超时）](#创建与编辑任务含并发与-24-小时超时)
- [3 步配置定时调度计划（Cron / Interval / Once）](#3-步配置定时调度计划cron--interval--once)
- [持久化断点与自动 / 手动补采闭环](#持久化断点与自动--手动补采闭环)
- [无人值守自动巡检守护（Unattended Patrol Daemon）](#无人值守自动巡检守护unattended-patrol-daemon)
- [任务停止确认与超时租约对账](#任务停止确认与超时租约对账)

---

## 任务全生命周期与状态机

SpiderPro 的每一次执行（`Run`）均由 PostgreSQL 17 权威状态机驱动，附带单调 `fencing_generation` 与 `lease_token_sha256` 防止脑裂：

```mermaid
stateDiagram-v2
    [*] --> QUEUED: POST /api/v1/runs (幂等 Idempotency-Key)
    QUEUED --> LEASED: Gateway 经 Redis Streams 派发至 Worker
    LEASED --> RUNNING: Worker 校验版本并拉起子进程 (TaskAccepted)
    RUNNING --> RUNNING: Gateway 每 30s 自动续约 (最长 86400s)
    RUNNING --> SUCCEEDED: 进程退出码 0，PG 落库后 Redis XACK
    RUNNING --> FAILED: 非零退出码 / 超时 / 租约过期对账
    QUEUED --> CANCELLED: 操作员确认取消
    LEASED --> CANCELLED: 操作员确认取消
    RUNNING --> CANCELLED: Worker 优雅终止子进程并回报终态
```

- **幂等创建防重复提交**：前端每次创建运行均携带唯一 `Idempotency-Key`；遇网络抖动重试沿用原 Key 绝不双跑，成功后自动刷新新 Key。
- **单槽位防忙节流（`pacedOfferLoop`）**：Gateway 针对单个 Worker 严格按并发槽位顺序投递，杜绝瞬间洪峰引发的 `WORKER_AGENT_BUSY` 丢单。

---

## 创建与编辑任务（含并发与 24 小时超时）

在 **任务 (`runs`)** 页点击 **创建任务** 或在已有任务卡片点击 **编辑**：

| 参数项 | 说明 | 推荐生产配置 |
| --- | --- | --- |
| **任务名称与所属项目** | 绑定已发布并部署到目标节点的项目与版本 | 建议按业务区域/站点命名（如 `flights-na-daily`） |
| **执行节点 (`worker_id`)** | 指定单个或多个工作节点执行 | 绑定已部署对应虚拟环境的节点 |
| **运行虚拟环境** | 选择该项目所需的 Python/Node 隔离环境 | 必选，隔离第三方库 |
| **主执行命令** | 正常全量抓取命令（建议使用 `--fresh` 开启新一轮完整跑批） | `python main.py --fresh --workers 8` |
| **自动补采命令（可选）** | 仅重跑断点中残留失败项的命令（配合 `--no-fresh` 复用断点） | `python main.py --no-fresh --workers 4` |
| **并发限制** | 控制同一任务的最大同时运行实例数 | 全量定时任务建议 `1`（防止多实例争抢同一断点文件） |
| **超时时间 (`timeout_sec`)** | 允许范围 **`1`–`86400` 秒（最长 24 小时）** | 长耗时全量采集建议设 `7200`–`86400` 秒 |
| **调度表达式** | 手动触发、Cron（默认时区 `Asia/Shanghai`）、固定间隔或单次定时 | 如 `0 2 * * *`（每日凌晨 02:00） |

> [!TIP]
> **长任务 30 秒自动续约机制**：任务开始运行后，即使总时长达到数小时乃至 24 小时，`gateway-daemon` 每 30 秒都会通过最小权限函数 `crawler.find_leases_needing_renewal()` 自动为运行中的健康任务续租，绝不会因初始短租约到期而被误杀。

---

## 3 步配置定时调度计划（Cron / Interval / Once）

在 **流程 (`schedules`)** 页的 **创建定时调度计划（3 步设定自动跑）** 面板：

1. **选择触发类型**：
   - **`CRON`**：标准 5 段 Cron 表达式（分 时 日 月 周），支持自定义时区（默认 `Asia/Shanghai`）；
   - **`INTERVAL`**：固定间隔秒数（`10`–`604800` 秒，即 10 秒至 7 天）；
   - **`ONCE`**：指定未来的某个精确 ISO 时间点执行一次。
2. **关联任务模板与节点**：选择目标项目版本、模板与 Worker；新代码发布并部署完成后，可自动同步更新关联定时任务指向最新稳定版本。
3. **保存、启停与即时触发**：
   - 开关启停：`POST /api/v1/schedules/{schedule_id}/state`
   - 立即手工触发一次（不影响原定下次触发时间）：`POST /api/v1/schedules/{schedule_id}/trigger`
   - 点击列表中的 **详情** 可查看 **计划详情与可视化调度流程** 与历史触发流水。

---

## 持久化断点与自动 / 手动补采闭环

大规模爬虫跑批（例如万级航线/商品）难免遭遇极少数偶发网络抖动或代理超时。SpiderPro 提供了**零人工介入的局部故障自动补采闭环**：

### 1. 持久化断点目录受硬保护
- 将爬虫的进度/失败队列文件（如 `failed.txt`、`cursor.json`）写入 Worker 持久化目录：
  ```text
  /home/crawler-platform-worker/runs/checkpoints/<project_id>/
  ```
- Worker 内置的 `attempt-*` 清理器对 `checkpoints/` 目录实施**路径硬保护**，无论历史运行目录如何轮转清理，断点文件始终安全留存。

### 2. 自动幂等补采触发条件（`ON_PARTIAL_TECH_FAIL`）
当配置了「自动补采命令」的主任务（`--fresh`）执行完毕后，若同时满足：
- 存在少量真实技术失败（`technical_failures > 0`），且
- 整体请求健康率达标（默认 **`>= 80%`**，说明并非目标站彻底宕机或全量封禁，而是局部偶发超时）；

无人值守巡检（或任务完成回调）将**自动幂等派发一次补采 Run**（执行 `--no-fresh` 命令，仅针对 `failed.txt` 残留项定向补抓，绝不无限死循环重试）。

### 3. 一键手动补采
在任意任务卡片上，配置了补采命令的任务都会显示 **`🔄 补采`** 快捷按钮，运维或开发人员随时可点击立即发起一轮增量补采。

---

## 无人值守自动巡检守护（Unattended Patrol Daemon）

主控 `management-https` 内置后台常驻巡检线程（默认每 `300` 秒运行一轮，支持在 **流程 (`schedules`)** 页配置参数或点击手动执行 `POST /api/v1/schedules/unattended/patrol`），自动协同四项平台治理动作：

1. **到期定时任务扫描**（`run_due_schedules`）：按时区精确触发所有到点 Cron / Interval / Once 计划；
2. **过期租约对账回收**（`reconcile_expired_runs`）：清理因宿主机断电或进程异常崩溃遗留的超时失联 Run，释放并发槽位；
3. **活跃部署授权续期**（`renew_active_deployments`）：确保长期稳定运行中的项目版本授权不意外失效；
4. **工作流自动化 Tick**（`run_automation_tick`）：推进定时与事件驱动的多步工作流。

> [!NOTE]
> **P4 审计防膨胀机制**：后台自动巡检（`DAEMON_AUTO`）在无任务触发、无租约回收的空跑轮次**不会写入无效审计行**，仅在真正产生调度、续约或回收动作时落库完整审计记录；手工调用 API 仍保留全量审计。

---

## 任务停止确认与超时租约对账

- **二次确认停止**：运行中（`QUEUED` / `LEASED` / `RUNNING`）的任务提供 **停止** 按钮，点击后弹出明确确认框，拒绝确认绝不发送请求；确认后发送 `POST /api/v1/runs/{run_id}/cancel` 记录取消意图，并持续轮询直至 Worker 终止子进程回报权威 `CANCELLED` 终态。
- **终态只读保护**：已进入 `SUCCEEDED` / `FAILED` / `CANCELLED` 的任务不再显示停止按钮，完整保留执行日志与采集统计以供复盘。
- **运行记录检索与分页**：支持按项目名称筛选、重置筛选、数字页码翻页（超过 20 条自动分页）以及查看「采集数据分析双圆图」（全局汇总 vs 当前选中单个爬虫成败率对比）。

---

[← 上一页：Python 版本、Runtime 与浏览器 Profile](07-python-browser.md) | [目录](README.md) | [下一页：可视化流程编排（DAG & Webhook） →](09-workflow.md)
