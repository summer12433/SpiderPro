# 可视化流程编排（DAG & Webhook）

> **UI 入口**：左侧导航栏 **流程 (`schedules`)** → **流程编排 / 可视化多步工作流编排 (Workflows / DAG)** | **核心接口**：`GET/POST /api/v1/workflows`、`POST /api/v1/spiderpro/workflows/save`、`POST /api/v1/spiderpro/workflows/{workflow_id}/run`、`GET/POST /api/v1/workflows/{workflow_id}/webhook`、`POST /api/v1/workflows/hooks/{hook_token}` | **预计阅读**：7 分钟

**此页内容**
- [什么是可视化流程编排](#什么是可视化流程编排)
- [创建多步 DAG 拓扑工作流](#创建多步-dag-拓扑工作流)
- [流程定时调度与自动化 Tick](#流程定时调度与自动化-tick)
- [HTTP Webhook 外部触发（脚本即服务）](#http-webhook-外部触发脚本即服务)
- [运行拓扑追踪与执行历史](#运行拓扑追踪与执行历史)

---

## 什么是可视化流程编排

在实际采集业务中，一个完整的采集链路往往包含多个上下游阶段，例如：

```mermaid
flowchart LR
    Step1["步骤 1：种子与登录态刷新<br/>(seed-refresh)"] --> Step2["步骤 2：主站分区域并发抓取<br/>(crawl-eu / crawl-na)"]
    Step2 --> Step3["步骤 3：失败队列定向补采<br/>(backfill-retry)"]
    Step3 --> Step4["步骤 4：数据质量核验与汇总入库<br/>(quality-audit)"]
```

SpiderPro 内置 **可视化 DAG 流水线编辑器**，无需依赖外部 Airflow/Celery 集群，即可在同一平台内将多个已发布的爬虫任务编排为有向无环图（DAG），按上下游依赖顺序自动推进并实时展示拓扑执行状态。

---

## 创建多步 DAG 拓扑工作流

1. 进入左侧导航 **流程 (`schedules`)**，切换至 **可视化多步工作流编排 (Workflows / DAG)** 面板。
2. 填写工作流标识与名称（如 `daily-flight-pipeline`），添加多个业务步骤节点：
   - 为每个节点绑定已有任务或模板、目标 Worker 节点与运行时参数；
   - 通过可视化连线或上游依赖列表定义先后顺序（支持串行链式、扇出并发与汇合节点）；
   - 系统自动检测并拒绝循环依赖，确保拓扑严格为合法 DAG。
3. 点击保存（`POST /api/v1/spiderpro/workflows/save` 或 `POST /api/v1/workflows`），工作流即持久化写入 PostgreSQL 17 账本。
4. 点击 **立即运行**（`POST /api/v1/spiderpro/workflows/{workflow_id}/run` 或 `POST /api/v1/workflows/{workflow_id}/trigger`）即可启动整条流水线，右侧 **运行拓扑** 面板会实时以不同颜色高亮待执行、运行中、已完成与失败节点。

---

## 流程定时调度与自动化 Tick

- 点击工作流上的 **⏱ 流程定时调度**，可为整条多步流水线绑定 Cron 表达式或间隔周期，按计划定时拉起全链路。
- 后台 **无人值守巡检守护**（以及手动触发接口 `POST /api/v1/schedules/automation/tick`）会持续检查到期流程与上游完成事件，自动推进后续下游步骤，实现真正无人值守的多阶段数据生产。

---

## HTTP Webhook 外部触发（脚本即服务）

SpiderPro 支持将任意工作流发布为一个安全的 **HTTP Webhook 端点**，让外部业务系统（ERP、BI、企微机器人、CI/CD 流水线或业务后端）只需发送一个标准 HTTP POST 请求即可按需触发爬虫流水线：

### 1. 生成或轮换 Webhook Token
- 在工作流卡片点击 **🌐 外部触发 (HTTP Webhook · 脚本即服务)**（调用 `GET/POST /api/v1/workflows/{workflow_id}/webhook`）。
- 启用后平台签发高熵随机 `hook_token`（20–128 位安全随机字符，仅持该 Token 可触发对应单条工作流，不暴露管理员权限），并随时支持重置吊销旧 Token。

### 2. 外部系统调用示例

```bash
curl -X POST "https://<MASTER_HOST>:18446/api/v1/workflows/hooks/<YOUR_HOOK_TOKEN>" \
  -H "Content-Type: application/json" \
  -d '{
    "trigger_source": "order-system",
    "params": {
      "target_date": "2026-11-28",
      "region": "EU"
    }
  }'
```

> [!IMPORTANT]
> - Webhook 端点仅接受明确启用的 `hook_token`，且由 `public_ui_proxy.py` 路由白名单放行（无需暴露 Cookie 或管理员口令）。
> - 所有外部 Webhook 调用均自动写入平台安全审计流水，记录触发来源 IP、时间与生成的运行 ID。

---

## 运行拓扑追踪与执行历史

- 在工作流详情或 **运行记录** 弹窗中，可按时间倒序查看每次流程触发的总体状态、耗时以及每个子步骤对应的独立 `Run ID`。
- 点击任意步骤节点可直接钻取进入该步骤的 **Run 详情**（查看 `STDOUT` / `STDERR` / `EVENT` 完整日志与采集遥测），快速定位整条链路中究竟是哪个环节异常。

---

[← 上一页：任务管理、定时调度与自动补采](08-tasks-schedules.md) | [目录](README.md) | [下一页：爬虫代码接入与遥测 SDK 规范 →](10-telemetry-sdk.md)
