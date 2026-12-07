# 告警守卫中心与多渠道通知

> **UI 入口**：左侧导航栏 **告警与通知 (`alerts`)** | **核心接口**：`GET /api/v1/alerts`、`POST /api/v1/alerts/rules`、`POST /api/v1/alerts/rules/{rule_id}/evaluate`、`POST /api/v1/alerts/events/{alert_id}/ack`、`GET/POST /api/v1/notifications/channels`、`POST /api/v1/settings/email` | **预计阅读**：7 分钟

**此页内容**
- [告警守卫中心全景](#告警守卫中心全景)
- [创建、启停与评估告警规则](#创建启停与评估告警规则)
- [降噪抑制与告警确认闭环](#降噪抑制与告警确认闭环)
- [配置多渠道通知（企微 / 邮件 SMTP / Webhook）](#配置多渠道通知企微--邮件-smtp--webhook)
- [通知失败重试队列与每日 08:30 企微晨报](#通知失败重试队列与每日-0830-企微晨报)

---

## 告警守卫中心全景

**告警与通知 (`alerts`)** 页面将“异常检测规则 → 降噪抑制 → 多渠道推送 → 人工确认闭环”整合在同一视图中：
- 顶部 **告警规则监控状态与告警事件确认闭环双圆形分布图** 直观呈现生效规则数、待处理告警数与已确认比例；
- 状态胶囊按严重级别与处理态自动着色（未确认高亮告警、已确认沉降归档）。

---

## 创建、启停与评估告警规则

在 **创建告警规则** 面板（`POST /api/v1/alerts/rules`）可针对集群与业务核心异常定制策略：

| 常见规则类型 | 监控目标 | 典型阈值建议 |
| --- | --- | --- |
| **任务连续失败 / 健康率跌落** | 特定项目或全局任务的非零退出码 / 技术失败率飙升 | 请求健康率 `< 80%` 或连续失败 `>= 2` 次 |
| **Worker 节点离线** | 注册的 `ACTIVE` 节点心跳超时失联 | 心跳中断 `> 60s` |
| **节点磁盘 / 内存水位告警** | Worker 硬件遥测指标超阈值 | 磁盘使用率 `>= 85%` |
| **mTLS 证书临期预警** | 活跃 Worker 握手证书剩余有效期 | 剩余天数 `< 30` 天 |

- **规则启停**：随时通过开关调用 `POST /api/v1/alerts/rules/{rule_id}/state` 启用或暂停单条规则（如维护窗口期临时静默）。
- **手工立即评估**：点击规则行上的 **评估**（`POST /api/v1/alerts/rules/{rule_id}/evaluate`）可立即针对当前实时状态演练触发逻辑。

---

## 降噪抑制与告警确认闭环

- **降噪抑制与规则桥接**：支持在「异常告警触发策略与节点巡检」配置冷却窗口（Noise Suppression）与规则联动，避免同一故障在短时间内轰炸群聊数百条重复消息。
- **告警确认闭环（Ack）**：值班人员在 **告警事件与确认流水** 中排查处理后，点击 **确认**（`POST /api/v1/alerts/events/{alert_id}/ack`）记录处理人与确认时间，完整沉淀至平台审计账本。

---

## 配置多渠道通知（企微 / 邮件 SMTP / Webhook）

### 1. 企业微信机器人 / 通用 Webhook 渠道
- 在 **告警推送渠道状态** 点击新建渠道（`POST /api/v1/notifications/channels`），选择渠道类型（企业微信群机器人 / 飞书 / 钉钉 / 自定义 HTTP Webhook）并填入目标 URL。
- 渠道密钥存储于 PostgreSQL 受保护字段中，界面回显自动脱敏，日志绝不打印完整 Webhook Key。
- 支持启停控制（`POST /api/v1/notifications/channels/{channel_id}/state`）与 **发送测试消息**（`POST /api/v1/notifications/channels/{channel_id}/test`）即时验证可达性。

### 2. SMTP 邮件通知配置
- 通过 `GET/POST /api/v1/settings/email` 配置 SMTP 服务器、TLS/SSL 端口、发件人及收件人列表；
- 点击 **发送测试邮件**（`POST /api/v1/settings/email/test`）验证发信链路畅通。

---

## 通知失败重试队列与每日 08:30 企微晨报

### 1. 通知失败重试队列
当上游企微/SMTP 服务偶发网络抖动导致推送失败时，失败记录会进入持久化重试队列，可通过 `POST /api/v1/notifications/retry-queue/process` 自动或手动补发，确保关键故障不漏报。

### 2. 每日 08:30 企微运维晨报（`nightly_run_audit.py`）
搭配 Master 定时任务每日清晨自动汇总全集群夜间运行结果并推送中文晨报：

```bash
# 仅在控制台输出可读报告（支持 --username 临时会话登录或本机 --token-file）
SPIDERPRO_AUDIT_PASSWORD='<password>' \
  python deploy/scripts/nightly_run_audit.py \
    --base-url https://<MASTER_HOST>:18446 \
    --username admin \
    --format text

# 在 Master 宿主机回环免交互运行并推送至已启用的企微渠道（仅异常才发可加 --only-on-issue）
python deploy/scripts/nightly_run_audit.py \
  --base-url https://127.0.0.1:18445 \
  --token-file /home/crawler-platform-master/secrets/management/operator.token \
  --notify-wecom
```

晨报涵盖：整体状态（`READY` / `WARN` / `CRITICAL`；退出码 `0` 表示 `READY` 或 `WARN`，`2` 表示 `CRITICAL`，`1` 表示执行或连接错误）、PG Schema 版本、最新备份与恢复演练检查点、各节点在线状态与 CPU/内存/磁盘水位、mTLS 证书剩余天数、定时任务运行状态及异常项清单。如为 Docker Compose 部署，可附加 `--container spiderpro-master-postgres-1 --db-user crawler_admin --db-name crawler` 读取企微 Webhook 配置。

---

[← 上一页：实时日志管理与采集性能指标](11-logs-metrics.md) | [目录](README.md) | [下一页：持久化文件与产物归档 →](13-persistent-files.md)
