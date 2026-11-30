# SpiderPro 官方功能与运维手册

> **SpiderPro** 是一套面向生产环境的开源分布式爬虫部署、调度、遥测与治理平台，由 **Python FastAPI 主控服务 + PostgreSQL 17 只追加账本 + Redis 7 Streams 派发队列 + Go mTLS Edge/Gateway/Worker 运行时 + 响应式 Web UI（`/spiderpro`）** 构成。

本手册参考专业级文档站点结构，按 **架构入门 → 快速部署 → 节点/项目/环境 → 调度/编排/SDK → 日志/指标/告警/文件/AI → 安全审计/灾备/FAQ** 逐模块详述 SpiderPro 的全部生产能力、界面操作流程、API 契约、CLI 命令与排障方案。

---

## 文档总目录

### 入门与部署
| 章节 | 文档标题 | 核心内容 |
| --- | --- | --- |
| 01 | [产品介绍与系统架构](01-introduce.md) | 架构全景图、Master/Worker 出站 mTLS 拓扑、Outbox/租约围栏强一致派发、安全边界 |
| 02 | [快速安装与部署指南](02-install.md) | 3 分钟 Docker Compose 一键部署 Master、`.env` 参数表、内网镜像加速、原生 systemd 部署 |
| 03 | [监控大盘与系统总览](03-dashboard.md) | 集群脉搏、30 天活跃热力矩阵、4D 节点遥测、小时/日历/甘特图、采集双圆分析图 |

### 核心资产与分布式运行时
| 章节 | 文档标题 | 核心内容 |
| --- | --- | --- |
| 04 | [分布式工作节点管理](04-nodes.md) | Docker / Linux / Windows 三类节点接入、Join Token 引导包、连通性探测、4D 遥测、mTLS 证书轮换 |
| 05 | [项目管理与不可变版本发布](05-projects.md) | ZIP SHA-256 防炸弹安全发布、Git 自动同步、在线源码编辑发版、版本指针回滚、Cron 自动切版 |
| 06 | [虚拟环境管理（Python / Node.js 含分布式）](06-virtual-env.md) | 跨节点 venv 分发、pip/npm 依赖管理、镜像源测速切换、Web Shell、远程构建、隔离验证与网络/权限排障 |
| 07 | [Python 版本、Runtime 与浏览器 Profile](07-python-browser.md) | Python 版本矩阵、自动发现、Runtime/Browser Profile（含 Windows 有头交互会话）、3 步快捷模板 |

### 任务调度、编排与业务接入
| 章节 | 文档标题 | 核心内容 |
| --- | --- | --- |
| 08 | [任务管理、定时调度与自动补采](08-tasks-schedules.md) | Cron/Interval/Once、24h 超时与 30s 自动续约、断点目录 `checkpoints/`、`--no-fresh` 自动补采、无人值守巡检 |
| 09 | [可视化流程编排（DAG & Webhook）](09-workflow.md) | 可视化多步 DAG 拓扑编排、流程定时调度、HTTP Webhook 外部触发（脚本即服务） |
| 10 | [爬虫代码接入与遥测 SDK 规范](10-telemetry-sdk.md) | 零依赖 `SpiderProReporter` API 全解、业务空结果 vs 技术失败分离、Python/Scrapy/Feapder/Playwright/Node.js 示例 |

### 可观测性、存储与智能助手
| 章节 | 文档标题 | 核心内容 |
| --- | --- | --- |
| 11 | [实时日志管理与采集性能指标](11-logs-metrics.md) | 尾部优先窗口日志、STDOUT/STDERR/EVENT 游标流、日志配额保护、`.log` 导出、2.5s 实时 SVG 趋势图 |
| 12 | [告警守卫中心与多渠道通知](12-alerts-notifications.md) | 告警规则与确认闭环、降噪抑制、企微/邮件/Webhook 通知渠道、重试队列、每日 08:30 运维晨报 |
| 13 | [持久化文件与产物归档](13-persistent-files.md) | `PROJECT_DATA` 输入配置、`RUN_OUTPUT` 结果归档、配额水位、LocalFS 与过期清理 |
| 14 | [AI 运维副驾驶与机器人配置](14-ai-assistant.md) | 大模型 API Key 与模型管理、飞书/告警机器人配置、AI 运维对话与日志排障 |

### 企业安全治理与生产运维
| 章节 | 文档标题 | 核心内容 |
| --- | --- | --- |
| 15 | [多用户认证、RBAC 权限与安全审计](15-access-audit.md) | 强制登录、`admin`/`admin123` 初始化与改密持久化、三组 RBAC 权限范围隔离、防篡改联合审计与防膨胀 |
| 16 | [系统设置、灾备演练、升级维护与 FAQ](16-ops-upgrade-faq.md) | 全局 `env-var`、PG17 每日备份、每周 `--network none` 隔离恢复演练、远程审计 CLI、热升级与 12 个高频 FAQ |

---

## 按角色快速阅读路线

- **首次部署运维人员**：`01 产品介绍` → `02 一键部署` → `04 接入 Worker 节点` → `15 账号安全与改密` → `16 备份与恢复演练`
- **业务爬虫开发工程师**：`05 项目发布` → `06 虚拟环境管理` → `10 遥测 SDK 与断点接入` → `08 定时任务与自动补采` → `11 实时日志与指标`
- **平台安全与团队管理员**：`15 多用户认证与 RBAC` → `12 告警守卫与晨报` → `04 mTLS 证书轮换` → `16 运维审计与升级`

---

> [!TIP]
> 另有面向已有集群的一页式速查手册：[CRAWLER_ONBOARDING_AND_OPS.md](../CRAWLER_ONBOARDING_AND_OPS.md)，以及一键容器部署说明：[deploy/quickstart/README.md](../../deploy/quickstart/README.md)。
