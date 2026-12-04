# SpiderPro

<p align="center">
  <strong>开源零信任分布式爬虫部署、调度、遥测与企业级运维平台</strong>
</p>

<p align="center">
  <a href="https://github.com/summer12433/SpiderPro/actions/workflows/ci.yml"><img src="https://github.com/summer12433/SpiderPro/actions/workflows/ci.yml/badge.svg" alt="SpiderPro CI"></a>
  <a href="https://summer12433.github.io/SpiderPro/"><img src="https://img.shields.io/badge/在线文档-VitePress-10b981.svg" alt="在线文档站"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-blue.svg" alt="License: MIT"></a>
  <img src="https://img.shields.io/badge/Python-3.11%2B-3776AB.svg" alt="Python 3.11+">
  <img src="https://img.shields.io/badge/Go-1.26%2B-00ADD8.svg" alt="Go 1.26+">
  <img src="https://img.shields.io/badge/PostgreSQL-17-336791.svg" alt="PostgreSQL 17">
  <img src="https://img.shields.io/badge/Redis-7%20Streams-DC382D.svg" alt="Redis 7 Streams">
  <a href="https://github.com/summer12433/SpiderPro/releases/latest"><img src="https://img.shields.io/github/v/release/summer12433/SpiderPro?color=brightgreen&label=Release" alt="Latest Release"></a>
</p>

<p align="center">
  <a href="README.md">English</a> | 简体中文 | <a href="https://summer12433.github.io/SpiderPro/">在线文档站（VitePress）</a> | <a href="docs/guide/README.md">17 章完整手册（Markdown）</a>
</p>

---

**SpiderPro** 是一套专为 7×24 小时无人值守生产采集打造的开源分布式爬虫管理平台，由 **Python FastAPI 主控服务 + PostgreSQL 17 只追加账本 + 独立 Redis 7 Streams 队列 + Go mTLS Edge/Gateway/Worker 运行时 + 响应式 `/spiderpro` Web UI** 组成。

## 系统架构

```mermaid
flowchart LR
    UI["浏览器 / 运维 CLI"] -->|"原生 HTTPS (:18446)<br/>HTTP 自动 308 跳转"| Proxy["public_ui_proxy.py<br/>强制登录 / HSTS / RBAC"]
    Proxy -->|"回环 HTTPS (:18445)"| Mgmt["management_api.py<br/>FastAPI 主控 + 调度器 + 巡检 + Web UI"]
    W["Linux / Windows / Docker Worker<br/>(仅主动出站 mTLS)"] -->|":443 / :18443"| Edge["Go edge-router<br/>单端口 ALPN 零解密分流"]
    Edge -->|"h2 -> :18441"| GW["Go gateway-daemon<br/>mTLS 认证 + 30s 自动续约 + Outbox 中继"]
    Edge -->|"http/1.1 -> :18444"| Art["worker-artifacts<br/>mTLS SHA-256 制品分发与回执"]
    Mgmt -->|"最小权限角色"| PG[("PostgreSQL 17<br/>仅内部隔离网络")]
    GW -->|"crawler_gateway / crawler_relay"| PG
    GW <-->|"Streams + PEL"| Redis[("独立 Redis 7<br/>仅内部隔离网络")]
```

## 3 分钟一键部署 Master

在任意安装 Docker Engine 24+ 与 Docker Compose v2 的 Linux 主机上执行：

```bash
git clone https://github.com/summer12433/SpiderPro.git
cd SpiderPro/deploy/quickstart
bash install-master.sh
```

脚本将自动完成：
1. 生成 `chmod 600` 私密 `.env`（高强度随机 PG17 / Redis7 密码）。
2. 在 `internal: true` 隔离网络启动 **PostgreSQL 17** 与 **Redis 7**（**不暴露任何宿主机数据库端口**）。
3. 幂等执行前向迁移 `0001`–`0048`（Schema v48），自动创建最小权限非超级用户登录角色。
4. 自动签发自签名根 CA 与服务 TLS/mTLS 证书，通过 `--check-config` 预检，以非 root `spiderpro (uid=10001)` 启动全部 Master 服务，并默认自动接入内置 `master-local` 本机 mTLS 工作节点（预置 Python 3.11 + Debian Bookworm 发行版 Node.js + 免拷贝 `spiderpro_telemetry` SDK；可通过 `SPIDERPRO_ENABLE_LOCAL_WORKER` / `SPIDERPRO_LOCAL_WORKER_ID` 调整），单机安装完成即可直接上传项目运行任务。
5. 就绪后访问 `https://<你的主机IP>:18446/spiderpro`，初始超级管理员账号为 **`admin`** / **`admin123`**（登录后请在 **个人资料 → 修改登录密码** 及时修改，改密后重启或升级永不重置）。
6. 接入更多远程节点：进入 **节点 → + 添加节点**，按需下载 **🐳 Docker 容器包**（`unzip -o worker-docker-<id>.zip -d /opt/spiderpro-worker-<id> && cd /opt/spiderpro-worker-<id> && docker compose up -d --build`）、**🐧 Linux 免 Docker 绿色包**（`bash start_worker.sh`，免 Docker / 免 root / 内网无 apt 离线主机首选）或 **🪟 Windows 免安装绿色包**（PowerShell 运行 `start_worker.ps1` 或双击 `start-worker.bat`，支持交互桌面有头浏览器）一键连入。

详细环境变量与内网镜像源配置请见 [deploy/quickstart/README.md](deploy/quickstart/README.md)。

## 核心特性一览

- **🛡️ 零信任分布式运行**：Worker 仅出站连接 Master（`:443` / `:18443`），绝不直连 PG/Redis；原生支持 Docker 跨平台容器、Linux systemd 与 Windows（含已有桌面会话的有头浏览器爬虫）。
- **⏱️ 24 小时超长任务与零丢单派发**：Outbox + 租约围栏 + 持久化 ACK + 单槽位 `pacedOfferLoop` 彻底杜绝 `WORKER_AGENT_BUSY` 丢单；每 30 秒 `SECURITY DEFINER` 最小权限自动续约支持最长 `86400s` 运行。
- **📦 不可变项目版本与一键回滚**：Go `project-cache` 拦截 ZIP 炸弹与路径穿越并按 SHA-256 固化版本；支持 ZIP 上传、Git 自动拉取、在线编辑发版、生产/预发指针回滚与 Cron 自动切版。
- **🐍 分布式 Python / Node.js 虚拟环境**：跨节点批量创建与同步 venv、`pip`/`npm` 依赖管理、多镜像源测速切换、Web Shell 终端、在线调试代码与隔离验证一键回收。
- **📊 零依赖遥测 SDK 与自动补采**：[sdk/spiderpro_telemetry.py](sdk/spiderpro_telemetry.py) 分离业务正常空结果与技术故障，驱动 2.5s 实时进度条、原生 SVG 趋势图、硬保护 `checkpoints/` 断点及 `--no-fresh` 局部故障自动/手动补采。
- **🔀 可视化 DAG 编排与 HTTP Webhook**：多步爬虫拓扑编排、流程定时调度及安全 Token Webhook 外部触发（脚本即服务）。
- **🔒 企业级认证治理与自动化灾备**：默认开启强制登录（`SPIDERPRO_REQUIRE_AUTH=1`）、HTTP→HTTPS `308`、三组 RBAC 与项目/环境范围隔离、防膨胀联合审计、每日 PG17 自动备份、每周 `--network none` 隔离容器全量恢复演练、零信任 CSR 证书轮换与企微运维晨报。

## 完整功能与运维文档（17 章）

请查阅 [SpiderPro 官方功能与运维手册（docs/guide/README.md）](docs/guide/README.md)：

- **入门与架构**：[01 产品介绍与架构](docs/guide/01-introduce.md) · [02 快速安装与一键部署](docs/guide/02-install.md) · [03 监控大盘与总览](docs/guide/03-dashboard.md)
- **节点、项目与环境**：[04 分布式工作节点与 mTLS](docs/guide/04-nodes.md) · [05 不可变项目管理](docs/guide/05-projects.md) · [06 虚拟环境管理（含分布式）](docs/guide/06-virtual-env.md) · [07 Python 与浏览器 Profile](docs/guide/07-python-browser.md)
- **调度、编排与开发接入**：[08 任务调度与自动补采](docs/guide/08-tasks-schedules.md) · [09 DAG 流程与 Webhook](docs/guide/09-workflow.md) · [10 遥测 SDK 与代码示例](docs/guide/10-telemetry-sdk.md)
- **监控、存储与 AI**：[11 实时日志与性能指标](docs/guide/11-logs-metrics.md) · [12 告警守卫与晨报](docs/guide/12-alerts-notifications.md) · [13 持久化文件](docs/guide/13-persistent-files.md) · [14 AI 运维副驾驶](docs/guide/14-ai-assistant.md)
- **安全与生产运维**：[15 多用户认证、RBAC 与审计](docs/guide/15-access-audit.md) · [16 灾备演练、热升级与 FAQ](docs/guide/16-ops-upgrade-faq.md)

## 开发与本地全量验证

安装 Python 3.11+（`pip install -r requirements.txt`）、Go 1.26+ 与 Node.js 20+ 后执行：

```bash
python run_regressions.py
```

自动依次运行全量 Python 单测、Go Gateway/Worker 合约测试、Node UI DOM 行为测试与防泄漏扫描。

## 开源协议

[MIT License](LICENSE) · [安全策略](SECURITY.md) · [更新日志](CHANGELOG.md) · [贡献指南](CONTRIBUTING.md)
