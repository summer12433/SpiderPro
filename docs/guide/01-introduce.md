# 产品介绍与系统架构

> **适用范围**：平台选型、架构评审、生产网络规划 | **预计阅读**：6 分钟 | **核心入口**：`https://<master-host>:18446/spiderpro`

**此页内容**
- [SpiderPro 解决什么问题](#spiderpro-解决什么问题)
- [整体系统架构](#整体系统架构)
- [核心技术机制](#核心技术机制)
- [五大核心优势](#五大核心优势)
- [强制安全与网络边界](#强制安全与网络边界)

---

## SpiderPro 解决什么问题

在大规模分布式爬虫工程中，传统“脚本 + crontab + SSH”或弱一致调度器常面临以下生产痛点：

- **节点暴露风险高**：Worker 直连业务数据库或 Redis，一旦某台采集机沦陷即危及全库与内网凭证。
- **长耗时任务误判与丢单**：持续数小时的翻页或反爬采集容易因心跳/租约超时被误判死亡，或在 Worker 忙碌时因并发抢占产生 `WORKER_AGENT_BUSY` 静默丢单。
- **日志写爆与磁盘打满**：高频日志压垮控制面，或运行期临时目录无限堆积打满磁盘，误删则丢失珍贵断点。
- **业务“无数据”与技术“真故障”混为一谈**：站点本就无结果（如商品下架/列表为空）被误计为失败触发误告警，真正偶发超时又无人自动补采。
- **多团队协作无权限隔离**：所有成员共享明文管理员 Token，缺乏操作审计、版本回滚与独立灾备演练。

**SpiderPro** 从底层协议到上层 Web UI 完整重塑了这套闭环：用 **PostgreSQL 17 只追加账本**保证状态唯一权威，用 **Go mTLS 双向认证**实现 Worker 仅主动出站连接 Master，用 **不可变 SHA-256 版本包 + 分布式虚拟环境 + 零依赖遥测 SDK + 自动化灾备巡检**支撑 7×24 小时无人值守生产运行。

---

## 整体系统架构

```mermaid
flowchart TB
    User["浏览器 / 团队成员 / 运维 CLI"] -->|"HTTPS TLS 1.2/1.3 (:18446)<br/>HTTP 自动 308 跳转 HTTPS"| Proxy["public_ui_proxy.py<br/>强制登录 / Cookie Secure / CSRF 与 Host 校验"]
    Proxy -->|"回环 HTTPS SNI: manage.crawler.internal<br/>(127.0.0.1:18445)"| Mgmt["management_api.py --management-https<br/>FastAPI 主控 + 调度器 + 无人值守巡检 + Web UI"]

    Worker1["Linux Worker Agent<br/>(systemd / Docker)"] -->|"仅出站 mTLS (:443 / :18443)<br/>SNI: worker.crawler.internal"| Edge["Go edge-router<br/>单端口 ALPN 零解密透明分流"]
    Worker2["Windows Worker Agent<br/>(原生服务 / 有头交互会话)"] -->|"仅出站 mTLS (:443 / :18443)"| Edge

    Edge -->|"ALPN: h2 -> 127.0.0.1:18441"| Gateway["Go gateway-daemon<br/>mTLS 握手认证 / 30s 自动续约 / Outbox 中继"]
    Edge -->|"ALPN: http/1.1 -> 127.0.0.1:18444"| Artifacts["management_api.py --worker-artifacts<br/>mTLS 制品包分发与部署回执"]

    Mgmt -->|"SET ROLE crawler_management<br/>最小权限非超级用户"| PG[("PostgreSQL 17<br/>内部隔离网络 :5432<br/>只追加状态账本 0001-0047")]
    Artifacts -->|"SET ROLE crawler_management"| PG
    Gateway -->|"crawler_gateway / crawler_relay"| PG
    Gateway <-->|"XADD / XREADGROUP / XACK"| Redis[("独立 Redis 7 Streams<br/>内部隔离网络 :6379<br/>纯传输层 PEL")]

    Mgmt --- LocalFS["LocalFS 不可变版本仓库<br/>(project-cache SHA-256 校验)"]
```

### 核心组件职责

| 组件 | 技术栈 | 监听位置 | 核心职责 |
| --- | --- | --- | --- |
| **Web UI 代理** (`public_ui_proxy.py`) | Python 标准库 | `0.0.0.0:18446` | 原生 TLS 1.2/1.3 HTTPS 服务、同端口 HTTP→HTTPS `308` 重定向、强制登录开关 (`SPIDERPRO_REQUIRE_AUTH=1`)、Host/Origin 校验 |
| **主控 API** (`management-https`) | Python FastAPI + Uvicorn `0.34.2` | `127.0.0.1:18445` | 175+ REST API、`/spiderpro` 响应式前端、RBAC 多用户鉴权、项目管理、定时/DAG 调度、无人值守巡检、遥测解析 |
| **制品分发端** (`worker-artifacts`) | Python FastAPI + 严格 mTLS | `127.0.0.1:18444` | 专供已认证 Worker 按部署授权 Grant 拉取 SHA-256 校验过的项目 ZIP 包并上报不可抵赖安装回执 |
| **边缘路由器** (`edge-router`) | Go 1.26 静态二进制 | `<master-ip>:443` 或 `:18443` | 单入口按 TLS ClientHello 的 SNI 与 ALPN 将 `h2` 透传至 Gateway、`http/1.1` 透传至 Artifacts，不接触明文密钥 |
| **网关守护进程** (`gateway-daemon`) | Go 1.26 静态二进制 | `127.0.0.1:18441` | Worker gRPC mTLS 双向认证、Outbox→Redis Streams 中继、单槽位 `pacedOfferLoop` 派发、30 秒自动租约续期、终端状态落库后再 `XACK` |
| **工作节点代理** (`worker-agent`) | Go 1.26 原生二进制 | 无入站监听端口 | 主动连接 Master、本地 SHA-256 解包校验、子进程隔离执行、流式日志上报、自动清理过期 `attempt-*` 与旧项目缓存 |
| **权威账本** (`PostgreSQL 17`) | PG 17 (`0001`–`0047`) | 仅内部网络 `:5432` | 唯一真相源：Worker 身份/证书、项目版本、部署回执、任务运行与租约围栏、调度/工作流、告警/用户/审计事件 |
| **派发传输层** (`Redis 7`) | 独立 Redis 7 + AOF | 仅内部网络 `:6379` | 仅承担 `crawler:dispatch:v1` Streams 传输队列，绝不作为业务状态真相，不与业务 Redis 混用 |

---

## 核心技术机制

### 1. Outbox + 租约围栏 + 持久化 ACK
1. 主控提交任务时，在 PostgreSQL 17 单一事务内写入 `runs`、`run_attempts` 与 `outbox_messages`（附带单调递增的 `fencing_generation` 与 `lease_token_sha256`）。
2. `gateway-daemon` 的 Relay 协程以最小权限角色 `crawler_relay` 抢占待投递记录，发布至独立 Redis Streams。
3. Gateway 按 `pacedOfferLoop` 单槽位节流向已建立 mTLS 会话的 Worker 派发，彻底杜绝并发抢占造成的 `WORKER_AGENT_BUSY` 丢单。
4. Worker 完成或取消后，Gateway 校验 `fencing_generation` 与 `lease_token` 后写入 `dispatch_resolutions`，**仅在 PG 事务 COMMIT 成功后才执行 Redis `XACK`**；任何网络闪断都可幂等恢复，不丢单、不双跑。

### 2. 最长 24 小时任务与 30 秒自动续约
- 单个爬虫任务支持配置最长 **`86400` 秒（24 小时）** 运行超时。
- `gateway-daemon` 每 30 秒调用 PostgreSQL `SECURITY DEFINER` 函数 `crawler.find_leases_needing_renewal()`，在不扩大 `crawler_gateway` 角色查表权限的前提下，为仍在健康运行且证书有效的长任务自动续租。

### 3. 优雅日志限额静默与防写爆治理
- **Worker 实时日志流配额保护**：当高产爬虫输出极高频日志触发单次流配额时，Worker 自动静默后续流传输并写入提示，**绝不中断正在执行的爬虫进程**。
- **审计表防膨胀去重**：Gateway 对 5 秒周期的 Worker 身份快照做规范化 SHA-256 哈希去重，主控 `DAEMON_AUTO` 空巡检不落库无动作审计行，避免数据库日增数万行无效审计记录。
- **磁盘自愈防爆**：Worker 自动回收超出留存上限的历史 `attempt-*` 运行目录与旧版本缓存，并**硬保护持久化 `checkpoints/` 目录**不被触碰。

---

## 五大核心优势

- 🛡️ **零信任网络拓扑**：Worker 仅需出站访问 Master 单端口（`:443` 或 `:18443`），内网 PG/Redis 零对外暴露；服务进程按角色拆分为 `crawler_management` / `crawler_gateway` / `crawler_relay` / `crawler_registry` 最小权限组。
- 🚀 **跨平台原生与容器双态**：Master 支持 Docker Compose 一键部署与 Linux systemd 生产部署；Worker 支持 Docker 跨平台容器、原生 Linux systemd 与原生 Windows（含已有登录桌面的有头浏览器任务）。
- 📦 **不可变版本与一键回滚**：所有项目 ZIP/Git/在线编辑版本均由 Go `project-cache` 执行 ZIP 炸弹/路径穿越/符号链接拦截并按 SHA-256 寻址固化，版本指针支持生产/预发瞬时切换与回滚。
- 📊 **业务与技术双视角可观测**：零依赖 `SpiderProReporter`（标准 `SPIDERPRO-EVENT` 协议）自动分离“业务空结果”与“技术故障”，驱动 2.5s 实时进度条、健康率大盘、局部异常自动补采与通知告警。
- 💾 **开箱即用的生产级灾备闭环**：内置 PG17 每日定时备份、每周 `--network none` 全隔离容器恢复演练、mTLS 证书到期审计与零信任 CSR 轮换。

---

## 强制安全与网络边界

> [!IMPORTANT]
> 以下为 SpiderPro 架构级不可突破的安全边界，在一键容器部署与生产部署中均强制生效：
> 1. **PostgreSQL (`5432`) 与独立 Redis (`6379`) 仅绑定内部隔离网络**，严禁对 Worker 或公网开放，严禁复用原业务 Redis。
> 2. **绝不占用端口 `8000`**（避免与既有业务 API / 代理池冲突）。
> 3. **SSH / WinRM 仅用于运维部署**，生产任务下发、日志回传与制品分发 100% 经由 mTLS Agent 协议。
> 4. **有头浏览器任务依赖宿主机已有登录桌面会话**，无会话时显式拒绝或排队，绝不自动登录或触发系统注销/重启；CDP 仅限回环监听。
> 5. **严禁明文保存密码、MFA、私钥、Cookie 或一次性 Token 至仓库、文档或日志**。

---

[← 返回总目录](README.md) | [下一页：快速安装与部署指南 →](02-install.md)
