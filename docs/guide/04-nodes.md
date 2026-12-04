# 分布式工作节点管理

> **UI 入口**：左侧导航栏 **节点 (`workers`)** | **核心接口**：`GET /api/v1/workers/overview`、`POST /api/v1/workers/join-tokens`、`POST /api/v1/workers/{worker_id}/join`、`POST /api/v1/workers/{worker_id}/state`、`POST /api/v1/workers/{worker_id}/delete` | **预计阅读**：10 分钟

**此页内容**
- [分布式节点通信架构](#分布式节点通信架构)
- [支持的 Worker 形态与兼容性](#支持的-worker-形态与兼容性)
- [添加新节点的标准两步流程](#添加新节点的标准两步流程)
- [Docker 跨平台 Worker 快速接入](#docker-跨平台-worker-快速接入)
- [Linux / Windows 原生服务 Worker 接入](#linux--windows-原生服务-worker-接入)
- [节点生命周期与日常治理](#节点生命周期与日常治理)
- [节点硬件遥测与磁盘探测](#节点硬件遥测与磁盘探测)
- [mTLS 证书审计与零信任 CSR 轮换](#mtls-证书审计与零信任-csr-轮换)

---

## 分布式节点通信架构

SpiderPro 采用 **Master 被动聚合 + Worker 仅主动出站** 的零信任分布式架构：

```mermaid
sequenceDiagram
    participant W as Worker 节点 (Linux / Windows / Docker)
    participant E as Master edge-router (:443 / :18443)
    participant G as gateway-daemon (127.0.0.1:18441)
    participant A as worker-artifacts (127.0.0.1:18444)
    participant P as PostgreSQL 17

    W->>E: 出站 mTLS ClientHello (SNI=worker.crawler.internal, ALPN=h2)
    E->>G: 零解密透传至 Gateway gRPC
    G->>P: 校验 worker_id + 证书 SHA-256 指纹 + 未吊销 + 有效期内
    P-->>G: 身份通过，记录 worker_presence 在线状态
    G-->>W: 建立长连接，按 pacedOfferLoop 派发任务信封
    W->>E: 出站 mTLS (SNI=worker.crawler.internal, ALPN=http/1.1) 拉取项目包
    E->>A: 校验部署授权 Grant，下发 SHA-256 项目 ZIP
    W->>A: 上报项目安装完成不可抵赖回执 (Receipt)
```

> [!IMPORTANT]
> - Worker **不暴露任何入站监听端口**，可无缝部署在 NAT、内网办公机、云服务器或跨区域容器中。
> - Worker **默认绝不直连 PostgreSQL 或 Redis**，所有任务派发、日志上报、制品下载均受双向 mTLS 证书强约束。

---

## 支持的 Worker 形态与兼容性

| 节点形态 | 适用平台 | 典型场景 | 特殊能力 |
| --- | --- | --- | --- |
| **Docker 跨平台容器 Worker** | 任意支持 Docker 的 Linux / macOS / Windows 宿主机 | 快速水平扩容无头 HTTP/API/Playwright 爬虫 | 网页端一键下载 `worker-docker-<worker_id>.zip`，解压执行 `docker compose up -d --build` 即上线 |
| **Linux 原生 systemd Worker** | Ubuntu / Debian / CentOS / Rocky (x86_64/arm64) | 生产主力采集机、需复用宿主机多版本 Python / Chrome / 持久化大盘 | 支持 `install-worker-service.sh` 安装非 root systemd 服务、`journal-maintenance` 日志维护与磁盘自清理 |
| **Windows 原生 Worker** | Windows 10/11 / Windows Server | 必须使用真实图形界面的有头浏览器爬虫、本地客户端采集 | 依赖宿主机已有交互式登录桌面会话（无会话时显式拒绝/排队，不自动登录），CDP 严格仅回环 |

---

## 添加新节点的标准两步流程

在 Web UI 进入 **节点 (`workers`)** 点击 **➕ 添加分布式工作节点**：

### 第一步：管理端生成专属接入包
1. 以管理员登录，填写独立的 `worker_id` 和目标类型。Quickstart 从源码构建 Linux amd64/arm64 Agent 与 Windows amd64 Agent/交互 Runner；GitHub 纯源码 Release 没有可直接拿来入网的预签发 ZIP。
2. 在「添加节点」下载当前 Master 现场签发的 ZIP。实际调用 `POST /api/v1/workers/join-tokens`（管理员、`Idempotency-Key`）；`deploy_mode` 为 `docker`、`linux_bin` 或 `windows_exe`。收到的 `.env`、证书和 Worker 私钥不得公开、写日志或将同一包复制给不同节点。

### 第二步：在目标主机启动并核对真正可执行状态
- Linux 绿色包须由最终运行 Agent 的同一 UID 在私有目录解压；在容器内用该用户解压，或确保宿主绑定挂载目录同 UID。仅 `chmod 0700` 不会修复归属。然后运行 `bash start_worker.sh`；Windows x64 绿色包在独立 NTFS 目录使用 PowerShell 运行 `powershell -NoProfile -ExecutionPolicy Bypass -File .\start_worker.ps1`（交互桌面也可双击 `start-worker.bat`）；Docker 压缩包在解压目录运行 `docker compose up -d --build`（Windows Docker Desktop 选 Linux 容器）。
- 节点主动拨管理端：探针使用 UI HTTPS（默认 `18446`），Go Agent/项目分发走 mTLS Edge（默认 `18443`，可映射到 `443`）。NAT 后不要给外部 Worker 填它自己的 localhost；UI 域名须由 Worker 可访问并与证书 SAN 相符。
- 在节点页或 `GET /api/v1/workers/overview` 查看同一 ID 的 `online`、`mtls_online` 和 `task_capable` 均为 true。仅探针在线不等于可运行任务。Windows 有头执行还需已有登录桌面会话。

---

## Docker 跨平台 Worker 快速接入

1. 在 Web UI **节点 → ➕ 添加节点** 选择 **Docker 跨平台容器**，输入 `worker_id`（例如 `worker-01`），下载 `worker-docker-worker-01.zip`。
2. 在目标 Docker 宿主机解压并启动：
   ```bash
   mkdir -p /opt/spiderpro-worker-01
   unzip worker-docker-worker-01.zip -d /opt/spiderpro-worker-01
   cd /opt/spiderpro-worker-01
   docker compose up -d --build
   ```
3. **内网/离线环境建议**：
   - 若目标 Linux 宿主机完全离线（无法访问公网 `apt-get` 源），**推荐优先选择「Linux 免 Docker 绿色包（`worker-linux-green-<id>.zip`）」**——内置静态编译 Go `worker-agent` 与 Python 探针，零 `apt-get` 依赖、无需 Docker 或 root 权限，解压后直接 `bash start_worker.sh` 即可上线。
   - 若仍需在内网环境使用 Docker 容器 Worker（需提前具备内网 apt 源或已构建好的镜像），可先从内网镜像仓拉取基础镜像并重打标签后构建：
     ```bash
     docker pull registry.example.internal/library/python:3.11-slim
     docker tag registry.example.internal/library/python:3.11-slim python:3.11-slim
     docker compose up -d --build
     ```

---

## Linux / Windows 原生服务 Worker 接入

仓库内置了完整的原生服务安装脚手架（位于 `deploy/worker-service/`）：

- **Linux systemd 原生部署**：
  - 安装脚本：`deploy/worker-service/linux/install-worker-service.sh`
  - 单元模板：`deploy/worker-service/templates/crawler-worker.service.template`
  - 示例配置：`deploy/worker.linux.example.json`
  - 特点：以独立非 root 用户运行，配置与私钥权限强制 `0600`，工作根目录 `0700`（由 Go `project.CheckRoot` 强校验）。
- **Windows 原生部署**：
  - 主机体检：`deploy/worker-service/windows/inspect-worker-host.ps1`
  - 服务安装：`deploy/worker-service/windows/install-worker-service.ps1`
  - 有头交互规划：`deploy/worker-service/windows/plan-interactive-runner.ps1`
  - 示例配置：`deploy/worker.windows.example.json`

---

## 节点生命周期与日常治理

| 操作 | UI / API 入口 | 行为与安全保护 |
| --- | --- | --- |
| **启停节点** | 节点卡片开关 / `POST /api/v1/workers/{worker_id}/state` | 禁用（`DISABLED`）后 Master 立即停止向其派发新任务，且 Gateway 身份快照刷新后拒绝其后续接入 |
| **删除节点** | 节点卡片删除 / `POST /api/v1/workers/{worker_id}/delete` | 安全移除废弃节点台账（建议同步使用证书工具吊销其历史证书） |
| **状态检查调度** | **⏱ 工作节点状态检查** / `POST /api/v1/workers/schedule-check` | 主动校验各节点在线健康态与超时心跳状态 |
| **Journal 日志维护** | `POST /api/v1/workers/{worker_id}/journal-maintenance` | 受控清理 Linux Worker systemd journal 历史日志体积，防止 `/var/log/journal` 挤占根分区 |
| **Worker 本地防爆清理** | `worker/agent/project_pruner.go` 内置自愈 | 每次任务结束自动回收超限的 `attempt-*` 运行目录与过期项目版本缓存，**硬保护 `checkpoints/` 永不误删** |

---

## 节点硬件遥测与磁盘探测

- **实时硬件遥测台账**（`POST /api/v1/workers/{worker_id}/telemetry/collect`）：支持手动立即采集或周期采集 CPU、内存、磁盘占用与实时网络上下行速率，并在界面展示历史流水台账。
- **Worker 磁盘盘位探测**（`GET/POST /api/v1/environments/workers/{worker_id}/disks`）：自动识别 Windows `D:` / Linux `/home` 等大容量可用数据盘，供创建分布式虚拟环境与配置运行目录时安全选盘，避免写满系统盘 `C:` 或 `/`。

---

## mTLS 证书审计与零信任 CSR 轮换

生产环境提供专用运维工具 `deploy/scripts/rotate_worker_mtls_cert.py`，默认处于 **dry-run 演练模式**，必须显式传入 `--apply` 才会落库变更：

| 运维场景 | 命令示例 | 安全保障 |
| --- | --- | --- |
| **全群证书审计** | `python deploy/scripts/rotate_worker_mtls_cert.py --mode audit --warn-days 30` | 关联 `worker_presence` 精准核查各节点真实握手证书剩余天数与已禁用节点的残留有效证书 |
| **本机 Worker 365 天轮换** | `python deploy/scripts/rotate_worker_mtls_cert.py --mode rotate --worker-id worker-master-01 --days 365 --install-local --revoke-old --apply` | 先写库重叠双证书 → 切换本地证书并验证重连成功 → 仅在切流确认后吊销旧证书，失败自动回滚 |
| **远端 Worker 零信任 CSR 签发** | `python deploy/scripts/rotate_worker_mtls_cert.py --mode sign-csr --worker-id worker-02 --csr-file worker.csr --out-cert worker.pem --days 365 --apply` | **私钥全程留在远端 Worker 本地不离开节点**，仅将公钥 CSR 传至 Master 签发并入库 |
| **清理禁用节点残留证书** | `python deploy/scripts/rotate_worker_mtls_cert.py --mode revoke-stale --worker-ids old-win-01,old-win-02 --apply` | 代码级强拒绝吊销任何 `ACTIVE` 或当前在线握手的证书，杜绝误踢生产节点 |

---

[← 上一页：监控大盘与系统总览](03-dashboard.md) | [目录](README.md) | [下一页：项目管理与不可变版本发布 →](05-projects.md)
