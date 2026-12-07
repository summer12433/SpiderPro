# 快速安装与部署指南

> **适用范围**：Linux 宿主机一键部署、内网/离线镜像适配、生产 systemd 规范 | **预计阅读**：8 分钟

**此页内容**
- [部署方式选型](#部署方式选型)
- [环境要求](#环境要求)
- [方式一：3 分钟 Docker Compose 一键部署 Master（推荐）](#方式一3-分钟-docker-compose-一键部署-master推荐)
- [环境变量详解（.env）](#环境变量详解env)
- [内网与离线镜像加速配置](#内网与离线镜像加速配置)
- [方式二：Linux 原生 systemd 生产部署要点](#方式二linux-原生-systemd-生产部署要点)
- [首次登录与安全加固](#首次登录与安全加固)
- [常用运维命令](#常用运维命令)

---

## 部署方式选型

| 部署方式 | 适用场景 | 耗时 | 自动化程度 |
| --- | --- | --- | --- |
| **Docker Compose 一键部署** (`deploy/quickstart/`) | 新建测试/生产 Master、快速评估、标准化容器交付 | ~3 分钟 | 自动建库、执行迁移 `0001`–`0048`（Schema v48）、建最小权限角色、签发自签名 PKI、启动全套 5 进程 |
| **Linux 原生 systemd 部署** (`deploy/scripts/`) | 已有独立 PG17/Redis7 容器、需与既有企业 CA 或 systemd 定时灾备深度集成的宿主机 | ~15 分钟 | 配合 `master-infra.sh`、`start-master.sh`、`upgrade-master.sh` 分阶段编排与无损升级 |

---

## 环境要求

### Master 宿主机（一键部署）
- **操作系统**：Linux x86_64 / arm64（Ubuntu 22.04+ / Debian 12+ / Rocky / CentOS Stream 9）
- **容器引擎**：Docker Engine `24.0+` 与 Docker Compose v2 插件（`docker compose version`）
- **硬件建议**：最低 2 vCPU / 4 GB 内存 / 20 GB 可用磁盘；生产推荐 4 vCPU / 8 GB 内存 / 50 GB+ SSD
- **开放端口**：
  - `18446/tcp`：Web UI 与 API 原生 HTTPS 入口（支持同端口 HTTP 自动 `308` 跳转 HTTPS）
  - `18443/tcp`（或 `443/tcp`）：Worker 节点出站 mTLS 聚合入口（`edge-router`）
  - **无需开放** `5432`（PG17）与 `6379`（Redis7），二者完全封闭在 `internal: true` 容器内网中

---

## 方式一：3 分钟 Docker Compose 一键部署 Master（推荐）

### 1. 获取源码并进入部署目录

```bash
git clone https://github.com/summer12433/SpiderPro.git
cd SpiderPro/deploy/quickstart
```

### 2. 一键执行安装脚本

```bash
bash install-master.sh
```

`install-master.sh` 与容器内 `entrypoint.py` 会自动完成全部初始化闭环：

1. **环境预检**：检查 `docker`、`docker compose` v2 与 Docker daemon 权限。
2. **生成私密 `.env`（`chmod 600`）**：自动探测宿主机主 IPv4 并使用 `openssl rand -hex 24` 生成高强度随机 `POSTGRES_PASSWORD` 与 `REDIS_PASSWORD`（再次运行会复用既有 `.env`，不会覆盖已有密钥）。
3. **多阶段静态构建**：`Dockerfile` 使用 Go 1.26 以 `CGO_ENABLED=0` 静态编译 `gateway-daemon`、`edge-router`、`project-cache`、`project-install`，运行期基于 `python:3.11-slim` 并降权至非 root 用户 `spiderpro (uid=10001)`。
4. **隔离启动依赖服务**：`postgres:17.11-alpine3.23` 与 `redis:7.4-alpine`（AOF 持久化 + 密码认证）启动在 `spiderpro_internal (internal: true)` 隔离网络，不绑定任何宿主机端口。
5. **幂等迁移与最小权限角色**：`entrypoint.py` 自动执行 `0001`–`0048`（Schema v48）前向迁移，并创建三个非超级用户登录角色（`crawler_management_login`、`crawler_gateway_login`、`crawler_relay_login`）绑定对应 `NOINHERIT` 权限组。
6. **自动签发 PKI 与四项预检**：使用独立最小 `openssl.cnf` 签发自签名根 CA、`manage.crawler.internal`、`worker.crawler.internal` 及包含本机 IP/DNS 的 `public-ui` TLS 证书，依次通过 `management-https`、`worker-artifacts`、`gateway-daemon`、`edge-router` 四项 `--check-config` 预检。
7. **拉起全部 5 个 Master 进程并等待 `/healthz` 就绪**：就绪后自动输出访问 URL 与登录说明（出于安全规范，安装脚本绝不向终端回显密码）。

```text
========================================================================
 SpiderPro Master is READY!
------------------------------------------------------------------------
 Web UI (HTTPS) : https://<HOST_IP>:18446/spiderpro
 Worker mTLS    : <HOST_IP>:18443
 Initial Login  : admin (initial password in the private .env file on first install)
                  Change it in Profile after first login; it is not printed here.
========================================================================
```

---

## 环境变量详解（`.env`）

`deploy/quickstart/.env` 由脚本自动生成，修改后执行 `docker compose up -d` 即可生效：

| 变量名 | 默认值 | 说明 |
| --- | --- | --- |
| `POSTGRES_DB` | `crawler` | PostgreSQL 17 平台账本数据库名 |
| `POSTGRES_USER` | `crawler_admin` | 仅用于初始化与执行迁移的管理员用户名（运行期服务均自动切换为最小权限登录角色） |
| `POSTGRES_PASSWORD` | 自动随机 48 位 Hex | PG17 密码，严禁提交至版本库 |
| `REDIS_PASSWORD` | 自动随机 48 位 Hex | 独立 Redis 7 访问密码 |
| `SPIDERPRO_PUBLIC_HOST` | 自动探测主 IPv4 | 写入自签名 UI TLS 证书 SAN 及 Worker 接入引导包地址，支持逗号分隔多个 IP/域名（如 `192.0.2.10,spiderpro.example.com`） |
| `SPIDERPRO_UI_PORT` | `18446` | 宿主机暴露的 HTTPS Web UI 端口 |
| `SPIDERPRO_EDGE_PORT` | `18443` | 宿主机暴露的 Worker mTLS 端口（独占服务器可设为 `443`） |
| `SPIDERPRO_REQUIRE_AUTH` | `1` | `1` = 强制交互式用户登录（生产推荐）；`0` = 启用内网运维桥接令牌模式 |
| `SPIDERPRO_ALLOWED_HOSTS` | `*` | `*` 允许任意合规 Host 头（支持直连 IP、域名及 Nginx 反代）；生产固定域名可收紧为逗号分隔白名单 |
| `SPIDERPRO_DEFAULT_ADMIN_PASSWORD` | `admin123` | **仅在全新空库首次初始化 `admin` 时生效**；用户改密后重启或升级永不覆盖 |
| `SPIDERPRO_TRUST_DOMAIN` | `crawler.internal` | 内部 mTLS 信任域（`manage.<domain>` / `worker.<domain>`） |
| `SPIDERPRO_ENABLE_LOCAL_WORKER` | `1` | `1` = 默认启动 Master 内置本地 mTLS 工作节点（单机开箱即跑任务）；`0` = 关闭内置节点 |
| `SPIDERPRO_LOCAL_WORKER_ID` | `master-local` | 开启 `SPIDERPRO_ENABLE_LOCAL_WORKER=1` 时内置本地节点的 `worker_id` |
| `GOPROXY` / `PIP_INDEX_URL` | 官方上游默认 | 可选内网构建代理参数，由 `docker-compose.yml` 自动传入 `Dockerfile` 加速 Go / Python 依赖构建 |

---

## 内网与离线镜像加速配置

如目标服务器无法直连 Docker Hub，可在 `.env` 中指定企业私有镜像仓库地址，或提前拉取并重新 `docker tag`：

```dotenv
GO_IMAGE=registry.example.internal/library/golang:1.26-bookworm
PYTHON_IMAGE=registry.example.internal/library/python:3.11-slim
POSTGRES_IMAGE=registry.example.internal/library/postgres:17.11-alpine3.23
REDIS_IMAGE=registry.example.internal/library/redis:7.4-alpine
```

> [!TIP]
> 若构建 Go 模块或 Python 依赖需走内网镜像，直接在 `deploy/quickstart/.env` 中配置 `GOPROXY=https://goproxy.cn,direct` 与 `PIP_INDEX_URL=https://pypi.tuna.tsinghua.edu.cn/simple` 后运行 `docker compose up -d --build` 即可（`docker-compose.yml` 已原生透传给 `Dockerfile` 构建参数）。

---

## 方式二：Linux 原生 systemd 生产部署要点

对于需要原生非 root 进程托管（`/home/crawler-platform-master`）、宿主机独立 systemd 服务拆分与每日定时灾备的生产环境，核心目录规范如下：

- **运行目录**：`/home/crawler-platform-master/`（严格 `0700` 归属专用非 root 用户）
- **配置文件**：`/home/crawler-platform-master/etc/{management,gateway,edge}.json`（`0600`，单硬链接，无符号链接）
- **私密凭据**：`/home/crawler-platform-master/secrets/`（`0700` 目录、`0600` 私钥与 DSN 文件）
- **托管服务单元**：
  - `crawler-platform-master-management-https.service`（`127.0.0.1:18445`）
  - `crawler-platform-master-worker-artifacts.service`（`127.0.0.1:18444`）
  - `crawler-platform-master-gateway.service`（`127.0.0.1:18441`）
  - `crawler-platform-master-edge.service`（`<master-ip>:443`）
  - `crawler-platform-master-public-ui.service`（`0.0.0.0:18446`，通过 `public_ui_proxy.py --require-auth` 或环境变量 `SPIDERPRO_REQUIRE_AUTH=1` 控制强制登录开关）
- **增量热升级**：使用 `deploy/scripts/upgrade-master.sh`（及 `upgrade-worker.sh`），升级前自动备份代码快照、校验 `0001`–`0048` 迁移并经 HTTPS `/healthz` 验活，异常自动回滚。

---

## 首次登录与安全加固

1. 浏览器访问 `https://<MASTER_HOST>:18446/spiderpro`（如访问 `http://...`，系统会自动返回 `308 Permanent Redirect` 升级至 HTTPS；自签名证书首次访问点击信任继续，或通过前置 Nginx 配置受信任 CA 证书）。
2. 在登录门禁输入初始超级管理员账号：**用户名 `admin`** / **密码 `admin123`**。
3. **立即修改密码**：进入左侧菜单 **个人资料 (`settings`) → 修改登录密码**，设置高强度密码（使用 PBKDF2-HMAC-SHA256 120,000 轮随机加盐存储，改密后持久化保存，后续升级永不重置）。
4. **按需创建团队账号**：进入 **权限与审计 (`access`) → 添加用户**，为开发/测试/值班成员分配 `user`（普通操作员）或 `readonly`（只读审计员）角色（超级管理员角色为 `admin`）并限定可见项目与环境。

---

## 常用运维命令

在 `deploy/quickstart/` 目录下执行：

```bash
# 查看各容器健康状态
docker compose ps

# 实时跟踪 Master 全部 5 个进程日志
docker compose logs -f master

# 检查 HTTPS 存活探针
curl -sk https://127.0.0.1:18446/healthz

# 安全停止服务（完整保留 PG17 数据、Redis AOF 与自签名 PKI 卷）
docker compose down

# 更新源码后平滑重建启动（自动保留既有数据库与证书，增量应用新迁移）
docker compose up -d --build

# 彻底清理全部容器与持久化卷（破坏性操作，慎用）
docker compose down -v
```

---

[← 上一页：产品介绍与系统架构](01-introduce.md) | [目录](README.md) | [下一页：监控大盘与系统总览 →](03-dashboard.md)
