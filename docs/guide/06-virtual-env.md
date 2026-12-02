# 虚拟环境管理（Python / Node.js 含分布式）

> **UI 入口**：左侧导航栏 **环境 (`environments`)** | **核心接口**：`GET/POST /api/v1/environments/distributed`、`POST /api/v1/environments/runtimes/{profile_id}/sync-nodes`、`GET/POST /api/v1/environments/runtimes/{profile_id}/packages`、`GET/POST /api/v1/environments/runtimes/{profile_id}/npm-packages`、`POST /api/v1/environments/mirrors/speed-test`、`POST /api/v1/environments/runtimes/{profile_id}/shell` | **预计阅读**：12 分钟

**此页内容**
- [分布式环境架构](#分布式环境架构)
  - [环境分发模式](#环境分发模式)
  - [节点兼容性](#节点兼容性)
  - [智能镜像源管理](#智能镜像源管理)
  - [环境同步与版本控制](#环境同步与版本控制)
- [分布式环境的生产优势](#分布式环境的生产优势)
- [环境创建与管理完整流程](#环境创建与管理完整流程)
  - [1. 盘位探测与环境规划](#1-盘位探测与环境规划)
  - [2. 创建环境配置](#2-创建环境配置)
  - [3. 依赖包管理（pip & npm）](#3-依赖包管理pip--npm)
  - [4. 跨节点同步与远程受控构建](#4-跨节点同步与远程受控构建)
  - [5. 隔离测试环境验证与一键回收](#5-隔离测试环境验证与一键回收)
  - [6. Web Shell 终端与在线代码调试](#6-web-shell-终端与在线代码调试)
- [手动干预处理环境创建](#手动干预处理环境创建)
- [常见问题排障：网络连接与镜像源](#常见问题排障网络连接与镜像源)
- [常见问题排障：权限与安全策略](#常见问题排障权限与安全策略)

---

## 分布式环境架构

SpiderPro 提供了面向多节点集群的 **Python / Node.js 虚拟环境统一管理中心**，支持在 Master 本地与任意 Linux / Windows / Docker 工作节点上集中规划、创建、安装依赖、同步与排障。通过直观的 Web 界面（**环境管理界面 · 创建环境 · 依赖包管理 · 安装日志 · Shell 终端 · 镜像源测速 · 协同权限**），您可以为不同业务爬虫提供完全隔离、可复现的运行时环境。

### 环境分发模式

- **主控集中纳管**：在 Master 统一登记与维护全部虚拟环境元数据（`Runtime Profile`、依赖清单、节点覆盖映射、安装日志与协同范围），支持直接在本机 Worker 安装，也支持批量分发至远端节点。
- **灵活的目标节点选择**：创建环境时可不选远端节点（默认在主控所属本地 Worker 创建），也可多选一个或多个分布式 Worker 节点同步构建。
- **实时构建状态与安装日志监控**：通过 `GET /api/v1/environments/runtimes/{profile_id}/install-logs` 实时查看各节点 `venv` / `pip` / `npm` 构建进度、退出码与完整安装输出。
- **环境自动发现**：支持点击 **自动发现环境**（`POST /api/v1/environments/discover`），扫描并纳管宿主机已有 Conda / venv / NVM 运行时（自动过滤黑名单排除目录）。

### 节点兼容性

- **Linux 节点**：完整支持创建隔离 Python `venv`、Conda 环境及 Node.js 依赖目录，推荐数据路径默认规划于 `/home/<worker-user>/envs/`。
- **Windows 节点**：完整支持在 Windows 工作节点创建独立虚拟环境，配合磁盘探测优先推荐大容量数据盘（如 `D:\spiderpro\envs\`），避免占用系统 `C:` 盘。
- **Docker 跨平台 Worker**：支持在容器持久化卷内按 `MANAGED_ENVS_DIR` 隔离创建与复用环境。
- **Python 解释器版本边界**：主控「Python 版本管理」用于纳管主控机本地多版本解释器；远端分机节点的底层 Python 解释器由该节点在部署或本地安装时提供，创建分布式环境时基于目标节点探测到的解释器建立隔离 `venv`。
- **强隔离保障**：不同业务环境拥有独立 `site-packages` 与 `node_modules`，杜绝 `curl_cffi`、`playwright`、`lxml`、`feapder`、`scrapy` 等版本冲突。

### 智能镜像源管理

在环境页点击 **⚙ 镜像源管理**（`GET/POST /api/v1/environments/mirrors`）：

- 🌐 **多源内置支持**：支持统一管理 PyPI 与 NPM 常用镜像源，包括：
  - 官方 PyPI / NPM 源
  - 阿里云镜像源
  - 清华大学 TUNA 镜像源
  - 中国科学技术大学 USTC 镜像源
  - 华为云镜像源
  - 腾讯云镜像源
- ✏️ **自定义与企业私有源**：支持新增、编辑与删除私有仓库地址（如企业内网 Nexus / Artifactory / devpi / Verdaccio）。
- 📈 **一键测速监控**：点击 **镜像源测速**（`POST /api/v1/environments/mirrors/speed-test`），实测各镜像源连通性与延迟（ms），按真实延迟择优切换。
- 🌍 **节点级适配**：生成 Worker 接入包与远程构建任务时，自动将选定的 `PIP_INDEX_URL` 与 `NPM_CONFIG_REGISTRY` 注入目标节点环境。

### 环境同步与版本控制

- 🔄 **一键跨节点同步**：点击 **🔄 跨节点同步环境**（`POST /api/v1/environments/runtimes/{profile_id}/sync-nodes`），将基准环境的 Python/Node 依赖清单自动同步至新增或落后节点。
- 📦 **增量依赖管理**：在 **📦 分布式环境依赖包管理 (pip & npm)** 弹窗中随时新增、升级或卸载单个依赖包，无需推倒重建整个环境。
- 🏷️ **安装源与缓存生命周期**：通过 `GET/POST /api/v1/environments/install-options` 管理 Miniconda / 虚拟环境安装源、Master 中转推送包（`stage-cache`）与生命周期状态。
- 📊 **节点分布可视化**：顶部「各节点运行环境分布与组件构成双圆形分布图」直观呈现每个节点的环境覆盖数与 Python/Node 组件占比。

---

## 分布式环境的生产优势

### 1. 分布式资源效率
- 🚀 **跨节点并行构建**：依赖编译与大包安装分散在各 Worker 本机执行，避免 Master 单点 CPU/I/O 瓶颈。
- 💾 **智能选盘与空间优化**：结合 **Worker 磁盘探测**（`GET/POST /api/v1/environments/workers/{worker_id}/disks`）自动推荐剩余空间充裕的数据盘（Linux `/home`、Windows `D:`），支持自定义安装路径。
- 🔄 **负载均衡与按需调度**：可将高内存/无头浏览器环境仅部署到专职采集节点，轻量 API 采集环境部署到全集群节点。

### 2. 企业级治理与安全
- 🎯 **单一控制面集中管理**：无需逐台 SSH 登录几十台采集机手工敲 `pip install`。
- 🔒 **环境级 RBAC 隔离**：支持通过 `allowed_environments` 与环境管理员接口（`POST /api/v1/environments/runtimes/{profile_id}/admin`）限定只有授权成员可修改核心生产环境依赖。
- 🛡️ **隔离验证再上线**：支持先在临时隔离虚拟环境中安装验证依赖兼容性，确认无误后再同步至生产环境，验证完一键删除清理不留垃圾。

---

## 环境创建与管理完整流程

### 1. 盘位探测与环境规划
1. **需求分析**：明确爬虫所需解释器类型（Python / Node.js）、关键 C 扩展依赖（如 `curl_cffi`、`cryptography`、`playwright`）及是否需要有头浏览器。
2. **盘位探测**：在 **Miniconda / 虚拟环境安装源与 Worker 盘位目录配置** 面板中，选择目标 Worker 触发磁盘探测，确认目标目录有足够可用空间（建议 `>= 5 GB`）。
3. **节点规划**：确认该环境仅部署在单节点还是跨多节点（如 `worker-linux-01` + `worker-linux-02`）保持一致。

### 2. 创建环境配置
点击 **创建环境**（`POST /api/v1/environments/distributed` 或 `POST /api/v1/environments/runtimes`）：

| 配置字段 | 说明 | 示例 |
| --- | --- | --- |
| **环境标识 (`profile_id`)** | 唯一英文标识，供任务模板与定时任务绑定 | `flight-spider-py311` |
| **名称与描述** | 便于团队识别的中文说明与标签 | `高频协议采集环境 (curl_cffi + feapder)` |
| **运行语言与解释器** | Python（指定目标版本/路径）或 Node.js | `Python 3.11` |
| **初始依赖列表** | `requirements.txt` 风格逐行指定包与版本约束 | `curl_cffi==0.7.4`<br>`feapder==1.8.8` |
| **目标节点分布** | 不选默认本机；可多选多个在线 Worker | `worker-linux-01`, `worker-linux-02` |
| **镜像源选择** | 从镜像源列表选择最快源或企业私有源 | 清华镜像源 / 内网 PyPI |
| **安装目录** | 默认使用 Worker 探测出的推荐盘路径，支持自定义 | `/home/crawler-platform-worker/envs` |

### 3. 依赖包管理（pip & npm）
在任意环境卡片点击 **依赖包管理**：
- **Python 包 (`pip`)**：
  - 查看当前已安装包与版本：`GET /api/v1/environments/runtimes/{profile_id}/packages`
  - 在线安装/升级包：`POST /api/v1/environments/runtimes/{profile_id}/packages`（如 `pydantic>=2.0`、`playwright`）
  - 卸载指定包：`POST /api/v1/environments/runtimes/{profile_id}/packages/{package_name}/delete`
- **Node.js 包 (`npm`)**：
  - 查看已安装依赖：`GET /api/v1/environments/runtimes/{profile_id}/npm-packages`
  - 在线安装：`POST /api/v1/environments/runtimes/{profile_id}/npm-packages`（如 `cheerio`、`playwright`、`crypto-js`）
  - 卸载依赖：`POST /api/v1/environments/runtimes/{profile_id}/npm-packages/delete`

### 4. 跨节点同步与远程受控构建
- **跨节点同步**：点击 **🔄 跨节点同步环境**，勾选需要补齐或对齐的节点，Master 下发受控构建任务并记录至 **Worker 远程受控构建流水**。
- **远程受控构建（Provision）**：可通过 `POST /api/v1/environments/runtimes/{profile_id}/provision` 触发远端节点按声明规范初始化或修复环境，并调用 `POST /api/v1/environments/runtimes/{profile_id}/probe` 复核解释器版本与包健康态。

### 5. 隔离测试环境验证与一键回收
当需要测试高风险新包或大版本升级（如升级 `playwright` / `scrapy`）而不影响线上稳定环境时：
1. 在 **隔离测试虚拟环境安装验证与一键删除清理** 面板创建一个临时验证环境；
2. 安装待测依赖并执行探针/试跑脚本，观察结果流水；
3. 验证完毕后点击 **一键清理回收**（`POST /api/v1/environments/install-options/{option_id}/lifecycle`），彻底释放磁盘空间。

### 6. Web Shell 终端与在线代码调试
- **受控 Shell 终端**（`POST /api/v1/environments/runtimes/{profile_id}/shell`）：点击环境卡片的 **Shell 终端** 按钮，直接在已激活该虚拟环境的上下文中执行诊断命令（如 `python -V`、`pip list`、`pip check`），实时返回标准输出与退出码。
- **在线代码片段调试**（`POST /api/v1/environments/runtimes/{profile_id}/debug-code`）：直接贴入简短 Python/Node 验证代码（如测试目标站 TLS 握手或校验某三方库导入），在指定环境中快速执行并查看结果，无需打包整个项目。

---

## 手动干预处理环境创建

当遇到复杂原生 C/Rust 编译依赖（如需要系统级 `gcc` / `libxml2-dev` / 离线 wheel）需要手动介入时，可按节点形态直接操作：

### Master 容器环境处理（Docker Compose 部署）
```bash
# 进入 Master 容器（默认以非 root spiderpro 用户运行）
docker compose exec master /bin/bash

# 检查内置虚拟环境或数据卷目录
ls -la /data
```

### Linux 原生 Worker 节点处理
```bash
# 切换至 Worker 运行用户并进入受控环境目录
cd /home/crawler-platform-worker/envs/<your-env-name>

# 激活虚拟环境并手工排查/安装依赖
source bin/activate
pip install --no-cache-dir <package-name>
pip check
```

### Windows 原生 Worker 节点处理
```powershell
# 进入目标数据盘虚拟环境目录
cd D:\spiderpro\envs\<your-env-name>

# 激活虚拟环境并安装依赖
.\Scripts\Activate.ps1
pip install <package-name>
```

---

## 常见问题排障：网络连接与镜像源

#### 1. 镜像源切换与测速
- **优先一键测速**：进入 **⚙ 镜像源管理 → 测速**，排查默认源是否因地域/出口策略超时。
- **企业私有源**：内网无外网机器请配置企业内网 PyPI/NPM 镜像地址（如 `http://pypi.internal/simple`），避免请求公网 `pypi.org` 超时。

#### 2. 代理配置
- 若节点需经企业 HTTP/HTTPS 出口代理拉取依赖包，请在 Worker 节点服务环境或全局环境变量中配置 `HTTP_PROXY` / `HTTPS_PROXY` / `NO_PROXY`（务必将 Master 内网地址与 `127.0.0.1` 加入 `NO_PROXY`）。

#### 3. 离线缓存与 Master 中转推送
- 对于完全断网的隔离 Worker，可使用 **安装源与 Master 中转推送 (`stage-cache`)**（`POST /api/v1/environments/install-options/{option_id}/stage-cache`）先将离线包/安装源缓存至 Master，再由 Master 受控中转分发至目标 Worker 节点。

---

## 常见问题排障：权限与安全策略

#### 1. 节点用户与目录权限
- **Linux 非 root 最小权限**：Worker 服务默认以专用非 root 账户运行，确保自定义虚拟环境目录归属该账户且具备 `0700` / `0750` 读写权限（切勿使用 `root` 创建后再交给普通 Worker 用户运行，否则会报 `PermissionError`）。
- **Windows ACL 与长路径**：如安装路径嵌套过深触发 Windows 260 字符路径限制，建议缩短安装根目录（如 `D:\sp\envs`）并开启系统 `LongPathsEnabled`。

#### 2. 系统依赖与安全软件白名单
- **编译型 Wheel 缺失**：优先使用带预编译 binary wheel 的包版本（例如 `psycopg[binary]`、`lxml` 二进制轮子），减少对宿主机 `gcc` / `Visual Studio Build Tools` 的依赖。
- **防火墙与杀软放行**：Worker 出站仅需放行到 Master Edge 端口（`:443` / `:18443`）及所选 PyPI/NPM 镜像源端口；Windows 节点如遇杀毒软件拦截虚拟环境内 `python.exe` 或 `playwright` 浏览器驱动，请将 `envs\` 目录加入企业终端白名单。

---

[← 上一页：项目管理与不可变版本发布](05-projects.md) | [目录](README.md) | [下一页：Python 版本、Runtime 与浏览器 Profile →](07-python-browser.md)
