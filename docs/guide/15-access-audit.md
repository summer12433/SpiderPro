# 多用户认证、RBAC 权限与安全审计

> **UI 入口**：左侧导航栏 **权限与审计 (`access`)**、**审计记录 (`audit`)** 与 **个人资料 (`settings`)** | **核心接口**：`POST /api/v1/users/login`、`POST /api/v1/users/logout`、`POST /api/v1/users/me/password`、`GET/POST /api/v1/users`、`GET/POST /api/v1/access/policies`、`POST /api/v1/access/check`、`GET /api/v1/audit/unified`、`POST /api/v1/audit/export` | **预计阅读**：10 分钟

**此页内容**
- [传输安全与强制登录门禁](#传输安全与强制登录门禁)
- [统一初始管理员引导与改密持久化](#统一初始管理员引导与改密持久化)
- [三大用户组与项目/环境级 RBAC 隔离](#三大用户组与项目环境级-rbac-隔离)
- [权限策略配置、实测校验与凭据轮换](#权限策略配置实测校验与凭据轮换)
- [全模块防篡改审计账本与导出](#全模块防篡改审计账本与导出)
- [P4 审计防写爆去重机制](#p4-审计防写爆去重机制)

---

## 传输安全与强制登录门禁

SpiderPro 将 Web UI 的网络安全与认证边界下沉到最前端入口 `public_ui_proxy.py`：

- **原生 TLS 1.2 / 1.3 HTTPS**：直接提供加密通信，响应头强制下发 `Strict-Transport-Security`（HSTS）、`X-Frame-Options: DENY`、`X-Content-Type-Options: nosniff`、`Referrer-Policy: no-referrer` 与 `Cache-Control: no-store`。
- **同端口 HTTP → HTTPS `308` 自动升级**：若用户误输入 `http://<host>:18446/spiderpro`，代理在读取首字节非 TLS 握手（`0x16`）时**不接收任何凭据**，立即返回 `HTTP/1.1 308 Permanent Redirect` 跳转至 HTTPS 地址。
- **强制登录模式（`SPIDERPRO_REQUIRE_AUTH=1`，生产与一键部署默认开启）**：
  - 浏览器访问 `/spiderpro` 仅展示全屏登录门禁，未登录访问任意 `/api/v1/*` 接口统一返回 `401 Unauthorized`；
  - 禁用自动桥接恢复接口 `POST /api/v1/users/bridge-resume`（固定返回 `403`）；
  - 登录接口内置 **5 次连续失败速率限制**，防止暴力猜解；
  - HTTPS 登录默认勾选 **在此设备记住登录 7 天**：自本次认证起固定 7×24 小时，刷新、同一浏览器配置重新打开，或管理端重启/同库升级，不需要重复输入。公用设备取消勾选，此时只发浏览器会话 Cookie，服务器最多保留 12 小时（使用浏览器「恢复上次会话」时需主动退出）。
  - 浏览器仅接收随机 `HttpOnly; SameSite=Lax; Secure` Cookie；服务端按哈希、过期及撤销记录验证。不会用密码或身份令牌写入 localStorage，浏览器密码管理器的自动填充独立于此设置。退出只撤销本次会话；改密、管理员重置密码或删除/停用账号，已有会话立即失效。清理站点 Cookie、切换域名或无痕窗口也需重新登录。
- **Host / Origin 与跨站防护**：严格校验单 `Host` 头与 `Origin` / `Sec-Fetch-Site: cross-site`，杜绝 DNS Rebinding 与 CSRF 攻击。

---

## 统一初始管理员引导与改密持久化

为确保任何人无论通过一键容器部署还是原生 systemd 全新部署都能开箱登录且不产生弱口令回归，SpiderPro 内置了幂等初始化函数 `ensure_default_admin_user()`：

1. **全新空库自动引导**：主控服务首次启动或新库首次收到 `admin` 登录请求时，自动创建超级管理员 **`admin`**，默认初始密码为 **`admin123`**（亦可通过部署环境变量 `SPIDERPRO_DEFAULT_ADMIN_PASSWORD` 在首次初始化前自定义）。
2. **强哈希加盐存储**：所有用户口令均使用 **PBKDF2-HMAC-SHA256（120,000 轮 + 随机盐）** 持久化写入 PostgreSQL，永不落盘明文口令。
3. **改密后永久保留**：用户在 **个人资料 (`settings`) → 修改登录密码**（`POST /api/v1/users/me/password`）修改密码后，账本中即存在 `admin` 修订历史——**此后无论容器重建、服务重启还是版本升级，引导逻辑严格空操作，绝不会把密码重置回 `admin123`**。

---

## 三大用户组与项目/环境级 RBAC 隔离

在 **权限与审计 (`access`)** 页面，点击三大用户组卡片可快速按模板创建或分配成员（`POST /api/v1/users`、`POST /api/v1/users/{username}/update`、`POST /api/v1/users/{username}/delete`）：

| 用户组 | 角色标识 | 权限能力范围 | 典型适用人员 |
| --- | --- | --- | --- |
| **👑 超级管理员组** | `admin` | 全平台只读与写操作、用户管理、权限策略、凭据轮换、系统设置、灾备与升级 | 平台负责人、核心运维 |
| **🛠️ 运维操作员组** | `user` / `operator` | 发布项目版本、触发/停止任务、管理定时计划与虚拟环境、确认告警；可进一步受 `allowed_projects` 与 `allowed_environments` 约束 | 业务爬虫研发、日常值班工程师 |
| **👁️ 只读观察员组** | `readonly` / `viewer` | 查看大盘、任务状态、日志正文、采集指标与审计报表，**禁止一切写操作与配置变更** | 产品经理、数据分析师、审计员 |

### 细粒度资源范围隔离
为 `user` / `readonly` 账号配置以下字段即可实现多业务线租户级隔离：
- **`allowed_projects`**：仅允许查看与操作指定项目 ID 列表（如 `["ecommerce-crawler", "news-archive"]`）；
- **`allowed_environments`**：仅允许使用或管理指定虚拟环境 Profile；
- **`allowed_paths`**：按需收紧可访问的导航页面模块。

---

## 权限策略配置、实测校验与凭据轮换

1. **持久化权限策略**（`GET/POST /api/v1/access/policies`、`POST /api/v1/access/policies/{policy_id}/state`）：支持定义细粒度角色/动作/资源访问规则并随时启停。
2. **权限模拟校验器**（`POST /api/v1/access/check`）：在 **分配用户权限 / 测试用户权限** 面板输入某主体、动作与目标资源，实时验证当前生效规则会“放行”还是“拒绝”，避免权限误配。
3. **主体凭据轮换与租户绑定**（`POST /api/v1/access/credentials/rotate`）：针对自动化脚本或回环运维持有的 Bearer Token，支持在线轮换并完整记录至 **主体凭据轮换与租户绑定台账**。

---

## 全模块防篡改审计账本与导出

SpiderPro 的审计体系建立在 PostgreSQL 17 只追加（Append-Only）数据表之上，并在 **审计记录 (`audit`)** 与 **权限与审计 (`access`)** 页提供双重视角检索：

- **全模块联合审计检索**（`GET /api/v1/audit/unified`）：聚合项目发布、部署授权、任务派发/取消、定时触发、环境变更、告警确认、用户增删改密、证书轮换与备份检查点全链路流水，顶部双圆图直观呈现各模块事件占比与操作主体分布。
- **Worker 与派发核心审计流水**（`GET /api/v1/audit`）：专查底层 `crawler.audit_events`（Worker mTLS 握手、证书状态变更、任务受理与终态裁决）。
- **签名审计导出**（`POST /api/v1/audit/export`）：支持按时间窗与模块导出带完整性摘要的审计报告，满足企业合规审查与事后追责需求。

---

## P4 审计防写爆去重机制

为兼顾“完整合规追溯”与“数据库长年不膨胀”，平台在两处高频轮询路径内置了确定性去重治理：
- **Go Gateway 身份刷新去重**：`gateway/postgres/backend.go` 每 5 秒刷新活跃 Worker 与证书指纹快照时，仅在首次启动或真实发生节点/证书增删改且事务提交后写入 `worker.identity.snapshot_refreshed`，常态无变更轮询零冗余写入（消除日均 17,000+ 行空刷）。
- **Python 后台巡检去重**：`DAEMON_AUTO` 无人值守巡检在无到期计划、无过期租约、无授权续期、无工作流触发的空扫周期跳过写入无动作行，真实动作与手工 API 调用仍 100% 审计落库。

---

[← 上一页：AI 运维副驾驶与机器人配置](14-ai-assistant.md) | [目录](README.md) | [下一页：系统设置、灾备演练、升级维护与 FAQ →](16-ops-upgrade-faq.md)
