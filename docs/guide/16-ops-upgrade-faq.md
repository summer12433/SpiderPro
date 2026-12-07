# 系统设置、灾备演练、升级维护与 FAQ

> **UI 入口**：左侧导航栏 **个人资料 / 系统设置 (`settings`)** | **核心脚本**：`deploy/scripts/{pg_backup_daily.py,pg_restore_drill.py,nightly_run_audit.py,rotate_worker_mtls_cert.py,upgrade-master.sh,upgrade-worker.sh}` | **预计阅读**：12 分钟

**此页内容**
- [系统设置与全局环境变量](#系统设置与全局环境变量)
- [平台健康水位与组件版本/回滚台账](#平台健康水位与组件版本回滚台账)
- [PostgreSQL 17 每日自动备份](#postgresql-17-每日自动备份)
- [每周独立隔离 PG17 全量恢复演练](#每周独立隔离-pg17-全量恢复演练)
- [全集群一键就绪审计 CLI](#全集群一键就绪审计-cli)
- [增量热升级与安全回滚](#增量热升级与安全回滚)
- [常见问题与排障手册（FAQ）](#常见问题与排障手册faq)

---

## 系统设置与全局环境变量

在 **个人资料 / 系统设置 (`settings`)** 页（`GET /api/v1/settings`），平台管理员可集中维护以下全局配置：

- **修改登录密码**（`POST /api/v1/users/me/password`）：所有登录用户均可随时自助更新个人密码。
- **全局环境变量 (`env-var`)**（`GET/POST /api/v1/settings/env-vars`、`POST /api/v1/settings/env-vars/{var_name}/delete`）：集中维护供受控任务/工作流引用的全局非敏感或加密配置项（变量名遵循 `[A-Z][A-Z0-9_]{0,63}` 规范），避免在几十个爬虫代码中硬编码重复参数。
- **任务日志保留与自动清理**：配置日志保留天数并按需触发 `POST /api/v1/logs/cleanup`。
- **LocalFS 存储水位与过期清理**：实时观测主控存储占用并触发 `POST /api/v1/files/purge-expired`。
- **系统维护 → 更新**：主数字是正在运行的主控管理端版本（`current_version`）；「完整安装包」是本机整包 `VERSION`（`bundle_version`，缺失时显示「未记录」）。管理端独立热更新不会改写完整包基线，两者不同不等于 Worker 已升级。
- `GET /api/v1/settings/update-status` 只读本地构建及上次查询结果。仓库框填写 GitHub 更新来源，不填则沿用已配置来源或官方仓库。点击检查（`POST /api/v1/settings/check-update`）只查询并记录发布信息；仅存在比管理端更新的发布版时显示可复制命令，不自动安装。

---

## 平台健康水位与组件版本/回滚台账

系统设置页内建四大生产运维视图，无需登录服务器终端即可掌握灾备与升级状态：

1. **平台健康与账本容量水位**：实时查看 PG17 核心账本大小、各核心表行数与 Schema 迁移版本（当前 `v48`）。
2. **Worker mTLS 证书生命周期清单**：列出所有节点证书有效期与临期倒计时，配合证书轮换工具防过期断联。
3. **备份恢复与容量核验检查点台账**（`POST /api/v1/settings/checkpoints`）：完整记录每日 `BACKUP_MANIFEST` 与每周 `RECOVERY_DRILL` 核验结果、摘要与耗时。
4. **Agent 与平台组件版本 / 回滚台账**（`POST /api/v1/settings/releases`、`POST /api/v1/settings/releases/{release_id}/stage`）：跟踪各阶段发布记录与分批灰度状态。

---

## PostgreSQL 17 每日自动备份

`deploy/scripts/pg_backup_daily.py` 提供生产级 PG17 自动备份、完整性验证、轮转保留与检查点登记闭环：

```bash
python deploy/scripts/pg_backup_daily.py \
  --container crawler-pg17 \
  --db-user crawler_admin \
  --db-name crawler \
  --backup-dir /var/backups/spiderpro/pg \
  --keep-count 14 \
  --api-base https://127.0.0.1:18445 \
  --token-file /home/crawler-platform-master/secrets/management/operator.token
```

**自动化保障步骤**：
1. 在 PG17 容器内执行自定义压缩格式 `pg_dump -Fc` 并原子落盘；
2. 立即执行 `pg_restore --list` 校验归档 TOC 目录完整可读，防止产生损坏空包；
3. 生成 `.sha256` 校验伴随文件；
4. 按 `--keep-count 14` 自动轮转清理过期历史备份；
5. 自动向主控登记 `BACKUP_MANIFEST` 检查点，在 Web UI 设置页与晨报中可见。

---

## 每周独立隔离 PG17 全量恢复演练

“没有演练过的备份等于没有备份。”`deploy/scripts/pg_restore_drill.py` 专为每周全自动无人值守演练设计：

```bash
python deploy/scripts/pg_restore_drill.py \
  --backup-dir /var/backups/spiderpro/pg \
  --min-schema-version 48 \
  --api-base https://127.0.0.1:18445 \
  --token-file /home/crawler-platform-master/secrets/management/operator.token
```

**全隔离零风险演练流程**：
1. 自动选取最新 `.dump` 备份，先核对 `.sha256` 伴随文件（任何字节篡改立即失败中止）；
2. 启动一个 **`--network none` 完全断网、零宿主机端口暴露** 的临时 `postgres:17` 容器，以只读方式挂载目标备份（`:ro`）；
3. 执行真实全量 `pg_restore`，逐项校验 `crawler_meta.schema_migrations` 版本 `>= --min-schema-version` 以及 8 张核心业务表可正常查询；
4. 无论演练成功还是失败，均在 `finally:` 中强制执行 `docker rm -f` 彻底销毁临时容器不留残留；
5. 演练通过后自动向主控登记 `RECOVERY_DRILL` 检查点（含恢复耗时、校验表行数与备份摘要）。

---

## 全集群一键就绪审计 CLI

`deploy/scripts/nightly_run_audit.py` 支持 **远程交互会话登录**（适用于外部运维机直连开启强制登录的 `:18446`）与 **本机回环令牌**（适用于 Master 宿主机无人值守定时晨报）两种模式：

```bash
# 方式 A：从外部运维机针对强制登录端点做远程只读审计（结束后自动 logout 吊销临时会话）
SPIDERPRO_AUDIT_PASSWORD='<your-password>' \
  python deploy/scripts/nightly_run_audit.py \
    --base-url https://<MASTER_HOST>:18446 \
    --username admin \
    --format text

# 方式 B：在 Master 本机回环免交互运行，并在发现问题时推送企微告警
python deploy/scripts/nightly_run_audit.py \
  --base-url https://127.0.0.1:18445 \
  --token-file /home/crawler-platform-master/secrets/management/operator.token \
  --notify-wecom \
  --only-on-issue
```

常用参数：`--format text|json`、`--strict-tls`（开启严格 CA 校验，可配合 `--ca-cert`）、`--sni-host`、`--notify-wecom`（支持 `--container`/`--db-user`/`--db-name`）、`--only-on-issue`。报告状态分级为 `READY` / `WARN` / `CRITICAL`：退出码 `0` 表示 `READY` 或 `WARN`，`2` 表示存在 `CRITICAL` 严重异常，`1` 表示请求或执行错误，可直接集成至 Prometheus / Zabbix / CI 巡检流水线。

---

## 增量热升级与安全回滚

### 1. Docker Compose 一键部署升级
```bash
cd deploy/quickstart
git pull
docker compose up -d --build
```
持久化卷 `spiderpro_pgdata`、`spiderpro_redisdata` 与 `spiderpro_masterdata` 自动保留，`entrypoint.py` 会幂等执行新增的前向 SQL 迁移，既有 `admin` 改密与自签名 CA/证书完全保留。

### 2. 原生 Linux systemd 增量部署
使用 `deploy/scripts/upgrade-master.sh`：
- `--dry-run`：仅拉取/校验目标发布源码包结构与全部 SQL 迁移 SHA-256 完整性，不改动现网文件；
- 正式执行（`sudo bash deploy/scripts/upgrade-master.sh`）：自动备份当前主控代码与配置快照、按需应用前向 SQL 迁移、平滑重启服务并经原生 HTTPS `/healthz` 验活，失败自动回滚。

---

## 常见问题与排障手册（FAQ）

### Q1. 首次部署打开 Web UI 提示“您的连接不是私密连接”？
默认部署使用自动签发的自签名 TLS 证书保护传输安全，浏览器初次访问提示自签名警告属正常现象，点击“高级 → 继续前往”即可。若需消除警告，可将前置 Nginx/企业网关签发的受信任 CA 证书替换至 `public-ui` 证书路径或通过 HTTPS 反向代理转发至 `https://127.0.0.1:18446`。

### Q2. 访问 Web UI 返回 `403 {"code":"LOCAL_BRIDGE_REQUEST_REJECTED"}`？
系 `public_ui_proxy.py` 的 Host 白名单校验拦截了未登记的域名或代理 Host 头。
- 一键 Docker 部署已默认设置 `SPIDERPRO_ALLOWED_HOSTS=*`（允许所有合法格式 Host 头，仍严格拒绝非法注入字符）；
- 原生部署请在环境变量中配置 `SPIDERPRO_ALLOWED_HOSTS=spiderpro.example.com,192.0.2.10`（或 `*`）并重启 `public-ui`。

### Q3. 初始密码是多少？修改密码后升级会被重置吗？
全新空库首次启动自动创建超级管理员 **`admin`** / **`admin123`**（可在首次启动前通过 `SPIDERPRO_DEFAULT_ADMIN_PASSWORD` 覆盖）。一旦您在「个人资料 → 修改登录密码」修改过密码，后续任何重启、容器重建或版本升级都**绝不会**重置您的密码。

### Q4. 为什么我的 Docker 部署在内网构建失败，提示拉取镜像超时？
内网宿主机无法直连 Docker Hub 或上游包源。请编辑 `deploy/quickstart/.env`，取消注释并指向企业内网镜像仓与构建代理：
`GO_IMAGE`、`PYTHON_IMAGE`、`POSTGRES_IMAGE`、`REDIS_IMAGE`、`GOPROXY`、`PIP_INDEX_URL`，然后重新运行 `docker compose up -d --build`。

### Q5. 爬虫执行超过 1 小时会被误杀吗？
不会。SpiderPro 支持单任务最长 **`86400` 秒（24 小时）** 超时，且 `gateway-daemon` 每 30 秒通过最小权限函数 `crawler.find_leases_needing_renewal()` 自动为运行中的健康任务续租。只需在创建/编辑任务时把 `timeout_sec` 设得大于实际预计耗时即可。

### Q6. 为什么目标站点本身“无数据/已下架”被算成失败并触发了告警？
未接入结构化遥测时，所有非预期提示容易混淆。请引入零依赖 [sdk/spiderpro_telemetry.py](../../sdk/spiderpro_telemetry.py)（或输出标准 `SPIDERPRO-EVENT` JSON 行），对业务正常空结果调用 `rep.record_empty(...)`、仅对真实网络/反爬/解析错误调用 `rep.record_tech_failure(...)`，平台即可精准分离业务空结果与技术故障。

### Q7. 如何配置全量失败极少数项时的自动补采？
1. 在脚本中同时支持全量运行与断点续采（例如 `--resume` 仅读取 `checkpoints/<project>/failed.txt` 补跑）；
2. 在任务编辑页分别填写主运行命令与「自动补采命令」；
3. 主跑结束若技术失败 `> 0` 且请求健康率 `>= 80%`，巡检会自动幂等触发一次补采；也可在任务卡片随时点击 `🔄 补采` 手动触发。

### Q8. 爬虫高频打印大量日志会不会把任务杀掉或把磁盘打满？
- **不会误杀任务**：实时日志流达到配额上限后 Worker 会优雅静默远端流传输并写入事件提示，爬虫进程继续正常运行至自然结束；
- **不会打满磁盘**：Worker 内置 `project_pruner` 自动收敛历史 `attempt-*` 目录并硬保护 `checkpoints/`；主控端支持日志自动清理与过期文件清理。

### Q9. Git 检出或从 Windows 复制 SQL 迁移文件后报 `MIGRATION_CHECKSUM_MISMATCH`？
PostgreSQL 前向迁移 `migrations/0001`–`0048`（Schema v48）按冻结原始字节计算 SHA-256 校验和。项目根目录已配置 `.gitattributes`（`migrations/*.sql -text`）禁止 Git 修改迁移文件的换行符；如手工编辑工具意外改写了换行符，请使用 `git checkout -- migrations/` 恢复原始冻结字节。

### Q10. 为什么 Worker 节点连不上 Master，或者提示证书过期？
1. 检查 Worker 到 Master 的出站端口（`:443` 或 `:18443`）网络与防火墙是否放通；
2. 在 Master 执行 `python deploy/scripts/rotate_worker_mtls_cert.py --mode audit` 检查该节点证书是否已过期或被吊销；
3. 证书临期或过期时使用 `--mode rotate`（本机）或 `--mode sign-csr`（远端零信任）签发新 365 天证书。

### Q11. Windows 节点跑有头浏览器爬虫为什么提示无会话或拒绝执行？
SpiderPro 严格遵守“有头任务依赖宿主机已有交互式登录桌面会话，绝不自动登录或注销系统”的安全边界。请确认 Windows Worker 宿主机已保持交互式桌面登录，且 Browser Profile 的 `labels` 包含 `"interactive"`，浏览器 CDP 仅绑定 `127.0.0.1`。

### Q12. 开发与贡献代码时如何运行全套本地自动化测试？
在仓库根目录分别执行 Python、Go、Node 三套测试（与 `.github/workflows/ci.yml` 保持 100% 一致）：
```bash
PYTHONPATH=src python -m unittest discover -s tests -p "test_*.py"
go test ./gateway/... ./worker/...
node --test tests/management_ui_behavior.cjs
```

---

[← 上一页：多用户认证、RBAC 权限与安全审计](15-access-audit.md) | [返回文档中心总目录](README.md)
