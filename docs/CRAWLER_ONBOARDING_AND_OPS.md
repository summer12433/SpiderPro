# SpiderPro 业务爬虫接入与生产运维手册

## 1. 5 分钟接入一个新业务爬虫

1. **上传或绑定项目仓库**
   - 在 SpiderPro「项目」页点击 **上传项目 ZIP** 或 **Git 仓库接入**（支持周期自动拉取；代码发布后将自动签发部署授权并同步关联定时任务版本）。
2. **准备隔离托管 Python/Node 环境**
   - 在「环境」页创建托管虚拟环境（如 `my-spider-py311`），勾选目标 Worker 节点（如 `worker-01` / `worker-02`），填入 `requirements` 依赖即可在远端自动建 venv 并安装依赖。
3. **接入结构化遥测（可选但强烈推荐）**
   - 将 [sdk/spiderpro_telemetry.py](../sdk/spiderpro_telemetry.py) 放入项目，通过 `SpiderProReporter` 输出标准进度/成功率/业务空结果/技术异常与入库日志：
     ```python
     from spiderpro_telemetry import SpiderProReporter

     rep = SpiderProReporter(total_tasks=len(jobs), target_label="my-spider")
     rep.start()
     for job in jobs:
         # 成功: rep.record_success(job.id, items=len(rows))
         # 业务无数据: rep.record_empty(job.id, reason="目标页面暂无数据")
         # 网络/解析失败: rep.record_tech_failure(job.id, reason="网络请求失败: timeout")
         pass
     rep.record_stored(records=saved_count, payload_bytes=body_bytes)
     rep.finish()
     ```
   - 接入后总览页、任务卡片与指标页将自动展示 2.5s 实时进度条、有数据命中率、请求健康率、入库量与吞吐趋势图。
4. **配置持久化断点与自动补采**
   - 将爬虫断点文件写入宿主机持久化目录 `/home/crawler-platform-worker/runs/checkpoints/<project>/`（受 Worker 清理器严格保护，绝不会被 `attempt-*` 清理器回收）。
   - 在「任务 → 创建/编辑任务」填写主命令（含 `--fresh`）与「自动补采命令」（含 `--no-fresh`）；全量跑批出现局部偶发超时（健康率 `>= 80%`）时巡检将自动幂等派发一次补采，也可在任务卡片点击 **`🔄 补采`** 手动触发。
   - 定时任务支持最长 `86400s`（24 小时）超时，Gateway 每 30 秒自动续约活跃租约。

## 2. 团队上线安全操作

1. **初始管理员账号与团队强制登录**
   - 任意新部署环境首次启动时会自动初始化默认超级管理员账号：用户名 **`admin`**、初始密码 **`admin123`**（PBKDF2-HMAC-SHA256 120,000 轮加盐存储；后续可在「个人中心 → 修改密码」自主修改，改密后重启或升级绝不重置）。
   - 登录 `https://<MASTER_IP>:18446/spiderpro` →「系统 → 用户管理」可为团队成员创建限定 `allowed_projects` / `allowed_environments` 的 `user`（操作员）或 `readonly`（只读）账号。
   - 强制登录开关默认开启（`SPIDERPRO_REQUIRE_AUTH=1` / `public_ui_proxy.py --require-auth`）：
     - **Docker Quickstart**：在 `deploy/quickstart/.env` 设置 `SPIDERPRO_REQUIRE_AUTH=1`（或 `0` 切换桥接模式）后执行 `docker compose up -d`。
     - **Linux 原生 systemd**：在 `crawler-platform-master-public-ui.service` 单元配置 `--require-auth` 或 `Environment=SPIDERPRO_REQUIRE_AUTH=1` 后执行 `systemctl daemon-reload && systemctl restart crawler-platform-master-public-ui.service`。

## 3. 生产日常运维命令（Master 节点）

| 运维场景 | 命令 | 说明 |
|---|---|---|
| 一键集群就绪/夜跑审计 | `python3 deploy/scripts/nightly_run_audit.py --base-url https://127.0.0.1:18445 --token-file /home/crawler-platform-master/secrets/management/operator.token --format text` | 核验节点在线、磁盘水位、证书剩余天数、PG Schema/备份/演练检查点与 Cron 状态；加 `--notify-wecom` 推送企微晨报 |
| 手动触发 PG17 备份 | `python3 deploy/scripts/pg_backup_daily.py` | 每日 `03:30 CST` 自动运行，保留 14 份并注册 `BACKUP_MANIFEST` |
| 独立隔离 PG17 恢复演练 | `python3 deploy/scripts/pg_restore_drill.py --min-schema-version 48` | 每周日 `04:30 CST` 自动运行，`--network none` 零端口临时容器全量 `pg_restore` 并注册 `RECOVERY_DRILL` |
| 审计全群 Worker 证书 | `python3 deploy/scripts/rotate_worker_mtls_cert.py --mode audit` | 基于 `worker_presence` 精准核查各节点真实握手证书剩余天数与死节点残留证书 |
| 本机 Worker 证书 365 天轮换 | `python3 deploy/scripts/rotate_worker_mtls_cert.py --mode rotate --worker-id <local-worker-id> --days 365 --install-local --revoke-old --apply` | 先写库重叠再切流，校验失败自动回滚 |
| 远端 Worker 零信任 CSR 签发 | `python3 deploy/scripts/rotate_worker_mtls_cert.py --mode sign-csr --worker-id <wid> --csr-file worker.csr --out-cert worker.pem --days 365 --apply` | 私钥全程留在远端 Worker 本地，仅回传公钥 CSR 签发 |
| 清理已禁用测试节点残留证书 | `python3 deploy/scripts/rotate_worker_mtls_cert.py --mode revoke-stale --worker-ids <wid1,wid2> --apply` | 强拒绝吊销任何 `ACTIVE` 或在线握手证书 |

## 4. Worker 只读项目缓存边界与启动前拒绝排查

1. **禁止直接在 Worker 只读缓存目录内手工运行脚本**
   - Worker 本地发布缓存 `/home/crawler-platform-worker/projects/versions/<archive_sha256>/files/` 为**只读内容寻址镜像**；每次平台调度执行前，`worker-agent` 都会按 `manifest.json` 严格校验目录内所有文件数量、路径与 SHA-256，校验通过后再将受信任字节复制到隔离工作区 `/home/crawler-platform-worker/runs/attempt-<uuid>/` 运行。
   - **切勿**在 `projects/versions/<sha>/files/` 内直接执行 `python main.py`、写入日志/断点或手工修改文件：Python 生成的 `__pycache__/*.pyc`、爬虫写出的 `output/` 等任何未在 `manifest.json` 登记的文件，都会触发完整性校验拦截（`WORKER_PROJECT_CONTENT_INVALID`），导致后续平台调度在启动子进程前即秒级返回 `FAILED`（且任务 stdout/stderr 为空）。
2. **安全调试方式**
   - 优先通过 SpiderPro Web UI「项目 → 代码编辑 / 调试运行」或直接触发任务/补采执行；
   - 如确需在 Worker 宿主机手工调试，请先将目录复制到 `/tmp/debug-<project>/` 再运行，或至少带上 `python -B` / `PYTHONDONTWRITEBYTECODE=1` 并将输出目录指向 `/tmp`。
3. **启动前秒败（空日志）快速定位与恢复**
   - 在目标 Worker 节点查询脱敏后的启动拒绝错误码（不含路径与敏感载荷）：
     ```bash
     journalctl -u crawler-platform-worker-worker.service -n 80 --no-pager | grep -E "WORKER_AGENT_(PREPARE|PRESTART)_REJECTED"
     ```
   - 常见稳定错误码与处置：
     - `WORKER_PROJECT_CONTENT_INVALID`：只读缓存目录存在多余文件（如 `__pycache__/`、`output/`）或被手工改写；清理未在 `manifest.json` 列出的文件/目录，或在平台重新发布一个新版本即可恢复；
     - `WORKER_PROJECT_VERSION_UNAVAILABLE`：节点尚未拉取到目标项目版本，核查 `journalctl` 中 `WORKER_PROJECT_SYNC_ERROR` 或在项目页重新下发部署；
     - `WORKER_PROJECT_ENTRY_FILE_REQUIRED` / `WORKER_PROJECT_ENTRY_UNVERIFIED`：任务命令使用了内联 `-c` 或入口脚本不在 `manifest.json` 中；
     - `WORKER_RUNTIME_NOT_ALLOWED`：任务解释器不在 Worker 托管运行时目录或允许列表中。
