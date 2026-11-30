# 项目管理与不可变版本发布

> **UI 入口**：左侧导航栏 **项目 (`projects`)** | **核心接口**：`POST /api/v1/projects/{project_id}/versions`、`POST /api/v1/projects/git-sync`、`POST /api/v1/projects/{project_id}/versions/from-edits`、`POST /api/v1/projects/{project_id}/pointers`、`POST /api/v1/projects/{project_id}/versions/{archive_sha256}/deployments` | **预计阅读**：9 分钟

**此页内容**
- [不可变版本仓库架构](#不可变版本仓库架构)
- [创建与发布项目的三种方式](#创建与发布项目的三种方式)
- [在线源码浏览、编辑与发版](#在线源码浏览编辑与发版)
- [部署授权（Grant）、不可抵赖回执与定时任务自动切版](#部署授权grant不可抵赖回执与定时任务自动切版)
- [生产 / 预发版本指针与一键回滚](#生产--预发版本指针与一键回滚)
- [在线调试运行与脚手架模板](#在线调试运行与脚手架模板)
- [项目协同人员权限与归档安全预算](#项目协同人员权限与归档安全预算)

---

## 不可变版本仓库架构

SpiderPro 拒绝“直接覆写线上脚本目录”的高危做法，所有项目代码均采用 **SHA-256 内容寻址 + 不可变目录快照** 管理：

```mermaid
flowchart LR
    Src["ZIP 上传 / Git 同步 / 在线编辑"] --> Hash["计算原始字节 SHA-256"]
    Hash --> Helper["Go project-cache 独立安全解包<br/>(防 Zip Slip / 防炸弹 / 拒软链)"]
    Helper --> Store["不可变目录<br/>versions/&lt;archive_sha256&gt;/files/"]
    Store --> Grant["签发部署授权 Grant<br/>(绑定目标 Worker + 版本摘要)"]
    Grant --> Worker["Worker mTLS 拉包 + 校验 SHA-256<br/>→ 上报安装完成回执 Receipt"]
    Worker --> Cron["自动同步关联 Cron/任务版本指针"]
```

- **绝对不可变**：同一版本摘要一旦发布，其 `files/` 内容与 `manifest.json` 永不就地修改；任何改动都会生成新的 64 位 SHA-256 版本号。
- **跨进程独占锁**：上传与解包受 `.management-upload.lock` 排他租约保护，杜绝并发解包撕裂。
- **独立安全解包器（`project-cache`）**：Python 主控不直接解压不可信 ZIP，而是通过哈希钉死的 Go 二进制 `project-cache` 执行强校验，彻底阻断目录穿越、符号链接逃逸、NTFS ADS、Windows 保留名、大小写冲突重名与高压缩比 ZIP 炸弹。

---

## 创建与发布项目的三种方式

在 **项目 (`projects`)** 页点击 **➕ 创建项目 (ZIP 上传 / Git 仓库同步)** 或在已有项目卡片点击 **发布新版本**：

### 1. 本地 ZIP 包上传（最常用）
- 前端先对本地 ZIP 原始字节计算 `X-Archive-SHA256` 摘要，再通过 `POST /api/v1/projects/{project_id}/versions` 上传至 Master。
- 仅当 Master 完成 SHA-256 核对、安全解包并落库后，版本列表才会刷新呈现新版本。
- **安全预算上限**（`management_limits`）：

| 限制项 | 生产默认上限 | 超限结果 |
| --- | --- | --- |
| 单个压缩包大小 | `32 MiB` | `422 MANAGEMENT_PROJECT_ARCHIVE_REJECTED` |
| 解压后总大小 | `128 MiB` | 拒绝入库 |
| 单文件最大体积 | `16 MiB` | 拒绝入库 |
| 压缩包最大条目数 | `512` 个文件 | 拒绝入库 |
| 压缩比上限 | `100:1`（防 ZIP 炸弹） | 拒绝入库 |
| 单项目保留版本配额 | 默认 `100` 个版本 | 超限返回 `409 MANAGEMENT_VERSION_QUOTA` |

### 2. Git 仓库接入与自动同步
- 调用 `POST /api/v1/projects/git-sync` 绑定远端 Git 仓库 URL、分支（如 `main`）、子目录与同步策略。
- 支持随时点击 **Git 拉取**（`POST /api/v1/projects/{project_id}/git-pull`）或在后台周期自动拉取最新提交（运行时强制 `GIT_TERMINAL_PROMPT=0` 防卡死），拉取后自动打包为不可变 SHA-256 版本并入库。

### 3. 基于线上版本在线编辑发版
- 无需重新本地打包：直接在网页源码浏览器中修改脚本或配置文件，点击保存发布即可调用 `POST /api/v1/projects/{project_id}/versions/from-edits`，基于当前版本生成全新不可变版本并自动走完安全校验流程。

---

## 在线源码浏览、编辑与发版

点击任意已发布版本的 **版本详情**，即可安全浏览与编辑项目源码：

- **文件列表过滤**（`GET /api/v1/projects/{project_id}/versions/{archive_sha256}/files`）：支持按相对路径关键字快速筛选文件，校验所有路径无 `..`、绝对路径或控制字符。
- **纯文本防 XSS 源码预览**（`GET /api/v1/projects/{project_id}/versions/{archive_sha256}/file?path=...`）：单文件预览上限 `256 KiB`，严格以纯文本渲染，不执行任何 HTML/JS 脚本；前端带版本竞态防护，迟到的异步响应绝不会覆盖用户最新选中的版本。
- **在线修改并发布新版本**：编辑完毕提交后自动派生新的不可变版本，保留旧版本完整可追溯。

---

## 部署授权（Grant）、不可抵赖回执与定时任务自动切版

1. **签发部署授权**：在版本详情页选择目标 Worker 节点点击 **部署**（`POST /api/v1/projects/{project_id}/versions/{archive_sha256}/deployments`），Master 写入有时效的部署授权 Grant。
2. **Worker mTLS 主动拉取与安装**：目标 Worker 通过 `worker-artifacts` mTLS 端拉取 ZIP 包，在本地运行 Go `project-install` 校验全部文件 SHA-256 并原子切换目录，随后回传不可抵赖的安装回执（`POST /internal/v1/deployments/{grant_id}/receipt`）。
3. **实时回执轮询与撤销**：UI 自动轮询 `GET /api/v1/deployments/{grant_id}`；超时未回执将如实标记为“未确认”，绝不伪造成功或失败。未完成或不再需要的授权可随时点击 **撤销**（`POST /api/v1/deployments/{grant_id}/revoke`）。
4. **自动续期与 Cron 切版**：
   - 无人值守巡检与 `POST /api/v1/deployments/renew-active` 可自动续期活跃部署授权；
   - 新代码版本发布并部署就绪后，系统支持自动同步关联定时任务的运行版本，避免改完代码仍跑旧版脚本。

---

## 生产 / 预发版本指针与一键回滚

在 **项目版本标签与生产/预发回滚指针** 面板（`GET/POST /api/v1/projects/{project_id}/pointers`）：

- 可为同一项目维护多个语义化指针（例如 `prod`、`staging`、`canary`），分别指向不同的不可变 `archive_sha256` 版本。
- **瞬时回滚**：当新发布版本在生产环境出现网站改版或解析异常时，只需将 `prod` 指针切回上一已验证稳定的 `archive_sha256` 版本并触发部署，数秒内即可完成零代码修改回滚。

---

## 在线调试运行与脚手架模板

- **在线调试运行（`POST /api/v1/projects/{project_id}/debug-run`）**：在不改动正式定时任务的前提下，选择项目、目标节点与运行环境快速试跑单次调试命令，实时观察 `STDOUT` / `STDERR` 输出。
- **标准项目脚手架（`GET /api/v1/projects/scaffold-template`）**：一键获取符合 SpiderPro 目录结构、入口参数与遥测规范的起始代码模板，帮助新成员 5 分钟上手。

---

## 项目协同人员权限与归档安全预算

- **协同人员设置**：管理员可在项目维度配置可见/可操作成员（联动 RBAC `allowed_projects` 范围隔离），非授权成员无法看到或部署他人敏感业务项目。
- **版本分布双圆图**：页面顶部实时展示「爬虫项目版本分布与节点部署覆盖双圆形分布图」，一目了然掌握各项目在集群多节点上的同步覆盖率。

---

[← 上一页：分布式工作节点管理](04-nodes.md) | [目录](README.md) | [下一页：虚拟环境管理（Python / Node.js 含分布式） →](06-virtual-env.md)
