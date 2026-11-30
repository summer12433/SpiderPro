# Python 版本、Runtime 与浏览器 Profile

> **UI 入口**：左侧导航栏 **Python版本 (`templates`)** 与 **环境 (`environments`)** | **核心接口**：`GET/POST /api/v1/environments/python-versions`、`POST /api/v1/environments/runtimes`、`POST /api/v1/environments/browsers`、`GET/POST /api/v1/templates/catalog` | **预计阅读**：6 分钟

**此页内容**
- [Python 版本管理](#python-版本管理)
- [Runtime Profile 快照契约](#runtime-profile-快照契约)
- [Browser Profile 台账与有头浏览器边界](#browser-profile-台账与有头浏览器边界)
- [3 步创建爬虫快捷启动模板](#3-步创建爬虫快捷启动模板)

---

## Python 版本管理

在左侧导航 **Python版本 (`templates`)** 页的 **已安装 Python 版本矩阵** 中，可以集中查看并管理宿主机可用的多版本 Python 解释器（如 Python `3.10`、`3.11`、`3.12`、`3.13`）：

- **查看版本矩阵**（`GET /api/v1/environments/python-versions`）：列出每个已登记 Python 版本的版本号、可执行路径、状态与关联虚拟环境数量。
- **添加 Python 版本**（`POST /api/v1/environments/python-versions`）：登记宿主机新安装的解释器或通过 Miniconda/pyenv 管理的版本，供后续创建虚拟环境时一键选用。
- **自动环境发现**：联动 `POST /api/v1/environments/discover` 自动探测标准安装路径下的 Python 与 Node 解释器，避免手工录入路径出错。

---

## Runtime Profile 快照契约

SpiderPro 在 Gateway 准入层（`gateway/validator/task.go`）会对每个任务的运行环境进行严格快照校验，防止把 Linux 任务错误派发到 Windows 节点或超出单机并发上限。

### Runtime Profile 核心字段

| 字段 | 类型 | 校验规则与说明 |
| --- | --- | --- |
| `profile_id` | `string` | 全局唯一运行配置标识（如 `linux-default`、`win-chrome-headful`） |
| `os` | `string` | 仅允许 `"linux"` 或 `"windows"` |
| `arch` | `string` | 仅允许 `"amd64"` 或 `"arm64"` |
| `max_concurrency` | `int` | 节点在该 Profile 下的并发上限（范围 `1`–`100`） |
| `browser_profiles` | `string[]` | 绑定的 Browser Profile ID 列表，平台 `platform` 必须与 `os` 严格一致 |
| `labels` | `string[]` | 能力标签（如 `["linux", "python", "proxy"]`），不得重复 |

- **登记与状态切换**：在环境页通过 **登记 Runtime Profile**（`POST /api/v1/environments/runtimes`）新增，支持随时停用/启用（`POST /api/v1/environments/runtimes/{profile_id}/state`）和连通性探针校验（`POST /api/v1/environments/runtimes/{profile_id}/probe`）。

---

## Browser Profile 台账与有头浏览器边界

对于需要处理动态渲染、JS 混淆或真实浏览器指纹的爬虫，可在 **登记 Browser Profile**（`POST /api/v1/environments/browsers`）维护标准化浏览器台账：

| 字段 | 说明 |
| --- | --- |
| `browser_id` | 唯一浏览器配置 ID（如 `chrome-linux-headless`、`edge-win-headful`） |
| `kind` | 浏览器类型（如 `chrome`、`chromium`、`edge`、`camoufox`） |
| `binary_path` | 浏览器二进制绝对路径 |
| `protocol` | 仅允许 `"cdp"`、`"webdriver"` 或 `"custom"`；若为 `"webdriver"` 必须提供 `driver_path` 与 `driver_version` |
| `version` | 浏览器主/完整版本号 |
| `headful` | `true` = 有头图形界面模式；`false` = 无头模式 |
| `platform` | `"linux"` 或 `"windows"` |
| `labels` | 若 `headful=true` 且 `platform="windows"`，**必须包含 `"interactive"` 标签** |

> [!WARNING]
> **Windows 有头浏览器安全约束**：
> - 有头任务严格依赖 Windows 节点上**已存在的用户交互式登录桌面会话**（通过 `interactive-runner` 与本机受控 Named Pipe 协同）；
> - 当目标机无活跃登录会话时，Worker 会显式拒绝或排队，**绝不会尝试自动登录、注销或重启操作系统**；
> - Chrome/Edge 的 CDP 调试端口强制仅监听 `127.0.0.1` 回环地址，绝不对局域网开放。

---

## 3 步创建爬虫快捷启动模板

在 **Python版本 / 模板目录** 面板（`GET/POST /api/v1/templates/catalog`），管理员可将成熟爬虫的启动命令、参数与环境沉淀为**受信任快捷启动模板**：

1. **第一步：绑定项目与版本**：选择目标 `project_id` 与兼容的 `project_version_id`（精确版本校验，避免模板与代码不匹配）。
2. **第二步：配置命令入口与超时**：
   - `entrypoint.mode` 强制为 `"argv"`（参数数组形式，杜绝 Shell 拼接注入风险）；
   - 必填安全的相对 `workdir`（禁止包含 `..` 或空字符）；
   - 配置 `timeout_sec`（范围 **`1`–`86400` 秒**，支持最长 24 小时持续采集）及受控环境变量 `env`（最多 256 项）。
3. **第三步：绑定目标 Worker 与启停状态**：指定允许运行的 `worker_ids` 列表并启用模板（支持通过 `POST /api/v1/templates/catalog/{template_id}/state` 启停），后续操作员即可一键创建定时任务或立即触发运行。

---

[← 上一页：虚拟环境管理（Python / Node.js 含分布式）](06-virtual-env.md) | [目录](README.md) | [下一页：任务管理、定时调度与自动补采 →](08-tasks-schedules.md)
