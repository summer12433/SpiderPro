# Changelog

All notable changes to **SpiderPro** are documented in this file.

## [v1.0.31] - 2026-12-07

### Full-stack P0/P1/P2 hardening: local env sync & Conda Python matching, UI secret/IDE/RBAC fixes, Go 1.26 timer/ZIP/journal/edge-router fixes & non-root deploy polish
- **Backend Environment Provisioning, RBAC, PostgreSQL & Scheduler reliability (zero schema migration; Schema stays `0048`)**:
  - **Local Linux env sync & Python version matching**: Update `_resolve_worker_dirs` to consult `worker_onboarding_records` and prefer writable Linux env roots (`/opt/crawler-envs`, `SPIDERPRO_ENVS_DIR`, `/home/crawler-envs`); add writable fallback + local Worker Agent delegation in `create_distributed_environment` and `add_managed_python_version`; scan Conda/`/opt/python`/Windows interpreters and support `conda create` for requested `maj.min` versions; reject `--without-pip` when pip packages are required; check `pip` exit codes, add `--trusted-host` for HTTP mirrors, fix Conda vs managed venv labels, and keep `deploy/docker-worker/sp_discover.py` byte-identical to `_NODE_ENV_DISCOVERY_SCRIPT`.
  - **Security & RBAC hardening**: Block Master `os.environ` and non-admin secret global env resolution via `git-sync` `auth_secret="env://..."`; delete shadowed duplicate `_enforce_run_project_scope` in `api.py` (keeping fail-closed enforcement); add `_check_env_scope` for `entity_type="pyver"`; return `["none"]` instead of `["*"]` when `_normalize_scope_items([])` receives an explicit empty list; filter `GET /api/v1/files` `quotas` by project scope; make workflow/template/schedule scope helpers fail-closed via direct DB lookups; allow `"/"` in `metric_operator` and `GET /api/v1/ai/settings` for Dashboard Tab 2 & Copilot readiness; permit normalized `%40` email usernames in `management_listener.py`.
  - **Deployments, Scheduler, Workflows, PG Savepoints & Bundles**: Deploy `upsert_taskpyro_task` to all `expected_workers` with explicit error reporting, compensate if retiring `prev_active_sid` fails, and rebuild `backfill_template_id` on edit; fix cross-OS/builtin exclusion in `sync_environment_to_nodes`, real probing in `probe_runtime_profile`, CTE filtering for workflow auto-advance starvation, `SAVEPOINT` wrapping on audit fallbacks, `ONCE` overlap & `preserve_next_run_at`, internal `_list_all_runtimes` bypassing `LIMIT 100`, `delete_worker_node` & `WORKER_OFFLINE` alerts, Git `workdir`/binary filtering, `publish_project_version_from_edits` advisory lock, `renew_active_deployments` exclusion of `sp-node-env-probe`/deleted projects, `archive_run_output_file` `attempt_id` scoping, non-nested webhook transactions, and `MASTER_TLS_ENDPOINT` syncing across all 3 Worker bundles (`docker`, `linux_bin`, `windows_exe`).
- **SpiderPro Web UI Security, Pro IDE, Async Races & Dark Mode**:
  - **Cross-session secret scrub**: Clear `tpLastIssuedNodeBundle`, `tpCurrentRawHookToken`, `tpCurrentWebhookWfId`, modal/result previews, and identity badges in `resetWorkspaceSessionState()` & logout; gate node card `部署命令` and join-bundle actions with admin-only checks.
  - **Pro Web IDE & Async Race Guards**: Close Pro IDE & strip `sp-ide-focus-mode` on `showPage()` navigation; snapshot `openEpoch`/`savedEdits`/`savedDeleted` across in-flight `/versions/from-edits` saves and debug runs; enforce `isPageAllowed` in `restorePageFromUrlHash()`/`showPage()` and `/audit`-only sub-tab handling; add missing `data-write`/`data-admin` gates; stop background polling timers on 401/logout; fix Pip cross-env uninstall, Webhook/EnvShell/User/AI/Update async races, Alerts numeric clamping, task bulk-selection pruning, Netdisk fallback & file-input reset, Settings sub-route hash sync, Dark-Mode workflow contrast & `.tp-wfc-node-done`/`.tp-wfc-node-fail` specificity, and `1024px` 4/6-col responsive node grids.
- **Go Worker, Interactive Runner, Gateway & Edge Router**:
  - **P0 fixes**: Support standard ZIP directory entries (`worker/project/zip.go`), handle Linux `osexec.ErrWaitDelay` with clean exit and prevent `FAILED` with `ExitCode=0` (`worker/exec/exec.go`, `worker/agent/handler.go`), remove Go 1.26 blocking `<-timer.C` deadlock in `pacedOfferLoop` (`gateway/server/server.go`), evict/prune stale `SUPERSEDED`/`ADMITTED` journal records (`worker/agent/journal.go`), and persist `Confirmed` on control ledger receipts to eliminate reconnect replay storms (`worker/control/`, `worker/agent/execution_control.go`).
  - **P1/P2 fixes**: Keep >120s unidirectional SSE/upload/download streams alive in `gateway/edge/router.go`; fix `outboundWriter.SendAndWait` lost-wakeup race; harden Windows `interactive-runner` against transient `Accept` errors; classify pre-start cancels cleanly; make Redis `XAck==0` idempotent on confirmed resolutions and ack/prune recovered/offline deliveries; eliminate `attempt.terminal` data race; add deadlines/concurrency cap/drain to Unix `controlplane.LocalServer` and target exact cancel intent; fix teardown `ErrTimeout`, `.tmp-publish-*` cleanup, per-field `gateway-daemon` `Limits` defaults, Windows control-store `MoveFileEx` retry, `HeartbeatInterval < RecvTimeout`, `initializeControl` cancellation, stale lock recovery TOCTOU, `UseNumber()`, and Unix `O_EXCL` + `f.Sync()`.
- **Deploy, Proxy, Quickstart, Ops Scripts & Docs**:
  - Drop privileges for `worker-agent --check-config` on non-root Linux workers (`upgrade-worker.sh`, `rotate_worker_mtls_cert.py`); preserve `uid:gid`/mode & restart `worker-artifacts` on `upgrade-master.sh` install/rollback with independent `:18446` + `--noproxy '*'` checks; use unique per-attempt `Idempotency-Key` for Quickstart `master-local` provisioning (`deploy/quickstart/entrypoint.py`); harden `public_ui_proxy.py` (`%40` email users, 4s pool TTL + `SSLError` retry + idle pruning, request-scoped semaphore + isolated downstream writes, normalized `Host`/`Origin` + safe 308 redirect + `0.0.0.0` fallback); fix Windows `onboard_worker_node.py` stop-before-copy & PS 5.1 `sc.exe` quoting, `nightly_run_audit.py` loopback Host/TLS/Quickstart flags, `pg_backup_daily.py`/`pg_restore_drill.py`/`pg_archive_stream_records.py`, and release guides + `.env.example`.

## [v1.0.30] - 2026-12-07

### Full-stack security/RBAC hardening, Pro IDE/Alerts/Tab 2 fixes, Go Worker/Gateway stability & deploy script polish
- **Frontend & API-UI Contract fixes**:
  - **Pro Web IDE Save & Publish (`422` fix)**: Declare `auto_deploy: bool = True` in `ProjectOnlineEditRequest` (`api.py`) and forward `auto_deploy` into `publish_project_version_from_edits()`, reading `published.deployed_workers` cleanly in `app.js`.
  - **Alerts Center fresh-login crash (`TypeError`)**: Initialize `tpAiSettingsCache = { providers: [], bots: [] }` in `resetWorkspaceSessionState()` and guard all AI/Bot/SMTP/Alerts reads and writes with `ensureTpAiSettingsCache()`.
  - **Overview Tab 2 (`采集指标与性能`) hydration & SWR polling**: Prevent `scheduleMetricsLivePoll()` from cancelling the 1.5s `metricsHydrateTimer` while `telemetry_hydrating === true`, bypass SWR TTL while hydrating, resume live polling on Tab 2 return within 8s, and preserve/sync `#/metrics` URL hash.
  - **Workflows, Pro IDE, Logs, Session isolation & UX**: Preserve `cron_expr` and draft `published` state on Visual Workflow Canvas save; avoid clearing saved `node.env_id` before environment catalogs finish loading; fix `#sp-gov-subnav` RBAC hiding and EN i18n via `data-sp-gov`; fix Pro IDE unsaved-changes leave guard (`dirtyPaths`/`deletedPaths`); download plain `log_text` in Run Detail log export; wipe Pro IDE/Workflow/selection/drawer/cache/identity state on logout and account switch; add `data-admin="true"` gating, async sequence/abort race guards (Web Shell, Install Logs, Pip/Npm install, Webhook modal), `⌘K` Workflows entry, root-level Netdisk project folder matching, and strict numeric rounding.
- **Backend RBAC, SQL, Scheduler, Idempotency & Telemetry hardening (zero schema migration; Schema stays `0048`)**:
  - **Security & RBAC**: Block reserved internal prefixes and enforce existing+incoming project/env scope on `/api/v1/spiderpro/entities`; sanitize local Master `/shell` & `/debug-run` subprocess base env, filter `FORBIDDEN_ENV_VAR_NAMES`, omit secret global env vars for non-admins, and contain `clean_workdir`; fix `_is_https_request()` to honor `X-Forwarded-Proto` so plain-HTTP LAN login/logout cookies work; close remaining project/env/admin scope gaps on tasks, workflows, webhooks, files, templates, logs, runs, and `/api/v1/ai/models`; align `/api/v1/ai` GET/POST RBAC; raise `BodyBounds` limit for `metrics/deletions/{preview,confirm}`; prune expired/oldest login rate-limit entries instead of `.clear()`.
  - **Database, Scheduler, Telemetry & Idempotency**: Wrap fallible SQL statements inside transactions with PostgreSQL `SAVEPOINT`s (`delete_worker_node`, `list_environments`, `list_workers_overview`, `trigger_schedule`, `list_managed_python_versions`); exclude `runtpl:%`/`tpl_args:%` from `_latest_entity_map("notification_config")` and stop caching `{}` on DB errors; restore native `overlap_policy="ALLOW"` when no task concurrency cap is set; wire published visual workflow `cron_expr` execution into `execute_unattended_patrol`; pass `run_meta` across all 6 remaining telemetry callers, `break` on 64 MiB cap with sealed truncated caching, and bound hydration with a 2-worker `ThreadPoolExecutor`; add `_live_pkg_cache` generation invalidation, worker re-onboard cache eviction, `trigger_workflow` `initial_enabled` + hashed key + serialized step dispatch + `DISTINCT ON (sr.workflow_run_id)`, deterministic idempotency replay across password/AI/bot/SMTP/workflow/entity mutators, chronological PEP 503 package folding, Python default selection + SQL `LIKE` escaping, deleted Git project pull guard + `urlsplit` userinfo handling, `WORKER_OFFLINE` alert acknowledgment + per-channel error isolation, `thinking_mode` loading, `::bigint` managed file bytes, 10s log-bytes flush grace, and lock-free connection close in `management_api.py`.
- **Go Worker, Gateway & Deployment/Ops stability**:
  - **Windows Service ACL & 60s silent headed runner fix**: Remove `$CurSid` from `LocalSystem` `icacls` in `deploy/scripts/onboard_worker_node.py` so `worker-agent.exe` passes `project.CheckRoot`; clear `pipeConn` idle read timeout after `KindRequest` in `worker/interactive/` so quiet Windows headed crawlers survive past 60s.
  - **Go Worker concurrency, workspace pruner & project version quota**: Adjust streaming journal reserves (`worker/agent/{journal,spool}.go`) to support up to `maxAllowedConcurrent = 16` tasks without `WORKER_JOURNAL_QUOTA` session crashes; track all concurrent active attempts in `PruneAttemptWorkspaces`; add global LRU eviction fallback in `InstallProject` / `compactVersionMap` across `>=20` projects.
  - **Go Gateway & Deployment scripts**: Release unprocessed batch claims and `XDEL` resolved/stale Redis dispatch stream entries (`gateway/redis/{dispatch,stream}.go`); reclaim stale Unix control sockets on `ECONNREFUSED` (`gateway/controlplane/operator.go`); supervise Quickstart `master-local` worker with backoff and refresh runtime scripts on container upgrade (`deploy/quickstart/entrypoint.py`); fix Windows manual onboarding UTF-8 no-BOM JSON + ACLs and Linux green bundle `pwd -P`/`realpath` (`service.py`); harden `upgrade-master.sh`, `upgrade-worker.sh`, and `public_ui_proxy.py` (allowlisted 308 Host redirect + `%`-encoded GET paths).
- **Upgrade:** Management API + SpiderPro UI hot-update on Master (Schema remains at `0048`). Rebuild/redeploy Go `worker-agent` / `interactive-runner` / `gateway-daemon` binaries when adopting the Go concurrency, Windows interactive runner, and Gateway Redis stream fixes.

## [v1.0.29] - 2026-12-05

### Apple HIG per-section UI redesign, Tab 2 metrics zero-stall speedup & full-stack bug fixes
- **Overview Tab 2 (`采集指标与性能`) & system-wide latency optimizations (zero schema migration; Schema stays `0048`)**:
  - Add terminal-sealed in-memory telemetry cache (`max=4096`, `0` SQL on warm terminal runs) and composite-PK-aligned `unnest` delta scans in `_get_runs_telemetry_cached()`, per-`run_id` fine-grained hydration locks, bounded cold hydration (`max_cold_seconds=1.2`) with background hydrator (`telemetry_hydrating` progress), and 2s deferred startup pre-warm (`_warm_metrics_bg` in `api.py`) so cold and warm `/api/v1/metrics` never stall or hit PostgreSQL `statement_timeout`.
  - Accelerate Maintenance, Audit, and Environments hot paths: compute `pg_column_size(data)` in `list_task_log_files()` instead of materializing full log bytes into Python, replace per-file Python summation in `list_managed_files()` with SQL `GROUP BY`, push SQL `WHERE` filters and branch pruning into `list_unified_audit()`, add `60s` backoff on Prometheus target failures, and serve cold/stale distributed package lists with 5s startup warmup + SWR refresh.
  - Upgrade Tab 2 frontend with instant Apple-style shimmer skeleton cards + chart reserve, SWR (`8s` TTL), `1.5s` auto-refetch while `telemetry_hydrating` is active, explicit error banner with Retry, `#/metrics` deep-link support, and strict polling timer cleanup when switching back to Tab 1 or another route.
- **Apple HIG per-section layout redesign & Dark/Light contrast polish**:
  - Unify Dark Mode accent to Apple Blue (`#0a84ff` / `#409cff`), removing remaining teal accent drift, and resolve all WCAG AA contrast failures across both themes — including high-contrast Dark Workflow Canvas zoom controls, Task status pills, Heatmap cells, secondary captions, and destructive icon buttons.
  - Refine all 11 views at `1440×900` and `1024×768`: prevent Overview Tile 1 footer overflow (single-row node pills + `+N`), fit 4–6 nodes in Overview Tile 4 without bottom row clipping, fix `1024px` heatmap selector typo, align Overview Tile 3 live summary pill, eliminate Projects 64-hex SHA collision with uniform action widths, keep Environments `Actions` column visible at `1440px` with clean LTR path truncation (no BiDi trailing-slash flip) and 2-chip + `+N` dependency cap, add `⌘K` keyboard navigation (`↑`/`↓`/`Enter`/`Esc`) and RBAC filtering, and fix EN mode Settings subpane and user popover round-trips.
- **End-to-end functional, workflow, security & RBAC bug fixes**:
  - **Security & RBAC**: Enforce admin-only route gates (`POST /api/v1/system/update-check`, `/api/v1/settings/update-repo`, `/api/v1/users*`, `/api/v1/alerts/dispatch`, `/api/v1/alerts/channels/test`) and project-scoped `can_view_project` checks on `/api/v1/runs*`, `/api/v1/taskpyro/tasks*`, and `/api/v1/taskpyro/projects*`; reject Git symlinks escaping clone root in `_import_git_directory`; restrict Master Python removal strictly under `_managed_envs_dir()`; preserve existing `is_secret` env-var values on masked edit (`******`) and return `400` on invalid password reset input.
  - **Tasks, Workflows, Projects, Nodes & Environments**: Fix real-browser Task node/project/state filters, restore live `PATCH /api/v1/tasks/{id}/automation` editing, fix Schedule webhook token revocation, unpublished-project rejection, and UUID idempotency key collision; preserve canvas DAG payloads on Workflow unpublish and schedule bind, add DFS cycle detection & 3-state topology feedback (`valid` / `cycle` / `disconnected`), fix `PARALLEL` canvas execution, chunk `sync-env` packages beyond 32 items, unify `sp_discover.py` with `_NODE_ENV_DISCOVERY_SCRIPT`, and preserve actor-scoped multi-turn AI Copilot sessions with `/v1` base URL fallback and `<think>` stripping.
- **Upgrade:** Management API + SpiderPro UI hot-update on Master (Schema remains at `0048`; Worker binaries and host `bin/public-ui-proxy.py` remain unchanged).

## [v1.0.28] - 2026-12-05

### Apple HIG UI polish, smooth real-time live logs, minimal Master/Worker onboarding & distributed runtime fixes
- **Apple HIG UI, Drawers, Dark Mode & Live Log Drawer smoothness**:
  - Eliminate `68vh` clipping across all 11 slide-over drawers by using flex-column layout with pinned headers/footers and flexing scroll bodies; fix Alerts view switch-row alignment (full-width inset rows with right-aligned switches, single-column collapse below `1120px`, and bottom clearance above `#sp-floating-dock`).
  - Upgrade Live Log Drawer (`#tp-log-drawer`) to macOS Console.app ergonomics: incremental `TextDecoder` streaming with split-CRLF and trailing partial-line caching (preventing full 8 MB re-decode and DOM wipes every 2.5s), preserved scroll position when reading earlier output with a sticky jump-to-bottom button, automatic `STDERR` probing when a `RUNNING` task transitions to `FAILED`, accurate log level classification (preventing false red highlights on `parse_errors=0`/`items_failed=...` telemetry lines), race-safe manual refresh, and a crisp two-row dark `#0d1117` toolbar.
  - Fix WCAG AA contrast and icon-only `aria-label` gaps across light/dark surfaces, replace hardcoded light dividers on Dark Mode cards with `var(--sp-border)`, fix dark muted role pills and red-tinted destructive buttons, widen `#tp-add-node-modal` with a three-column deployment mode grid and OS-specific pure executable command copying (Linux Bash / Windows PowerShell), expand AI Copilot chat and Environment detail terminal drawers to full height (fixing the `状态:` -> `环境:` label typo), keep Python interpreter paths unwrapped at `1024px`, compact the Metrics filter ribbon to a single row, and sync Create-Task runtime options and entry commands with `LINUX_POOL` / `WINDOWS_POOL` strategies.
- **Go Worker real-time log delivery, session isolation & Windows/pruner hardening**:
  - Add a per-run background flush ticker (`400ms` initial / `1s` steady window) and UTF-8 multi-byte trailing holdback inside `liveCoalescer` (`worker/agent/handler.go`) so live logs stream smoothly without waiting for subsequent output or splitting Chinese characters.
  - Isolate single-task timeout/cancel from `Agent.session()` teardown (`worker/agent/agent.go`) and guard racing post-cancel chunks in `worker/interactive/client.go` so one timed-out or cancelled task never drops the Worker gRPC session.
  - Add essential Windows child-process environment variables (`LOCALAPPDATA`, `APPDATA`, `SYSTEMDRIVE`, `PROGRAMDATA`, `PROGRAMFILES`, etc.) while keeping secret/DB/Redis variables excluded; fix `PruneUnusedProjectVersions` canonical `versions/<sha256>` scanning, `versions.json` compaction, prune-before-quota enforcement, and stale `.lock` recovery (`worker/agent/project_{pruner,versions,install,sync,lock_*}.go`); reset reconnect backoff after validated `MasterHello`.
- **Minimal Master install, Worker join parity & distributed scheduling fixes**:
  - Sanitize `deploy/quickstart/entrypoint.py` built-in local worker env via strict non-secret allowlist and pass `SPIDERPRO_ENVS_DIR` to `management-https`; add `unzip` to `docker_linux_command`; retain OS system CAs alongside pinned private CA in `worker_daemon.py` for trusted HTTPS reverse proxies; dynamically filter Linux `runtime_executables` and auto-detect `--bin-dir` in `onboard_worker_node.py`; normalize Docker onboarding OS to `linux` and prefer live telemetry OS; allow bare/custom-port/IPv6 `Host` headers in `public_ui_proxy.py`; fix Linux/Windows Green Bundle runtime discovery, Edge TCP preflight, `spiderpro_sdk.pth`, Bash 4.2 `stop_worker.sh`, `install-master.sh` `curl` preflight, Quickstart `GOPROXY`/`PIP_INDEX_URL` build args, `project_sync.poll_seconds=5`, and align `README.md`, `README_ZH.md`, and `docs/` to schema `0048`.
  - Fix distributed pool routing (`AUTO` / `LINUX_POOL` / `WINDOWS_POOL` / `ROUND_ROBIN` / `LEAST_LOADED`) with per-worker interpreter rewriting in `service.py`/`api.py`, enforce `PYTHONUTF8=1` and `encoding="utf-8", errors="replace"` subprocess handling, add lightweight `get_run_project_scope()` for non-admin log streaming, eliminate double project deploys on IDE edit publish, surface real Git clone errors without storing plaintext `auth_secret`, normalize `./` task entrypoints, honor `first_start_at` and workflow `timeout_sec` / `PARALLEL` levels, and remove silent local Master debug fallback for remote workers.
- **Upgrade:** Management API + SpiderPro UI hot-update on Master (Schema remains at `0048`; host `bin/public-ui-proxy.py` unchanged). Rebuild/redeploy Go `worker-agent` binaries on Worker nodes when adopting the Go real-time log coalescer and session isolation fixes.

## [v1.0.27] - 2026-12-04

### Cold-boot metrics telemetry stampede & startup warmup hardening
- Defer the background `list_distributed_environments()` cache warmup thread in `api.py` (`_warm_dist_bg`) by `45s` guarded by `stop_ev.wait(45.0)` so `management-https` cold-start checks never contend with `pip`/`npm` environment probes.
- Harden `_get_runs_telemetry_cached()` in `service.py`: serialize cold-miss parsing behind `_telemetry_miss_lock` with cache re-check (preventing multi-browser cold-start CPU stampedes on `/api/v1/metrics`), stream cold-miss `stream_records` in `2048`-row batches instead of buffering all log bytes in RAM, and support both 0-based and 1-based contiguous sequences (`min_seq`) in the O(delta) incremental cache fast-path.
- **Upgrade:** management-only update (Schema remains at `0048`; Worker binaries and host `bin/public-ui-proxy.py` remain unchanged).

## [v1.0.26] - 2026-12-04

### Apple HIG full UI redesign, metrics trend full-width fix & non-overview fast reload
- **Non-overview fast reload & backend/proxy latency optimizations**:
  - Hide `#sp-boot-splash` initially in `index.html` and add `applyInitialHashRouteVisualOnly()` in `app.js` so refreshing `#/tasks`, `#/projects`, `#/workflows`, `#/distribution`, `#/environments`, `#/alerts`, `#/users`, `#/settings/env-var`, or `#/settings/maintenance` activates the target view, navigation state, and title immediately at first paint without flashing Overview or blocking on `/api/v1/me`.
  - Remove the unconditional 2-second global timer that re-fetched tasks and update-status on every route, de-duplicate sub-page loaders, decouple non-blocking auxiliary dropdown requests, and add `syncTopClusterPill()` / `scheduleBackgroundWorkersSync()` to prevent false offline `0/0` badges.
  - Serve stale live pip/npm caches immediately with single-flight background refresh (`_live_pkg_inflight` / `_schedule_live_pkg_refresh`), push per-branch `LIMIT 400` into `list_unified_audit()`, cache terminal-run byte totals in `list_task_log_files()` (`_run_log_bytes_cache`), warm distributed environments on startup and serve `GET /favicon.ico` (`204`) in `api.py`, and forward `Accept-Encoding: gzip` upstream for non-HTML assets in `deploy/scripts/public_ui_proxy.py`.
- **Apple HIG visual craft & cross-view bug fixes**:
  - Fix Dashboard Tab 2 (`采集指标与性能`) layout bugs: expand `.sp-metrics-bento-84` (`采集吞吐与成功率复合趋势`) and `#sp-dash-metrics-mount .equal-grid` (`按项目指标汇总` / `按 Worker 节点汇总`) to full width (`minmax(0, 1fr)`) so the trend chart no longer sits at half-width and table right columns no longer clip; upgrade `renderMetricsCharts()` to a smooth-curve `1100×246` Apple-style SVG chart with edge-clamped labels and crisp vector legend; fit long KPI request counts (`347086 / 674793`) on one tabular line.
  - Fix Dark Mode white-on-white `.panel h4` headers (`节点 · 采集条数`, `项目 · 采集条数`, `核心占用分布`), horizontal checkbox alignment on `label.tp-chk-row` in bot configuration, project card horizontal button-vs-metadata overlap, and alert view vertical clearance so `#tp-alt-save-policy-btn` sits cleanly above `#sp-floating-dock`.
  - Refine Light (`#f5f5f7` canvas / `#ffffff` cards / cohesive Apple Blue 30-day heatmap) and Dark (`#090b10` canvas / `#14171f` elevated surfaces / refined AI Copilot chips) palettes, restrict Liquid Glass `backdrop-filter` strictly to floating chrome bars and popovers, keep single solid Apple Blue primary CTAs per view, add macOS terminal header chrome on `.sp-mini-term`, and enforce universal `:focus-visible`, `@media (prefers-reduced-motion: reduce)`, `@media (prefers-reduced-transparency: reduce)`, and `@media (prefers-contrast: more)`.
- **Upgrade:** management-only update (Schema remains at `0048`; Worker binaries and host `bin/public-ui-proxy.py` remain unchanged).

## [v1.0.25] - 2026-12-04

### UI polish, dark-mode contrast & bilingual round-trip fixes
- Fix dark-mode contrast deficits across `#app-shell:not(.light-theme)`: refine heatmap `lv3` (`rgba(5, 150, 105, 0.68)` with `#f4f4f5`) and `lv4` (`#34d399` with `#052e23` ink, overriding the trailing `.sp-hm-lv4{color:#fff}` rule), add light foreground styling for row action buttons (`.tp-dots-btn`) and table inline code (`td code`, keeping `#tp-python-versions-table code` pills intact), and raise `--sp-text-2` (`#d4d4d8`) / `--sp-muted` (`#9ca3af`).
- Lock desktop second-row overview Bento height (`.sp-bento-row-bot > .sp-island` at `398px` for `min-width: 1081px`), keep `#sp-stream-runs-pane` / `#sp-stream-chart-pane` Flex sizing cleanly isolated from `[hidden]`, and bound `.sp-tile-stream #tp-daily-trend-chart` (`256px`) so toggling between `执行流` and `柱状趋势` produces zero vertical card jump.
- Suppress duplicate native browser `el.title` tooltips on real-browser throughput distribution rows in `renderDashThroughput()` (`allowNativeTitle = !IS_REAL_BROWSER` while keeping `aria-label` and dark `#svg-hover-tooltip`), hide active `#svg-hover-tooltip` on `Escape`, and exclude `#tp-confirm-modal` from the generic `.tp-modal-backdrop` listener loop so confirm dialogs resolve cleanly via one handler.
- Fix `文A` / `EN` language toggle round-trip fidelity in `applyTpLanguageLabels()`: sync `document.documentElement.lang` (`"en"` / `"zh-CN"`), snapshot original Chinese labels (`dataset.spZh` / `_spZh`) before translating `.page[data-view]` headings, `.subcopy` descriptions, `#tp-open-create-task-btn`, and `#tp-open-add-user-btn` (preserving `"👤+"`), and restore exact Chinese `#page-title` values from `TP_REAL_PAGE_TITLES`.
- **Upgrade:** management-only update (Schema remains at `0048`; `index.html`, Worker binaries, and `public-ui-proxy.py` are unchanged since `v1.0.24`).

## [v1.0.24] - 2026-12-04

### Overview loading & interactive tooltip fixes
- Fix a boot-time race in bridged-session mode where `refreshDashOps()` could start before `/api/v1/me` resolved `role`/`currentActorId` and silently discard the response, leaving the real-time cluster pulse, 30-day heatmap, and online node summary blank for up to 15 seconds (`refreshDashOps` now defers cleanly until `role` is loaded, coalesces concurrent requests per `(authEpoch, actor)`, retries immediately if identity changes mid-flight, and resets `inFlightPromise`/`inFlightEpoch`/`inFlightActor` on session teardown).
- Settle `/api/v1/dashboard/activity` and `/api/v1/workers/overview` independently so fast pulse and 30-day heatmap panels render immediately without waiting for live node telemetry, guard synchronous `requestAnimationFrame` scheduling (`scheduleDashboardUpdate()`), and refresh active ops panels inside `refresh("all")` in real browsers.
- Remove duplicate tooltips and inline text wrapping when hovering or clicking bars/cells in `实时集群脉搏` and `30天采集活跃热力矩阵` (disable native `el.title` browser tooltips on pulse/heatmap buttons while keeping `#svg-hover-tooltip` and accessible `.sp-sr-only` live readouts for screen readers and keyboard focus).
- Stabilize top-row overview card heights at desktop viewports (`318px` fixed Bento row height, `145px` fixed `#sp-heatmap-grid` with empty-state `::before` placeholder, single-line ellipsis on `#sp-pulse-freshness`, and reserved `.sp-tile-foot-pills` footer height) to eliminate layout jumps between empty, loaded, and hovered states.
- **Upgrade:** management-only update (Schema remains at `0048`; no Worker binary or `public-ui-proxy.py` changes required beyond `v1.0.23`).

## [v1.0.23] - 2026-12-04

### Post-login loading performance & rendering smoothness
- Add a lazy, thread-safe, bounded PostgreSQL connection pool in `management_api.py` (`max_idle=16`, `idle_ttl_sec=60s`, automatic eviction on failure/disconnect) while keeping `--check-config` zero-connection startup and restricted role enforcement.
- Optimize backend dashboard, project, and worker overview endpoints: switch Prometheus live worker sampling to stale-while-revalidate with single-flight locking, replace the per-worker `run_attempts` N+1 query loop in `list_workers_overview()` with a single batched `unnest(...) GROUP BY` query, reuse already-fetched node entity maps in `list_workers()`, and add `include_runs=False` on `list_taskpyro_tasks()` so `list_projects_enriched()` (`/api/v1/projects/cards`) counts project tasks without redundant run/telemetry or schedule scans.
- Add in-memory pre-compressed asset caching and `gzip` response compression (`>=1024 B`, preserving `Cache-Control: no-store`) in both `api.py` and `deploy/scripts/public_ui_proxy.py`, plus a keep-alive upstream HTTPS pool for GET requests in `public_ui_proxy.py` (reducing the four core SpiderPro UI assets from 1.40 MiB to 311 KiB, `-78.3%`).
- Refactor browser login hydration to load the active visible page first in phases, deferring heavy hidden pages and drawers until visited, with in-flight GET request deduplication, `requestAnimationFrame`-coalesced dashboard rendering, debounced search inputs (`120 ms`), and removal of duplicate `"input"` listeners on `<select>` filters.
- Remove `background-attachment: fixed` scroll-compositing stalls (replaced with a static `#app-shell::before` layer), drop repeated heavy `backdrop-filter` blurs on in-flow cards/panels, and narrow `transition: all` rules to targeted properties.

### Functional & UI bug fixes
- Fix two dead loader guards (`openSpPyverDrawer()` now calls `reloadTpManagedPyVersions()` and `switchSpSecuritySubTab("users")` calls `loadTaskPyroUsers()`).
- Eliminate unauthenticated pre-login 401 and redundant boot-time request storms, hoist deferred UI cache declarations to prevent startup TDZ `ReferenceError`s, and validate `me.role` on cookie session resume.
- Centralize session teardown (`resetWorkspaceSessionState()`) across logout, password change, user switch, and fullscreen login; add double-submit protection and Enter-key submission on login forms; pause auto-refresh when the tab is hidden.
- Fix CSS stacking-order and containing-block alignment overlaps (`.tp-modal-backdrop` above `#sp-island-bar` and `#tp-settings-subnav` / `.tp-user-popover-top` flush inside the transformed `#sp-island-bar` capsule at `top: 62px !important; right: 6px !important`; `#error.toast` above fullscreen login; row popovers, add-Python modal, and SVG hover tooltips above drawers) and replace outdated fixed node-count UI copy.
- **Upgrade:** management-only update (Schema remains at `0048`; no Worker binary changes required). Deploy updated management API/UI files and apply the proxy keep-alive/gzip update.

## [v1.0.22] - 2026-12-04

### Monitoring and task execution
- The overview now polls real run cohorts, with 24 hourly buckets, 30 calendar days in Asia/Shanghai, keyboard-accessible values, and explicit stale or unavailable data. Show all nodes and responsive per-node and per-project throughput distributions.
- Separate current and historical runs by their durable task ownership. Show process state separately from collection health; cancellations and zero-sample runs no longer imply failure or a fabricated success rate. Bound automatic backfill to eligible, recent incomplete runs.
- Preserve buffered log tails on worker timeouts and pass the worker timezone to child processes unless the task explicitly overrides it. Update the Worker binary separately to receive these changes.

### Settings, metrics and installation
- Explicit clearing now persists across reloads for supported secrets and project fields. Blank SMTP test recipients do not restore older recipients; stored SMTP/AI credentials are not reused for a new endpoint.
- Add optional, revocable seven-day browser sessions without storing passwords. Metrics queries are read-only. Authorized metric deletion uses an expiring signed preview and confirmation; it changes dashboard visibility, not raw stream records or durable acknowledgements.
- Improve external Worker bootstrap and Quickstart installation validation. Add regression coverage for clean installs, scoped dashboards, native PostgreSQL, scheduler timing and Worker output handling.
- **Upgrade:** apply migration `0048_metric_projection_deletions.sql` and deploy the matching management API, UI and public proxy. The Worker timezone and timeout fixes require updated Worker binaries.

## [v1.0.21] - 2026-12-03

Task-card scrolling, notification configuration and trustworthy management-version reporting, plus fixes across the frontend, API, Go Worker and SDK.

### Fixed & Improved
- **Task Card Telemetry Slider Redesign (`src/crawler_management/spiderpro/{app.js,redesign.css}`)**:
  - Separated `<progress>` bar directly beneath the progress title and moved `.tp-crawl-progress-stats` to the bottom of the card box with a comfortable `9px` rounded pill scrollbar, eliminating stacked-bar misclicks
  - Added auto-shown `‹` / `›` one-click quick-slide stepper buttons (`.tp-stats-nav-bar`), wrapped pills inside `.tp-crawl-progress-stats-inner` with zero `mousedown` `preventDefault()` so native OS scrollbar dragging never conflicts with content grab-pan on any DPI scale, and added `requestAnimationFrame` inertial coasting + amplified wheel notches
- **Frontend UI, Binary Encoding & Dark-Mode Fixes (`src/crawler_management/spiderpro/{index.html,app.js,redesign.css}`)**:
  - Fixed `ReferenceError: tpTasksCache is not defined` in batch task pause/resume, removed the 64 KB truncation on offline `.whl`/`.tgz` uploads (supporting full multi-MB archives), switched multi-MB Worker ZIP downloads from `data:` URIs to `Blob` object URLs, and isolated Pro IDE Undo/Redo stacks & file renames per file with lazy file loading
  - Added SMTP configuration, an independent delivery switch and test-message UI. Saved SMTP credentials are not reused across a change of authentication destination. Fixed dark-mode confirmation contrast, preserved semantic state colors, auto-dismissed warning toasts and debounced task/run search inputs
  - Clearing a previously configured bot Webhook now removes the active address for WeCom, DingTalk or Feishu. Leaving the masked address untouched preserves it; changing another field or switching tabs no longer conflates keeping with deleting
  - Maintenance reports the build of the running **management component**, the installed **full-bundle baseline** and the **last checked GitHub release** separately. A successful management-only hotfix no longer displays the old bundle version as the current management version; checking a release never installs it
- **Backend, Go Worker, SDK & Proxy Hardening (`src/crawler_management/{api.py,service.py}`, `worker/agent/project_install.go`, `sdk/spiderpro_telemetry.py`, `deploy/**`)**:
  - Raised `BodyBounds` to 32 MiB (`xl_json`) for offline wheels, multi-file IDE publishes, and debug bundles; fixed `_wait_for_deployment_receipts` `timeout_sec` keyword compatibility; skipped redundant mTLS archive re-downloads in Go `InstallProject` when cached digest/manifest already match
  - Fixed Linux venv path fallback (`<install_dir>/envs`), injected `spiderpro_sdk.pth` into local `master-local` venvs, fixed `'win'` substring OS false positives (`wind-*`/`darwin-*`), preserved Windows backslashes in `_parse_task_command`, added `GET /api/v1/runs/{run_id}/logs/download`, masked `is_secret=True` keys in Web Shell `env`, and added `atexit` / context-manager flush to `SpiderProReporter`
  - Log retention affects which finished task-log groups are shown in maintenance, not the immutable acknowledged stream records. Saving a policy or hiding history must not delete live logs or alter the durable ACK ledger

## [v1.0.20] - 2026-12-03

### Fixed & Improved
- **Zero-Reset Task Telemetry Strip Scrolling & In-Place Card Reconciliation (`src/crawler_management/spiderpro/app.js`, `src/crawler_management/spiderpro/redesign.css`)**:
  - Replaced full-container `box.textContent = ""` teardown in `renderTpTasksFromCache()` with keyed in-place DOM updates (`tpTaskCardMeta` + `syncTpStatPillsInPlace`) and `tpTaskScrollState` scroll-offset persistence so `2.5s` live polling and `window.focus` refreshes never reset `.tp-crawl-progress-stats` / `.tp-crawl-progress-title` `scrollLeft` or close open filter dropdowns
  - Fixed native horizontal scrollbar thumb dragging fighting reverse grab-pan (`offsetY` / `getBoundingClientRect` hit guard + `window` drag tracking + active-drag render deferral until `mouseup`/`touchend`)
  - Removed Chromium `scrollbar-width: thin` override (scoping Firefox `scrollbar-width` via `@supports (-moz-appearance: none)`) so Chrome/Edge/Safari render a clean borderless 5px pill scrollbar without native `<` `>` arrow buttons

## [v1.0.19] - 2026-12-03

End-to-end open-source deployment, Worker onboarding, and zero-config task execution hardening.

### Fixed & Improved
- **Cloud VM / NAT / Domain Public Host Precedence in Worker Bundles (`src/crawler_management/service.py`, `deploy/quickstart/entrypoint.py`)**:
  - `_detect_master_tls_endpoint()` and `_detect_master_http_url()` now prefer a valid non-loopback `X-Forwarded-Host` / `Host` header (e.g. cloud EIP or public domain) over the Master's internal NIC `SPIDERPRO_MASTER_HOST` (unless `SPIDERPRO_FORCE_MASTER_HOST=1`), falling back to `SPIDERPRO_MASTER_HOST` only when accessed via `127.0.0.1` / `localhost`
- **Built-In `master-local` mTLS Worker in Quickstart Master (`deploy/quickstart/Dockerfile`, `deploy/quickstart/entrypoint.py`, `deploy/quickstart/docker-compose.yml`)**:
  - Single-server `bash install-master.sh` deployments now automatically provision and supervise a built-in `master-local` mTLS worker (`SPIDERPRO_ENABLE_LOCAL_WORKER=1` default) with Python 3.11, Node.js 20, and zero-copy `spiderpro_telemetry` SDK so fresh installs can upload projects and run tasks immediately without adding a separate Worker first
- **Docker-Free Native Linux Green Worker Bundle & Resilient Docker Node.js Setup (`src/crawler_management/service.py`, `src/crawler_management/api.py`, `src/crawler_management/spiderpro/{index.html,app.js}`, `deploy/docker-worker/Dockerfile`)**:
  - Added `deploy_mode="linux_bin"` (`🐧 Linux 免 Docker 绿色包`, `worker-linux-green-<id>.zip` with `start_worker.sh` + `stop_worker.sh`) alongside Docker and Windows bundles in **+ 添加节点** so Linux hosts without Docker or root can connect in one command
  - Hardened Docker Worker `Dockerfile` Node.js installation with `--connect-timeout 8 --max-time 25` and automatic Debian `apt` `nodejs npm` fallback when `deb.nodesource.com` is slow or unreachable
- **Faster 5s Project Sync & Receipt Self-Healing Across Manual/Scheduled/Probe Runs (`src/crawler_management/service.py`)**:
  - Lowered Worker `project_sync.poll_seconds` from `15s` to `5s` and added automatic 24h deployment grant + receipt wait self-healing in `create_run()`, `create_schedule()`, and `probe_runtime_environment()` for SpiderPro tasks and previously granted workers
- **Online IDE Empty `0`-Byte Files (`__init__.py`), Non-Root `/root` Path Guard & Universal SDK `.pth` Injection (`src/crawler_management/service.py`, `deploy/docker-worker/sp_discover.py`)**:
  - Allowed `0`-byte files (such as `__init__.py` or `.gitkeep`) in `publish_project_version_from_edits()`
  - Replaced unguarded `Path(ep).is_file()` with `_safe_is_file(ep)` in `create_distributed_environment()` to prevent `PermissionError` under non-root `spiderpro (uid=10001)`
  - Bundled `sdk/spiderpro_telemetry.py` into all Docker/Linux/Windows Worker ZIPs and auto-injected `spiderpro_sdk.pth` into newly created virtual environments

## [v1.0.18] - 2026-12-03

### Improved
- **Auto-Backfill Resume on Healthy Partial Timeout**: `_patrol_auto_backfill_partial_failures()` now tracks runs across both active and retired schedule revisions (preserving ownership when a task's timeout/template is edited mid-run) and automatically dispatches the configured checkpoint resume (`backfill_template_id`) if an in-flight run reaches `TIMED_OUT` with healthy partial progress (`0 < progress_current < progress_total`, health `>= 80%`).

## [v1.0.17] - 2026-12-03

### Improved
- **Horizontally Scrollable & Drag-Slidable Task Telemetry Strip**: `.tp-crawl-progress-stats` and `.tp-crawl-progress-title` on `/tasks` cards now support smooth horizontal scrolling, mouse-wheel horizontal panning, and click-and-drag swiping so multi-metric telemetry (`成功率 / 健康 / 成功 / 失败 / 入库 / 重试`) is never clipped on narrower or DPI-scaled screens.
- **Wider Main Task Column**: Compacted fixed right-side schedule/action column widths (`326px` + `372px`) and enforced `overflow: hidden` on `.tp-task-main` to give task progress boxes additional breathing room without sacrificing vertical alignment.

## [v1.0.16] - 2026-12-03

### Fixed & Improved
- **Cross-Midnight 24h Cycle Telemetry Retention**: Backend `list_spiderpro_tasks()` and `/tasks` Web UI `isTaskRunTodayOrLive()` now preserve run telemetry and completion progress across midnight for tasks executed within the last 24 hours (such as daily evening `22:00` schedules), labeling prior-evening runs clearly (`上轮 (MM-DD HH:MM) · 采集进度 ...`) and distinguishing minor partial network anomalies (`局部异常`) from hard failures.
- **Explicit Idle Multi-Day Schedule Status**: Tasks whose previous run was more than 24 hours ago (e.g. `*/3` multi-day Cron schedules) now display `上次已于 MM-DD HH:MM 运行 · 本轮待触发 · 下次计划 ...` instead of `今日待运行`.
- **Resilient Background & Focus Auto-Refresh**: `/tasks` now keeps a lightweight 15-second silent poll when idle (2.5 seconds while active runs exist), survives transient fetch errors via `finally` scheduling, and refreshes immediately on both tab `visibilitychange` and window `focus`.

## [v1.0.15] - 2026-12-02

Task card layout alignment, production scalability & quota hardening, clean open-source repository pruning, and streamlined source-only GitHub Releases.

### Fixed & Improved
- **Task Management Card Equal-Width & Column Alignment (`src/crawler_management/spiderpro/app.js`, `src/crawler_management/spiderpro/redesign.css`)**:
  - Switched `.tp-task-card-with-chk` and `.tp-horiz-card` to deterministic fixed CSS Grid columns (`24px minmax(0, 1fr) 348px 396px`) so the command box, progress box, schedule rule, next/last run timestamps, and right-hand action buttons align identically across every row regardless of active `Stop` or `Backfill` buttons
  - Enforced `width: 100%` across `.tp-task-main`, `.tp-cmd-code-line`, and `.tp-crawl-progress-box`, added a clean `.tp-crawl-progress-box.is-idle` strip for idle tasks, and kept the `▤` log icon column aligned across all rows
- **Production Quota, Ephemeral Probe Cleanup, SQL Planner & Concurrency Hardening (`src/crawler_management/projects.py`, `src/crawler_management/service.py`, `src/crawler_management/management_listener.py`, `src/crawler_management/worker_listener.py`, `deploy/scripts/public_ui_proxy.py`)**:
  - Raised default `ProjectStore.max_versions` from `100` to `5,000` (configurable up to `100,000`) and added `remove_ephemeral()` + grant revocation after one-shot remote IDE debug bundles and offline package installs so ephemeral archives never consume version quota or disk space
  - Rewrote `collect_worker_telemetry()` to use a bounded `CROSS JOIN LATERAL` lookup over the latest 3 runs instead of sorting all historical worker stream chunks, and added `pg_class.reltuples` fast-path estimation for `stream_records_count` above 100k chunks
  - Bounded in-memory `_portable_heartbeats` (LRU 512) under lock and immediately evicted entries upon `node` `DELETE`
  - Raised Uvicorn `limit_concurrency` (`64` on worker artifacts, `128` on management HTTPS) and added `GET /` -> `302 /spiderpro` root redirect in `public_ui_proxy.py`
  - `upgrade-master.sh` now automatically cross-compiles `worker-bins/` from Go source when a Go toolchain is present on native Linux Master hosts
- **Open-Source Repository Cleanup & Source-Only Releases (`.github/workflows/release.yml`)**:
  - Streamlined GitHub Releases to publish clean release notes with source archives only (`Source code (zip)` and `Source code (tar.gz)`), removing prebuilt binary asset clutter
  - Removed legacy internal staging utilities and enforced automated leak guards against local cluster node/project identifiers

## [v1.0.14] - 2026-12-02

Distributed Online IDE execution, offline package delivery, cross-node environment sync, standalone Docker Worker completeness, and scheduler/grant self-healing hardening.

### Fixed
- **Remote Worker Online IDE `debug-run` & `debug-code` (`src/crawler_management/service.py`)**:
  - Routes `/api/v1/projects/{id}/debug-run` and `/api/v1/environments/runtimes/{id}/debug-code` directly to online remote Linux/Docker/Windows workers via `sp_discover.py` (`debug_bundle`, unpacking inside `<install_dir>/runs` so both remote Python venv packages and persistent `<install_dir>/node_modules` ESM/CommonJS imports resolve identically to production runs)
  - Supports multi-megabyte project debug bundles via `--shell-file _sp_payload.json` + `_sp_bundle.zip` without exceeding the `4096`-byte `crawler.task.v2` `argv` limit
  - Guards local path checks against `PermissionError` under hardened systemd units and falls back to `sys.executable` cleanly instead of returning `503 MANAGEMENT_UNAVAILABLE`
- **Real Offline `.whl` / `.tar.gz` / `.tgz` / `.zip` Delivery & Persistent Worker `npm` Installs (`src/crawler_management/service.py`)**:
  - `manage_env_admin_or_offline(..., action="OFFLINE_PKG")` now transmits and installs the uploaded archive bytes on local or remote workers (`--no-index --find-links` first, mirror fallback if transitive dependencies are required) instead of discarding uploaded bytes
  - Remote `npm install -g` / `npm uninstall -g` now also mirrors into `--prefix <install_dir>` (`<install_dir>/node_modules`) when writable so Node ESM/CommonJS imports inside worker task directories persist across container recreations and non-root setups
- **Continuous Cron Scheduling, 24h Deployment Grant Renewal & On-Demand Trigger Self-Healing (`src/crawler_management/api.py`, `src/crawler_management/service.py`)**:
  - Background daemon continues running `run_automation_tick()` when unattended alert patrol notifications are paused, and `run_automation_tick()` automatically renews expiring 24h project deployment grants
  - `trigger_schedule()` self-heals missing/expired deployment receipts for SpiderPro tasks (including pool failover workers), and `register_project_version()` auto-deploys & syncs bound SpiderPro tasks on raw ZIP uploads
- **`uv venv --seed`, `sync_environment_to_nodes`, Proxy-Aware Webhook URLs, Quickstart SAN Refresh & Standalone `deploy/docker-worker` (`src/crawler_management/service.py`, `src/crawler_management/api.py`, `deploy/quickstart/entrypoint.py`, `deploy/docker-worker/sp_discover.py`)**:
  - Passes `--seed` to `uv venv` so `python -m pip` is always present inside newly created virtual environments
  - `sync_environment_to_nodes()` skips uninstalled (`removed`) entries and avoids double `==` on compound PEP 440 specs
  - `manage_workflow_webhook()` honors `X-Forwarded-Host` and `X-Forwarded-Proto` behind `public_ui_proxy.py`
  - Docker Quickstart `ensure_pki()` tracks `.public-ui.sans` (including detected `edge_ip`) and re-issues `public-ui.crt` when `SPIDERPRO_PUBLIC_HOST` changes
  - Bundles `sp_discover.py` directly inside standalone `deploy/docker-worker/`

## [v1.0.13] - 2026-12-02

Long-running live log viewer hardening in the SpiderPro Web UI: drains remaining buffered chunks after task completion before stopping polling, prevents live tail freeze after backtracking earlier history, caps multi-hour in-memory drawer lines, survives transient network errors without blanking rendered logs, and opens active runs directly at the latest tail on the run detail page.

### Fixed
- **Long-Running Live Log Drawer & Run Detail Viewer (`src/crawler_management/spiderpro/app.js`)**:
  - `refreshTpLogDrawer()` now keeps auto-polling until `!isActive && !tpDrawerState.hasMore` (draining up to 8 pages per tick) so final chunks are never dropped when a long-running task finishes
  - Automatically clears `preferHeadWindow` when scrolling back near the live bottom and bounds live-streaming `logLines` memory to `20,000` lines (`hasEarlier=true`) so multi-hour terminals stay responsive without freezing or leaking browser memory
  - Preserves already-rendered logs during transient incremental poll errors (showing an inline retry hint in the footer instead of blanking the terminal)
  - `loadRun()` now opens active (`RUNNING`) runs directly at the latest tail (`tail=true`) with a 2 MiB rolling DOM tail cap and auto-scroll on `loadMore()`

## [v1.0.12] - 2026-12-02

Environment lifecycle and distributed Python package installation fixes discovered during live Docker Worker task migration: deactivated unbound system-path environments can now be cleanly deregistered, compound PEP 440 pip version ranges no longer fail with `503 MANAGEMENT_STORAGE_UNAVAILABLE`, distributed venv creation avoids redundant double `pip install`, and the UI proxy upstream timeout supports heavy package installs.

### Fixed
- **Deactivated Unbound System-Path Environments Stuck Undeletable (`src/crawler_management/service.py`)**:
  - `_evaluate_runtime_protection()` now accepts `enabled: bool = True`: environments with bound tasks (`task_count > 0`) and active OS-core runtimes (`/usr/bin/*`, `/bin/*`, `C:\Windows\*`) remain protected, while already-disabled (`enabled=False`) environments with `0` bound tasks can be cleanly deregistered without touching the host filesystem
  - `_execute_true_runtime_uninstall()` isolates deactivated system-path cleanup as strictly deregister-only (never cascade-deleting active profiles sharing the path and never poisoning `env_excluded` / `envscan`)
  - `delete_worker_node()` now automatically deregisters unbound (`task_count == 0`) environments on the deleted node while preserving bound profiles as disabled until their tasks are rebound
- **Compound PEP 440 Version Ranges Causing `503 MANAGEMENT_STORAGE_UNAVAILABLE` (`src/crawler_management/service.py`)**:
  - `install_runtime_package()` now passes the full compound version specifier (e.g. `curl_cffi>=0.15.0,<1`) to `pip install` while normalizing `version_spec` via `_normalize_db_pip_version_spec()` to satisfy PostgreSQL `platform_runtime_package_revisions` `CHECK(version_spec ~ '^[A-Za-z0-9][A-Za-z0-9._+-]{0,63}$')`
- **Single Mirror-Accelerated `pip install` & Extended UI Proxy Timeout (`src/crawler_management/service.py`, `deploy/scripts/public_ui_proxy.py`)**:
  - `create_distributed_environment()` now creates the remote isolated venv first (`packages: []`) and performs a single configured-mirror, exit-code-checked `install_runtime_package()` pass (and forwards `pypi_index_url` to `create_managed_venv`)
  - `public_ui_proxy.py` raises default upstream timeout from `90s` to `300s` (configurable via `SPIDERPRO_UPSTREAM_TIMEOUT_SEC`) so heavy package installs do not prematurely return `502`

## [v1.0.11] - 2026-12-02

Real-machine Windows & Linux Docker one-click Worker onboarding fixes (CA/binary auto-discovery, pinned-CA multi-NIC TLS resilience, re-adding deleted/disabled workers, stale environment cleanup on delete, tombstoned default-env handling on rejoin, honest startup verification) and streamlined GitHub Release assets.

### Fixed
- **Automatic Master CA, Public UI Cert & Worker Binary Discovery (`src/crawler_management/service.py`)**:
  - `_read_master_public_ca_pem()` and `_maybe_provision_worker_mtls_bundle()` now automatically discover `<master_root>/secrets/public-ui/tls.crt`, `<master_root>/secrets/worker-ca/{ca.pem,ca.key}`, `<master_root>/pki/{ca.crt,ca.key}`, and `<master_root>/worker-bins/` when explicit `SPIDERPRO_*` env vars are not set—enabling full mTLS-ready one-click bundles on native Linux systemd Masters as well as Docker Quickstart
- **Pinned-CA TLS Verification Across Self-Signed & Multi-NIC/NAT/VPN Masters (`src/crawler_management/service.py`, `deploy/docker-worker/worker_daemon.py`)**:
  - Clears Python 3.13 `VERIFY_X509_STRICT` on bundled Master self-signed certs while keeping `ssl.CERT_REQUIRED` against the pinned `master_ui_ca.pem` / `tls/ca.pem`
  - Automatically falls back to `check_hostname=False` with strict `ssl.CERT_REQUIRED` against the pinned CA when accessing Master over a secondary NIC/NAT/VPN IP not listed in initial SANs
- **Re-Adding Previously Deleted or Disabled `worker_id` (`src/crawler_management/service.py`)**:
  - `issue_worker_join_token()` now re-activates `crawler.workers.status='ACTIVE'` via `crawler.set_worker_registry_status` even when reusing a historical onboarding record—fixing `HTTP 401` on `/join` and `WORKER_DISABLED` on mTLS reconnect
  - `delete_worker_node()` now disables all stale runtime profiles bound to the deleted node and clears stale `env_excluded:*` / `envscan:*` metadata so re-adding the same `worker_id` on a new host or container starts clean
  - `join_worker_with_token()` now checks visible (`include_deleted=False`) runtimes before reviving disabled profiles and automatically allocates a fresh visible profile ID (e.g., `<worker_id>-docker-py311`) when the legacy `<worker_id>-default-env` was tombstoned in `platform_env_admin_revisions`, plus passes real `clean_arch` for auto-created Node.js profiles
- **Honest Windows One-Click Startup & UI Bundle Status (`src/crawler_management/service.py`, `src/crawler_management/spiderpro/app.js`)**:
  - `start_worker.ps1` sets UTF-8 console encoding (`[Console]::OutputEncoding = [System.Text.Encoding]::UTF8`) to prevent garbled Chinese output and actively waits for `Joined Master:` in `worker_daemon.out.log` (exiting non-zero with exact diagnostics instead of printing `[OK]` on connection failure)
  - Web UI `+ 添加节点` result title accurately distinguishes complete mTLS bundles from probe-only bundles based on `mtls_ready` and `*_agent_bundled`
- **Streamlined Release Assets (`.github/workflows/release.yml`)**:
  - Removed the duplicate `crawler-monitor.zip` asset (already provided by GitHub's auto-generated `Source code (zip)`), leaving the 6 static Go binaries + 6 `.sha256` + `SHA256SUMS.txt` (13 assets)

## [v1.0.10] - 2026-12-02

Long-running high-log-volume streaming endurance fixes, PostgreSQL migration `0047` (automatic lease renewal & worker lifecycle), pluggable project-agnostic telemetry engine, one-click Windows/Docker Worker onboarding E2E hardening, and deep-audit fixes across API bounds, proxy throughput, and upgrade scripts.

### Added
- **Pluggable Project-Agnostic Telemetry Engine (`src/crawler_management/telemetry.py`, `src/crawler_management/telemetry_adapters.py`, `sdk/spiderpro_telemetry.py`, `docs/guide/10-telemetry-sdk.md`)**:
  - Replaced hardcoded project-specific log regexes in `service.py` with a clean layered telemetry architecture: Standard Protocol (`SPIDERPRO-EVENT` JSON lines, highest priority) → Pluggable Framework Adapters (Scrapy stats, generic `progress=x/y`, HTTP status, error lines; configurable via `SPIDERPRO_TELEMETRY_ADAPTERS`) → Custom JSON regex rules (`SPIDERPRO_TELEMETRY_RULES_JSON` / `SPIDERPRO_TELEMETRY_RULES_FILE`)
  - Extended zero-dependency `SpiderProReporter` with `record_batch()` and `record_retry()`, and de-hardcoded all UI placeholders, deployment scripts (`ui5_assets.py`, `inspect-worker-host.ps1`), and documentation examples
- **PostgreSQL Migration `0047` (`migrations/0047_auto_lease_and_worker_lifecycle.sql`)**:
  - Adds automatic lease-renewal and worker lifecycle support in the forward-only migration ledger (updating `migrations/manifest.json` and `deploy/scripts/upgrade-master.sh`)
- **Automated Tag-Triggered Release Publishing & Expanded Quickstart CI (`.github/workflows/release.yml`, `.github/workflows/ci.yml`)**:
  - `release.yml` now triggers on `v*` tag pushes as well as published releases, packaging `crawler-monitor.zip` alongside all 6 static Go binaries and SHA-256 checksums
  - `quickstart-docker-smoke` CI now verifies >8 MiB `/api/v1/workers/join-tokens` responses through `public_ui_proxy.py`, validates generated Windows & Docker Worker ZIPs, and confirms >4 KB `/probe-result` payloads bypass the control-route 4 KB cap

### Fixed
- **Long-Running High-Log-Volume Truncation & Streaming Endurance (`worker/agent/{spool.go,journal.go,live.go,handler.go}`, `worker/exec/exec.go`, `worker/interactive/{protocol.go,client.go,runner.go}`, `gateway/postgres/backend.go`, `src/crawler_management/{service.py,spiderpro/app.js}`)**:
  - Upgraded Worker log spooling to continuous ring-buffer retention with bounded replay quota compaction so multi-hour crawlers emitting tens of megabytes of stdout/stderr never stall, truncate live streaming, or lose tail logs
  - Hardened Gateway batch ingestion (`gateway/postgres/backend.go`), live coalescer, and Web UI tail/earlier-log paging for sustained high-throughput runs
  - Fixed PostgreSQL `0046` PL/pgSQL dollar-quote delimiters (`AS $$` / `END $$;`) for strict migration runners
- **One-Click Windows & Docker Worker Onboarding E2E Hardening (`src/crawler_management/service.py`, `deploy/quickstart/{Dockerfile,entrypoint.py}`, `deploy/scripts/{public_ui_proxy.py,onboard_worker_node.py}`, `deploy/docker-worker/{Dockerfile,docker-compose.yml,worker_daemon.py}`)**:
  - Cross-compiles and bundles Linux (`amd64`/`arm64`) & Windows (`worker-agent.exe`, `interactive-runner.exe`) binaries inside the Quickstart Master image and wires CA/binary env vars into `entrypoint.py` (`max_concurrent_offers: 4`)
  - Raised `public_ui_proxy.py` upstream response cap from 8 MiB to 64 MiB (with `Content-Disposition` passthrough) so 19+ MiB Worker join-token bundles never truncate mid-JSON
  - Hardened generated Windows Worker packages: UTF-8 BOM `start_worker.ps1` (for PowerShell 5.1 GBK/CP936 locales), UTF-8 no-BOM JSON (`etc\worker.json` / `etc\runner.json`), ASCII `.bat` launchers, native Windows backslashes, strict `icacls` SID DACLs, detached background startup (`Start-DetachedWorkerProcess` via WMI Session 0 breakaway + Python `close_fds=True` `CREATE_NO_WINDOW`), and `python -u` + `flush=True`
  - Hardened generated Docker Worker bundles: removed nonexistent `/usr/bin/python3`, added `chmod 0700 /data` & named `worker_data:/data` volume, safe Compose service names for dotted `worker_id`s, ARM64 binary selection, `wait -n` dual supervision, and single-pass certificate signing
  - Fixed `sp_discover.py` on Windows (managed `envs/` discovery, skip Microsoft Store `WindowsApps` stub, `CREATE_NO_WINDOW`), `provision_runtime_profile` `VENV_SYNC`/`NPM_CI` filtering, and `onboard_worker_node.py` tombstone auto-clearing
- **Deep Audit Fixes Across API, Scheduler, Upgraders & Security (`src/crawler_management/{api.py,service.py}`, `worker/control/store.go`, `deploy/scripts/{upgrade-master.sh,upgrade-worker.sh}`)**:
  - Expanded `BodyBounds` `large_json` (2 MiB) to `/probe-result`, `/bootstrap-complete`, `/provision`, `/shell`, `/environments/distributed`, `/ai/chat`, `/settings/env-vars`, `/(spiderpro|taskpyro)/(tasks|entities)`, `/templates/catalog`, `/workflows`, and `/projects/git-sync` while keeping strict 4 KB limits on control routes
  - Fixed backfill timeout inheritance (removed 2-hour cap), paused-schedule edit warning, `git-sync` 45s timeout & `--` option-injection guard, patrol alert `LIMIT 200`, real `arch` reporting on Worker join, `quickstart-operator` password changes, AI 2 MiB read cap + `reasoning_content` fallback, and SMTP `ssl.create_default_context()`
  - Fixed `upgrade-master.sh` `_Adapter.transaction()` for `SPIDERPRO_PG_DSN` migrations, `onboard_worker_node.py`/`rotate_worker_mtls_cert.py` sync, and `worker-artifacts.service` restart (pure LF)
  - Fixed `upgrade-worker.sh` to inspect all Go OS threads (`/proc/<MainPID>/task/*/children` + `pgrep -P`) and support `etc/worker.json` (pure LF)

## [v1.0.9] - 2026-12-01

3-layer configurable per-worker parallel execution (`1..16`, including Windows headed interactive runs), Worker journal auto-compaction beyond 64 attempts, unaccepted `LEASED` cancel loop fix (PostgreSQL migration `0046`), and Gateway reconnect recovery self-healing for orphaned/expired-terminal Redis PEL entries with handshake offline rollback.

### Added
- **3-Layer Multi-Task Parallel Execution (`1..16` per Worker)**:
  - **Gateway (`gateway/server/server.go`, `gateway/daemon/config.go`, `gateway/daemon/runtime_config.go`)**: Added `max_concurrent_offers` (`1..16`, default `1`), replaced scalar `inFlightDispatch` with a multi-slot `inFlight` map + N-slot `offerReady` semaphore supporting out-of-order terminal completion, and raised `outboundQueueCapacity` from `64` to `256`
  - **Worker Agent (`worker/agent/config.go`, `worker/agent/agent.go`, `worker/cmd/worker-agent/main.go`)**: Opened `max_concurrent_tasks` to `1..16`, converted single `active *attempt` to concurrent `active map[string]*attempt` with per-dispatch isolated streaming/termination/cancellation while still rejecting concurrent attempts for the same `RunId` and returning `WORKER_AGENT_BUSY` over capacity
  - **Windows Headed InteractiveRunner (`worker/interactive/runner.go`, `worker/interactive/pipe_windows.go`, `worker/interactive/pipe_server_windows.go`, `worker/cmd/interactive-runner/main.go`)**: Opened `max_concurrent_runs` to `1..16` with a fixed N-slot persistent Named Pipe pool (slot 0 preserves `FILE_FLAG_FIRST_PIPE_INSTANCE` anti-squatting, per-slot DACL, `PIPE_REJECT_REMOTE_CLIENTS`, and kernel PID→SID verification) and semaphore-bounded concurrent desktop-session child execution
- **Expanded Static Release Binaries (`.github/workflows/release.yml`)**:
  - Release CI now cross-compiles and attaches `gateway-daemon-linux-amd64`, `gateway-daemon-linux-arm64`, and `interactive-runner-windows-amd64.exe` alongside `worker-agent-*` binaries and `.sha256` / `SHA256SUMS.txt` checksums

### Fixed
- **Worker Local Journal & Session 64-Attempt Quota Compaction (`worker/agent/journal.go`, `worker/agent/agent.go`)**:
  - `Journal.admit` now compacts oldest fully committed records (`Phase=="RESULT"`, `TerminalAck==true`, all data chunks acked, and different `RunId`) when adding a new attempt would exceed `maxAttempts` (`64`) or `journalLimit` (`24 MiB`), while never evicting unacknowledged or same-`RunId` fencing records
  - Added `pruneCommittedAttempts` in long-lived Worker sessions so the 65th task no longer triggers `WORKER_AGENT_REPLAY_QUOTA` disconnects
- **Unaccepted `LEASED` Task Cancel Infinite Retry Loop (`migrations/0046_cancel_unaccepted_leased_attempt.sql`, `src/crawler_management/service.py`, `worker/agent/agent.go`, `gateway/controlplane/service.go`)**:
  - Added forward-only migration `0046` (`crawler.cancel_unaccepted_leased_attempt`) to atomically cancel unaccepted `LEASED` runs/attempts immediately in PostgreSQL, record `dispatch_resolutions`, and mark pending `control_intents` stale (`CANCELLED_BEFORE_ACCEPT`), with `SAVEPOINT` fallback in `service.py` for pre-`0046` databases
  - Hardened `worker/agent/agent.go` to log `WORKER_AGENT_CONTROL_IGNORED` instead of tearing down healthy gRPC sessions on `CancelTask`/`LeaseRenew` for unknown dispatches
  - Added bounded exponential backoff (`5s → 10s → 20s → 40s → 60s` cap) in `gateway/controlplane/service.go` on repeated `CONTROL_DOWNSTREAM_SEND_FAILED` retries
- **Gateway Reconnect Recovery Orphan/Terminal PEL Self-Healing & Handshake Offline Rollback (`gateway/postgres/backend.go`, `gateway/daemon/recovery.go`)**:
  - `RecoverPendingDeliveries` now discards provably unrecoverable Redis PEL entries via `StaleDeliveryDiscarder.DiscardStale` when `crawler.outbox_messages` no longer contains the `dispatch_id` (post-purge orphan) or when the current attempt is already in a terminal state with an expired lease and no `dispatch_resolutions` row—preventing permanent reconnect head-of-line blocking while preserving strict fail-closed checks on cross-worker mismatches, tampered bindings, unresolved superseded generations, and `S4` post-commit resolution recovery
  - `recoveryBackend.RecordHello` now rolls back worker presence via `MarkWorkerOffline` whenever `EnsureGroup` or `RecoverPendingDeliveries` fails after committing `ONLINE`, preventing workers from showing falsely online in the UI

## [v1.0.8] - 2026-11-30

Prevent environment discovery rescan from resurrecting deleted environments/duplicate aliases and prioritize canonical runtimes in Python version listings.

### Fixed
- **Environment Discovery Rescan Resurrection Guard (`src/crawler_management/service.py`)**:
  - `discover_worker_environments(..., force_rescan=True)` now matches active (non-deleted) profiles before deleted profiles and skips paths belonging to explicitly deleted Python/Node.js profiles instead of reviving deleted duplicate aliases (such as stale aliases sharing `/usr/bin/python3`) or operator-deleted environments
- **Canonical Runtime Priority in Python Version Manager (`src/crawler_management/service.py`)**:
  - `list_managed_python_versions` prioritizes enabled canonical `{worker_id}-*` profiles (oldest `created_at` first) so duplicate aliases never shadow the canonical host runtime or appear falsely protected
- **Clear Protected Row Indicator in Environment Action Popover (`src/crawler_management/spiderpro/app.js`)**:
  - Visually labels `#tp-erm-delete` as `🛡 受保护不可删除` with the exact protection reason tooltip on protected system/master/in-use environments

## [v1.0.7] - 2026-11-30

Environment deletion fix for project & host-shared runtimes, Windows headed browser task mode, deployment-receipt-gated schedule updates, Worker re-onboarding tombstone auto-clear, sanitized Worker pre-start rejection logs, and streamlined today-only/live task cards.

### Fixed
- **Project & Host-Shared Environment Deletion (`src/crawler_management/service.py`, `src/crawler_management/spiderpro/app.js`)**:
  - Removed the rigid `409 MANAGEMENT_ENVIRONMENT_NOT_MANAGED` gate in `_execute_true_runtime_uninstall` when physical directory removal is unavailable: non-protected project virtual environments (e.g., root-owned or offline-node venvs) and host-shared general runtimes (Miniconda base, NVM/Node.js, `/usr/local/bin/python3`, etc.) now cleanly deregister from SpiderPro, disable their runtime profile, and add their executable paths (both Python and Node.js) to the worker exclusion list so rescanning does not re-import them—without ever deleting host-shared directories on disk
  - Kept strict `409 MANAGEMENT_ENVIRONMENT_PROTECTED` protection for OS core interpreters (`/usr/bin/*`, `C:\Windows\*`), local Master runtime, and environments with active tasks
  - Aligned `list_managed_python_versions` active-task protection counting with `_active_runtime_task_counts` so deleted tasks and retired schedules no longer leave stale protection locks on Python versions
  - Moved protection verification before `pyver DELETE` tombstone insertion in `record_entity_lifecycle` so rejected `409` deletes never leave orphan tombstones
  - Added Node.js path un-exclusion on `create_distributed_environment` and updated UI toast messaging to clearly distinguish physical uninstall vs. platform-only removal
- **Deployment-Receipt-Gated Auto-Sync & Create-Before-Retire Schedule Updates (`src/crawler_management/service.py`)**:
  - Added bounded `_wait_for_deployment_receipts` polling (`20s`) before `_auto_sync_project_tasks_version` advances active schedules, preventing scheduled tasks from switching to an unready project SHA on remote Workers
  - Switched `upsert_taskpyro_task` to create the replacement schedule (or `IMMEDIATE` run) before retiring the previous active schedule so transient admission/deployment failures never disable a running schedule
- **Worker Re-Onboarding Tombstone Auto-Clear (`src/crawler_management/service.py`)**:
  - `register_worker_onboarding` now writes a `node` `UPSERT` revision in `platform_entity_revisions`, clearing stale `DELETE` tombstones so re-registering a previously deleted `worker_id` becomes immediately visible in Web UI
- **UTF-8 Python Output Default (`src/crawler_management/service.py`)**:
  - Automatically defaults `PYTHONIOENCODING=utf-8` alongside `PYTHONUNBUFFERED=1` for Python task templates so Windows Workers emit clean UTF-8 logs
- **Sanitized Worker Pre-Start Rejection Logging (`worker/agent/handler.go`, `worker/agent/prestart_failure_test.go`, `docs/CRAWLER_ONBOARDING_AND_OPS.md`)**:
  - Emits path-free, payload-free stable diagnostic codes (`WORKER_AGENT_PREPARE_REJECTED` / `WORKER_AGENT_PRESTART_REJECTED`, e.g., `WORKER_PROJECT_CONTENT_INVALID`, `WORKER_RUNTIME_NOT_ALLOWED`) in Worker logs when tasks fail before process start, and documents read-only cache troubleshooting

### Added
- **Windows Headed Browser Task Mode (`src/crawler_management/api.py`, `src/crawler_management/service.py`, `src/crawler_management/spiderpro/index.html`, `src/crawler_management/spiderpro/app.js`)**:
  - Added `headed` boolean toggle to task creation/editing, template catalog, and backfill/auto-sync flows; emits `worker_selector: {"worker_id": ..., "os": "windows", "interactive": true}` to route headed browser crawlers into an active Windows desktop session via `CrawlerInteractiveRunner`
- **Streamlined Task Cards & Today-Only / Live Progress Metrics (`src/crawler_management/service.py`, `src/crawler_management/spiderpro/app.js`)**:
  - Removed cluttered grey tag chips from task cards to focus directly on the execution command and real-time crawl progress
  - Scoped task card progress, success/failure rates, and error badges to today (`Asia/Shanghai` 00:00–24:00) or currently running (`RUNNING`/`LEASED`) executions so stale previous-day metrics reset cleanly after midnight

## [v1.0.6] - 2026-11-30

Automated Go `worker-agent` Release binary publishing and one-command atomic Worker upgrade pipeline.

### Added
- **Standalone Linux Worker Atomic Upgrader (`deploy/scripts/upgrade-worker.sh`)**:
  - Downloads official prebuilt `worker-agent-linux-<arch>` binaries from GitHub Releases with strict `.sha256` verification (falling back to local `go build` when a Go toolchain is present, or `--binary <file>` for offline upgrades)
  - Validates new binary against `/home/crawler-platform-worker/etc/worker-agent.json --check-config` and inspects `/proc/<MainPID>/task/<MainPID>/children` to refuse interrupting active crawler runs (exit code `42`, overrideable via `--force`)
  - Atomically swaps `bin/worker-agent`, rotates the hardened preflight SHA-256 pin in `deploy/preflight/crawler-platform-worker-worker.sh`, verifies `LINUX_SERVICE_PREFLIGHT_OK`, restarts `crawler-platform-worker-worker.service`, and auto-rolls back on any failure
- **Co-Located Worker Sync in `deploy/scripts/upgrade-master.sh`**:
  - Installs/updates `deploy/scripts/upgrade-worker.sh` atomically and automatically syncs co-located `/home/crawler-platform-worker/bin/worker-agent` after Master health verification (skippable via `--skip-worker`, never blocking or rolling back Master on active crawler tasks)
- **Automated Release Binary CI (`.github/workflows/release.yml`)**:
  - Automatically cross-compiles static (`CGO_ENABLED=0`) `worker-agent-linux-amd64`, `worker-agent-linux-arm64`, and `worker-agent-windows-amd64.exe` binaries with `.sha256` and `SHA256SUMS.txt` and attaches them to every published GitHub Release
- **CI & Unit Regression Coverage**:
  - Added `upgrade-worker.sh` sandbox `--check-config`, atomic swap, and preflight SHA-256 pin rotation checks to `quickstart-docker-smoke` CI and `tests/test_system_update.py`

## [v1.0.5] - 2026-11-30

Proxy Slowloris/concurrency hardening, operator RBAC tightening, thread-safe bounded service caches, 200-event alert history retention, Compose env passthrough, Go download timeout guard, and 100% Web UI table pagination coverage.

### Fixed
- **Public UI Proxy Slowloris & Concurrency Protection (`deploy/scripts/public_ui_proxy.py`)**:
  - Kept active `CLIENT_SOCKET_TIMEOUT_SEC` (`60.0s`) on client sockets after TLS handshake (removed `tls_sock.settimeout(None)`) and bounded concurrent connections via `threading.BoundedSemaphore(MAX_CONCURRENT_REQUESTS=128)` returning `503 PROXY_CONCURRENCY_LIMITED` when saturated
- **Operator RBAC Hardening (`src/crawler_management/api.py`)**:
  - Tightened `POST /api/v1/environments/mirrors/speed-test` and `POST /api/v1/ai/messages/clear` from `Depends(principal)` to `Depends(operator)` so `readonly` users receive `403`
- **Thread-Safe Bounded In-Memory Caches (`src/crawler_management/service.py`)**:
  - Added `self._cache_lock` and `OrderedDict` LRU eviction caps across `_run_tpl_cache` (`2048`), `_live_pkg_cache` (`128`), `_local_master_wid_cache` (`256`), and `_entity_map_cache` (`32`), eliminating concurrent dict mutation hazards and unbounded growth in `_resolve_runs_ownership`
- **Alert History Retention Cap (`src/crawler_management/service.py`)**:
  - Raised `alert_history` persistence cap across all 6 write paths from hardcoded `50` to `ALERT_HISTORY_MAX_EVENTS = 200` to match the new `10/20/50` pagination UI
- **Worker Project Archive Download Client Timeout (`worker/agent/project_download.go`)**:
  - Applied `copyClient.Timeout = bounded` unconditionally so the default `120s` download deadline is always enforced on `http.Client` as well as request context
- **Quickstart Docker Compose Environment Passthrough (`deploy/quickstart/docker-compose.yml`)**:
  - Passed through `TZ` (`Asia/Shanghai` default), `SPIDERPRO_GITHUB_REPO`, and `SPIDERPRO_GITHUB_TOKEN` into the `master` container

### Added
- **Final 3 Admin/Settings Tables Paginated (`src/crawler_management/spiderpro/`)**:
  - Added `.tp-std-pager` (`10 / 20 / 50`) pagination to **Users & Roles** (`#tp-users-pager-bar`, resetting to page 1 on filter/sort), **Global Environment Variables** (`#tp-envvars-pager-bar`), and **Installed Python Versions** (`#tp-pyvers-pager-bar`), covered by automated UI behavior test #55

## [v1.0.4] - 2026-11-30

Atomic self-updating `upgrade-master.sh` fix (prevents Bash in-place overwrite parse error during cross-version upgrades).

### Fixed
- **Atomic Inode-Swap Self-Update (`deploy/scripts/upgrade-master.sh`)**:
  - Wrapped the full upgrade routine inside `main() { ... }; main "$@"` so Bash parses the entire script into memory before execution
  - Replaced in-place `cp -a ... upgrade-master.sh` with `atomic_install_file` (`cp` to temp file + `chmod` + atomic `mv -f`) so updating `upgrade-master.sh` across versions of different byte lengths never corrupts the active script's read offset
  - Also atomically upgrades `bin/public-ui-proxy.py` and `bin/nightly-run-audit.py` (with full backup & automatic rollback)

## [v1.0.3] - 2026-11-30

Production stability, anti-bloat hardening, monitoring accuracy, proxy parity, and full detail-table pagination.

### Fixed
- **Alert Rule `FIRING` Deduplication & Idle Patrol Throttling (`src/crawler_management/service.py`)**:
  - `evaluate_alert_rule(..., persist_unchanged_ok=False)` now tracks `last_sample_run_id` and deduplicates unchanged `FIRING` states (same status, observed value, and sample run) within the configured `rule_cooldown_minutes` window (default 30m), stopping 30-second duplicate `alert_events` / `alert_audit` writes during sliding failure windows while still persisting immediately on any state/value/run change or cooldown expiry
  - `execute_unattended_patrol` (`DAEMON_AUTO`) only counts newly persisted firing alerts as activity and raises idle patrol heartbeat persistence interval from 10 minutes (`600s`) to 1 hour (`3600s`), curbing `unattended_patrol_runs` table growth
- **Nightly Readiness Audit Failure Detection (`deploy/scripts/nightly_run_audit.py`)**:
  - Active scheduled (`CRON`/`INTERVAL`) tasks whose latest run is `FAILED` with health rate `< 95%` (or missing) now emit `LAST_RUN_FAILED` (`CRITICAL` when `< 80%` or missing, `WARNING` when `80%..95%`), eliminating silent `[READY]` false negatives in morning digests and `--only-on-issue` alerts
- **Public UI Proxy Whitelist Parity (`deploy/scripts/public_ui_proxy.py`)**:
  - Added the 4 missing notification channel POST routes (`/api/v1/notifications/channels`, `.../state`, `.../test`, `/api/v1/notifications/retry-queue/process`) to `POST_PATHS` and added an automated API↔proxy parity regression guard
- **Upgrader Network Timeout Guards (`deploy/scripts/upgrade-master.sh`)**:
  - Added `--connect-timeout 10 --max-time 20` on GitHub release metadata probes and `--connect-timeout 15 --max-time 180` on tarball downloads so transient network stalls fail cleanly instead of hanging

### Added
- **Unified `10 / 20 / 50` Pagination Across 5 More Detail Tables (`src/crawler_management/spiderpro/`)**:
  - Added `.tp-std-pager` pagination to virtual-env installed packages (`#tp-pip-pager-bar`), persistent files explorer (`#tp-netdisk-pager-bar`), task log archive list (`#tp-log-files-pager-bar`), task run history modal (`#tp-th-pager-bar`), and workflow run history modal (`#tp-wfh-pager-bar`), removing legacy 10/15-row hard caps and covering all 5 tables in automated UI behavior test #54

## [v1.0.2] - 2026-11-30

Alert push history pagination enhancement.

### Added
- **Alert Push History Pagination (`src/crawler_management/spiderpro/`)**:
  - Added standard `.tp-std-pager` pagination bar (`#tp-alt-history-pager-bar`) to **Alerts & Notifications → Recent Alert Push History** with selectable page sizes (`10 / 20 / 50` rows per page, default `10`), range/page counters, and first/prev/next/last navigation controls (full light & dark theme support)
  - Automatically resets to page 1 after sending test alerts or clearing history, keeping clean empty-state layout
  - Added automated UI DOM behavior test #53 in `tests/management_ui_behavior.cjs` covering 25-row pagination, page-size switching (`10` → `20`), and clear-reset behavior

## [v1.0.1] - 2026-11-30

Hardened system-update pipeline, cloud Docker Compose E2E CI, and online VitePress documentation site.

### Added
- **Cloud Ubuntu Docker Compose E2E CI (`quickstart-docker-smoke`)**:
  - Automatically runs `deploy/quickstart/install-master.sh` on every push, verifies zero PostgreSQL 17 / Redis 7 host port exposure, native HTTPS `/healthz` + `/spiderpro` Web UI, plain HTTP `308` redirect, mandatory login (`401` → `200` `HttpOnly; Secure` cookie → server-side logout revocation `401`), `edge-router` TCP `18443` reachability, live GitHub update API check, and non-destructive `upgrade-master.sh` sandbox upgrade with hardened runtime-manifest/pin rotation
- **Online VitePress Documentation Site (`docs/`)**:
  - Built and deployed all 17 chapters + onboarding/ops manual with full-text Chinese search and Mermaid diagram support to GitHub Pages (`https://summer12433.github.io/SpiderPro/`) via `.github/workflows/docs.yml`
  - Added live CI and Online Docs badges to `README.md` and `README_ZH.md`
- **System Update Test Suite (`tests/test_system_update.py`)**:
  - Covers GitHub URL normalization, API rate-limit fallback, Atom XML XXE/DOCTYPE rejection, deploy-mode-aware upgrade commands, and `upgrade-master.sh` / `Dockerfile` contracts

### Fixed
- **Zero-Rate-Limit GitHub Update Check (`src/crawler_management/service.py`)**:
  - Automatically falls back from `api.github.com` (60 req/hr anonymous limit) to `github.com/{repo}/releases.atom` and `releases/latest` redirect; defaults to `summer12433/SpiderPro` and accepts full GitHub HTTPS/SSH URLs
  - Auto-detects Docker Compose vs native Linux systemd deployment mode when generating the recommended upgrade command
- **Production-Safe In-Place Upgrader (`deploy/scripts/upgrade-master.sh`)**:
  - Uses `releases/latest` redirect + `codeload.github.com` download to avoid `api.github.com` rate limits
  - Replaces legacy plain HTTP `sleep 2` check with 30s native HTTPS `/healthz` polling (with loopback `manage.crawler.internal:18445` SNI fallback) and automatic rollback
  - Replaces invalid `--check-or-apply` flag with strict `migrate_database.py --plan` SHA-256 verification plus automatic forward migration via `SPIDERPRO_PG_DSN` or PG17 Docker container
  - Adds hardened systemd runtime-manifest (`etc/python-runtime-manifest.json`) rebuild, preflight SHA-256 pin rotation, ownership/permission hygiene, full rollback, and `--dry-run` / `--app-root` / `--skip-restart` flags
- **Container Version Packaging (`deploy/quickstart/Dockerfile`)**:
  - Copies `VERSION` into `/app/VERSION` so containerized upgrades accurately report the installed release version

## [v1.0.0] - 2026-11-27

Initial open-source production release of **SpiderPro**.

### Added
- **One-Command Master Quickstart (`deploy/quickstart/`)**:
  - `install-master.sh`, `docker-compose.yml`, multi-stage non-root `Dockerfile` (`CGO_ENABLED=0`), and idempotent `entrypoint.py`
  - Isolated `internal: true` network for PostgreSQL 17 and dedicated Redis 7 Streams (zero host DB/Redis ports)
  - Automatic migrations (`0001`–`0045`), least-privilege non-superuser PG login roles, self-signed CA & TLS/mTLS PKI, four-binary `--check-config` preflight, and five-process supervisor
- **Distributed Go mTLS Control & Worker Runtime (`gateway/`, `worker/`)**:
  - Single-port ALPN `edge-router`, `gateway-daemon` with durable PostgreSQL Outbox + Redis PEL + `pacedOfferLoop` dispatch pacing, and native Linux/Windows/Docker `worker-agent`
  - 30-second least-privilege (`SECURITY DEFINER`) automatic lease renewal supporting up to 24-hour (`86400s`) crawler tasks
  - Graceful live-log stream quota muting (never terminates verbose crawlers) and fail-closed `attempt-*` / old version pruner preserving persistent `checkpoints/`
  - Deterministic SHA-256 identity-refresh audit deduplication preventing empty-poll table bloat
- **Management API & Responsive `/spiderpro` Web UI (`src/crawler_management/`)**:
  - 15 core views: Dashboard (2.5s live refresh, 30-day heatmap, 4D node telemetry, Gantt/calendar), Distributed Nodes, Immutable Projects (ZIP/Git/online edits/version pointers/auto Cron sync), Distributed Python/Node Virtual Environments (pip/npm, mirror speed test, Web Shell, remote build), Python/Browser Profiles, Tasks & Cron Schedules (with `--no-fresh` auto/manual backfill & Unattended Patrol Daemon), Visual DAG Workflows & HTTP Webhooks, Live Logs (tail-first >1500-line windowing & `.log` export), Native SVG Metrics, Alerts & Multi-Channel Notifications, Persistent Files, AI Ops Copilot, RBAC Access Control & Unified Audit Trail, and System Settings
  - Mandatory interactive login (`SPIDERPRO_REQUIRE_AUTH=1`), native HTTPS + same-port HTTP → HTTPS `308` redirect, idempotent initial `admin` / `admin123` bootstrap preserving password changes across restarts/upgrades
- **Crawler Telemetry SDK & Operations Toolkit (`sdk/`, `deploy/scripts/`)**:
  - Zero-dependency `SpiderProReporter` (`sdk/spiderpro_telemetry.py`) separating business empty results from technical failures
  - Automated daily PG17 backup (`pg_backup_daily.py`), weekly `--network none` isolated PG17 restore drill (`pg_restore_drill.py`), zero-trust CSR mTLS certificate rotation (`rotate_worker_mtls_cert.py`), incremental deployer (`upgrade-master.sh`), and session/token readiness & WeCom morning digest CLI (`nightly_run_audit.py`)
- **Complete Documentation & CI (`docs/guide/`, `.github/workflows/ci.yml`)**:
  - 17-chapter Chinese User & Operations Manual (`docs/guide/README.md`) covering every feature, API, SDK sample, and 12 FAQs
  - 4-job GitHub Actions CI: Python unit/API suite (360 tests), Go Gateway/Worker suite (20 packages), Node UI DOM behavior suite (52 tests), and Secret/Internal-Leak Guard
