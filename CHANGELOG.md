# Changelog

All notable changes to **SpiderPro** are documented in this file.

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
  - Automated daily PG17 backup (`pg_backup_daily.py`), weekly `--network none` isolated PG17 restore drill (`pg_restore_drill.py`), zero-trust CSR mTLS certificate rotation (`rotate_worker_mtls_cert.py`), incremental deployer (`management_increment.py`), and session/token readiness & WeCom morning digest CLI (`nightly_run_audit.py`)
- **Complete Documentation & CI (`docs/guide/`, `.github/workflows/ci.yml`)**:
  - 17-chapter Chinese User & Operations Manual (`docs/guide/README.md`) covering every feature, API, SDK sample, and 12 FAQs
  - 4-job GitHub Actions CI: Python unit/API suite (360 tests), Go Gateway/Worker suite (20 packages), Node UI DOM behavior suite (52 tests), and Secret/Internal-Leak Guard
