# SpiderPro

<p align="center">
  <strong>Zero-Trust Distributed Crawler Deployment, Scheduling, Telemetry &amp; Operations Platform</strong>
</p>

<p align="center">
  <a href="https://github.com/summer12433/SpiderPro/actions/workflows/ci.yml"><img src="https://github.com/summer12433/SpiderPro/actions/workflows/ci.yml/badge.svg" alt="SpiderPro CI"></a>
  <a href="https://summer12433.github.io/SpiderPro/"><img src="https://img.shields.io/badge/Docs-VitePress%20Online-10b981.svg" alt="Online Docs"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-blue.svg" alt="License: MIT"></a>
  <img src="https://img.shields.io/badge/Python-3.11%2B-3776AB.svg" alt="Python 3.11+">
  <img src="https://img.shields.io/badge/Go-1.26%2B-00ADD8.svg" alt="Go 1.26+">
  <img src="https://img.shields.io/badge/PostgreSQL-17-336791.svg" alt="PostgreSQL 17">
  <img src="https://img.shields.io/badge/Redis-7%20Streams-DC382D.svg" alt="Redis 7 Streams">
  <a href="https://github.com/summer12433/SpiderPro/releases/latest"><img src="https://img.shields.io/github/v/release/summer12433/SpiderPro?color=brightgreen&label=Release" alt="Latest Release"></a>
</p>

<p align="center">
  English | <a href="README_ZH.md">简体中文</a> | <a href="https://summer12433.github.io/SpiderPro/">在线文档站（VitePress）</a> | <a href="docs/guide/README.md">17 章完整手册（Markdown）</a>
</p>

---

**SpiderPro** is an open-source distributed crawler platform engineered for 24/7 unattended production operations. It combines a **Python FastAPI management plane**, **PostgreSQL 17 append-only ledger**, **dedicated Redis 7 Streams dispatch queue**, **Go mTLS Edge/Gateway/Worker runtime**, and a **responsive `/spiderpro` Web UI** — with strict zero-trust boundaries out of the box.

## Architecture

```mermaid
flowchart LR
    UI["Browser / Ops CLI"] -->|"HTTPS TLS 1.2/1.3 (:18446)<br/>HTTP -> HTTPS 308"| Proxy["public_ui_proxy.py<br/>Mandatory Login / HSTS / RBAC"]
    Proxy -->|"Loopback HTTPS (:18445)"| Mgmt["management_api.py<br/>FastAPI + Scheduler + Patrol + Web UI"]
    W["Linux / Windows / Docker Workers<br/>(Outbound-Only mTLS)"] -->|":443 / :18443"| Edge["Go edge-router<br/>Zero-Decrypt ALPN Routing"]
    Edge -->|"h2 -> :18441"| GW["Go gateway-daemon<br/>mTLS + 30s Lease Renewal + Outbox Relay"]
    Edge -->|"http/1.1 -> :18444"| Art["worker-artifacts<br/>mTLS SHA-256 Artifact & Receipt"]
    Mgmt -->|"Least-Privilege Role"| PG[("PostgreSQL 17<br/>Internal Network Only")]
    GW -->|"crawler_gateway / crawler_relay"| PG
    GW <-->|"Streams + PEL"| Redis[("Dedicated Redis 7<br/>Internal Network Only")]
```

## Quickstart (3-Minute One-Command Master Deploy)

Requires Linux with Docker Engine 24+ and Docker Compose v2:

```bash
git clone https://github.com/summer12433/SpiderPro.git
cd SpiderPro/deploy/quickstart
bash install-master.sh
```

What happens automatically:
1. Generates a private `chmod 600` `.env` with cryptographically random PostgreSQL 17 and Redis 7 passwords.
2. Starts **PostgreSQL 17** and **Redis 7** on an isolated `internal: true` Docker network (**zero host ports exposed**).
3. Applies forward-only migrations `0001`–`0048` (Schema v48) and creates least-privilege non-superuser login roles (`crawler_management_login`, `crawler_gateway_login`, `crawler_relay_login`).
4. Issues a self-signed root CA + service TLS/mTLS certificates, runs `--check-config` preflights, launches all Master services plus a built-in `master-local` mTLS worker (Python 3.11 + Debian Bookworm distro Node.js + zero-copy `spiderpro_telemetry` SDK; configurable via `SPIDERPRO_ENABLE_LOCAL_WORKER` / `SPIDERPRO_LOCAL_WORKER_ID`) under a non-root `spiderpro (uid=10001)` container so single-server deployments can run tasks immediately.
5. Opens SpiderPro at `https://<your-host>:18446/spiderpro` with initial administrator **`admin`** / **`admin123`** (please update in **Profile → Change Password** after first login — custom passwords are preserved across all restarts and upgrades).

See [deploy/quickstart/README.md](deploy/quickstart/README.md) for `.env` options, intranet/offline image mirrors, and lifecycle commands.

## Key Capabilities

| Area | Production Highlights |
| --- | --- |
| **Zero-Trust Distributed Runtime** | Outbound-only Worker mTLS (`:443` / `:18443`), zero DB/Redis exposure to Workers, least-privilege PG roles, native Linux systemd / Windows (incl. headful desktop sessions) / Docker Workers |
| **Reliable Long-Running Dispatch** | PostgreSQL Outbox + fencing generations + Redis PEL durable ACK + single-slot `pacedOfferLoop` (zero `WORKER_AGENT_BUSY` drops) + 30s `SECURITY DEFINER` automatic lease renewal up to **24 hours (`86400s`)** |
| **Immutable Releases & Rollback** | SHA-256 content-addressed ZIP uploads (hardened Go `project-cache` zip-bomb/traversal guard), Git auto-sync, online code edit releases, `prod`/`staging` instant rollback pointers, auto Cron version sync |
| **Distributed Virtual Environments** | Cross-node Python `venv` & Node.js environment provisioning, `pip`/`npm` package manager, PyPI/NPM mirror speed test, Web Shell, online debug-code, isolated verify-and-cleanup lifecycle |
| **Telemetry SDK & Auto-Backfill** | Zero-dependency `SpiderProReporter` (`sdk/spiderpro_telemetry.py`) separating business empty results from technical failures, 2.5s live progress & SVG charts, protected `checkpoints/` + automatic `--no-fresh` partial-failure backfill |
| **DAG Workflows & Webhooks** | Visual multi-step DAG pipeline editor, scheduled workflows, and token-authenticated HTTP Webhook endpoints (`/api/v1/workflows/hooks/{hook_token}`) |
| **Security, Governance & DR** | Mandatory login (`SPIDERPRO_REQUIRE_AUTH=1`), HTTP→HTTPS `308`, PBKDF2-HMAC-SHA256 120k, per-project/per-env RBAC, anti-bloat unified audit trail, daily PG17 backup, weekly `--network none` isolated PG17 restore drill, zero-trust CSR mTLS cert rotation, and WeCom morning digests |

## Documentation

- **Complete 17-Chapter Manual (Chinese)**: [docs/guide/README.md](docs/guide/README.md)
  - [01 Architecture](docs/guide/01-introduce.md) · [02 Quickstart & Install](docs/guide/02-install.md) · [04 Distributed Nodes](docs/guide/04-nodes.md) · [05 Projects & Releases](docs/guide/05-projects.md) · [06 Virtual Environments](docs/guide/06-virtual-env.md) · [08 Tasks & Auto-Backfill](docs/guide/08-tasks-schedules.md) · [09 DAG & Webhooks](docs/guide/09-workflow.md) · [10 Telemetry SDK](docs/guide/10-telemetry-sdk.md) · [15 RBAC & Audit](docs/guide/15-access-audit.md) · [16 DR & FAQ](docs/guide/16-ops-upgrade-faq.md)
- **One-Page Ops Cheat Sheet**: [docs/CRAWLER_ONBOARDING_AND_OPS.md](docs/CRAWLER_ONBOARDING_AND_OPS.md)
- **Quickstart Deployment Guide**: [deploy/quickstart/README.md](deploy/quickstart/README.md)
- **Security Policy**: [SECURITY.md](SECURITY.md) · **Changelog**: [CHANGELOG.md](CHANGELOG.md)

## Repository Layout

- `deploy/quickstart/`: One-command Docker Compose Master deployment (`install-master.sh`, `docker-compose.yml`, `Dockerfile`, `entrypoint.py`)
- `src/crawler_management/`: FastAPI management plane, scheduler/patrol daemon, RBAC, and `/spiderpro` Web UI
- `gateway/` & `worker/`: Go mTLS Edge router, Gateway daemon, and Linux/Windows Worker agent
- `migrations/`: Frozen forward-only PostgreSQL 17 migrations (`0001`–`0048`, Schema v48) and SHA-256 `manifest.json`
- `proto/` & `schemas/`: gRPC/Protobuf and JSON Schema contracts
- `sdk/`: Zero-dependency `spiderpro_telemetry.py` crawler telemetry reporter
- `deploy/scripts/`: HTTPS UI proxy, atomic Master/Worker upgrader, one-command Worker bootstrapper, PG17 backup & isolated DR drill, mTLS cert rotation, and readiness audit CLI
- `docs/guide/`: Full 17-chapter user & operations documentation
- `tests/`: Python unit/API tests, Go gateway/worker tests, and Node.js UI DOM behavior tests

## Development & Verification

Requires Python 3.11+ (`pip install -r requirements.txt`), Go 1.26+, and Node.js 20+:

```bash
# Run all 4 CI checks (Python + Go + Node UI + Secret/Leak Guard)
python run_regressions.py

# Or run each suite individually
PYTHONPATH=src python -m unittest discover -s tests -p "test_*.py"
go test ./gateway/... ./worker/...
node --test tests/management_ui_behavior.cjs
```

Never commit `.env`, tokens, private keys, production certificates, internal host inventories, or runtime data.

## Connecting Workers

1. Sign in at `https://<master-host>:18446/spiderpro` → **节点** → **+ 添加节点**.
2. Choose one of the three zero-config mTLS bundles, enter a `worker_id` (e.g. `worker-01`), and download:
   - **🐳 Docker 容器包**: `unzip -o worker-docker-<id>.zip -d /opt/spiderpro-worker-<id> && cd /opt/spiderpro-worker-<id> && docker compose up -d --build` (Linux & Windows Docker Desktop; for air-gapped Linux hosts without apt access, prefer the zero-apt Linux Green Bundle below).
   - **🐧 Linux 免 Docker 绿色包**: `bash start_worker.sh` (native static Go agent + probe daemon, no Docker, root, or apt required).
   - **🪟 Windows 免安装绿色包**: `powershell -NoProfile -ExecutionPolicy Bypass -File .\CrawlerWorker-<id>\start_worker.ps1` (or double-click `start-worker.bat`; native Go agent + interactive desktop headful browser runner).

## License

[MIT](LICENSE)
