# SpiderPro One-Command Master Quickstart (Docker Compose)

Spin up a complete, isolated SpiderPro Master stack in ~3 minutes on any Linux host with Docker Engine 24+ and Docker Compose v2:

```bash
cd deploy/quickstart
bash install-master.sh
```

## What Gets Deployed

| Component | Network | Host Port | Notes |
| --- | --- | --- | --- |
| `postgres` (`postgres:17.11-alpine3.23`) | `spiderpro_internal` (`internal: true`) | **None** | Append-only ledger (`0001`–`0048`, Schema v48 applied automatically), least-privilege non-superuser login roles (`crawler_management_login`, `crawler_gateway_login`, `crawler_relay_login`) |
| `redis` (`redis:7.4-alpine`) | `spiderpro_internal` (`internal: true`) | **None** | Dedicated Redis 7 Streams (`AOF` enabled, password protected, never shared with business Redis) |
| `master` (Go + Python non-root `uid=10001`) | `spiderpro_internal` + `spiderpro_public` | `${SPIDERPRO_UI_PORT:-18446}`, `${SPIDERPRO_EDGE_PORT:-18443}` | Auto-generates self-signed CA & TLS/mTLS certs, runs `management-https`, `worker-artifacts`, `gateway-daemon`, `edge-router`, and `public-ui-proxy` (`--require-auth`, HTTP→HTTPS `308`) |

> **Security boundaries preserved**:
> - PostgreSQL (`5432`) and Redis (`6379`) are bound strictly to the `internal: true` Docker bridge and never exposed to the host or external network.
> - Port `8000` is never used.
> - Initial administrator login is `admin` / `admin123` (or `SPIDERPRO_DEFAULT_ADMIN_PASSWORD` in `.env`). Once changed in **Profile → Change Password**, your custom password is preserved across restarts and upgrades.

## Configuration (`.env`)

`install-master.sh` automatically creates a `chmod 600` `.env` file on first run with cryptographically random `POSTGRES_PASSWORD` and `REDIS_PASSWORD`. Keep this file on the Master only; the installer checks ownership and restricts existing `.env` permissions. Compose parses the file (it is not a shell script). `SPIDERPRO_PUBLIC_HOST`, `SPIDERPRO_UI_PORT` and `SPIDERPRO_EDGE_PORT` may also be set before the first install. You can edit `.env` and re-run `docker compose up -d`:

| Variable | Default | Description |
| --- | --- | --- |
| `SPIDERPRO_PUBLIC_HOST` | Auto-detected primary IPv4 | IP or domain included in the self-signed UI TLS SAN and Worker bootstrap links |
| `SPIDERPRO_UI_PORT` | `18446` | External HTTPS port for `/spiderpro` Web UI |
| `SPIDERPRO_PUBLIC_URL` / `SPIDERPRO_MASTER_TLS_ENDPOINT` | Unset | Optional NAT overrides for the Worker probe URL (`https://ui.example:port`) and the separate Worker TLS `host:port`; use externally routable addresses, and include the UI hostname in `SPIDERPRO_PUBLIC_HOST` (or use a trusted HTTPS reverse proxy). |
| `SPIDERPRO_EDGE_PORT` | `18443` | External mTLS port for Worker `edge-router` (set `443` on dedicated hosts) |
| `SPIDERPRO_REQUIRE_AUTH` | `1` | `1` = mandatory interactive user login (RBAC); `0` = operator bridge token |
| `SPIDERPRO_ALLOWED_HOSTS` | `*` | `*` allows any valid `Host` header (IP/domain/reverse-proxy), or specify a comma-separated allowlist |
| `SPIDERPRO_DEFAULT_ADMIN_PASSWORD` | `admin123` | Initial `admin` password on a brand-new database only |
| `SPIDERPRO_ENABLE_LOCAL_WORKER` | `1` | `1` = auto-provision built-in local mTLS worker inside Master; `0` = disable built-in worker |
| `SPIDERPRO_LOCAL_WORKER_ID` | `master-local` | Worker ID for the built-in local mTLS worker when `SPIDERPRO_ENABLE_LOCAL_WORKER=1` |
| `GO_IMAGE` / `PYTHON_IMAGE` / `POSTGRES_IMAGE` / `REDIS_IMAGE` | Official images | Override with private registry mirrors for intranet / air-gapped networks |
| `GOPROXY` / `PIP_INDEX_URL` | Upstream defaults | Optional build args forwarded to `Dockerfile` for intranet Go module & PyPI mirrors |

## Connecting Workers

Sign in as administrator at `https://<HOST>:18446/spiderpro` and open **Nodes → Add node**. Generate the bundle on this Master (API: `POST /api/v1/workers/join-tokens`). Source-only GitHub releases **do not ship download-ready Worker binaries**: the Quickstart image compiles Linux amd64/arm64 agents and both Windows amd64 executables, signs credentials locally, and then supplies the complete ZIP in the UI. Use one unique `worker_id` and private extraction directory per Worker.

| Bundle | On the target host |
| --- | --- |
| Docker (`worker-docker-<id>.zip`) | Use Docker Engine or Docker Desktop **Linux containers**. Extract with `unzip -o worker-docker-<id>.zip -d /opt/spiderpro-worker-<id>` and run `docker compose up -d --build` there. TLS files are mounted at run time and should never enter an image or registry. (For air-gapped Linux hosts without apt access, use the zero-apt Native Linux bundle.) |
| Native Linux (`worker-linux-green-<id>.zip`) | Linux amd64/arm64 with Bash and Python 3.9+, a private writable directory (no root required). Extract there **as the same OS user that will run the Agent**; run `bash start_worker.sh`. For a container, extract the archive inside a private writable volume as that container user (or match host UID), not a bind mount unpacked under another UID. `chmod 0700` alone does not change directory ownership. Stop with `bash stop_worker.sh` in that same directory. |
| Native Windows (`worker-windows-green-<id>.zip`) | Windows x64, PowerShell and Python 3.9+. Extract into a dedicated NTFS directory, run `powershell -NoProfile -ExecutionPolicy Bypass -File .\start_worker.ps1` (or double-click `start-worker.bat`); for headed jobs use an existing signed-in interactive session. No automatic sign-in or session creation. |

Workers need outbound connections to the **UI HTTPS** endpoint for the probe and **separate mTLS Edge** endpoint for Go tasks/artifacts, not direct PG/Redis access. From a Worker `localhost` is the Worker itself. For NAT, use the public DNS/IP reachable from the Worker and include that hostname in the UI certificate SAN. Default worker service SNI is `worker.crawler.internal` (based on your trust domain), independent of the network address. Confirm the node has `online=true`, `mtls_online=true`, `task_capable=true` in `GET /api/v1/workers/overview`; probe online alone does not prove that tasks can run. Keep generated ZIPs private (join token and client private key).

## Operations

```bash
# Check container health
docker compose ps

# Follow Master logs
docker compose logs -f master

# Stop (keeps PG/Redis/PKI volumes intact)
docker compose down

# Full wipe including database and PKI volumes (DESTRUCTIVE)
docker compose down -v
```
