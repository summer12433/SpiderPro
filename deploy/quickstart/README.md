# SpiderPro One-Command Master Quickstart (Docker Compose)

Spin up a complete, isolated SpiderPro Master stack in ~3 minutes on any Linux host with Docker Engine 24+ and Docker Compose v2:

```bash
cd deploy/quickstart
bash install-master.sh
```

## What Gets Deployed

| Component | Network | Host Port | Notes |
| --- | --- | --- | --- |
| `postgres` (`postgres:17.11-alpine3.23`) | `spiderpro_internal` (`internal: true`) | **None** | Append-only ledger (`0001`–`0045` applied automatically), least-privilege non-superuser login roles (`crawler_management_login`, `crawler_gateway_login`, `crawler_relay_login`) |
| `redis` (`redis:7.4-alpine`) | `spiderpro_internal` (`internal: true`) | **None** | Dedicated Redis 7 Streams (`AOF` enabled, password protected, never shared with business Redis) |
| `master` (Go + Python non-root `uid=10001`) | `spiderpro_internal` + `spiderpro_public` | `${SPIDERPRO_UI_PORT:-18446}`, `${SPIDERPRO_EDGE_PORT:-18443}` | Auto-generates self-signed CA & TLS/mTLS certs, runs `management-https`, `worker-artifacts`, `gateway-daemon`, `edge-router`, and `public-ui-proxy` (`--require-auth`, HTTP→HTTPS `308`) |

> **Security boundaries preserved**:
> - PostgreSQL (`5432`) and Redis (`6379`) are bound strictly to the `internal: true` Docker bridge and never exposed to the host or external network.
> - Port `8000` is never used.
> - Initial administrator login is `admin` / `admin123` (or `SPIDERPRO_DEFAULT_ADMIN_PASSWORD` in `.env`). Once changed in **Profile → Change Password**, your custom password is preserved across restarts and upgrades.

## Configuration (`.env`)

`install-master.sh` automatically creates a `chmod 600` `.env` file on first run with cryptographically random `POSTGRES_PASSWORD` and `REDIS_PASSWORD`. You can edit `.env` and re-run `docker compose up -d`:

| Variable | Default | Description |
| --- | --- | --- |
| `SPIDERPRO_PUBLIC_HOST` | Auto-detected primary IPv4 | IP or domain included in the self-signed UI TLS SAN and Worker bootstrap links |
| `SPIDERPRO_UI_PORT` | `18446` | External HTTPS port for `/spiderpro` Web UI |
| `SPIDERPRO_EDGE_PORT` | `18443` | External mTLS port for Worker `edge-router` (set `443` on dedicated hosts) |
| `SPIDERPRO_REQUIRE_AUTH` | `1` | `1` = mandatory interactive user login (RBAC); `0` = operator bridge token |
| `SPIDERPRO_ALLOWED_HOSTS` | `*` | `*` allows any valid `Host` header (IP/domain/reverse-proxy), or specify a comma-separated allowlist |
| `SPIDERPRO_DEFAULT_ADMIN_PASSWORD` | `admin123` | Initial `admin` password on a brand-new database only |
| `GO_IMAGE` / `PYTHON_IMAGE` / `POSTGRES_IMAGE` / `REDIS_IMAGE` | Official images | Override with private registry mirrors for intranet / air-gapped networks |

## Connecting Workers

After signing in at `https://<HOST>:18446/spiderpro`:
1. Navigate to **分布式节点 (Distributed Nodes)** → **+ 添加节点 (Add Node)**.
2. Choose **Docker 跨平台容器** (or native Linux/Windows worker) and download the bootstrap package.
3. Extract and start the Worker on your worker host (`docker compose up -d --build`).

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
