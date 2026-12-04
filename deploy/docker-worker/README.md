# SpiderPro Docker Worker — Probe-Only Reference Template

> **Important:** This static `deploy/docker-worker/` directory is a **probe-only reference template** containing `worker_daemon.py` and `sp_discover.py`. It does **not** include the compiled Go `worker-agent` binary, `start_worker.sh`, `sdk/spiderpro_telemetry.py`, or mTLS client certificates (`./tls`), so containers built directly from this directory cannot execute scheduled crawler tasks.

## Production Worker Onboarding (Recommended)

To deploy a full task-capable Docker Worker (with signed SPIFFE mTLS certificates and Go `worker-agent`):

1. Open the SpiderPro Web UI (`https://<master-host>:18446/spiderpro`).
2. Go to **Nodes (`节点`) → `+ Add Node` (`+ 添加节点`)**, or call `POST /api/v1/workers/join-tokens`.
3. Download the generated `worker-docker-<worker_id>.zip` bundle and run:
   ```bash
   unzip -o worker-docker-<worker_id>.zip -d /opt/spiderpro-worker-<worker_id> && cd /opt/spiderpro-worker-<worker_id> && docker compose up -d --build
   ```
