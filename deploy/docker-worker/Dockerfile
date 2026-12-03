FROM python:3.11-slim

# SpiderPro Cross-Platform Distributed Worker Container (Linux & Windows Docker Desktop)
# Pre-installed with Python 3.11 + venv + pip + Node.js 20 LTS + npm
ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONUNBUFFERED=1 \
    TZ=Asia/Shanghai \
    WORKER_DATA_DIR=/data

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates curl gnupg git procps tzdata \
    && ((curl -fsSL --connect-timeout 8 --max-time 25 https://deb.nodesource.com/setup_20.x | bash - \
         && apt-get install -y --no-install-recommends nodejs) \
        || apt-get install -y --no-install-recommends nodejs npm) \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /app /data/etc /data/envs /data/projects /data/runs /data/state /data/tls /data/data/staging \
    && chmod 0700 /data /data/etc /data/tls /data/state /data/projects /data/runs /data/data /data/data/staging

WORKDIR /app
COPY worker_daemon.py /app/worker_daemon.py
COPY sp_discover.py /app/sp_discover.py

VOLUME ["/data"]
CMD ["python3", "-u", "/app/worker_daemon.py"]
