ARG GO_IMAGE=golang:1.26-bookworm
ARG PYTHON_IMAGE=python:3.11-slim

FROM ${GO_IMAGE} AS go-builder
ARG GOPROXY=""
WORKDIR /build
COPY go.mod go.sum ./
RUN if [ -n "$GOPROXY" ]; then export GOPROXY="$GOPROXY"; fi && go mod download
COPY gateway ./gateway
COPY worker ./worker
COPY gen ./gen
RUN mkdir -p /out /worker-bins && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/gateway-daemon ./gateway/cmd/gateway-daemon && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/edge-router ./gateway/cmd/edge-router && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/project-cache ./worker/cmd/project-cache && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/project-install ./worker/cmd/project-install && \
    CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o /worker-bins/worker-agent-linux-amd64 ./worker/cmd/worker-agent && \
    CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath -ldflags="-s -w" -o /worker-bins/worker-agent-linux-arm64 ./worker/cmd/worker-agent && \
    CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o /worker-bins/worker-agent-windows-amd64.exe ./worker/cmd/worker-agent && \
    CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o /worker-bins/interactive-runner-windows-amd64.exe ./worker/cmd/interactive-runner

FROM ${PYTHON_IMAGE} AS runtime
ARG PIP_INDEX_URL=""
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src

RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates curl git nodejs npm openssl procps && \
    rm -rf /var/lib/apt/lists/* && \
    groupadd --gid 10001 spiderpro && \
    useradd --uid 10001 --gid 10001 --create-home --shell /bin/bash spiderpro

WORKDIR /app
COPY requirements.txt /app/requirements.txt
COPY schemas /app/schemas
RUN python3 -c "from pathlib import Path; req=Path('/app/requirements.txt'); txt=req.read_text('utf-8'); req.write_text(txt.replace('../schemas/requirements.txt', 'schemas/requirements.txt') if Path('/app/schemas/requirements.txt').exists() else '\n'.join(['jsonschema[format]==4.25.1'] + [l for l in txt.splitlines() if not l.strip().startswith('-r ')]), encoding='utf-8')" && \
    if [ -n "$PIP_INDEX_URL" ]; then pip install --no-cache-dir -i "$PIP_INDEX_URL" -r /app/requirements.txt; else pip install --no-cache-dir -r /app/requirements.txt; fi

COPY --from=go-builder /out/ /app/bin/
COPY --from=go-builder /worker-bins/ /app/worker-bins/
COPY src /app/src
COPY migrations /app/migrations
COPY sdk /app/sdk
COPY deploy/scripts /app/deploy/scripts
COPY deploy/quickstart/entrypoint.py /app/deploy/quickstart/entrypoint.py
COPY management_api.py migrate_database.py VERSION /app/

RUN python3 -c "import pathlib,site; sp=[p for p in site.getsitepackages() if pathlib.Path(p).is_dir()]; sp and pathlib.Path(sp[0], 'spiderpro_sdk.pth').write_text('/app/sdk\n', encoding='utf-8')" && \
    chmod 0755 /app/bin/gateway-daemon /app/bin/edge-router /app/bin/project-cache /app/bin/project-install /app/worker-bins/worker-agent-linux-* && \
    mkdir -p /data && \
    chown -R spiderpro:spiderpro /app /data && \
    chmod 0700 /data

USER spiderpro
EXPOSE 18443 18446

HEALTHCHECK --interval=15s --timeout=5s --start-period=60s --retries=6 \
    CMD curl --noproxy '*' -skf https://127.0.0.1:18446/healthz >/dev/null || exit 1

ENTRYPOINT ["python3", "/app/deploy/quickstart/entrypoint.py"]
