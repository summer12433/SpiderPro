#!/usr/bin/env bash
# SpiderPro — 无损覆盖升级脚本 (Non-Destructive In-Place Upgrade)
# 保障边界：
#   1. 绝不覆盖或清空 PostgreSQL / Redis 数据卷、已发布爬虫项目包(var/projects)、本地配置(etc/*.json)与密钥证书(secrets/)；
#   2. 升级前先在临时目录校验发布包结构与全部 SQL 迁移 SHA-256 完整性，再完整备份当前 app/、public-ui-proxy.py、nightly-run-audit.py、运行时清单与 preflight pin；
#   3. 优先通过 github.com/releases/latest 重定向解析版本并走 codeload 下载，彻底免疫 api.github.com 60次/小时匿名限流；
#   4. 全部逻辑封装于 main() 预解析并采用临时文件原子 mv -f 替换脚本自身，杜绝 Bash 原地自覆盖导致读指针错位；
#   5. 自动适配加固型 systemd 主控（重建 etc/python-runtime-manifest.json + 轮换 preflight SHA-256 pin + 执行真实 preflight）与 PG17 容器增量前向迁移；
#   6. 重启后通过原生 HTTPS 轮询核验 /healthz（含 status 字段），若异常立即自动回滚至升级前备份。
set -euo pipefail

usage() {
  cat >&2 <<'EOF'
用法:
  upgrade-master.sh [--repo <owner/repo|https://github.com/owner/repo>] [--version <vX.Y.Z|latest>] [--dry-run] [--app-root <dir>] [--worker-root <dir>] [--skip-worker] [--skip-restart]
  upgrade-master.sh --archive <release.tar.gz> [--dry-run] [--app-root <dir>] [--worker-root <dir>] [--skip-worker] [--skip-restart]
EOF
  exit 1
}

atomic_install_file() {
  local src="$1"
  local dst="$2"
  local mode="$3"
  local owner="${4:-}"
  local tmp="${dst}.upg.$$"
  cp "$src" "$tmp"
  chmod "$mode" "$tmp"
  if [[ "$(id -u)" -eq 0 && -n "$owner" ]]; then
    chown "$owner" "$tmp"
  fi
  mv -f "$tmp" "$dst"
}

main() {
  local APP_ROOT="${SPIDERPRO_MASTER_ROOT:-/home/crawler-platform-master}"
  local WORKER_ROOT="${SPIDERPRO_WORKER_ROOT:-/home/crawler-platform-worker}"
  local REPO="${SPIDERPRO_GITHUB_REPO:-summer12433/SpiderPro}"
  local VERSION_TAG="latest"
  local LOCAL_ARCHIVE=""
  local DRY_RUN=0
  local SKIP_RESTART=0
  local SKIP_WORKER=0

  while [[ $# -gt 0 ]]; do
    case "$1" in
      --repo) REPO="${2:-}"; shift 2 ;;
      --version) VERSION_TAG="${2:-latest}"; shift 2 ;;
      --archive) LOCAL_ARCHIVE="${2:-}"; shift 2 ;;
      --app-root) APP_ROOT="${2:-}"; shift 2 ;;
      --worker-root) WORKER_ROOT="${2:-}"; shift 2 ;;
      --dry-run) DRY_RUN=1; shift 1 ;;
      --skip-restart) SKIP_RESTART=1; shift 1 ;;
      --skip-worker) SKIP_WORKER=1; shift 1 ;;
      -h|--help) usage ;;
      *) usage ;;
    esac
  done

  local PYTHON_BIN="python3"
  if [[ -x "${APP_ROOT}/runtime/python/bin/python3" ]]; then
    PYTHON_BIN="${APP_ROOT}/runtime/python/bin/python3"
  fi
  if ! command -v "$PYTHON_BIN" >/dev/null 2>&1; then
    echo "[ERROR] 未找到可用的 python3 运行时" >&2
    exit 1
  fi

  if [[ -z "$LOCAL_ARCHIVE" ]]; then
    if ! REPO="$("$PYTHON_BIN" - "$REPO" <<'PY'
import re, sys
raw = (sys.argv[1] or "").strip().split("#", 1)[0].split("?", 1)[0].strip()
m = re.match(
    r"^(?:(?:https?://)?(?:www\.)?github\.com/|git@github\.com:)([A-Za-z0-9._-]{1,64}/[A-Za-z0-9._-]{1,100})(?:\.git)?(?:/.*)?$",
    raw,
    re.IGNORECASE,
)
repo = m.group(1) if m else raw.strip("/")
if repo.endswith(".git"):
    repo = repo[:-4]
if not re.fullmatch(r"[A-Za-z0-9._-]{1,64}/[A-Za-z0-9._-]{1,100}", repo):
    sys.exit(1)
print(repo)
PY
)"; then
      echo "[ERROR] 非法的 GitHub 仓库地址，请传入 owner/repo 或 https://github.com/owner/repo" >&2
      exit 1
    fi
  fi

  WORK_DIR="$(mktemp -d /tmp/spiderpro-upgrade.XXXXXX)"
  trap 'rm -rf "$WORK_DIR"' EXIT

  local RESOLVED_TAG="$VERSION_TAG"
  if [[ -n "$LOCAL_ARCHIVE" ]]; then
    if [[ ! -f "$LOCAL_ARCHIVE" ]]; then
      echo "[ERROR] 本地发布包不存在: ${LOCAL_ARCHIVE}" >&2
      exit 1
    fi
    cp "$LOCAL_ARCHIVE" "$WORK_DIR/release.tar.gz"
    echo "[1/5] 使用本地发布包: ${LOCAL_ARCHIVE}"
  else
    local TAR_URL=""
    local AUTH_ARGS=()
    local GH_TOKEN="${SPIDERPRO_GITHUB_TOKEN:-${GITHUB_TOKEN:-}}"
    if [[ -n "$GH_TOKEN" ]]; then
      AUTH_ARGS=(-H "Authorization: Bearer ${GH_TOKEN}")
    fi
    if [[ "$VERSION_TAG" == "latest" ]]; then
      # 1. 优先通过 github.com/releases/latest 重定向获取最新 Tag（不消耗 api.github.com 限额）
      local EFFECTIVE_URL
      EFFECTIVE_URL="$(curl -fsSL --connect-timeout 10 --max-time 20 ${AUTH_ARGS[@]+"${AUTH_ARGS[@]}"} -o /dev/null -w '%{url_effective}' "https://github.com/${REPO}/releases/latest" || true)"
      local TAG_FROM_REDIRECT
      TAG_FROM_REDIRECT="$(printf '%s' "$EFFECTIVE_URL" | sed -n 's#.*/releases/tag/\([^/?#]*\).*#\1#p')"
      if [[ -n "$TAG_FROM_REDIRECT" ]]; then
        RESOLVED_TAG="$TAG_FROM_REDIRECT"
        TAR_URL="https://github.com/${REPO}/archive/refs/tags/${RESOLVED_TAG}.tar.gz"
      fi
      # 2. 兜底回退至 api.github.com（支持可选 GITHUB_TOKEN / SPIDERPRO_GITHUB_TOKEN）
      if [[ -z "$TAR_URL" ]]; then
        local API_JSON
        API_JSON="$(curl -fsSL --connect-timeout 10 --max-time 20 -H 'Accept: application/vnd.github+json' ${AUTH_ARGS[@]+"${AUTH_ARGS[@]}"} "https://api.github.com/repos/${REPO}/releases/latest" || true)"
        TAR_URL="$("$PYTHON_BIN" -c 'import json,sys; d=json.loads(sys.stdin.read() or "{}"); print(d.get("tarball_url",""))' <<<"$API_JSON" 2>/dev/null || true)"
        local TAG_FROM_API
        TAG_FROM_API="$("$PYTHON_BIN" -c 'import json,sys; d=json.loads(sys.stdin.read() or "{}"); print(d.get("tag_name",""))' <<<"$API_JSON" 2>/dev/null || true)"
        if [[ -n "$TAG_FROM_API" ]]; then
          RESOLVED_TAG="$TAG_FROM_API"
        fi
      fi
      if [[ -z "$TAR_URL" ]]; then
        local TAGS_JSON
        TAGS_JSON="$(curl -fsSL --connect-timeout 10 --max-time 20 -H 'Accept: application/vnd.github+json' ${AUTH_ARGS[@]+"${AUTH_ARGS[@]}"} "https://api.github.com/repos/${REPO}/tags?per_page=1" || true)"
        TAR_URL="$("$PYTHON_BIN" -c 'import json,sys; a=json.loads(sys.stdin.read() or "[]"); print(a[0].get("tarball_url","") if isinstance(a,list) and a else "")' <<<"$TAGS_JSON" 2>/dev/null || true)"
        local TAG_FROM_TAGS
        TAG_FROM_TAGS="$("$PYTHON_BIN" -c 'import json,sys; a=json.loads(sys.stdin.read() or "[]"); print(a[0].get("name","") if isinstance(a,list) and a else "")' <<<"$TAGS_JSON" 2>/dev/null || true)"
        if [[ -n "$TAG_FROM_TAGS" ]]; then
          RESOLVED_TAG="$TAG_FROM_TAGS"
        fi
      fi
      if [[ -z "$TAR_URL" ]]; then
        echo "[ERROR] 未能从 GitHub 仓库 ${REPO} 解析最新发布版本或 Tag" >&2
        exit 1
      fi
    else
      TAR_URL="https://github.com/${REPO}/archive/refs/tags/${VERSION_TAG}.tar.gz"
    fi
    echo "[1/5] 正在从 GitHub 下载版本包 (${REPO} @ ${RESOLVED_TAG}): ${TAR_URL}"
    curl -fL --retry 3 --connect-timeout 15 --max-time 180 ${AUTH_ARGS[@]+"${AUTH_ARGS[@]}"} -o "$WORK_DIR/release.tar.gz" "$TAR_URL"
  fi

  mkdir -p "$WORK_DIR/src"
  tar -xzf "$WORK_DIR/release.tar.gz" -C "$WORK_DIR/src" --strip-components=1
  local SRC_ROOT="$WORK_DIR/src"
  if [[ -d "$SRC_ROOT/code/src/crawler_management" ]]; then
    SRC_ROOT="$SRC_ROOT/code"
  fi
  local req_dir
  for req_dir in src/crawler_management src/crawler_contracts src/crawler_storage migrations; do
    if [[ ! -d "$SRC_ROOT/$req_dir" ]]; then
      echo "[ERROR] 发布包目录结构不合法（缺少 ${req_dir}）" >&2
      exit 1
    fi
  done
  if [[ ! -f "$SRC_ROOT/migrate_database.py" ]]; then
    echo "[ERROR] 发布包目录结构不合法（缺少 migrate_database.py）" >&2
    exit 1
  fi

  local PLAN_JSON MIG_COUNT TARGET_VER
  PLAN_JSON="$("$PYTHON_BIN" -I -B "$SRC_ROOT/migrate_database.py" --plan)"
  MIG_COUNT="$("$PYTHON_BIN" -c 'import json,sys; d=json.loads(sys.stdin.read()); print(len(d.get("revisions") or d.get("migrations") or []))' <<<"$PLAN_JSON")"
  # Identify the full artifact before touching services or files. Older packages
  # have a VERSION but no embedded management-build marker; keep them installable.
  TARGET_VER="$("$PYTHON_BIN" -I -B - "$SRC_ROOT" "$RESOLVED_TAG" <<'PY'
from pathlib import Path
import re, sys
root, tag = Path(sys.argv[1]), sys.argv[2]
version = (root / "VERSION").read_text(encoding="utf-8").strip()
if not re.fullmatch(r"[vV]?\d+\.\d+\.\d+(?:[-+][0-9A-Za-z.-]+)?", version):
    raise SystemExit("BUNDLE_VERSION_INVALID")
if re.fullmatch(r"[vV]?\d+\.\d+\.\d+(?:[-+][0-9A-Za-z.-]+)?", tag) and version.lstrip("vV") != tag.lstrip("vV"):
    raise SystemExit("BUNDLE_VERSION_TAG_MISMATCH")
module = (root / "src/crawler_management/service.py").read_text(encoding="utf-8")
markers = re.findall(r'^    MANAGEMENT_BUILD_VERSION = "([^"\n]+)"\s*$', module, re.M)
if markers and markers != [version]:
    raise SystemExit("MANAGEMENT_BUILD_VERSION_MISMATCH")
print(version)
PY
)"
  echo "[PREFLIGHT] 发布包校验通过: version=${TARGET_VER}, migrations_verified=${MIG_COUNT}"
  if [[ -n "$LOCAL_ARCHIVE" ]]; then
    RESOLVED_TAG="$TARGET_VER"
  fi

  if [[ "$DRY_RUN" -eq 1 ]]; then
    echo "[OK] UPGRADE_DRY_RUN_OK repo=${REPO} version=${TARGET_VER} migrations=${MIG_COUNT}"
    exit 0
  fi

  if [[ ! -d "${APP_ROOT}/app" ]]; then
    echo "[ERROR] 目标主控应用目录不存在: ${APP_ROOT}/app（如为 Docker Compose 部署，请在 deploy/quickstart 执行 git pull && docker compose up -d --build）" >&2
    exit 1
  fi

  MANIFEST_FILE="${APP_ROOT}/etc/python-runtime-manifest.json"
  local MANIFEST_BUILDER="${APP_ROOT}/app/tools/build_python_https_manifest.py"
  local HAS_RUNTIME_MANIFEST=0
  local OLD_MANIFEST_SHA=""
  if [[ -f "$MANIFEST_FILE" && -f "$MANIFEST_BUILDER" ]]; then
    HAS_RUNTIME_MANIFEST=1
    OLD_MANIFEST_SHA="$("$PYTHON_BIN" -I -B -c 'import hashlib,pathlib,sys; print(hashlib.sha256(pathlib.Path(sys.argv[1]).read_bytes()).hexdigest())' "$MANIFEST_FILE")"
  fi

  local APP_OWNER=""
  if [[ "$(id -u)" -eq 0 ]]; then
    APP_OWNER="$(stat -c '%u:%g' "${APP_ROOT}/app" 2>/dev/null || echo '0:0')"
  fi

  local TS
  TS="$(date -u +%Y%m%dT%H%M%SZ)"
  BACKUP_DIR="${APP_ROOT}/deploy/upgrade-backup-${TS}"
  echo "[2/5] 正在备份当前代码至 ${BACKUP_DIR}（保留数据库、爬虫项目包与密钥配置不动）..."
  mkdir -p "$BACKUP_DIR"
  cp -a "${APP_ROOT}/app" "$BACKUP_DIR/app"
  local PROXY_BIN="${APP_ROOT}/bin/public-ui-proxy.py"
  local AUDIT_BIN="${APP_ROOT}/bin/nightly-run-audit.py"
  local PROXY_MODE="0700"
  local PROXY_OWNER="$APP_OWNER"
  local AUDIT_MODE="0700"
  local AUDIT_OWNER="$APP_OWNER"
  if [[ -f "$PROXY_BIN" ]]; then
    PROXY_MODE="$(stat -c '%a' "$PROXY_BIN" 2>/dev/null || echo '700')"
    if [[ "$(id -u)" -eq 0 ]]; then
      PROXY_OWNER="$(stat -c '%u:%g' "$PROXY_BIN" 2>/dev/null || echo "$APP_OWNER")"
    fi
    cp -a "$PROXY_BIN" "$BACKUP_DIR/public-ui-proxy.py"
  fi
  if [[ -f "$AUDIT_BIN" ]]; then
    AUDIT_MODE="$(stat -c '%a' "$AUDIT_BIN" 2>/dev/null || echo '700')"
    if [[ "$(id -u)" -eq 0 ]]; then
      AUDIT_OWNER="$(stat -c '%u:%g' "$AUDIT_BIN" 2>/dev/null || echo "$APP_OWNER")"
    fi
    cp -a "$AUDIT_BIN" "$BACKUP_DIR/nightly-run-audit.py"
  fi
  if [[ "$HAS_RUNTIME_MANIFEST" -eq 1 ]]; then
    mkdir -p "$BACKUP_DIR/etc" "$BACKUP_DIR/deploy/preflight"
    cp -a "$MANIFEST_FILE" "$BACKUP_DIR/etc/python-runtime-manifest.json"
    local role pin_f
    for role in management-https worker-artifacts; do
      pin_f="${APP_ROOT}/deploy/preflight/crawler-platform-master-${role}.sh"
      if [[ -f "$pin_f" ]]; then
        cp -a "$pin_f" "$BACKUP_DIR/deploy/preflight/crawler-platform-master-${role}.sh"
      fi
    done
  fi

  _UPG_APP_ROOT="$APP_ROOT"
  _UPG_SKIP_RESTART="$SKIP_RESTART"
  _UPG_PROXY_MODE="$PROXY_MODE"
  _UPG_PROXY_OWNER="$PROXY_OWNER"
  _UPG_AUDIT_MODE="$AUDIT_MODE"
  _UPG_AUDIT_OWNER="$AUDIT_OWNER"
  rollback() {
    echo "[ROLLBACK] 检测到异常，正在自动回滚至升级前版本 ${BACKUP_DIR}..." >&2
    rm -rf "${_UPG_APP_ROOT}/app"
    cp -a "$BACKUP_DIR/app" "${_UPG_APP_ROOT}/app"
    if [[ -f "$BACKUP_DIR/public-ui-proxy.py" ]]; then
      atomic_install_file "$BACKUP_DIR/public-ui-proxy.py" "${_UPG_APP_ROOT}/bin/public-ui-proxy.py" "$_UPG_PROXY_MODE" "$_UPG_PROXY_OWNER"
    fi
    if [[ -f "$BACKUP_DIR/nightly-run-audit.py" ]]; then
      atomic_install_file "$BACKUP_DIR/nightly-run-audit.py" "${_UPG_APP_ROOT}/bin/nightly-run-audit.py" "$_UPG_AUDIT_MODE" "$_UPG_AUDIT_OWNER"
    fi
    if [[ -f "$BACKUP_DIR/etc/python-runtime-manifest.json" ]]; then
      cp -a "$BACKUP_DIR/etc/python-runtime-manifest.json" "$MANIFEST_FILE"
    fi
    local rb_role bak_pin
    for rb_role in management-https worker-artifacts; do
      bak_pin="$BACKUP_DIR/deploy/preflight/crawler-platform-master-${rb_role}.sh"
      if [[ -f "$bak_pin" ]]; then
        cp -a "$bak_pin" "${_UPG_APP_ROOT}/deploy/preflight/crawler-platform-master-${rb_role}.sh"
      fi
    done
    if [[ "$_UPG_SKIP_RESTART" -eq 0 ]]; then
      systemctl restart crawler-platform-master-management-https.service || true
      if systemctl list-unit-files crawler-platform-master-worker-artifacts.service >/dev/null 2>&1; then
        systemctl restart crawler-platform-master-worker-artifacts.service || true
      fi
      systemctl restart crawler-platform-master-public-ui.service || true
    fi
    exit 1
  }
  trap 'rollback' ERR

  echo "[3/5] 正在覆盖更新应用代码、契约、SDK 与前端静态资源..."
  mkdir -p "${APP_ROOT}/app/src/crawler_management" "${APP_ROOT}/app/src/crawler_contracts" "${APP_ROOT}/app/src/crawler_storage" "${APP_ROOT}/app/migrations"
  cp -a "$SRC_ROOT/src/crawler_management/." "${APP_ROOT}/app/src/crawler_management/"
  cp -a "$SRC_ROOT/src/crawler_contracts/." "${APP_ROOT}/app/src/crawler_contracts/"
  cp -a "$SRC_ROOT/src/crawler_storage/." "${APP_ROOT}/app/src/crawler_storage/"
  cp -a "$SRC_ROOT/migrations/." "${APP_ROOT}/app/migrations/"
  if [[ -d "$SRC_ROOT/sdk" ]]; then
    mkdir -p "${APP_ROOT}/app/sdk"
    cp -a "$SRC_ROOT/sdk/." "${APP_ROOT}/app/sdk/"
  fi
  local top_py
  for top_py in management_api.py migrate_database.py VERSION; do
    if [[ -f "$SRC_ROOT/$top_py" ]]; then
      cp -a "$SRC_ROOT/$top_py" "${APP_ROOT}/app/$top_py"
    fi
  done
  if [[ -f "$SRC_ROOT/deploy/scripts/public_ui_proxy.py" && -d "${APP_ROOT}/bin" ]]; then
    atomic_install_file "$SRC_ROOT/deploy/scripts/public_ui_proxy.py" "${APP_ROOT}/bin/public-ui-proxy.py" "$PROXY_MODE" "$PROXY_OWNER"
  fi
  if [[ -f "$SRC_ROOT/deploy/scripts/nightly_run_audit.py" && -f "${APP_ROOT}/bin/nightly-run-audit.py" ]]; then
    atomic_install_file "$SRC_ROOT/deploy/scripts/nightly_run_audit.py" "${APP_ROOT}/bin/nightly-run-audit.py" "$AUDIT_MODE" "$AUDIT_OWNER"
  fi
  if [[ -f "$SRC_ROOT/deploy/scripts/upgrade-master.sh" && -d "${APP_ROOT}/deploy/scripts" ]]; then
    # 必须通过临时文件原子 mv -f 切换 inode，绝不原地覆写正在执行的脚本
    atomic_install_file "$SRC_ROOT/deploy/scripts/upgrade-master.sh" "${APP_ROOT}/deploy/scripts/upgrade-master.sh" 0755
  fi
  if [[ -f "$SRC_ROOT/deploy/scripts/upgrade-worker.sh" && -d "${APP_ROOT}/deploy/scripts" ]]; then
    atomic_install_file "$SRC_ROOT/deploy/scripts/upgrade-worker.sh" "${APP_ROOT}/deploy/scripts/upgrade-worker.sh" 0755
  fi
  local extra_scr
  for extra_scr in onboard_worker_node.py rotate_worker_mtls_cert.py; do
    if [[ -f "$SRC_ROOT/deploy/scripts/${extra_scr}" && -d "${APP_ROOT}/deploy/scripts" ]]; then
      atomic_install_file "$SRC_ROOT/deploy/scripts/${extra_scr}" "${APP_ROOT}/deploy/scripts/${extra_scr}" 0750
    fi
  done
  if [[ "$SKIP_RESTART" -eq 0 && -d "${APP_ROOT}/worker-bins" ]] && command -v go >/dev/null 2>&1 && [[ -f "$SRC_ROOT/go.mod" ]]; then
    echo "[3a/5] 检测到本机 Go 工具链，正在从源码交叉编译 Worker 二进制 (worker-bins/)..."
    (
      cd "$SRC_ROOT"
      CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o "$WORK_DIR/worker-agent-linux-amd64" ./worker/cmd/worker-agent
      CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath -ldflags="-s -w" -o "$WORK_DIR/worker-agent-linux-arm64" ./worker/cmd/worker-agent
      CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o "$WORK_DIR/worker-agent-windows-amd64.exe" ./worker/cmd/worker-agent
      CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o "$WORK_DIR/interactive-runner-windows-amd64.exe" ./worker/cmd/interactive-runner
    ) && {
      atomic_install_file "$WORK_DIR/worker-agent-linux-amd64" "${APP_ROOT}/worker-bins/worker-agent-linux-amd64" 0755
      atomic_install_file "$WORK_DIR/worker-agent-linux-arm64" "${APP_ROOT}/worker-bins/worker-agent-linux-arm64" 0755
      atomic_install_file "$WORK_DIR/worker-agent-windows-amd64.exe" "${APP_ROOT}/worker-bins/worker-agent-windows-amd64.exe" 0755
      atomic_install_file "$WORK_DIR/interactive-runner-windows-amd64.exe" "${APP_ROOT}/worker-bins/interactive-runner-windows-amd64.exe" 0755
    } || echo "[WARN] 源码编译 worker-bins 跳过，保留现有文件。" >&2
  fi
  find "${APP_ROOT}/app" -name "__pycache__" -type d -exec rm -rf {} + 2>/dev/null || true
  if [[ -n "$APP_OWNER" ]]; then
    chown -R "$APP_OWNER" "${APP_ROOT}/app"
  fi
  chmod -R u+rwX,go+rX,go-w "${APP_ROOT}/app"

  if [[ "$HAS_RUNTIME_MANIFEST" -eq 1 ]]; then
    echo "[3b/5] 正在重建加固运行时清单并轮换 preflight SHA-256 Pin..."
    "$PYTHON_BIN" -I -B - "${APP_ROOT}" "$MANIFEST_FILE" "$OLD_MANIFEST_SHA" <<'PY'
import hashlib, importlib.util, json, os, pathlib, stat, sys, time

app_root = pathlib.Path(sys.argv[1])
manifest_path = pathlib.Path(sys.argv[2])
old_sha = sys.argv[3]

spec = importlib.util.spec_from_file_location("builder", app_root / "app/tools/build_python_https_manifest.py")
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)
payload = mod.manifest_bytes(mod.inventory(app_root))

def atomic_write(target: pathlib.Path, data: bytes):
    mode = stat.S_IMODE(target.stat().st_mode)
    tmp = target.with_name(f"{target.name}.upg-{time.time_ns()}")
    fd = os.open(tmp, os.O_CREAT | os.O_EXCL | os.O_WRONLY, mode)
    with os.fdopen(fd, "wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.chmod(tmp, mode)
    os.replace(tmp, target)

atomic_write(manifest_path, payload)
new_sha = hashlib.sha256(payload).hexdigest()
old_pin = f"checked {manifest_path} file {old_sha}".encode("utf-8")
new_pin = f"checked {manifest_path} file {new_sha}".encode("utf-8")
updated = 0
for role in ("management-https", "worker-artifacts"):
    pin_file = app_root / "deploy/preflight" / f"crawler-platform-master-{role}.sh"
    if not pin_file.is_file():
        continue
    raw = pin_file.read_bytes()
    if old_pin in raw:
        if raw.count(old_pin) != 1:
            raise RuntimeError(f"PREFLIGHT_PIN_BASELINE_INVALID:{pin_file.name}")
        atomic_write(pin_file, raw.replace(old_pin, new_pin))
        updated += 1
print(f"[MANIFEST] sha256={new_sha[:12]} preflight_pins_updated={updated}")
PY
    if [[ "$SKIP_RESTART" -eq 0 ]]; then
      local pf_role pf_script
      for pf_role in management-https worker-artifacts; do
        pf_script="${APP_ROOT}/deploy/preflight/crawler-platform-master-${pf_role}.sh"
        if [[ -f "$pf_script" ]]; then
          /bin/bash "$pf_script" >/dev/null
        fi
      done
    fi
  fi

  echo "[4/5] 正在核验已安装 SQL 迁移清单并按需执行前向数据库迁移..."
  "$PYTHON_BIN" -I -B "${APP_ROOT}/app/migrate_database.py" --plan >/dev/null
  if [[ -n "${SPIDERPRO_PG_DSN:-}" ]]; then
    "$PYTHON_BIN" -I -B - "${APP_ROOT}/app" <<'PY'
from contextlib import contextmanager
import os, sys
from pathlib import Path
app_dir = Path(sys.argv[1])
sys.path.insert(0, str(app_dir / "src"))
import psycopg
from crawler_storage.migrations import apply_migrations, load_migrations

class _Tx:
    def __init__(self, conn):
        self._conn = conn
    def query(self, sql, params=None):
        with self._conn.cursor() as cur:
            cur.execute(sql, params)
            if cur.description is None:
                return []
            cols = [d.name for d in cur.description]
            return [dict(zip(cols, row)) for row in cur.fetchall()]
    def exec(self, sql):
        self._conn.execute(sql)

class _Adapter:
    def __init__(self, conn):
        self._conn = conn
    @contextmanager
    def transaction(self):
        with self._conn.transaction():
            yield _Tx(self._conn)

with psycopg.connect(os.environ["SPIDERPRO_PG_DSN"], autocommit=False) as conn:
    res = apply_migrations(_Adapter(conn), load_migrations(app_dir / "migrations"))
    print(f"[MIGRATE] dsn current_version={res.get('current_version')} applied={len(res.get('applied') or [])}")
PY
  elif command -v docker >/dev/null 2>&1; then
    local PG_CTR="${SPIDERPRO_PG_CONTAINER:-crawler-platform-infra-postgres-1}"
    local PG_USR="${SPIDERPRO_PG_USER:-crawler_admin}"
    local PG_DB="${SPIDERPRO_PG_DB:-crawler_platform}"
    if [[ "$(docker inspect -f '{{.State.Running}}' "$PG_CTR" 2>/dev/null || true)" == "true" ]]; then
      "$PYTHON_BIN" -I -B - "${APP_ROOT}/app" "$PG_CTR" "$PG_USR" "$PG_DB" <<'PY'
import hashlib, json, subprocess, sys
from pathlib import Path

app_dir, ctr, usr, db = Path(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4]
mig_dir = app_dir / "migrations"
manifest = json.loads((mig_dir / "manifest.json").read_text(encoding="utf-8"))
revs = manifest.get("revisions") or []
psql = ["docker", "exec", "-i", ctr, "psql", "-X", "-v", "ON_ERROR_STOP=1", "-U", usr, "-d", db]
cur_r = subprocess.run([*psql, "-Atc", "SELECT COALESCE(max(version), 0) FROM crawler_meta.schema_migrations"], capture_output=True, text=True, timeout=30)
if cur_r.returncode != 0:
    raise RuntimeError("PG_CONTAINER_SCHEMA_QUERY_FAILED")
cur_ver = int(cur_r.stdout.strip() or "0")
applied = 0
for item in sorted(revs, key=lambda r: int(r["version"])):
    ver = int(item["version"])
    if ver <= cur_ver:
        continue
    if ver != cur_ver + 1:
        raise RuntimeError(f"MIGRATION_GAP:{cur_ver}->{ver}")
    sql_path = mig_dir / (item.get("file") or item["filename"])
    raw = sql_path.read_bytes()
    got_sha = hashlib.sha256(raw).hexdigest()
    if got_sha != item["sha256"]:
        raise RuntimeError(f"MIGRATION_SHA_MISMATCH:{ver}")
    mig_name = item["name"]
    script = (
        "BEGIN;\n"
        + raw.decode("utf-8")
        + f"\nINSERT INTO crawler_meta.schema_migrations(version,name,sha256) VALUES ({ver},'{mig_name}','{got_sha}');\nCOMMIT;\n"
    ).encode("utf-8")
    ap = subprocess.run([*psql, "-f", "-"], input=script, capture_output=True, timeout=60)
    if ap.returncode != 0:
        raise RuntimeError(f"MIGRATION_{ver}_APPLY_FAILED")
    cur_ver = ver
    applied += 1
print(f"[MIGRATE] container={ctr} current_version={cur_ver} applied={applied}")
PY
    fi
  fi

  if [[ "$SKIP_RESTART" -eq 0 ]]; then
    echo "[5/5] 正在平滑重启管理服务并经 HTTPS 核验健康状态..."
    systemctl restart crawler-platform-master-management-https.service
    if systemctl list-unit-files crawler-platform-master-worker-artifacts.service >/dev/null 2>&1; then
      systemctl restart crawler-platform-master-worker-artifacts.service || true
    fi
    systemctl restart crawler-platform-master-public-ui.service
    local UI_PORT="${SPIDERPRO_UI_PORT:-18446}"
    local MGMT_PORT="${SPIDERPRO_MGMT_PORT:-18445}"
    local UI_BIND_HOST="${SPIDERPRO_UI_BIND:-}"
    if [[ -z "$UI_BIND_HOST" || "$UI_BIND_HOST" == "0.0.0.0" ]]; then
      UI_BIND_HOST="$("$PYTHON_BIN" -I -B -c 'import socket; s=socket.socket(socket.AF_INET,socket.SOCK_DGRAM); s.connect(("10.255.255.255",1)); print(s.getsockname()[0]); s.close()' 2>/dev/null || true)"
    fi
    local HEALTHY=0
    local MGMT_OK=0
    local UI_OK=0
    local BODY=""
    local MGMT_BODY=""
    for _ in $(seq 1 15); do
      MGMT_BODY="$(curl --noproxy '*' -fsSk --max-time 3 --resolve "manage.crawler.internal:${MGMT_PORT}:127.0.0.1" "https://manage.crawler.internal:${MGMT_PORT}/healthz" 2>/dev/null || true)"
      if [[ "$MGMT_BODY" == *'"status"'* ]]; then
        MGMT_OK=1
      else
        MGMT_OK=0
      fi
      UI_OK=0
      if systemctl is-active --quiet crawler-platform-master-public-ui.service; then
        BODY="$(curl --noproxy '*' -fsSk --max-time 3 "https://127.0.0.1:${UI_PORT}/healthz" 2>/dev/null || true)"
        if [[ "$BODY" != *'"status"'* && -n "$UI_BIND_HOST" && "$UI_BIND_HOST" != "127.0.0.1" && "$UI_BIND_HOST" != "0.0.0.0" ]]; then
          BODY="$(curl --noproxy '*' -fsSk --max-time 3 "https://${UI_BIND_HOST}:${UI_PORT}/healthz" 2>/dev/null || true)"
        fi
        if [[ "$BODY" == *'"status"'* ]]; then
          UI_OK=1
        fi
      fi
      if [[ "$MGMT_OK" -eq 1 && "$UI_OK" -eq 1 ]]; then
        HEALTHY=1
        break
      fi
      sleep 2
    done
    if [[ "$HEALTHY" -ne 1 ]]; then
      echo "[ERROR] HTTPS /healthz 30s 内未就绪 (mgmt_ok=${MGMT_OK}, ui_ok=${UI_OK})，触发自动回滚" >&2
      false
    fi
  else
    echo "[5/5] 已按 --skip-restart 跳过服务重启与实时探活（沙箱校验模式）。"
  fi

  trap - ERR
  local NEW_VER
  NEW_VER="$(tr -d '\r\n' < "${APP_ROOT}/app/VERSION" 2>/dev/null || echo "$TARGET_VER")"

  # 若本机共存 Linux Worker 节点，尝试同步升级 worker-agent 二进制（绝不阻断或回滚已完成的主控升级）
  if [[ "$SKIP_WORKER" -eq 0 && -f "${WORKER_ROOT}/bin/worker-agent" ]]; then
    local WORKER_UPG_BIN="$SRC_ROOT/deploy/scripts/upgrade-worker.sh"
    if [[ ! -f "$WORKER_UPG_BIN" && -f "${APP_ROOT}/deploy/scripts/upgrade-worker.sh" ]]; then
      WORKER_UPG_BIN="${APP_ROOT}/deploy/scripts/upgrade-worker.sh"
    fi
    if [[ -f "$WORKER_UPG_BIN" ]]; then
      echo "[5b/5] 检测到本机共存 Worker 节点 (${WORKER_ROOT})，同步升级 worker-agent..."
      local WORKER_VER="$RESOLVED_TAG"
      if [[ -n "$LOCAL_ARCHIVE" || "$WORKER_VER" == "latest" ]]; then
        WORKER_VER="$TARGET_VER"
      fi
      local W_ARGS=(--repo "$REPO" --version "$WORKER_VER" --worker-root "$WORKER_ROOT" --source-dir "$SRC_ROOT")
      if [[ "$SKIP_RESTART" -eq 1 ]]; then
        W_ARGS+=(--skip-restart)
      fi
      local W_RC=0
      /bin/bash "$WORKER_UPG_BIN" "${W_ARGS[@]}" || W_RC=$?
      if [[ "$W_RC" -eq 42 ]]; then
        echo "[WARN] 本机 worker-agent 正在执行采集任务，已延后升级；任务空闲后可执行: sudo bash ${APP_ROOT}/deploy/scripts/upgrade-worker.sh --repo ${REPO} --version ${RESOLVED_TAG}" >&2
      elif [[ "$W_RC" -eq 43 ]]; then
        echo "[WARN] Release ${RESOLVED_TAG} 暂无预编译 worker-agent 资产且本机无 Go 工具链，已跳过本机 worker-agent 升级。" >&2
      elif [[ "$W_RC" -ne 0 ]]; then
        echo "[WARN] 本机 worker-agent 同步升级未完成 (rc=${W_RC})，已自动保留原 Worker 二进制；主控升级不受影响。" >&2
      fi
    fi
  fi

  rm -rf "$WORK_DIR"
  echo "[OK] 无损覆盖更新完成！当前版本: ${NEW_VER}（备份保留在 ${BACKUP_DIR}）"
}

main "$@"
