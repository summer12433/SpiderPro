#!/usr/bin/env bash
# SpiderPro — 无损覆盖升级脚本 (Non-Destructive In-Place Upgrade)
# 保障边界：
#   1. 绝不覆盖或清空 PostgreSQL / Redis 数据卷、已发布爬虫项目包(var/projects)、本地配置(etc/*.json)与密钥证书(secrets/)；
#   2. 升级前先在临时目录校验发布包结构与全部 SQL 迁移 SHA-256 完整性，再完整备份当前 app/ 与 public-ui-proxy.py；
#   3. 优先通过 github.com/releases/latest 重定向解析版本并走 codeload 下载，彻底免疫 api.github.com 60次/小时匿名限流；
#   4. 重启后通过原生 HTTPS 轮询核验 /healthz（含 status 字段），若异常立即自动回滚至升级前备份。
set -euo pipefail

APP_ROOT="${SPIDERPRO_MASTER_ROOT:-/home/crawler-platform-master}"
REPO="${SPIDERPRO_GITHUB_REPO:-summer12433/SpiderPro}"
VERSION_TAG="latest"
LOCAL_ARCHIVE=""
DRY_RUN=0
SKIP_RESTART=0

usage() {
  cat >&2 <<'EOF'
用法:
  upgrade-master.sh [--repo <owner/repo|https://github.com/owner/repo>] [--version <vX.Y.Z|latest>] [--dry-run] [--app-root <dir>] [--skip-restart]
  upgrade-master.sh --archive <release.tar.gz> [--dry-run] [--app-root <dir>] [--skip-restart]
EOF
  exit 1
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --repo) REPO="${2:-}"; shift 2 ;;
    --version) VERSION_TAG="${2:-latest}"; shift 2 ;;
    --archive) LOCAL_ARCHIVE="${2:-}"; shift 2 ;;
    --app-root) APP_ROOT="${2:-}"; shift 2 ;;
    --dry-run) DRY_RUN=1; shift 1 ;;
    --skip-restart) SKIP_RESTART=1; shift 1 ;;
    -h|--help) usage ;;
    *) usage ;;
  esac
done

PYTHON_BIN="python3"
if [[ -x "${APP_ROOT}/runtime/python/bin/python3" ]]; then
  PYTHON_BIN="${APP_ROOT}/runtime/python/bin/python3"
fi
if ! command -v "$PYTHON_BIN" >/dev/null 2>&1; then
  echo "[ERROR] 未找到可用的 python3 运行时" >&2
  exit 1
fi

normalize_repo() {
  "$PYTHON_BIN" - "$1" <<'PY'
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
}

if [[ -z "$LOCAL_ARCHIVE" ]]; then
  if ! REPO="$(normalize_repo "$REPO")"; then
    echo "[ERROR] 非法的 GitHub 仓库地址，请传入 owner/repo 或 https://github.com/owner/repo" >&2
    exit 1
  fi
fi

WORK_DIR="$(mktemp -d /tmp/spiderpro-upgrade.XXXXXX)"
trap 'rm -rf "$WORK_DIR"' EXIT

RESOLVED_TAG="$VERSION_TAG"
if [[ -n "$LOCAL_ARCHIVE" ]]; then
  if [[ ! -f "$LOCAL_ARCHIVE" ]]; then
    echo "[ERROR] 本地发布包不存在: ${LOCAL_ARCHIVE}" >&2
    exit 1
  fi
  cp "$LOCAL_ARCHIVE" "$WORK_DIR/release.tar.gz"
  echo "[1/5] 使用本地发布包: ${LOCAL_ARCHIVE}"
else
  TAR_URL=""
  if [[ "$VERSION_TAG" == "latest" ]]; then
    # 1. 优先通过 github.com/releases/latest 重定向获取最新 Tag（不消耗 api.github.com 限额）
    EFFECTIVE_URL="$(curl -fsSL -o /dev/null -w '%{url_effective}' "https://github.com/${REPO}/releases/latest" || true)"
    TAG_FROM_REDIRECT="$(printf '%s' "$EFFECTIVE_URL" | sed -n 's#.*/releases/tag/\([^/?#]*\).*#\1#p')"
    if [[ -n "$TAG_FROM_REDIRECT" ]]; then
      RESOLVED_TAG="$TAG_FROM_REDIRECT"
      TAR_URL="https://github.com/${REPO}/archive/refs/tags/${RESOLVED_TAG}.tar.gz"
    fi
    # 2. 兜底回退至 api.github.com（支持可选 GITHUB_TOKEN / SPIDERPRO_GITHUB_TOKEN）
    if [[ -z "$TAR_URL" ]]; then
      AUTH_ARGS=()
      GH_TOKEN="${SPIDERPRO_GITHUB_TOKEN:-${GITHUB_TOKEN:-}}"
      if [[ -n "$GH_TOKEN" ]]; then
        AUTH_ARGS=(-H "Authorization: Bearer ${GH_TOKEN}")
      fi
      API_JSON="$(curl -fsSL -H 'Accept: application/vnd.github+json' "${AUTH_ARGS[@]}" "https://api.github.com/repos/${REPO}/releases/latest" || true)"
      TAR_URL="$("$PYTHON_BIN" -c 'import json,sys; d=json.loads(sys.stdin.read() or "{}"); print(d.get("tarball_url",""))' <<<"$API_JSON" 2>/dev/null || true)"
      TAG_FROM_API="$("$PYTHON_BIN" -c 'import json,sys; d=json.loads(sys.stdin.read() or "{}"); print(d.get("tag_name",""))' <<<"$API_JSON" 2>/dev/null || true)"
      if [[ -n "$TAG_FROM_API" ]]; then
        RESOLVED_TAG="$TAG_FROM_API"
      fi
    fi
    if [[ -z "$TAR_URL" ]]; then
      TAGS_JSON="$(curl -fsSL -H 'Accept: application/vnd.github+json' "https://api.github.com/repos/${REPO}/tags?per_page=1" || true)"
      TAR_URL="$("$PYTHON_BIN" -c 'import json,sys; a=json.loads(sys.stdin.read() or "[]"); print(a[0].get("tarball_url","") if isinstance(a,list) and a else "")' <<<"$TAGS_JSON" 2>/dev/null || true)"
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
  curl -fL --retry 3 --connect-timeout 15 -o "$WORK_DIR/release.tar.gz" "$TAR_URL"
fi

mkdir -p "$WORK_DIR/src"
tar -xzf "$WORK_DIR/release.tar.gz" -C "$WORK_DIR/src" --strip-components=1
SRC_ROOT="$WORK_DIR/src"
if [[ -d "$SRC_ROOT/code/src/crawler_management" ]]; then
  SRC_ROOT="$SRC_ROOT/code"
fi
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

PLAN_JSON="$("$PYTHON_BIN" -I -B "$SRC_ROOT/migrate_database.py" --plan)"
MIG_COUNT="$("$PYTHON_BIN" -c 'import json,sys; d=json.loads(sys.stdin.read()); print(len(d.get("revisions") or d.get("migrations") or []))' <<<"$PLAN_JSON")"
TARGET_VER="$(tr -d '\r\n' < "$SRC_ROOT/VERSION" 2>/dev/null || echo "$RESOLVED_TAG")"
echo "[PREFLIGHT] 发布包校验通过: version=${TARGET_VER}, migrations_verified=${MIG_COUNT}"

if [[ "$DRY_RUN" -eq 1 ]]; then
  echo "[OK] UPGRADE_DRY_RUN_OK repo=${REPO} version=${TARGET_VER} migrations=${MIG_COUNT}"
  exit 0
fi

if [[ ! -d "${APP_ROOT}/app" ]]; then
  echo "[ERROR] 目标主控应用目录不存在: ${APP_ROOT}/app（如为 Docker Compose 部署，请在 deploy/quickstart 执行 git pull && docker compose up -d --build）" >&2
  exit 1
fi

TS="$(date -u +%Y%m%dT%H%M%SZ)"
BACKUP_DIR="${APP_ROOT}/deploy/upgrade-backup-${TS}"
echo "[2/5] 正在备份当前代码至 ${BACKUP_DIR}（保留数据库、爬虫项目包与密钥配置不动）..."
mkdir -p "$BACKUP_DIR"
cp -a "${APP_ROOT}/app" "$BACKUP_DIR/app"
if [[ -f "${APP_ROOT}/bin/public-ui-proxy.py" ]]; then
  cp -a "${APP_ROOT}/bin/public-ui-proxy.py" "$BACKUP_DIR/public-ui-proxy.py"
fi

rollback() {
  echo "[ROLLBACK] 检测到异常，正在自动回滚至升级前版本 ${BACKUP_DIR}..." >&2
  rm -rf "${APP_ROOT}/app"
  cp -a "$BACKUP_DIR/app" "${APP_ROOT}/app"
  if [[ -f "$BACKUP_DIR/public-ui-proxy.py" ]]; then
    cp -a "$BACKUP_DIR/public-ui-proxy.py" "${APP_ROOT}/bin/public-ui-proxy.py"
  fi
  if [[ "$SKIP_RESTART" -eq 0 ]]; then
    systemctl restart crawler-platform-master-management-https.service crawler-platform-master-public-ui.service || true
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
for top_py in management_api.py migrate_database.py VERSION; do
  if [[ -f "$SRC_ROOT/$top_py" ]]; then
    cp -a "$SRC_ROOT/$top_py" "${APP_ROOT}/app/$top_py"
  fi
done
if [[ -f "$SRC_ROOT/deploy/scripts/public_ui_proxy.py" && -d "${APP_ROOT}/bin" ]]; then
  cp -a "$SRC_ROOT/deploy/scripts/public_ui_proxy.py" "${APP_ROOT}/bin/public-ui-proxy.py"
  chmod 0700 "${APP_ROOT}/bin/public-ui-proxy.py"
fi
if [[ -f "$SRC_ROOT/deploy/scripts/upgrade-master.sh" && -d "${APP_ROOT}/deploy/scripts" ]]; then
  cp -a "$SRC_ROOT/deploy/scripts/upgrade-master.sh" "${APP_ROOT}/deploy/scripts/upgrade-master.sh"
  chmod 0755 "${APP_ROOT}/deploy/scripts/upgrade-master.sh"
fi
find "${APP_ROOT}/app" -name "__pycache__" -type d -exec rm -rf {} + 2>/dev/null || true

echo "[4/5] 正在核验已安装 SQL 迁移清单（并在配置 SPIDERPRO_PG_DSN 时执行前向迁移）..."
"$PYTHON_BIN" -I -B "${APP_ROOT}/app/migrate_database.py" --plan >/dev/null
if [[ -n "${SPIDERPRO_PG_DSN:-}" ]]; then
  "$PYTHON_BIN" -I -B - "${APP_ROOT}/app" <<'PY'
import os, sys
from pathlib import Path
app_dir = Path(sys.argv[1])
sys.path.insert(0, str(app_dir / "src"))
import psycopg
from crawler_storage.migrations import apply_migrations, load_migrations

class _Adapter:
    def __init__(self, conn):
        self._conn = conn
    def execute(self, sql, params=()):
        with self._conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall() if cur.description else []
    def commit(self):
        self._conn.commit()
    def rollback(self):
        self._conn.rollback()

with psycopg.connect(os.environ["SPIDERPRO_PG_DSN"], autocommit=False) as conn:
    res = apply_migrations(_Adapter(conn), load_migrations(app_dir / "migrations"))
    print(f"[MIGRATE] current_version={res.get('current_version')} applied={len(res.get('applied') or [])}")
PY
fi

if [[ "$SKIP_RESTART" -eq 0 ]]; then
  echo "[5/5] 正在平滑重启管理服务并经 HTTPS 核验健康状态..."
  systemctl restart crawler-platform-master-management-https.service
  systemctl restart crawler-platform-master-public-ui.service
  UI_PORT="${SPIDERPRO_UI_PORT:-18446}"
  MGMT_PORT="${SPIDERPRO_MGMT_PORT:-18445}"
  HEALTHY=0
  for _ in $(seq 1 15); do
    BODY="$(curl -fsSk --max-time 3 "https://127.0.0.1:${UI_PORT}/healthz" 2>/dev/null || true)"
    if [[ "$BODY" != *'"status"'* ]]; then
      BODY="$(curl -fsSk --max-time 3 --resolve "manage.crawler.internal:${MGMT_PORT}:127.0.0.1" "https://manage.crawler.internal:${MGMT_PORT}/healthz" 2>/dev/null || true)"
    fi
    if [[ "$BODY" == *'"status"'* ]]; then
      HEALTHY=1
      break
    fi
    sleep 2
  done
  if [[ "$HEALTHY" -ne 1 ]]; then
    echo "[ERROR] HTTPS /healthz 30s 内未就绪，触发自动回滚" >&2
    false
  fi
else
  echo "[5/5] 已按 --skip-restart 跳过服务重启与实时探活（沙箱校验模式）。"
fi

trap - ERR
rm -rf "$WORK_DIR"
NEW_VER="$(tr -d '\r\n' < "${APP_ROOT}/app/VERSION" 2>/dev/null || echo "$TARGET_VER")"
echo "[OK] 无损覆盖更新完成！当前版本: ${NEW_VER}（备份保留在 ${BACKUP_DIR}）"
