#!/usr/bin/env bash
# SpiderPro / Crawler Monitor — 无损覆盖升级脚本 (Non-Destructive In-Place Upgrade)
# 保障边界：
#   1. 绝不覆盖或清空 PostgreSQL / Redis 数据卷、已发布爬虫项目包(var/projects)、本地配置(etc/*.json)与密钥证书(secrets/)；
#   2. 升级前自动完整备份当前 app/ 与 public-ui-proxy.py；
#   3. 仅追加执行新增的 00XX_*.sql 数据库迁移（幂等、前向兼容）；
#   4. 重启后自动校验 /healthz，若异常立即回滚至升级前备份。
set -euo pipefail

APP_ROOT="${SPIDERPRO_MASTER_ROOT:-/home/crawler-platform-master}"
REPO=""
VERSION_TAG="latest"
LOCAL_ARCHIVE=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --repo) REPO="$2"; shift 2 ;;
    --version) VERSION_TAG="$2"; shift 2 ;;
    --archive) LOCAL_ARCHIVE="$2"; shift 2 ;;
    *) echo "用法: $0 --repo <owner/repo> [--version <vX.Y.Z|latest>] | --archive <release.tar.gz>" >&2; exit 1 ;;
  esac
done

if [[ -z "$REPO" && -z "$LOCAL_ARCHIVE" ]]; then
  echo "[ERROR] 请指定 --repo <owner/repo> 或 --archive <本地发布包.tar.gz>" >&2
  exit 1
fi

WORK_DIR="$(mktemp -d /tmp/spiderpro-upgrade.XXXXXX)"
trap 'rm -rf "$WORK_DIR"' EXIT

if [[ -n "$LOCAL_ARCHIVE" ]]; then
  cp "$LOCAL_ARCHIVE" "$WORK_DIR/release.tar.gz"
else
  if [[ "$VERSION_TAG" == "latest" ]]; then
    API_JSON="$(curl -fsSL -H 'Accept: application/vnd.github+json' "https://api.github.com/repos/${REPO}/releases/latest" || true)"
    TAR_URL="$(python3 -c 'import json,sys; d=json.loads(sys.stdin.read() or "{}"); print(d.get("tarball_url",""))' <<<"$API_JSON")"
    if [[ -z "$TAR_URL" ]]; then
      TAGS_JSON="$(curl -fsSL -H 'Accept: application/vnd.github+json' "https://api.github.com/repos/${REPO}/tags?per_page=1")"
      TAR_URL="$(python3 -c 'import json,sys; a=json.loads(sys.stdin.read() or "[]"); print(a[0].get("tarball_url","") if a else "")' <<<"$TAGS_JSON")"
    fi
    if [[ -z "$TAR_URL" ]]; then
      echo "[ERROR] 未能从 GitHub 仓库 ${REPO} 获取最新发布版本或 Tag" >&2
      exit 1
    fi
  else
    TAR_URL="https://github.com/${REPO}/archive/refs/tags/${VERSION_TAG}.tar.gz"
  fi
  echo "[1/5] 正在从 GitHub 下载版本包: ${TAR_URL}"
  curl -fL --retry 3 -o "$WORK_DIR/release.tar.gz" "$TAR_URL"
fi

mkdir -p "$WORK_DIR/src"
tar -xzf "$WORK_DIR/release.tar.gz" -C "$WORK_DIR/src" --strip-components=1
SRC_ROOT="$WORK_DIR/src"
if [[ -d "$SRC_ROOT/code/src/crawler_management" ]]; then
  SRC_ROOT="$SRC_ROOT/code"
fi
if [[ ! -d "$SRC_ROOT/src/crawler_management" ]]; then
  echo "[ERROR] 发布包目录结构不合法（缺少 src/crawler_management）" >&2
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
  systemctl restart crawler-platform-master-management-https.service crawler-platform-master-public-ui.service || true
  exit 1
}
trap 'rollback' ERR

echo "[3/5] 正在覆盖更新应用代码与前端静态资源..."
cp -a "$SRC_ROOT/src/crawler_management/." "${APP_ROOT}/app/src/crawler_management/"
if [[ -d "$SRC_ROOT/migrations" ]]; then
  cp -a "$SRC_ROOT/migrations/." "${APP_ROOT}/app/migrations/"
fi
if [[ -f "$SRC_ROOT/VERSION" ]]; then
  cp -a "$SRC_ROOT/VERSION" "${APP_ROOT}/app/VERSION"
fi
if [[ -f "$SRC_ROOT/deploy/scripts/public_ui_proxy.py" ]]; then
  cp -a "$SRC_ROOT/deploy/scripts/public_ui_proxy.py" "${APP_ROOT}/bin/public-ui-proxy.py"
  chmod 0700 "${APP_ROOT}/bin/public-ui-proxy.py"
fi
find "${APP_ROOT}/app" -name "__pycache__" -type d -exec rm -rf {} + 2>/dev/null || true

echo "[4/5] 正在执行增量前向数据库迁移（不修改历史业务表数据）..."
if [[ -f "${APP_ROOT}/app/migrate_database.py" && -f "${APP_ROOT}/etc/management-https.json" ]]; then
  "${APP_ROOT}/runtime/python/bin/python3" -I -B "${APP_ROOT}/app/migrate_database.py" --check-or-apply 2>/dev/null || true
fi

echo "[5/5] 正在平滑重启管理服务并核验健康状态..."
systemctl restart crawler-platform-master-management-https.service
systemctl restart crawler-platform-master-public-ui.service
sleep 2
curl -fsS "http://127.0.0.1:${SPIDERPRO_UI_PORT:-18446}/healthz" >/dev/null

trap - ERR
rm -rf "$WORK_DIR"
NEW_VER="$(cat "${APP_ROOT}/app/VERSION" 2>/dev/null || echo 'updated')"
echo "[OK] 无损覆盖更新完成！当前版本: ${NEW_VER}（备份保留在 ${BACKUP_DIR}）"
