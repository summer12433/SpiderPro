#!/usr/bin/env bash
# SpiderPro — Linux Worker Agent 原子无损升级脚本 (Non-Destructive Worker Upgrade)
# 保障边界：
#   1. 绝不触碰 Worker 配置(etc/worker-agent.json)、mTLS 证书密钥(secrets/)、项目缓存与任务运行账本(var/)；
#   2. 优先下载 GitHub Release 预编译静态二进制 worker-agent-linux-<arch> 并强制校验 .sha256；若无预编译资产且本机装有 Go 工具链则自动源码静态编译；亦支持 --binary 离线安装；
#   3. 停服前强制运行新二进制 --check-config 并检查 /proc/<MainPID>/task/<MainPID>/children，默认绝不中断正在采集中的爬虫子进程（返回码 42）；
#   4. 全部逻辑封装于 main() 预解析并采用临时文件原子 mv -f 切换二进制、脚本与 preflight SHA-256 Pin，并执行真实 preflight；
#   5. 任意步骤失败自动回滚二进制与 preflight Pin 并恢复原服务运行。
set -euo pipefail

usage() {
  cat >&2 <<'EOF'
用法:
  upgrade-worker.sh [--repo <owner/repo|https://github.com/owner/repo>] [--version <vX.Y.Z|latest>] [--worker-root <dir>] [--service <unit>] [--dry-run] [--skip-restart] [--force]
  upgrade-worker.sh --binary <path-to-worker-agent> [--sha256 <hex64>] [--worker-root <dir>] [--service <unit>] [--dry-run] [--skip-restart] [--force]
EOF
  exit 1
}

atomic_install_file() {
  local src="$1"
  local dst="$2"
  local mode="$3"
  local tmp="${dst}.upg.$$"
  cp "$src" "$tmp"
  chmod "$mode" "$tmp"
  mv -f "$tmp" "$dst"
}

compute_sha256() {
  local target="$1"
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$target" | awk '{print tolower($1)}'
  else
    python3 -I -B -c 'import hashlib,pathlib,sys; print(hashlib.sha256(pathlib.Path(sys.argv[1]).read_bytes()).hexdigest())' "$target"
  fi
}

run_worker_check_config() {
  local bin_path="$1"
  local cfg_path="$2"
  local svc_unit="$3"
  local worker_root="$4"
  if [[ "$(id -u)" -eq 0 ]]; then
    local target_user=""
    local target_uid=""
    local target_gid=""
    if command -v systemctl >/dev/null 2>&1; then
      target_user="$(systemctl show "$svc_unit" -p User --value 2>/dev/null || true)"
    fi
    if [[ -n "$target_user" && "$target_user" != "root" && "$target_user" != "0" ]]; then
      target_uid="$(id -u "$target_user" 2>/dev/null || true)"
      target_gid="$(id -g "$target_user" 2>/dev/null || true)"
    else
      target_user=""
      local probe_path="${worker_root}/state"
      [[ -e "$probe_path" ]] || probe_path="$cfg_path"
      [[ -e "$probe_path" ]] || probe_path="$worker_root"
      target_uid="$(stat -c '%u' "$probe_path" 2>/dev/null || echo '0')"
      target_gid="$(stat -c '%g' "$probe_path" 2>/dev/null || echo '0')"
      if [[ "$target_uid" =~ ^[0-9]+$ && "$target_uid" -ne 0 ]]; then
        target_user="$(id -un "$target_uid" 2>/dev/null || stat -c '%U' "$probe_path" 2>/dev/null || true)"
        if [[ "$target_user" == "UNKNOWN" ]]; then
          target_user=""
        fi
      fi
    fi
    if [[ "$target_uid" =~ ^[0-9]+$ && "$target_uid" -ne 0 ]]; then
      # Ensure non-root worker user can traverse temporary staging directory to exec CAND_BIN
      if [[ -n "${WORK_DIR:-}" && "$bin_path" == "$WORK_DIR"/* ]]; then
        chmod 0711 "$WORK_DIR" 2>/dev/null || true
      fi
      if [[ -n "$target_user" ]] && command -v runuser >/dev/null 2>&1; then
        runuser -u "$target_user" -- "$bin_path" --config "$cfg_path" --check-config >/dev/null
        return $?
      elif [[ -n "$target_user" ]] && command -v sudo >/dev/null 2>&1; then
        sudo -u "$target_user" -- "$bin_path" --config "$cfg_path" --check-config >/dev/null
        return $?
      elif [[ -n "$target_user" ]] && command -v su >/dev/null 2>&1; then
        su -s /bin/sh "$target_user" -c '"$1" --config "$2" --check-config' _ "$bin_path" "$cfg_path" >/dev/null
        return $?
      elif command -v python3 >/dev/null 2>&1; then
        [[ "$target_gid" =~ ^[0-9]+$ ]] || target_gid="$target_uid"
        python3 -c 'import subprocess, sys; r = subprocess.run([sys.argv[1], "--config", sys.argv[2], "--check-config"], user=int(sys.argv[3]), group=int(sys.argv[4])); raise SystemExit(r.returncode)' "$bin_path" "$cfg_path" "$target_uid" "$target_gid" >/dev/null
        return $?
      fi
    fi
  fi
  "$bin_path" --config "$cfg_path" --check-config >/dev/null
}

main() {
  local WORKER_ROOT="${SPIDERPRO_WORKER_ROOT:-/home/crawler-platform-worker}"
  local SERVICE_UNIT="${SPIDERPRO_WORKER_SERVICE:-crawler-platform-worker-worker.service}"
  local REPO="${SPIDERPRO_GITHUB_REPO:-summer12433/SpiderPro}"
  local VERSION_TAG="latest"
  local LOCAL_BINARY=""
  local EXPECTED_SHA=""
  local SOURCE_DIR=""
  local DRY_RUN=0
  local SKIP_RESTART=0
  local FORCE=0

  while [[ $# -gt 0 ]]; do
    case "$1" in
      --repo) REPO="${2:-}"; shift 2 ;;
      --version) VERSION_TAG="${2:-latest}"; shift 2 ;;
      --binary) LOCAL_BINARY="${2:-}"; shift 2 ;;
      --sha256) EXPECTED_SHA="${2:-}"; shift 2 ;;
      --worker-root) WORKER_ROOT="${2:-}"; shift 2 ;;
      --service) SERVICE_UNIT="${2:-}"; shift 2 ;;
      --source-dir) SOURCE_DIR="${2:-}"; shift 2 ;;
      --dry-run) DRY_RUN=1; shift 1 ;;
      --skip-restart) SKIP_RESTART=1; shift 1 ;;
      --force) FORCE=1; shift 1 ;;
      -h|--help) usage ;;
      *) usage ;;
    esac
  done

  local RAW_ARCH ARCH
  RAW_ARCH="$(uname -m)"
  case "$RAW_ARCH" in
    x86_64|amd64) ARCH="amd64" ;;
    aarch64|arm64) ARCH="arm64" ;;
    *)
      echo "[ERROR] 暂不支持的 CPU 架构: ${RAW_ARCH}" >&2
      exit 1
      ;;
  esac

  local BIN_PATH="${WORKER_ROOT}/bin/worker-agent"
  local CFG_PATH="${WORKER_ROOT}/etc/worker-agent.json"
  if [[ ! -f "$CFG_PATH" && -f "${WORKER_ROOT}/etc/worker.json" ]]; then
    CFG_PATH="${WORKER_ROOT}/etc/worker.json"
  fi
  local PREFLIGHT_PATH="${WORKER_ROOT}/deploy/preflight/crawler-platform-worker-worker.sh"

  if [[ ! -f "$BIN_PATH" ]]; then
    echo "[ERROR] 目标 Worker 二进制不存在: ${BIN_PATH}" >&2
    exit 1
  fi

  WORK_DIR="$(mktemp -d /tmp/spiderpro-worker-upgrade.XXXXXX)"
  trap 'rm -rf "$WORK_DIR"' EXIT

  local CAND_BIN="$WORK_DIR/worker-agent.new"
  local RESOLVED_TAG="$VERSION_TAG"

  if [[ -n "$LOCAL_BINARY" ]]; then
    if [[ ! -f "$LOCAL_BINARY" ]]; then
      echo "[ERROR] 指定的本地二进制不存在: ${LOCAL_BINARY}" >&2
      exit 1
    fi
    cp "$LOCAL_BINARY" "$CAND_BIN"
    if [[ -n "$EXPECTED_SHA" ]]; then
      local GOT_LOCAL_SHA
      GOT_LOCAL_SHA="$(compute_sha256 "$CAND_BIN")"
      if [[ "$GOT_LOCAL_SHA" != "$(printf '%s' "$EXPECTED_SHA" | tr 'A-Z' 'a-z')" ]]; then
        echo "[ERROR] 本地二进制 SHA-256 校验失败: got=${GOT_LOCAL_SHA} expected=${EXPECTED_SHA}" >&2
        exit 1
      fi
    fi
    echo "[1/4] 使用本地 worker-agent 二进制: ${LOCAL_BINARY}"
  else
    local ASSET_NAME="worker-agent-linux-${ARCH}"
    if [[ -n "$SOURCE_DIR" && ! -f "$SOURCE_DIR/go.mod" && -f "$SOURCE_DIR/code/go.mod" ]]; then
      SOURCE_DIR="$SOURCE_DIR/code"
    fi

    local OBTAINED=0
    local TRIED_LOCAL_BUILD=0
    if [[ -n "$SOURCE_DIR" && -f "$SOURCE_DIR/go.mod" ]] && command -v go >/dev/null 2>&1; then
      TRIED_LOCAL_BUILD=1
      echo "[1a/4] 使用本地源码目录编译 ${ASSET_NAME}..."
      if (cd "$SOURCE_DIR" && CGO_ENABLED=0 GOOS=linux GOARCH="$ARCH" go build -trimpath -ldflags="-s -w" -o "$CAND_BIN" ./worker/cmd/worker-agent); then
        OBTAINED=1
      else
        echo "[WARN] 本地源码目录 Go 编译失败，回退尝试 GitHub Release 预编译资产..." >&2
        rm -f "$CAND_BIN"
      fi
    fi

    if [[ "$OBTAINED" -eq 0 ]]; then
      # 规范化 GitHub 仓库地址
      REPO="$(printf '%s' "$REPO" | sed -E 's|[#?].*$||; s|^https?://(www\.)?github\.com/||I; s|^git@github\.com:||I; s|\.git$||I; s|^/+||; s|(/releases/.*\|/+)$||')"
      if [[ ! "$REPO" =~ ^[A-Za-z0-9._-]{1,64}/[A-Za-z0-9._-]{1,100}$ ]]; then
        echo "[ERROR] 非法的 GitHub 仓库地址: ${REPO}" >&2
        exit 1
      fi

      local AUTH_ARGS=()
      local GH_TOKEN="${SPIDERPRO_GITHUB_TOKEN:-${GITHUB_TOKEN:-}}"
      if [[ -n "$GH_TOKEN" ]]; then
        AUTH_ARGS=(-H "Authorization: Bearer ${GH_TOKEN}")
      fi

      if [[ "$VERSION_TAG" == "latest" ]]; then
        local EFFECTIVE_URL TAG_FROM_REDIRECT
        EFFECTIVE_URL="$(curl -fsSL --connect-timeout 10 --max-time 20 ${AUTH_ARGS[@]+"${AUTH_ARGS[@]}"} -o /dev/null -w '%{url_effective}' "https://github.com/${REPO}/releases/latest" || true)"
        TAG_FROM_REDIRECT="$(printf '%s' "$EFFECTIVE_URL" | sed -n 's#.*/releases/tag/\([^/?#]*\).*#\1#p')"
        if [[ -n "$TAG_FROM_REDIRECT" ]]; then
          RESOLVED_TAG="$TAG_FROM_REDIRECT"
        else
          RESOLVED_TAG="$(curl -fsSL --connect-timeout 10 --max-time 20 ${AUTH_ARGS[@]+"${AUTH_ARGS[@]}"} -H "Accept: application/vnd.github+json" "https://api.github.com/repos/${REPO}/releases/latest" 2>/dev/null | sed -n 's/.*"tag_name"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' | head -n1 || true)"
        fi
        if [[ -z "$RESOLVED_TAG" || "$RESOLVED_TAG" == "latest" ]]; then
          echo "[ERROR] 无法解析 GitHub 最新版本 Tag (${REPO})" >&2
          exit 1
        fi
      fi

      local ASSET_URL="https://github.com/${REPO}/releases/download/${RESOLVED_TAG}/${ASSET_NAME}"
      local SHA_URL="${ASSET_URL}.sha256"
      echo "[1/4] 正在获取 Worker 二进制 (${REPO} @ ${RESOLVED_TAG}, ${ASSET_NAME})..."

      if curl -fsSL --connect-timeout 8 --max-time 30 ${AUTH_ARGS[@]+"${AUTH_ARGS[@]}"} "$ASSET_URL" -o "$CAND_BIN" 2>/dev/null \
        && curl -fsSL --connect-timeout 8 --max-time 15 ${AUTH_ARGS[@]+"${AUTH_ARGS[@]}"} "$SHA_URL" -o "$WORK_DIR/${ASSET_NAME}.sha256" 2>/dev/null; then
        local WANT_SHA GOT_SHA
        WANT_SHA="$(awk '{print tolower($1)}' "$WORK_DIR/${ASSET_NAME}.sha256" | head -n1)"
        GOT_SHA="$(compute_sha256 "$CAND_BIN")"
        if [[ ! "$WANT_SHA" =~ ^[a-f0-9]{64}$ || "$GOT_SHA" != "$WANT_SHA" ]]; then
          echo "[ERROR] Release 资产 ${ASSET_NAME} SHA-256 校验失败: got=${GOT_SHA} expected=${WANT_SHA}" >&2
          exit 1
        fi
        echo "[PREFLIGHT] 已通过 GitHub Release 预编译资产校验: ${ASSET_NAME} (sha256=${GOT_SHA:0:12})"
        OBTAINED=1
      fi

      if [[ "$OBTAINED" -eq 0 && "$TRIED_LOCAL_BUILD" -eq 0 ]]; then
        if command -v go >/dev/null 2>&1; then
          local BUILD_SRC="$SOURCE_DIR"
          if [[ -z "$BUILD_SRC" || ! -f "$BUILD_SRC/go.mod" ]]; then
            echo "[1b/4] Release 未附带 ${ASSET_NAME}，回退至本机 Go 工具链源码编译..."
            local TAR_URL="https://github.com/${REPO}/archive/refs/tags/${RESOLVED_TAG}.tar.gz"
            if ! curl -fsSL --connect-timeout 15 --max-time 180 ${AUTH_ARGS[@]+"${AUTH_ARGS[@]}"} "$TAR_URL" -o "$WORK_DIR/release.tar.gz"; then
              curl -fsSL --connect-timeout 15 --max-time 180 ${AUTH_ARGS[@]+"${AUTH_ARGS[@]}"} "https://codeload.github.com/${REPO}/tar.gz/refs/tags/${RESOLVED_TAG}" -o "$WORK_DIR/release.tar.gz"
            fi
            mkdir -p "$WORK_DIR/src"
            tar -xzf "$WORK_DIR/release.tar.gz" -C "$WORK_DIR/src"
            BUILD_SRC="$(find "$WORK_DIR/src" -mindepth 1 -maxdepth 1 -type d | head -n 1)"
          fi
          if [[ -n "$BUILD_SRC" && ! -f "$BUILD_SRC/go.mod" && -f "$BUILD_SRC/code/go.mod" ]]; then
            BUILD_SRC="$BUILD_SRC/code"
          fi
          if [[ -n "$BUILD_SRC" && -f "$BUILD_SRC/go.mod" ]]; then
            if (cd "$BUILD_SRC" && CGO_ENABLED=0 GOOS=linux GOARCH="$ARCH" go build -trimpath -ldflags="-s -w" -o "$CAND_BIN" ./worker/cmd/worker-agent); then
              OBTAINED=1
            else
              rm -f "$CAND_BIN"
            fi
          fi
        fi
      fi
    fi

    if [[ "$OBTAINED" -ne 1 ]]; then
      echo "[WARN] Release ${RESOLVED_TAG} 暂无预编译资产 ${ASSET_NAME} 且本机未安装兼容 Go 工具链，跳过 worker-agent 升级。" >&2
      exit 43
    fi
  fi

  chmod 0755 "$CAND_BIN"
  local OLD_SHA NEW_SHA
  OLD_SHA="$(compute_sha256 "$BIN_PATH")"
  NEW_SHA="$(compute_sha256 "$CAND_BIN")"

  if [[ "$OLD_SHA" == "$NEW_SHA" ]]; then
    echo "[OK] worker-agent 已是最新二进制 (sha256=${NEW_SHA:0:12})，无需重启。"
    exit 0
  fi

  echo "[2/4] 正在预检新 worker-agent 二进制 (sha256=${NEW_SHA:0:12})..."
  if [[ -f "$CFG_PATH" ]]; then
    run_worker_check_config "$CAND_BIN" "$CFG_PATH" "$SERVICE_UNIT" "$WORKER_ROOT"
  fi

  if [[ "$DRY_RUN" -eq 1 ]]; then
    echo "[OK] WORKER_UPGRADE_DRY_RUN_OK worker_root=${WORKER_ROOT} old=${OLD_SHA:0:12} new=${NEW_SHA:0:12}"
    exit 0
  fi

  if [[ "$SKIP_RESTART" -eq 0 && "$FORCE" -eq 0 ]] && command -v systemctl >/dev/null 2>&1; then
    local MAIN_PID
    MAIN_PID="$(systemctl show "$SERVICE_UNIT" -p MainPID --value 2>/dev/null || echo "0")"
    if [[ "$MAIN_PID" =~ ^[0-9]+$ && "$MAIN_PID" -gt 1 ]]; then
      local HAS_CHILDREN=0
      local CHILD_FILE
      for CHILD_FILE in /proc/"${MAIN_PID}"/task/*/children; do
        if [[ -r "$CHILD_FILE" && -n "$(tr -d '[:space:]' < "$CHILD_FILE" 2>/dev/null || true)" ]]; then
          HAS_CHILDREN=1
          break
        fi
      done
      if [[ "$HAS_CHILDREN" -eq 0 ]] && command -v pgrep >/dev/null 2>&1; then
        if pgrep -P "$MAIN_PID" >/dev/null 2>&1; then
          HAS_CHILDREN=1
        fi
      fi
      if [[ "$HAS_CHILDREN" -eq 1 ]]; then
        echo "[WARN] 检测到 worker-agent (PID=${MAIN_PID}) 存在运行中的采集子进程，拒绝中断任务；请等待任务结束后重试或追加 --force。" >&2
        exit 42
      fi
    fi
  fi

  local BIN_MODE BIN_OWNER PRE_MODE PRE_OWNER
  BIN_MODE="$(stat -c '%a' "$BIN_PATH" 2>/dev/null || echo '755')"
  BIN_OWNER="$(stat -c '%u:%g' "$BIN_PATH" 2>/dev/null || echo '0:0')"
  PRE_MODE=""
  PRE_OWNER=""
  if [[ -f "$PREFLIGHT_PATH" ]]; then
    PRE_MODE="$(stat -c '%a' "$PREFLIGHT_PATH" 2>/dev/null || echo '755')"
    PRE_OWNER="$(stat -c '%u:%g' "$PREFLIGHT_PATH" 2>/dev/null || echo '0:0')"
  fi

  local TS
  TS="$(date -u +%Y%m%dT%H%M%SZ)"
  BACKUP_DIR="${WORKER_ROOT}/deploy/worker-upgrade-backup-${TS}"
  mkdir -p "$BACKUP_DIR"
  cp -a "$BIN_PATH" "$BACKUP_DIR/worker-agent"
  if [[ -f "$PREFLIGHT_PATH" ]]; then
    cp -a "$PREFLIGHT_PATH" "$BACKUP_DIR/crawler-platform-worker-worker.sh"
  fi

  _WUPG_BIN="$BIN_PATH"
  _WUPG_PRE="$PREFLIGHT_PATH"
  _WUPG_SVC="$SERVICE_UNIT"
  _WUPG_SKIP="$SKIP_RESTART"
  _WUPG_BIN_MODE="$BIN_MODE"
  _WUPG_BIN_OWNER="$BIN_OWNER"
  _WUPG_PRE_MODE="$PRE_MODE"
  _WUPG_PRE_OWNER="$PRE_OWNER"

  rollback() {
    echo "[ROLLBACK] Worker 升级异常，正在自动回滚至 ${BACKUP_DIR}..." >&2
    if [[ "$_WUPG_SKIP" -eq 0 ]] && command -v systemctl >/dev/null 2>&1; then
      systemctl stop "$_WUPG_SVC" || true
    fi
    if [[ -f "$BACKUP_DIR/worker-agent" ]]; then
      atomic_install_file "$BACKUP_DIR/worker-agent" "$_WUPG_BIN" "$_WUPG_BIN_MODE"
      if [[ "$(id -u)" -eq 0 && -n "$_WUPG_BIN_OWNER" ]]; then
        chown "$_WUPG_BIN_OWNER" "$_WUPG_BIN" || true
      fi
    fi
    if [[ -f "$BACKUP_DIR/crawler-platform-worker-worker.sh" ]]; then
      atomic_install_file "$BACKUP_DIR/crawler-platform-worker-worker.sh" "$_WUPG_PRE" "$_WUPG_PRE_MODE"
      if [[ "$(id -u)" -eq 0 && -n "$_WUPG_PRE_OWNER" ]]; then
        chown "$_WUPG_PRE_OWNER" "$_WUPG_PRE" || true
      fi
    fi
    if [[ "$_WUPG_SKIP" -eq 0 ]] && command -v systemctl >/dev/null 2>&1; then
      systemctl start "$_WUPG_SVC" || true
    fi
    exit 1
  }
  trap 'rollback' ERR

  echo "[3/4] 正在原子切换 worker-agent 二进制并轮换 preflight SHA-256 Pin..."
  if [[ "$SKIP_RESTART" -eq 0 ]] && command -v systemctl >/dev/null 2>&1; then
    systemctl stop "$SERVICE_UNIT"
  fi

  atomic_install_file "$CAND_BIN" "$BIN_PATH" "$BIN_MODE"
  if [[ "$(id -u)" -eq 0 && -n "$BIN_OWNER" ]]; then
    chown "$BIN_OWNER" "$BIN_PATH"
  fi

  if [[ -f "$PREFLIGHT_PATH" ]]; then
    if grep -q "$OLD_SHA" "$PREFLIGHT_PATH"; then
      local COUNT_MATCH
      COUNT_MATCH="$(grep -c "$OLD_SHA" "$PREFLIGHT_PATH" || echo 0)"
      if [[ "$COUNT_MATCH" -ne 1 ]]; then
        echo "[ERROR] Worker preflight 脚本中旧 SHA-256 出现次数异常 (${COUNT_MATCH})，触发回滚" >&2
        false
      fi
      sed "s|${OLD_SHA}|${NEW_SHA}|g" "$PREFLIGHT_PATH" > "$WORK_DIR/preflight.new"
      atomic_install_file "$WORK_DIR/preflight.new" "$PREFLIGHT_PATH" "$PRE_MODE"
      if [[ "$(id -u)" -eq 0 && -n "$PRE_OWNER" ]]; then
        chown "$PRE_OWNER" "$PREFLIGHT_PATH"
      fi
    fi
    local PF_OUT
    PF_OUT="$(/bin/sh "$PREFLIGHT_PATH")"
    if [[ "$PF_OUT" != *"LINUX_SERVICE_PREFLIGHT_OK"* ]]; then
      echo "[ERROR] Worker preflight 校验未通过: ${PF_OUT}" >&2
      false
    fi
  fi

  if [[ "$SKIP_RESTART" -eq 0 ]] && command -v systemctl >/dev/null 2>&1; then
    echo "[4/4] 正在启动 ${SERVICE_UNIT} 并核验运行态..."
    systemctl start "$SERVICE_UNIT"
    local OK_SVC=0
    for _ in $(seq 1 10); do
      local ACT SUB
      ACT="$(systemctl show "$SERVICE_UNIT" -p ActiveState --value 2>/dev/null || true)"
      SUB="$(systemctl show "$SERVICE_UNIT" -p SubState --value 2>/dev/null || true)"
      if [[ "$ACT" == "active" && "$SUB" == "running" ]]; then
        OK_SVC=1
        break
      fi
      sleep 1
    done
    if [[ "$OK_SVC" -ne 1 ]]; then
      echo "[ERROR] ${SERVICE_UNIT} 启动后 10s 内未进入 active/running，触发自动回滚" >&2
      false
    fi
  else
    echo "[4/4] 已按 --skip-restart 跳过 systemd 重启（沙箱校验模式）。"
  fi

  trap - ERR
  rm -rf "$WORK_DIR"
  echo "[OK] Worker 原子升级完成！sha256=${NEW_SHA:0:12}（备份保留在 ${BACKUP_DIR}）"
}

main "$@"
