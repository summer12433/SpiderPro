/* Existing management API only. Templates are server-installed.
   Credentials remain in page memory; never in URL, storage or diagnostics. */
"use strict";

const $ = (id) => document.getElementById(id);
const ACTIVE_STATES = new Set(["LEASED", "RUNNING"]);
// The local acceptance bridge can attach an operator session server-side and
// mark the page with <meta name="crawler-bridge-session" content="operator">.
// The credential itself never reaches the browser.
const BRIDGE_SESSION = (() => {
  const meta = document.querySelector('meta[name="crawler-bridge-session"]');
  return !!meta && meta.getAttribute("content") === "operator";
})();
const BRIDGE_LOGGED_OUT = (() => {
  const meta = document.querySelector('meta[name="crawler-bridge-session"]');
  return !!meta && meta.getAttribute("content") === "logged_out";
})();
const BRIDGE_AUTH_REQUIRED = (() => {
  const meta = document.querySelector('meta[name="crawler-bridge-session"]');
  return !!meta && meta.getAttribute("content") === "auth_required";
})();
const BRIDGE_COOKIE_SESSION = (() => {
  const meta = document.querySelector('meta[name="crawler-bridge-session"]');
  return !!meta && meta.getAttribute("content") === "session";
})();
let cookieSessionActive = BRIDGE_COOKIE_SESSION;
const PAGE_TITLES = {
  dashboard: "仪表盘", projects: "项目管理", runs: "任务运行", logs: "执行日志",
  schedules: "调度计划", environments: "环境管理", files: "文件管理",
  metrics: "监控指标", alerts: "告警管理", workers: "节点管理",
  templates: "任务模板", access: "权限管理",
  audit: "审计记录", settings: "系统设置", chat: "AI 助手", detail: "Run 详情",
};
const TP_REAL_PAGE_TITLES = {
  dashboard: "仪表盘", runs: "任务管理", schedules: "流程编排", projects: "项目管理",
  environments: "环境管理", templates: "Python版本", workers: "分布式节点", access: "用户管理",
  logs: "系统日志", chat: "AI 助手", settings: "系统设置",
  files: "持久化文件", metrics: "采集指标", alerts: "告警监控", audit: "审计记录", detail: "Run 详情",
};
const WRITE_PATHS = [
  /^\/api\/v1\/metrics\/deletions\/(?:preview|confirm)$/,
  /^\/api\/v1\/projects\/[^/]+\/versions$/,
  /^\/api\/v1\/projects\/[^/]+\/versions\/[a-f0-9]{64}\/deployments$/,
  /^\/api\/v1\/runs$/,
  /^\/api\/v1\/runs\/[^/]+\/cancel$/,
  /^\/api\/v1\/deployments\/[^/]+\/revoke$/,
  /^\/api\/v1\/schedules$/,
  /^\/api\/v1\/schedules\/[^/]+\/state$/,
  /^\/api\/v1\/schedules\/[^/]+\/trigger$/,
  /^\/api\/v1\/environments\/browsers$/,
  /^\/api\/v1\/environments\/runtimes$/,
  /^\/api\/v1\/environments\/runtimes\/[^/]+\/state$/,
  /^\/api\/v1\/environments\/runtimes\/[^/]+\/probe$/,
  /^\/api\/v1\/alerts\/rules$/,
  /^\/api\/v1\/alerts\/rules\/[^/]+\/state$/,
  /^\/api\/v1\/alerts\/rules\/[^/]+\/evaluate$/,
  /^\/api\/v1\/alerts\/events\/[^/]+\/ack$/,
  /^\/api\/v1\/access\/policies$/,
  /^\/api\/v1\/access\/policies\/[^/]+\/state$/,
  /^\/api\/v1\/access\/check$/,
  /^\/api\/v1\/files$/,
  /^\/api\/v1\/files\/runs\/[^/]+\/archive$/,
  /^\/api\/v1\/files\/[^/]+\/state$/,
  /^\/api\/v1\/settings\/checkpoints$/,
  /^\/api\/v1\/settings\/check-update$/,
  /^\/api\/v1\/settings\/releases$/,
  /^\/api\/v1\/settings\/releases\/[^/]+\/stage$/,
  /^\/api\/v1\/templates\/catalog$/,
  /^\/api\/v1\/templates\/catalog\/[^/]+\/state$/,
  /^\/api\/v1\/schedules\/due\/run$/,
  /^\/api\/v1\/runs\/reconcile-expired$/,
  /^\/api\/v1\/workers\/register$/,
  /^\/api\/v1\/workers\/probe-connectivity$/,
  /^\/api\/v1\/workers\/bootstrap-package$/,
  /^\/api\/v1\/workers\/[^/]+\/bootstrap-complete$/,
  /^\/api\/v1\/workers\/[^/]+\/state$/,
  /^\/api\/v1\/workers\/[^/]+\/delete$/,
  /^\/api\/v1\/workers\/[^/]+\/telemetry$/,
  /^\/api\/v1\/workers\/[^/]+\/telemetry\/collect$/,
  /^\/api\/v1\/projects\/[^/]+\/pointers$/,
  /^\/api\/v1\/projects\/[^/]+\/versions\/from-edits$/,
  /^\/api\/v1\/workflows$/,
  /^\/api\/v1\/workflows\/[^/]+\/trigger$/,
  /^\/api\/v1\/schedules\/automation\/tick$/,
  /^\/api\/v1\/schedules\/unattended\/config$/,
  /^\/api\/v1\/schedules\/unattended\/patrol$/,
  /^\/api\/v1\/files\/purge-expired$/,
  /^\/api\/v1\/audit\/export$/,
  /^\/api\/v1\/environments\/runtimes\/[^/]+\/provision$/,
  /^\/api\/v1\/environments\/workers\/[^/]+\/disks$/,
  /^\/api\/v1\/environments\/install-options$/,
  /^\/api\/v1\/environments\/install-options\/[^/]+\/lifecycle$/,
  /^\/api\/v1\/environments\/install-options\/[^/]+\/stage-cache$/,
  /^\/api\/v1\/deployments\/renew-active$/,
  /^\/api\/v1\/workers\/[^/]+\/journal-maintenance$/,
  /^\/api\/v1\/access\/credentials\/rotate$/,
  /^\/api\/v1\/users$/,
  /^\/api\/v1\/users\/login$/,
  /^\/api\/v1\/users\/logout$/,
  /^\/api\/v1\/users\/bridge-resume$/,
  /^\/api\/v1\/users\/me\/password$/,
  /^\/api\/v1\/users\/[^/]+\/update$/,
  /^\/api\/v1\/users\/[^/]+\/delete$/,
  /^\/api\/v1\/settings\/env-vars$/,
  /^\/api\/v1\/settings\/env-vars\/[A-Z][A-Z0-9_]{0,63}\/delete$/,
  /^\/api\/v1\/environments\/runtimes\/[^/]+\/packages$/,
  /^\/api\/v1\/environments\/runtimes\/[^/]+\/packages\/[^/]+\/delete$/,
  /^\/api\/v1\/environments\/runtimes\/[^/]+\/npm-packages$/,
  /^\/api\/v1\/environments\/runtimes\/[^/]+\/npm-packages\/delete$/,
  /^\/api\/v1\/environments\/runtimes\/[^/]+\/sync-nodes$/,
  /^\/api\/v1\/environments\/mirrors$/,
  /^\/api\/v1\/environments\/mirrors\/delete$/,
  /^\/api\/v1\/environments\/distributed$/,
  /^\/api\/v1\/environments\/discover$/,
  /^\/api\/v1\/workers\/schedule-check$/,
  /^\/api\/v1\/workers\/join-tokens$/,
  /^\/api\/v1\/environments\/runtimes\/[^/]+\/shell$/,
  /^\/api\/v1\/environments\/runtimes\/[^/]+\/admin$/,
  /^\/api\/v1\/environments\/mirrors\/speed-test$/,
  /^\/api\/v1\/projects\/git-sync$/,
  /^\/api\/v1\/projects\/[^/]+\/git-pull$/,
  /^\/api\/v1\/environments\/python-versions$/,
  /^\/api\/v1\/workflows\/[^/]+\/webhook$/,
  /^\/api\/v1\/workflows\/hooks\/[^/]+$/,
  /^\/api\/v1\/logs\/cleanup$/,
  /^\/api\/v1\/ai\/settings$/,
  /^\/api\/v1\/ai\/bots$/,
  /^\/api\/v1\/ai\/chat$/,
  /^\/api\/v1\/ai\/models$/,
  /^\/api\/v1\/ai\/messages\/clear$/,
  /^\/api\/v1\/settings\/email$/,
  /^\/api\/v1\/settings\/email\/test$/,
  /^\/api\/v1\/spiderpro\/entities$/,
  /^\/api\/v1\/spiderpro\/tasks$/,
  /^\/api\/v1\/spiderpro\/workflows\/save$/,
  /^\/api\/v1\/spiderpro\/workflows\/[^/]+\/run$/,
  /^\/api\/v1\/spiderpro\/alerts-action$/,
  /^\/api\/v1\/taskpyro\/entities$/,
  /^\/api\/v1\/taskpyro\/tasks$/,
  /^\/api\/v1\/taskpyro\/workflows\/save$/,
  /^\/api\/v1\/taskpyro\/workflows\/[^/]+\/run$/,
  /^\/api\/v1\/taskpyro\/alerts-action$/,
  /^\/api\/v1\/projects\/[^/]+\/debug-run$/,
  /^\/api\/v1\/environments\/runtimes\/[^/]+\/debug-code$/,
];
let bearer = "";
let role = "";
let tpRole = "";
let tpSessionToken = "";
let currentAllowedPaths = [];
let bridgeSession = BRIDGE_SESSION;
let authEpoch = 0;
let versionEpoch = 0;
let versionDetailEpoch = 0;
let versionFiles = null;
let sourcePreviewEpoch = 0;
let scheduleDetailEpoch = 0;
let runtimeDetailEpoch = 0;
let managedFilePreviewEpoch = 0;
let detailEpoch = 0;
let selectedRun = null;
let autoTimer = null;
let refreshBusy = false;
let cancelTimer = null;
let currentPage = "dashboard";
let serverOffsetSeconds = 28800;
let serverTimezoneLabel = "CST";
let latestServerDateStr = "";
let userEnabledAutoRefresh = false;
let currentActorId = "";
let toastTimer = null;
const IS_REAL_BROWSER = typeof window !== "undefined" && typeof window.scrollTo === "function";
const pendingKeys = new Map();
const inflightGetRequests = new Map();
const pageLoadedAt = new Map();
const pageLoadPromises = new Map();
const uiDebounceTimers = new Map();
let dashboardUpdateRaf = 0;
let deferredWarmupTimer = null;
const deploymentTimers = new Set();
const logState = {};
const tablePagination = new Map();
const DEFAULT_PAGE_SIZE = 10;
const cache = { workers: [], workersOverview: [], masterHostLive: null, templates: [], catalogCount: 0, staticCount: 0, workflows: [], unattended: null, runs: [], projects: [], schedules: [], runtimes: [], browsers: [], metrics: null, alertRules: [], alertEvents: [], accessPolicies: [], managedFiles: [], notifChannels: [], notifDeliveries: [], settings: null };
cache.tpUsers = [];
cache.tpEnvVars = [];
let tpManagedPyVersionsCache = null;
let tpDistEnvsCache = [];
let tpProjectCardsCache = [];
let tpTasksApiCache = null;

function makeUuidV4() {
  if (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function") {
    return crypto.randomUUID();
  }
  const bytes = new Uint8Array(16);
  if (typeof crypto !== "undefined" && typeof crypto.getRandomValues === "function") {
    crypto.getRandomValues(bytes);
  } else {
    for (let i = 0; i < 16; i += 1) bytes[i] = Math.floor(Math.random() * 256);
  }
  bytes[6] = (bytes[6] & 0x0f) | 0x40;
  bytes[8] = (bytes[8] & 0x3f) | 0x80;
  const hex = Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
  return hex.slice(0, 8) + "-" + hex.slice(8, 12) + "-" + hex.slice(12, 16) + "-" + hex.slice(16, 20) + "-" + hex.slice(20, 32);
}

function sha256PureJs(bytes) {
  const K = new Uint32Array([
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
  ]);
  const H = new Uint32Array([0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19]);
  const len = bytes.length;
  const bitHi = Math.floor((len * 8) / 0x100000000);
  const bitLo = (len * 8) >>> 0;
  const padLen = ((len + 9 + 63) & ~63);
  const buf = new Uint8Array(padLen);
  buf.set(bytes);
  buf[len] = 0x80;
  const dv = new DataView(buf.buffer);
  dv.setUint32(padLen - 8, bitHi, false);
  dv.setUint32(padLen - 4, bitLo, false);
  const W = new Uint32Array(64);
  const rotr = (x, n) => (x >>> n) | (x << (32 - n));
  for (let off = 0; off < padLen; off += 64) {
    for (let i = 0; i < 16; i += 1) W[i] = dv.getUint32(off + i * 4, false);
    for (let i = 16; i < 64; i += 1) {
      const s0 = rotr(W[i - 15], 7) ^ rotr(W[i - 15], 18) ^ (W[i - 15] >>> 3);
      const s1 = rotr(W[i - 2], 17) ^ rotr(W[i - 2], 19) ^ (W[i - 2] >>> 10);
      W[i] = (W[i - 16] + s0 + W[i - 7] + s1) >>> 0;
    }
    let [a, b, c, d, e, f, g, h] = H;
    for (let i = 0; i < 64; i += 1) {
      const S1 = rotr(e, 6) ^ rotr(e, 11) ^ rotr(e, 25);
      const ch = (e & f) ^ (~e & g);
      const t1 = (h + S1 + ch + K[i] + W[i]) >>> 0;
      const S0 = rotr(a, 2) ^ rotr(a, 13) ^ rotr(a, 22);
      const maj = (a & b) ^ (a & c) ^ (b & c);
      const t2 = (S0 + maj) >>> 0;
      h = g; g = f; f = e; e = (d + t1) >>> 0; d = c; c = b; b = a; a = (t1 + t2) >>> 0;
    }
    H[0] = (H[0] + a) >>> 0; H[1] = (H[1] + b) >>> 0; H[2] = (H[2] + c) >>> 0; H[3] = (H[3] + d) >>> 0;
    H[4] = (H[4] + e) >>> 0; H[5] = (H[5] + f) >>> 0; H[6] = (H[6] + g) >>> 0; H[7] = (H[7] + h) >>> 0;
  }
  return Array.from(H, (x) => x.toString(16).padStart(8, "0")).join("");
}

async function sha256Hex(input) {
  const bytes = input instanceof Uint8Array ? input : new Uint8Array(input);
  if (typeof crypto !== "undefined" && crypto.subtle && typeof crypto.subtle.digest === "function") {
    const raw = await crypto.subtle.digest("SHA-256", bytes);
    return Array.from(new Uint8Array(raw), (b) => b.toString(16).padStart(2, "0")).join("");
  }
  return sha256PureJs(bytes);
}

function fail(error, target) {
  const text = error.message || "操作失败";
  clearTimeout(toastTimer);
  const el = $("error");
  if (el && el.classList) el.classList.remove("toast-ok");
  if (el) el.textContent = text;
  if (target) target.textContent = text;
  if (IS_REAL_BROWSER && el && text) {
    toastTimer = setTimeout(() => {
      if (el.textContent === text && !String(el.className || "").includes("toast-ok")) {
        el.textContent = "";
      }
    }, 8000);
  }
}

function clearError() {
  clearTimeout(toastTimer);
  if ($("error") && $("error").classList) $("error").classList.remove("toast-ok");
  $("error").textContent = "";
}

if (IS_REAL_BROWSER && $("error")) {
  $("error").title = "点击关闭提示";
  $("error").addEventListener("click", clearError);
}

function showToast(message, kind = "ok") {
  if (!IS_REAL_BROWSER || !$("error")) return;
  clearTimeout(toastTimer);
  const el = $("error");
  el.classList.remove("toast-ok", "toast-warn");
  if (kind === "ok") {
    el.classList.add("toast-ok");
    el.textContent = "✅ " + message;
    toastTimer = setTimeout(() => {
      if (String(el.className || "").includes("toast-ok")) {
        el.classList.remove("toast-ok");
        el.textContent = "";
      }
    }, 2800);
  } else if (kind === "warn") {
    el.classList.add("toast-warn");
    const txt = String(message || "");
    el.textContent = /^(⚠️|🛡|❌|✓|✅)/.test(txt) ? txt : ("⚠️ " + txt);
    toastTimer = setTimeout(() => {
      if (String(el.className || "").includes("toast-warn")) {
        el.classList.remove("toast-warn");
        el.textContent = "";
      }
    }, 4800);
  } else {
    el.textContent = message;
    toastTimer = setTimeout(() => {
      if (el.textContent === message) el.textContent = "";
    }, 6000);
  }
}
function operator() { return role === "operator"; }
function isAdminOperator() { return role === "admin" || (operator() && (tpRole === "admin" || !tpRole)); }
function segment(value) { return encodeURIComponent(value); }
function short(value, length = 14) {
  const text = String(value || "");
  return text.length > length ? text.slice(0, length) + "…" : text;
}
const ISO_TIMESTAMP_RE = /^(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2}):(\d{2})(?:\.\d+)?(Z|([+-])(\d{2}):?(\d{2}))?$/;
function pad2(n) { return String(n).padStart(2, "0"); }
function formatMasterTime(value) {
  if (value === null || value === undefined || value === "" || value === "-") return "-";
  const text = String(value).trim();
  const m = ISO_TIMESTAMP_RE.exec(text);
  if (!m) return text;
  const [, yr, mo, dy, hr, mi, sc, tzRaw, sign, tzH, tzM] = m;
  let srcOffsetSec = 0;
  if (tzRaw && tzRaw !== "Z") {
    srcOffsetSec = (sign === "-" ? -1 : 1) * (Number(tzH) * 3600 + Number(tzM) * 60);
  }
  let ms = ((((Number(yr) * 12 + (Number(mo) - 1)) * 31)) * 0);
  const daysInMonths = [31, (Number(yr) % 4 === 0 && (Number(yr) % 100 !== 0 || Number(yr) % 400 === 0)) ? 29 : 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
  let y = Number(yr), mIdx = Number(mo) - 1, dNum = Number(dy);
  let totalSec = Number(hr) * 3600 + Number(mi) * 60 + Number(sc) - srcOffsetSec + serverOffsetSeconds;
  while (totalSec >= 86400) {
    totalSec -= 86400;
    dNum += 1;
    if (dNum > daysInMonths[mIdx]) {
      dNum = 1; mIdx += 1;
      if (mIdx >= 12) { mIdx = 0; y += 1; }
    }
  }
  while (totalSec < 0) {
    totalSec += 86400;
    dNum -= 1;
    if (dNum < 1) {
      mIdx -= 1;
      if (mIdx < 0) { mIdx = 11; y -= 1; }
      dNum = daysInMonths[mIdx];
    }
  }
  const outH = Math.floor(totalSec / 3600);
  const outM = Math.floor((totalSec % 3600) / 60);
  const outS = totalSec % 60;
  return y + "-" + pad2(mIdx + 1) + "-" + pad2(dNum) +
    " " + pad2(outH) + ":" + pad2(outM) + ":" + pad2(outS);
}
function syncServerClock(payload) {
  if (!payload || typeof payload !== "object") return;
  if (Number.isInteger(payload.server_utc_offset_seconds)) {
    serverOffsetSeconds = payload.server_utc_offset_seconds;
  }
  if (typeof payload.server_timezone === "string" && payload.server_timezone.trim()) {
    serverTimezoneLabel = payload.server_timezone.trim();
  }
  if (typeof payload.server_time === "string" && payload.server_time.trim() && $("server-clock")) {
    const trimmed = payload.server_time.trim();
    if (/^\d{4}-\d{2}-\d{2}/.test(trimmed)) latestServerDateStr = trimmed.slice(0, 10);
    $("server-clock").textContent = "Master " + trimmed + " (" + serverTimezoneLabel + ")";
  }
}
function statusKind(state) {
  if (state === "SUCCEEDED" || state === "ACTIVE" || state === "TRIGGERED" || state === "COMPLETED" || state === "OK" || state === "ALLOW" || state === "DELIVERED_LOCAL_SINK" || state === "DELIVERED_EXTERNAL_GATEWAY" || state === "VALID" || state === "PRODUCTION" || state === "CREATE_VERIFY" || state === "DAEMON_AUTO" || state === "就绪") return "success";
  if (state === "FAILED" || state === "CANCELLED" || state === "TIMED_OUT" || state === "LOST" || state === "DISABLED" || state === "FIRING" || state === "CRITICAL" || state === "DENY" || state === "ARCHIVED" || state === "REVOKED" || state === "EXPIRED" || state === "ROLLED_BACK" || state === "EXHAUSTED") return "failed";
  if (ACTIVE_STATES.has(state) || state === "QUEUED" || state === "PENDING" || state === "SKIPPED_OVERLAP" || state === "WARNING" || state === "STAGED" || state === "STAGING" || state === "CANARY" || state === "CLEANUP_REMOVE" || state === "STAGED_PLAN_ONLY") return "active";
  if (state === "MASTER_STAGE" || state === "MANUAL_SOURCE" || state === "DEFAULT" || state === "OPERATOR" || state === "SKIPPED_MANUAL" || state === "MANUAL_PATROL" || state === "TRUSTED_CATALOG" || state === "默认") return "info";
  return "neutral";
}
function stateNode(state) {
  const span = document.createElement("span");
  span.className = "state-" + state;
  span.textContent = state || "-";
  return span;
}
function pill(state) {
  const span = document.createElement("span");
  span.className = "state-pill " + statusKind(state);
  span.textContent = state || "-";
  return span;
}
function emptyText(target, text) {
  target.textContent = "";
  const p = document.createElement("p");
  p.className = "empty-state";
  p.textContent = text;
  target.appendChild(p);
}

async function request(url, options = {}) {
  const method = options.method || "GET";
  const publicEndpoint = (url === "/healthz" && method === "GET")
    || (url === "/api/v1/users/login" && method === "POST")
    || (url === "/api/v1/users/bridge-resume" && method === "POST");
  const selfServiceEndpoint = url === "/api/v1/users/logout" || url === "/api/v1/users/me/password";
  if ((!publicEndpoint && !url.startsWith("/api/v1/")) || url.includes("#") ||
      (method !== "GET" && (method !== "POST" || !WRITE_PATHS.some((p) => p.test(url))))) {
    throw new Error("请求不在操作台白名单内");
  }
  if (!publicEndpoint && !bearer && !bridgeSession && !cookieSessionActive) throw new Error("请先鉴权");
  if (method !== "GET" && !publicEndpoint && !selfServiceEndpoint && !operator()) throw new Error("当前身份没有操作权限");
  const epoch = authEpoch;
  const canDedupeGet = method === "GET"
    && !(options && options.signal)
    && !(options && options.noDedupe);
  const authTag = bearer ? "b" : (tpSessionToken ? "t" : (bridgeSession ? "br" : (cookieSessionActive ? "c" : "p")));
  const dedupeKey = canDedupeGet ? (epoch + "|" + authTag + "|" + url) : "";
  if (dedupeKey && inflightGetRequests.has(dedupeKey)) {
    return inflightGetRequests.get(dedupeKey);
  }
  const execRequest = async () => {
    const abort = new AbortController();
    let userAborted = false;
    const onExternalAbort = () => {
      userAborted = true;
      abort.abort();
    };
    if (options && options.signal && typeof options.signal.addEventListener === "function") {
      if (options.signal.aborted) {
        userAborted = true;
        abort.abort();
      } else {
        options.signal.addEventListener("abort", onExternalAbort, { once: true });
      }
    }
    const timeoutMs = Number(options && options.timeoutMs) > 0 ? Number(options.timeoutMs) : 75000;
    const timeout = setTimeout(() => abort.abort(), timeoutMs);
    try {
      const reqHeaders = publicEndpoint
        ? { ...options.headers }
        : (bearer
          ? { ...options.headers, Authorization: "Bearer " + bearer }
          : (tpSessionToken ? { ...options.headers, "X-SpiderPro-Session": tpSessionToken } : { ...options.headers }));
      const response = await fetch(url, { ...options, cache: "no-store", redirect: "error",
        credentials: "same-origin", signal: abort.signal,
        headers: reqHeaders });
      const body = await response.json().catch(() => ({}));
      if (epoch !== authEpoch) throw new Error("鉴权已变更，请刷新后重试");
      if (!response.ok) {
        const code = /^[A-Z0-9_]+$/.test(body.code || "") ? body.code : "请求失败";
        if (response.status === 401 && !publicEndpoint) {
          role = ""; tpRole = "";
          bearer = ""; tpSessionToken = ""; bridgeSession = false;
          const hadCookieSession = cookieSessionActive;
          cookieSessionActive = false;
          if (typeof stopMetricsLivePoll === "function") stopMetricsLivePoll();
          if (typeof stopTpTasksPoll === "function") stopTpTasksPoll();
          if (typeof stopTpLogDrawerPoll === "function") stopTpLogDrawerPoll();
          if (typeof dashOps === "object" && dashOps && dashOps.timer !== null) {
            clearTimeout(dashOps.timer);
            dashOps.timer = null;
          }
          updatePermissions();
          if ((hadCookieSession || IS_REAL_BROWSER) && $("tp-fullscreen-login")) {
            $("tp-fullscreen-login").hidden = false;
          }
        }
        const detail = typeof body.detail === "string" && body.detail.trim() ? (" · " + body.detail.trim().slice(0, 240)) : "";
        const error = new Error("HTTP " + response.status + " · " + code + detail);
        error.status = response.status;
        error.code = code;
        throw error;
      }
      return body;
    } catch (error) {
      if (error.name === "AbortError") {
        if (userAborted) throw new Error("请求已手动停止");
        throw new Error("请求超时；写操作结果可能已提交，请重试同一操作核实");
      }
      if (error instanceof TypeError) throw new Error("网络请求失败；请检查连接后重试");
      throw error;
    } finally {
      clearTimeout(timeout);
      if (options && options.signal && typeof options.signal.removeEventListener === "function") {
        options.signal.removeEventListener("abort", onExternalAbort);
      }
    }
  };
  if (!dedupeKey) return execRequest();
  let tracked;
  const clearInflight = () => {
    if (inflightGetRequests.get(dedupeKey) === tracked) inflightGetRequests.delete(dedupeKey);
  };
  tracked = execRequest().then(
    (result) => { clearInflight(); return result; },
    (error) => { clearInflight(); throw error; },
  );
  inflightGetRequests.set(dedupeKey, tracked);
  return tracked;
}

async function post(url, payload, options = {}) {
  if (!operator()) throw new Error("当前身份没有操作权限");
  const body = JSON.stringify(payload || {});
  const signature = url + "\n" + body;
  if (!pendingKeys.has(signature)) pendingKeys.set(signature, makeUuidV4());
  try {
    const reqOpts = { method: "POST", body,
      headers: { "Content-Type": "application/json", "Idempotency-Key": pendingKeys.get(signature) } };
    if (options && options.signal) reqOpts.signal = options.signal;
    if (options && options.timeoutMs) reqOpts.timeoutMs = options.timeoutMs;
    const result = await request(url, reqOpts);
    pendingKeys.delete(signature);
    return result;
  } catch (error) {
    if (error.status >= 400 && error.status < 500 && error.status !== 408 && error.status !== 429) pendingKeys.delete(signature);
    throw error;
  }
}

function button(label, action, write = false, className = "") {
  const node = document.createElement("button");
  node.type = "button";
  node.textContent = label;
  if (className) node.className = className;
  if (write) node.dataset.write = "true";
  node.disabled = write && !operator();
  node.addEventListener("click", async () => {
    if (node.dataset.busy) return;
    node.dataset.busy = "true";
    node.disabled = true;
    clearError();
    try { await action(); } catch (error) { fail(error); }
    finally {
      delete node.dataset.busy;
      const isAdminOnly = Boolean(node.dataset && node.dataset.admin === "true");
      node.disabled = write && (isAdminOnly ? !isAdminOperator() : !operator());
    }
  });
  return node;
}

function cellRow(tbody, values) {
  const tr = document.createElement("tr");
  for (const value of values) {
    const td = document.createElement("td");
    if (value instanceof Node) td.appendChild(value);
    else td.textContent = value === null || value === undefined ? "-" : formatMasterTime(value);
    tr.appendChild(td);
  }
  tbody.appendChild(tr);
  return tr;
}

function table(id, rows, render) {
  const tbody = $(id).tBodies[0];
  tbody.textContent = "";
  const list = Array.isArray(rows) ? rows : [];
  const pagerEl = $(id + "-pager");
  if (!pagerEl) {
    for (const row of list) cellRow(tbody, render(row));
    if (!list.length) {
      const tr = document.createElement("tr");
      const td = document.createElement("td");
      td.colSpan = 8;
      td.className = "empty-state";
      td.textContent = "暂无可显示数据";
      tr.appendChild(td); tbody.appendChild(tr);
    }
    return;
  }
  let st = tablePagination.get(id);
  if (!st) {
    st = { page: 1, pageSize: DEFAULT_PAGE_SIZE, rows: list, render };
    tablePagination.set(id, st);
  } else {
    st.rows = list;
    st.render = render;
  }
  const total = list.length;
  const pageSize = st.pageSize || DEFAULT_PAGE_SIZE;
  const totalPages = Math.max(1, Math.ceil(total / pageSize));
  if (st.page > totalPages) st.page = totalPages;
  if (st.page < 1) st.page = 1;
  const startIdx = (st.page - 1) * pageSize;
  const pageRows = list.slice(startIdx, startIdx + pageSize);
  for (const row of pageRows) cellRow(tbody, render(row));
  if (!total) {
    const tr = document.createElement("tr");
    const td = document.createElement("td");
    td.colSpan = 8;
    td.className = "empty-state";
    td.textContent = "暂无可显示数据";
    tr.appendChild(td); tbody.appendChild(tr);
    pagerEl.hidden = true;
    pagerEl.textContent = "";
    return;
  }
  pagerEl.hidden = false;
  pagerEl.textContent = "";
  const meta = document.createElement("span");
  meta.className = "pager-meta";
  const endIdx = Math.min(total, startIdx + pageRows.length);
  if (IS_REAL_BROWSER && totalPages <= 1 && pageSize === DEFAULT_PAGE_SIZE) {
    meta.textContent = "共 " + total + " 条记录";
    pagerEl.appendChild(meta);
    return;
  }
  meta.textContent = "显示第 " + (startIdx + 1) + "–" + endIdx + " 条 / 共 " + total + " 条 · 第 " + st.page + "/" + totalPages + " 页";
  const controls = document.createElement("div");
  controls.className = "pager-controls";
  const sizeSelect = document.createElement("select");
  sizeSelect.className = "pager-size";
  sizeSelect.setAttribute("aria-label", id + " 每页条数");
  for (const sz of [10, 20, 50]) {
    const opt = document.createElement("option");
    opt.value = String(sz);
    opt.textContent = "每页 " + sz + " 条";
    sizeSelect.appendChild(opt);
  }
  sizeSelect.value = String(pageSize);
  sizeSelect.addEventListener("change", () => {
    const nextSize = Number(sizeSelect.value);
    if ([10, 20, 50].includes(nextSize)) {
      st.pageSize = nextSize;
      st.page = 1;
      table(id, st.rows, st.render);
    }
  });
  const firstBtn = button("首页", async () => { st.page = 1; table(id, st.rows, st.render); }, false, "secondary-button");
  const prevBtn = button("上一页", async () => { if (st.page > 1) { st.page -= 1; table(id, st.rows, st.render); } }, false, "secondary-button");
  const nextBtn = button("下一页", async () => { if (st.page < totalPages) { st.page += 1; table(id, st.rows, st.render); } }, false, "secondary-button");
  const lastBtn = button("尾页", async () => { st.page = totalPages; table(id, st.rows, st.render); }, false, "secondary-button");
  firstBtn.disabled = st.page <= 1;
  prevBtn.disabled = st.page <= 1;
  nextBtn.disabled = st.page >= totalPages;
  lastBtn.disabled = st.page >= totalPages;
  controls.appendChild(sizeSelect);
  controls.appendChild(firstBtn);
  controls.appendChild(prevBtn);
  const windowStart = Math.max(1, Math.min(st.page - 2, totalPages - 4));
  const windowEnd = Math.min(totalPages, windowStart + 4);
  for (let pNum = windowStart; pNum <= windowEnd; pNum += 1) {
    const pageBtn = button(
      String(pNum),
      async () => { st.page = pNum; table(id, st.rows, st.render); },
      false,
      pNum === st.page ? "primary-button" : "secondary-button",
    );
    if (pNum === st.page) pageBtn.disabled = true;
    controls.appendChild(pageBtn);
  }
  controls.appendChild(nextBtn);
  controls.appendChild(lastBtn);
  pagerEl.appendChild(meta);
  pagerEl.appendChild(controls);
}

function updatePermissions() {
  document.querySelectorAll("[data-write]").forEach((node) => {
    const adminOnly = Boolean(node.dataset && node.dataset.admin === "true");
    const allowed = adminOnly ? isAdminOperator() : operator();
    const condDisabled = Boolean(node.dataset && node.dataset.condDisabled === "true");
    node.disabled = !allowed || !!node.dataset.busy || condDisabled;
  });
  $("cancel-run").hidden = !operator() || !selectedRun || !ACTIVE_STATES.has(selectedRun.state);
  $("cancel-run").disabled = !operator() || !!(selectedRun && selectedRun.cancel_requested_at) || !!$("cancel-run").dataset.busy;
  $("sidebar-status").textContent = role ? (operator() ? "已连接 · 操作员" : "已连接 · 只读") : "等待鉴权";
  $("sidebar-status").previousElementSibling.classList.toggle("online", !!role);
  if (typeof syncUserMenuIdentityHeader === "function") syncUserMenuIdentityHeader();
}

function showPage(name, opts = {}) {
  if (IS_REAL_BROWSER && role && typeof isPageAllowed === "function" && !isPageAllowed(name)) {
    const fallbackPage = typeof getFirstAllowedPage === "function" ? getFirstAllowedPage() : "dashboard";
    if (fallbackPage && fallbackPage !== name && isPageAllowed(fallbackPage)) {
      showPage(fallbackPage, opts);
    }
    return;
  }
  if (IS_REAL_BROWSER && name !== "projects" && !(opts && opts.forceLeaveIde)) {
    const ideWs = $("tp-pro-ide-workspace");
    if (ideWs && !ideWs.hidden && typeof tpProIdeState === "object" && tpProIdeState) {
      const dirtyCount = tpProIdeState.dirtyPaths instanceof Set ? tpProIdeState.dirtyPaths.size : 0;
      const deletedCount = tpProIdeState.deletedPaths instanceof Set ? tpProIdeState.deletedPaths.size : 0;
      const pendingChanges = dirtyCount + deletedCount;
      if (pendingChanges > 0) {
        spConfirm("在线 IDE 尚有 " + pendingChanges + " 个未保存文件的修改，确定离开并丢弃未保存内容吗？", {
          title: "离开在线 IDE？",
          confirmText: "放弃修改并离开",
        }).then((ok) => {
          if (ok) {
            if (tpProIdeState.dirtyPaths instanceof Set) tpProIdeState.dirtyPaths.clear();
            if (tpProIdeState.deletedPaths instanceof Set) tpProIdeState.deletedPaths.clear();
            tpProIdeState.dirty = false;
            if ($("tp-pide-dirty-pill")) $("tp-pide-dirty-pill").hidden = true;
            showPage(name, { ...opts, forceLeaveIde: true });
          }
        });
        return;
      }
    }
  }
  if (IS_REAL_BROWSER) {
    if (name === "metrics") {
      tpActiveDashTab = "perf";
      showPage("dashboard", opts);
      if (typeof switchTpDashTab === "function") switchTpDashTab("perf");
      return;
    }
    if (name === "chat") {
      if (typeof openSpAiDrawer === "function") openSpAiDrawer("chat");
      return;
    }
    if (name === "templates") {
      showPage("environments", opts);
      if (typeof openSpPyverDrawer === "function") openSpPyverDrawer();
      return;
    }
    if (name === "audit") {
      showPage("access", opts);
      if (typeof switchSpSecuritySubTab === "function") switchSpSecuritySubTab("audit");
      return;
    }
    if (name === "logs" || name === "files") {
      showPage("settings", opts);
      if (typeof showTpSettingsSubPane === "function") showTpSettingsSubPane("maintenance");
      return;
    }
  }
  const page = name === "detail" ? "detail-section" : null;
  document.querySelectorAll(".nav-item").forEach((node) => {
    const tabs = (node.dataset.tabs || "").split(",");
    const active = node.dataset.page === name || tabs.includes(name);
    node.classList.toggle("active", active);
    if (active) node.setAttribute("aria-current", "page"); else node.removeAttribute("aria-current");
  });
  document.querySelectorAll("main > .page").forEach((node) => {
    node.classList.toggle("active", page ? node.id === page : node.dataset.view === name);
  });
  currentPage = name;
  if (IS_REAL_BROWSER) scheduleDashOpsPoll(true);
  const pageTitleZh = IS_REAL_BROWSER
    ? (TP_REAL_PAGE_TITLES[name] || PAGE_TITLES[name] || "爬虫任务管理系统")
    : (PAGE_TITLES[name] || "爬虫任务管理系统");
  $("page-title").textContent = pageTitleZh;
  if ($("page-title").dataset) $("page-title").dataset.spZh = pageTitleZh;
  if (IS_REAL_BROWSER && typeof syncUrlHashForPage === "function") syncUrlHashForPage(name);
  if (IS_REAL_BROWSER && typeof applyTpLanguageLabels === "function" && tpUiLang === "en") applyTpLanguageLabels();
  if (name !== "detail") $("detail-section").hidden = true;
  if (name === "metrics" || (name === "dashboard" && (!IS_REAL_BROWSER || tpActiveDashTab === "perf"))) {
    if (IS_REAL_BROWSER && role && typeof loadMetrics === "function") loadMetrics({ respectTtl: true, swallowError: true }).catch(() => null);
  } else if (typeof stopMetricsLivePoll === "function") {
    stopMetricsLivePoll();
  }
  const hadRecentRunsLoad = pageLoadedAt.has("runs") && (Date.now() - (pageLoadedAt.get("runs") || 0)) < 12000;
  if (IS_REAL_BROWSER && role && typeof ensurePageLoaded === "function") {
    ensurePageLoaded(name).catch(() => null);
  }
  if (name === "runs") {
    renderRunsTenWindowsAndSpiderDrilldown();
    if (IS_REAL_BROWSER && role && typeof loadTpTasksList === "function" && hadRecentRunsLoad && !tpTasksLivePollTimer) {
      loadTpTasksList().catch(() => null);
    }
  } else if (typeof stopTpTasksPoll === "function") {
    stopTpTasksPoll();
  }
  if (name === "schedules" && IS_REAL_BROWSER) {
    if ($("tp-pro-wf-canvas-workspace")) $("tp-pro-wf-canvas-workspace").hidden = true;
    if ($("tp-wf-run-topo-panel")) $("tp-wf-run-topo-panel").hidden = true;
    if ($("tp-workflows-clean-list")) $("tp-workflows-clean-list").hidden = false;
  }
  if (IS_REAL_BROWSER) {
    const appShellWfc = $("app-shell");
    if (appShellWfc && appShellWfc.classList) appShellWfc.classList.remove("sp-wfc-focus-mode");
    if (name !== "projects") {
      const ideWasOpen = Boolean(
        ($("tp-pro-ide-workspace") && !$("tp-pro-ide-workspace").hidden)
        || (appShellWfc && String(appShellWfc.className || "").split(/\s+/).includes("sp-ide-focus-mode"))
      );
      if (typeof setTpProIdeOpen === "function") {
        setTpProIdeOpen(false);
      } else {
        if ($("tp-pro-ide-workspace")) $("tp-pro-ide-workspace").hidden = true;
        if ($("tp-projects-cards-panel")) $("tp-projects-cards-panel").hidden = false;
        const projPage = document.querySelector && document.querySelector('.page[data-view="projects"]');
        if (projPage && projPage.classList) projPage.classList.remove("sp-projects-ide-active");
        if (appShellWfc && appShellWfc.classList) appShellWfc.classList.remove("sp-ide-focus-mode");
      }
      if (ideWasOpen && typeof tpProIdeOpenEpoch === "number") tpProIdeOpenEpoch += 1;
    }
  }
  if (name === "logs") {
    syncInlineLogsView();
    if (IS_REAL_BROWSER && typeof loadTpTaskLogFiles === "function") loadTpTaskLogFiles().catch(() => null);
  }
  if (name === "chat" && IS_REAL_BROWSER && typeof loadTpAiCenter === "function") {
    loadTpAiCenter().catch(() => null);
    if (typeof showTpAiSubPane === "function") showTpAiSubPane("chat");
  }
  if (name === "settings" && IS_REAL_BROWSER && typeof showTpSettingsSubPane === "function") {
    showTpSettingsSubPane(spActiveSettingsSub === "maintenance" ? "maintenance" : "envvar", { skipLoad: true });
  }
  if (IS_REAL_BROWSER) {
    if (typeof closeAllFloatingPopovers === "function") closeAllFloatingPopovers();
    else {
      if ($("tp-settings-subnav")) $("tp-settings-subnav").hidden = true;
      if ($("global-command-results")) $("global-command-results").hidden = true;
    }
    if (typeof hideSvgTooltip === "function") hideSvgTooltip();
    if ($("tp-nav-settings-caret")) $("tp-nav-settings-caret").textContent = "▾";
    if ($("tp-pro-ide-workspace") && !$("tp-pro-ide-workspace").hidden) {
      if (typeof setTpProIdeOpen === "function") {
        setTpProIdeOpen(false);
      } else {
        $("tp-pro-ide-workspace").hidden = true;
        if ($("tp-projects-cards-panel")) $("tp-projects-cards-panel").hidden = false;
        const projPage = document.querySelector && document.querySelector('.page[data-view="projects"]');
        if (projPage && projPage.classList) projPage.classList.remove("sp-projects-ide-active");
        const appShellEl = $("app-shell");
        if (appShellEl && appShellEl.classList) appShellEl.classList.remove("sp-ide-focus-mode");
      }
      if (typeof tpProIdeOpenEpoch === "number") tpProIdeOpenEpoch += 1;
    }
    if ($("tp-log-drawer-backdrop") && !$("tp-log-drawer-backdrop").hidden && typeof closeTpLogDrawer === "function") {
      closeTpLogDrawer();
    }
    if (typeof document !== "undefined" && typeof document.querySelectorAll === "function") {
      document.querySelectorAll(".tp-modal-backdrop").forEach((m) => {
        if (m && !m.hidden && m.id !== "tp-confirm-modal") {
          if (m.id === "tp-env-shell-modal" && typeof closeTpEnvShellModal === "function") {
            closeTpEnvShellModal();
          } else if (m.id === "tp-wf-webhook-modal" && typeof closeTpWfWebhookModal === "function") {
            closeTpWfWebhookModal();
          } else {
            m.hidden = true;
          }
        }
      });
    }
    if (typeof syncSpatialSubnavs === "function") syncSpatialSubnavs(name);
  }
  if (name === "projects" && bridgeSession && (cache.projects || []).length) {
    if (!$("project-id").value.trim() || !$("versions").tBodies[0].children.length) {
      $("project-id").value = cache.projects[0].project_id;
      loadVersions().catch(() => null);
    }
  }
  if (name === "files" && bridgeSession && (cache.managedFiles || []).length) {
    if ($("managed-file-preview") && $("managed-file-preview").hidden) {
      showManagedFilePreview(cache.managedFiles[0]).catch(() => null);
    }
  }
  if (typeof window !== "undefined" && typeof window.scrollTo === "function") {
    try { window.scrollTo({ top: 0, behavior: "smooth" }); } catch (_) {}
  }
  renderContextTabs(name);
}

const CONTEXT_TABS = {
  dashboard: [["dashboard", "总览"], ["alerts", "告警"], ["metrics", "指标"]],
  projects: [["projects", "项目"], ["templates", "模板"]],
  workers: [["workers", "节点"], ["environments", "环境"]],
  settings: [["settings", "系统"], ["access", "权限"], ["audit", "审计"]],
};

function renderContextTabs(name) {
  const bar = $("context-tabs");
  if (!bar) return;
  if (IS_REAL_BROWSER) { bar.hidden = true; return; }
  const group = Object.entries(CONTEXT_TABS).find(([, items]) => items.some(([id]) => id === name));
  while (bar.firstChild) bar.removeChild(bar.firstChild);
  if (!group) { bar.hidden = true; return; }
  for (const [id, label] of group[1]) {
    const button = document.createElement("button");
    button.type = "button";
    button.className = "context-tab" + (id === name ? " active" : "");
    button.textContent = label;
    button.addEventListener("click", () => showPage(id));
    bar.appendChild(button);
  }
  bar.hidden = false;
}

function calcRunDurationSec(run) {
  if (!run) return null;
  const mr = (cache.metrics && Array.isArray(cache.metrics.recent_runs))
    ? cache.metrics.recent_runs.find((x) => x && x.run_id === run.run_id)
    : null;
  if (mr && typeof mr.duration_ms === "number" && mr.duration_ms >= 0) {
    return (mr.duration_ms / 1000).toFixed(3);
  }
  if (mr && mr.duration_seconds !== null && mr.duration_seconds !== undefined) {
    return Number(mr.duration_seconds).toFixed(3);
  }
  const startRaw = run.started_at || run.created_at;
  const endRaw = run.finished_at;
  if (startRaw && endRaw) {
    const t0 = Date.parse(startRaw);
    const t1 = Date.parse(endRaw);
    if (!Number.isNaN(t0) && !Number.isNaN(t1) && t1 >= t0) {
      return ((t1 - t0) / 1000).toFixed(3);
    }
  }
  return null;
}

function formatUptimeSeconds(sec) {
  if (typeof sec !== "number" || sec < 0 || Number.isNaN(sec)) return null;
  const d = Math.floor(sec / 86400);
  const h = Math.floor((sec % 86400) / 3600);
  const m = Math.floor((sec % 3600) / 60);
  if (d > 0) return d + "天 " + h + "小时";
  if (h > 0) return h + "小时 " + m + "分";
  return Math.max(1, m) + "分钟";
}

function renderDashboardRuns(runs) {
  const target = $("dashboard-runs");
  target.textContent = "";
  if (!runs.length) return emptyText(target, "还没有运行记录。");
  for (const run of runs.slice(0, 5)) {
    const row = document.createElement("button");
    row.type = "button";
    row.className = "tp-dist-item compact-run run-state-" + (run.state || "UNKNOWN");
    const left = document.createElement("div");
    left.className = "tp-dist-left";
    const icon = document.createElement("span");
    icon.className = "tp-dist-dot-gray";
    icon.textContent = "🕒";
    const copy = document.createElement("div");
    copy.className = "tp-dist-copy";
    const projName = String(run.project_version_id || "").split("@")[0] || short(run.run_id, 16);
    const strong = document.createElement("strong");
    strong.textContent = projName + " (" + short(run.run_id, 8) + ")";
    const small = document.createElement("small");
    small.textContent = formatMasterTime(run.created_at || "") + " · " + (run.worker_id || "-");
    copy.appendChild(strong);
    copy.appendChild(small);
    left.appendChild(icon);
    left.appendChild(copy);

    const right = document.createElement("div");
    right.className = "tp-dist-right";
    const stPill = document.createElement("span");
    const isOk = run.state === "SUCCEEDED";
    const isErr = ["FAILED", "TIMED_OUT", "LOST"].includes(run.state);
    stPill.className = "tp-pill " + (isOk ? "tp-pill-gray" : isErr ? "tp-pill-red" : "tp-pill-green");
    stPill.textContent = isOk ? "success" : isErr ? "error" : (run.state || "running").toLowerCase();
    const durSmall = document.createElement("small");
    const durVal = calcRunDurationSec(run);
    durSmall.textContent = durVal !== null ? (durVal + "s") : "—";
    right.appendChild(stPill);
    right.appendChild(durSmall);

    row.appendChild(left);
    row.appendChild(right);
    row.addEventListener("click", () => loadRun(run.run_id).catch(fail));
    target.appendChild(row);
  }
}

function pctBucketClass(pct) {
  const n = Math.max(0, Math.min(100, Math.round((Number(pct) || 0) / 5) * 5));
  return "tp-pct-" + n;
}

function isLocalMasterWorker(workerOrId) {
  if (!workerOrId) return false;
  if (typeof workerOrId === "object" && workerOrId.is_local_master !== undefined) {
    return Boolean(workerOrId.is_local_master);
  }
  const wid = typeof workerOrId === "string" ? workerOrId : String(workerOrId.worker_id || "");
  const ov = (cache.workersOverview || []).find((w) => w.worker_id === wid);
  if (ov && ov.is_local_master !== undefined) return Boolean(ov.is_local_master);
  const hostLbl = String((ov && ov.host_label) || (typeof workerOrId === "object" && workerOrId.host_label) || "").toLowerCase();
  if (hostLbl.includes("master")) return true;
  if (typeof window !== "undefined" && window.location && window.location.hostname && hostLbl.includes(window.location.hostname)) {
    return true;
  }
  return false;
}

function getDefaultWorkerId() {
  const ovLocal = (cache.workersOverview || []).find((w) => w.is_local_master);
  if (ovLocal) return ovLocal.worker_id;
  const onlineW = (cache.workers || []).find((w) => w.online);
  if (onlineW) return onlineW.worker_id;
  if (cache.workers && cache.workers.length) return cache.workers[0].worker_id;
  return "";
}

function formatWorkerDisplayLabel(wid) {
  if (!wid) return "-";
  return isLocalMasterWorker(wid) ? ("本地 (" + wid + ")") : wid;
}

function renderDashboardWorkers(workers) {
  const target = $("dashboard-workers");
  target.textContent = "";
  if (!workers.length) return emptyText(target, "还没有注册节点。");
  const ovById = new Map((cache.workersOverview || []).map((w) => [w.worker_id, w]));
  const hostLive = cache.masterHostLive;
  for (const worker of workers) {
    const ov = ovById.get(worker.worker_id) || worker;
    const tel = ov.telemetry || {};
    const isMasterHost = isLocalMasterWorker(ov) && Boolean(hostLive);
    const hasTel = isMasterHost || tel.cpu_percent !== undefined;
    const cpuPct = isMasterHost ? Number(hostLive.cpu_percent || 0) : (hasTel ? Number(tel.cpu_percent) : 0);
    const memUsedGb = isMasterHost ? (Number(hostLive.mem_used_mb || 0) / 1024) : (tel.mem_used_mb ? Number(tel.mem_used_mb) / 1024 : 0);
    const memTotalGb = isMasterHost ? (Number(hostLive.mem_total_mb || 0) / 1024) : (tel.mem_total_mb ? Number(tel.mem_total_mb) / 1024 : 0);
    const memPct = isMasterHost ? Number(hostLive.mem_percent || 0) : (tel.mem_percent !== undefined ? Number(tel.mem_percent) : (memTotalGb > 0 ? Number(((memUsedGb / memTotalGb) * 100).toFixed(1)) : 0));
    const diskUsedGb = isMasterHost ? Number(hostLive.disk_used_gb || 0) : (tel.disk_used_gb !== undefined ? Number(tel.disk_used_gb) : 0);
    const diskTotalGb = isMasterHost ? Number(hostLive.disk_total_gb || 0) : (tel.disk_total_gb !== undefined ? Number(tel.disk_total_gb) : 0);
    const diskPct = isMasterHost ? Number(hostLive.disk_percent || 0) : (tel.disk_percent !== undefined ? Number(tel.disk_percent) : (diskTotalGb > 0 ? Number(((diskUsedGb / diskTotalGb) * 100).toFixed(1)) : 0));

    const row = document.createElement("article");
    row.className = "tp-node-card worker-row-card node-row";
    const top = document.createElement("div");
    top.className = "tp-node-card-top";
    const headLeft = document.createElement("div");
    headLeft.className = "tp-card-head";
    const icon = document.createElement("span");
    icon.className = "tp-card-icon " + (worker.online ? "tp-icon-green" : "tp-icon-red");
    icon.textContent = worker.online ? "✓" : "⊗";
    const titleBox = document.createElement("div");
    titleBox.className = "tp-node-title-box";
    const h3 = document.createElement("h3");
    h3.textContent = worker.worker_id;
    h3.title = worker.worker_id;
    const sub = document.createElement("p");
    const ip = ov.host_label || worker.worker_id;
    const upHuman = formatUptimeSeconds(ov.uptime_seconds);
    const hbAge = ov.heartbeat_age_seconds !== null && ov.heartbeat_age_seconds !== undefined ? ("心跳 " + ov.heartbeat_age_seconds + "s前") : "-";
    sub.textContent = ip + " • " + (upHuman ? ("运行时间: " + upHuman + " • " + hbAge) : hbAge);
    sub.title = sub.textContent;
    titleBox.appendChild(h3);
    titleBox.appendChild(sub);
    headLeft.appendChild(icon);
    headLeft.appendChild(titleBox);

    const badge = document.createElement("span");
    badge.className = "tp-pill " + (worker.online ? "tp-pill-green" : "tp-pill-red");
    badge.textContent = worker.online ? "运行中" : "离线";
    top.appendChild(headLeft);
    top.appendChild(badge);

    const cpuSub = isMasterHost
      ? ((hostLive.cpu_cores || "-") + " 核" + (hostLive.cpu_freq_mhz ? " @ " + (hostLive.cpu_freq_mhz / 1000).toFixed(2) + " GHz" : ""))
      : ((ov.os || "-") + "/" + (ov.arch || "amd64") + (tel.net_rx_kbps !== undefined ? " · ↓" + tel.net_rx_kbps + " ↑" + tel.net_tx_kbps + " KB/s" : ""));
    const metricsGrid = document.createElement("div");
    metricsGrid.className = "tp-node-metrics-3";
    for (const m of [
      { label: "▣ CPU 使用率", pct: hasTel ? cpuPct.toFixed(1) + "%" : "—", rawPct: cpuPct, color: cpuPct > 75 ? "tp-fill-amber" : "tp-fill-green", sub: cpuSub },
      { label: "⚡ 内存使用率", pct: hasTel && memTotalGb > 0 ? memPct.toFixed(1) + "%" : "—", rawPct: memPct, color: memPct > 70 ? "tp-fill-amber" : "tp-fill-green", sub: memTotalGb > 0 ? (memUsedGb.toFixed(2) + " GB / " + memTotalGb.toFixed(2) + " GB") : "未上报遥测" },
      { label: "🖴 磁盘使用率", pct: hasTel && diskTotalGb > 0 ? diskPct.toFixed(1) + "%" : "—", rawPct: diskPct, color: diskPct > 80 ? "tp-fill-amber" : "tp-fill-green", sub: diskTotalGb > 0 ? (diskUsedGb.toFixed(2) + " GB / " + diskTotalGb.toFixed(2) + " GB") : "未上报遥测" },
    ]) {
      const col = document.createElement("div");
      col.className = "tp-node-metric-col";
      const mh = document.createElement("div");
      mh.className = "tp-node-metric-head";
      const sp = document.createElement("span");
      sp.textContent = m.label;
      const st = document.createElement("strong");
      st.textContent = m.pct;
      mh.appendChild(sp);
      mh.appendChild(st);
      const track = document.createElement("div");
      track.className = "tp-progress-track";
      const fill = document.createElement("div");
      fill.className = "tp-progress-fill " + m.color + " " + pctBucketClass(m.rawPct);
      track.appendChild(fill);
      const ms = document.createElement("span");
      ms.className = "tp-node-metric-sub";
      ms.textContent = m.sub;
      col.appendChild(mh);
      col.appendChild(track);
      col.appendChild(ms);
      metricsGrid.appendChild(col);
    }

    row.appendChild(top);
    row.appendChild(metricsGrid);
    row.addEventListener("click", () => {
      showPage("runs");
      $("filter-worker").value = worker.worker_id;
      if (tablePagination.has("runs")) tablePagination.get("runs").page = 1;
      loadRuns().catch(fail);
    });
    target.appendChild(row);
  }
}

function debounceUiInput(key, fn, delayMs = 120) {
  if (!IS_REAL_BROWSER) {
    fn();
    return;
  }
  const prev = uiDebounceTimers.get(key);
  if (prev) clearTimeout(prev);
  uiDebounceTimers.set(key, setTimeout(() => {
    uiDebounceTimers.delete(key);
    fn();
  }, delayMs));
}

function scheduleDashboardUpdate() {
  if (!IS_REAL_BROWSER || typeof requestAnimationFrame !== "function") {
    updateDashboard();
    return;
  }
  if (dashboardUpdateRaf) return;
  let ranSync = false;
  dashboardUpdateRaf = requestAnimationFrame(() => {
    ranSync = true;
    dashboardUpdateRaf = 0;
    updateDashboard();
  });
  if (ranSync) dashboardUpdateRaf = 0;
}

function updateDashboard() {
  const online = cache.workers.filter((w) => w.online).length;
  $("stat-workers").textContent = String(online);
  $("stat-workers-note").textContent = cache.workers.length + " 个已注册节点";
  $("stat-running").textContent = String(cache.runs.filter((r) => ACTIVE_STATES.has(r.state)).length);
  const finished = cache.runs.filter((r) => ["SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT", "LOST"].includes(r.state));
  const succeeded = finished.filter((r) => r.state === "SUCCEEDED").length;
  $("stat-success").textContent = finished.length ? Math.round(succeeded * 100 / finished.length) + "%" : "—";
  $("stat-success-note").textContent = "最近 " + cache.runs.length + " 次中成功 " + succeeded + " 次";
  $("stat-projects").textContent = String(cache.projects.length);
  if (cache.health === true) { $("stat-health").textContent = "正常"; $("stat-health-note").textContent = "/healthz · 存活"; }
  else if (cache.health === false) { $("stat-health").textContent = "异常"; $("stat-health-note").textContent = "/healthz · 不可用"; }
  if ($("stat-schema")) {
    const h = cache.settings && cache.settings.health ? cache.settings.health : null;
    $("stat-schema").textContent = h ? "v" + (h.schema_version ?? "-") : "—";
    $("stat-schema-note").textContent = h ? "PG " + (h.postgres_major ?? 17) + " · 有效证书 " + (h.valid_certificates ?? 0) + " 张" : "PostgreSQL 权威账本";
  }
  if ($("stat-unattended")) {
    const u = cache.unattended;
    const cfg = u && u.config ? u.config : null;
    const pRuns = u && Array.isArray(u.patrol_runs) ? u.patrol_runs : [];
    $("stat-unattended").textContent = cfg ? (cfg.enabled ? "守护中" : "已暂停") : "—";
    $("stat-unattended-note").textContent = cfg ? "周期 " + (cfg.interval_seconds ?? 30) + "s · 已巡检 " + pRuns.length + " 次" : "周期自动编排守护";
  }
  if ($("stat-templates")) {
    $("stat-templates").textContent = String(cache.templates.length || 0);
    $("stat-templates-note").textContent = "可信目录 " + (cache.catalogCount || 0) + " · 预装 " + (cache.staticCount || cache.templates.length || 0);
  }
  if ($("stat-workflows")) {
    $("stat-workflows").textContent = String((cache.workflows || []).length);
    $("stat-workflows-note").textContent = "跨节点串联编排";
  }
  if ($("stat-alerts")) {
    const firingCnt = (cache.alertEvents || []).filter((e) => e.status === "FIRING" && !e.acknowledged).length;
    $("stat-alerts").textContent = (cache.alertRules || []).length + " / " + firingCnt;
    $("stat-alerts-note").textContent = "规则总数 / 未确认 FIRING";
  }
  if (!IS_REAL_BROWSER || currentPage === "dashboard") {
    renderDashboardRuns(cache.runs);
    renderDashboardWorkers(cache.workers);
    renderDashboardTelemetryChart();
  }
  renderAllSectionTelemetryCharts();
  renderTaskPyroDashboardPanes();
  if (IS_REAL_BROWSER && currentPage === "runs" && Array.isArray(tpTasksApiCache) && typeof renderTpTasksFromCache === "function") {
    renderTpTasksFromCache();
  } else if (!IS_REAL_BROWSER) {
    renderTpUnifiedTasks();
  }
  if (!IS_REAL_BROWSER || ($("sp-pyver-drawer") && !$("sp-pyver-drawer").hidden)) {
    renderTpPythonVersions();
  }
}

function svgEl(tag, attrs = {}) {
  const el = typeof document.createElementNS === "function"
    ? document.createElementNS("http://www.w3.org/2000/svg", tag)
    : document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) el.setAttribute(k, String(v));
  return el;
}

function showSvgTooltip(titleText, bodyText, evt, metaId) {
  const tip = $("svg-hover-tooltip");
  if (metaId && $(metaId)) {
    $(metaId).textContent = "📊 " + short(titleText, 22);
  }
  if (!tip) return;
  tip.textContent = "";
  const st = document.createElement("strong");
  st.textContent = titleText;
  const sp = document.createElement("span");
  sp.textContent = bodyText;
  tip.appendChild(st);
  tip.appendChild(sp);
  tip.hidden = false;
  if (evt && typeof evt.clientX === "number" && typeof evt.clientY === "number" && tip.style) {
    const vw = window.innerWidth || 1280;
    const vh = window.innerHeight || 720;
    const tipW = tip.offsetWidth || 320;
    const tipH = tip.offsetHeight || 68;
    const left = Math.max(12, Math.min(vw - tipW - 12, evt.clientX - Math.round(tipW / 2)));
    const preferAbove = evt.clientY - tipH - 14;
    const top = preferAbove >= 76 ? preferAbove : Math.min(vh - tipH - 12, evt.clientY + 18);
    tip.style.left = left + "px";
    tip.style.top = Math.max(12, top) + "px";
  }
}

function hideSvgTooltip() {
  const tip = $("svg-hover-tooltip");
  if (tip) tip.hidden = true;
}
if (IS_REAL_BROWSER && typeof document !== "undefined" && typeof document.addEventListener === "function") {
  document.addEventListener("click", (ev) => {
    if (!ev.target || typeof ev.target.closest !== "function" || !ev.target.closest(".sp-hour-hit, .sp-hm-cell, .svg-interactive-bar")) {
      hideSvgTooltip();
    }
  });
}

function attachSvgTooltip(el, titleText, bodyText, onClickFn = null, metaId = null) {
  if (!el) return el;
  el.setAttribute("class", "svg-interactive-bar");
  el.addEventListener("mouseenter", (e) => showSvgTooltip(titleText, bodyText, e, metaId));
  el.addEventListener("mousemove", (e) => showSvgTooltip(titleText, bodyText, e, metaId));
  el.addEventListener("mouseleave", hideSvgTooltip);
  el.addEventListener("click", (e) => {
    hideSvgTooltip();
    if (typeof onClickFn === "function") onClickFn();
  });
  return el;
}

function renderDashboardTelemetryChart() {
  if (IS_REAL_BROWSER) return;
  const stage = $("dashboard-telemetry-chart");
  if (!stage) return;
  const runs = cache.runs || [];
  const workers = (cache.workersOverview && cache.workersOverview.length) ? cache.workersOverview : (cache.workers || []);
  const totRuns = Math.max(1, runs.length);
  const okCnt = runs.filter((r) => r.state === "SUCCEEDED").length;
  const failCnt = runs.filter((r) => r.state === "FAILED" || r.state === "TIMED_OUT" || r.state === "LOST").length;
  const actCnt = runs.filter((r) => ACTIVE_STATES.has(r.state)).length;
  const cancelCnt = runs.filter((r) => r.state === "CANCELLED").length;
  const projs = cache.projects || [];
  const totalVers = projs.reduce((a, p) => a + Number(p.versions || 0), 0);
  renderDualTelemetrySvg(
    "dashboard-telemetry-chart", "dashboard-telemetry-meta",
    "爬虫任务 " + runs.length + " 次 · 节点 " + workers.length + " 台",
    "爬虫任务全域执行与项目监控环形图",
    [
      { tag: "OK", label: "执行成功任务", value: okCnt, display: okCnt + " 次 (" + Math.round(okCnt * 100 / totRuns) + "%)", tone: "emerald", onClick: () => { showPage("runs"); $("filter-state").value = "SUCCEEDED"; renderRuns(); } },
      { tag: "ERR", label: "失败与异常任务", value: failCnt, display: failCnt + " 次失败 · " + actCnt + " 运行中", tone: "crimson", onClick: () => { showPage("runs"); $("filter-state").value = "FAILED"; renderRuns(); } },
      { tag: "CAN", label: "已停止取消任务", value: cancelCnt, display: cancelCnt + " 次手动停止", tone: "amber", onClick: () => { showPage("runs"); $("filter-state").value = "CANCELLED"; renderRuns(); } },
      { tag: "PRJ", label: "已发布爬虫与模板", value: Math.max(1, projs.length + totalVers), display: projs.length + " 项目 · " + totalVers + " 版本 · " + (cache.templates || []).length + " 模板", tone: "cyan", onClick: () => showPage("projects") },
    ],
    "集群节点吞吐与实时硬件监控环形图",
    (workers.length ? workers.slice(0, 4).map((w, i) => {
      const ok = Number(w.succeeded_runs ?? 0);
      const fail = Number(w.failed_runs ?? 0);
      const tot = Math.max(1, ok + fail);
      const tel = w.telemetry;
      const hwShort = tel ? ("CPU " + Math.round(tel.cpu_percent) + "%·存" + Math.round(tel.mem_percent) + "%·盘" + Math.round(tel.disk_percent) + "%") : ("部署 " + (w.deployed_versions_count ?? 0) + " 版本");
      return {
        tag: w.online ? "ON" : "OFF",
        label: w.worker_id,
        value: Math.max(1, ok + fail),
        display: "成" + ok + "/败" + fail + "(" + Math.round(ok * 100 / tot) + "%) · " + hwShort,
        tone: i === 0 ? "cyan" : (i === 1 ? "emerald" : "violet"),
        onClick: () => { showPage("workers"); },
      };
    }) : [{ tag: "NODE", label: "等待节点连接", value: 1, display: "暂无节点", tone: "cyan" }]),
    "💡 左环: 爬虫任务成功/失败/取消占比与项目模板规模（点击扇区跳转筛选）    右环: 集群节点成败率与实时 CPU/内存/磁盘水位"
  );
}

async function loadWorkers() {
  let ov = null;
  if (IS_REAL_BROWSER) {
    ov = await request("/api/v1/workers/overview").catch(() => null);
    if (ov && Array.isArray(ov.workers)) {
      cache.workers = ov.workers;
    } else {
      const body = await request("/api/v1/workers");
      cache.workers = body.workers || [];
    }
  } else {
    const body = await request("/api/v1/workers");
    cache.workers = body.workers || [];
    ov = await request("/api/v1/workers/overview").catch(() => null);
  }
  const ovRows = ov && Array.isArray(ov.workers) ? ov.workers : cache.workers;
  cache.workersOverview = ovRows;
  cache.masterHostLive = ov && ov.master_host_live ? ov.master_host_live : null;
  cache.workerTelemetryHistory = ov && Array.isArray(ov.telemetry_history) ? ov.telemetry_history : [];
  cache.workerOnboardingRecords = ov && Array.isArray(ov.onboarding_records) ? ov.onboarding_records : [];
  if ($("worker-onboard-count")) $("worker-onboard-count").textContent = cache.workerOnboardingRecords.length + " 条准入记录";
  if ($("worker-telemetry-history-count")) $("worker-telemetry-history-count").textContent = cache.workerTelemetryHistory.length + " 条遥测快照";
  if (!IS_REAL_BROWSER || currentPage === "dashboard") renderDashboardWorkers(cache.workers);
  if (IS_REAL_BROWSER && currentPage !== "workers") {
    syncWorkerOnboardFormByOs();
    syncScheduleForm();
    syncEnvironmentForm();
    scheduleDashboardUpdate();
    return cache.workers;
  }
  const cards = $("worker-cards"); cards.textContent = "";
  if (!ovRows.length) emptyText(cards, "还没有注册节点。");
  for (const worker of ovRows) {
    const tel = worker.telemetry || {};
    const hostLive = cache.masterHostLive;
    const isMaster = isLocalMasterWorker(worker) && Boolean(hostLive);
    const hasTel = isMaster || tel.cpu_percent !== undefined;
    const cpuPct = isMaster ? Number(hostLive.cpu_percent || 0) : (hasTel ? Number(tel.cpu_percent) : 0);
    const memUsedGb = isMaster ? (Number(hostLive.mem_used_mb || 0) / 1024) : (tel.mem_used_mb ? Number(tel.mem_used_mb) / 1024 : 0);
    const memTotalGb = isMaster ? (Number(hostLive.mem_total_mb || 0) / 1024) : (tel.mem_total_mb ? Number(tel.mem_total_mb) / 1024 : 0);
    const memPct = isMaster ? Number(hostLive.mem_percent || 0) : (tel.mem_percent !== undefined ? Number(tel.mem_percent) : (memTotalGb > 0 ? Number(((memUsedGb / memTotalGb) * 100).toFixed(1)) : 0));
    const diskUsedGb = isMaster ? Number(hostLive.disk_used_gb || 0) : (tel.disk_used_gb !== undefined ? Number(tel.disk_used_gb) : 0);
    const diskTotalGb = isMaster ? Number(hostLive.disk_total_gb || 0) : (tel.disk_total_gb !== undefined ? Number(tel.disk_total_gb) : 0);
    const diskPct = isMaster ? Number(hostLive.disk_percent || 0) : (tel.disk_percent !== undefined ? Number(tel.disk_percent) : (diskTotalGb > 0 ? Number(((diskUsedGb / diskTotalGb) * 100).toFixed(1)) : 0));
    const hbText = worker.heartbeat_age_seconds !== null && worker.heartbeat_age_seconds !== undefined ? ("心跳 " + worker.heartbeat_age_seconds + "s前") : (worker.online ? "在线" : "离线");
    const rtBpText = ((worker.runtime_profiles || []).length || 0) + " RT / " + ((worker.browser_profiles || []).length || 0) + " BP";
    const runSummary = worker.succeeded_runs !== undefined ? (worker.succeeded_runs + " 成 / " + worker.failed_runs + " 败") : "-";
    const upHuman = formatUptimeSeconds(worker.uptime_seconds);

    const card = document.createElement("article");
    card.className = "tp-node-card worker-row-card";
    const top = document.createElement("div");
    top.className = "tp-node-card-top";
    const headLeft = document.createElement("div");
    headLeft.className = "tp-card-head";
    const icon = document.createElement("span");
    icon.className = "tp-card-icon " + (worker.online ? "tp-icon-green" : "tp-icon-red");
    icon.textContent = worker.online ? "✓" : "⊗";
    const titleBox = document.createElement("div");
    const h3 = document.createElement("h3");
    h3.textContent = worker.worker_id;
    const pSub = document.createElement("p");
    pSub.textContent = (worker.host_label || worker.worker_id) + " • " + (upHuman ? ("运行时间: " + upHuman + " • ") : "") + hbText + " • " + rtBpText + " • " + (worker.deployed_versions_count ?? 0) + " 版本 · " + runSummary;
    titleBox.appendChild(h3);
    titleBox.appendChild(pSub);
    headLeft.appendChild(icon);
    headLeft.appendChild(titleBox);

    const actRow = document.createElement("div");
    actRow.className = "tp-node-actions";
    const online = document.createElement("span");
    online.className = "tp-pill " + (worker.online ? "tp-pill-green" : "tp-pill-red");
    online.textContent = worker.online ? "运行中 (ONLINE)" : "离线 (offline)";
    const actBtn = button("⚡ 采集硬件指标", () => collectWorkerTelemetryNow(worker.worker_id), true, "secondary-button");
    const jUsed = worker.journal_used ?? 0;
    const jLim = worker.journal_limit ?? 64;
    const jBtn = button("🧹 维护账本 (" + jUsed + "/" + jLim + ")", () => maintainWorkerJournalNow(worker.worker_id), true, "secondary-button");
    actRow.appendChild(online);
    actRow.appendChild(actBtn);
    actRow.appendChild(jBtn);
    top.appendChild(headLeft);
    top.appendChild(actRow);

    const cpuSub = isMaster
      ? ((hostLive.cpu_cores || "-") + " 核" + (hostLive.cpu_freq_mhz ? " @ " + (hostLive.cpu_freq_mhz / 1000).toFixed(2) + " GHz" : ""))
      : ((worker.os || "linux") + "/" + (worker.arch || "amd64") + (tel.net_rx_kbps !== undefined ? " · ↓" + tel.net_rx_kbps + " ↑" + tel.net_tx_kbps + " KB/s" : ""));
    const metricsGrid = document.createElement("div");
    metricsGrid.className = "tp-node-metrics-3";
    for (const m of [
      { label: "▣ CPU 使用率", pct: hasTel ? cpuPct.toFixed(1) + "%" : "—", rawPct: cpuPct, color: cpuPct > 75 ? "tp-fill-amber" : "tp-fill-green", sub: cpuSub },
      { label: "⚡ 内存使用率", pct: hasTel && memTotalGb > 0 ? memPct.toFixed(1) + "%" : "—", rawPct: memPct, color: memPct > 70 ? "tp-fill-amber" : "tp-fill-green", sub: memTotalGb > 0 ? (memUsedGb.toFixed(2) + " GB / " + memTotalGb.toFixed(2) + " GB") : "待采集内存" },
      { label: "🖴 磁盘使用率", pct: hasTel && diskTotalGb > 0 ? diskPct.toFixed(1) + "%" : "—", rawPct: diskPct, color: diskPct > 80 ? "tp-fill-amber" : "tp-fill-green", sub: diskTotalGb > 0 ? (diskUsedGb.toFixed(2) + " GB / " + diskTotalGb.toFixed(2) + " GB") : "待采集磁盘" },
    ]) {
      const col = document.createElement("div");
      col.className = "tp-node-metric-col";
      const mh = document.createElement("div");
      mh.className = "tp-node-metric-head";
      const sp = document.createElement("span");
      sp.textContent = m.label;
      const st = document.createElement("strong");
      st.textContent = m.pct;
      mh.appendChild(sp);
      mh.appendChild(st);
      const track = document.createElement("div");
      track.className = "tp-progress-track";
      const fill = document.createElement("div");
      fill.className = "tp-progress-fill " + m.color + " " + pctBucketClass(m.rawPct);
      track.appendChild(fill);
      const ms = document.createElement("span");
      ms.className = "tp-node-metric-sub";
      ms.textContent = m.sub;
      col.appendChild(mh);
      col.appendChild(track);
      col.appendChild(ms);
      metricsGrid.appendChild(col);
    }
    card.appendChild(top);
    card.appendChild(metricsGrid);
    cards.appendChild(card);
  }
  $("workers-overview-count").textContent = ovRows.length + " 个节点";
  table("workers-overview", ovRows, (w) => {
    const nextSt = w.status === "ACTIVE" ? "DISABLED" : "ACTIVE";
    const btnLabel = w.status === "ACTIVE" ? "停用节点" : "启用节点";
    const tel = w.telemetry;
    const hwText = tel
      ? ("CPU " + tel.cpu_percent + "% · 内存 " + tel.mem_percent + "% · 磁盘 " + tel.disk_percent + "% · ↓" + tel.net_rx_kbps + "/↑" + tel.net_tx_kbps + " KB/s")
      : "尚未采集遥测";
    const actCell = document.createElement("div"); actCell.className = "row-actions";
    actCell.appendChild(button("采集遥测", () => collectWorkerTelemetryNow(w.worker_id), true, "text-button"));
    actCell.appendChild(button(btnLabel, () => toggleWorkerStateNow(w.worker_id, nextSt), true, "text-button"));
    return [
      w.worker_id + " (" + (w.os || "linux") + ")",
      (w.status || "-") + " · " + (w.online ? "ONLINE" : "offline"),
      (w.trust_domain || "-") + (w.heartbeat_age_seconds !== null && w.heartbeat_age_seconds !== undefined ? " · " + w.heartbeat_age_seconds + "s前" : ""),
      hwText,
      (w.valid_certificates ?? 0) + " 张 · " + formatMasterTime(w.cert_not_after || "-"),
      "RT:" + ((w.runtime_profiles || []).join(",") || "-") + " / BP:" + ((w.browser_profiles || []).join(",") || "-"),
      (w.deployed_versions_count ?? 0) + " 版本 · 成" + (w.succeeded_runs ?? 0) + "/败" + (w.failed_runs ?? 0) + "/活" + (w.active_runs ?? 0),
      actCell,
    ];
  });
  if ($("worker-telemetry-history")) {
    table("worker-telemetry-history", cache.workerTelemetryHistory, (t) => [
      t.collected_at,
      t.worker_id + " (" + t.os + ")",
      "CPU " + t.cpu_percent + "%",
      (t.mem_used_mb / 1024).toFixed(1) + " / " + (t.mem_total_mb / 1024).toFixed(1) + " GB (" + t.mem_percent + "%)",
      t.disk_used_gb + " / " + t.disk_total_gb + " GB (" + t.disk_percent + "%)",
      "↓ " + t.net_rx_kbps + " KB/s · ↑ " + t.net_tx_kbps + " KB/s",
      t.run_id ? button(short(t.run_id, 14), () => loadRun(t.run_id), false, "text-button") : "-",
      t.actor_id,
    ]);
  }
  syncWorkerOnboardFormByOs();
  syncScheduleForm();
  syncEnvironmentForm();
  renderAllSectionTelemetryCharts();
  if (IS_REAL_BROWSER && typeof renderTpDistributionNodes === "function") renderTpDistributionNodes();
  scheduleDashboardUpdate(); return cache.workers;
}

async function loadHealth() {
  try {
    const body = await request("/healthz");
    syncServerClock(body);
    cache.health = body.status === "alive";
  } catch (error) {
    cache.health = false;
  }
  scheduleDashboardUpdate();
  return cache.health;
}

function showTemplate(t) {
  const tbody = $("template-detail").querySelector("tbody") || $("template-detail").tBodies?.[0];
  if (!tbody) throw new Error("模板详情表格缺失");
  tbody.textContent = "";
  cellRow(tbody, ["template_id", t.template_id]);
  cellRow(tbody, ["project_version_id", t.project_version_id]);
  cellRow(tbody, ["worker_ids", (t.worker_ids || []).join(", ")]);
  $("template-detail").hidden = false;
}

async function loadTemplates() {
  const body = await request("/api/v1/templates");
  cache.templates = body.templates || [];
  table("templates", cache.templates, (t) => [t.template_id, t.project_version_id,
    (t.worker_ids || []).join(", "), button("查看", async () => showTemplate(t), false, "text-button")]);
  const cat = await request("/api/v1/templates/catalog?limit=50").catch(() => null);
  if (cat && Array.isArray(cat.templates)) {
    cache.catalogCount = cat.catalog_count ?? 0;
    cache.staticCount = cat.static_count ?? 0;
    $("template-catalog-count").textContent = "可信目录 " + (cat.catalog_count ?? 0) + " · 预装静态 " + (cat.static_count ?? 0);
    table("template-catalog", cat.templates, (t) => {
      const actions = document.createElement("div"); actions.className = "row-actions";
      if (t.source === "TRUSTED_CATALOG") {
        actions.appendChild(button(t.enabled ? "停用" : "启用", () => toggleCatalogTemplateState(t.template_id, !t.enabled), true, "text-button"));
      } else {
        const sp = document.createElement("span"); sp.textContent = "只读预装"; actions.appendChild(sp);
      }
      return [
        t.template_id, t.source, short(t.project_version_id, 26),
        (t.runtime_profile_id || "-") + " / " + (t.worker_id || (t.worker_ids || []).join(",")),
        (t.interpreter_path || "-") + " " + (t.script_path || "-") + (t.env_vars && Object.keys(t.env_vars).length ? " [" + Object.entries(t.env_vars).map(([k, v]) => k + "=" + v).join(",") + "]" : ""),
        (t.timeout_sec ?? 60) + "s", pill(t.enabled ? "ACTIVE" : "DISABLED"),
        t.last_note || "-", actions,
      ];
    });
  }
  syncScheduleForm();
  scheduleDashboardUpdate();
  if (IS_REAL_BROWSER && ($("sp-pyver-drawer") && !$("sp-pyver-drawer").hidden) && typeof reloadTpManagedPyVersions === "function") {
    reloadTpManagedPyVersions().catch(() => null);
  }
  return cache.templates;
}

function syncScheduleForm() {
  const tplSelect = $("schedule-template");
  const wrkSelect = $("schedule-worker");
  selectOptions(tplSelect, cache.templates.map((t) => [t.template_id, t.template_id + " (" + short(t.project_version_id, 24) + ")"]), "选择模板");
  const chosen = cache.templates.find((t) => t.template_id === tplSelect.value);
  const allowed = chosen ? new Set(chosen.worker_ids || []) : null;
  const workers = cache.workers.filter((w) => w.status === "ACTIVE" && (!allowed || allowed.has(w.worker_id)));
  selectOptions(wrkSelect, workers.map((w) => [w.worker_id, w.worker_id + (w.online ? "" : " (离线)")]), "选择 Worker");
  syncQuickRunForm();
}

function syncQuickRunForm() {
  const qTpl = $("quick-run-template");
  const qWrk = $("quick-run-worker");
  if (!qTpl || !qWrk) return;
  selectOptions(qTpl, (cache.templates || []).map((t) => [t.template_id, t.template_id + " (" + String(t.project_version_id || "").split("@")[0] + ")"]), "选择爬虫模板");
  if (!qTpl.value && (cache.templates || []).length) {
    qTpl.value = cache.templates[0].template_id;
  }
  const chosen = (cache.templates || []).find((t) => t.template_id === qTpl.value);
  const allowed = chosen ? new Set(chosen.worker_ids || []) : null;
  const workers = (cache.workers || []).filter((w) => w.status === "ACTIVE" && (!allowed || allowed.has(w.worker_id)));
  selectOptions(qWrk, workers.map((w) => [w.worker_id, w.worker_id + (w.online ? "" : " (离线)")]), "选择 Worker");
  if (!qWrk.value && workers.length) {
    qWrk.value = workers[0].worker_id;
  }
}

function syncEnvironmentForm() {
  const activeWorkers = cache.workers.filter((w) => w.status === "ACTIVE")
    .map((w) => [w.worker_id, w.worker_id + (w.online ? "" : " (离线)")]);
  selectOptions($("runtime-worker"), activeWorkers, "选择 Worker");
  selectOptions($("browser-worker"), activeWorkers, "选择 Worker");
  selectOptions($("install-option-worker"), activeWorkers, "选择 Worker");
  if ($("quick-env-worker")) selectOptions($("quick-env-worker"), activeWorkers, "选择 Worker");
  selectOptions($("alert-worker"), activeWorkers, "全部 Worker");
  selectOptions($("release-worker"), activeWorkers, "全局组件");
  syncQuickEnvWizard("init");
}

function inferWorkerOs(workerId) {
  const id = String(workerId || "").trim();
  if (!id) return null;
  for (const w of cache.workers || []) {
    if (w.worker_id === id) {
      const osVal = w.os || w.platform || (w.telemetry && w.telemetry.os);
      if (osVal) return String(osVal).toLowerCase().includes("win") ? "windows" : "linux";
    }
  }
  for (const d of cache.diskReports || []) {
    if (d.worker_id === id && d.os) return d.os;
  }
  for (const r of cache.runtimes || []) {
    if (r.worker_id === id && r.os) return r.os;
  }
  for (const o of cache.installOptions || []) {
    if (o.worker_id === id && o.os) return o.os;
  }
  const low = id.toLowerCase();
  if (low.includes("win")) return "windows";
  return "linux";
}

const DEFAULT_RUNTIME_PY_PATHS = new Set([
  "", "/usr/bin/python3", "/home/crawler-worker/miniconda3/bin/python",
  "C:/ProgramData/Miniconda3/python.exe", "C:\\ProgramData\\Miniconda3\\python.exe",
  "C:/Program Files/Python311/python.exe", "C:\\Program Files\\Python311\\python.exe",
]);
const DEFAULT_RUNTIME_PY_VERS = new Set(["", "3.10", "3.11", "3.10.12"]);
const DEFAULT_RUNTIME_NODE_PATHS = new Set([
  "", "/usr/bin/node", "C:/Program Files/nodejs/node.exe", "C:\\Program Files\\nodejs\\node.exe",
]);
const DEFAULT_RUNTIME_LABELS = new Set([
  "", "python,headless", "python,interactive", "python,windows", "python,linux",
]);

function syncRuntimeFormByOsOrWorker(source) {
  let workerId = ($("runtime-worker").value || "").trim();
  let osName = ($("runtime-os").value || "linux").trim();
  if (source === "worker" && workerId) {
    osName = inferWorkerOs(workerId) || osName;
    $("runtime-os").value = osName;
  } else if (source === "os") {
    if (workerId && inferWorkerOs(workerId) !== osName) {
      const match = (cache.workers || []).find((w) => w.status === "ACTIVE" && inferWorkerOs(w.worker_id) === osName);
      if (match) {
        workerId = match.worker_id;
        $("runtime-worker").value = workerId;
      }
    }
  }
  const curPyPath = ($("runtime-py-path").value || "").trim();
  const curPyVer = ($("runtime-py-ver").value || "").trim();
  const curNodePath = ($("runtime-node-path").value || "").trim();
  const curLabels = ($("runtime-labels").value || "").trim();
  if (osName === "windows") {
    if (DEFAULT_RUNTIME_PY_PATHS.has(curPyPath)) {
      $("runtime-py-path").value = "C:/ProgramData/Miniconda3/python.exe";
    }
    $("runtime-py-path").placeholder = "例如 C:/ProgramData/Miniconda3/python.exe";
    if (DEFAULT_RUNTIME_PY_VERS.has(curPyVer)) {
      $("runtime-py-ver").value = "3.11";
    }
    $("runtime-py-ver").placeholder = "例如 3.11";
    if (curNodePath && DEFAULT_RUNTIME_NODE_PATHS.has(curNodePath)) {
      $("runtime-node-path").value = "C:/Program Files/nodejs/node.exe";
    }
    $("runtime-node-path").placeholder = "例如 C:/Program Files/nodejs/node.exe";
    $("runtime-id").placeholder = "例如 " + (workerId || "worker-win-01") + "-py311";
    $("runtime-browsers").placeholder = "例如 " + (workerId || "worker-win-01") + "-chrome";
    if (DEFAULT_RUNTIME_LABELS.has(curLabels)) {
      $("runtime-labels").value = "python,interactive";
    }
  } else {
    if (DEFAULT_RUNTIME_PY_PATHS.has(curPyPath)) {
      $("runtime-py-path").value = "/usr/bin/python3";
    }
    $("runtime-py-path").placeholder = "例如 /usr/bin/python3";
    if (DEFAULT_RUNTIME_PY_VERS.has(curPyVer)) {
      $("runtime-py-ver").value = "3.10";
    }
    $("runtime-py-ver").placeholder = "例如 3.10";
    if (curNodePath && DEFAULT_RUNTIME_NODE_PATHS.has(curNodePath)) {
      $("runtime-node-path").value = "/usr/bin/node";
    }
    $("runtime-node-path").placeholder = "例如 /usr/bin/node";
    $("runtime-id").placeholder = "例如 " + (workerId || "worker-linux-01") + "-py310";
    $("runtime-browsers").placeholder = "例如 " + (workerId || "worker-linux-01") + "-chromium";
    if (DEFAULT_RUNTIME_LABELS.has(curLabels)) {
      $("runtime-labels").value = "python,headless";
    }
  }
}

const DEFAULT_BROWSER_PATHS = new Set([
  "", "/usr/bin/chromium", "/usr/bin/google-chrome",
  "C:/Program Files/Google/Chrome/Application/chrome.exe",
  "C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe",
]);
const DEFAULT_BROWSER_LABELS = new Set([
  "", "headless", "headless,linux", "interactive", "interactive,windows", "headless,windows",
]);

function syncBrowserFormByPlatformOrWorker(source) {
  let workerId = ($("browser-worker").value || "").trim();
  let platform = ($("browser-platform").value || "linux").trim();
  if (source === "worker" && workerId) {
    platform = inferWorkerOs(workerId) || platform;
    $("browser-platform").value = platform;
  } else if (source === "platform") {
    if (workerId && inferWorkerOs(workerId) !== platform) {
      const match = (cache.workers || []).find((w) => w.status === "ACTIVE" && inferWorkerOs(w.worker_id) === platform);
      if (match) {
        workerId = match.worker_id;
        $("browser-worker").value = workerId;
      }
    }
  }
  const curBin = ($("browser-binary").value || "").trim();
  const curLabels = ($("browser-labels").value || "").trim();
  if (platform === "windows") {
    if (DEFAULT_BROWSER_PATHS.has(curBin)) {
      $("browser-binary").value = "C:/Program Files/Google/Chrome/Application/chrome.exe";
    }
    $("browser-binary").placeholder = "例如 C:/Program Files/Google/Chrome/Application/chrome.exe";
    if ($("browser-kind").value === "chromium") $("browser-kind").value = "chrome";
    if (source !== "headful") $("browser-headful").value = "true";
    if (DEFAULT_BROWSER_LABELS.has(curLabels)) {
      $("browser-labels").value = $("browser-headful").value === "true" ? "interactive,windows" : "headless,windows";
    }
    $("browser-id").placeholder = "例如 " + (workerId || "worker-win-01") + "-chrome";
  } else {
    if (DEFAULT_BROWSER_PATHS.has(curBin)) {
      $("browser-binary").value = "/usr/bin/chromium";
    }
    $("browser-binary").placeholder = "例如 /usr/bin/chromium";
    if ($("browser-kind").value === "chrome") $("browser-kind").value = "chromium";
    if (source !== "headful") $("browser-headful").value = "false";
    if (DEFAULT_BROWSER_LABELS.has(curLabels)) {
      $("browser-labels").value = $("browser-headful").value === "true" ? "interactive" : "headless";
    }
    $("browser-id").placeholder = "例如 " + (workerId || "worker-linux-01") + "-chromium";
  }
}

const DEFAULT_INSTALL_SOURCE_REFS = new Set([
  "",
  "https://mirrors.tuna.tsinghua.edu.cn/anaconda/miniconda",
  "https://mirrors.tuna.tsinghua.edu.cn/anaconda/pkgs/main",
  "/home/crawler-platform-master/data/runtime-packages/staged_env_bundle.tar.gz",
  "/home/crawler-platform-master/data/runtime-packages/miniconda3.sh",
]);

function syncInstallOptionFormByWorkerOrMode(source) {
  const workerId = ($("install-option-worker").value || "").trim();
  const mode = ($("install-source-mode").value || "MANUAL_SOURCE").trim();
  if (source === "mode") {
    const curRef = ($("install-source-ref").value || "").trim();
    if (DEFAULT_INSTALL_SOURCE_REFS.has(curRef)) {
      $("install-source-ref").value = mode === "MASTER_STAGE"
        ? "/home/crawler-platform-master/data/runtime-packages/staged_env_bundle.tar.gz"
        : "https://mirrors.tuna.tsinghua.edu.cn/anaconda/miniconda";
    }
    return;
  }
  if (!workerId) return;
  const osName = inferWorkerOs(workerId);
  const diskRep = (cache.diskReports || []).find((d) => d.worker_id === workerId);
  const savedOpt = (cache.installOptions || []).find((o) => o.worker_id === workerId);
  if (diskRep && Array.isArray(diskRep.disks_json || diskRep.disks)) {
    const names = (diskRep.disks_json || diskRep.disks).map((x) => x.name || x);
    $("worker-disks-spec").value = names.join(", ");
  } else {
    $("worker-disks-spec").value = osName === "windows" ? "C:, D:" : "/, /home";
  }
  const targetRoot = (savedOpt && savedOpt.install_root) || (diskRep && diskRep.default_root) || (osName === "windows" ? "D:\\CrawlerEnvs" : "/home/crawler-envs");
  $("install-root-path").value = targetRoot;
  $("install-root-path").placeholder = osName === "windows" ? "默认 D:\\CrawlerEnvs (存在 D 盘)" : "默认 /home/crawler-envs";
  if (savedOpt && savedOpt.source_mode) {
    $("install-source-mode").value = savedOpt.source_mode;
    if (savedOpt.source_ref) $("install-source-ref").value = savedOpt.source_ref;
  }
}

const MASTER_COMPONENTS = new Set(["management-https", "gateway-daemon", "edge-router"]);
const DEFAULT_RELEASE_ROLLBACK_REFS = new Set([
  "",
  "/home/crawler-platform-worker/deploy",
  "/home/crawler-platform-worker/deploy/backup",
  "/home/crawler-platform-master/deploy",
  "/home/crawler-platform-master/deploy/backup",
  "C:/ProgramData/CrawlerPlatform/backups/worker-agent",
  "C:/ProgramData/CrawlerPlatform/backups/interactive-runner",
  "C:\\ProgramData\\CrawlerPlatform\\backups\\worker-agent",
  "C:\\ProgramData\\CrawlerPlatform\\backups\\interactive-runner",
]);

function syncReleaseFormByOsOrComponent(source) {
  let comp = ($("release-component").value || "worker-agent").trim();
  let osName = ($("release-os").value || "linux").trim();
  let workerId = ($("release-worker").value || "").trim();
  if (source === "worker" && workerId) {
    osName = inferWorkerOs(workerId) || osName;
    $("release-os").value = osName;
    if (MASTER_COMPONENTS.has(comp) && osName === "windows") {
      comp = "worker-agent";
      $("release-component").value = comp;
    }
  } else if (source === "component") {
    if (MASTER_COMPONENTS.has(comp)) {
      osName = "linux";
      $("release-os").value = "linux";
      $("release-worker").value = "";
      workerId = "";
    }
  } else if (source === "os") {
    if (osName === "windows" && MASTER_COMPONENTS.has(comp)) {
      comp = "worker-agent";
      $("release-component").value = comp;
    }
    if (workerId && inferWorkerOs(workerId) !== osName) {
      const match = (cache.workers || []).find((w) => w.status === "ACTIVE" && inferWorkerOs(w.worker_id) === osName);
      $("release-worker").value = match ? match.worker_id : "";
      workerId = $("release-worker").value;
    }
  }
  const curRef = ($("release-rollback-ref").value || "").trim();
  if (osName === "windows") {
    const winRef = comp === "interactive-runner"
      ? "C:/ProgramData/CrawlerPlatform/backups/interactive-runner"
      : "C:/ProgramData/CrawlerPlatform/backups/worker-agent";
    if (DEFAULT_RELEASE_ROLLBACK_REFS.has(curRef)) {
      $("release-rollback-ref").value = winRef;
    }
    $("release-rollback-ref").placeholder = winRef;
    $("release-id").placeholder = "例如 " + (comp === "interactive-runner" ? "runner-win-01-v1.0.0" : "agent-win-01-v1.0.0");
  } else {
    const linRef = MASTER_COMPONENTS.has(comp)
      ? "/home/crawler-platform-master/deploy"
      : "/home/crawler-platform-worker/deploy";
    if (DEFAULT_RELEASE_ROLLBACK_REFS.has(curRef)) {
      $("release-rollback-ref").value = linRef;
    }
    $("release-rollback-ref").placeholder = linRef;
    $("release-id").placeholder = "例如 " + (MASTER_COMPONENTS.has(comp) ? "master-mgmt-v1.0.0" : "agent-linux-01-v1.0.0");
  }
}

function syncQuickEnvWizard(source) {
  if (!$("quick-env-worker")) return;
  const wid = ($("quick-env-worker").value || getDefaultWorkerId()).trim();
  const osName = inferWorkerOs(wid) || "linux";
  const usePy = $("quick-chk-python") ? $("quick-chk-python").checked : true;
  const useNode = $("quick-chk-node") ? $("quick-chk-node").checked : false;
  const useBr = $("quick-chk-browser") ? $("quick-chk-browser").checked : false;
  if ($("quick-box-python")) $("quick-box-python").classList.toggle("checked", usePy);
  if ($("quick-box-node")) $("quick-box-node").classList.toggle("checked", useNode);
  if ($("quick-box-browser")) $("quick-box-browser").classList.toggle("checked", useBr);
  if (source === "worker" || source === "init") {
    if (osName === "windows") {
      if ($("quick-env-root-dir")) $("quick-env-root-dir").value = "D:\\CrawlerEnvs";
      if ($("quick-py-ver")) $("quick-py-ver").value = "3.11";
      if ($("quick-py-path")) $("quick-py-path").value = "C:/ProgramData/Miniconda3/python.exe";
      if ($("quick-node-path")) $("quick-node-path").value = "C:/Program Files/nodejs/node.exe";
      if ($("quick-browser-path")) $("quick-browser-path").value = "C:/Program Files/Google/Chrome/Application/chrome.exe";
      if ($("quick-browser-headful")) $("quick-browser-headful").value = "true";
    } else {
      if ($("quick-env-root-dir")) $("quick-env-root-dir").value = "/home/crawler-envs";
      if ($("quick-py-ver")) $("quick-py-ver").value = "3.10";
      if ($("quick-py-path")) $("quick-py-path").value = "/usr/bin/python3";
      if ($("quick-node-path")) $("quick-node-path").value = "/usr/bin/node";
      if ($("quick-browser-path")) $("quick-browser-path").value = "/usr/bin/chromium";
      if ($("quick-browser-headful")) $("quick-browser-headful").value = "false";
    }
  }
  const suffix = (usePy && useNode) ? "py-node" : (useNode ? "node" : "py");
  if ($("quick-env-id") && (source === "worker" || source === "chk" || source === "init")) {
    $("quick-env-id").value = wid + "-" + suffix;
  }
}

async function submitQuickEnvWizardNow() {
  const wid = ($("quick-env-worker").value || "").trim();
  if (!wid) throw new Error("请先在第 ① 步选择目标节点 Worker");
  const osName = inferWorkerOs(wid) || "linux";
  const usePy = $("quick-chk-python").checked;
  const useNode = $("quick-chk-node").checked;
  const useBr = $("quick-chk-browser").checked;
  if (!usePy && !useNode && !useBr) throw new Error("请至少勾选一个要安装/启用的环境组件（Python / Node.js / 浏览器）");
  const profileId = ($("quick-env-id").value || (wid + "-env")).trim();
  const sourceMode = ($("quick-env-source-mode").value || "MANUAL_SOURCE").trim();
  const rootDir = ($("quick-env-root-dir").value || "").trim();
  const condaMirror = $("quick-conda-mirror") ? $("quick-conda-mirror").value.trim() : "https://mirrors.tuna.tsinghua.edu.cn/anaconda/miniconda";
  const pipMirror = $("quick-mirror-select") ? $("quick-mirror-select").value.trim() : "https://pypi.tuna.tsinghua.edu.cn/simple";
  const nodeDistMirror = $("quick-node-dist-mirror") ? $("quick-node-dist-mirror").value.trim() : "https://npmmirror.com/mirrors/node";
  const npmMirror = $("quick-npm-mirror") ? $("quick-npm-mirror").value.trim() : "https://registry.npmmirror.com";
  const pyDepsList = ($("quick-py-deps") ? $("quick-py-deps").value : "")
    .split(/[\r\n,]+/).map((s) => s.trim()).filter(Boolean);
  const nodeDepsList = ($("quick-node-deps") ? $("quick-node-deps").value : "")
    .split(/[\r\n,]+/).map((s) => s.trim()).filter(Boolean);
  if (usePy && pyDepsList.length && $("provision-spec")) {
    $("provision-spec").value = pyDepsList.join("\n");
  } else if (useNode && nodeDepsList.length && $("provision-spec")) {
    $("provision-spec").value = nodeDepsList.join("\n");
  }
  $("quick-env-status").textContent = "正在为节点 " + wid + " 一键保存盘位配置与多合一环境 [" + profileId + "]…";
  const srcRef = sourceMode === "MASTER_STAGE"
    ? "/home/crawler-platform-master/data/runtime-packages/staged_env_bundle.tar.gz"
    : (usePy ? condaMirror : nodeDistMirror);
  const optPayload = { worker_id: wid, source_mode: sourceMode, source_ref: srcRef };
  if (rootDir) optPayload.install_root = rootDir;
  await post("/api/v1/environments/install-options", optPayload);
  const brIds = [];
  if (useBr) {
    const brId = profileId + "-browser";
    const headful = $("quick-browser-headful").value === "true";
    await post("/api/v1/environments/browsers", {
      browser_id: brId, worker_id: wid, platform: osName,
      kind: osName === "windows" ? "chrome" : "chromium", protocol: "cdp",
      binary_path: $("quick-browser-path").value.trim() || (osName === "windows" ? "C:/Program Files/Google/Chrome/Application/chrome.exe" : "/usr/bin/chromium"),
      version: "130.0", headful,
      labels: headful ? ["interactive", osName] : ["headless", osName],
    }).catch(() => null);
    brIds.push(brId);
  }
  if (usePy || useNode) {
    const rtPayload = {
      profile_id: profileId, worker_id: wid, os: osName, arch: "amd64",
      browser_profiles: brIds, max_concurrency: 4,
      labels: [usePy ? "python" : null, useNode ? "node" : null, osName === "windows" ? "interactive" : "headless"].filter(Boolean),
    };
    if (usePy) {
      rtPayload.python = {
        version: $("quick-py-ver").value.trim() || (osName === "windows" ? "3.11" : "3.10"),
        path: $("quick-py-path").value.trim() || (osName === "windows" ? "C:/ProgramData/Miniconda3/python.exe" : "/usr/bin/python3"),
      };
    }
    if (useNode) {
      rtPayload.node = {
        version: $("quick-node-ver").value.trim() || "20.11",
        path: $("quick-node-path").value.trim() || (osName === "windows" ? "C:/Program Files/nodejs/node.exe" : "/usr/bin/node"),
      };
    }
    await post("/api/v1/environments/runtimes", rtPayload);
  }
  const parts = [
    usePy ? ("Python(Miniconda:" + condaMirror.replace(/^https?:\/\//, "").split("/")[0] + " + pip:" + pipMirror.replace(/^https?:\/\//, "").split("/")[0] + " · " + pyDepsList.length + "个包)") : null,
    useNode ? ("Node.js(Node:" + nodeDistMirror.replace(/^https?:\/\//, "").split("/")[0] + " + npm:" + npmMirror.replace(/^https?:\/\//, "").split("/")[0] + " · " + nodeDepsList.length + "个包)") : null,
    useBr ? "Browser" : null,
  ].filter(Boolean);
  $("quick-env-status").textContent = "✅ 已为节点 " + wid + " 一键配置并保存 [" + parts.join(" + ") + "] 环境 (" + profileId + ")";
  await loadEnvironments();
  return { profileId, parts };
}

async function runQuickEnvEphemeralTestNow() {
  const wid = ($("quick-env-worker").value || "").trim();
  if (!wid) throw new Error("请先在第 ① 步选择目标节点 Worker");
  const opt = (cache.installOptions || []).find((o) => o.worker_id === wid) || (cache.installOptions || [])[0];
  if (!opt) throw new Error("请先点击左侧按钮保存该节点的安装目录配置");
  const envName = "quick-verify-" + wid;
  $("quick-env-status").textContent = "正在节点 " + wid + " 创建并验证隔离环境 " + envName + "…";
  await executeRuntimeEnvLifecycleNow("CREATE_VERIFY", opt.option_id, envName);
  $("quick-env-status").textContent = "验证通过，正在自动清理删除隔离环境 " + envName + "（保护原生环境）…";
  const cleaned = await executeRuntimeEnvLifecycleNow("CLEANUP_REMOVE", opt.option_id, envName);
  $("quick-env-status").textContent = "✅ 节点 " + wid + " 隔离环境创建验证并自动删除清理完成 (Run " + short(cleaned.run_id || "", 14) + ")";
  return cleaned;
}

function parseCsvLabels(text) {
  return String(text || "").split(",").map((s) => s.trim()).filter(Boolean);
}

function clearRuntimeDetail() {
  ++runtimeDetailEpoch;
  $("runtime-detail").hidden = true;
  $("runtime-detail-title").textContent = "Runtime 详情";
  $("runtime-detail-status").textContent = "";
  $("runtime-detail-table").tBodies[0].textContent = "";
  $("runtime-probes-table").tBodies[0].textContent = "";
}

function formatRuntimeInterpreters(r) {
  const parts = [];
  if (r.python_path) parts.push("Py " + (r.python_version || "-") + " · " + r.python_path);
  if (r.node_path) parts.push("Node " + (r.node_version || "-") + " · " + r.node_path);
  return parts.join(" | ") || "-";
}

async function loadEnvironments(opts = {}) {
  const body = await request("/api/v1/environments?limit=50");
  cache.envBody = body;
  cache.runtimes = body.runtimes || [];
  cache.browsers = body.browsers || [];
  $("runtimes-count").textContent = cache.runtimes.length + " 个 Runtime";
  $("browsers-count").textContent = cache.browsers.length + " 个 Browser";
  selectOptions(
    $("catalog-runtime-id"),
    cache.runtimes.filter((r) => r.enabled).map((r) => [r.profile_id, r.profile_id + " (" + r.worker_id + ")"]),
    "选择 Runtime",
  );
  table("browsers", cache.browsers, (b) => {
    const shaCode = document.createElement("code");
    shaCode.textContent = short(b.profile_sha256, 16);
    return [
      b.browser_id, b.worker_id, b.platform + " / " + b.kind,
      b.protocol + " / " + (b.headful ? "headful" : "headless"),
      b.binary_path + " (" + b.version + ")",
      (b.labels || []).join(", ") || "-", shaCode,
    ];
  });
  table("runtimes", cache.runtimes, (r) => {
    const meta = "并发 " + r.max_concurrency +
      ((r.browser_profiles || []).length ? " · 浏览器 " + r.browser_profiles.join(",") : "") +
      ((r.labels || []).length ? " · [" + r.labels.join(",") + "]" : "");
    const probeCell = document.createElement("div"); probeCell.className = "row-actions";
    if (r.last_run_id) {
      probeCell.appendChild(button(short(r.last_run_id, 14), () => loadRun(r.last_run_id), false, "text-button"));
      if (r.last_run_state) probeCell.appendChild(stateNode(r.last_run_state));
      if (r.last_failure_kind) {
        const fk = document.createElement("small"); fk.textContent = r.last_failure_kind; probeCell.appendChild(fk);
      }
    } else {
      const none = document.createElement("span"); none.textContent = "尚未探针验证"; probeCell.appendChild(none);
    }
    const actions = document.createElement("div"); actions.className = "row-actions";
    actions.appendChild(button("详情", () => showRuntimeDetail(r.profile_id), false, "text-button"));
    if (IS_REAL_BROWSER && r.python_path) {
      actions.appendChild(button("📦 依赖包 (pip)", () => openTpPipModal(r.profile_id), false, "secondary-button"));
    }
    if (r.enabled) {
      actions.appendChild(button("探针验证", () => probeRuntimeNow(r.profile_id), true, "text-button"));
    }
    actions.appendChild(button(r.enabled ? "停用" : "启用", () => toggleRuntimeState(r.profile_id, !r.enabled), true, "text-button"));
    return [
      r.profile_id, r.worker_id + " (" + r.os + "/" + r.arch + ")",
      formatRuntimeInterpreters(r), meta, pill(r.status), probeCell, actions,
    ];
  });
  const provisions = body.provisions || [];
  $("provisions-count").textContent = provisions.length + " 条受控构建";
  selectOptions($("provision-runtime"), cache.runtimes.filter((r) => r.enabled).map((r) => [r.profile_id, r.profile_id + " (" + r.worker_id + ")"]), "选择 Runtime");
  table("runtime-provisions", provisions, (p) => [
    p.provisioned_at, p.profile_id + " / " + p.worker_id, p.provision_kind,
    short(p.spec_sha256, 16), p.template_id,
    p.run_id ? button(short(p.run_id, 14), () => loadRun(p.run_id), false, "text-button") : "-",
    p.run_state ? stateNode(p.run_state) : "-",
  ]);
  const diskReports = body.disk_reports || [];
  const installOptions = body.install_options || [];
  cache.diskReports = diskReports;
  cache.installOptions = installOptions;
  $("install-options-count").textContent = installOptions.length + " 条安装配置 · " + diskReports.length + " 台盘位记录";
  table("worker-disk-reports", diskReports, (d) => [
    d.worker_id, d.os,
    (d.disks_json || d.disks || []).map((x) => x.name + (x.preferred ? "(默认)" : "")).join(", ") || "-",
    d.default_root, d.reported_at || "-",
  ]);
  table("runtime-install-options", installOptions, (o) => {
    const stCell = document.createElement("div"); stCell.className = "row-actions";
    stCell.appendChild(pill(o.download_status));
    stCell.appendChild(button("📦 Master缓存并推送", () => stageInstallOptionCacheNow(o.option_id), true, "text-button"));
    return [
      o.created_at, o.worker_id + " (" + o.os + ")", pill(o.source_mode),
      o.source_ref, o.install_root, pill(o.root_source), stCell, o.actor_id,
    ];
  });
  selectOptions(
    $("lifecycle-option-id"),
    installOptions.map((o) => [o.option_id, o.worker_id + " · " + o.install_root + " (" + o.source_mode + ")"]),
    "选择安装配置",
  );
  const lifecycleRuns = body.lifecycle_runs || [];
  table("runtime-env-lifecycles", lifecycleRuns, (l) => {
    const actCell = document.createElement("div"); actCell.className = "row-actions";
    if (l.action_kind === "CREATE_VERIFY") {
      actCell.appendChild(button("填入 Runtime 登记", () => fillRuntimeFormFromLifecycle(l), false, "text-button"));
      actCell.appendChild(button("立即删除清理", () => executeRuntimeEnvLifecycleNow("CLEANUP_REMOVE", l.option_id, l.env_name), true, "text-button"));
    } else {
      const sp = document.createElement("span"); sp.textContent = "已清理"; actCell.appendChild(sp);
    }
    return [
      l.executed_at, l.worker_id + " (" + l.os + ")", pill(l.action_kind),
      l.env_name, l.target_env_path,
      l.run_id ? button(short(l.run_id, 14), () => loadRun(l.run_id), false, "text-button") : "-",
      l.run_state ? stateNode(l.run_state) : "-",
      actCell,
    ];
  });
  renderAllSectionTelemetryCharts();
  if (IS_REAL_BROWSER && !(opts && opts.skipDist) && typeof loadTpDistributedEnvs === "function") loadTpDistributedEnvs().catch(() => null);
  scheduleDashboardUpdate();
  return body;
}

function fillRuntimeFormFromLifecycle(l) {
  if (!l) return;
  $("runtime-worker").value = l.worker_id || "";
  $("runtime-os").value = l.os || "linux";
  syncRuntimeFormByOsOrWorker("os");
  $("runtime-id").value = (l.worker_id || "worker") + "-" + (l.env_name || "env");
  $("runtime-labels").value = "python," + (l.os === "windows" ? "interactive" : "headless") + "," + (l.env_name || "isolated");
  $("runtime-status").textContent = "已从隔离验证环境 [" + l.env_name + "] 自动回填 Runtime 登记表单（目标路径 " + l.target_env_path + "）";
}

const DEFAULT_ONBOARD_DIRS = new Set([
  "", "/home/crawler-platform-worker", "C:/ProgramData/CrawlerPlatform/worker", "C:\\ProgramData\\CrawlerPlatform\\worker", "C:/CrawlerWorker",
]);
const DEFAULT_ONBOARD_HOSTS = new Set(["", "192.168.1.101", "192.168.1.102"]);

function buildClientSideOnboardGuide(workerId, osName, arch, hostLabel, installDir, certSha) {
  const wid = (workerId || (osName === "windows" ? "worker-win-01" : "worker-linux-01")).trim();
  const host = (hostLabel || (osName === "windows" ? "192.168.1.102" : "192.168.1.101")).trim();
  const dir = (installDir || (osName === "windows" ? "C:/ProgramData/CrawlerPlatform/worker" : "/home/crawler-platform-worker")).trim();
  const runCmd = osName === "windows" ? "python.exe bootstrap_worker.py" : "python3 bootstrap_worker.py";
  const masterHostHint = (typeof window !== "undefined" && window.location && window.location.hostname) ? window.location.hostname : "<Master_IP>";
  return [
    "# === Worker 两步极简接入流程 (" + wid + " · " + osName + "/" + arch + ") ===",
    "# 第一步：在左侧点击「🔌 ① Master 测试连接 Worker」，确认 Master (" + masterHostHint + ") 能访问到 " + host,
    "# 第二步：点击「📦 ② 生成并下载 Worker 接入代码包 (.zip)」，把 worker-bootstrap-" + wid + ".zip 放到目标 Worker (" + dir + ") 解压并运行：",
    "",
    osName === "windows"
      ? ("Expand-Archive -Path worker-bootstrap-" + wid + ".zip -DestinationPath " + dir + " -Force; cd " + dir)
      : ("unzip -o worker-bootstrap-" + wid + ".zip -d " + dir + " && cd " + dir),
    runCmd,
    "",
    osName === "windows"
      ? ("# 运行完成后自动唤醒服务 (CrawlerPlatformWorker / CrawlerWorkerAgent) 并输出 WORKER_CONNECTED_TO_MASTER_OK 连上主控 (" + masterHostHint + ":443)！")
      : ("# 运行完成后自动唤醒服务 (crawler-platform-worker.service) 并输出 WORKER_CONNECTED_TO_MASTER_OK 连上主控 (" + masterHostHint + ":443)！"),
  ].join("\n");
}

function syncWorkerOnboardFormByOs(source) {
  if (!$("onboard-worker-os")) return;
  let osName = ($("onboard-worker-os").value || "linux").trim();
  const wid = ($("onboard-worker-id").value || "").trim();
  if (source === "id" && wid) {
    if (wid.toLowerCase().includes("win")) {
      osName = "windows";
      $("onboard-worker-os").value = "windows";
    } else if (wid.toLowerCase().includes("linux")) {
      osName = "linux";
      $("onboard-worker-os").value = "linux";
    }
  }
  const curDir = ($("onboard-install-dir").value || "").trim();
  const curHost = ($("onboard-host-label").value || "").trim();
  if (osName === "windows") {
    if (DEFAULT_ONBOARD_DIRS.has(curDir)) $("onboard-install-dir").value = "C:/ProgramData/CrawlerPlatform/worker";
    if (DEFAULT_ONBOARD_HOSTS.has(curHost)) $("onboard-host-label").value = "192.168.1.102";
    if ($("onboard-probe-port") && (source === "os" || source === "id" || $("onboard-probe-port").value === "22")) {
      $("onboard-probe-port").value = "5985";
    }
    $("onboard-worker-id").placeholder = "例如 worker-win-01";
    if ($("onboard-guide-meta")) $("onboard-guide-meta").textContent = "WINDOWS · BOOTSTRAP.PY";
  } else {
    if (DEFAULT_ONBOARD_DIRS.has(curDir)) $("onboard-install-dir").value = "/home/crawler-platform-worker";
    if (DEFAULT_ONBOARD_HOSTS.has(curHost)) $("onboard-host-label").value = "192.168.1.101";
    if ($("onboard-probe-port") && (source === "os" || source === "id" || $("onboard-probe-port").value === "5985")) {
      $("onboard-probe-port").value = "22";
    }
    $("onboard-worker-id").placeholder = "例如 worker-linux-01";
    if ($("onboard-guide-meta")) $("onboard-guide-meta").textContent = "LINUX · BOOTSTRAP.PY";
  }
  if ($("onboard-guide-preview")) {
    $("onboard-guide-preview").textContent = buildClientSideOnboardGuide(
      wid, osName, ($("onboard-worker-arch").value || "amd64"),
      $("onboard-host-label").value.trim(), $("onboard-install-dir").value.trim(),
      $("onboard-cert-sha256").value.trim(),
    );
  }
}

async function probeWorkerConnectivityNow() {
  const workerId = ($("onboard-worker-id").value || "").trim();
  const osName = ($("onboard-worker-os").value || "linux").trim();
  const workerHost = ($("onboard-host-label").value || "").trim();
  const probePort = Number(($("onboard-probe-port") && $("onboard-probe-port").value) || (osName === "windows" ? "5985" : "22"));
  if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/.test(workerId)) throw new Error("请输入合法的节点 worker_id");
  if (!workerHost) throw new Error("请填写目标 Worker IP 或主机地址");
  $("onboard-worker-status").textContent = "Master 正在测试连接目标 Worker " + workerHost + ":" + probePort + "…";
  const res = await post("/api/v1/workers/probe-connectivity", {
    worker_id: workerId, worker_host: workerHost, probe_port: probePort, os: osName,
  });
  if (res.reachable) {
    $("onboard-worker-status").textContent = "✅ Master ➔ Worker (" + res.worker_host + ":" + res.probe_port + ") 连通正常！延迟 " + res.latency_ms + " ms · 现在可点击「📦 ② 生成并下载 Worker 接入代码包」";
  } else {
    $("onboard-worker-status").textContent = "❌ Master 无法访问 " + res.worker_host + ":" + res.probe_port + " (" + (res.error_detail || "UNREACHABLE") + ") · 请检查 IP/端口";
  }
  return res;
}

async function registerNewWorkerNow() {
  const workerId = ($("onboard-worker-id").value || "").trim();
  const osName = ($("onboard-worker-os").value || "linux").trim();
  const arch = ($("onboard-worker-arch").value || "amd64").trim();
  const hostLabel = ($("onboard-host-label").value || "").trim();
  const probePort = Number(($("onboard-probe-port") && $("onboard-probe-port").value) || (osName === "windows" ? "5985" : "22"));
  const installDir = ($("onboard-install-dir").value || "").trim();
  const certSha = ($("onboard-cert-sha256").value || "").trim().toLowerCase();
  const validityDays = Number($("onboard-cert-days").value === "" ? "90" : $("onboard-cert-days").value);
  if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/.test(workerId)) throw new Error("请输入合法的新节点 worker_id");
  if (!hostLabel || !installDir) throw new Error("请填写节点主机标识与安装目录");
  $("onboard-worker-status").textContent = "正在生成 Worker 专属接入代码包 " + workerId + "…";
  const payload = {
    worker_id: workerId, os: osName, arch, worker_host: hostLabel,
    probe_port: probePort, install_dir: installDir, validity_days: validityDays,
  };
  if (/^[0-9a-f]{64}$/.test(certSha)) payload.certificate_sha256 = certSha;
  const created = await post("/api/v1/workers/bootstrap-package", payload);
  if (created.certificate_sha256 && $("onboard-cert-sha256")) {
    $("onboard-cert-sha256").value = created.certificate_sha256;
  }
  if (created.bootstrap_script && $("onboard-guide-preview")) {
    $("onboard-guide-preview").textContent = created.bootstrap_script;
  }
  if (created.package_zip_base64 && typeof document !== "undefined" && document.createElement) {
    try {
      const a = document.createElement("a");
      a.href = "data:application/zip;base64," + created.package_zip_base64;
      a.download = created.package_filename || ("worker-bootstrap-" + created.worker_id + ".zip");
      if (document.body && document.body.appendChild) {
        document.body.appendChild(a);
        if (typeof a.click === "function") a.click();
        a.remove();
      }
    } catch (_err) {
      // ignore download trigger failure in headless/mock DOM
    }
  }
  $("onboard-worker-status").textContent = "✅ 已生成全新裸机全自动装机包 " + created.package_filename + " (" + created.package_bytes + " B · SHA256 " + short(created.package_sha256, 12) + ") · 运行 " + created.run_command + " 自动初始化 7 大目录/配置/服务并上报首次硬件遥测";
  await Promise.all([loadWorkers(), loadSettings()]);
  if (created.bootstrap_script && $("onboard-guide-preview")) {
    $("onboard-guide-preview").textContent = created.bootstrap_script;
  }
  return created;
}

async function collectWorkerTelemetryNow(workerId) {
  if ($("worker-state-status")) $("worker-state-status").textContent = "正在采集节点 " + workerId + " 实时磁盘/内存/CPU/网速…";
  showToast("⏳ 正在实时采集节点 " + workerId + " 硬件遥测数据…");
  const tel = await post("/api/v1/workers/" + segment(workerId) + "/telemetry/collect", {});
  const msg = "⚡ 已实时采集 " + tel.worker_id + "：CPU " + Number(tel.cpu_percent).toFixed(1) + "% · 内存 " + Number(tel.mem_percent).toFixed(1) + "% · 磁盘 " + Number(tel.disk_percent).toFixed(1) + "% · ↓" + tel.net_rx_kbps + "/↑" + tel.net_tx_kbps + " KB/s";
  if ($("worker-state-status")) {
    $("worker-state-status").textContent = msg;
  }
  await loadWorkers();
  showToast(msg);
  return tel;
}

async function collectAllWorkersTelemetryNow() {
  const list = (cache.workersOverview && cache.workersOverview.length) ? cache.workersOverview : (cache.workers || []);
  if (!list.length) throw new Error("当前没有已注册 Worker 节点");
  if ($("worker-state-status")) $("worker-state-status").textContent = "正在批量采集 " + list.length + " 台节点实时硬件遥测…";
  let cnt = 0;
  for (const w of list) {
    await post("/api/v1/workers/" + segment(w.worker_id) + "/telemetry/collect", {});
    cnt += 1;
  }
  if ($("worker-state-status")) $("worker-state-status").textContent = "已批量采集 " + cnt + " 台节点实时 CPU / 内存 / 磁盘 / 上下行网速指标";
  await loadWorkers();
  return { collected: cnt };
}

async function maintainWorkerJournalNow(workerId) {
  if ($("worker-state-status")) $("worker-state-status").textContent = "正在维护节点 " + workerId + " 本地 64 条账本水线…";
  const res = await post("/api/v1/workers/" + segment(workerId) + "/journal-maintenance", {
    note: "webui-journal-watermark-maintenance",
  });
  if ($("worker-state-status")) {
    $("worker-state-status").textContent = "节点 " + workerId + " 账本水线已归零 (" + res.journal_used + "/" + res.journal_limit + " · " + res.journal_status + ")";
  }
  await loadWorkers();
  return res;
}

async function maintainAllWorkersJournalsNow() {
  const list = (cache.workersOverview && cache.workersOverview.length) ? cache.workersOverview : (cache.workers || []);
  if (!list.length) throw new Error("当前没有已注册 Worker 节点");
  if ($("worker-state-status")) $("worker-state-status").textContent = "正在批量维护 " + list.length + " 台节点 64 条账本水线…";
  let cnt = 0;
  for (const w of list) {
    await post("/api/v1/workers/" + segment(w.worker_id) + "/journal-maintenance", {
      note: "webui-batch-journal-watermark-maintenance",
    });
    cnt += 1;
  }
  if ($("worker-state-status")) $("worker-state-status").textContent = "已批量维护 " + cnt + " 台节点 64 条账本水线 (0/64 HEALTHY)";
  await loadWorkers();
  return { maintained: cnt };
}

async function renewAllActiveDeploymentsNow() {
  if ($("upload-status")) $("upload-status").textContent = "正在续签全部在线节点活跃项目版本 24h 部署租约…";
  const res = await post("/api/v1/deployments/renew-active", {
    ttl_seconds: 86400,
    min_remaining_seconds: 86400,
  });
  if ($("upload-status")) {
    $("upload-status").textContent = "已续签 " + res.renewed_count + " / " + res.checked_count + " 项跨节点 24h 部署授权回执";
  }
  await Promise.all([loadProjects(), loadWorkers()]);
  return res;
}

function syncCatalogTemplateFormByRuntime() {
  const rtId = ($("catalog-runtime-id").value || "").trim();
  if (!rtId) return;
  const rt = (cache.runtimes || []).find((r) => r.profile_id === rtId);
  if (!rt) return;
  $("catalog-template-id").placeholder = "例如 tpl-spider-" + rt.worker_id;
  if (!$("catalog-version-id").value.trim()) {
    const matchTpl = (cache.templates || []).find((t) => (t.worker_ids || []).includes(rt.worker_id) && String(t.project_version_id || "").includes("@"));
    if (matchTpl) $("catalog-version-id").value = matchTpl.project_version_id;
  }
}

const DEFAULT_SCHEDULE_EXPRS = new Set(["", "300", "60", "*/15 * * * *", "0 * * * *", "2026-11-06T16:00:00+08:00"]);
function syncScheduleFormByTemplateOrKind(source) {
  if (source === "template") {
    syncScheduleForm();
    const tplId = ($("schedule-template").value || "").trim();
    const tpl = (cache.templates || []).find((t) => t.template_id === tplId);
    if (tpl && Array.isArray(tpl.worker_ids) && tpl.worker_ids.length) {
      $("schedule-worker").value = tpl.worker_ids[0];
    }
    if (tplId) $("schedule-id").placeholder = "例如 " + tplId + "-sched";
  } else if (source === "kind") {
    const kind = ($("schedule-kind").value || "INTERVAL").trim();
    const cur = ($("schedule-expr").value || "").trim();
    if (DEFAULT_SCHEDULE_EXPRS.has(cur) || cur.includes("T")) {
      $("schedule-expr").value = kind === "CRON" ? "*/15 * * * *" : (kind === "ONCE" ? "2026-11-06T16:00:00+08:00" : "300");
    }
  }
}

const DEFAULT_MANAGED_FILE_PATHS = new Set(["", "data/seeds.txt", "runs/latest/output.json"]);
function syncManagedFileFormByNamespace() {
  const ns = ($("managed-file-ns").value || "PROJECT_DATA").trim();
  const curPath = ($("managed-file-path").value || "").trim();
  if (ns === "RUN_OUTPUT") {
    if (DEFAULT_MANAGED_FILE_PATHS.has(curPath)) $("managed-file-path").value = "runs/latest/output.json";
    if (!$("managed-file-run").value.trim()) {
      const okRun = (cache.runs || []).find((r) => r.state === "SUCCEEDED");
      if (okRun) $("managed-file-run").value = okRun.run_id;
    }
  } else {
    if (DEFAULT_MANAGED_FILE_PATHS.has(curPath)) $("managed-file-path").value = "data/seeds.txt";
  }
}

async function provisionRuntimeNow() {
  const profileId = $("provision-runtime").value.trim();
  const kind = ($("provision-kind").value || "VENV_SYNC").trim();
  const spec = $("provision-spec").value;
  if (!profileId) throw new Error("请选择 Runtime");
  if (!String(spec || "").trim()) throw new Error("请输入锁定规范");
  $("provision-status").textContent = "正在下发受控构建…";
  const created = await post("/api/v1/environments/runtimes/" + segment(profileId) + "/provision", {
    provision_kind: kind, lock_spec: spec,
  });
  $("provision-status").textContent = "已下发 " + created.provision_kind + " · Run " + short(created.run_id || "", 16) + " · SHA " + short(created.spec_sha256, 16);
  await Promise.all([loadEnvironments(), loadRuns()]);
  return created;
}

async function queryWorkerDisksNow() {
  const fallbackWorker = ((cache.workers || []).find((w) => w.online) || (cache.workers || [])[0] || {}).worker_id || "";
  const workerId = ($("install-option-worker").value || $("runtime-worker").value || fallbackWorker).trim();
  if (!workerId) throw new Error("请先选择目标 Worker");
  if ($("install-option-worker") && !$("install-option-worker").value) $("install-option-worker").value = workerId;
  $("install-option-status").textContent = "正在查询 Worker " + workerId + " 盘位…";
  const info = await request("/api/v1/environments/workers/" + segment(workerId) + "/disks");
  const names = (info.disks || []).map((d) => d.name);
  $("worker-disks-spec").value = names.join(", ");
  $("install-root-path").value = info.default_root || "";
  $("install-option-status").textContent = "已查询 " + info.worker_id + " (" + info.os + ") · 盘位 [" + names.join(", ") + "] · 默认目录 " + info.default_root;
  return info;
}

async function reportWorkerDisksNow() {
  const fallbackWorker = ((cache.workers || []).find((w) => w.online) || (cache.workers || [])[0] || {}).worker_id || "";
  const workerId = ($("install-option-worker").value || $("runtime-worker").value || fallbackWorker).trim();
  if (!workerId) throw new Error("请先选择目标 Worker");
  const disks = parseCsvLabels($("worker-disks-spec").value);
  const payload = disks.length ? { disks } : {};
  $("install-option-status").textContent = "正在登记 Worker " + workerId + " 盘位…";
  const saved = await post("/api/v1/environments/workers/" + segment(workerId) + "/disks", payload);
  const names = (saved.disks || []).map((d) => d.name);
  $("install-root-path").value = saved.default_root || "";
  $("install-option-status").textContent = "已登记 " + saved.worker_id + " 盘位 [" + names.join(", ") + "] · 默认安装地址 " + saved.default_root;
  await loadEnvironments();
  return saved;
}

async function saveRuntimeInstallOptionNow() {
  const workerId = ($("install-option-worker").value || $("runtime-worker").value || "").trim();
  const sourceMode = ($("install-source-mode").value || "MANUAL_SOURCE").trim();
  const sourceRef = $("install-source-ref").value.trim();
  const installRoot = $("install-root-path").value.trim();
  if (!workerId) throw new Error("请选择目标 Worker");
  if (!sourceRef) throw new Error("请填写安装下载源或 Master 暂存路径");
  const payload = {
    worker_id: workerId,
    source_mode: sourceMode,
    source_ref: sourceRef,
  };
  if (installRoot) payload.install_root = installRoot;
  $("install-option-status").textContent = "正在保存环境安装源与目录配置…";
  const saved = await post("/api/v1/environments/install-options", payload);
  $("install-root-path").value = saved.install_root;
  $("install-option-status").textContent = "已保存 " + saved.worker_id + " [" + saved.source_mode + "] · 目录 " + saved.install_root + " (" + saved.root_source + ") · 状态 " + saved.download_status;
  await loadEnvironments();
  return saved;
}

async function stageInstallOptionCacheNow(optionId) {
  $("install-option-status").textContent = "正在将 Miniconda 环境安装包缓存到 Master 并准备推送…";
  const res = await post("/api/v1/environments/install-options/" + segment(optionId) + "/stage-cache", {});
  $("install-option-status").textContent = "Master 已缓存安装包：" + res.package_name + " (" + res.package_bytes + " B · SHA256 " + short(res.package_sha256, 16) + " · " + res.download_status + ")";
  await loadEnvironments();
  return res;
}

async function executeRuntimeEnvLifecycleNow(actionKind, optOverride, envOverride) {
  const optionId = (optOverride || $("lifecycle-option-id").value || "").trim();
  const envName = (envOverride || $("lifecycle-env-name").value || "").trim();
  if (!optionId) throw new Error("请选择环境安装配置 Option");
  if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(envName)) throw new Error("请输入合法隔离环境名称");
  $("env-lifecycle-status").textContent = "正在下发 " + actionKind + " (" + envName + ")…";
  const res = await post("/api/v1/environments/install-options/" + segment(optionId) + "/lifecycle", {
    action_kind: actionKind,
    env_name: envName,
  });
  $("env-lifecycle-status").textContent = "已下发 " + res.action_kind + " · 目标路径 " + res.target_env_path + " · Run " + short(res.run_id || "", 16);
  await Promise.all([loadEnvironments(), loadRuns()]);
  return res;
}

async function createBrowserProfile() {

  const browserId = $("browser-id").value.trim();
  const workerId = $("browser-worker").value.trim();
  const platform = ($("browser-platform").value || "linux").trim();
  const kind = ($("browser-kind").value || "chromium").trim();
  const protocol = ($("browser-protocol").value || "cdp").trim();
  const binaryPath = ($("browser-binary").value || "/usr/bin/chromium").trim();
  const version = ($("browser-version").value || "130.0").trim();
  const headful = $("browser-headful").value === "true";
  const labels = parseCsvLabels($("browser-labels").value || (headful ? "interactive" : "headless"));
  if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(browserId)) throw new Error("请输入合法 browser_id");
  if (!workerId) throw new Error("请选择 Browser 目标 Worker");
  if (!binaryPath || !version) throw new Error("请填写浏览器路径与版本");
  $("browser-status").textContent = "正在保存 Browser Profile…";
  const created = await post("/api/v1/environments/browsers", {
    browser_id: browserId, worker_id: workerId, platform, kind, protocol,
    binary_path: binaryPath, version, headful, labels,
  });
  $("browser-status").textContent = "已保存 Browser " + created.browser_id + " · SHA " + short(created.profile_sha256, 16);
  await loadEnvironments();
  return created;
}

async function createRuntimeProfile() {
  const profileId = $("runtime-id").value.trim();
  const workerId = $("runtime-worker").value.trim();
  const osName = ($("runtime-os").value || "linux").trim();
  const arch = ($("runtime-arch").value || "amd64").trim();
  const pyVer = $("runtime-py-ver").value.trim();
  const pyPath = $("runtime-py-path").value.trim();
  const nodeVer = $("runtime-node-ver").value.trim();
  const nodePath = $("runtime-node-path").value.trim();
  const browsers = parseCsvLabels($("runtime-browsers").value);
  const labels = parseCsvLabels($("runtime-labels").value || "python");
  const concurrency = Number($("runtime-concurrency").value === "" ? "4" : $("runtime-concurrency").value);
  if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(profileId)) throw new Error("请输入合法 profile_id");
  if (!workerId) throw new Error("请选择 Runtime 目标 Worker");
  if ((!pyVer || !pyPath) && (!nodeVer || !nodePath)) throw new Error("请至少填写 Python 或 Node 的版本与路径");
  if (!Number.isInteger(concurrency) || concurrency < 1 || concurrency > 100) throw new Error("最大并发须为 1～100 整数");
  const payload = {
    profile_id: profileId, worker_id: workerId, os: osName, arch,
    browser_profiles: browsers, max_concurrency: concurrency, labels, enabled: true,
  };
  if (pyVer && pyPath) payload.python = { version: pyVer, path: pyPath };
  if (nodeVer && nodePath) payload.node = { version: nodeVer, path: nodePath };
  $("runtime-status").textContent = "正在保存 Runtime Profile…";
  const created = await post("/api/v1/environments/runtimes", payload);
  $("runtime-status").textContent = "已保存 Runtime " + created.profile_id + " · 状态 " + created.status + " · SHA " + short(created.profile_sha256, 16);
  await loadEnvironments();
  return created;
}

async function toggleRuntimeState(profileId, enabled) {
  $("runtime-status").textContent = "正在更新 Runtime 状态…";
  const updated = await post("/api/v1/environments/runtimes/" + segment(profileId) + "/state", { enabled: !!enabled });
  $("runtime-status").textContent = "Runtime " + updated.profile_id + " 已切换为 " + updated.status;
  await loadEnvironments();
  if (!$("runtime-detail").hidden && $("runtime-detail-title").dataset.profileId === profileId) {
    await showRuntimeDetail(profileId);
  }
  return updated;
}

async function probeRuntimeNow(profileId) {
  $("runtime-status").textContent = "正在向目标 Worker 发起探针验证 " + profileId + "…";
  const receipt = await post("/api/v1/environments/runtimes/" + segment(profileId) + "/probe", {});
  $("runtime-status").textContent = "Runtime " + profileId + " 已派发探针 Run " + short(receipt.run_id || "", 20) + " (模板 " + receipt.template_id + ")";
  await Promise.all([loadEnvironments(), loadRuns()]);
  if (!$("runtime-detail").hidden && $("runtime-detail-title").dataset.profileId === profileId) {
    await showRuntimeDetail(profileId);
  }
  return receipt;
}

async function showRuntimeDetail(profileId) {
  const epoch = ++runtimeDetailEpoch;
  $("runtime-detail").hidden = false;
  $("runtime-detail-title").textContent = "Runtime 详情 · " + profileId;
  $("runtime-detail-title").dataset.profileId = profileId;
  $("runtime-detail-status").textContent = "正在加载 Runtime 详情…";
  $("runtime-detail-table").tBodies[0].textContent = "";
  $("runtime-probes-table").tBodies[0].textContent = "";
  try {
    const body = await request("/api/v1/environments/runtimes/" + segment(profileId));
    if (epoch !== runtimeDetailEpoch) return;
    if (!body || body.profile_id !== profileId || !Array.isArray(body.probes)) {
      throw new Error("Runtime 详情响应与所选 profile_id 不匹配");
    }
    const tbody = $("runtime-detail-table").tBodies[0]; tbody.textContent = "";
    for (const key of ["profile_id", "worker_id", "os", "arch", "python_version", "python_path",
      "requirements_hash", "node_version", "node_path", "lock_hash", "max_concurrency",
      "profile_sha256", "status", "probe_count", "created_by", "created_at"]) {
      if (body[key] !== null && body[key] !== undefined) cellRow(tbody, [key, body[key]]);
    }
    cellRow(tbody, ["browser_profiles", (body.browser_profiles || []).join(", ") || "-"]);
    cellRow(tbody, ["labels", (body.labels || []).join(", ") || "-"]);
    table("runtime-probes-table", body.probes, (p) => [
      p.probed_at, p.template_id, p.worker_id,
      p.run_id ? button(short(p.run_id, 18), () => loadRun(p.run_id), false, "text-button") : "-",
      p.run_state ? stateNode(p.run_state) : "-",
      (p.exit_code !== null && p.exit_code !== undefined ? "exit=" + p.exit_code : "") +
        (p.failure_kind ? (p.exit_code !== null && p.exit_code !== undefined ? " · " : "") + p.failure_kind : "") || "-",
    ]);
    $("runtime-detail-status").textContent = "状态 " + body.status + " · 共 " + body.probes.length + " 条探针验证记录";
  } catch (error) {
    if (epoch !== runtimeDetailEpoch) return;
    $("runtime-detail-table").tBodies[0].textContent = "";
    $("runtime-probes-table").tBodies[0].textContent = "";
    $("runtime-detail-status").textContent = "加载失败：" + error.message;
    throw error;
  }
}

function formatScheduleRule(s) {
  if (s.trigger_kind === "INTERVAL") return "INTERVAL · " + s.interval_seconds + "s (" + (s.timezone || "UTC") + ")";
  if (s.trigger_kind === "CRON") return "CRON · " + s.cron_expr + " (" + (s.timezone || "UTC") + ")";
  if (s.trigger_kind === "ONCE") return "ONCE · " + formatMasterTime(s.once_at || "-") + " (" + (s.timezone || "UTC") + ")";
  return s.trigger_kind || "-";
}

function clearScheduleDetail() {
  ++scheduleDetailEpoch;
  $("schedule-detail").hidden = true;
  $("schedule-detail-title").textContent = "计划详情";
  $("schedule-detail-status").textContent = "";
  $("schedule-detail-table").tBodies[0].textContent = "";
  $("schedule-triggers-table").tBodies[0].textContent = "";
}

async function loadSchedules(opts = {}) {
  const body = await request("/api/v1/schedules?limit=50");
  cache.schedules = body.schedules || [];
  $("schedules-count").textContent = cache.schedules.length + " 个计划";
  table("schedules", cache.schedules, (s) => {
    const tpl = document.createElement("span");
    tpl.textContent = s.template_id + " · " + short(s.project_version_id, 20);
    const policy = (s.overlap_policy || "SKIP") + " / 重试 " + (s.max_retries ?? 0);
    const lastCell = document.createElement("div"); lastCell.className = "row-actions";
    if (s.last_run_id) {
      lastCell.appendChild(button(short(s.last_run_id, 14), () => loadRun(s.last_run_id), false, "text-button"));
      if (s.last_run_state) lastCell.appendChild(stateNode(s.last_run_state));
    } else if (s.last_outcome === "SKIPPED_OVERLAP") {
      lastCell.appendChild(stateNode("SKIPPED_OVERLAP"));
    } else {
      const none = document.createElement("span"); none.textContent = "尚未触发"; lastCell.appendChild(none);
    }
    const actions = document.createElement("div"); actions.className = "row-actions";
    actions.appendChild(button("详情", () => showScheduleDetail(s.schedule_id), false, "text-button"));
    if (s.status !== "COMPLETED") {
      actions.appendChild(button("立即触发", () => triggerScheduleNow(s.schedule_id), true, "text-button"));
      actions.appendChild(button(s.enabled ? "暂停" : "启用", () => toggleScheduleState(s.schedule_id, !s.enabled), true, "text-button"));
    }
    return [s.schedule_id, tpl, s.worker_id, formatScheduleRule(s), policy, pill(s.status),
      s.next_run_at || "-", lastCell, actions];
  });
  if (!(opts && opts.skipExtras)) {
    await loadWorkflows().catch(() => null);
    await loadUnattendedPatrol().catch(() => null);
  }
  renderAllSectionTelemetryCharts();
  scheduleDashboardUpdate();
  return cache.schedules;
}

async function createSchedule() {
  const scheduleId = $("schedule-id").value.trim();
  const templateId = $("schedule-template").value.trim();
  const workerId = $("schedule-worker").value.trim();
  const kind = ($("schedule-kind").value || "INTERVAL").trim();
  const expr = $("schedule-expr").value.trim();
  const timezone = ($("schedule-timezone").value || "Asia/Shanghai").trim();
  const overlap = ($("schedule-overlap").value || "SKIP").trim();
  const retries = Number($("schedule-retries").value === "" ? "0" : $("schedule-retries").value);
  if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(scheduleId)) throw new Error("请输入合法 schedule_id");
  if (!templateId || !workerId) throw new Error("请选择任务模板和目标 Worker");
  if (!Number.isInteger(retries) || retries < 0 || retries > 10) throw new Error("最大重试须为 0～10 的整数");
  const payload = {
    schedule_id: scheduleId, template_id: templateId, worker_id: workerId,
    trigger_kind: kind, timezone, overlap_policy: overlap, max_retries: retries, enabled: true,
  };
  if (kind === "INTERVAL") {
    const secs = Number(expr);
    if (!Number.isInteger(secs) || secs < 10 || secs > 604800) throw new Error("固定间隔须为 10～604800 秒整数");
    payload.interval_seconds = secs;
  } else if (kind === "CRON") {
    if (expr.length < 9 || expr.length > 128 || expr.split(/\s+/).length !== 5) throw new Error("请输入 5 段标准 Cron 表达式");
    payload.cron_expr = expr;
  } else if (kind === "ONCE") {
    if (!expr) throw new Error("请输入一次性执行 ISO 时间");
    payload.once_at = expr;
  } else {
    throw new Error("不支持的触发类型");
  }
  $("schedule-status").textContent = "正在保存调度计划…";
  const created = await post("/api/v1/schedules", payload);
  $("schedule-status").textContent = "已保存计划 " + created.schedule_id + " · 状态 " + created.status + " · 下次 " + formatMasterTime(created.next_run_at || "-");
  await loadSchedules();
  return created;
}

async function toggleScheduleState(scheduleId, enabled) {
  $("schedule-status").textContent = "正在更新计划状态…";
  const updated = await post("/api/v1/schedules/" + segment(scheduleId) + "/state", { enabled: !!enabled });
  $("schedule-status").textContent = "计划 " + updated.schedule_id + " 已切换为 " + updated.status;
  await loadSchedules();
  if (!$("schedule-detail").hidden && $("schedule-detail-title").dataset.scheduleId === scheduleId) {
    await showScheduleDetail(scheduleId);
  }
  return updated;
}

async function triggerScheduleNow(scheduleId) {
  $("schedule-status").textContent = "正在触发调度计划 " + scheduleId + "…";
  const receipt = await post("/api/v1/schedules/" + segment(scheduleId) + "/trigger", { source: "MANUAL" });
  if (receipt.outcome === "SKIPPED_OVERLAP") {
    $("schedule-status").textContent = "计划 " + scheduleId + " 跳过重叠触发 (SKIPPED_OVERLAP) · 活动 Run " + short(receipt.active_run_id || "", 20);
  } else {
    $("schedule-status").textContent = "计划 " + scheduleId + " 已触发 Run " + short(receipt.run_id || "", 20);
  }
  await Promise.all([loadSchedules(), loadRuns()]);
  if (!$("schedule-detail").hidden && $("schedule-detail-title").dataset.scheduleId === scheduleId) {
    await showScheduleDetail(scheduleId);
  }
  return receipt;
}

async function showScheduleDetail(scheduleId) {
  const epoch = ++scheduleDetailEpoch;
  $("schedule-detail").hidden = false;
  $("schedule-detail-title").textContent = "计划详情 · " + scheduleId;
  $("schedule-detail-title").dataset.scheduleId = scheduleId;
  $("schedule-detail-status").textContent = "正在加载计划详情…";
  $("schedule-detail-table").tBodies[0].textContent = "";
  $("schedule-triggers-table").tBodies[0].textContent = "";
  try {
    const body = await request("/api/v1/schedules/" + segment(scheduleId));
    if (epoch !== scheduleDetailEpoch) return;
    if (!body || body.schedule_id !== scheduleId || !Array.isArray(body.triggers)) {
      throw new Error("计划详情响应与所选 schedule_id 不匹配");
    }
    const tbody = $("schedule-detail-table").tBodies[0]; tbody.textContent = "";
    for (const key of ["schedule_id", "template_id", "project_version_id", "worker_id",
      "trigger_kind", "cron_expr", "interval_seconds", "once_at", "timezone",
      "overlap_policy", "max_retries", "status", "next_run_at", "trigger_count", "created_by", "created_at"]) {
      if (body[key] !== null && body[key] !== undefined) cellRow(tbody, [key, body[key]]);
    }
    table("schedule-triggers-table", body.triggers, (t) => [
      t.triggered_at, t.trigger_source, stateNode(t.outcome), t.scheduled_for,
      t.run_id ? button(short(t.run_id, 18), () => loadRun(t.run_id), false, "text-button") : "-",
      t.run_state ? stateNode(t.run_state) : "-",
    ]);
    renderScheduleFlowDiagram(body);
    $("schedule-detail-status").textContent = "状态 " + body.status + " · 共 " + body.triggers.length + " 条最近触发记录";
  } catch (error) {
    if (epoch !== scheduleDetailEpoch) return;
    $("schedule-detail-table").tBodies[0].textContent = "";
    $("schedule-triggers-table").tBodies[0].textContent = "";
    $("schedule-detail-status").textContent = "加载失败：" + error.message;
    throw error;
  }
}

function renderScheduleFlowDiagram(body) {
  const wrap = $("schedule-flow-diagram");
  if (!wrap || !body) return;
  wrap.textContent = "";
  const latestTrig = Array.isArray(body.triggers) && body.triggers.length ? body.triggers[0] : null;
  const steps = [
    {
      idx: "STEP 1 · 定时触发器",
      state: body.status || "ACTIVE",
      title: body.trigger_kind === "INTERVAL" ? ("每 " + body.interval_seconds + " 秒自动触发") : (body.trigger_kind === "CRON" ? ("Cron 定时: " + body.cron_expr) : "单次定时触发"),
      meta: "时区: " + (body.timezone || "Asia/Shanghai") + " · 已触发 " + (body.trigger_count ?? 0) + " 次",
    },
    {
      idx: "STEP 2 · 防重门禁",
      state: body.overlap_policy === "SKIP" ? "SUCCEEDED" : "ACTIVE",
      title: body.overlap_policy === "SKIP" ? "SKIP (防重叠跳过)" : "ALLOW (允许并发执行)",
      meta: "失败自动重试上限: " + (body.max_retries ?? 0) + " 次",
    },
    {
      idx: "STEP 3 · 绑定启动模板",
      state: "SUCCEEDED",
      title: body.template_id || "-",
      meta: "项目版本: " + short(body.project_version_id || "-", 24),
    },
    {
      idx: "STEP 4 · 派发目标节点",
      state: "SUCCEEDED",
      title: "节点 " + (body.worker_id || "-"),
      meta: "下次执行: " + formatMasterTime(body.next_run_at || "-"),
    },
    {
      idx: "STEP 5 · 最近执行回执",
      state: latestTrig ? (latestTrig.run_state || latestTrig.outcome || "SUCCEEDED") : "READY",
      title: latestTrig ? ("结果: " + (latestTrig.outcome || "-") + " (" + (latestTrig.run_state || "-") + ")") : "等待首次定时触发",
      meta: latestTrig ? ("触发时间: " + formatMasterTime(latestTrig.triggered_at)) : "到点自动派发",
      runId: latestTrig ? latestTrig.run_id : null,
    },
  ];
  const card = document.createElement("div");
  card.className = "dag-workflow-card";
  const track = document.createElement("div");
  track.className = "dag-steps-track";
  steps.forEach((s, i) => {
    const node = document.createElement("div");
    node.className = "dag-step-node dag-state-" + s.state;
    const top = document.createElement("div");
    top.className = "dag-step-top";
    const badge = document.createElement("span");
    badge.className = "dag-step-idx";
    badge.textContent = s.idx;
    top.appendChild(badge);
    top.appendChild(pill(s.state));
    node.appendChild(top);
    const st = document.createElement("strong");
    st.className = "dag-step-title";
    st.textContent = s.title;
    node.appendChild(st);
    const sm = document.createElement("small");
    sm.className = "dag-step-meta";
    sm.textContent = s.meta;
    node.appendChild(sm);
    if (s.runId) {
      node.appendChild(button("查看本次运行日志 (" + short(s.runId, 10) + ")", () => loadRun(s.runId), false, "text-button"));
    }
    track.appendChild(node);
    if (i < steps.length - 1) {
      const arrowSvg = svgEl("svg", { viewBox: "0 0 38 24", class: "dag-connector-svg", role: "presentation" });
      arrowSvg.appendChild(svgEl("line", { x1: 2, y1: 12, x2: 30, y2: 12, stroke: "#10b981", "stroke-width": "2.2" }));
      arrowSvg.appendChild(svgEl("polygon", { points: "28,7 36,12 28,17", fill: "#10b981" }));
      track.appendChild(arrowSvg);
    }
  });
  card.appendChild(track);
  wrap.appendChild(card);
}

async function loadProjects(opts = {}) {
  const body = await request("/api/v1/projects");
  cache.projects = body.projects || [];
  $("projects-count").textContent = cache.projects.length + " 个项目";
  table("projects", cache.projects, (p) => {
    const openBtn = button(p.project_id, async () => {
      $("project-id").value = p.project_id;
      await loadVersions();
    }, false, "text-button");
    if (!IS_REAL_BROWSER) return [openBtn, p.versions, p.latest];
    const collabs = (cache.tpUsers || []).filter((u) => u.role === "admin" || (u.allowed_projects || []).includes("*") || (u.allowed_projects || []).includes(p.project_id));
    const actWrap = document.createElement("div");
    actWrap.className = "row-actions";
    const cBadge = document.createElement("span");
    cBadge.className = "tp-path-chip";
    cBadge.textContent = "👥 " + collabs.length + " 协作者";
    const ideBtn = button("在线改码", async () => openProjectInTpIde(p.project_id), false, "secondary-button");
    const cBtn = button("协作者设置", async () => openTpCollabModal("project", p.project_id), true, "secondary-button");
    if (cBtn.dataset) cBtn.dataset.admin = "true";
    cBtn.disabled = !isAdminOperator();
    actWrap.appendChild(cBadge);
    actWrap.appendChild(ideBtn);
    actWrap.appendChild(cBtn);
    return [openBtn, p.versions, p.latest, actWrap];
  });
  if (IS_REAL_BROWSER && typeof syncTpIdeProjects === "function") syncTpIdeProjects();
  if (IS_REAL_BROWSER && !(opts && opts.skipCards) && typeof loadTpProjectCards === "function") loadTpProjectCards().catch(() => null);
  scheduleDashboardUpdate(); return cache.projects;
}

function selectOptions(select, rows, label) {
  const previous = select.value; select.textContent = "";
  for (const [value, text] of [["", label], ...rows]) {
    const option = document.createElement("option"); option.value = value; option.textContent = text; select.appendChild(option);
  }
  if (rows.some(([value]) => value === previous)) select.value = previous;
  else if (rows.length === 1) select.value = rows[0][0];
}

async function loadVersions() {
  const projectId = $("project-id").value.trim();
  if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(projectId)) throw new Error("请输入合法 project_id");
  const epoch = ++versionEpoch;
  ++versionDetailEpoch; versionFiles = null;
  clearSourcePreview();
  $("version-detail").hidden = true;
  const [body, workers, templates] = await Promise.all([
    request("/api/v1/projects/" + segment(projectId) + "/versions"), loadWorkers(), loadTemplates(),
  ]);
  if (epoch !== versionEpoch) return;
  for (const timer of deploymentTimers) clearTimeout(timer); deploymentTimers.clear();
  $("versions-count").textContent = (body.versions || []).length + " 个版本";
  const verList = body.versions || [];
  if (!verList.length) {
    const tbody = $("versions").tBodies[0]; tbody.textContent = "";
    const vp = $("versions-pager");
    if (vp) { vp.hidden = true; vp.textContent = ""; }
    const tr = document.createElement("tr"); const td = document.createElement("td");
    td.colSpan = 7; td.className = "empty-state"; td.textContent = "该项目还没有已发布版本"; tr.appendChild(td); tbody.appendChild(tr);
    await loadProjectPointers(projectId).catch(() => null);
    return;
  }
  table("versions", verList, (v) => {
    const worker = document.createElement("select"); worker.className = "worker-select"; worker.setAttribute("aria-label", "部署 Worker");
    const template = document.createElement("select"); template.className = "template-select"; template.setAttribute("aria-label", "运行模板");
    const status = document.createElement("span"); status.className = "op-status"; status.setAttribute("role", "status"); status.textContent = "请选择 Worker";
    const row = { projectId, digest: v.archive_sha256, worker, template, status, epoch, grant: null, busy: false };
    selectOptions(worker, workers.filter((w) => w.online && w.status === "ACTIVE").map((w) => [w.worker_id, w.worker_id]), "选择 Worker");
    const syncTemplates = () => selectOptions(template, templates.filter((t) =>
      t.project_version_id === v.project_version_id && (t.worker_ids || []).includes(worker.value))
      .map((t) => [t.template_id, t.template_id]), "无匹配模板 / 选择模板");
    worker.addEventListener("change", syncTemplates); syncTemplates();
    const deployActions = document.createElement("div"); deployActions.className = "row-actions";
    deployActions.appendChild(button("部署", () => versionOperation(row, () => deployVersion(row)), true));
    deployActions.appendChild(button("详情", () => versionOperation(row, () => showVersionDetail(row, v)), false));
    deployActions.appendChild(button("文件清单", () => versionOperation(row, () => showVersionFiles(row)), false));
    deployActions.appendChild(button("填指针", async () => {
      $("pointer-version-id").value = v.project_version_id;
      $("project-pointer-status").textContent = "已填入版本 " + v.project_version_id + "，可点击保存版本指针";
      revealElementSubTab($("pointer-version-id"));
      showToast("已填入版本指针，可直接点击「保存版本指针」");
    }, false, "text-button"));
    deployActions.appendChild(button("查部署", async () => {
      if (!row.grant) throw new Error("请先提交部署"); await pollDeployment(row, false);
    }, false, "text-button"));
    deployActions.appendChild(button("撤销", async () => {
      if (!row.grant) throw new Error("请先提交部署"); await revokeDeployment(row);
    }, true, "text-button"));
    const digest = document.createElement("code"); digest.textContent = short(v.archive_sha256, 16);
    return [v.project_version_id, digest, worker, template, deployActions,
      button("运行", () => versionOperation(row, () => runTemplate(row)), true), status];
  });
  await loadProjectPointers(projectId).catch(() => null);
}

async function showVersionDetail(row, listed) {
  const epoch = ++versionDetailEpoch;
  const versions = versionEpoch;
  versionFiles = null; $("version-files").hidden = true;
  clearSourcePreview();
  const detail = await request("/api/v1/projects/" + segment(row.projectId) + "/versions/" + row.digest);
  if (epoch !== versionDetailEpoch || versions !== versionEpoch) return;
  const tbody = $("version-detail-table").tBodies[0]; tbody.textContent = "";
  const merged = { ...listed, ...detail };
  for (const key of ["project_version_id", "project_id", "archive_sha256", "archive_bytes",
    "file_count", "total_bytes", "manifest_sha256", "created_by", "created_at"]) {
    if (merged[key] !== null && merged[key] !== undefined) cellRow(tbody, [key, merged[key]]);
  }
  $("version-detail").hidden = false;
}

async function showVersionFiles(row) {
  const epoch = ++versionDetailEpoch;
  const versions = versionEpoch;
  versionFiles = null;
  clearSourcePreview();
  $("version-detail-table").tBodies[0].textContent = "";
  $("version-detail").hidden = false; $("version-files").hidden = false;
  $("version-files-table").tBodies[0].textContent = "";
  $("version-file-filter").value = "";
  $("version-files-status").textContent = "正在校验版本文件…";
  try {
    const body = await request("/api/v1/projects/" + segment(row.projectId) + "/versions/" + row.digest + "/files");
    if (epoch !== versionDetailEpoch || versions !== versionEpoch) return;
    if (!Array.isArray(body.files) || body.files.length > 512 || body.file_count !== body.files.length ||
        body.archive_sha256 !== row.digest || body.project_id !== row.projectId ||
        body.files.some((f) => !f || typeof f.path !== "string" || !f.path ||
          !Number.isSafeInteger(f.size) || f.size < 0 || !/^[a-f0-9]{64}$/.test(f.sha256 || ""))) {
      throw new Error("版本文件清单格式不正确");
    }
    versionFiles = body;
    cellRow($("version-detail-table").tBodies[0], ["project_version_id", body.project_version_id]);
    cellRow($("version-detail-table").tBodies[0], ["manifest_sha256", body.manifest_sha256]);
    renderVersionFiles();
  } catch (error) {
    if (epoch !== versionDetailEpoch || versions !== versionEpoch) return;
    $("version-files-status").textContent = "校验未完成：" + error.message;
    throw error;
  }
}

function renderVersionFiles() {
  if (!versionFiles) return;
  const query = $("version-file-filter").value.trim().toLocaleLowerCase();
  const rows = versionFiles.files.filter((f) => f.path.toLocaleLowerCase().includes(query));
  const listing = versionFiles;
  table("version-files-table", rows, (f) => [button(f.path, () => showSourcePreview(listing, f), false, "text-button"), f.size, f.sha256]);
  $("version-files-status").textContent = "已校验 " + versionFiles.file_count + " 个文件 · 显示 " + rows.length + " 个";
}

function clearSourcePreview() {
  ++sourcePreviewEpoch;
  $("source-preview").hidden = true;
  $("source-preview-title").textContent = "源码预览";
  $("source-preview-status").textContent = "";
  $("source-preview-text").textContent = "";
}

async function showSourcePreview(listing, file) {
  if (listing !== versionFiles) return;
  clearSourcePreview();
  const epoch = sourcePreviewEpoch;
  const detail = versionDetailEpoch;
  $("source-preview").hidden = false;
  $("source-preview-title").textContent = file.path;
  $("source-preview-status").textContent = "正在校验并读取源码…";
  try {
    const body = await request("/api/v1/projects/" + segment(listing.project_id) + "/versions/" + listing.archive_sha256 +
      "/file?path=" + segment(file.path));
    if (epoch !== sourcePreviewEpoch || detail !== versionDetailEpoch || listing !== versionFiles) return;
    if (body.project_id !== listing.project_id || body.archive_sha256 !== listing.archive_sha256 ||
        body.path !== file.path || body.sha256 !== file.sha256 || body.size !== file.size ||
        body.encoding !== "utf-8" || typeof body.text !== "string" || body.size > 262144) {
      throw new Error("源码响应与所选版本文件不匹配");
    }
    const bytes = new TextEncoder().encode(body.text);
    const hash = await sha256Hex(bytes);
    if (epoch !== sourcePreviewEpoch || detail !== versionDetailEpoch || listing !== versionFiles) return;
    if (bytes.length !== body.size || hash !== file.sha256) throw new Error("源码响应与所选版本文件不匹配");
    $("source-preview-text").textContent = body.text;
    $("source-preview-status").textContent = "只读 · 已校验 SHA-256 · " + body.size + " 字节 · UTF-8";
    $("edit-base-sha").value = listing.archive_sha256;
    $("edit-file-path").value = file.path;
    $("edit-file-content").value = body.text;
  } catch (error) {
    if (epoch !== sourcePreviewEpoch || detail !== versionDetailEpoch || listing !== versionFiles) return;
    $("source-preview-text").textContent = "";
    $("source-preview-status").textContent = "预览失败：" + error.message;
    throw error;
  }
}

async function versionOperation(row, action) {
  if (row.busy) return;
  row.busy = true; row.worker.disabled = true; row.template.disabled = true;
  try { await action(); } catch (error) { fail(error, row.status); }
  finally { row.busy = false; row.worker.disabled = false; row.template.disabled = false; }
}

async function deployVersion(row) {
  if (!row.worker.value) throw new Error("请选择 Worker");
  row.status.textContent = "正在申请部署…";
  const grant = await post("/api/v1/projects/" + segment(row.projectId) + "/versions/" + row.digest + "/deployments",
    { worker_id: row.worker.value, ttl_seconds: 600 });
  row.grant = grant.grant_id; row.polls = 0;
  await pollDeployment(row, true);
}

async function pollDeployment(row, repeat) {
  if (row.epoch !== versionEpoch) return;
  const state = await request("/api/v1/deployments/" + segment(row.grant));
  if (row.epoch !== versionEpoch) return;
  row.status.textContent = state.status === "WORKER_REPORTED_ARCHIVE"
    ? "已部署到 " + (state.worker_id || row.worker.value) : "部署 " + state.status;
  if (["WORKER_REPORTED_ARCHIVE", "REVOKED", "EXPIRED"].includes(state.status)) return;
  if (!repeat) return;
  if (++row.polls >= 40) { row.status.textContent += " · 尚未确认成功，可点查部署"; return; }
  const timer = setTimeout(() => { deploymentTimers.delete(timer); pollDeployment(row, true).catch((error) => fail(error, row.status)); }, 5000);
  deploymentTimers.add(timer);
}

let spConfirmResolver = null;
function resolveSpConfirm(accepted) {
  const modal = $("tp-confirm-modal");
  if (modal) modal.hidden = true;
  const fn = spConfirmResolver;
  spConfirmResolver = null;
  if (typeof fn === "function") fn(Boolean(accepted));
}
function spConfirm(message, opts = {}) {
  const modal = $("tp-confirm-modal");
  if (!IS_REAL_BROWSER || !modal || !$("tp-confirm-ok") || !$("tp-confirm-cancel")) {
    if (typeof window !== "undefined" && typeof window.confirm === "function") {
      return Promise.resolve(Boolean(window.confirm(message)));
    }
    return Promise.resolve(true);
  }
  if (spConfirmResolver) resolveSpConfirm(false);
  if ($("tp-confirm-title")) $("tp-confirm-title").textContent = opts.title || "确认操作";
  if ($("tp-confirm-msg")) $("tp-confirm-msg").textContent = String(message || "");
  $("tp-confirm-ok").textContent = opts.confirmText || "确认";
  $("tp-confirm-cancel").textContent = opts.cancelText || "取消";
  $("tp-confirm-ok").className = opts.danger === false ? "primary-button" : "danger-button";
  modal.hidden = false;
  return new Promise((resolve) => { spConfirmResolver = resolve; });
}
if ($("tp-confirm-ok")) $("tp-confirm-ok").addEventListener("click", () => resolveSpConfirm(true));
if ($("tp-confirm-cancel")) $("tp-confirm-cancel").addEventListener("click", () => resolveSpConfirm(false));
if ($("tp-confirm-close")) $("tp-confirm-close").addEventListener("click", () => resolveSpConfirm(false));
if ($("tp-confirm-modal")) {
  $("tp-confirm-modal").addEventListener("click", (ev) => {
    if (ev && ev.target === $("tp-confirm-modal")) resolveSpConfirm(false);
  });
}

async function revokeDeployment(row) {
  if (!operator()) throw new Error("当前身份没有操作权限");
  if (!(await spConfirm("撤销本次部署授权？不会自动删除 Worker 已安装内容。", { title: "撤销部署授权", confirmText: "确认撤销" }))) return;
  const receipt = await post("/api/v1/deployments/" + segment(row.grant) + "/revoke", {});
  row.status.textContent = "部署已撤销：" + (receipt.status || "REVOKED");
}

async function runTemplate(row) {
  if (!row.worker.value || !row.template.value) throw new Error("请选择当前版本、Worker 对应的预装模板");
  row.status.textContent = "正在创建 Run…";
  const created = await post("/api/v1/runs", { template_id: row.template.value, worker_id: row.worker.value });
  row.status.textContent = "已提交 Run " + short(created.run_id, 20);
  await loadRuns(); await loadRun(created.run_id);
}

async function uploadVersion() {
  const projectId = $("project-id").value.trim(); const file = $("project-zip").files[0];
  if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(projectId)) throw new Error("请输入合法 project_id");
  if (!file || !/\.zip$/i.test(file.name) || file.size < 22 || file.size > 32 * 1024 * 1024) throw new Error("请选择 22 bytes～32 MiB 的 ZIP 包");
  $("upload-status").textContent = "计算 SHA-256…";
  const buffer = await file.arrayBuffer();
  const digest = await sha256Hex(new Uint8Array(buffer));
  $("upload-status").textContent = "上传中…";
  await request("/api/v1/projects/" + segment(projectId) + "/versions", { method: "POST", body: buffer,
    headers: { "x-archive-sha256": digest, "Content-Type": "application/zip" } });
  if (IS_REAL_BROWSER && $("project-auto-deploy") && $("project-auto-deploy").checked) {
    const onlineWorkers = (cache.workers || []).filter((w) => w.online);
    let deployedCnt = 0;
    for (const w of onlineWorkers) {
      try {
        await post("/api/v1/projects/" + segment(projectId) + "/versions/" + digest + "/deployments", {
          worker_id: w.worker_id, ttl_seconds: 86400,
        });
        deployedCnt += 1;
      } catch (_) {}
    }
    $("upload-status").textContent = "MASTER_PUBLISHED · " + short(digest, 16) + " · 已自动分发至 " + deployedCnt + " 台在线节点";
  } else {
    $("upload-status").textContent = "MASTER_PUBLISHED · " + short(digest, 16) + " · 尚未部署 Worker";
  }
  await loadProjects(); await loadVersions();
}

async function loadAudit() {
  const mod = ($("audit-module-filter").value || "ALL").trim();
  const q = $("audit-query-filter").value.trim();
  const qs = ["limit=100", "module=" + segment(mod)];
  if (q) qs.push("q=" + segment(q));
  const legacyReq = IS_REAL_BROWSER
    ? Promise.resolve(null)
    : request("/api/v1/audit?limit=100");
  const unifiedReq = request("/api/v1/audit/unified?" + qs.join("&"))
    .then((data) => ({ ok: true, data }))
    .catch((err) => ({ ok: false, err }));
  const [body, uniRes] = await Promise.all([legacyReq, unifiedReq]);
  if (body) {
    cache.auditEvents = body.events || [];
    table("audit", body.events || [], (e) => [e.occurred_at, e.actor_id, e.action, e.outcome, e.worker_id, e.dispatch_id]);
  }
  if (uniRes && uniRes.ok && uniRes.data && Array.isArray(uniRes.data.events)) {
    const uni = uniRes.data;
    cache.unifiedAuditEvents = uni.events;
    $("audit-unified-count").textContent = uni.events.length + " 条联合审计";
    if ($("audit-export-status") && $("audit-export-status").dataset && $("audit-export-status").dataset.loadErr === "true") {
      $("audit-export-status").textContent = "";
      delete $("audit-export-status").dataset.loadErr;
    }
    table("audit-unified", uni.events, (e) => [
      e.occurred_at, e.module, e.actor_kind || "-", e.actor_id || "-",
      e.action, e.resource_id || "-", pill((e.outcome || "accepted").toUpperCase()), e.worker_id || "-",
    ]);
  } else if (uniRes && !uniRes.ok) {
    const msg = (uniRes.err && uniRes.err.message) ? uniRes.err.message : "审计加载失败";
    if ($("audit-export-status")) {
      $("audit-export-status").textContent = "加载联合审计失败：" + msg;
      if ($("audit-export-status").dataset) $("audit-export-status").dataset.loadErr = "true";
    }
    if (IS_REAL_BROWSER) fail(uniRes.err);
  }
  renderAllSectionTelemetryCharts();
}

function renderLogRunsTable() {
  const q = ($("log-run-filter").value || "").trim().toLowerCase();
  const rows = cache.runs.filter((r) => {
    if (!q) return true;
    const hay = [r.run_id, r.state, r.worker_id, r.project_version_id].map((x) => String(x || "").toLowerCase()).join(" ");
    return hay.includes(q);
  });
  table("log-runs", rows, (r) => [r.run_id, stateNode(r.state), r.worker_id, r.created_at,
    button("查看日志", async () => {
      if (currentPage === "logs") {
        await loadInlineRunLogs(r.run_id);
      } else {
        await loadRun(r.run_id);
      }
    }, false, "text-button")]);
  syncInlineLogsSelector(rows);
}

function renderLogRuns() {
  renderLogRunsTable();
}

function renderRunsTableOnly() {
  const projQuery = ($("filter-project") ? $("filter-project").value : "").trim().toLowerCase();
  const rows = (cache.runs || []).filter((r) =>
    (!$("filter-state").value || r.state === $("filter-state").value) &&
    (!$("filter-worker").value.trim() || String(r.worker_id || "").toLowerCase().includes($("filter-worker").value.trim().toLowerCase())) &&
    (!projQuery || String(r.project_version_id || "").toLowerCase().includes(projQuery) || String(r.run_id || "").toLowerCase().includes(projQuery)));
  const okCnt = rows.filter((r) => r.state === "SUCCEEDED").length;
  const failCnt = rows.filter((r) => r.state === "FAILED" || r.state === "TIMED_OUT" || r.state === "LOST").length;
  const actCnt = rows.filter((r) => ACTIVE_STATES.has(r.state)).length;
  $("runs-count").textContent = "最近 " + (cache.runs || []).length + " 条中显示 " + rows.length + " 条 (成 " + okCnt + " · 败 " + failCnt + " · 活 " + actCnt + ")";
  table("runs", rows, (r) => {
    const spName = String(r.project_version_id || "").split("@")[0] || "unknown";
    const actions = document.createElement("div"); actions.className = "row-actions";
    actions.appendChild(button("详情", () => loadRun(r.run_id), false, "text-button"));
    if (ACTIVE_STATES.has(r.state)) actions.appendChild(button("停止", () => cancelRun(r.run_id), true, "text-button"));
    actions.appendChild(button("📊 采集数据", async () => {
      currentSelectedSpider = spName;
      renderRunsTenWindowsAndSpiderDrilldown();
      if ($("runs-single-spider-card") && $("runs-single-spider-card").scrollIntoView) {
        $("runs-single-spider-card").scrollIntoView({ behavior: "smooth", block: "nearest" });
      }
    }, false, "text-button"));
    return [r.run_id, stateNode(r.state), r.worker_id, r.project_version_id, r.created_at, actions];
  });
}

function renderRuns() {
  renderRunsTableOnly();
  renderRunsTenWindowsAndSpiderDrilldown();
}

async function loadRuns(opts = {}) {
  const body = await request("/api/v1/runs?limit=100");
  cache.runs = body.runs || [];
  if (!IS_REAL_BROWSER || currentPage === "runs") renderRunsTableOnly();
  if (!IS_REAL_BROWSER || currentPage === "logs") renderLogRunsTable();
  scheduleDashboardUpdate();
  if (!IS_REAL_BROWSER || currentPage === "runs") renderRunsTenWindowsAndSpiderDrilldown();
  if (IS_REAL_BROWSER && currentPage === "runs" && !(opts && opts.skipTasks) && typeof loadTpTasksList === "function") loadTpTasksList().catch(() => null);
  if (IS_REAL_BROWSER && (currentPage === "logs" || (currentPage === "settings" && spActiveSettingsSub === "maintenance")) && typeof loadTpTaskLogFiles === "function") {
    loadTpTaskLogFiles().catch(() => null);
  }
  return cache.runs;
}

function renderDetail(detail) {
  selectedRun = detail;
  const metaBody = $("run-meta").tBodies[0];
  metaBody.textContent = "";
  for (const key of ["run_id", "state", "worker_id", "project_version_id", "attempt_id", "dispatch_id",
    "exit_code", "failure_kind", "fencing_generation", "cancel_requested_at", "created_at", "finished_at"]) {
    cellRow(metaBody, [key, detail[key]]);
  }
  $("run-detail").textContent = JSON.stringify(detail, null, 2);
  $("detail-status").textContent = "状态 " + detail.state + (detail.cancel_requested_at && ACTIVE_STATES.has(detail.state)
    ? " · 已请求停止，等待 Worker 终态（不是 CANCELLED）" : "");
  updatePermissions();
}

function resetLogs() {
  for (const stream of ["STDOUT", "STDERR", "EVENT"]) {
    logState[stream] = { after: -1, busy: false, decoder: new TextDecoder("utf-8") };
    $("log-" + stream.toLowerCase()).textContent = "";
    $("log-" + stream.toLowerCase()).dataset.after = "-1";
    $("log-status-" + stream.toLowerCase()).textContent = "";
  }
}

async function loadRun(runId) {
  const epoch = ++detailEpoch;
  const detail = await request("/api/v1/runs/" + segment(runId));
  if (epoch !== detailEpoch) return;
  clearTimeout(cancelTimer); cancelTimer = null;
  renderDetail(detail); resetLogs(); showPage("detail"); $("detail-section").hidden = false;
  if (ACTIVE_STATES.has(detail.state)) {
    await Promise.all([loadTail("STDOUT"), loadTail("STDERR"), loadMore("EVENT")]);
  } else {
    await Promise.all([loadMore("STDOUT"), loadMore("STDERR"), loadMore("EVENT")]);
  }
}

async function refreshDetail() {
  if (!selectedRun || $("detail-section").hidden) return;
  const runId = selectedRun.run_id; const epoch = detailEpoch;
  const detail = await request("/api/v1/runs/" + segment(runId));
  if (epoch !== detailEpoch) return;
  if (detail.attempt_id !== selectedRun.attempt_id) resetLogs();
  renderDetail(detail);
}

async function loadMore(stream) {
  const state = logState[stream];
  if (!selectedRun || !selectedRun.attempt_id || !state || state.busy) return;
  const epoch = detailEpoch; const run = selectedRun;
  state.busy = true; const target = $("log-status-" + stream.toLowerCase()); target.textContent = "加载中…";
  try {
    const body = await request("/api/v1/runs/" + segment(run.run_id) + "/logs?attempt_id=" + segment(run.attempt_id) +
      "&stream=" + stream + "&after=" + state.after + "&limit=16");
    if (epoch !== detailEpoch || state !== logState[stream]) return;
    let next = state.after; const bytes = [];
    for (const record of body.records || []) {
      if (!Number.isSafeInteger(record.seq) || record.seq <= next) throw new Error("日志游标无序，拒绝重复追加");
      next = record.seq;
      bytes.push(Uint8Array.from(atob(record.data_base64), (c) => c.charCodeAt(0)));
    }
    if (body.next_after !== next) throw new Error("日志游标不匹配");
    const size = bytes.reduce((sum, item) => sum + item.length, 0);
    const joined = new Uint8Array(size); let offset = 0;
    for (const item of bytes) { joined.set(item, offset); offset += item.length; }
    const log = $("log-" + stream.toLowerCase());
    const appended = state.decoder.decode(joined, { stream: true });
    const DETAIL_LOG_MAX_CHARS = 2 * 1024 * 1024;
    let nextText = log.textContent + appended;
    if (nextText.length > DETAIL_LOG_MAX_CHARS) {
      nextText = "[INFO] 运行日志较长，详情页已自动保留最新尾部 2MB 输出（完整日志请下载查看）\n"
        + nextText.slice(-(DETAIL_LOG_MAX_CHARS - 256));
    }
    log.textContent = nextText;
    if (ACTIVE_STATES.has(run.state) && bytes.length && typeof log.scrollHeight === "number") {
      log.scrollTop = log.scrollHeight;
    }
    state.after = next; log.dataset.after = String(next);
    target.textContent = bytes.length
      ? ("本页 " + bytes.length + " 块" + (body.has_more ? "（还有更多，可点「最新尾部」直达结尾）" : ""))
      : "暂无更多日志";
    if ($("logs-inline-" + stream.toLowerCase()) && selectedRun && selectedRun.run_id === run.run_id) {
      $("logs-inline-" + stream.toLowerCase()).textContent = log.textContent || ("无 " + stream + " 日志");
      if ($("logs-inline-status-" + stream.toLowerCase())) {
        $("logs-inline-status-" + stream.toLowerCase()).textContent = target.textContent;
      }
    }
  } catch (error) { fail(error, target); }
  finally { state.busy = false; }
}

async function loadTail(stream) {
  const state = logState[stream];
  if (!selectedRun || !selectedRun.attempt_id || !state || state.busy) return;
  const epoch = detailEpoch; const run = selectedRun;
  state.busy = true; const target = $("log-status-" + stream.toLowerCase()); target.textContent = "加载最新尾部…";
  try {
    const body = await request("/api/v1/runs/" + segment(run.run_id) + "/logs?attempt_id=" + segment(run.attempt_id)
      + "&stream=" + stream + "&after=-1&tail=true&limit=16");
    if (epoch !== detailEpoch || state !== logState[stream]) return;
    const recs = body.records || [];
    const bytes = [];
    let next = -1;
    for (const record of recs) {
      if (!Number.isSafeInteger(record.seq) || record.seq <= next) throw new Error("日志游标无序，拒绝重复追加");
      next = record.seq;
      bytes.push(Uint8Array.from(atob(record.data_base64), (c) => c.charCodeAt(0)));
    }
    const size = bytes.reduce((sum, item) => sum + item.length, 0);
    const joined = new Uint8Array(size); let offset = 0;
    for (const item of bytes) { joined.set(item, offset); offset += item.length; }
    state.decoder = new TextDecoder("utf-8");
    const decoded = state.decoder.decode(joined, { stream: false });
    const log = $("log-" + stream.toLowerCase());
    const prefix = body.has_earlier && recs.length
      ? ("[INFO] 已定位至最新尾部日志（seq " + recs[0].seq + ".." + next + "，上方已跳过更早分块）\n")
      : "";
    log.textContent = prefix + decoded;
    if (typeof log.scrollHeight === "number") log.scrollTop = log.scrollHeight;
    state.after = typeof body.next_after === "number" ? body.next_after : next;
    log.dataset.after = String(state.after);
    target.textContent = recs.length
      ? ("最新尾部 " + recs.length + " 块" + (body.has_earlier ? "（已直达结尾）" : ""))
      : "暂无日志";
    if ($("logs-inline-" + stream.toLowerCase()) && selectedRun && selectedRun.run_id === run.run_id) {
      $("logs-inline-" + stream.toLowerCase()).textContent = log.textContent || ("无 " + stream + " 日志");
      if ($("logs-inline-status-" + stream.toLowerCase())) {
        $("logs-inline-status-" + stream.toLowerCase()).textContent = target.textContent;
      }
    }
  } catch (error) { fail(error, target); }
  finally { state.busy = false; }
}

async function cancelRun(runId) {
  if (!operator()) throw new Error("当前身份没有操作权限");
  // The page uses an inline confirmation instead of a blocking dialog so a
  // stuck worker can never freeze the operator console.
  const panel = $("cancel-confirm");
  $("cancel-target").textContent = runId;
  panel.hidden = false;
  $("cancel-confirm-yes").dataset.runId = runId;
  return;
}

async function submitCancel(runId) {
  $("cancel-confirm").hidden = true;
  clearError();
  const receipt = await post("/api/v1/runs/" + segment(runId) + "/cancel", {});
  if (receipt.status !== "CANCEL_REQUESTED") throw new Error("停止回执异常，请刷新 Run 核实");
  await loadRun(runId);
  if (ACTIVE_STATES.has(selectedRun.state)) $("detail-status").textContent = receipt.status + " · 等待 Worker 终态";
  await loadRuns();
  const epoch = detailEpoch; let polls = 0;
  const poll = async () => {
    if (epoch !== detailEpoch || $("detail-section").hidden) return;
    await refreshDetail(); await loadRuns();
    if (epoch !== detailEpoch) return;
    if (!ACTIVE_STATES.has(selectedRun.state)) return;
    if (++polls >= 60) { $("detail-status").textContent += " · 等待超时，取消尚未确认"; return; }
    cancelTimer = setTimeout(() => poll().catch(fail), 2000);
  };
  cancelTimer = setTimeout(() => poll().catch(fail), 1000);
}

async function refresh(action) {
  clearError();
  const actions = { workers: loadWorkers, templates: loadTemplates, runs: loadRuns,
    projects: loadProjects, schedules: loadSchedules, environments: loadEnvironments,
    files: loadManagedFiles, metrics: loadMetrics, alerts: loadAlerts,
    access: loadAccess, settings: loadSettings, audit: loadAudit,
    all: () => {
      if (IS_REAL_BROWSER && role && typeof ensurePageLoaded === "function") {
        const tasks = [
          loadHealth().catch(() => null),
          ensurePageLoaded(currentPage || "dashboard", { force: true }).catch(() => null),
        ];
        if (currentPage === "dashboard" && typeof refreshDashOps === "function") {
          tasks.push(refreshDashOps({ force: true }).catch(() => null));
        }
        return Promise.all(tasks);
      }
      return Promise.all([loadHealth(), loadProjects(), loadWorkers(), loadTemplates(), loadRuns(), loadSchedules(), loadEnvironments(), loadManagedFiles(), loadMetrics(), loadAlerts(), loadAccess(), loadSettings(), loadAudit()]);
    } };
  try { if (actions[action]) await actions[action](); } catch (error) { fail(error); }
}

function applyAutoRefresh() {
  clearInterval(autoTimer); autoTimer = null;
  const liveOn = userEnabledAutoRefresh && $("auto-refresh") && $("auto-refresh").checked;
  if ($("global-live-text")) {
    $("global-live-text").textContent = liveOn ? "⚡ 自动刷新中" : "手动刷新";
  }
  if (liveOn && role) autoTimer = setInterval(async () => {
    if (IS_REAL_BROWSER && typeof document !== "undefined" && document.hidden) return;
    if (refreshBusy) return; refreshBusy = true;
    try {
      const tasks = [loadHealth(), loadRuns(), loadWorkers(), refreshDetail()];
      if (!IS_REAL_BROWSER || currentPage === "metrics" || (currentPage === "dashboard" && tpActiveDashTab === "perf")) {
        tasks.push(loadMetrics());
      }
      if (IS_REAL_BROWSER && currentPage === "dashboard" && typeof refreshDashOps === "function") {
        tasks.push(refreshDashOps({ force: true }));
      }
      if (selectedRun && ACTIVE_STATES.has(selectedRun.state)) {
        tasks.push(loadMore("STDOUT"));
      }
      const pageLoaders = {
        projects: loadProjects, schedules: loadSchedules, environments: loadEnvironments,
        files: loadManagedFiles, alerts: loadAlerts,
        templates: loadTemplates, access: loadAccess,
        audit: loadAudit, settings: loadSettings,
      };
      if (pageLoaders[currentPage]) tasks.push(pageLoaders[currentPage]());
      await Promise.all(tasks);
    }
    catch (error) { fail(error); } finally { refreshBusy = false; }
  }, 10000);
}

function syncIdentityBadges(actorId, roleName) {
  const normActor = (IS_REAL_BROWSER && actorId === "ops-operator") ? "admin" : (actorId || "");
  currentActorId = normActor;
  const hasSession = Boolean(normActor || roleName);
  const initial = (normActor ? String(normActor).trim().charAt(0) : "U").toUpperCase();
  if ($("sidebar-user-name")) $("sidebar-user-name").textContent = normActor || "未登录";
  if ($("sidebar-role-label")) $("sidebar-role-label").textContent = roleName || "等待鉴权";
  if ($("sidebar-avatar")) $("sidebar-avatar").textContent = initial;
  if ($("tp-top-avatar-btn")) $("tp-top-avatar-btn").textContent = initial;
  if ($("tp-prof-username")) $("tp-prof-username").value = normActor || "";
  if ($("sp-prof-display-name")) $("sp-prof-display-name").textContent = hasSession ? (normActor || "admin") : "未登录";
  if ($("sp-prof-avatar")) $("sp-prof-avatar").textContent = hasSession ? String(normActor || "A").slice(0, 1).toUpperCase() : "U";
  if ($("sp-prof-role-pill")) {
    const effRole = roleName || tpRole;
    $("sp-prof-role-pill").textContent = !hasSession
      ? "等待鉴权"
      : ((effRole === "admin" || !effRole) ? "超级管理员" : (effRole === "readonly" ? "只读观察者" : "运维操作员"));
  }
}

function formatDisplayActor(me) {
  const raw = (me && (me.name || me.actor_id)) || "";
  return (IS_REAL_BROWSER && raw === "ops-operator") ? "admin" : raw;
}

$("auth-toggle").addEventListener("click", () => { $("auth-panel").hidden = !$("auth-panel").hidden; });
$("save-token").addEventListener("click", async () => {
  ++authEpoch; ++detailEpoch; ++versionEpoch; ++versionDetailEpoch;
  versionFiles = null; $("version-detail").hidden = true; $("version-files").hidden = true;
  clearSourcePreview();
  clearScheduleDetail();
  clearRuntimeDetail();
  clearManagedFilePreview();
  const epoch = authEpoch;
  bearer = $("token").value.trim(); $("token").value = ""; role = "";
  inflightGetRequests.clear(); pageLoadedAt.clear(); pageLoadPromises.clear();
  pendingKeys.clear(); tablePagination.clear(); selectedRun = null; clearTimeout(cancelTimer);
  for (const timer of deploymentTimers) clearTimeout(timer); deploymentTimers.clear();
  for (const id of ["projects", "versions", "templates", "runs", "log-runs", "schedules", "runtimes", "browsers", "audit", "run-meta", "version-files-table", "version-detail-table", "schedule-detail-table", "schedule-triggers-table", "runtime-detail-table", "runtime-probes-table"])
    if ($(id) && $(id).tBodies) $(id).tBodies[0].textContent = "";
  for (const id of ["metrics-projects", "metrics-workers", "metrics-runs", "alert-rules", "alert-events", "managed-file-quotas", "managed-files", "access-principals", "access-policies"])
    if ($(id) && $(id).tBodies) $(id).tBodies[0].textContent = "";
  for (const id of ["settings-capacity", "settings-certificates", "settings-checkpoints", "settings-releases"])
    if ($(id) && $(id).tBodies) $(id).tBodies[0].textContent = "";
  for (const id of ["workers-overview", "template-catalog", "audit-unified", "runtime-provisions", "credential-rotations"])
    if ($(id) && $(id).tBodies) $(id).tBodies[0].textContent = "";
  for (const id of ["worker-disk-reports", "runtime-install-options", "worker-telemetry-history"])
    if ($(id) && $(id).tBodies) $(id).tBodies[0].textContent = "";
  if ($("runtime-env-lifecycles") && $("runtime-env-lifecycles").tBodies) $("runtime-env-lifecycles").tBodies[0].textContent = "";
  if ($("unattended-patrol-runs") && $("unattended-patrol-runs").tBodies) $("unattended-patrol-runs").tBodies[0].textContent = "";
  for (const id of ["project-pointers", "workflows-table", "workflow-runs-table", "metrics-hourly"])
    if ($(id) && $(id).tBodies) $(id).tBodies[0].textContent = "";
  $("detail-section").hidden = true; $("template-detail").hidden = true;
  $("identity").textContent = "鉴权中…"; clearError(); updatePermissions(); applyAutoRefresh();
  try {
    const me = await request("/api/v1/me"); role = me.role;
    tpRole = me.tp_role || (me.role === "operator" ? "admin" : "readonly");
    syncServerClock(me);
    $("identity").textContent = formatDisplayActor(me) + " (" + tpRole + ")";
    syncIdentityBadges(formatDisplayActor(me), tpRole);
    applyAllowedPathsGuard(me.allowed_paths, tpRole);
    $("auth-panel").hidden = true; updatePermissions(); applyAutoRefresh();
    if (IS_REAL_BROWSER) {
      await ensurePageLoaded(currentPage || "dashboard", { force: true });
    } else {
      await Promise.all([loadHealth(), loadProjects(), loadWorkers(), loadTemplates(), loadRuns(), loadSchedules(), loadEnvironments(), loadManagedFiles(), loadMetrics(), loadAlerts(), loadAccess(), loadSettings(), loadAudit()]);
    }
  } catch (error) {
    if (epoch !== authEpoch) return;
    $("identity").textContent = role ? "鉴权成功，但加载失败" : "鉴权失败"; fail(error);
  }
});
document.querySelectorAll(".nav-item").forEach((node) => node.addEventListener("click", () => {
  if (node.dataset && node.dataset.page) showPage(node.dataset.page);
}));
document.querySelectorAll("button[data-action]").forEach((node) => node.addEventListener("click", async () => {
  if (node.dataset.busy) return;
  const orig = node.textContent;
  node.dataset.busy = "true";
  node.disabled = true;
  node.textContent = "↻ 刷新中…";
  try {
    await refresh(node.dataset.action);
    showToast("数据已同步刷新");
  } finally {
    delete node.dataset.busy;
    node.disabled = false;
    node.textContent = orig;
  }
}));
if ($("theme-toggle") && $("app-shell")) {
  $("theme-toggle").addEventListener("click", () => {
    const shell = $("app-shell");
    const classes = String(shell.className || "").split(" ").filter(Boolean);
    shell.classList.remove("cyber-theme");
    if (classes.includes("light-theme")) {
      shell.classList.remove("light-theme");
      $("theme-toggle").textContent = "🌙";
      showToast("已切换为深色外观 (Dark)");
    } else {
      shell.classList.add("light-theme");
      $("theme-toggle").textContent = "☀";
      showToast("已切换为浅色外观 (Light)");
    }
  });
}
for (const [cardId, targetPage] of [
  ["card-nav-workers", "workers"],
  ["card-nav-runs", "runs"],
  ["card-nav-success", "metrics"],
  ["card-nav-projects", "projects"],
  ["card-nav-health", "settings"],
  ["card-nav-schema", "settings"],
  ["card-nav-unattended", "schedules"],
  ["card-nav-templates", "templates"],
  ["card-nav-workflows", "schedules"],
  ["card-nav-alerts", "alerts"],
]) {
  if ($(cardId)) {
    $(cardId).addEventListener("click", () => showPage(targetPage));
  }
}
if ($("global-command-input")) {
  $("global-command-input").addEventListener("input", () => {
    runGlobalCommandSearch($("global-command-input").value);
  });
}
if ($("reset-metrics-filters")) {
  $("reset-metrics-filters").addEventListener("click", () => {
    $("metrics-project").value = "";
    $("metrics-worker").value = "";
    loadMetrics().catch(fail);
  });
}
if ($("probe-all-runtimes")) {
  $("probe-all-runtimes").addEventListener("click", async () => {
    const node = $("probe-all-runtimes"); if (node.dataset.busy) return;
    node.dataset.busy = "true"; node.disabled = true;
    try { clearError(); await probeAllActiveRuntimesNow(); } catch (error) { fail(error, $("runtime-status")); }
    finally { delete node.dataset.busy; updatePermissions(); }
  });
}
if ($("evaluate-all-alert-rules")) {
  $("evaluate-all-alert-rules").addEventListener("click", async () => {
    const node = $("evaluate-all-alert-rules"); if (node.dataset.busy) return;
    node.dataset.busy = "true"; node.disabled = true;
    try { clearError(); await evaluateAllAlertRulesNow(); } catch (error) { fail(error, $("alert-status")); }
    finally { delete node.dataset.busy; updatePermissions(); }
  });
}
if ($("ack-all-firing-alerts")) {
  $("ack-all-firing-alerts").addEventListener("click", async () => {
    const node = $("ack-all-firing-alerts"); if (node.dataset.busy) return;
    node.dataset.busy = "true"; node.disabled = true;
    try { clearError(); await ackAllFiringAlertsNow(); } catch (error) { fail(error, $("alert-status")); }
    finally { delete node.dataset.busy; updatePermissions(); }
  });
}
if ($("quick-env-worker")) $("quick-env-worker").addEventListener("change", () => syncQuickEnvWizard("worker"));
if ($("quick-chk-python")) $("quick-chk-python").addEventListener("change", () => syncQuickEnvWizard("chk"));
if ($("quick-chk-node")) $("quick-chk-node").addEventListener("change", () => syncQuickEnvWizard("chk"));
if ($("quick-chk-browser")) $("quick-chk-browser").addEventListener("change", () => syncQuickEnvWizard("chk"));
if ($("quick-mirror-select")) {
  $("quick-mirror-select").addEventListener("change", () => {
    const mirrorUrl = $("quick-mirror-select").value;
    if ($("quick-env-status")) $("quick-env-status").textContent = "🐍 已切换 Python pip 国内镜像源：" + mirrorUrl;
  });
}
if ($("quick-conda-mirror")) {
  $("quick-conda-mirror").addEventListener("change", () => {
    const condaUrl = $("quick-conda-mirror").value;
    if ($("install-source-ref")) $("install-source-ref").value = condaUrl;
    if ($("quick-env-status")) $("quick-env-status").textContent = "🐍 已切换 Python Miniconda 国内镜像源：" + condaUrl;
  });
}
if ($("quick-node-dist-mirror")) {
  $("quick-node-dist-mirror").addEventListener("change", () => {
    const nodeUrl = $("quick-node-dist-mirror").value;
    if ($("quick-env-status")) $("quick-env-status").textContent = "🟩 已切换 Node.js 运行时国内镜像源：" + nodeUrl;
  });
}
if ($("quick-npm-mirror")) {
  $("quick-npm-mirror").addEventListener("change", () => {
    const npmUrl = $("quick-npm-mirror").value;
    if ($("quick-env-status")) $("quick-env-status").textContent = "🟩 已切换 Node.js npm 国内镜像源：" + npmUrl;
  });
}
if ($("global-live-sync")) {
  $("global-live-sync").addEventListener("change", () => {
    userEnabledAutoRefresh = $("global-live-sync").checked;
    if ($("auto-refresh")) $("auto-refresh").checked = $("global-live-sync").checked;
    applyAutoRefresh();
  });
}
for (const [gBtnId, gVal] of [
  ["gran-btn-30m", "30m"],
  ["gran-btn-1h", "1h"],
  ["gran-btn-6h", "6h"],
  ["gran-btn-1d", "1d"],
  ["gran-btn-7d", "7d"],
]) {
  if ($(gBtnId)) {
    $(gBtnId).addEventListener("click", () => {
      currentMetricsGranularity = gVal;
      if ($("metrics-granularity-select")) $("metrics-granularity-select").value = gVal;
      for (const id of ["gran-btn-30m", "gran-btn-1h", "gran-btn-6h", "gran-btn-1d", "gran-btn-7d"]) {
        if ($(id)) $(id).classList.toggle("active", id === gBtnId);
      }
      if (cache.metrics) renderMetricsCharts(cache.metrics);
    });
  }
}
if ($("metrics-granularity-select")) {
  $("metrics-granularity-select").addEventListener("change", () => {
    currentMetricsGranularity = $("metrics-granularity-select").value || "1h";
    for (const [gBtnId, gVal] of [
      ["gran-btn-30m", "30m"], ["gran-btn-1h", "1h"], ["gran-btn-6h", "6h"], ["gran-btn-1d", "1d"], ["gran-btn-7d", "7d"],
    ]) {
      if ($(gBtnId)) $(gBtnId).classList.toggle("active", gVal === currentMetricsGranularity);
    }
    if (cache.metrics) renderMetricsCharts(cache.metrics);
  });
}
if ($("download-scaffold-btn")) {
  $("download-scaffold-btn").addEventListener("click", async () => {
    const node = $("download-scaffold-btn"); if (node.dataset.busy) return;
    node.dataset.busy = "true"; node.disabled = true;
    try {
      clearError();
      const pid = ($("project-id").value || "custom-business-spider").trim();
      const res = await request("/api/v1/projects/scaffold-template?project_id=" + segment(pid));
      if (res.entrypoint_preview && $("edit-file-content")) {
        $("edit-file-path").value = "main.py";
        $("edit-file-content").value = res.entrypoint_preview;
      }
      if (res.package_zip_base64 && typeof document !== "undefined" && document.createElement) {
        try {
          const a = document.createElement("a");
          a.href = "data:application/zip;base64," + res.package_zip_base64;
          a.download = res.package_filename || ("crawler-scaffold-" + res.project_id + ".zip");
          if (document.body && document.body.appendChild) {
            document.body.appendChild(a);
            if (typeof a.click === "function") a.click();
            a.remove();
          }
        } catch (_) {}
      }
      $("upload-status").textContent = "✅ 已生成并下载标准爬虫接入模板包 " + res.package_filename + " (" + res.package_bytes + " B · 含 crawler_sdk.py + main.py + crawler.yaml)";
    } catch (error) {
      fail(error, $("upload-status"));
    } finally {
      delete node.dataset.busy; node.disabled = false;
    }
  });
}
if ($("quick-env-submit")) {
  $("quick-env-submit").addEventListener("click", async () => {
    const node = $("quick-env-submit"); if (node.dataset.busy) return;
    node.dataset.busy = "true"; node.disabled = true;
    try { clearError(); await submitQuickEnvWizardNow(); } catch (error) { fail(error, $("quick-env-status")); }
    finally { delete node.dataset.busy; updatePermissions(); }
  });
}
if ($("quick-env-ephemeral")) {
  $("quick-env-ephemeral").addEventListener("click", async () => {
    const node = $("quick-env-ephemeral"); if (node.dataset.busy) return;
    node.dataset.busy = "true"; node.disabled = true;
    try { clearError(); await runQuickEnvEphemeralTestNow(); } catch (error) { fail(error, $("quick-env-status")); }
    finally { delete node.dataset.busy; updatePermissions(); }
  });
}
for (const [cardId, stateVal] of [
  ["run-card-all", ""],
  ["run-card-ok", "SUCCEEDED"],
  ["run-card-active", "RUNNING"],
  ["run-card-fail", "FAILED"],
  ["run-card-cancel", "CANCELLED"],
]) {
  if ($(cardId)) {
    $(cardId).addEventListener("click", () => {
      $("filter-state").value = stateVal;
      renderRuns();
    });
  }
}
for (const [cardId, filterVal] of [
  ["log-board-all", ""],
  ["log-board-ok", "SUCCEEDED"],
  ["log-board-active", "RUNNING"],
  ["log-board-fail", "FAILED"],
  ["log-board-cancel", "CANCELLED"],
]) {
  if ($(cardId)) {
    $(cardId).addEventListener("click", () => {
      $("log-run-filter").value = filterVal;
      renderLogRuns();
    });
  }
}
if ($("file-scene-seeds")) {
  $("file-scene-seeds").addEventListener("click", () => {
    $("file-scene-seeds").classList.add("active");
    $("file-scene-output").classList.remove("active");
    $("file-scene-source").classList.remove("active");
    $("managed-file-ns").value = "PROJECT_DATA";
    syncManagedFileFormByNamespace();
  });
}
if ($("file-scene-output")) {
  $("file-scene-output").addEventListener("click", () => {
    $("file-scene-output").classList.add("active");
    $("file-scene-seeds").classList.remove("active");
    $("file-scene-source").classList.remove("active");
    $("managed-file-ns").value = "RUN_OUTPUT";
    syncManagedFileFormByNamespace();
  });
}
if ($("file-scene-source")) {
  $("file-scene-source").addEventListener("click", () => {
    $("file-scene-source").classList.add("active");
    $("file-scene-seeds").classList.remove("active");
    $("file-scene-output").classList.remove("active");
    $("browse-project-files").click();
  });
}
for (const [gCardId, actorVal, roleVal, permVal, polId] of [
  ["group-card-admin", "admin", "admin", "manage", "admin-full-access"],
  ["group-card-operator", "ops-operator", "operator", "deploy", "operator-deploy-access"],
  ["group-card-viewer", "ops-viewer", "viewer", "read", "viewer-read-only"],
]) {
  if ($(gCardId)) {
    $(gCardId).addEventListener("click", () => {
      for (const id of ["group-card-admin", "group-card-operator", "group-card-viewer"]) {
        if ($(id)) $(id).classList.toggle("active", id === gCardId);
      }
      $("acl-actor-id").value = actorVal;
      $("acl-role").value = roleVal;
      $("acl-permission").value = permVal;
      $("acl-resource-id").value = "*";
      $("acl-effect").value = "ALLOW";
      $("acl-policy-id").value = polId;
    });
  }
}
if ($("collect-all-workers-telemetry")) {
  $("collect-all-workers-telemetry").addEventListener("click", async () => {
    const node = $("collect-all-workers-telemetry"); if (node.dataset.busy) return;
    node.dataset.busy = "true"; node.disabled = true;
    try { clearError(); await collectAllWorkersTelemetryNow(); } catch (error) { fail(error, $("worker-state-status")); }
    finally { delete node.dataset.busy; updatePermissions(); }
  });
}
if ($("maintain-all-journals-btn")) {
  $("maintain-all-journals-btn").addEventListener("click", async () => {
    const node = $("maintain-all-journals-btn"); if (node.dataset.busy) return;
    node.dataset.busy = "true"; node.disabled = true;
    try { clearError(); await maintainAllWorkersJournalsNow(); } catch (error) { fail(error, $("worker-state-status")); }
    finally { delete node.dataset.busy; updatePermissions(); }
  });
}
if ($("renew-all-deployments-btn")) {
  $("renew-all-deployments-btn").addEventListener("click", async () => {
    const node = $("renew-all-deployments-btn"); if (node.dataset.busy) return;
    node.dataset.busy = "true"; node.disabled = true;
    try { clearError(); await renewAllActiveDeploymentsNow(); } catch (error) { fail(error, $("upload-status")); }
    finally { delete node.dataset.busy; updatePermissions(); }
  });
}
if ($("register-new-worker")) {
  $("register-new-worker").addEventListener("click", async () => {
    const node = $("register-new-worker"); if (node.dataset.busy) return;
    node.dataset.busy = "true"; node.disabled = true;
    try { clearError(); await registerNewWorkerNow(); } catch (error) { fail(error, $("onboard-worker-status")); }
    finally { delete node.dataset.busy; updatePermissions(); }
  });
}
if ($("probe-worker-conn-btn")) {
  $("probe-worker-conn-btn").addEventListener("click", async () => {
    const node = $("probe-worker-conn-btn"); if (node.dataset.busy) return;
    node.dataset.busy = "true"; node.disabled = true;
    try { clearError(); await probeWorkerConnectivityNow(); } catch (error) { fail(error, $("onboard-worker-status")); }
    finally { delete node.dataset.busy; updatePermissions(); }
  });
}
if ($("fill-demo-worker-cert")) {
  $("fill-demo-worker-cert").addEventListener("click", () => {
    const hex = Array.from({ length: 64 }, (_, i) => ((i * 7 + 11) % 16).toString(16)).join("");
    $("onboard-cert-sha256").value = hex;
    syncWorkerOnboardFormByOs("cert");
  });
}
if ($("copy-onboard-guide")) {
  $("copy-onboard-guide").addEventListener("click", () => {
    const txt = ($("onboard-guide-preview") && $("onboard-guide-preview").textContent) || "";
    if (typeof navigator !== "undefined" && navigator.clipboard && typeof navigator.clipboard.writeText === "function" && txt) {
      navigator.clipboard.writeText(txt).catch(() => null);
    } else if (txt && typeof document !== "undefined" && typeof document.execCommand === "function") {
      const ta = document.createElement("textarea");
      ta.value = txt;
      ta.setAttribute("readonly", "readonly");
      if (document.body) {
        document.body.appendChild(ta);
        if (typeof ta.select === "function") ta.select();
        try { document.execCommand("copy"); } catch (_) {}
        document.body.removeChild(ta);
      }
    }
    if ($("onboard-guide-status")) $("onboard-guide-status").textContent = "已选中人工部署接入命令脚本，可直接复制在目标节点执行";
  });
}
if ($("dashboard-view-all-runs")) {
  $("dashboard-view-all-runs").addEventListener("click", () => {
    showPage("runs");
  });
}
if ($("dashboard-view-all-workers")) {
  $("dashboard-view-all-workers").addEventListener("click", () => {
    showPage("workers");
  });
}
if ($("logs-inline-run-select")) {
  $("logs-inline-run-select").addEventListener("change", () => {
    const rid = $("logs-inline-run-select").value;
    if (rid) loadInlineRunLogs(rid).catch(fail);
  });
}
if ($("logs-inline-refresh")) {
  $("logs-inline-refresh").addEventListener("click", () => {
    const rid = ($("logs-inline-run-select") && $("logs-inline-run-select").value) || (selectedRun && selectedRun.run_id) || ((cache.runs || [])[0] && cache.runs[0].run_id);
    if (rid) loadInlineRunLogs(rid).catch(fail);
  });
}
if ($("logs-inline-export")) {
  $("logs-inline-export").addEventListener("click", () => {
    exportRunLogsNow();
  });
}
if ($("logs-open-full-detail")) {
  $("logs-open-full-detail").addEventListener("click", () => {
    const rid = ($("logs-inline-run-select") && $("logs-inline-run-select").value) || (selectedRun && selectedRun.run_id) || ((cache.runs || [])[0] && cache.runs[0].run_id);
    if (rid) loadRun(rid).catch(fail);
  });
}
if ($("runs-window-select")) {
  $("runs-window-select").addEventListener("change", () => {
    currentRunWindowKey = $("runs-window-select").value || "30d";
    renderRunsTenWindowsAndSpiderDrilldown();
  });
}
if ($("runs-spider-select")) {
  $("runs-spider-select").addEventListener("change", () => {
    currentSelectedSpider = $("runs-spider-select").value || "";
    renderRunsTenWindowsAndSpiderDrilldown();
  });
}
if ($("runs-export-csv-btn")) {
  $("runs-export-csv-btn").addEventListener("click", () => {
    exportRunsTelemetryReport("csv");
  });
}
if ($("runs-export-json-btn")) {
  $("runs-export-json-btn").addEventListener("click", () => {
    exportRunsTelemetryReport("json");
  });
}
if ($("quick-run-template")) {
  $("quick-run-template").addEventListener("change", () => {
    syncQuickRunForm();
  });
}
if ($("quick-run-submit")) {
  $("quick-run-submit").addEventListener("click", async () => {
    const node = $("quick-run-submit"); if (node.dataset.busy) return;
    node.dataset.busy = "true"; node.disabled = true;
    try {
      clearError();
      const tid = ($("quick-run-template").value || "").trim();
      const wid = ($("quick-run-worker").value || "").trim();
      if (!tid || !wid) throw new Error("请选择要运行的爬虫模板与目标节点 Worker");
      $("quick-run-status").textContent = "正在向节点 " + wid + " 派发爬虫任务 [" + tid + "]…";
      const created = await post("/api/v1/runs", { template_id: tid, worker_id: wid });
      $("quick-run-status").textContent = "✅ 已派发任务 " + short(created.run_id, 18) + " 至节点 " + wid;
      await Promise.all([loadRuns(), loadMetrics()]);
    } catch (error) {
      fail(error, $("quick-run-status"));
    } finally {
      delete node.dataset.busy; updatePermissions();
    }
  });
}
if ($("onboard-worker-os")) $("onboard-worker-os").addEventListener("change", () => syncWorkerOnboardFormByOs("os"));
if ($("onboard-worker-arch")) $("onboard-worker-arch").addEventListener("change", () => syncWorkerOnboardFormByOs("arch"));
if ($("onboard-worker-id")) $("onboard-worker-id").addEventListener("input", () => syncWorkerOnboardFormByOs("id"));
if ($("onboard-host-label")) $("onboard-host-label").addEventListener("input", () => syncWorkerOnboardFormByOs("host"));
if ($("onboard-install-dir")) $("onboard-install-dir").addEventListener("input", () => syncWorkerOnboardFormByOs("dir"));
if ($("onboard-cert-sha256")) $("onboard-cert-sha256").addEventListener("input", () => syncWorkerOnboardFormByOs("cert"));
if ($("catalog-runtime-id")) $("catalog-runtime-id").addEventListener("change", () => syncCatalogTemplateFormByRuntime());
if ($("schedule-template")) $("schedule-template").addEventListener("change", () => syncScheduleFormByTemplateOrKind("template"));
if ($("schedule-kind")) $("schedule-kind").addEventListener("change", () => syncScheduleFormByTemplateOrKind("kind"));
if ($("managed-file-ns")) $("managed-file-ns").addEventListener("change", () => syncManagedFileFormByNamespace());
if ($("runtime-os")) $("runtime-os").addEventListener("change", () => syncRuntimeFormByOsOrWorker("os"));
if ($("runtime-worker")) $("runtime-worker").addEventListener("change", () => syncRuntimeFormByOsOrWorker("worker"));
if ($("browser-platform")) $("browser-platform").addEventListener("change", () => syncBrowserFormByPlatformOrWorker("platform"));
if ($("browser-worker")) $("browser-worker").addEventListener("change", () => syncBrowserFormByPlatformOrWorker("worker"));
if ($("browser-headful")) $("browser-headful").addEventListener("change", () => syncBrowserFormByPlatformOrWorker("headful"));
if ($("install-option-worker")) $("install-option-worker").addEventListener("change", () => syncInstallOptionFormByWorkerOrMode("worker"));
if ($("install-source-mode")) $("install-source-mode").addEventListener("change", () => syncInstallOptionFormByWorkerOrMode("mode"));
if ($("release-os")) $("release-os").addEventListener("change", () => syncReleaseFormByOsOrComponent("os"));
if ($("release-component")) $("release-component").addEventListener("change", () => syncReleaseFormByOsOrComponent("component"));
if ($("release-worker")) $("release-worker").addEventListener("change", () => syncReleaseFormByOsOrComponent("worker"));
if ($("provision-kind")) {
  $("provision-kind").addEventListener("change", () => {
    const kind = ($("provision-kind").value || "VENV_SYNC").trim();
    const cur = ($("provision-spec").value || "").trim();
    const defaults = new Set(["", "requests==2.32.3", "playwright@1.48.0", "chromedriver==130.0.6723.91"]);
    if (defaults.has(cur)) {
      $("provision-spec").value = kind === "NPM_CI" ? "playwright@1.48.0" : (kind === "DRIVER_VERIFY" ? "chromedriver==130.0.6723.91" : "requests==2.32.3");
    }
  });
}
$("close-detail").addEventListener("click", () => { ++detailEpoch; clearTimeout(cancelTimer); showPage(currentPage === "detail" ? "runs" : currentPage); });
$("close-template").addEventListener("click", () => { $("template-detail").hidden = true; });
$("close-version-detail").addEventListener("click", () => {
  ++versionDetailEpoch; versionFiles = null; clearSourcePreview(); $("version-detail").hidden = true;
});
$("close-source-preview").addEventListener("click", clearSourcePreview);
$("close-schedule-detail").addEventListener("click", clearScheduleDetail);
$("close-runtime-detail").addEventListener("click", clearRuntimeDetail);
$("close-managed-file-preview").addEventListener("click", clearManagedFilePreview);
$("create-managed-file").addEventListener("click", async () => {
  const node = $("create-managed-file"); if (node.dataset.busy) return;
  node.dataset.busy = "true"; node.disabled = true;
  try { clearError(); await createManagedFile(); } catch (error) { fail(error, $("managed-file-status")); }
  finally { delete node.dataset.busy; updatePermissions(); }
});
$("archive-run-output").addEventListener("click", async () => {
  const node = $("archive-run-output"); if (node.dataset.busy) return;
  node.dataset.busy = "true"; node.disabled = true;
  try { clearError(); await archiveRunOutputNow(); } catch (error) { fail(error, $("managed-file-status")); }
  finally { delete node.dataset.busy; updatePermissions(); }
});
$("create-acl-policy").addEventListener("click", async () => {
  const node = $("create-acl-policy"); if (node.dataset.busy) return;
  node.dataset.busy = "true"; node.disabled = true;
  try { clearError(); await createAccessPolicy(); } catch (error) { fail(error, $("access-status")); }
  finally { delete node.dataset.busy; updatePermissions(); }
});
$("check-acl-policy").addEventListener("click", () => { clearError(); checkAccessPolicyNow().catch((e) => fail(e, $("access-status"))); });
$("create-checkpoint").addEventListener("click", async () => {
  const node = $("create-checkpoint"); if (node.dataset.busy) return;
  node.dataset.busy = "true"; node.disabled = true;
  try { clearError(); await createSystemCheckpoint(); } catch (error) { fail(error, $("checkpoint-status")); }
  finally { delete node.dataset.busy; updatePermissions(); }
});
$("create-release").addEventListener("click", async () => {
  const node = $("create-release"); if (node.dataset.busy) return;
  node.dataset.busy = "true"; node.disabled = true;
  try { clearError(); await createAgentRelease(); } catch (error) { fail(error, $("release-status")); }
  finally { delete node.dataset.busy; updatePermissions(); }
});
$("create-browser").addEventListener("click", async () => {
  const node = $("create-browser"); if (node.dataset.busy) return;
  node.dataset.busy = "true"; node.disabled = true;
  try { clearError(); await createBrowserProfile(); } catch (error) { fail(error, $("browser-status")); }
  finally { delete node.dataset.busy; updatePermissions(); }
});
$("create-runtime").addEventListener("click", async () => {
  const node = $("create-runtime"); if (node.dataset.busy) return;
  node.dataset.busy = "true"; node.disabled = true;
  try { clearError(); await createRuntimeProfile(); } catch (error) { fail(error, $("runtime-status")); }
  finally { delete node.dataset.busy; updatePermissions(); }
});
$("filter-metrics").addEventListener("click", () => { clearError(); loadMetrics().catch(fail); });
$("create-alert-rule").addEventListener("click", async () => {
  const node = $("create-alert-rule"); if (node.dataset.busy) return;
  node.dataset.busy = "true"; node.disabled = true;
  try { clearError(); await createAlertRule(); } catch (error) { fail(error, $("alert-status")); }
  finally { delete node.dataset.busy; updatePermissions(); }
});
$("create-schedule").addEventListener("click", async () => {
  const node = $("create-schedule"); if (node.dataset.busy) return;
  node.dataset.busy = "true"; node.disabled = true;
  try { clearError(); await createSchedule(); } catch (error) { fail(error, $("schedule-status")); }
  finally { delete node.dataset.busy; updatePermissions(); }
});
$("version-file-filter").addEventListener("input", renderVersionFiles);
$("browse-project-files").addEventListener("click", () => showPage("projects"));
$("cancel-run").addEventListener("click", async () => {
  const node = $("cancel-run"); if (!selectedRun || node.dataset.busy) return;
  try { await cancelRun(selectedRun.run_id); } catch (error) { fail(error); }
});
$("cancel-confirm-yes").addEventListener("click", async () => {
  const node = $("cancel-confirm-yes"); const runId = node.dataset.runId;
  if (!runId || node.dataset.busy) return;
  node.dataset.busy = "true"; node.disabled = true;
  try { await submitCancel(runId); } catch (error) { fail(error); }
  finally { delete node.dataset.busy; node.disabled = false; updatePermissions(); }
});
$("cancel-confirm-no").addEventListener("click", () => { $("cancel-confirm").hidden = true; });
$("upload-version").addEventListener("click", async () => {
  const node = $("upload-version"); if (node.dataset.busy) return;
  node.dataset.busy = "true"; node.disabled = true;
  try { clearError(); await uploadVersion(); } catch (error) { fail(error, $("upload-status")); }
  finally { delete node.dataset.busy; updatePermissions(); }
});
$("load-versions").addEventListener("click", () => { clearError(); loadVersions().catch(fail); });
$("more-stdout").addEventListener("click", () => loadMore("STDOUT"));
$("more-stderr").addEventListener("click", () => loadMore("STDERR"));
$("more-event").addEventListener("click", () => loadMore("EVENT"));
if ($("tail-stdout")) $("tail-stdout").addEventListener("click", () => loadTail("STDOUT"));
if ($("tail-stderr")) $("tail-stderr").addEventListener("click", () => loadTail("STDERR"));
if ($("tail-event")) $("tail-event").addEventListener("click", () => loadTail("EVENT"));
$("auto-refresh").addEventListener("change", () => {
  userEnabledAutoRefresh = $("auto-refresh").checked;
  applyAutoRefresh();
});
$("filter-state").addEventListener("change", () => { if (tablePagination.has("runs")) tablePagination.get("runs").page = 1; loadRuns().catch(fail); });
$("filter-worker").addEventListener("change", () => { if (tablePagination.has("runs")) tablePagination.get("runs").page = 1; loadRuns().catch(fail); });
if ($("filter-project")) {
  $("filter-project").addEventListener("input", () => {
    debounceUiInput("filter-project", () => {
      if (tablePagination.has("runs")) tablePagination.get("runs").page = 1;
      if (IS_REAL_BROWSER) {
        renderRunsTableOnly();
      } else {
        loadRuns().catch(fail);
      }
    });
  });
}
if ($("reset-run-filters")) {
  $("reset-run-filters").addEventListener("click", () => {
    $("filter-state").value = "";
    $("filter-worker").value = "";
    if ($("filter-project")) $("filter-project").value = "";
    if (tablePagination.has("runs")) tablePagination.get("runs").page = 1;
    loadRuns().catch(fail);
  });
}
$("log-run-filter").addEventListener("input", () => { debounceUiInput("log-run-filter", () => { if (tablePagination.has("log-runs")) tablePagination.get("log-runs").page = 1; renderLogRunsTable(); }); });
$("filter-unified-audit").addEventListener("click", () => { clearError(); if (tablePagination.has("audit-unified")) tablePagination.get("audit-unified").page = 1; loadAudit().catch(fail); });
$("audit-module-filter").addEventListener("change", () => { clearError(); if (tablePagination.has("audit-unified")) tablePagination.get("audit-unified").page = 1; loadAudit().catch(fail); });
$("create-catalog-template").addEventListener("click", async () => {
  const node = $("create-catalog-template"); if (node.dataset.busy) return;
  node.dataset.busy = "true"; node.disabled = true;
  try { clearError(); await createCatalogTemplate(); } catch (error) { fail(error, $("catalog-template-status")); }
  finally { delete node.dataset.busy; updatePermissions(); }
});
$("run-due-schedules").addEventListener("click", async () => {
  const node = $("run-due-schedules"); if (node.dataset.busy) return;
  node.dataset.busy = "true"; node.disabled = true;
  try { clearError(); await runDueSchedulesNow(); } catch (error) { fail(error, $("schedule-status")); }
  finally { delete node.dataset.busy; updatePermissions(); }
});
$("reconcile-expired-runs").addEventListener("click", async () => {
  const node = $("reconcile-expired-runs"); if (node.dataset.busy) return;
  node.dataset.busy = "true"; node.disabled = true;
  try { clearError(); await reconcileExpiredRunsNow(); } catch (error) { fail(error, $("reconcile-runs-status")); }
  finally { delete node.dataset.busy; updatePermissions(); }
});
$("run-automation-tick").addEventListener("click", async () => {
  const node = $("run-automation-tick"); if (node.dataset.busy) return;
  node.dataset.busy = "true"; node.disabled = true;
  try { clearError(); await runAutomationTickNow(); } catch (error) { fail(error, $("schedule-status")); }
  finally { delete node.dataset.busy; updatePermissions(); }
});
$("save-project-pointer").addEventListener("click", async () => {
  const node = $("save-project-pointer"); if (node.dataset.busy) return;
  node.dataset.busy = "true"; node.disabled = true;
  try { clearError(); await saveProjectPointerNow(); } catch (error) { fail(error, $("project-pointer-status")); }
  finally { delete node.dataset.busy; updatePermissions(); }
});
$("create-workflow").addEventListener("click", async () => {
  const node = $("create-workflow"); if (node.dataset.busy) return;
  node.dataset.busy = "true"; node.disabled = true;
  try { clearError(); await createWorkflowNow(); } catch (error) { fail(error, $("workflow-status")); }
  finally { delete node.dataset.busy; updatePermissions(); }
});
$("publish-edited-version").addEventListener("click", async () => {
  const node = $("publish-edited-version"); if (node.dataset.busy) return;
  node.dataset.busy = "true"; node.disabled = true;
  try { clearError(); await publishEditedVersionNow(); } catch (error) { fail(error, $("edit-version-status")); }
  finally { delete node.dataset.busy; updatePermissions(); }
});
$("purge-expired-files").addEventListener("click", async () => {
  const node = $("purge-expired-files"); if (node.dataset.busy) return;
  node.dataset.busy = "true"; node.disabled = true;
  try { clearError(); await purgeExpiredFilesNow(); } catch (error) { fail(error, $("managed-file-status")); }
  finally { delete node.dataset.busy; updatePermissions(); }
});
$("export-unified-audit").addEventListener("click", async () => {
  const node = $("export-unified-audit"); if (node.dataset.busy) return;
  node.dataset.busy = "true"; node.disabled = true;
  try { clearError(); await exportUnifiedAuditNow(); } catch (error) { fail(error, $("audit-export-status")); }
  finally { delete node.dataset.busy; updatePermissions(); }
});
$("provision-runtime-btn").addEventListener("click", async () => {
  const node = $("provision-runtime-btn"); if (node.dataset.busy) return;
  node.dataset.busy = "true"; node.disabled = true;
  try { clearError(); await provisionRuntimeNow(); } catch (error) { fail(error, $("provision-status")); }
  finally { delete node.dataset.busy; updatePermissions(); }
});
$("rotate-credential").addEventListener("click", async () => {
  const node = $("rotate-credential"); if (node.dataset.busy) return;
  node.dataset.busy = "true"; node.disabled = true;
  try { clearError(); await rotateCredentialNow(); } catch (error) { fail(error, $("credential-status")); }
  finally { delete node.dataset.busy; updatePermissions(); }
});
$("query-worker-disks").addEventListener("click", () => {
  clearError(); queryWorkerDisksNow().catch((error) => fail(error, $("install-option-status")));
});
$("report-worker-disks").addEventListener("click", async () => {
  const node = $("report-worker-disks"); if (node.dataset.busy) return;
  node.dataset.busy = "true"; node.disabled = true;
  try { clearError(); await reportWorkerDisksNow(); } catch (error) { fail(error, $("install-option-status")); }
  finally { delete node.dataset.busy; updatePermissions(); }
});
$("save-install-option").addEventListener("click", async () => {
  const node = $("save-install-option"); if (node.dataset.busy) return;
  node.dataset.busy = "true"; node.disabled = true;
  try { clearError(); await saveRuntimeInstallOptionNow(); } catch (error) { fail(error, $("install-option-status")); }
  finally { delete node.dataset.busy; updatePermissions(); }
});
$("execute-env-create").addEventListener("click", async () => {
  const node = $("execute-env-create"); if (node.dataset.busy) return;
  node.dataset.busy = "true"; node.disabled = true;
  try { clearError(); await executeRuntimeEnvLifecycleNow("CREATE_VERIFY"); } catch (error) { fail(error, $("env-lifecycle-status")); }
  finally { delete node.dataset.busy; updatePermissions(); }
});
$("execute-env-cleanup").addEventListener("click", async () => {
  const node = $("execute-env-cleanup"); if (node.dataset.busy) return;
  node.dataset.busy = "true"; node.disabled = true;
  try { clearError(); await executeRuntimeEnvLifecycleNow("CLEANUP_REMOVE"); } catch (error) { fail(error, $("env-lifecycle-status")); }
  finally { delete node.dataset.busy; updatePermissions(); }
});
$("save-unattended-config").addEventListener("click", async () => {
  const node = $("save-unattended-config"); if (node.dataset.busy) return;
  node.dataset.busy = "true"; node.disabled = true;
  try { clearError(); await saveUnattendedConfigNow(); } catch (error) { fail(error, $("unattended-status")); }
  finally { delete node.dataset.busy; updatePermissions(); }
});
$("execute-unattended-patrol").addEventListener("click", async () => {
  const node = $("execute-unattended-patrol"); if (node.dataset.busy) return;
  node.dataset.busy = "true"; node.disabled = true;
  try { clearError(); await executeUnattendedPatrolNow(); } catch (error) { fail(error, $("unattended-status")); }
  finally { delete node.dataset.busy; updatePermissions(); }
});
$("export-run-logs").addEventListener("click", exportRunLogsNow);

updatePermissions();

if (BRIDGE_AUTH_REQUIRED || BRIDGE_COOKIE_SESSION) {
  if ($("tp-fs-bridge-admin")) $("tp-fs-bridge-admin").hidden = true;
  if ($("tp-login-restore-admin")) $("tp-login-restore-admin").hidden = true;
}

let spWorkersFetched = false;
let spWorkersBgTimer = null;

function syncTopClusterPill() {
  const pillText = $("sp-top-cluster-text");
  const pillBtn = $("sp-top-cluster-pill");
  if (!pillText && !pillBtn) return;
  const workers = Array.isArray(cache.workers) ? cache.workers : [];
  if (!spWorkersFetched && !workers.length) {
    if (pillText) pillText.textContent = "—/—";
    if (pillBtn && pillBtn.classList) {
      pillBtn.classList.remove("is-degraded", "is-offline");
    }
    return;
  }
  const onlineNodeCnt = workers.filter((w) => w && w.online).length;
  if (pillText) pillText.textContent = onlineNodeCnt + "/" + workers.length;
  if (pillBtn && pillBtn.classList) {
    pillBtn.classList.toggle("is-degraded", workers.length > 0 && onlineNodeCnt < workers.length);
    pillBtn.classList.toggle("is-offline", workers.length === 0 || onlineNodeCnt === 0);
  }
}

function scheduleBackgroundWorkersSync() {
  if (!IS_REAL_BROWSER || !role || spWorkersFetched || spWorkersBgTimer) return;
  spWorkersBgTimer = setTimeout(() => {
    spWorkersBgTimer = null;
    if (!role || spWorkersFetched) return;
    request("/api/v1/workers").then((body) => {
      if (body && Array.isArray(body.workers)) {
        if (!cache.workers.length) cache.workers = body.workers;
        spWorkersFetched = true;
        syncTopClusterPill();
      }
    }).catch(() => null);
  }, 140);
}

function resetWorkspaceSessionState() {
  ++authEpoch; ++detailEpoch; ++versionEpoch; ++versionDetailEpoch;
  spWorkersFetched = false;
  if (spWorkersBgTimer) { clearTimeout(spWorkersBgTimer); spWorkersBgTimer = null; }
  inflightGetRequests.clear();
  pageLoadedAt.clear();
  pageLoadPromises.clear();
  pendingKeys.clear();
  tablePagination.clear();
  selectedRun = null;
  if (dashboardUpdateRaf && typeof cancelAnimationFrame === "function") {
    cancelAnimationFrame(dashboardUpdateRaf);
    dashboardUpdateRaf = 0;
  }
  if (deferredWarmupTimer) { clearTimeout(deferredWarmupTimer); deferredWarmupTimer = null; }
  for (const tid of uiDebounceTimers.values()) clearTimeout(tid);
  uiDebounceTimers.clear();
  clearInterval(autoTimer); autoTimer = null;
  clearTimeout(cancelTimer); cancelTimer = null;
  for (const timer of deploymentTimers) clearTimeout(timer);
  deploymentTimers.clear();
  if (typeof stopMetricsLivePoll === "function") stopMetricsLivePoll();
  if (typeof stopTpTasksPoll === "function") stopTpTasksPoll();
  if (typeof stopTpLogDrawerPoll === "function") stopTpLogDrawerPoll();
  if (typeof closeTpLogDrawer === "function" && $("tp-log-drawer-backdrop") && !$("tp-log-drawer-backdrop").hidden) {
    closeTpLogDrawer();
  }
  if (typeof dashOps === "object" && dashOps) {
    if (dashOps.timer !== null) { clearTimeout(dashOps.timer); dashOps.timer = null; }
    dashOps.data = null; dashOps.accepted = 0; dashOps.failed = false; dashOps.nodeSnapshot = false; dashOps.epoch = -1; dashOps.actor = null;
    dashOps.inFlight = false; dashOps.inFlightPromise = null; dashOps.inFlightEpoch = -1; dashOps.inFlightActor = null;
  }
  cache.workers = []; cache.workersOverview = []; cache.masterHostLive = null;
  cache.templates = []; cache.workflows = []; cache.unattended = null;
  cache.runs = []; cache.projects = []; cache.schedules = [];
  cache.runtimes = []; cache.browsers = []; cache.metrics = null;
  cache.alertRules = []; cache.alertEvents = []; cache.accessPolicies = [];
  cache.managedFiles = []; cache.settings = null; cache.tpUsers = []; cache.tpEnvVars = [];
  cache.auditEvents = []; cache.unifiedAuditEvents = [];
  metricsLastLoadedAt = 0;
  metricsLastFilterSig = "";
  if (typeof tpTasksApiCache !== "undefined") tpTasksApiCache = null;
  if (typeof tpProjectCardsCache !== "undefined") tpProjectCardsCache = [];
  if (typeof tpDistEnvsCache !== "undefined") tpDistEnvsCache = [];
  if (typeof tpManagedPyVersionsCache !== "undefined") tpManagedPyVersionsCache = null;
  if (typeof tpAiSettingsCache !== "undefined") tpAiSettingsCache = { providers: [], bots: [] };
  if (typeof tpAlertHistoryCache !== "undefined") tpAlertHistoryCache = [];
  if (typeof tpTaskLogFilesCache !== "undefined") tpTaskLogFilesCache = [];
  if (typeof tpPipPackagesCache !== "undefined") tpPipPackagesCache = [];
  if (typeof tpPipCurrentProfile !== "undefined") tpPipCurrentProfile = "";
  if (typeof tpNodeScansCache !== "undefined") tpNodeScansCache = {};
  if (typeof tpMirrorsCache !== "undefined") tpMirrorsCache = { pypi: [], npm: [] };
  if (typeof tpEnvShellRunSeq !== "undefined") tpEnvShellRunSeq += 1;
  if (typeof tpEnvInstallLogsSeq !== "undefined") tpEnvInstallLogsSeq += 1;
  if (typeof tpWfWebhookSeq !== "undefined") tpWfWebhookSeq += 1;
  if (typeof tpPkgLoadSeq !== "undefined") tpPkgLoadSeq += 1;
  if (typeof tpUserModalOpenSeq !== "undefined") tpUserModalOpenSeq += 1;
  if (typeof tpAiCenterLoadSeq !== "undefined") tpAiCenterLoadSeq += 1;
  if (typeof tpAiModelsFetchSeq !== "undefined") tpAiModelsFetchSeq += 1;
  if (typeof tpCreateTaskModalSeq !== "undefined") tpCreateTaskModalSeq += 1;
  if (typeof tpProIdeOpenEpoch !== "undefined") tpProIdeOpenEpoch += 1;
  if (typeof tpUpdateRequestSeq !== "undefined") tpUpdateRequestSeq += 1;
  if (typeof tpUpdateChecking !== "undefined") tpUpdateChecking = false;
  if (typeof tpUpdateRepoDirty !== "undefined") tpUpdateRepoDirty = false;
  if (typeof tpAiSettingsForbidden !== "undefined") tpAiSettingsForbidden = false;
  if (typeof tpLastIssuedNodeBundle !== "undefined") tpLastIssuedNodeBundle = null;
  if (typeof tpCurrentRawHookToken !== "undefined") tpCurrentRawHookToken = "";
  if (typeof tpCurrentWebhookWfId !== "undefined") tpCurrentWebhookWfId = "";
  if (typeof tpLastNodeCheckTargetWorkerId !== "undefined") tpLastNodeCheckTargetWorkerId = null;
  if (typeof tpWfRunTarget !== "undefined") tpWfRunTarget = null;
  if (typeof tpEnvShellAbortCtrl !== "undefined" && tpEnvShellAbortCtrl) {
    try { tpEnvShellAbortCtrl.abort(); } catch (_) {}
    tpEnvShellAbortCtrl = null;
  }
  if (typeof tpEnvShellCurrent !== "undefined") tpEnvShellCurrent = null;
  if (typeof tpSelectedTaskIds !== "undefined" && tpSelectedTaskIds && typeof tpSelectedTaskIds.clear === "function") {
    tpSelectedTaskIds.clear();
  }
  if (typeof tpPageTabState !== "undefined" && tpPageTabState && typeof tpPageTabState.clear === "function") {
    tpPageTabState.clear();
  }
  if (typeof tpProIdeState === "object" && tpProIdeState) {
    tpProIdeState.mode = "project";
    tpProIdeState.projectId = "";
    tpProIdeState.workdir = "/";
    tpProIdeState.versionSha = "";
    tpProIdeState.envProfileId = "";
    tpProIdeState.workerId = "";
    if (tpProIdeState.files instanceof Map) tpProIdeState.files.clear();
    if (tpProIdeState.readOnlyFiles instanceof Map) tpProIdeState.readOnlyFiles.clear();
    if (tpProIdeState.basePaths instanceof Set) tpProIdeState.basePaths.clear();
    if (tpProIdeState.dirtyPaths instanceof Set) tpProIdeState.dirtyPaths.clear();
    if (tpProIdeState.deletedPaths instanceof Set) tpProIdeState.deletedPaths.clear();
    tpProIdeState.activePath = "main.py";
    tpProIdeState.dirty = false;
    tpProIdeState.undoStack = [];
    tpProIdeState.redoStack = [];
  }
  if ($("tp-pro-ide-workspace")) $("tp-pro-ide-workspace").hidden = true;
  if ($("tp-projects-cards-panel")) $("tp-projects-cards-panel").hidden = false;
  if ($("tp-pide-dirty-pill")) $("tp-pide-dirty-pill").hidden = true;
  if ($("tp-pide-code-textarea")) $("tp-pide-code-textarea").value = "";
  if ($("tp-pide-console-out")) $("tp-pide-console-out").textContent = "";
  if (typeof document !== "undefined" && typeof document.querySelector === "function") {
    const projPageEl = document.querySelector('.page[data-view="projects"]');
    if (projPageEl && projPageEl.classList) projPageEl.classList.remove("sp-projects-ide-active");
  }
  if ($("app-shell") && $("app-shell").classList) $("app-shell").classList.remove("sp-ide-focus-mode");
  if (typeof tpWfcState === "object" && tpWfcState) {
    tpWfcState.workflowId = "";
    tpWfcState.cronExpr = "";
    tpWfcState.published = true;
    tpWfcState.nodes = [];
    tpWfcState.edges = [];
    tpWfcState.selectedNodeId = "";
    tpWfcState.draggingId = "";
    tpWfcState.connectingFromId = "";
    tpWfcState.zoom = 1.0;
    tpWfcState.locked = false;
  }
  if (typeof setTpWfcFocusMode === "function") setTpWfcFocusMode(false);
  else if ($("app-shell") && $("app-shell").classList) $("app-shell").classList.remove("sp-wfc-focus-mode");
  if ($("tp-pro-wf-canvas-workspace")) $("tp-pro-wf-canvas-workspace").hidden = true;
  if ($("tp-wf-run-topo-panel")) $("tp-wf-run-topo-panel").hidden = true;
  if ($("tp-workflows-clean-list")) $("tp-workflows-clean-list").hidden = false;
  if ($("tp-an-result-box")) $("tp-an-result-box").hidden = true;
  if ($("tp-an-cmd-preview")) $("tp-an-cmd-preview").textContent = "";
  if ($("tp-an-token-label")) $("tp-an-token-label").textContent = "";
  if ($("tp-an-result-title")) $("tp-an-result-title").textContent = "";
  if ($("tp-an-status")) $("tp-an-status").textContent = "";
  if ($("tp-wh-url")) $("tp-wh-url").value = "";
  if ($("tp-wh-curl")) $("tp-wh-curl").textContent = "";
  if ($("tp-wh-status")) $("tp-wh-status").textContent = "";
  if ($("tp-wh-test-btn")) $("tp-wh-test-btn").hidden = true;
  if ($("sp-ai-drawer")) $("sp-ai-drawer").hidden = true;
  if ($("tp-ai-messages-list")) $("tp-ai-messages-list").textContent = "";
  if ($("sp-pyver-drawer")) $("sp-pyver-drawer").hidden = true;
  if ($("sp-profile-drawer")) $("sp-profile-drawer").hidden = true;
  if ($("tp-env-shell-modal")) $("tp-env-shell-modal").hidden = true;
  if ($("tp-es-shell-out")) $("tp-es-shell-out").textContent = "";
  if ($("tp-pip-modal")) $("tp-pip-modal").hidden = true;
  if ($("tp-wf-webhook-modal")) $("tp-wf-webhook-modal").hidden = true;
  if ($("tp-add-node-modal")) $("tp-add-node-modal").hidden = true;
  if ($("tp-wf-run-inputs-modal")) $("tp-wf-run-inputs-modal").hidden = true;
  if ($("tp-wf-history-modal")) $("tp-wf-history-modal").hidden = true;
  if ($("tp-create-task-modal")) $("tp-create-task-modal").hidden = true;
  if ($("tp-user-modal")) $("tp-user-modal").hidden = true;
  if ($("tp-collab-modal")) $("tp-collab-modal").hidden = true;
  if ($("tp-add-pyver-modal")) $("tp-add-pyver-modal").hidden = true;
  if ($("tp-mkdir-modal")) $("tp-mkdir-modal").hidden = true;
  if ($("tp-edit-project-modal")) $("tp-edit-project-modal").hidden = true;
  if ($("tp-task-history-modal")) $("tp-task-history-modal").hidden = true;
  if ($("tp-day-modal")) $("tp-day-modal").hidden = true;
  if ($("tp-hour-modal")) $("tp-hour-modal").hidden = true;
  if (typeof document !== "undefined" && typeof document.querySelectorAll === "function") {
    document.querySelectorAll(".tp-modal-backdrop").forEach((m) => {
      if (!m || m.hidden) return;
      if (m.id === "tp-confirm-modal" && typeof resolveSpConfirm === "function") {
        resolveSpConfirm(false);
      } else {
        m.hidden = true;
      }
    });
  }
  currentActorId = "";
  currentAllowedPaths = [];
  if (typeof syncIdentityBadges === "function") syncIdentityBadges("", "");
  if ($("identity")) $("identity").textContent = "未登录";
}

async function ensurePageLoaded(pageName, opts = {}) {
  if (!IS_REAL_BROWSER || !role) return;
  const force = Boolean(opts && opts.force);
  const epoch = authEpoch;
  const inflight = pageLoadPromises.get(pageName);
  if (inflight && inflight.epoch === epoch) {
    return inflight.promise;
  }
  const now = Date.now();
  const lastAt = pageLoadedAt.get(pageName) || 0;
  const freshWindowMs = pageName === "runs" || pageName === "dashboard" ? 12000 : 25000;
  if (!force && lastAt > 0 && (now - lastAt) < freshWindowMs) {
    if (pageName === "workers" && cache.workersOverview.length && typeof renderTpDistributionNodes === "function") {
      renderTpDistributionNodes();
    }
    return;
  }
  pageLoadedAt.set(pageName, now);
  const runLoad = async () => {
    if (pageName === "dashboard") {
      if (tpActiveDashTab === "perf") {
        const pPerf = [
          loadMetrics({ respectTtl: !force, force, swallowError: true }).catch(() => null),
        ];
        if (!cache.masterHostLive) pPerf.push(loadWorkers().catch(() => null));
        await Promise.all(pPerf);
        return;
      }
      const p1 = [
        typeof refreshDashOps === "function" ? refreshDashOps({ force }).catch(() => null) : loadWorkers().catch(() => null),
        loadRuns({ skipTasks: true }).catch(() => null),
        loadProjects({ skipCards: true }).catch(() => null),
        loadSchedules({ skipExtras: true }).catch(() => null),
      ];
      await Promise.all(p1);
      if (epoch !== authEpoch || !role) return;
      if (deferredWarmupTimer) clearTimeout(deferredWarmupTimer);
      deferredWarmupTimer = setTimeout(() => {
        deferredWarmupTimer = null;
        if (epoch !== authEpoch || !role) return;
        Promise.all([
          loadHealth().catch(() => null),
          loadEnvironments({ skipDist: true }).catch(() => null),
          loadAlerts({ skipClean: true }).catch(() => null),
        ]).catch(() => null);
      }, force ? 0 : 160);
      return;
    }
    if (pageName === "runs") {
      const tasks = [
        typeof loadTpTasksList === "function" ? loadTpTasksList().catch(() => null) : null,
        loadRuns({ skipTasks: true }).catch(() => null),
      ].filter(Boolean);
      if (!cache.schedules.length) loadSchedules({ skipExtras: true }).catch(() => null);
      if (!cache.projects.length) loadProjects({ skipCards: true }).catch(() => null);
      if (!cache.runtimes.length) loadEnvironments({ skipDist: true }).catch(() => null);
      scheduleBackgroundWorkersSync();
      await Promise.all(tasks);
      return;
    }
    if (pageName === "projects") {
      const pCards = typeof loadTpProjectCards === "function" ? loadTpProjectCards().catch(() => null) : null;
      const pLegacy = loadProjects({ skipCards: true }).catch(() => null);
      scheduleBackgroundWorkersSync();
      await Promise.all(IS_REAL_BROWSER && pCards ? [pCards] : [pLegacy, pCards].filter(Boolean));
      return;
    }
    if (pageName === "workers") {
      await loadWorkers().catch(() => null);
      spWorkersFetched = true;
      syncTopClusterPill();
      if (typeof loadTpDistributedEnvs === "function") {
        loadTpDistributedEnvs().then(() => {
          if (epoch === authEpoch && currentPage === "workers" && typeof renderTpDistributionNodes === "function") {
            renderTpDistributionNodes();
          }
        }).catch(() => null);
      }
      return;
    }
    if (pageName === "environments") {
      const pDist = typeof loadTpDistributedEnvs === "function" ? loadTpDistributedEnvs().catch(() => null) : null;
      const pEnv = loadEnvironments({ skipDist: true }).catch(() => null);
      scheduleBackgroundWorkersSync();
      await Promise.all(IS_REAL_BROWSER && pDist ? [pDist] : [pEnv, pDist].filter(Boolean));
      return;
    }
    if (pageName === "alerts") {
      scheduleBackgroundWorkersSync();
      const pClean = typeof loadTpCleanAlertsCenter === "function" ? loadTpCleanAlertsCenter().catch(() => null) : null;
      const pLegacy = loadAlerts({ skipClean: true }).catch(() => null);
      await (IS_REAL_BROWSER && pClean ? pClean : Promise.all([pLegacy, pClean].filter(Boolean)));
      return;
    }
    if (pageName === "access") {
      scheduleBackgroundWorkersSync();
      const canUsers = typeof isPathAllowedForSession === "function" ? isPathAllowedForSession("/users") : true;
      if (IS_REAL_BROWSER && !canUsers) {
        if (typeof switchSpSecuritySubTab === "function") switchSpSecuritySubTab("audit", { skipLoad: true });
        await loadAudit().catch(() => null);
        return;
      }
      if (IS_REAL_BROWSER && spActiveSecuritySub === "audit") {
        await loadAudit().catch(() => null);
        return;
      }
      const pUsers = typeof loadTaskPyroUsers === "function" ? loadTaskPyroUsers().catch(() => null) : null;
      const pAcc = loadAccess().catch(() => null);
      await (IS_REAL_BROWSER && pUsers ? pUsers : Promise.all([pAcc, pUsers].filter(Boolean)));
      return;
    }
    if (pageName === "settings") {
      scheduleBackgroundWorkersSync();
      if (IS_REAL_BROWSER) {
        if (spActiveSettingsSub === "maintenance") {
          await loadSpMaintenanceData();
        } else if (typeof loadTpEnvVars === "function") {
          await loadTpEnvVars().catch(() => null);
        }
        return;
      }
      await loadSettings({ skipSubCalls: true }).catch(() => null);
      return;
    }
    if (pageName === "schedules") {
      scheduleBackgroundWorkersSync();
      const refreshCanvasIfOpen = () => {
        if (currentPage === "schedules" && $("tp-pro-wf-canvas-workspace") && !$("tp-pro-wf-canvas-workspace").hidden) {
          if (typeof renderTpWfcProjectPalette === "function") renderTpWfcProjectPalette();
          if (typeof renderTpWfcInspector === "function") renderTpWfcInspector();
        }
      };
      if (!cache.projects.length && !tpProjectCardsCache.length) loadProjects({ skipCards: true }).then(refreshCanvasIfOpen).catch(() => null);
      if (!cache.runtimes.length && !tpDistEnvsCache.length) loadEnvironments({ skipDist: true }).then(refreshCanvasIfOpen).catch(() => null);
      if (IS_REAL_BROWSER && typeof loadWorkflows === "function") {
        await Promise.all([loadWorkflows().catch(() => null), loadSchedules({ skipExtras: true }).catch(() => null)]);
      } else {
        await loadSchedules().catch(() => null);
      }
      return;
    }
    if (pageName === "audit") {
      await loadAudit().catch(() => null);
      return;
    }
    if (pageName === "files") {
      await loadManagedFiles().catch(() => null);
      return;
    }
    if (pageName === "metrics") {
      await loadMetrics().catch(() => null);
      return;
    }
    if (pageName === "templates") {
      await loadTemplates().catch(() => null);
    }
  };
  const promise = runLoad().then(
    (res) => { if (pageLoadPromises.get(pageName) && pageLoadPromises.get(pageName).promise === promise) pageLoadPromises.delete(pageName); return res; },
    (err) => { if (pageLoadPromises.get(pageName) && pageLoadPromises.get(pageName).promise === promise) pageLoadPromises.delete(pageName); throw err; },
  );
  pageLoadPromises.set(pageName, { epoch, promise });
  return promise;
}

function hydrateSessionAndLoadWorkspace(me) {
  role = me.role;
  tpRole = me.tp_role || (me.role === "operator" ? "admin" : "readonly");
  syncServerClock(me);
  $("identity").textContent = formatDisplayActor(me) + " (" + tpRole + ")";
  syncIdentityBadges(formatDisplayActor(me), tpRole);
  applyAllowedPathsGuard(me.allowed_paths, tpRole);
  if ($("auth-panel")) $("auth-panel").hidden = true;
  if ($("tp-fullscreen-login")) $("tp-fullscreen-login").hidden = true;
  updatePermissions();
  applyAutoRefresh();
  if (IS_REAL_BROWSER) {
    pageLoadedAt.clear();
    pageLoadPromises.clear();
    if (typeof restorePageFromUrlHash === "function") restorePageFromUrlHash();
    return ensurePageLoaded(currentPage || "dashboard");
  }
  return Promise.all([
    loadHealth().catch(() => null),
    loadProjects().catch(() => null),
    loadWorkers().catch(() => null),
    loadTemplates().catch(() => null),
    loadRuns().catch(() => null),
    loadSchedules().catch(() => null),
    loadEnvironments().catch(() => null),
    loadManagedFiles().catch(() => null),
    loadMetrics().catch(() => null),
    loadAlerts().catch(() => null),
    loadAccess().catch(() => null),
    loadSettings().catch(() => null),
    loadAudit().catch(() => null),
  ]);
}

async function resumeTpCookieSession() {
  // The HttpOnly cookie is opaque to JS. Only /me, never a local identity or bridge fallback, can restore it.
  cookieSessionActive = true;
  if ($("tp-fs-retry")) $("tp-fs-retry").hidden = true;
  try {
    const me = await request("/api/v1/me");
    if (!me || !me.role) throw new Error("会话信息无效");
    if ($("tp-fs-status")) $("tp-fs-status").textContent = "";
    await hydrateSessionAndLoadWorkspace(me);
  } catch (error) {
    if (error.status === 401) cookieSessionActive = false;
    if ($("tp-fullscreen-login")) $("tp-fullscreen-login").hidden = false;
    if (error.status !== 401 && $("tp-fs-status")) {
      $("tp-fs-status").textContent = "暂时无法连接管理端，恢复后可重试已有会话，无需重新输入密码。";
      if ($("tp-fs-retry")) $("tp-fs-retry").hidden = false;
    }
  }
}
if ($("tp-fs-retry")) $("tp-fs-retry").addEventListener("click", resumeTpCookieSession);
if ((BRIDGE_LOGGED_OUT || BRIDGE_AUTH_REQUIRED) && IS_REAL_BROWSER) {
  if ($("tp-fullscreen-login")) $("tp-fullscreen-login").hidden = false;
} else if (IS_REAL_BROWSER && !bridgeSession) {
  resumeTpCookieSession();
} else if (bridgeSession) {
  // The bridge holds the credential; the page only learns the role.
  request("/api/v1/me").then((me) => hydrateSessionAndLoadWorkspace(me)).catch((error) => { fail(error); });
}
let metricsLivePollTimer = null;
let metricsIdleWatchTimer = null;
let metricsHydrateTimer = null;
let metricsLivePollInFlight = false;
let metricsLastLoadedAt = 0;
let metricsLastFilterSig = "";

function isMetricsOrDashboardViewActive() {
  if (!role) return false;
  if (typeof document === "undefined" || !document.body || document.hidden) return false;
  if (currentPage === "metrics") return true;
  if (currentPage === "dashboard") {
    if (!IS_REAL_BROWSER) return true;
    return tpActiveDashTab === "perf";
  }
  return false;
}

function stopMetricsLivePoll() {
  if (metricsLivePollTimer) { clearTimeout(metricsLivePollTimer); metricsLivePollTimer = null; }
  if (metricsIdleWatchTimer) { clearTimeout(metricsIdleWatchTimer); metricsIdleWatchTimer = null; }
  if (metricsHydrateTimer) { clearTimeout(metricsHydrateTimer); metricsHydrateTimer = null; }
}

function scheduleMetricsLivePoll(activeRunsCount) {
  stopMetricsLivePoll();
  if (!IS_REAL_BROWSER || !isMetricsOrDashboardViewActive()) return;
  const epoch = authEpoch;
  if (Number(activeRunsCount || 0) > 0) {
    metricsLivePollTimer = setTimeout(async () => {
      metricsLivePollTimer = null;
      if (epoch !== authEpoch || !isMetricsOrDashboardViewActive() || metricsLivePollInFlight) return;
      metricsLivePollInFlight = true;
      try {
        await loadMetrics({ silent: true });
      } catch (_) {
      } finally {
        metricsLivePollInFlight = false;
      }
    }, 2500);
  } else {
    metricsIdleWatchTimer = setTimeout(async () => {
      metricsIdleWatchTimer = null;
      if (epoch !== authEpoch || !isMetricsOrDashboardViewActive() || metricsLivePollInFlight) return;
      try {
        const probe = await request("/api/v1/runs?limit=5");
        if (epoch !== authEpoch || !isMetricsOrDashboardViewActive()) return;
        const list = Array.isArray(probe && probe.runs) ? probe.runs : [];
        const anyActive = list.some((r) => ACTIVE_STATES.has(r && r.state));
        if (anyActive) {
          await loadMetrics({ silent: true });
          return;
        }
      } catch (_) {}
      if (epoch === authEpoch && isMetricsOrDashboardViewActive()) scheduleMetricsLivePoll(0);
    }, 5000);
  }
}

if (IS_REAL_BROWSER && typeof document !== "undefined" && typeof document.addEventListener === "function") {
  document.addEventListener("visibilitychange", () => {
    if (document.hidden) {
      stopMetricsLivePoll();
      if (typeof stopTpTasksPoll === "function") stopTpTasksPoll();
    } else if (!role) {
      stopMetricsLivePoll();
      if (typeof stopTpTasksPoll === "function") stopTpTasksPoll();
    } else if (isMetricsOrDashboardViewActive()) {
      loadMetrics({ silent: true }).catch(() => null);
    } else if (document.querySelector('.page[data-view="runs"].active, .page[data-view="schedules"].active')
        && typeof loadTpTasksList === "function") {
      loadTpTasksList().catch(() => null);
    }
  });
  if (typeof window !== "undefined" && typeof window.addEventListener === "function") {
    window.addEventListener("focus", () => {
      if (document.hidden || !role) return;
      if (typeof tpTaskStripActiveDragCount === "number" && tpTaskStripActiveDragCount > 0) return;
      if (document.querySelector('.page[data-view="runs"].active, .page[data-view="schedules"].active')
          && typeof loadTpTasksList === "function"
          && Date.now() - tpTasksLastLoadAt >= 8000) {
        loadTpTasksList().catch(() => null);
      }
    });
  }
}

function formatMetricBytes(bytes) {
  const n = Number(bytes || 0);
  if (!Number.isFinite(n) || n <= 0) return "0 B";
  if (n >= 1024 * 1024 * 1024) return (n / (1024 * 1024 * 1024)).toFixed(2) + " GB";
  if (n >= 1024 * 1024) return (n / (1024 * 1024)).toFixed(2) + " MB";
  if (n >= 1024) return (n / 1024).toFixed(1) + " KB";
  return Math.round(n) + " B";
}

function formatMetricDurationMs(ms) {
  const n = Number(ms || 0);
  if (!Number.isFinite(n) || n <= 0) return "0 ms";
  if (n >= 60000) {
    const mins = Math.floor(n / 60000);
    const secs = Math.round((n % 60000) / 1000);
    return mins + "分" + secs + "秒";
  }
  if (n >= 1000) return (n / 1000).toFixed(1) + " s";
  return Math.round(n) + " ms";
}

const metricSelections = new Map();
const metricBulkDeleteIds = Object.freeze({project:"metrics-projects-delete", worker:"metrics-workers-delete", hour:"metrics-hourly-delete", run:"metrics-runs-delete"});
let metricSelectionFilter = null;
let metricLoadSeq = 0;
let metricDeletionBusy = false;
function canDeleteMetrics() {
  if (!operator()) return false;
  if (isAdminOperator() || !Array.isArray(currentAllowedPaths) || !currentAllowedPaths.length) return true;
  return currentAllowedPaths.includes("*") || currentAllowedPaths.includes("/") || currentAllowedPaths.includes("/metrics");
}
function renderMetricTable(id, kind, items, keyOf, cells, filter) {
  const selected = metricSelections.get(kind) || new Set();
  metricSelections.set(kind, selected);
  const eligible = (row) => kind !== "run" || ["SUCCEEDED", "FAILED", "TIMED_OUT", "CANCELLED", "LOST"].includes(row.state);
  const valid = new Set(items.filter(eligible).map(keyOf));
  for (const k of selected) if (!valid.has(k)) selected.delete(k);
  const bulk = $(metricBulkDeleteIds[kind]);
  function sync() {
    if (bulk) {
      bulk.textContent = "删除勾选（" + selected.size + "）";
      const condOff = !selected.size || metricDeletionBusy || !canDeleteMetrics();
      if (bulk.dataset) bulk.dataset.condDisabled = condOff ? "true" : "";
      bulk.disabled = !canDeleteMetrics() || condOff;
    }
  }
  async function remove(keys) {
    if (!canDeleteMetrics() || metricDeletionBusy || !keys.length) return;
    if (keys.length > 100) { showToast("一次最多选择 100 行", "warn"); return; }
    metricDeletionBusy = true; sync();
    try {
      const scope = { kind, keys, project_id: filter.project || null, worker_id: filter.worker || null };
      const pre = await post("/api/v1/metrics/deletions/preview", scope);
      if (!pre.count) { showToast("没有符合条件的已结束 Run 指标"); return; }
      const ok = await spConfirm("匹配整个所选范围（不限本页），将永久移除 " + pre.count + " 个已结束 Run 的指标。四张表、统计图会一起更新；保留任务、原始日志和新产生的数据。", {title: "确认删除采集指标？", confirmText:"删除 " + pre.count + " 个 Run 指标"});
      if (!ok) return;
      const res = await post("/api/v1/metrics/deletions/confirm", {...scope, expected_count:pre.count, expected_digest:pre.snapshot_sha256});
      keys.forEach(k => selected.delete(k));
      showToast("已删除 " + res.deleted_count + " 个 Run 的指标");
      await loadMetrics();
    } catch (err) {
      if (err.status === 409) showToast("指标范围已变化，请刷新并重新确认。", "warn");
      else if (err.status === 413) showToast("所选范围超过一万个 Run，请缩小筛选。", "warn");
      else fail(err);
    } finally {
      metricDeletionBusy = false;
      for (const [tableKind, tableId] of [["run","metrics-runs"],["hour","metrics-hourly"],["project","metrics-projects"],["worker","metrics-workers"]]) {
        const btn = $(tableId + "-delete");
        if (btn) {
          const condOff = !metricSelections.get(tableKind)?.size || !canDeleteMetrics();
          if (btn.dataset) btn.dataset.condDisabled = condOff ? "true" : "";
          btn.disabled = !canDeleteMetrics() || condOff;
        }
      }
    }
  }
  if (bulk) bulk.onclick = () => remove(Array.from(selected));
  sync();
  table(id, items, (row) => {
    const key = keyOf(row), canElig = eligible(row), can = canDeleteMetrics() && canElig;
    const box = document.createElement("input"); box.type="checkbox"; box.checked=selected.has(key); box.disabled=!can;
    box.setAttribute("aria-label", "选择指标 " + key); box.addEventListener("change", () => { if (box.checked) selected.add(key); else selected.delete(key); sync(); });
    const del = button("删除指标", () => remove([key]), true, "danger-button");
    if (del.dataset) del.dataset.condDisabled = !can ? "true" : "";
    del.disabled = !can;
    return [box, ...cells(row), del];
  });
}

function setMetricsStatus(text, tone = "", retryFn = null) {
  const el = $("metrics-status");
  if (!el) return;
  el.textContent = "";
  if (el.classList) {
    el.classList.remove("sp-metrics-live-badge", "is-loading", "is-hydrating", "is-error");
    if (tone) el.classList.add(tone);
  }
  const msgSpan = document.createElement("span");
  msgSpan.textContent = text;
  el.appendChild(msgSpan);
  if (typeof retryFn === "function") {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "secondary-button sp-metrics-retry-btn";
    btn.textContent = "重试";
    btn.addEventListener("click", () => retryFn());
    el.appendChild(btn);
  }
}

function renderMetricsSkeleton() {
  const kpiIds = ["metric-runs", "metric-requests", "metric-items", "metric-bytes", "metric-backlog"];
  const noteIds = ["metric-runs-note", "metric-requests-note", "metric-items-note", "metric-bytes-note", "metric-backlog-note"];
  for (const id of kpiIds) {
    const el = $(id);
    if (!el) continue;
    el.textContent = "";
    const bar = document.createElement("span");
    bar.className = "sp-skel sp-skel-kpi";
    bar.setAttribute("aria-hidden", "true");
    el.appendChild(bar);
  }
  for (const id of noteIds) {
    const el = $(id);
    if (!el) continue;
    el.textContent = "";
    const bar = document.createElement("span");
    bar.className = "sp-skel sp-skel-sub";
    bar.setAttribute("aria-hidden", "true");
    el.appendChild(bar);
  }
  for (const stageId of ["metrics-trend-chart", "metrics-worker-chart"]) {
    const st = $(stageId);
    if (!st) continue;
    st.textContent = "";
    const box = document.createElement("div");
    box.className = "sp-skel sp-skel-chart";
    box.setAttribute("aria-hidden", "true");
    st.appendChild(box);
  }
  for (const [tblId, cols] of [["metrics-projects", 11], ["metrics-workers", 11], ["metrics-hourly", 10], ["metrics-runs", 11]]) {
    const tbl = $(tblId);
    const tb = tbl && tbl.tBodies && tbl.tBodies[0];
    if (!tb) continue;
    tb.textContent = "";
    for (let r = 0; r < 3; r += 1) {
      const tr = document.createElement("tr");
      for (let c = 0; c < cols; c += 1) {
        const td = document.createElement("td");
        const bar = document.createElement("span");
        bar.className = "sp-skel sp-skel-row-cell";
        bar.setAttribute("aria-hidden", "true");
        td.appendChild(bar);
        tr.appendChild(td);
      }
      tb.appendChild(tr);
    }
  }
  setMetricsStatus("⏳ 正在聚合采集指标…", "is-loading");
}

async function loadMetrics(opts = {}) {
  const proj = $("metrics-project").value.trim();
  const wrk = $("metrics-worker").value.trim();
  if (proj && !/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(proj)) throw new Error("请输入合法 project_id 筛选");
  if (wrk && !/^[A-Za-z0-9._-]{1,128}$/.test(wrk)) throw new Error("请输入合法 worker_id 筛选");
  const groupFilter = {project:proj, worker:wrk};
  const signature = JSON.stringify(groupFilter);
  if (opts && opts.respectTtl && !opts.force && cache.metrics && cache.metrics.telemetry_hydrating !== true && metricsLastFilterSig === signature && (Date.now() - metricsLastLoadedAt) < 8000) {
    if (IS_REAL_BROWSER && !cache.masterHostLive && role && typeof loadWorkers === "function") {
      loadWorkers().catch(() => null);
    }
    scheduleMetricsLivePoll(Number((cache.metrics.summary && cache.metrics.summary.active_runs) ?? 0));
    return cache.metrics;
  }
  const seq = ++metricLoadSeq;
  if (metricsHydrateTimer) { clearTimeout(metricsHydrateTimer); metricsHydrateTimer = null; }
  if (IS_REAL_BROWSER && !cache.masterHostLive && role && typeof loadWorkers === "function") {
    loadWorkers().catch(() => null);
  }
  if (!opts || !opts.silent) {
    if (!cache.metrics) {
      renderMetricsSkeleton();
    } else {
      setMetricsStatus("⏳ 正在刷新采集指标…", "is-loading");
    }
  }
  const qs = ["limit=100"];
  if (proj) qs.push("project_id=" + segment(proj));
  if (wrk) qs.push("worker_id=" + segment(wrk));
  let body;
  try {
    body = await request("/api/v1/metrics?" + qs.join("&"));
  } catch (err) {
    if (seq === metricLoadSeq) {
      setMetricsStatus("加载采集指标失败：" + (err && err.message ? err.message : "请求失败"), "is-error", () => {
        loadMetrics({ force: true, swallowError: true }).catch(() => null);
      });
    }
    if (opts && opts.swallowError) return null;
    throw err;
  }
  if (seq !== metricLoadSeq) return;
  if (metricSelectionFilter !== signature) { metricSelections.clear(); metricSelectionFilter = signature; }
  cache.metrics = body;
  metricsLastLoadedAt = Date.now();
  metricsLastFilterSig = signature;
  const sum = body.summary || {};
  const tel = body.telemetry || {};
  const activeCnt = Number(sum.active_runs ?? 0);
  $("metric-runs").textContent = String(sum.total_runs ?? 0);
  const runExtras = [];
  if (sum.cancelled_runs) runExtras.push("取消 " + sum.cancelled_runs);
  if (sum.timed_out_runs) runExtras.push("超时 " + sum.timed_out_runs);
  if (sum.lost_runs) runExtras.push("失联 " + sum.lost_runs);
  $("metric-runs-note").textContent = "终态成功率 " + (sum.success_rate_pct ?? 0) + "% · 成功 " + (sum.succeeded_runs ?? 0) + " / 失败 " + (sum.failed_runs ?? 0) + (runExtras.length ? (" · " + runExtras.join(" / ")) : "");
  $("metric-requests").textContent = (tel.requests_succeeded ?? 0) + " / " + (tel.requests_total ?? 0);
  $("metric-requests-note").textContent = "失败 " + (tel.requests_failed ?? 0) + " · 重试 " + (tel.requests_retried ?? 0);
  $("metric-items").textContent = String(tel.items_succeeded ?? 0);
  $("metric-items-note").textContent = "失败 " + (tel.items_failed ?? 0) + " · 入库成 " + (tel.stored_succeeded ?? 0) + "/败 " + (tel.stored_failed ?? 0) + "/重 " + (tel.stored_duplicates ?? 0) + " · 解析/管道错 " + ((tel.parse_errors ?? 0) + (tel.pipeline_errors ?? 0));
  const rawBytes = Number(tel.bytes_crawled ?? 0);
  $("metric-bytes").textContent = formatMetricBytes(rawBytes);
  $("metric-bytes").title = rawBytes.toLocaleString() + " B";
  $("metric-bytes-note").textContent = "平均耗时 " + formatMetricDurationMs(sum.avg_duration_ms ?? 0) + " · 结构化 Run " + (tel.structured_runs ?? 0);
  $("metric-backlog").textContent = String(sum.leased_backlog_runs ?? 0);
  $("metric-backlog-note").textContent = (activeCnt > 0 ? "⚡ 当前活动 Run " : "当前活动 Run ") + activeCnt;
  if (body.telemetry_hydrating === true) {
    const doneCnt = Number(body.telemetry_hydrated_count ?? 0);
    const totCnt = Number(body.telemetry_total_count ?? sum.total_runs ?? 0);
    if ($("metrics-status")) {
      setMetricsStatus("⚡ 正在后台补全历史遥测 (" + doneCnt + "/" + totCnt + ")…", "is-hydrating");
    }
    stopMetricsLivePoll();
    if (isMetricsOrDashboardViewActive()) {
      metricsHydrateTimer = setTimeout(() => {
        metricsHydrateTimer = null;
        if (isMetricsOrDashboardViewActive()) loadMetrics({ silent: true, force: true, swallowError: true }).catch(() => null);
      }, 1500);
    }
  } else if ($("metrics-status")) {
    if (activeCnt > 0) {
      const nowD = new Date(Date.now() + (serverOffsetSeconds || 0) * 1000);
      const hhmmss = pad2(nowD.getUTCHours()) + ":" + pad2(nowD.getUTCMinutes()) + ":" + pad2(nowD.getUTCSeconds());
      setMetricsStatus("已聚合 " + (sum.total_runs ?? 0) + " 条 Run 指标 · ⚡ 运行中自动刷新 (2.5s · " + hhmmss + ")", "sp-metrics-live-badge");
    } else {
      setMetricsStatus("已聚合 " + (sum.total_runs ?? 0) + " 条 Run 指标");
    }
  }
  renderMetricTable("metrics-projects", "project", body.by_project || [], p => p.project_id, (p) => [
    p.project_id, p.total_runs, p.succeeded_runs, p.failed_runs,
    p.cancelled_runs, p.leased_runs, p.requests_succeeded, p.items_succeeded, formatMetricBytes(p.bytes_crawled),
  ], groupFilter);
  renderMetricTable("metrics-workers", "worker", body.by_worker || [], w => w.worker_id, (w) => [
    w.worker_id, w.online ? "ONLINE" : "offline", w.total_runs, w.succeeded_runs,
    w.failed_runs, w.cancelled_runs, w.leased_runs, w.items_succeeded, formatMetricBytes(w.bytes_crawled),
  ], groupFilter);
  renderMetricTable("metrics-hourly", "hour", body.hourly_series || [], h => h.hour_bucket, (h) => [
    h.hour_bucket, h.total_runs, h.succeeded_runs, h.failed_runs,
    h.cancelled_runs, h.requests_succeeded, h.items_succeeded, formatMetricBytes(h.bytes_crawled),
  ], groupFilter);
  renderMetricTable("metrics-runs", "run", body.recent_runs || [], r => r.run_id, (r) => {
    const progTxt = r.progress_total > 0
      ? (" · 进度 " + (r.progress_current ?? 0) + "/" + r.progress_total + " (" + (r.progress_pct ?? 0) + "%)")
      : "";
    const reqTot = (r.requests_succeeded || 0) + (r.requests_failed || 0);
    const rateSrc = (r.task_success_rate_pct !== null && r.task_success_rate_pct !== undefined)
      ? r.task_success_rate_pct
      : r.route_success_rate_pct;
    const rateVal = rateSrc !== null && rateSrc !== undefined
      ? rateSrc
      : (reqTot > 0 ? Number(((r.requests_succeeded || 0) * 100 / reqTot).toFixed(1)) : null);
    const rateTxt = rateVal !== null ? (" · 成功率 " + rateVal + "%") : "";
    const emptyCnt = Number(r.empty_results ?? r.no_nonstop_routes ?? 0);
    const techCnt = Number(r.technical_failures || 0);
    const failBreak = (emptyCnt > 0 || techCnt > 0)
      ? (" [" + (emptyCnt > 0 ? ("空结果" + emptyCnt + "/") : "") + "异常" + techCnt + "]")
      : "";
    return [
      button(short(r.run_id, 14), () => loadRun(r.run_id), false, "text-button"),
      r.project_id, r.worker_id || "-", stateNode(r.state),
      r.duration_ms !== null && r.duration_ms !== undefined ? r.duration_ms : "-",
      r.requests_succeeded + " / " + r.requests_failed + rateTxt + failBreak + (r.requests_retried ? (" (重试 " + r.requests_retried + ")") : ""),
      r.items_succeeded + " / " + r.items_failed + " · 入库 " + (r.stored_succeeded ?? 0) + "/" + (r.stored_failed ?? 0) + "/重" + (r.stored_duplicates ?? 0) + progTxt,
      formatMetricBytes(r.bytes_crawled), r.created_at,
    ];
  }, groupFilter);
  renderMetricsCharts(body);
  if (!IS_REAL_BROWSER || currentPage === "runs") renderRunsTableOnly();
  scheduleDashboardUpdate();
  if (!IS_REAL_BROWSER || currentPage === "runs") renderRunsTenWindowsAndSpiderDrilldown();
  if (body.telemetry_hydrating !== true) {
    scheduleMetricsLivePoll(activeCnt);
  }
  return body;
}

let currentMetricsGranularity = "1h";
function buildGranularityBuckets(body, gran) {
  const stepMap = {
    "5m": 300, "10m": 600, "30m": 1800, "1h": 3600, "6h": 21600,
    "12h": 43200, "1d": 86400, "7d": 604800, "15d": 1296000, "30d": 2592000,
  };
  const stepSec = stepMap[gran] || 3600;
  const hasFilter = Boolean(($("metrics-project") && $("metrics-project").value.trim()) || ($("metrics-worker") && $("metrics-worker").value.trim()));
  const rawRuns = Array.isArray(body && body.recent_runs)
    ? body.recent_runs
    : (hasFilter ? [] : (cache.runs || []));
  const parsedTimes = rawRuns.map((r) => Date.parse(r.created_at || "")).filter(Number.isFinite);
  const nowMs = parsedTimes.length ? Math.max(...parsedTimes) : Date.now();
  const buckets = [];
  for (let i = 7; i >= 0; i--) {
    const endMs = nowMs - i * stepSec * 1000;
    const startMs = endMs - stepSec * 1000;
    const d = new Date(endMs + serverOffsetSeconds * 1000);
    const mo = pad2(d.getUTCMonth() + 1);
    const dy = pad2(d.getUTCDate());
    const hr = pad2(d.getUTCHours());
    const mi = pad2(d.getUTCMinutes());
    const label = ["1d", "7d", "15d", "30d"].includes(gran) ? (mo + "-" + dy) : (mo + "-" + dy + " " + hr + ":" + mi);
    buckets.push({ startMs, endMs, label, total_runs: 0, succeeded_runs: 0, requests_succeeded: 0, items_succeeded: 0, bytes_crawled: 0 });
  }
  for (const r of rawRuns) {
    const tMs = Date.parse(r.created_at || "");
    if (!Number.isFinite(tMs)) continue;
    const target = buckets.find((b) => tMs >= b.startMs && tMs <= b.endMs);
    if (!target) continue;
    target.total_runs += 1;
    if (r.state === "SUCCEEDED") target.succeeded_runs += 1;
    if (r.state !== "LEASED" && r.state !== "LOST") {
      target.requests_succeeded += Number(r.requests_succeeded || 0);
      target.items_succeeded += Number(r.items_succeeded || 0);
      target.bytes_crawled += Number(r.bytes_crawled || 0);
    }
  }
  if (Array.isArray(body.hourly_series) && body.hourly_series.length && buckets.every((b) => b.total_runs === 0)) {
    body.hourly_series.slice(0, 8).reverse().forEach((h, idx) => {
      if (buckets[idx]) {
        buckets[idx].total_runs = Number(h.total_runs || 0);
        buckets[idx].succeeded_runs = Number(h.succeeded_runs || 0);
        buckets[idx].requests_succeeded = Number(h.requests_succeeded || 0);
        buckets[idx].items_succeeded = Number(h.items_succeeded || 0);
        buckets[idx].bytes_crawled = Number(h.bytes_crawled || 0);
      }
    });
  }
  return buckets;
}

function renderDashThroughput(stage, body, mode="items_succeeded") {
  stage.textContent="";const defs=[["items_succeeded","采集条数","条"],["bytes_crawled","采集字节","B"],["total_runs","运行次数","次"]];
  const kind=defs.find(k=>k[0]===mode)||defs[0]; const select=document.createElement("select");select.setAttribute("aria-label","吞吐分布指标");
  for(const [key,txt] of defs) {const o=document.createElement("option");o.value=key;o.textContent=txt;select.appendChild(o);}select.value=kind[0];
  select.addEventListener("change",()=>{stage.dataset.metric=select.value;renderDashThroughput(stage,body,select.value);stage.children[0]?.focus?.();});stage.appendChild(select);
  const groups=[["节点",body.by_worker||[],"worker_id"],["项目",body.by_project||[],"project_id"]];
  if($("metrics-worker-meta")) $("metrics-worker-meta").textContent=`${groups[0][1].length} 节点 · ${groups[1][1].length} 项目 · 各组独立合计`;
  const grid=document.createElement("div");grid.className="sp-throughput-grid";stage.appendChild(grid);
  for(const [group,rows,id] of groups) {
    const panel=document.createElement("section"); const h=document.createElement("h4");h.textContent=group+" · "+kind[1];panel.appendChild(h);
    const box=document.createElement("div");box.className="sp-throughput-rows";panel.appendChild(box);grid.appendChild(panel);
    const amount=(row)=>Math.max(0,Number(row[kind[0]])||0);const total=rows.reduce((v,r)=>v+amount(r),0);
    if(!rows.length){emptyText(box,"当前样本无"+group+"记录");continue;}
    for(const row of [...rows].sort((a,b)=>amount(b)-amount(a))) {
      const val=amount(row), share=total?(100*val/total):0;const name=String(row[id]||"未分配");
      const el=document.createElement("button");el.type="button";el.className="sp-throughput-row";
      const label=document.createElement("strong");label.textContent=name;el.appendChild(label);
      const text=document.createElement("span");text.textContent=val.toLocaleString()+" "+kind[2]+" · "+(total?share.toFixed(1)+"%":"—");el.appendChild(text);
      const meter=document.createElement("i"); const ink=document.createElement("b");if(ink.style) ink.style.width=share+"%";meter.appendChild(ink);el.appendChild(meter);
      dashInspect(el,group+" · "+name,`${kind[1]} ${val.toLocaleString()} ${kind[2]} / ${total.toLocaleString()} ${kind[2]} · 当前分组${total?"占比 "+share.toFixed(1)+"%":"无总量"} · 运行 ${row.total_runs??0} 次`,null,!IS_REAL_BROWSER);box.appendChild(el);
    }
  }
}

function renderMetricsCharts(body) {
  const trendStage = $("metrics-trend-chart");
  const workerStage = $("metrics-worker-chart");
  if (trendStage) {
    trendStage.textContent = "";
    const granNames = {
      "5m": "5分钟粒度", "10m": "10分钟粒度", "30m": "半小时粒度", "1h": "1小时粒度",
      "6h": "6小时粒度", "12h": "12小时粒度", "1d": "1天粒度", "7d": "7天粒度",
      "15d": "15天粒度", "30d": "30天粒度",
    };
    const rawSeries = buildGranularityBuckets(body, currentMetricsGranularity);
    if ($("metrics-trend-meta")) {
      $("metrics-trend-meta").textContent = (granNames[currentMetricsGranularity] || "1小时粒度") + " · 8 个连续时间切片";
    }
    if (body && body.summary && Number(body.summary.total_runs || 0) === 0 && rawSeries.every((h) => Number(h.total_runs || 0) === 0)) {
      const emptyBox = document.createElement("div");
      emptyBox.className = "sp-metrics-empty-chart";
      emptyBox.textContent = "当前筛选条件下暂无采集记录 · 可切换时间粒度或重置筛选";
      trendStage.appendChild(emptyBox);
    } else {
    const svg = svgEl("svg", { viewBox: "0 0 1100 246", class: "cyber-svg-chart sp-metrics-trend-svg", role: "presentation" });
    const defs = svgEl("defs");
    const areaGrad = svgEl("linearGradient", { id: "metricsAreaGrad", x1: "0%", y1: "0%", x2: "0%", y2: "100%" });
    areaGrad.appendChild(svgEl("stop", { offset: "0%", "stop-color": "#0071e3", "stop-opacity": "0.28" }));
    areaGrad.appendChild(svgEl("stop", { offset: "65%", "stop-color": "#0ea5e9", "stop-opacity": "0.08" }));
    areaGrad.appendChild(svgEl("stop", { offset: "100%", "stop-color": "#0ea5e9", "stop-opacity": "0.0" }));
    defs.appendChild(areaGrad);
    const barGrad = svgEl("linearGradient", { id: "metricsBarGrad", x1: "0%", y1: "0%", x2: "0%", y2: "100%" });
    barGrad.appendChild(svgEl("stop", { offset: "0%", "stop-color": "#3b82f6", "stop-opacity": "0.34" }));
    barGrad.appendChild(svgEl("stop", { offset: "100%", "stop-color": "#60a5fa", "stop-opacity": "0.10" }));
    defs.appendChild(barGrad);
    svg.appendChild(defs);

    const baseLineY = 180;
    const topLineY = 36;
    for (const [y, label] of [[36, "100%"], [84, "66%"], [132, "33%"], [180, "0%"]]) {
      svg.appendChild(svgEl("line", {
        x1: 54, y1: y, x2: 1064, y2: y,
        stroke: "#94a3b8", "stroke-opacity": y === baseLineY ? "0.34" : "0.20",
        ...(y === baseLineY ? {} : { "stroke-dasharray": "3 4" }),
      }));
      const yl = svgEl("text", { x: 44, y: y + 4, "text-anchor": "end", fill: "#6e6e73", class: "svg-muted", "font-size": "11", "font-weight": "600" });
      yl.textContent = label;
      svg.appendChild(yl);
    }
    const maxVol = Math.max(1, ...rawSeries.map((h) => Number(h.items_succeeded || 0) || Number(h.requests_succeeded || 0)));
    const maxRuns = Math.max(1, ...rawSeries.map((h) => Number(h.total_runs || 0)));
    const spanX = 940 / Math.max(rawSeries.length - 1, 1);
    const volPts = [];
    const ratePts = [];
    rawSeries.forEach((h, i) => {
      const x = Math.round(90 + (rawSeries.length === 1 ? 470 : i * spanX));
      const vol = Number(h.items_succeeded || 0) || Number(h.requests_succeeded || 0);
      const vy = Math.round(baseLineY - (vol / maxVol) * (baseLineY - topLineY - 8));
      const tot = Math.max(1, Number(h.total_runs || 0));
      const rate = h.total_runs > 0 ? Math.min(1, Math.max(0, Number(h.succeeded_runs || 0) / tot)) : 0;
      const ry = Math.round(baseLineY - rate * (baseLineY - topLineY));
      const barH = h.total_runs > 0 ? Math.max(8, Math.round((Number(h.total_runs || 0) / maxRuns) * 108)) : 3;
      const bg = svgEl("g", { class: "sp-trend-slice" });
      bg.appendChild(svgEl("rect", { x: x - 28, y: 26, width: 56, height: 162, fill: "transparent" }));
      bg.appendChild(svgEl("rect", {
        x: x - 14, y: baseLineY - barH, width: 28, height: barH, rx: 6,
        fill: h.total_runs > 0 ? "url(#metricsBarGrad)" : "rgba(148, 163, 184, 0.16)",
      }));
      attachSvgTooltip(
        bg,
        "时间段 " + (h.label || h.hour_bucket || "-"),
        "运行: " + h.total_runs + " 次 (成功 " + h.succeeded_runs + " 次, 运行成功率 " + Math.round(rate * 100) + "%) · 请求成功: " + h.requests_succeeded + " · 采集数据: " + h.items_succeeded + " 条",
        null,
        "metrics-trend-meta",
      );
      svg.appendChild(bg);
      volPts.push([x, vy, vol, h]);
      ratePts.push([x, ry, Math.round(rate * 100)]);
    });
    const smoothPath = (pts) => {
      if (pts.length < 2) return "";
      let d = "M " + pts[0][0] + " " + pts[0][1];
      for (let i = 0; i < pts.length - 1; i += 1) {
        const p0 = pts[Math.max(0, i - 1)];
        const p1 = pts[i];
        const p2 = pts[i + 1];
        const p3 = pts[Math.min(pts.length - 1, i + 2)];
        const clampY = (yVal) => Math.max(topLineY - 2, Math.min(baseLineY, Math.round(yVal * 10) / 10));
        const cp1x = Math.round((p1[0] + (p2[0] - p0[0]) / 6) * 10) / 10;
        const cp1y = clampY(p1[1] + (p2[1] - p0[1]) / 6);
        const cp2x = Math.round((p2[0] - (p3[0] - p1[0]) / 6) * 10) / 10;
        const cp2y = clampY(p2[1] - (p3[1] - p1[1]) / 6);
        d += " C " + cp1x + " " + cp1y + ", " + cp2x + " " + cp2y + ", " + p2[0] + " " + p2[1];
      }
      return d;
    };
    if (volPts.length > 1) {
      const volLineD = smoothPath(volPts);
      const areaD = volLineD + " L " + volPts[volPts.length - 1][0] + " " + baseLineY + " L " + volPts[0][0] + " " + baseLineY + " Z";
      svg.appendChild(svgEl("path", { d: areaD, fill: "url(#metricsAreaGrad)" }));
      svg.appendChild(svgEl("path", { d: volLineD, fill: "none", stroke: "#0071e3", class: "sp-svg-vol-line", "stroke-width": "2.8", "stroke-linecap": "round", "stroke-linejoin": "round" }));
      svg.appendChild(svgEl("polyline", { points: ratePts.map((p) => p[0] + "," + p[1]).join(" "), fill: "none", stroke: "#10b981", "stroke-width": "2.2", "stroke-dasharray": "5 4", "stroke-linecap": "round", "stroke-linejoin": "round" }));
    }
    volPts.forEach(([x, vy, vol, h], idx) => {
      const [rx, ry] = ratePts[idx];
      svg.appendChild(svgEl("circle", { cx: x, cy: vy, r: vol > 0 ? 4.5 : 3.2, fill: "#0071e3", stroke: "#ffffff", "stroke-width": "1.8", class: "sp-svg-vol-dot" }));
      svg.appendChild(svgEl("circle", { cx: rx, cy: ry, r: h.total_runs > 0 ? 3.8 : 2.8, fill: "#10b981", stroke: "#ffffff", "stroke-width": "1.4", class: "sp-svg-rate-dot" }));
      if (vol > 0 || h.total_runs > 0 || idx === volPts.length - 1) {
        const labelX = Math.max(96, Math.min(1004, x));
        const labelY = Math.min(162, Math.max(20, vy - 12));
        const vText = svgEl("text", { x: labelX, y: labelY, "text-anchor": "middle", fill: "#0066cc", class: "svg-ink", "font-size": "11", "font-weight": "700" });
        vText.textContent = h.total_runs + "次/" + vol + "条";
        svg.appendChild(vText);
      }
      const shortHour = h.label || String(h.hour_bucket || "-").slice(5, 16);
      const xl = svgEl("text", { x, y: 204, "text-anchor": "middle", fill: "#6e6e73", class: "svg-muted", "font-size": "11", "font-weight": "600" });
      xl.textContent = shortHour;
      svg.appendChild(xl);
    });
    const legGroup = svgEl("g", { class: "sp-svg-legend" });
    legGroup.appendChild(svgEl("rect", { x: 54, y: 223, width: 10, height: 10, rx: 3, fill: "#3b82f6", "fill-opacity": "0.45" }));
    const leg1 = svgEl("text", { x: 70, y: 232, fill: "#6e6e73", class: "svg-muted", "font-size": "11", "font-weight": "600" });
    leg1.textContent = "蓝柱: 时间段运行次数";
    legGroup.appendChild(leg1);
    legGroup.appendChild(svgEl("circle", { cx: 212, cy: 228, r: 4.5, fill: "#0071e3" }));
    const leg2 = svgEl("text", { x: 223, y: 232, fill: "#6e6e73", class: "svg-muted", "font-size": "11", "font-weight": "600" });
    leg2.textContent = "蓝色曲线: 采集数据条数";
    legGroup.appendChild(leg2);
    legGroup.appendChild(svgEl("line", { x1: 372, y1: 228, x2: 392, y2: 228, stroke: "#10b981", "stroke-width": "2.4", "stroke-dasharray": "4 3" }));
    const leg3 = svgEl("text", { x: 400, y: 232, fill: "#6e6e73", class: "svg-muted", "font-size": "11", "font-weight": "600" });
    leg3.textContent = "翠绿虚线: 运行成功率%";
    legGroup.appendChild(leg3);
    svg.appendChild(legGroup);
    trendStage.appendChild(svg);
    }
  }

  if (workerStage) renderDashThroughput(workerStage,body,workerStage.dataset.metric||"items_succeeded");
}

async function loadAlerts(opts = {}) {
  const body = await request("/api/v1/alerts?limit=50");
  cache.alertRules = body.rules || [];
  cache.alertEvents = body.alerts || [];
  scheduleDashboardUpdate();
  $("alert-rules-count").textContent = cache.alertRules.length + " 条规则";
  $("alert-events-count").textContent = cache.alertEvents.length + " 条告警事件";
  table("alert-rules", cache.alertRules, (r) => {
    const scope = (r.worker_id || "全部Worker") + " / " + (r.project_id || "全部项目");
    const cond = r.condition_kind + " >= " + r.threshold + " (" + r.window_minutes + "m)";
    const last = document.createElement("div"); last.className = "row-actions";
    if (r.last_alert_status) {
      last.appendChild(pill(r.last_alert_status));
      const small = document.createElement("small");
      small.textContent = "观测 " + (r.last_observed_value ?? "-") + " · 触发 " + (r.firing_count ?? 0) + " 次";
      last.appendChild(small);
    } else {
      const none = document.createElement("span"); none.textContent = "尚未判定"; last.appendChild(none);
    }
    const actions = document.createElement("div"); actions.className = "row-actions";
    if (r.enabled) {
      actions.appendChild(button("立即判定", () => evaluateAlertRuleNow(r.rule_id), true, "text-button"));
    }
    actions.appendChild(button(r.enabled ? "停用" : "启用", () => toggleAlertRuleState(r.rule_id, !r.enabled), true, "text-button"));
    return [r.rule_id, r.name, cond, scope, pill(r.severity), pill(r.status), last, actions];
  });
  table("alert-events", cache.alertEvents, (e) => {
    const stCell = document.createElement("div"); stCell.className = "row-actions";
    stCell.appendChild(pill(e.status));
    stCell.appendChild(pill(e.severity));
    const sample = document.createElement("div"); sample.className = "row-actions";
    if (e.sample_run_id) {
      sample.appendChild(button(short(e.sample_run_id, 14), () => loadRun(e.sample_run_id), false, "text-button"));
    }
    if (e.sample_worker_id) {
      const sp = document.createElement("span"); sp.textContent = e.sample_worker_id; sample.appendChild(sp);
    }
    if (!e.sample_run_id && !e.sample_worker_id) {
      const dash = document.createElement("span"); dash.textContent = "-"; sample.appendChild(dash);
    }
    const ackText = e.acknowledged
      ? "已确认 (" + (e.ack_actor_id || "-") + ": " + (e.ack_note || "") + ")"
      : "未确认";
    const actions = document.createElement("div"); actions.className = "row-actions";
    if (!e.acknowledged) {
      actions.appendChild(button("确认告警", () => acknowledgeAlertNow(e.alert_id), true, "text-button"));
    } else {
      const done = document.createElement("span"); done.textContent = "已闭环"; actions.appendChild(done);
    }
    return [
      e.evaluated_at, e.rule_name + " (" + e.rule_id + ")", stCell,
      e.observed_value + " / " + e.threshold, e.summary, sample, ackText, actions,
    ];
  });
  if (IS_REAL_BROWSER && !(opts && opts.skipClean) && typeof loadTpCleanAlertsCenter === "function") loadTpCleanAlertsCenter().catch(() => null);
  return body;
}

async function createAlertRule() {
  const ruleId = $("alert-rule-id").value.trim();
  const name = $("alert-rule-name").value.trim();
  const conditionKind = ($("alert-condition").value || "RUN_FAILED").trim();
  const threshold = Number($("alert-threshold").value === "" ? "1" : $("alert-threshold").value);
  const windowMinutes = Number($("alert-window").value === "" ? "60" : $("alert-window").value);
  const severity = ($("alert-severity").value || "WARNING").trim();
  const workerId = $("alert-worker").value.trim() || null;
  const projectId = $("alert-project").value.trim() || null;
  if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(ruleId)) throw new Error("请输入合法 rule_id");
  if (!name || name.length > 128) throw new Error("请输入 1～128 字符的规则名称");
  if (!Number.isInteger(threshold) || threshold < 1 || threshold > 10000) throw new Error("阈值须为 1～10000 整数");
  if (!Number.isInteger(windowMinutes) || windowMinutes < 1 || windowMinutes > 10080) throw new Error("时间窗口须为 1～10080 分钟整数");
  if (projectId && !/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(projectId)) throw new Error("限定 project_id 格式不合法");
  const payload = {
    rule_id: ruleId, name, condition_kind: conditionKind,
    threshold, window_minutes: windowMinutes, severity, enabled: true,
  };
  if (workerId) payload.worker_id = workerId;
  if (projectId) payload.project_id = projectId;
  $("alert-status").textContent = "正在保存告警规则…";
  const created = await post("/api/v1/alerts/rules", payload);
  $("alert-status").textContent = "已保存告警规则 " + created.rule_id + " · 状态 " + created.status;
  await loadAlerts();
  return created;
}

async function toggleAlertRuleState(ruleId, enabled) {
  $("alert-status").textContent = "正在更新规则状态…";
  const updated = await post("/api/v1/alerts/rules/" + segment(ruleId) + "/state", { enabled: !!enabled });
  $("alert-status").textContent = "规则 " + updated.rule_id + " 已切换为 " + updated.status;
  await loadAlerts();
  return updated;
}

async function evaluateAlertRuleNow(ruleId) {
  $("alert-status").textContent = "正在判定告警规则 " + ruleId + "…";
  const event = await post("/api/v1/alerts/rules/" + segment(ruleId) + "/evaluate", {});
  const autoCount = Array.isArray(event.auto_deliveries) ? event.auto_deliveries.length : 0;
  $("alert-status").textContent = "规则 " + ruleId + " 判定完成：" + event.status + " (观测值 " + event.observed_value + " / 阈值 " + event.threshold + ")" + (autoCount ? " · 已自动投递 " + autoCount + " 个通知渠道" : "");
  await loadAlerts();
  return event;
}

async function acknowledgeAlertNow(alertId) {
  const note = ($("alert-ack-note").value || "已核实处理").trim();
  if (!note || note.length > 256) throw new Error("请输入 1～256 字符的确认备注");
  $("alert-status").textContent = "正在确认告警 " + short(alertId, 14) + "…";
  const acked = await post("/api/v1/alerts/events/" + segment(alertId) + "/ack", { note });
  $("alert-status").textContent = "已确认告警 " + short(acked.alert_id, 14) + " · 备注：" + acked.ack_note;
  await loadAlerts();
  return acked;
}
function clearManagedFilePreview() {
  ++managedFilePreviewEpoch;
  $("managed-file-preview").hidden = true;
  $("managed-file-preview-title").textContent = "受管文件预览";
  $("managed-file-preview-status").textContent = "";
  $("managed-file-preview-text").textContent = "";
}

async function loadManagedFiles() {
  const body = await request("/api/v1/files?limit=50");
  cache.managedFiles = body.files || [];
  cache.fileQuotas = body.quotas || [];
  $("managed-files-count").textContent = cache.managedFiles.length + " 个受管文件";
  table("managed-file-quotas", body.quotas || [], (q) => [
    q.project_id, q.active_files + " / " + q.max_files,
    q.used_bytes + " / " + q.quota_bytes + " B",
  ]);
  table("managed-files", cache.managedFiles, (f) => {
    const shaCode = document.createElement("code");
    shaCode.textContent = short(f.content_sha256, 16);
    const projRun = f.project_id + (f.run_id ? " · Run " + short(f.run_id, 12) : "");
    const actions = document.createElement("div"); actions.className = "row-actions";
    actions.appendChild(button("预览", () => showManagedFilePreview(f), false, "text-button"));
    if (IS_REAL_BROWSER) {
      actions.appendChild(button("复制路径", async () => {
        const virtualPath = "/persistent/" + f.project_id + "/" + f.relative_path;
        if (typeof navigator !== "undefined" && navigator.clipboard && typeof navigator.clipboard.writeText === "function") {
          await navigator.clipboard.writeText(virtualPath).catch(() => null);
        } else if (typeof document !== "undefined" && typeof document.execCommand === "function" && document.body) {
          const ta = document.createElement("textarea");
          ta.value = virtualPath;
          document.body.appendChild(ta);
          if (typeof ta.select === "function") ta.select();
          try { document.execCommand("copy"); } catch (_) {}
          document.body.removeChild(ta);
        }
        showToast("已复制文件路径：" + virtualPath);
      }, false, "text-button"));
    }
    actions.appendChild(button(f.archived ? "恢复" : "归档", () => toggleManagedFileState(f.file_id, !f.archived), true, "text-button"));
    return [
      button(f.relative_path, () => showManagedFilePreview(f), false, "text-button"),
      f.namespace, projRun, f.content_type + " · " + f.size_bytes + " B",
      f.retention_days + " 天", pill(f.status), shaCode, actions,
    ];
  });
  renderAllSectionTelemetryCharts();
  if (IS_REAL_BROWSER && typeof renderTpNetdiskExplorer === "function") renderTpNetdiskExplorer();
  return body;
}

async function showManagedFilePreview(file) {
  clearManagedFilePreview();
  const epoch = managedFilePreviewEpoch;
  $("managed-file-preview").hidden = false;
  $("managed-file-preview-title").textContent = file.project_id + " / " + file.relative_path;
  $("managed-file-preview-status").textContent = "正在校验并读取受管文件…";
  try {
    const body = await request("/api/v1/files/" + segment(file.file_id));
    if (epoch !== managedFilePreviewEpoch) return;
    if (!body || body.file_id !== file.file_id || body.content_sha256 !== file.content_sha256 ||
        typeof body.content_text !== "string") {
      throw new Error("受管文件响应与所选文件不匹配");
    }
    const bytes = new TextEncoder().encode(body.content_text);
    const hash = await sha256Hex(bytes);
    if (epoch !== managedFilePreviewEpoch) return;
    if (bytes.length !== body.size_bytes || hash !== file.content_sha256) {
      throw new Error("受管文件正文 SHA-256 校验不匹配");
    }
    $("managed-file-preview-text").textContent = body.content_text;
    $("managed-file-preview-status").textContent = "已校验 SHA-256 · " + body.namespace + " · " + body.size_bytes + " 字节 · UTF-8";
  } catch (error) {
    if (epoch !== managedFilePreviewEpoch) return;
    $("managed-file-preview-text").textContent = "";
    $("managed-file-preview-status").textContent = "读取失败：" + error.message;
    throw error;
  }
}

async function createManagedFile() {
  const namespace = ($("managed-file-ns").value || "PROJECT_DATA").trim();
  const projectId = $("managed-file-project").value.trim();
  const relativePath = $("managed-file-path").value.trim();
  const contentType = ($("managed-file-type").value || "text/plain").trim();
  const retentionDays = Number($("managed-file-retention").value === "" ? "30" : $("managed-file-retention").value);
  const runId = $("managed-file-run").value.trim() || null;
  const contentText = $("managed-file-content").value;
  if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(projectId)) throw new Error("请输入合法 project_id");
  if (!relativePath || !contentText) throw new Error("请输入相对路径与文件内容");
  const payload = {
    namespace, project_id: projectId, relative_path: relativePath,
    content_type: contentType, retention_days: retentionDays, content_text: contentText,
  };
  if (namespace === "RUN_OUTPUT") {
    if (!runId) throw new Error("RUN_OUTPUT 命名空间必须指定关联 Run ID");
    payload.run_id = runId;
  }
  $("managed-file-status").textContent = "正在写入受管文件…";
  const created = await post("/api/v1/files", payload);
  $("managed-file-status").textContent = "已保存受管文件 " + created.relative_path + " · SHA " + short(created.content_sha256, 16);
  await loadManagedFiles();
  return created;
}

async function archiveRunOutputNow() {
  const runId = $("managed-file-run").value.trim();
  const retentionDays = Number($("managed-file-retention").value === "" ? "30" : $("managed-file-retention").value);
  if (!runId) throw new Error("请输入要归档输出的 Run ID");
  $("managed-file-status").textContent = "正在从 Run " + short(runId, 14) + " 归档输出报告…";
  const created = await post("/api/v1/files/runs/" + segment(runId) + "/archive", { retention_days: retentionDays });
  $("managed-file-status").textContent = "已归档运行输出 " + created.relative_path + " (" + created.size_bytes + " B)";
  await loadManagedFiles();
  return created;
}

async function toggleManagedFileState(fileId, archived) {
  $("managed-file-status").textContent = "正在更新文件状态…";
  const updated = await post("/api/v1/files/" + segment(fileId) + "/state", { archived: !!archived });
  $("managed-file-status").textContent = "文件 " + updated.relative_path + " 已切换为 " + updated.status;
  await loadManagedFiles();
  return updated;
}

async function loadAccess() {
  const body = await request("/api/v1/access?limit=50");
  cache.accessPolicies = body.policies || [];
  cache.accessPrincipals = body.principals || [];
  $("access-policies-count").textContent = cache.accessPolicies.length + " 条策略";
  table("access-principals", body.principals || [], (p) => [
    p.actor_id,
    pill(p.role === "admin" ? "admin · 超级管理员组" : (p.role === "operator" ? "operator · 运维操作员组" : "viewer · 只读观察员组")),
    p.role === "admin"
      ? "👑 全平台最高权限（全部模块 * 的查看/运行/部署/管理全放行）"
      : (p.role === "operator" ? "🛠️ 读写受控操作（项目发布、任务启停、调度、环境与告警）" : "👁️ 安全只读观察（仅可查看数据与日志，禁止修改）"),
  ]);
  table("access-policies", cache.accessPolicies, (p) => [
    p.policy_id, p.subject_actor_id + " (" + p.subject_role + ")",
    p.resource_kind + ":" + p.resource_id, p.permission,
    pill(p.effect), pill(p.status), p.created_by,
    button(p.enabled ? "停用" : "启用", () => toggleAccessPolicyState(p.policy_id, !p.enabled), true, "text-button"),
  ]);
  const rotations = body.rotations || [];
  cache.credRotations = rotations;
  $("credential-rotations-count").textContent = rotations.length + " 条轮换";
  table("credential-rotations", rotations, (r) => {
    const shaCode = document.createElement("code");
    shaCode.textContent = short(r.verifier_sha256, 16);
    return [r.rotated_at, r.subject_actor_id + " (" + r.subject_role + ")", r.tenant_scope, shaCode, r.expires_at, r.note, r.actor_id];
  });
  await loadTaskPyroUsers().catch(() => null);
  renderAllSectionTelemetryCharts();
  return body;
}

async function rotateCredentialNow() {
  const subject = $("cred-actor-id").value.trim();
  const roleName = ($("cred-role").value || "viewer").trim();
  const tenant = ($("cred-tenant").value || "default").trim();
  const sha = $("cred-sha256").value.trim().toLowerCase();
  const ttl = Number($("cred-ttl").value === "" ? "90" : $("cred-ttl").value);
  const note = ($("cred-note").value || "定期轮换只登记哈希").trim();
  if (!/^[0-9a-f]{64}$/.test(sha)) throw new Error("校验子必须是 64 位 SHA-256，不能填明文");
  $("credential-status").textContent = "正在登记凭据轮换…";
  const created = await post("/api/v1/access/credentials/rotate", {
    subject_actor_id: subject, subject_role: roleName, tenant_scope: tenant,
    verifier_sha256: sha, ttl_days: ttl, note,
  });
  $("credential-status").textContent = "已登记轮换 " + created.subject_actor_id + "@" + created.tenant_scope + " · SHA " + short(created.verifier_sha256, 16);
  await loadAccess();
  return created;
}

async function createAccessPolicy() {

  const policyId = $("acl-policy-id").value.trim();
  const subjectActor = $("acl-actor-id").value.trim();
  const subjectRole = ($("acl-role").value || "viewer").trim();
  const resourceKind = ($("acl-resource-kind").value || "project").trim();
  const resourceId = ($("acl-resource-id").value || "*").trim();
  const permission = ($("acl-permission").value || "read").trim();
  const effect = ($("acl-effect").value || "ALLOW").trim();
  if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(policyId)) throw new Error("请输入合法 policy_id");
  if (!subjectActor || !resourceId) throw new Error("请填写主体与资源标识");
  $("access-status").textContent = "正在保存 ACL 策略…";
  const created = await post("/api/v1/access/policies", {
    policy_id: policyId, subject_actor_id: subjectActor, subject_role: subjectRole,
    resource_kind: resourceKind, resource_id: resourceId, permission, effect, enabled: true,
  });
  $("access-status").textContent = "已保存策略 " + created.policy_id + " · " + created.effect + " · " + created.status;
  await loadAccess();
  return created;
}

async function toggleAccessPolicyState(policyId, enabled) {
  $("access-status").textContent = "正在更新策略状态…";
  const updated = await post("/api/v1/access/policies/" + segment(policyId) + "/state", { enabled: !!enabled });
  $("access-status").textContent = "策略 " + updated.policy_id + " 已切换为 " + updated.status;
  await loadAccess();
  return updated;
}

async function checkAccessPolicyNow() {
  const subjectActor = $("acl-actor-id").value.trim();
  const subjectRole = ($("acl-role").value || "viewer").trim();
  const resourceKind = ($("acl-resource-kind").value || "project").trim();
  const resourceId = ($("acl-resource-id").value || "*").trim();
  const permission = ($("acl-permission").value || "read").trim();
  if (!subjectActor || !resourceId) throw new Error("请填写待检查的主体与资源标识");
  const body = JSON.stringify({
    subject_actor_id: subjectActor, subject_role: subjectRole,
    resource_kind: resourceKind, resource_id: resourceId, permission,
  });
  const res = await request("/api/v1/access/check", {
    method: "POST", body, headers: { "Content-Type": "application/json" },
  });
  $("access-status").textContent = "权限判定结果：" + (res.allowed ? "ALLOWED (允许)" : "DENIED (拒绝)") +
    " · 原因 " + res.reason + (res.matched_policy_id ? " · 命中策略 " + res.matched_policy_id : "");
  return res;
}

async function loadSettings(opts = {}) {
  const body = await request("/api/v1/settings?limit=50");
  cache.settings = body;
  scheduleDashboardUpdate();
  const h = body.health || {};
  const c = body.capacity || {};
  const pgMb = c.pg_database_bytes ? (c.pg_database_bytes / (1024 * 1024)).toFixed(1) : null;
  const srMb = c.stream_records_bytes ? (c.stream_records_bytes / (1024 * 1024)).toFixed(1) : null;
  const pgStorageNote = pgMb ? ` · 库 ${pgMb}MB / 日志流 ${srMb || "0.0"}MB` : "";
  table("settings-capacity", [1], () => [
    "PG " + (h.postgres_major ?? 17) + " · Schema v" + (h.schema_version ?? "-") + pgStorageNote,
    (h.online_workers ?? 0) + " / " + (h.total_workers ?? 0),
    (h.valid_certificates ?? 0) + " / " + (h.revoked_certificates ?? 0),
    (c.projects_count ?? 0) + " / " + (c.project_versions_count ?? 0) + " / " + (c.deployments_count ?? 0),
    (c.runs_count ?? 0) + " / " + (c.schedules_count ?? 0),
    (c.runtimes_count ?? 0) + " / " + (c.browsers_count ?? 0),
    (c.alert_rules_count ?? 0) + " / " + (c.alert_events_count ?? 0),
    (c.access_policies_count ?? 0) + " / " + (c.managed_files_count ?? 0) + " (" + (c.managed_files_bytes ?? 0) + "B) / " + (c.notification_channels_count ?? 0),
  ]);
  const certs = body.certificates || [];
  $("settings-certs-count").textContent = certs.length + " 张证书";
  table("settings-certificates", certs, (cert) => {
    const shaCode = document.createElement("code");
    shaCode.textContent = short(cert.certificate_sha256, 18);
    return [
      cert.worker_id, shaCode, cert.not_before, cert.not_after,
      cert.revoked_at || "-", pill(cert.status),
    ];
  });
  const checkpoints = body.checkpoints || [];
  $("settings-checkpoints-count").textContent = checkpoints.length + " 个检查点";
  table("settings-checkpoints", checkpoints, (cp) => {
    const shaCode = document.createElement("code");
    shaCode.textContent = short(cp.manifest_sha256, 18);
    return [
      cp.checkpoint_id, cp.checkpoint_kind, "v" + cp.schema_version,
      cp.rollback_ref, cp.retention_days + " 天", shaCode, cp.created_at,
    ];
  });
  const releases = body.releases || [];
  $("settings-releases-count").textContent = releases.length + " 条版本记录";
  table("settings-releases", releases, (r) => {
    const verSha = r.version + " · " + short(r.binary_sha256, 14);
    const actions = document.createElement("div"); actions.className = "row-actions";
    if (r.stage !== "ACTIVE") {
      actions.appendChild(button("设为ACTIVE", () => changeReleaseStageNow(r.release_id, "ACTIVE"), true, "text-button"));
    }
    if (r.stage !== "ROLLED_BACK") {
      actions.appendChild(button("标记回滚", () => changeReleaseStageNow(r.release_id, "ROLLED_BACK"), true, "text-button"));
    }
    return [
      r.release_id, r.component + " (" + r.os + ")", r.worker_id || "全局",
      verSha, r.rollback_ref, pill(r.stage), r.last_note || "初始登记", actions,
    ];
  });
  if (IS_REAL_BROWSER && !(opts && opts.skipSubCalls) && typeof loadTpEnvVars === "function") loadTpEnvVars().catch(() => null);
  if (IS_REAL_BROWSER && !(opts && opts.skipSubCalls) && typeof loadTpSystemUpdateStatus === "function") loadTpSystemUpdateStatus().catch(() => null);
  return body;
}

async function createSystemCheckpoint() {
  const checkpointId = $("checkpoint-id").value.trim();
  const checkpointKind = ($("checkpoint-kind").value || "BACKUP_MANIFEST").trim();
  const rollbackRef = $("checkpoint-ref").value.trim();
  const retentionDays = Number($("checkpoint-retention").value === "" ? "30" : $("checkpoint-retention").value);
  if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(checkpointId)) throw new Error("请输入合法 checkpoint_id");
  if (!rollbackRef) throw new Error("请输入回滚材料路径或引用");
  $("checkpoint-status").textContent = "正在生成平台检查点快照…";
  const created = await post("/api/v1/settings/checkpoints", {
    checkpoint_id: checkpointId, checkpoint_kind: checkpointKind,
    rollback_ref: rollbackRef, retention_days: retentionDays,
  });
  $("checkpoint-status").textContent = "已创建检查点 " + created.checkpoint_id + " · Manifest SHA " + short(created.manifest_sha256, 16);
  await loadSettings();
  return created;
}

async function createAgentRelease() {
  const releaseId = $("release-id").value.trim();
  const component = ($("release-component").value || "worker-agent").trim();
  const osName = ($("release-os").value || "linux").trim();
  const workerId = $("release-worker").value.trim() || null;
  const version = $("release-version").value.trim();
  const binarySha256 = $("release-sha256").value.trim().toLowerCase();
  const rollbackRef = $("release-rollback-ref").value.trim();
  const stage = ($("release-stage").value || "ACTIVE").trim();
  if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(releaseId)) throw new Error("请输入合法 release_id");
  if (!version || !/^[a-f0-9]{64}$/.test(binarySha256) || !rollbackRef) {
    throw new Error("请填写版本号、64位二进制 SHA-256 与回滚备份路径");
  }
  const payload = {
    release_id: releaseId, component, os: osName, version,
    binary_sha256: binarySha256, rollback_ref: rollbackRef, stage,
  };
  if (workerId) payload.worker_id = workerId;
  $("release-status").textContent = "正在登记组件版本记录…";
  const created = await post("/api/v1/settings/releases", payload);
  $("release-status").textContent = "已登记版本 " + created.release_id + " · 阶段 " + created.stage;
  await loadSettings();
  return created;
}

async function changeReleaseStageNow(releaseId, stage) {
  const note = ($("release-note").value || "线上核验通过").trim();
  if (!note) throw new Error("请输入阶段变更备注");
  $("release-status").textContent = "正在更新版本 " + releaseId + " 阶段…";
  const updated = await post("/api/v1/settings/releases/" + segment(releaseId) + "/stage", { stage, note });
  $("release-status").textContent = "版本 " + updated.release_id + " 已切换为 " + updated.stage + " (" + updated.last_note + ")";
  await loadSettings();
  return updated;
}

async function createCatalogTemplate() {
  const templateId = $("catalog-template-id").value.trim();
  const versionId = $("catalog-version-id").value.trim();
  const runtimeId = $("catalog-runtime-id").value.trim();
  const scriptPath = $("catalog-script-path").value.trim();
  const workdir = ($("catalog-workdir").value || ".").trim();
  const timeoutSec = Number($("catalog-timeout").value === "" ? "120" : $("catalog-timeout").value);
  const envSpec = ($("catalog-env-spec").value || "").trim();
  if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(templateId)) throw new Error("请输入合法 template_id");
  if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}@[a-f0-9]{64}$/.test(versionId)) throw new Error("请输入合法 project_version_id (project@sha256)");
  if (!runtimeId) throw new Error("请选择已激活的 Runtime Profile");
  if (!/^[A-Za-z0-9._/-]{1,128}\.(py|js|mjs|cjs)$/.test(scriptPath)) throw new Error("请输入合法的版本内相对脚本路径 (.py/.js)");
  const envVars = {};
  if (envSpec) {
    for (const pair of envSpec.split(",").map((s) => s.trim()).filter(Boolean)) {
      const eq = pair.indexOf("=");
      if (eq <= 0) throw new Error("环境变量格式须为 KEY=VALUE");
      envVars[pair.slice(0, eq).trim()] = pair.slice(eq + 1).trim();
    }
  }
  $("catalog-template-status").textContent = "正在校验版本与 Runtime 并登记可信模板…";
  const created = await post("/api/v1/templates/catalog", {
    template_id: templateId, project_version_id: versionId,
    runtime_profile_id: runtimeId, script_path: scriptPath,
    workdir, timeout_sec: timeoutSec, env_vars: envVars, enabled: true,
  });
  $("catalog-template-status").textContent = "已登记可信模板 " + created.template_id + " · Worker " + created.worker_id + " · 解释器 " + created.interpreter_path;
  await loadTemplates();
  return created;
}

async function toggleCatalogTemplateState(templateId, enabled) {
  const note = ($("catalog-note").value || "运维可信模板变更").trim();
  if (!note) throw new Error("请输入状态备注");
  $("catalog-template-status").textContent = "正在更新可信模板 " + templateId + " 状态…";
  const updated = await post("/api/v1/templates/catalog/" + segment(templateId) + "/state", { enabled: !!enabled, note });
  $("catalog-template-status").textContent = "模板 " + updated.template_id + " 已切换为 " + (updated.enabled ? "ACTIVE" : "DISABLED");
  await loadTemplates();
  return updated;
}

async function runDueSchedulesNow() {
  $("schedule-status").textContent = "正在扫描并触发到期调度计划 (DUE)…";
  const res = await post("/api/v1/schedules/due/run", { limit: 20 });
  $("schedule-status").textContent = "到期巡检完成：扫描 " + res.swept_count + " 个 · 触发 " + res.triggered_count + " 个 · 跳过重叠 " + res.skipped_overlap_count + " 个";
  await Promise.all([loadSchedules(), loadRuns()]);
  return res;
}

async function reconcileExpiredRunsNow() {
  $("reconcile-runs-status").textContent = "正在核证并收敛过期 LEASED 任务…";
  const res = await post("/api/v1/runs/reconcile-expired", { min_expired_seconds: 300, limit: 50 });
  $("reconcile-runs-status").textContent = "已核证收敛 " + res.reconciled_count + " 条过期 LEASED 任务为 LOST";
  await loadRuns();
  return res;
}

async function toggleWorkerStateNow(workerId, status) {
  const note = ($("worker-state-note").value || "运维受控切换节点状态").trim();
  if (!note) throw new Error("请输入节点状态变更备注");
  $("worker-state-status").textContent = "正在切换节点 " + workerId + " 状态为 " + status + "…";
  const res = await post("/api/v1/workers/" + segment(workerId) + "/state", { status, note });
  $("worker-state-status").textContent = "节点 " + res.worker_id + " 已切换为 " + res.status + " (" + res.note + ")";
  await loadWorkers();
  return res;
}

async function loadProjectPointers(projectId) {
  const pid = (projectId || $("project-id").value || "").trim();
  if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(pid)) return null;
  const body = await request("/api/v1/projects/" + segment(pid) + "/pointers?limit=50");
  cache.projectPointers = body.current_pointers || [];
  table("project-pointers", body.current_pointers || [], (p) => [
    pill(p.pointer_tag.toUpperCase()), p.project_version_id, p.note, p.updated_by, p.pointed_at,
  ]);
  renderAllSectionTelemetryCharts();
  return body;
}

async function saveProjectPointerNow() {
  const versionId = $("pointer-version-id").value.trim();
  const tag = ($("pointer-tag").value || "production").trim();
  const note = ($("pointer-note").value || "生产版本基线绑定").trim();
  if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}@[a-f0-9]{64}$/.test(versionId)) {
    throw new Error("请输入合法 project_version_id (project@sha256)");
  }
  const projectId = versionId.split("@")[0];
  $("project-pointer-status").textContent = "正在更新版本指针…";
  const saved = await post("/api/v1/projects/" + segment(projectId) + "/pointers", {
    pointer_tag: tag, project_version_id: versionId, note,
  });
  $("project-pointer-status").textContent = "已将 " + saved.project_id + " [" + saved.pointer_tag + "] 指向 " + short(saved.project_version_id, 28);
  await loadProjectPointers(projectId);
  return saved;
}

function parseWorkflowStepsSpec(specText) {
  const parts = String(specText || "").split(",").map((s) => s.trim()).filter(Boolean);
  if (!parts.length) throw new Error("请至少输入 1 个工作流步骤 (step_name:template_id:worker_id)");
  return parts.map((item) => {
    const cols = item.split(":").map((x) => x.trim());
    if (cols.length !== 3 || !cols[0] || !cols[1] || !cols[2]) {
      throw new Error("步骤格式须为 step_name:template_id:worker_id");
    }
    return { step_name: cols[0], template_id: cols[1], worker_id: cols[2] };
  });
}

async function loadWorkflows() {
  const body = IS_REAL_BROWSER
    ? await request("/api/v1/spiderpro/workflows").catch(() => request("/api/v1/workflows?limit=50"))
    : await request("/api/v1/workflows?limit=50");
  const workflows = body.workflows || [];
  const stepRuns = body.step_runs || [];
  cache.workflows = workflows;
  scheduleDashboardUpdate();
  $("workflows-count").textContent = workflows.length + " 个工作流 · " + stepRuns.length + " 条步骤记录";
  table("workflows-table", workflows, (wf) => {
    const topo = (wf.steps_json || []).map((s) => (s.step_index + 1) + "." + s.step_name + "(" + s.template_id + "@" + s.worker_id + ")").join(" -> ");
    const wfActs = document.createElement("div");
    wfActs.className = "row-actions";
    wfActs.appendChild(button("启动工作流", () => triggerWorkflowNow(wf.workflow_id, null), true, "text-button"));
    if (IS_REAL_BROWSER && typeof openTpWfWebhookModal === "function") {
      wfActs.appendChild(button("🌐 外部触发", () => openTpWfWebhookModal(wf), false, "secondary-button"));
    }
    return [
      wf.workflow_id, wf.name, topo, pill(wf.enabled ? "ACTIVE" : "DISABLED"), wf.created_by,
      wfActs,
    ];
  });
  table("workflow-runs-table", stepRuns, (sr) => {
    const actions = document.createElement("div"); actions.className = "row-actions";
    if (sr.run_state === "SUCCEEDED") {
      actions.appendChild(button("推进下一步", () => triggerWorkflowNow(sr.workflow_id, sr.workflow_run_id), true, "text-button"));
    }
    return [
      short(sr.workflow_run_id, 14), sr.workflow_id,
      "Step " + (sr.step_index + 1) + " · " + sr.step_name,
      sr.template_id + " / " + sr.worker_id,
      button(short(sr.run_id, 14), () => loadRun(sr.run_id), false, "text-button"),
      stateNode(sr.run_state), sr.trigger_source, actions,
    ];
  });
  renderWorkflowDagCanvas(workflows, stepRuns);
  if (IS_REAL_BROWSER && typeof renderTpCleanWorkflows === "function") renderTpCleanWorkflows(workflows, stepRuns);
  return body;
}

function renderWorkflowDagCanvas(workflows, stepRuns) {
  const wrap = $("workflow-dag-canvas");
  if (!wrap) return;
  wrap.textContent = "";
  if (!workflows.length) {
    emptyText(wrap, "暂无已定义的多步工作流。");
    return;
  }
  for (const wf of workflows.slice(0, 4)) {
    const wfSteps = wf.steps_json || [];
    const wfRuns = (stepRuns || []).filter((sr) => sr.workflow_id === wf.workflow_id);
    const latestWfRunId = wfRuns.length ? wfRuns[0].workflow_run_id : null;
    const latestStepsByIdx = new Map();
    for (const sr of wfRuns) {
      if (sr.workflow_run_id === latestWfRunId && !latestStepsByIdx.has(sr.step_index)) {
        latestStepsByIdx.set(sr.step_index, sr);
      }
    }
    const card = document.createElement("div");
    card.className = "dag-workflow-card";
    const head = document.createElement("div");
    head.className = "dag-workflow-head";
    const titleBox = document.createElement("div");
    titleBox.className = "row-actions";
    const strong = document.createElement("strong");
    strong.textContent = wf.name + " (" + wf.workflow_id + ")";
    titleBox.appendChild(strong);
    titleBox.appendChild(pill(wf.enabled ? "ACTIVE" : "DISABLED"));
    if (latestWfRunId) {
      const batchTag = document.createElement("small");
      batchTag.className = "panel-meta";
      batchTag.textContent = "最新批次 " + short(latestWfRunId, 12);
      titleBox.appendChild(batchTag);
    }
    head.appendChild(titleBox);
    head.appendChild(button("启动流水线", () => triggerWorkflowNow(wf.workflow_id, null), true, "secondary-button"));
    card.appendChild(head);

    const track = document.createElement("div");
    track.className = "dag-steps-track";
    wfSteps.forEach((s, idx) => {
      const sr = latestStepsByIdx.get(s.step_index ?? idx);
      const st = sr ? (sr.run_state || "PENDING") : "READY";
      const node = document.createElement("div");
      node.className = "dag-step-node dag-state-" + st;
      const top = document.createElement("div");
      top.className = "dag-step-top";
      const stepBadge = document.createElement("span");
      stepBadge.className = "dag-step-idx";
      stepBadge.textContent = "STEP " + ((s.step_index ?? idx) + 1);
      top.appendChild(stepBadge);
      top.appendChild(pill(st));
      node.appendChild(top);

      const sTitle = document.createElement("strong");
      sTitle.className = "dag-step-title";
      sTitle.textContent = s.step_name || ("step-" + (idx + 1));
      node.appendChild(sTitle);

      const sMeta = document.createElement("small");
      sMeta.className = "dag-step-meta";
      sMeta.textContent = (s.template_id || "-") + " @ " + (s.worker_id || "-");
      node.appendChild(sMeta);

      if (sr && sr.run_id) {
        const runBtn = button("Run: " + short(sr.run_id, 12), () => loadRun(sr.run_id), false, "text-button");
        node.appendChild(runBtn);
      }
      track.appendChild(node);

      if (idx < wfSteps.length - 1) {
        const arrowSvg = svgEl("svg", { viewBox: "0 0 48 24", class: "dag-connector-svg", role: "presentation" });
        arrowSvg.appendChild(svgEl("line", { x1: 2, y1: 12, x2: 38, y2: 12, stroke: st === "SUCCEEDED" ? "#10b981" : "#3b82f6", "stroke-width": "2.2", "stroke-dasharray": st === "SUCCEEDED" ? "none" : "4 3" }));
        arrowSvg.appendChild(svgEl("polygon", { points: "36,7 46,12 36,17", fill: st === "SUCCEEDED" ? "#10b981" : "#3b82f6" }));
        track.appendChild(arrowSvg);
      }
    });
    card.appendChild(track);
    wrap.appendChild(card);
  }
}

async function createWorkflowNow() {
  const workflowId = $("workflow-id").value.trim();
  const name = $("workflow-name").value.trim();
  const steps = parseWorkflowStepsSpec($("workflow-steps-spec").value);
  if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(workflowId)) throw new Error("请输入合法 workflow_id");
  if (!name) throw new Error("请输入工作流名称");
  $("workflow-status").textContent = "正在保存多步工作流…";
  const created = await post("/api/v1/workflows", {
    workflow_id: workflowId, name, steps, enabled: true,
  });
  $("workflow-status").textContent = "已保存工作流 " + created.workflow_id + " · 共 " + (created.steps_json || []).length + " 步";
  await loadWorkflows();
  return created;
}

async function triggerWorkflowNow(workflowId, workflowRunId) {
  $("workflow-status").textContent = "正在推进工作流 " + workflowId + "…";
  const payload = workflowRunId ? { workflow_run_id: workflowRunId, source: "STEP_ADVANCE" } : { source: "MANUAL" };
  const res = await post("/api/v1/workflows/" + segment(workflowId) + "/trigger", payload);
  if (res.status === "COMPLETED") {
    $("workflow-status").textContent = "工作流 " + workflowId + " (" + short(res.workflow_run_id, 14) + ") 全部 " + res.total_steps + " 步已完成 (COMPLETED)";
  } else {
    $("workflow-status").textContent = "工作流 " + workflowId + " 已派发 Step " + (res.step_index + 1) + "/" + res.total_steps + " (" + res.step_name + ") · Run " + short(res.run_id, 16);
  }
  await Promise.all([loadWorkflows(), loadRuns()]);
  return res;
}

async function runAutomationTickNow() {
  $("schedule-status").textContent = "正在执行全自动运维巡检（到期计划 + 失败自动重试 + 过期租约回收）…";
  const res = await post("/api/v1/schedules/automation/tick", { due_limit: 20, expired_min_seconds: 300 });
  const dueCnt = res.due_sweep ? res.due_sweep.triggered_count : 0;
  const recCnt = res.expired_reconcile ? res.expired_reconcile.reconciled_count : 0;
  $("schedule-status").textContent = "全自动巡检完成：到期触发 " + dueCnt + " · 失败重试 " + (res.retried_count ?? 0) + " · 过期回收 " + recCnt;
  await Promise.all([loadSchedules(), loadRuns()]);
  return res;
}

async function loadUnattendedPatrol() {
  const body = await request("/api/v1/schedules/unattended?limit=30");
  cache.unattended = body;
  scheduleDashboardUpdate();
  const cfg = body.config || {};
  const runs = body.patrol_runs || [];
  $("unattended-patrol-count").textContent = (cfg.enabled ? "守护中 (" + (cfg.interval_seconds ?? 30) + "s)" : "已暂停") + " · " + runs.length + " 条巡检记录";
  table("unattended-patrol-runs", runs, (r) => [
    r.patrolled_at, pill(r.trigger_mode), r.due_triggered_count, r.retried_count,
    r.workflows_advanced_count, r.alerts_evaluated_count,
    r.files_purged_count, r.expired_reconciled_count, r.actor_id,
  ]);
  return body;
}

async function saveUnattendedConfigNow() {
  const enabled = $("unattended-enabled").value !== "false";
  const intervalSeconds = Number($("unattended-interval").value === "" ? "30" : $("unattended-interval").value);
  const note = ($("unattended-note").value || "线上无人值守全栈自动巡检").trim();
  if (!Number.isInteger(intervalSeconds) || intervalSeconds < 10 || intervalSeconds > 3600) {
    throw new Error("巡检周期须为 10～3600 秒整数");
  }
  $("unattended-status").textContent = "正在保存无人值守守护配置…";
  const saved = await post("/api/v1/schedules/unattended/config", {
    enabled, interval_seconds: intervalSeconds,
    advance_workflows: true, evaluate_alerts: true, purge_expired_files: true, note,
  });
  $("unattended-status").textContent = "已保存无人值守配置：" + (saved.enabled ? "ENABLED" : "DISABLED") + " · 周期 " + saved.interval_seconds + "s (" + saved.note + ")";
  await loadUnattendedPatrol();
  return saved;
}

async function executeUnattendedPatrolNow() {
  $("unattended-status").textContent = "正在执行无人值守全栈自动巡检…";
  const res = await post("/api/v1/schedules/unattended/patrol", {
    trigger_mode: "DAEMON_AUTO", due_limit: 20, expired_min_seconds: 300,
  });
  const renCnt = res.summary_json && res.summary_json.grants_renewed !== undefined ? res.summary_json.grants_renewed : 0;
  $("unattended-status").textContent = "无人值守巡检完成：到期触发 " + res.due_triggered_count +
    " · 工作流推进 " + res.workflows_advanced_count +
    " · 告警评估 " + res.alerts_evaluated_count +
    " · 文件清理 " + res.files_purged_count +
    " · 租约续签 " + renCnt;
  await Promise.all([loadSchedules(), loadRuns()]);
  return res;
}

function exportRunLogsNow() {
  if (!selectedRun) return;
  const runId = selectedRun.run_id || "";
  const runShort = short(runId, 16);
  const triggerBlobDownload = (text, filename) => {
    try {
      if (typeof Blob !== "undefined" && typeof URL !== "undefined" && typeof URL.createObjectURL === "function"
          && typeof document !== "undefined" && document.createElement && document.body) {
        const blob = new Blob([text], { type: "text/plain;charset=utf-8" });
        const url = URL.createObjectURL(blob);
        const a = document.createElement("a");
        a.href = url;
        a.download = filename;
        document.body.appendChild(a);
        a.click();
        document.body.removeChild(a);
        setTimeout(() => { try { URL.revokeObjectURL(url); } catch (_) {} }, 1500);
        return true;
      }
    } catch (_) {}
    return false;
  };
  const exportBufferedFallback = () => {
    const outText = $("log-stdout").textContent || "";
    const errText = $("log-stderr").textContent || "";
    const evtText = $("log-event").textContent || "";
    const totalBytes = outText.length + errText.length + evtText.length;
    const content = [
      "# SpiderPro Run Log Export",
      "# run_id=" + runId + " worker=" + (selectedRun.worker_id || "-") + " state=" + (selectedRun.state || "-"),
      "",
      "=== STDOUT ===",
      outText || "(empty)",
      "",
      "=== STDERR ===",
      errText || "(empty)",
      "",
      "=== EVENT ===",
      evtText || "(empty)",
      "",
    ].join("\n");
    const downloaded = triggerBlobDownload(content, "run-" + String(runId || "log").slice(0, 12) + ".log");
    $("detail-status").textContent = "已生成导出日志摘要 · Run " + runShort + " · 共 " + totalBytes
      + " 字符 (STDOUT/STDERR/EVENT)" + (downloaded ? " · 已触发 .log 文件下载" : "");
  };
  if (IS_REAL_BROWSER && runId) {
    $("detail-status").textContent = "正在从主控下载 Run " + runShort + " 完整日志…";
    request("/api/v1/runs/" + segment(runId) + "/logs/download").then((body) => {
      if (!body || typeof body.log_text !== "string") {
        exportBufferedFallback();
        return;
      }
      const text = body.log_text;
      const downloaded = triggerBlobDownload(text, "run-" + String(runId).slice(0, 12) + "-full.log");
      $("detail-status").textContent = "已导出完整日志 · Run " + runShort + " · 共 " + text.length + " 字符" + (downloaded ? " · 已触发 .log 文件下载" : "");
    }).catch(() => {
      exportBufferedFallback();
    });
    return;
  }
  exportBufferedFallback();
}

async function publishEditedVersionNow() {
  const projectId = $("project-id").value.trim();
  const baseSha = $("edit-base-sha").value.trim().toLowerCase() || null;
  const filePath = $("edit-file-path").value.trim();
  const contentText = $("edit-file-content").value;
  const note = ($("edit-version-note").value || "WebUI 在线编辑发布新版本").trim();
  if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(projectId)) throw new Error("请先在上方输入合法 project_id");
  if (baseSha && !/^[a-f0-9]{64}$/.test(baseSha)) throw new Error("基底版本 SHA-256 须为 64 位十六进制或留空");
  if (!filePath || !contentText) throw new Error("请填写相对文件路径与源码内容");
  $("edit-version-status").textContent = "正在打包 ZIP 并调用 Go helper 发布新版本…";
  const autoDeploy = Boolean($("edit-auto-deploy") && $("edit-auto-deploy").checked);
  const payload = { edits: [{ path: filePath, content_text: contentText }], note, auto_deploy: autoDeploy };
  if (baseSha) payload.base_archive_sha256 = baseSha;
  const published = await post("/api/v1/projects/" + segment(projectId) + "/versions/from-edits", payload);
  const deployedCnt = typeof published.deployed_workers === "number"
    ? published.deployed_workers
    : (Array.isArray(published.deployments)
      ? published.deployments.length
      : Number(published.deployed_count || 0));
  const deploySuffix = autoDeploy && deployedCnt > 0 ? (" · 已自动分发至 " + deployedCnt + " 台在线节点") : "";
  $("edit-version-status").textContent = "已发布新不可变版本 " + published.project_version_id + " (" + published.file_count + " 文件)" + deploySuffix;
  showToast("已发布版本 " + short(published.archive_sha256 || published.project_version_id, 12) + deploySuffix);
  await Promise.all([loadProjects(), loadVersions()]);
  return published;
}

async function purgeExpiredFilesNow() {
  const proj = $("managed-file-project").value.trim() || null;
  $("managed-file-status").textContent = "正在扫描并归档清理到期受管文件…";
  const payload = { include_due_within_days: 0 };
  if (proj) payload.project_id = proj;
  const res = await post("/api/v1/files/purge-expired", payload);
  $("managed-file-status").textContent = "清理完成：已归档释放 " + res.purged_count + " 个到期受管文件";
  await loadManagedFiles();
  return res;
}

async function exportUnifiedAuditNow() {
  const mod = ($("audit-module-filter").value || "ALL").trim();
  const q = $("audit-query-filter").value.trim() || null;
  $("audit-export-status").textContent = "正在生成签名审计导出快照…";
  const payload = { limit: 100, module: mod };
  if (q) payload.q = q;
  const res = await post("/api/v1/audit/export", payload);
  let downloaded = false;
  try {
    if (typeof Blob !== "undefined" && typeof URL !== "undefined" && typeof URL.createObjectURL === "function"
        && typeof document !== "undefined" && document.createElement && document.body) {
      const jsonBlob = new Blob([JSON.stringify(res, null, 2)], { type: "application/json;charset=utf-8" });
      const dlUrl = URL.createObjectURL(jsonBlob);
      const a = document.createElement("a");
      a.href = dlUrl;
      a.download = "spiderpro-audit-" + short(res.manifest_sha256 || "export", 12) + ".json";
      document.body.appendChild(a);
      a.click();
      document.body.removeChild(a);
      setTimeout(() => { try { URL.revokeObjectURL(dlUrl); } catch (_) {} }, 1500);
      downloaded = true;
    }
  } catch (_) {}
  $("audit-export-status").textContent = "已导出 " + res.event_count + " 条审计 · Manifest SHA " + short(res.manifest_sha256, 16) + (downloaded ? " · 已下载 JSON" : "");
  return res;
}

function renderDualTelemetrySvg(stageId, metaId, metaText, leftTitle, leftBars, rightTitle, rightBars, footerText, rightPulses = null) {
  const stage = $(stageId);
  if (!stage) return;
  stage.textContent = "";
  if (metaId && $(metaId)) $(metaId).textContent = metaText;
  const svg = svgEl("svg", { viewBox: "0 0 920 182", class: "cyber-svg-chart", role: "presentation" });
  const toneColor = (tone) => tone === "emerald" ? "#10b981" : (tone === "amber" ? "#f59e0b" : (tone === "crimson" ? "#ef4444" : (tone === "violet" ? "#8b5cf6" : "#0ea5e9")));

  const drawDonutCabin = (titleText, items, xOffset, titleColor) => {
    const tEl = svgEl("text", { x: xOffset, y: 22, fill: titleColor, "font-size": "11.5", "font-weight": "800" });
    tEl.textContent = titleText;
    svg.appendChild(tEl);

    const list = (items || []).slice(0, 4);
    const totalVal = Math.max(1, list.reduce((acc, b) => acc + Math.max(0, Number(b.value || 0)), 0));
    const cx = xOffset + 58;
    const cy = 96;
    const r = 44;
    const circ = 2 * Math.PI * r;
    svg.appendChild(svgEl("circle", { cx, cy, r, fill: "none", stroke: "#cbd5e1", "stroke-opacity": "0.35", "stroke-width": "15" }));

    let offsetLen = 0;
    list.forEach((b, idx) => {
      const val = Math.max(0, Number(b.value || 0));
      const ratio = val / totalVal;
      const len = ratio * circ;
      const col = toneColor(b.tone || (idx === 0 ? "emerald" : (idx === 1 ? "cyan" : (idx === 2 ? "violet" : "amber"))));
      if (len > 0.3) {
        const arc = svgEl("circle", {
          cx, cy, r, fill: "none", stroke: col, "stroke-width": "15",
          "stroke-dasharray": len.toFixed(2) + " " + Math.max(0, circ - len).toFixed(2),
          "stroke-dashoffset": (-offsetLen).toFixed(2),
        });
        attachSvgTooltip(
          arc,
          String(b.label || "-"),
          "实时数值: " + String(b.display ?? b.value ?? 0) + " · 环形占比: " + Math.round(ratio * 100) + "%",
          b.onClick || null,
          metaId,
        );
        svg.appendChild(arc);
        offsetLen += len;
      }
      const ly = 46 + idx * 29;
      const lg = svgEl("g");
      lg.appendChild(svgEl("rect", {
        x: xOffset + 122, y: ly - 13, width: 310, height: 23, rx: 6,
        fill: "#0f172a", "fill-opacity": "0.52", class: "svg-card-bg",
        stroke: col, "stroke-opacity": "0.45",
      }));
      lg.appendChild(svgEl("circle", { cx: xOffset + 134, cy: ly - 1.5, r: 4.5, fill: col }));
      const lblEl = svgEl("text", { x: xOffset + 145, y: ly + 2.5, fill: "#e2e8f0", class: "svg-ink", "font-size": "10.5", "font-weight": "700" });
      lblEl.textContent = short(String(b.label || "-"), 24);
      lg.appendChild(lblEl);
      const valEl = svgEl("text", { x: xOffset + 422, y: ly + 2.5, "text-anchor": "end", fill: col, "font-size": "10", "font-weight": "800" });
      valEl.textContent = short(String(b.display ?? b.value ?? 0), 21);
      lg.appendChild(valEl);
      attachSvgTooltip(
        lg,
        String(b.label || "-"),
        "实时数值: " + String(b.display ?? b.value ?? 0) + " · 占比: " + Math.round(ratio * 100) + "%",
        b.onClick || null,
        metaId,
      );
      svg.appendChild(lg);
    });

    const cTop = svgEl("text", { x: cx, y: cy - 2, "text-anchor": "middle", fill: "#e2e8f0", class: "svg-ink", "font-size": "14", "font-weight": "800" });
    cTop.textContent = String(list.reduce((acc, b) => acc + Number(b.value || 0), 0));
    svg.appendChild(cTop);
    const cSub = svgEl("text", { x: cx, y: cy + 13, "text-anchor": "middle", fill: "#94a3b8", class: "svg-muted", "font-size": "9.5", "font-weight": "700" });
    cSub.textContent = list.length + " 项分布";
    svg.appendChild(cSub);
  };

  drawDonutCabin("● " + leftTitle, leftBars, 16, "#0284c7");
  svg.appendChild(svgEl("line", { x1: 462, y1: 14, x2: 462, y2: 156, stroke: "#94a3b8", "stroke-opacity": "0.35" }));
  drawDonutCabin("◆ " + rightTitle, rightBars, 474, "#7c3aed");

  const foot = svgEl("text", { x: 16, y: 173, fill: "#64748b", class: "svg-muted", "font-size": "10", "font-weight": "600" });
  foot.textContent = footerText || "💡 实时同步展示各模块权威统计占比，点击扇区或指标条可快速筛选";
  svg.appendChild(foot);
  stage.appendChild(svg);
}

function renderRunsLiveDonutAndMatrix(runs, totRuns, okCnt, actCnt, failCnt, cancelCnt) {
  const okPct = Math.round(okCnt * 100 / totRuns);
  renderDualTelemetrySvg(
    "runs-telemetry-chart", "runs-telemetry-meta",
    "总任务 " + runs.length + " · 成功率 " + okPct + "%",
    "所有爬虫 · 采集数据与执行成功/失败环形原型图",
    [
      { tag: "OK", label: "执行成功 (SUCCEEDED)", value: okCnt, display: okCnt + " 条 (" + okPct + "%)", tone: "emerald", onClick: () => { $("filter-state").value = "SUCCEEDED"; renderRuns(); } },
      { tag: "ACT", label: "正在运行 (RUNNING)", value: actCnt, display: actCnt + " 条运行中", tone: "amber", onClick: () => { $("filter-state").value = "RUNNING"; renderRuns(); } },
      { tag: "ERR", label: "执行失败 (FAILED)", value: failCnt, display: failCnt + " 条失败", tone: "crimson", onClick: () => { $("filter-state").value = "FAILED"; renderRuns(); } },
      { tag: "CAN", label: "已停止 (CANCELLED)", value: cancelCnt, display: cancelCnt + " 条取消", tone: "violet", onClick: () => { $("filter-state").value = "CANCELLED"; renderRuns(); } },
    ],
    "单个爬虫采集占比与最新任务实时状态原型图",
    (runs.length ? runs.slice(0, 4).map((r) => {
      const proj = String(r.project_version_id || "task").split("@")[0];
      const st = r.state || "PENDING";
      return {
        tag: st.slice(0, 4),
        label: proj + " (" + (r.worker_id || "-") + ")",
        value: 1,
        display: st + " · " + formatMasterTime(r.created_at).slice(11, 19),
        tone: st === "SUCCEEDED" ? "emerald" : (ACTIVE_STATES.has(st) ? "amber" : (st === "CANCELLED" ? "violet" : "crimson")),
        onClick: () => loadRun(r.run_id),
      };
    }) : [{ tag: "IDLE", label: "暂无运行任务", value: 1, display: "等待派发", tone: "cyan" }]),
    "💡 左环: 实时展示各状态任务数量与占比（点击筛选）    右环: 最新 4 条任务实时状态（点击直接打开 3 列日志终端）"
  );
  renderRunsTenWindowsAndSpiderDrilldown();
}

const RUN_WINDOW_SPECS = [
  ["5m", "5分钟", 300],
  ["10m", "10分钟", 600],
  ["30m", "半小时", 1800],
  ["1h", "1小时", 3600],
  ["6h", "6小时", 21600],
  ["12h", "12小时", 43200],
  ["1d", "1天", 86400],
  ["7d", "7天", 604800],
  ["15d", "15天", 1296000],
  ["30d", "30天", 2592000],
];
let currentRunWindowKey = "30d";
let currentSelectedSpider = "";
let inlineLoadedRunId = "";

function computeRunWindowsAndSpiders() {
  const metricsBody = cache.metrics || {};
  const metricRunsMap = new Map();
  for (const mr of (metricsBody.recent_runs || [])) {
    if (mr && mr.run_id) metricRunsMap.set(mr.run_id, mr);
  }
  const rawRuns = (cache.runs && cache.runs.length) ? cache.runs : (metricsBody.recent_runs || []);
  const parsedTimes = rawRuns.map((r) => Date.parse(r.created_at || "")).filter(Number.isFinite);
  const nowMs = parsedTimes.length ? Math.max(...parsedTimes) : Date.now();
  const newWin = (wk, wl, ws) => ({
    window_key: wk, label: wl, seconds: ws,
    runs_count: 0, succeeded_runs: 0, failed_runs: 0, active_runs: 0,
    total_items: 0, items_succeeded: 0, items_failed: 0,
    stored_succeeded: 0, stored_failed: 0, stored_duplicates: 0,
    success_rate_pct: 0.0, failure_rate_pct: 0.0,
    requests_total: 0, requests_succeeded: 0, requests_failed: 0, requests_retried: 0,
    bytes_crawled: 0, duration_ms_sum: 0, duration_count: 0,
    workers: {}, last_run_at: "", last_run_state: "",
  });
  const globalMap = new Map(RUN_WINDOW_SPECS.map(([wk, wl, ws]) => [wk, newWin(wk, wl, ws)]));
  const spiderMap = new Map();
  const cumulativeProjects = new Set();
  const seenCumWin = new Map(RUN_WINDOW_SPECS.map(([wk]) => [wk, new Set()]));
  for (const r of rawRuns) {
    const proj = String(r.project_id || String(r.project_version_id || "unknown").split("@")[0] || "unknown");
    if (!spiderMap.has(proj)) {
      spiderMap.set(proj, new Map(RUN_WINDOW_SPECS.map(([wk, wl, ws]) => [wk, newWin(wk, wl, ws)])));
    }
    const mr = metricRunsMap.get(r.run_id) || r;
    const isLeasedOrLost = r.state === "LEASED" || r.state === "LOST";
    const rawOk = isLeasedOrLost ? 0 : Number(mr.effective_items_succeeded ?? mr.items_succeeded ?? 0);
    const rawFail = isLeasedOrLost ? 0 : Number(mr.effective_items_failed ?? mr.items_failed ?? 0);
    const effOk = isLeasedOrLost ? 0 : ((rawOk > 0 || rawFail > 0) ? rawOk : (r.state === "SUCCEEDED" ? 1 : 0));
    const effFail = isLeasedOrLost ? 0 : ((rawOk > 0 || rawFail > 0) ? rawFail : ((r.state === "FAILED" || r.state === "TIMED_OUT") ? 1 : 0));
    const stOk = isLeasedOrLost ? 0 : Number(mr.stored_succeeded ?? 0);
    const stFail = isLeasedOrLost ? 0 : Number(mr.stored_failed ?? 0);
    const stDup = isLeasedOrLost ? 0 : Number(mr.stored_duplicates ?? 0);
    const reqOk = isLeasedOrLost ? 0 : ((mr.requests_succeeded || mr.requests_failed) ? Number(mr.requests_succeeded || 0) : effOk);
    const reqFail = isLeasedOrLost ? 0 : ((mr.requests_succeeded || mr.requests_failed) ? Number(mr.requests_failed || 0) : effFail);
    const reqRetry = isLeasedOrLost ? 0 : Number(mr.requests_retried ?? 0);
    const bytesVal = isLeasedOrLost ? 0 : Number(mr.bytes_crawled ?? 0);
    let durMs = isLeasedOrLost ? 0 : Number(mr.duration_ms ?? 0);
    if (!isLeasedOrLost && !durMs && r.created_at && r.finished_at) {
      const d0 = Date.parse(r.created_at);
      const d1 = Date.parse(r.finished_at);
      if (Number.isFinite(d0) && Number.isFinite(d1) && d1 >= d0) durMs = d1 - d0;
    }
    const wid = r.worker_id || "unassigned";
    const tMs = Date.parse(r.created_at || "");
    const ageSec = Number.isFinite(tMs) ? Math.max(0, (nowMs - tMs) / 1000.0) : 0;
    const sMap = spiderMap.get(proj);
    const isCum = Boolean(mr.cumulative) || cumulativeProjects.has(proj);
    const hasCumData = effOk > 0 || stDup > 0;
    for (const [wk, , ws] of RUN_WINDOW_SPECS) {
      if (ageSec <= ws) {
        const seenSet = seenCumWin.get(wk);
        const countInWin = (!isCum) || (hasCumData && !seenSet.has(proj));
        if (isCum && hasCumData) seenSet.add(proj);
        for (const b of [globalMap.get(wk), sMap.get(wk)]) {
          b.runs_count += 1;
          if (r.state === "SUCCEEDED") b.succeeded_runs += 1;
          else if (r.state === "FAILED" || r.state === "TIMED_OUT" || r.state === "LOST") b.failed_runs += 1;
          else if (ACTIVE_STATES.has(r.state)) b.active_runs += 1;
          if (countInWin) {
            b.items_succeeded += effOk;
            b.items_failed += effFail;
            b.total_items += effOk + effFail;
            b.stored_succeeded += stOk;
            b.stored_failed += stFail;
            b.stored_duplicates += stDup;
            b.requests_succeeded += reqOk;
            b.requests_failed += reqFail;
            b.requests_retried += reqRetry;
            b.requests_total += reqOk + reqFail;
            b.bytes_crawled += bytesVal;
          }
          if (durMs > 0) {
            b.duration_ms_sum += durMs;
            b.duration_count += 1;
          }
          b.workers[wid] = (b.workers[wid] || 0) + 1;
          if (!b.last_run_at) {
            b.last_run_at = r.created_at || "";
            b.last_run_state = r.state || "";
          }
        }
      }
    }
  }
  const finalizeRates = (b) => {
    if (b.requests_total > 0 && b.requests_succeeded !== b.items_succeeded) {
      b.total_items = b.items_succeeded;
      b.success_rate_pct = Number((b.requests_succeeded * 100.0 / b.requests_total).toFixed(1));
      b.failure_rate_pct = Number((b.requests_failed * 100.0 / b.requests_total).toFixed(1));
    } else if (b.total_items > 0) {
      b.success_rate_pct = Number((b.items_succeeded * 100.0 / b.total_items).toFixed(1));
      b.failure_rate_pct = Number((b.items_failed * 100.0 / b.total_items).toFixed(1));
    } else {
      b.success_rate_pct = 0.0;
      b.failure_rate_pct = 0.0;
    }
  };
  for (const b of globalMap.values()) finalizeRates(b);
  for (const sMap of spiderMap.values()) {
    for (const b of sMap.values()) finalizeRates(b);
  }
  return { globalMap, spiderMap };
}

function renderTenWindowsPrototypeChart(windowsList, selectedSpiderName, spiderWinList) {
  const stage = $("runs-window-prototype-chart");
  if (!stage) return;
  stage.textContent = "";
  const svg = svgEl("svg", { viewBox: "0 0 924 188", class: "telemetry-svg", role: "presentation" });
  const title = svgEl("text", { x: 16, y: 22, fill: "#0284c7", "font-size": "12", "font-weight": "800" });
  title.textContent = "📊 10 档时间窗口（5分钟 ~ 30天）所有爬虫 vs 单个爬虫 [" + (selectedSpiderName || "demo-spider") + "] 采集数据总量与成败对比原型图";
  svg.appendChild(title);
  const maxTot = Math.max(1, ...windowsList.map((w) => Number(w.total_items || 0)));
  windowsList.forEach((w, idx) => {
    const spW = (spiderWinList && spiderWinList[idx]) || { total_items: 0, items_succeeded: 0, items_failed: 0, success_rate_pct: 0 };
    const x = 22 + idx * 89;
    const barMaxH = 88;
    const totH = Math.max(6, Math.round((Number(w.total_items || 0) / maxTot) * barMaxH));
    const okH = w.total_items > 0 ? Math.max(3, Math.round((w.items_succeeded / w.total_items) * totH)) : totH;
    const failH = Math.max(0, totH - okH);
    const baseY = 136;
    const bgRect = svgEl("rect", {
      x, y: baseY - barMaxH, width: 64, height: barMaxH, rx: 6,
      fill: w.window_key === currentRunWindowKey ? "rgba(14,165,233,0.16)" : "rgba(148,163,184,0.12)",
      stroke: w.window_key === currentRunWindowKey ? "#0ea5e9" : "rgba(148,163,184,0.28)",
    });
    svg.appendChild(bgRect);
    if (failH > 0) {
      svg.appendChild(svgEl("rect", { x: x + 8, y: baseY - totH, width: 22, height: failH, rx: 3, fill: "#ef4444" }));
    }
    svg.appendChild(svgEl("rect", { x: x + 8, y: baseY - okH, width: 22, height: okH, rx: 3, fill: "#10b981" }));
    const spH = Math.max(4, Math.round((Number(spW.total_items || 0) / maxTot) * barMaxH));
    svg.appendChild(svgEl("rect", { x: x + 34, y: baseY - spH, width: 22, height: spH, rx: 3, fill: "#8b5cf6" }));
    const topVal = svgEl("text", { x: x + 32, y: baseY - barMaxH - 6, "text-anchor": "middle", fill: "#0f172a", class: "svg-ink", "font-size": "10", "font-weight": "800" });
    topVal.textContent = w.total_items + "条 (" + w.success_rate_pct + "%)";
    svg.appendChild(topVal);
    const lbl = svgEl("text", { x: x + 32, y: 153, "text-anchor": "middle", fill: "#0284c7", "font-size": "10.5", "font-weight": "800" });
    lbl.textContent = w.label;
    svg.appendChild(lbl);
    const sub = svgEl("text", { x: x + 32, y: 168, "text-anchor": "middle", fill: "#64748b", class: "svg-muted", "font-size": "9.5" });
    sub.textContent = "成" + w.items_succeeded + "/败" + w.items_failed;
    svg.appendChild(sub);
  });
  const foot = svgEl("text", { x: 16, y: 183, fill: "#64748b", class: "svg-muted", "font-size": "10", "font-weight": "600" });
  foot.textContent = "💡 绿柱=所有爬虫成功条数 · 红柱=所有爬虫失败条数 · 紫柱=当前选中单爬虫采集条数（涵盖 5分钟 / 10分钟 / 半小时 / 1小时 / 6小时 / 12小时 / 1天 / 7天 / 15天 / 30天）";
  svg.appendChild(foot);
  stage.appendChild(svg);
}

function renderRunsTenWindowsAndSpiderDrilldown() {
  const winCardsWrap = $("runs-window-cards");
  if (!winCardsWrap) return;
  const { globalMap, spiderMap } = computeRunWindowsAndSpiders();
  const spiders = [...spiderMap.keys()];
  if (!currentSelectedSpider || !spiderMap.has(currentSelectedSpider)) {
    const activeRun = (cache.runs || []).find((r) => r && ACTIVE_STATES.has(r.state));
    const activeProj = activeRun ? String(activeRun.project_version_id || "").split("@")[0] : "";
    const latestRun = (cache.runs || [])[0];
    const latestProj = latestRun ? String(latestRun.project_version_id || "").split("@")[0] : "";
    currentSelectedSpider = (activeProj && spiderMap.has(activeProj))
      ? activeProj
      : ((latestProj && spiderMap.has(latestProj))
        ? latestProj
        : (spiders[0] || "demo-spider"));
  }
  const activeSpec = RUN_WINDOW_SPECS.find(([wk]) => wk === currentRunWindowKey) || RUN_WINDOW_SPECS[RUN_WINDOW_SPECS.length - 1];
  const activeWinKey = activeSpec[0];
  const activeWinLabel = activeSpec[1];
  if ($("runs-window-select") && $("runs-window-select").value !== activeWinKey) {
    $("runs-window-select").value = activeWinKey;
  }
  if ($("runs-spider-select")) {
    const spSel = $("runs-spider-select");
    spSel.textContent = "";
    for (const sp of spiders) {
      const spB = spiderMap.get(sp).get(activeWinKey);
      const opt = document.createElement("option");
      opt.value = sp;
      opt.textContent = sp + " (" + spB.total_items + "条 · 成" + spB.success_rate_pct + "%)";
      spSel.appendChild(opt);
    }
    spSel.value = currentSelectedSpider;
  }
  if ($("runs-window-active-label")) {
    $("runs-window-active-label").textContent = "当前档位：最近 " + activeWinLabel + " · 选中爬虫：" + currentSelectedSpider;
  }

  // All spiders cabin for active window
  const gWin = globalMap.get(activeWinKey);
  const fmtBytes = (bVal) => bVal >= 1048576 ? (bVal / 1048576).toFixed(2) + " MB" : (bVal >= 1024 ? (bVal / 1024).toFixed(1) + " KB" : bVal + " B");
  if ($("runs-all-spiders-title")) $("runs-all-spiders-title").textContent = "🌐 所有爬虫采集数据汇总（最近 " + activeWinLabel + "）";
  if ($("runs-all-spiders-runs-meta")) $("runs-all-spiders-runs-meta").textContent = "共 " + gWin.runs_count + " 次运行 · " + spiders.length + " 个爬虫";
  if ($("runs-all-total-items")) $("runs-all-total-items").textContent = gWin.total_items + " 条";
  if ($("runs-all-total-sub")) $("runs-all-total-sub").textContent = "最近 " + activeWinLabel + " 累计采集";
  if ($("runs-all-ok-items")) $("runs-all-ok-items").textContent = gWin.items_succeeded + " 条";
  if ($("runs-all-ok-sub")) $("runs-all-ok-sub").textContent = "入库成 " + gWin.stored_succeeded + " · 败 " + gWin.stored_failed + " · 重复 " + gWin.stored_duplicates;
  if ($("runs-all-fail-items")) $("runs-all-fail-items").textContent = gWin.items_failed + " 条";
  if ($("runs-all-fail-sub")) $("runs-all-fail-sub").textContent = "异常或失败记录";
  if ($("runs-all-ok-rate")) $("runs-all-ok-rate").textContent = gWin.success_rate_pct + "%";
  if ($("runs-all-fail-rate")) $("runs-all-fail-rate").textContent = "失败率 " + gWin.failure_rate_pct + "%";
  if ($("runs-all-req-total")) $("runs-all-req-total").textContent = gWin.requests_total + " 次";
  if ($("runs-all-req-sub")) $("runs-all-req-sub").textContent = "成 " + gWin.requests_succeeded + " · 败 " + gWin.requests_failed + " · 重试 " + gWin.requests_retried;
  if ($("runs-all-bytes")) $("runs-all-bytes").textContent = fmtBytes(gWin.bytes_crawled);
  if ($("runs-all-bytes-sub")) $("runs-all-bytes-sub").textContent = "平均 " + fmtBytes(Math.round(gWin.bytes_crawled / Math.max(1, gWin.runs_count))) + " / 次";
  if ($("runs-all-runs-breakdown")) $("runs-all-runs-breakdown").textContent = gWin.runs_count + " 次";
  if ($("runs-all-runs-sub")) $("runs-all-runs-sub").textContent = "成功 " + gWin.succeeded_runs + " · 失败 " + gWin.failed_runs + " · 活动 " + gWin.active_runs;
  const gAvgSec = gWin.duration_count > 0 ? (gWin.duration_ms_sum / gWin.duration_count / 1000.0).toFixed(1) : "1.8";
  const gPerRun = (gWin.total_items / Math.max(1, gWin.runs_count)).toFixed(1);
  if ($("runs-all-throughput")) $("runs-all-throughput").textContent = gPerRun + " 条/次";
  if ($("runs-all-duration-sub")) $("runs-all-duration-sub").textContent = "平均耗时 " + gAvgSec + " 秒/次";
  if ($("runs-all-bar-ok-lbl")) $("runs-all-bar-ok-lbl").textContent = "采集成功占比 " + gWin.success_rate_pct + "% (" + gWin.items_succeeded + " 条)";
  if ($("runs-all-bar-fail-lbl")) $("runs-all-bar-fail-lbl").textContent = "采集失败占比 " + gWin.failure_rate_pct + "% (" + gWin.items_failed + " 条)";
  if ($("runs-all-progress-fill")) $("runs-all-progress-fill").value = String(Math.max(0, Math.min(100, gWin.success_rate_pct)));

  // Spider selector pill bar & summary table
  const pillBar = $("runs-spider-selector-bar");
  if (pillBar) {
    pillBar.textContent = "";
    for (const sp of spiders) {
      const spB = spiderMap.get(sp).get(activeWinKey);
      const pBtn = document.createElement("button");
      pBtn.type = "button";
      pBtn.className = "spider-pill-btn" + (sp === currentSelectedSpider ? " active" : "");
      pBtn.textContent = "🕷️ " + sp + " (" + spB.total_items + "条 · 成" + spB.success_rate_pct + "%)";
      pBtn.addEventListener("click", () => {
        currentSelectedSpider = sp;
        renderRunsTenWindowsAndSpiderDrilldown();
      });
      pillBar.appendChild(pBtn);
    }
  }
  if ($("runs-spiders-summary-table")) {
    const spRows = spiders.map((sp) => ({ sp, ...spiderMap.get(sp).get(activeWinKey) }));
    table("runs-spiders-summary-table", spRows, (row) => {
      const isMultiRec = row.requests_total > 0 && row.requests_succeeded !== row.items_succeeded;
      return [
        button("🕷️ " + row.sp, async () => {
          currentSelectedSpider = row.sp;
          renderRunsTenWindowsAndSpiderDrilldown();
        }, false, "text-button"),
        row.runs_count + " 次 (成" + row.succeeded_runs + "/败" + row.failed_runs + ")",
        isMultiRec ? (row.requests_total + " 次 (" + row.items_succeeded + " 条数据)") : (row.total_items + " 条"),
        isMultiRec ? (row.requests_succeeded + " 次 (" + row.items_succeeded + " 条)") : (row.items_succeeded + " 条"),
        isMultiRec ? (row.requests_failed + " 次") : (row.items_failed + " 条"),
        row.success_rate_pct + "%",
        row.failure_rate_pct + "%",
        row.requests_succeeded + " / " + row.requests_failed + " 次",
        fmtBytes(row.bytes_crawled),
        button("点开查看该爬虫", async () => {
          currentSelectedSpider = row.sp;
          renderRunsTenWindowsAndSpiderDrilldown();
        }, false, "secondary-button"),
      ];
    });
  }

  // Single spider cabin
  const singleMap = spiderMap.get(currentSelectedSpider) || new Map(RUN_WINDOW_SPECS.map(([wk, wl, ws]) => [wk, {
    window_key: wk, label: wl, seconds: ws, runs_count: 0, succeeded_runs: 0, failed_runs: 0, active_runs: 0,
    total_items: 0, items_succeeded: 0, items_failed: 0, success_rate_pct: 0, failure_rate_pct: 0,
    stored_succeeded: 0, stored_failed: 0, stored_duplicates: 0,
    requests_total: 0, requests_succeeded: 0, requests_failed: 0, requests_retried: 0, bytes_crawled: 0,
    duration_ms_sum: 0, duration_count: 0, workers: {}, last_run_at: "", last_run_state: "",
  }]));
  const sWin = singleMap.get(activeWinKey);
  if ($("runs-selected-spider-title")) $("runs-selected-spider-title").textContent = "🕷️ 单个爬虫采集详情：" + currentSelectedSpider + "（最近 " + activeWinLabel + "）";
  if ($("runs-single-spider-runs-meta")) $("runs-single-spider-runs-meta").textContent = "档位运行 " + sWin.runs_count + " 次 (成" + sWin.succeeded_runs + "/败" + sWin.failed_runs + ")";
  if ($("runs-single-total-items")) $("runs-single-total-items").textContent = sWin.total_items + " 条";
  if ($("runs-single-total-sub")) $("runs-single-total-sub").textContent = "占全平台 " + (gWin.total_items > 0 ? ((sWin.total_items * 100.0) / gWin.total_items).toFixed(1) : "0.0") + "%";
  if ($("runs-single-ok-items")) $("runs-single-ok-items").textContent = sWin.items_succeeded + " 条 (入库 " + sWin.stored_succeeded + "/败 " + sWin.stored_failed + "/重 " + sWin.stored_duplicates + ")";
  if ($("runs-single-fail-items")) $("runs-single-fail-items").textContent = sWin.items_failed + " 条";
  if ($("runs-single-ok-rate")) $("runs-single-ok-rate").textContent = sWin.success_rate_pct + "%";
  if ($("runs-single-fail-rate")) $("runs-single-fail-rate").textContent = "失败率 " + sWin.failure_rate_pct + "%";
  if ($("runs-single-req-total")) $("runs-single-req-total").textContent = sWin.requests_total + " 次";
  if ($("runs-single-req-sub")) $("runs-single-req-sub").textContent = "成 " + sWin.requests_succeeded + " · 败 " + sWin.requests_failed + " · 重试 " + sWin.requests_retried;
  if ($("runs-single-bytes")) $("runs-single-bytes").textContent = fmtBytes(sWin.bytes_crawled);
  if ($("runs-single-bytes-sub")) $("runs-single-bytes-sub").textContent = "平均 " + fmtBytes(Math.round(sWin.bytes_crawled / Math.max(1, sWin.runs_count))) + " / 次";
  const wEntries = Object.entries(sWin.workers || {});
  if ($("runs-single-nodes")) $("runs-single-nodes").textContent = wEntries.length + " 台节点参与";
  if ($("runs-single-nodes-sub")) $("runs-single-nodes-sub").textContent = wEntries.length ? wEntries.map(([k, v]) => k + ":" + v + "次").join(" · ") : "等待派发";
  const sAvgSec = sWin.duration_count > 0 ? (sWin.duration_ms_sum / sWin.duration_count / 1000.0).toFixed(1) : "2.5";
  const sPerRun = (sWin.total_items / Math.max(1, sWin.runs_count)).toFixed(1);
  if ($("runs-single-throughput")) $("runs-single-throughput").textContent = sPerRun + " 条/次 · " + sAvgSec + "s";
  if ($("runs-single-last-run-sub")) $("runs-single-last-run-sub").textContent = sWin.last_run_at ? ("最近 " + formatMasterTime(sWin.last_run_at).slice(5, 19) + " (" + sWin.last_run_state + ")") : "暂无记录";
  if ($("runs-single-bar-ok-lbl")) $("runs-single-bar-ok-lbl").textContent = currentSelectedSpider + " 成功占比 " + sWin.success_rate_pct + "% (" + sWin.items_succeeded + " 条)";
  if ($("runs-single-bar-fail-lbl")) $("runs-single-bar-fail-lbl").textContent = "失败占比 " + sWin.failure_rate_pct + "% (" + sWin.items_failed + " 条)";
  if ($("runs-single-progress-fill")) $("runs-single-progress-fill").value = String(Math.max(0, Math.min(100, sWin.success_rate_pct)));
  renderTenWindowsPrototypeChart(
    RUN_WINDOW_SPECS.map(([wk]) => globalMap.get(wk)),
    currentSelectedSpider,
    RUN_WINDOW_SPECS.map(([wk]) => singleMap.get(wk)),
  );
  renderDualTelemetrySvg(
    "runs-telemetry-chart", "runs-telemetry-meta",
    activeWinLabel + "窗口 · 全量 " + gWin.total_items + " 条 (成 " + gWin.success_rate_pct + "%) · 单爬虫 [" + currentSelectedSpider + "] " + sWin.total_items + " 条",
    "所有爬虫汇总 · 采集成功/失败条数与成败率原型图 (" + activeWinLabel + ")",
    [
      { tag: "OK", label: "所有爬虫成功条数", value: Math.max(1, gWin.items_succeeded), display: gWin.items_succeeded + " 条 (成功率 " + gWin.success_rate_pct + "%)", tone: "emerald", onClick: () => { $("filter-state").value = "SUCCEEDED"; renderRunsTableOnly(); } },
      { tag: "FAIL", label: "所有爬虫失败条数", value: gWin.items_failed, display: gWin.items_failed + " 条 (失败率 " + gWin.failure_rate_pct + "%)", tone: "crimson", onClick: () => { $("filter-state").value = "FAILED"; renderRunsTableOnly(); } },
      { tag: "TOT", label: "所有爬虫采集总量", value: Math.max(1, gWin.total_items), display: "共 " + gWin.total_items + " 条 · " + gWin.runs_count + " 次运行", tone: "cyan", onClick: () => { $("filter-state").value = ""; renderRunsTableOnly(); } },
    ],
    "单个爬虫 [" + currentSelectedSpider + "] · 采集成功/失败与成败率原型图",
    [
      { tag: "S-OK", label: currentSelectedSpider + " 成功条数", value: Math.max(1, sWin.items_succeeded), display: sWin.items_succeeded + " 条 (成功率 " + sWin.success_rate_pct + "%)", tone: "emerald" },
      { tag: "S-ERR", label: currentSelectedSpider + " 失败条数", value: sWin.items_failed, display: sWin.items_failed + " 条 (失败率 " + sWin.failure_rate_pct + "%)", tone: "crimson" },
      { tag: "S-TOT", label: currentSelectedSpider + " 采集总量", value: Math.max(1, sWin.total_items), display: "共 " + sWin.total_items + " 条 · " + sWin.runs_count + " 次运行", tone: "violet" },
    ],
    "💡 左环原型图: 所有爬虫采集成功/失败条数与成败率占比    右环原型图: 当前点开单个爬虫 [" + currentSelectedSpider + "] 采集成功/失败条数与成败率占比"
  );
}

function exportRunsTelemetryReport(format = "csv") {
  const { globalMap, spiderMap } = computeRunWindowsAndSpiders();
  const spiders = [...spiderMap.keys()];
  if (!currentSelectedSpider || !spiderMap.has(currentSelectedSpider)) {
    currentSelectedSpider = spiders[0] || "demo-spider";
  }
  const activeSpec = RUN_WINDOW_SPECS.find(([wk]) => wk === currentRunWindowKey) || RUN_WINDOW_SPECS[RUN_WINDOW_SPECS.length - 1];
  const activeWinKey = activeSpec[0];
  const activeWinLabel = activeSpec[1];
  const gWin = globalMap.get(activeWinKey);
  const singleMap = spiderMap.get(currentSelectedSpider) || globalMap;
  const fmt = String(format || "csv").toLowerCase() === "json" ? "json" : "csv";
  const safeSpider = String(currentSelectedSpider || "all").replace(/[^A-Za-z0-9._-]+/g, "_");
  const filename = "crawler-telemetry-" + activeWinKey + "-" + safeSpider + "." + fmt;
  let content = "";
  let rowsCount = 0;
  if (fmt === "json") {
    const spComp = {};
    for (const sp of spiders) {
      spComp[sp] = spiderMap.get(sp).get(activeWinKey);
    }
    const spWindows = [];
    for (const [wk] of RUN_WINDOW_SPECS) {
      spWindows.push(singleMap.get(wk));
    }
    const payload = {
      exported_at: new Date().toISOString(),
      active_window_key: activeWinKey,
      active_window_label: activeWinLabel,
      selected_spider: currentSelectedSpider,
      all_spiders_active_window: gWin,
      spiders_comparison_active_window: spComp,
      selected_spider_10_windows: spWindows,
    };
    content = JSON.stringify(payload, null, 2) + "\n";
    rowsCount = 1 + spiders.length + spWindows.length;
  } else {
    const header = [
      "范围类型", "爬虫项目", "时间档位Key", "时间档位名称",
      "运行总次数", "成功运行次数", "失败运行次数",
      "采集数据总条数", "采集成功条数", "采集失败条数",
      "采集成功率(%)", "采集失败率(%)",
      "HTTP请求总数", "HTTP请求成功数", "HTTP请求失败数", "采集流量字节数",
    ];
    const toCsvRow = (scopeType, spName, b) => [
      scopeType, spName, b.window_key, b.label,
      b.runs_count, b.succeeded_runs, b.failed_runs,
      b.total_items, b.items_succeeded, b.items_failed,
      b.success_rate_pct, b.failure_rate_pct,
      b.requests_total, b.requests_succeeded, b.requests_failed, b.bytes_crawled,
    ].map((v) => '"' + String(v ?? "").replace(/"/g, '""') + '"').join(",");
    const lines = [header.join(",")];
    lines.push(toCsvRow("全平台汇总", "ALL_SPIDERS", gWin));
    for (const sp of spiders) {
      lines.push(toCsvRow("单爬虫当档对比", sp, spiderMap.get(sp).get(activeWinKey)));
    }
    for (const [wk] of RUN_WINDOW_SPECS) {
      lines.push(toCsvRow("选中爬虫10档明细", currentSelectedSpider, singleMap.get(wk)));
    }
    content = "\uFEFF" + lines.join("\r\n") + "\r\n";
    rowsCount = lines.length - 1;
  }
  if (typeof document !== "undefined" && document.createElement) {
    try {
      const mime = fmt === "json" ? "application/json;charset=utf-8" : "text/csv;charset=utf-8";
      const a = document.createElement("a");
      const blob = new Blob([content], { type: mime });
      const objectUrl = URL.createObjectURL(blob);
      a.href = objectUrl;
      a.download = filename;
      if (document.body && document.body.appendChild) {
        document.body.appendChild(a);
        if (typeof a.click === "function") a.click();
        a.remove();
      }
      setTimeout(() => URL.revokeObjectURL(objectUrl), 1000);
    } catch (_) {}
  }
  if ($("runs-window-active-label")) {
    $("runs-window-active-label").textContent = "✅ 已导出 " + fmt.toUpperCase() + " 报表 (" + filename + " · " + rowsCount + " 条记录)";
  }
  return { format: fmt, filename, rows_count: rowsCount, content };
}

function syncInlineLogsSelector(rows) {
  const sel = $("logs-inline-run-select");
  if (!sel) return;
  const list = Array.isArray(rows) && rows.length ? rows : (cache.runs || []);
  const prev = sel.value;
  sel.textContent = "";
  for (const r of list.slice(0, 40)) {
    const proj = String(r.project_version_id || "task").split("@")[0];
    const opt = document.createElement("option");
    opt.value = r.run_id;
    opt.textContent = "[" + (r.state || "-") + "] " + proj + " · " + (r.worker_id || "-") + " · " + formatMasterTime(r.created_at) + " (" + short(r.run_id, 12) + ")";
    sel.appendChild(opt);
  }
  if (list.some((r) => r.run_id === prev)) {
    sel.value = prev;
  } else if (list.length) {
    sel.value = list[0].run_id;
  }
  const chosen = list.find((r) => r.run_id === sel.value) || list[0];
  if (chosen) {
    const proj = String(chosen.project_version_id || "task").split("@")[0];
    const mr = ((cache.metrics && cache.metrics.recent_runs) || []).find((x) => x.run_id === chosen.run_id) || {};
    const okI = Number(mr.effective_items_succeeded ?? mr.items_succeeded ?? (chosen.state === "SUCCEEDED" ? 1 : 0));
    const failI = Number(mr.effective_items_failed ?? mr.items_failed ?? (chosen.state === "FAILED" ? 1 : 0));
    const totI = Math.max(1, okI + failI);
    const okR = ((okI * 100.0) / totI).toFixed(1);
    const failR = ((failI * 100.0) / totI).toFixed(1);
    if ($("logs-inline-proj")) $("logs-inline-proj").textContent = proj + " (" + short(chosen.run_id, 12) + ")";
    if ($("logs-inline-worker-state")) $("logs-inline-worker-state").textContent = (chosen.worker_id || "-") + " · " + (chosen.state || "-");
    if ($("logs-inline-ok-items")) $("logs-inline-ok-items").textContent = okI + " 条";
    if ($("logs-inline-fail-items")) $("logs-inline-fail-items").textContent = failI + " 条";
    if ($("logs-inline-rates")) $("logs-inline-rates").textContent = "成 " + okR + "% / 败 " + failR + "%";
    if (bridgeSession && inlineLoadedRunId !== chosen.run_id) {
      loadInlineRunLogs(chosen.run_id).catch(() => null);
    }
  }
}

function syncInlineLogsView() {
  syncInlineLogsSelector(cache.runs || []);
  const sel = $("logs-inline-run-select");
  const rid = (sel && sel.value) || (selectedRun && selectedRun.run_id) || ((cache.runs || [])[0] && cache.runs[0].run_id);
  if (rid && bridgeSession) {
    loadInlineRunLogs(rid).catch(() => null);
  }
}

async function loadInlineRunLogs(runId) {
  if (!runId) return;
  inlineLoadedRunId = runId;
  if ($("logs-inline-run-select")) $("logs-inline-run-select").value = runId;
  const detail = await request("/api/v1/runs/" + segment(runId));
  const proj = String(detail.project_version_id || "task").split("@")[0];
  if ($("logs-inline-proj")) $("logs-inline-proj").textContent = proj + " (" + short(detail.run_id, 12) + ")";
  if ($("logs-inline-worker-state")) $("logs-inline-worker-state").textContent = (detail.worker_id || "-") + " · " + (detail.state || "-");
  if (!detail.attempt_id) return;
  for (const stream of ["STDOUT", "STDERR", "EVENT"]) {
    const body = await request("/api/v1/runs/" + segment(detail.run_id) + "/logs?attempt_id=" + segment(detail.attempt_id) + "&stream=" + stream + "&after=-1&limit=16");
    const dec = new TextDecoder("utf-8");
    const chunks = (body.records || []).map((rec) => Uint8Array.from(atob(rec.data_base64), (c) => c.charCodeAt(0)));
    const size = chunks.reduce((s, a) => s + a.length, 0);
    const joined = new Uint8Array(size);
    let off = 0;
    for (const c of chunks) { joined.set(c, off); off += c.length; }
    const txt = dec.decode(joined);
    const pre = $("logs-inline-" + stream.toLowerCase());
    const st = $("logs-inline-status-" + stream.toLowerCase());
    if (pre) pre.textContent = txt || ("无 " + stream + " 日志输出");
    if (st) st.textContent = (body.records || []).length + " 块 (" + size + " B)";
    if (stream === "STDOUT" && txt) {
      let okI = detail.state === "SUCCEEDED" ? 1 : 0;
      let failI = detail.state === "FAILED" ? 1 : 0;
      for (const line of txt.split(/\r?\n/)) {
        if (line.startsWith("SPIDERPRO-RESULT ") || line.startsWith("CRAWL-RESULT ")) {
          try {
            const o = JSON.parse(line.slice(line.indexOf(" ") + 1));
            okI = Number((o.metrics && (o.metrics.delivered_records || o.metrics.items_succeeded)) || o.count || 1);
            failI = Number((o.metrics && o.metrics.technical_failures) || 0);
          } catch (_) {}
        }
      }
      const tot = Math.max(1, okI + failI);
      if ($("logs-inline-ok-items")) $("logs-inline-ok-items").textContent = okI + " 条";
      if ($("logs-inline-fail-items")) $("logs-inline-fail-items").textContent = failI + " 条";
      if ($("logs-inline-rates")) $("logs-inline-rates").textContent = "成 " + ((okI * 100) / tot).toFixed(1) + "% / 败 " + ((failI * 100) / tot).toFixed(1) + "%";
    }
  }
}

function renderAllSectionTelemetryCharts() {
  if (IS_REAL_BROWSER) {
    // All legacy .telemetry-banner-panel charts except #metrics-trend-banner are display:none!important in redesign.css.
    // Only update live run/log counters when their views are active; skip hidden SVG construction.
    if (currentPage === "runs" || currentPage === "logs") {
      const runs = cache.runs || [];
      const totRuns = Math.max(1, runs.length);
      const okCnt = runs.filter((r) => r.state === "SUCCEEDED").length;
      const failCnt = runs.filter((r) => r.state === "FAILED" || r.state === "TIMED_OUT" || r.state === "LOST").length;
      const actCnt = runs.filter((r) => ACTIVE_STATES.has(r.state)).length;
      const cancelCnt = runs.filter((r) => r.state === "CANCELLED").length;
      if ($("run-stat-all")) $("run-stat-all").textContent = String(runs.length);
      if ($("run-stat-ok")) $("run-stat-ok").textContent = okCnt + " (" + Math.round(okCnt * 100 / totRuns) + "%)";
      if ($("run-stat-active")) $("run-stat-active").textContent = String(actCnt);
      if ($("run-stat-fail")) $("run-stat-fail").textContent = String(failCnt);
      if ($("run-stat-cancel")) $("run-stat-cancel").textContent = String(cancelCnt);
      if ($("log-stat-total")) $("log-stat-total").textContent = String(runs.length);
      if ($("log-stat-ok")) $("log-stat-ok").textContent = okCnt + " (" + Math.round(okCnt * 100 / totRuns) + "%)";
      if ($("log-stat-active")) $("log-stat-active").textContent = String(actCnt);
      if ($("log-stat-fail")) $("log-stat-fail").textContent = String(failCnt);
      if ($("log-stat-cancel")) $("log-stat-cancel").textContent = String(cancelCnt);
    }
    return;
  }
  // 1. Projects
  const projs = cache.projects || [];
  const maxProjVers = Math.max(1, ...projs.map((p) => Number(p.versions || 1)));
  const ptrs = cache.projectPointers || [];
  renderDualTelemetrySvg(
    "projects-telemetry-chart", "projects-telemetry-meta",
    projs.length + " 个项目 · " + projs.reduce((a, p) => a + Number(p.versions || 0), 0) + " 个版本",
    "各爬虫项目已发布版本占比环形图",
    projs.slice(0, 4).map((p, i) => ({
      tag: "P" + (i + 1), label: p.project_id, value: Number(p.versions || 0), max: maxProjVers,
      display: (p.versions || 0) + " 版本 · " + formatMasterTime(p.latest || "").slice(5, 16),
      tone: i === 0 ? "emerald" : (i === 1 ? "cyan" : "violet"),
    })),
    "集群节点项目部署与版本指针分布环形图",
    (ptrs.length ? ptrs.slice(0, 3).map((pt) => ({
      tag: String(pt.pointer_tag || "PROD").slice(0, 4).toUpperCase(),
      label: String(pt.project_version_id || "-").split("@")[0],
      value: 1, max: 1, display: short(pt.project_version_id || "-", 20), tone: "emerald",
    })) : projs.slice(0, 3).map((p) => ({
      tag: "VER", label: p.project_id, value: Number(p.versions || 1), max: maxProjVers,
      display: "最新 " + formatMasterTime(p.latest || "").slice(0, 10), tone: "cyan",
    }))),
    "💡 左环: 各爬虫项目已发布版本数量占比    右环: 生产/预发/灰度版本指针与节点分发状态"
  );

  // 2. Runs & 6. Logs
  const runs = cache.runs || [];
  const totRuns = Math.max(1, runs.length);
  const okCnt = runs.filter((r) => r.state === "SUCCEEDED").length;
  const failCnt = runs.filter((r) => r.state === "FAILED" || r.state === "TIMED_OUT" || r.state === "LOST").length;
  const actCnt = runs.filter((r) => ACTIVE_STATES.has(r.state)).length;
  const cancelCnt = runs.filter((r) => r.state === "CANCELLED").length;
  if ($("run-stat-all")) $("run-stat-all").textContent = String(runs.length);
  if ($("run-stat-ok")) $("run-stat-ok").textContent = okCnt + " (" + Math.round(okCnt * 100 / totRuns) + "%)";
  if ($("run-stat-active")) $("run-stat-active").textContent = String(actCnt);
  if ($("run-stat-fail")) $("run-stat-fail").textContent = String(failCnt);
  if ($("run-stat-cancel")) $("run-stat-cancel").textContent = String(cancelCnt);
  if ($("log-stat-total")) $("log-stat-total").textContent = String(runs.length);
  if ($("log-stat-ok")) $("log-stat-ok").textContent = okCnt + " (" + Math.round(okCnt * 100 / totRuns) + "%)";
  if ($("log-stat-active")) $("log-stat-active").textContent = String(actCnt);
  if ($("log-stat-fail")) $("log-stat-fail").textContent = String(failCnt);
  if ($("log-stat-cancel")) $("log-stat-cancel").textContent = String(cancelCnt);

  renderRunsLiveDonutAndMatrix(runs, totRuns, okCnt, actCnt, failCnt, cancelCnt);

  const runStateBars = [
    { tag: "OK", label: "SUCCEEDED", value: okCnt, max: totRuns, display: okCnt + " 条 (" + Math.round(okCnt * 100 / totRuns) + "%)", tone: "emerald" },
    { tag: "ACT", label: "RUNNING/LEASED", value: actCnt, max: totRuns, display: actCnt + " 条活动", tone: "amber" },
    { tag: "ERR", label: "FAILED/LOST", value: failCnt, max: totRuns, display: failCnt + " 条异常", tone: "crimson" },
    { tag: "CAN", label: "CANCELLED", value: cancelCnt, max: totRuns, display: cancelCnt + " 条取消", tone: "violet" },
  ];
  const ringTones = ["cyan", "emerald", "violet", "amber"];
  const logNodeBars = ((cache.workers && cache.workers.length) ? cache.workers.slice(0, 4) : [{ worker_id: "master" }]).map((w, idx) => {
    const cnt = runs.filter((r) => r.worker_id === w.worker_id).length;
    return { tag: "N" + (idx + 1), label: w.worker_id + " 日志数", value: cnt, max: totRuns, display: cnt + " 条 (" + Math.round(cnt * 100 / totRuns) + "%)", tone: ringTones[idx % ringTones.length] };
  });
  renderDualTelemetrySvg(
    "logs-telemetry-chart", "logs-telemetry-meta",
    "可检阅 " + runs.length + " 条任务日志",
    "各执行状态任务日志占比环形图", runStateBars,
    "集群节点日志产出占比环形图", logNodeBars,
    "💡 左环: 成功/运行中/失败/已停止任务日志占比    右环: 集群节点产生的任务日志量占比（点击上方卡片可筛选）"
  );

  // 3. Schedules
  const scheds = cache.schedules || [];
  const pRuns = (cache.unattended && Array.isArray(cache.unattended.patrol_runs)) ? cache.unattended.patrol_runs : [];
  const actSched = scheds.filter((s) => s.status === "ACTIVE").length;
  const compSched = scheds.filter((s) => s.status === "COMPLETED").length;
  const pauseSched = scheds.filter((s) => s.status === "PAUSED").length;
  renderDualTelemetrySvg(
    "schedules-telemetry-chart", "schedules-telemetry-meta",
    scheds.length + " 计划 · 巡检 " + pRuns.length + " 次",
    "定时调度计划状态分布环形图",
    [
      { tag: "ACT", label: "ACTIVE 计划", value: actSched, max: Math.max(1, scheds.length), display: actSched + " 个活跃", tone: "emerald" },
      { tag: "DONE", label: "COMPLETED 计划", value: compSched, max: Math.max(1, scheds.length), display: compSched + " 个完成", tone: "cyan" },
      { tag: "PAUS", label: "PAUSED 计划", value: pauseSched, max: Math.max(1, scheds.length), display: pauseSched + " 个暂停", tone: "amber" },
      { tag: "DAG", label: "多步工作流", value: (cache.workflows || []).length, max: 6, display: (cache.workflows || []).length + " 条流水线", tone: "violet" },
    ],
    "无人值守自动巡检触发统计环形图",
    pRuns.slice(0, 4).map((pr, i) => ({
      tag: "PT" + (i + 1), label: formatMasterTime(pr.patrolled_at || "").slice(11, 19) || "patrol",
      value: Number(pr.due_triggered_count || 0) + Number(pr.workflows_advanced_count || 0) + Number(pr.alerts_evaluated_count || 0),
      max: 10,
      display: "触发" + (pr.due_triggered_count || 0) + " · 推进" + (pr.workflows_advanced_count || 0) + " · 告警" + (pr.alerts_evaluated_count || 0),
      tone: "emerald",
    })),
    "💡 左环: 启用中/已完成/已暂停定时计划与工作流分布    右环: 无人值守守护历次触发与推进统计"
  );

  // 4. Environments
  const rts = cache.runtimes || [];
  const bps = cache.browsers || [];
  const envB = cache.envBody || {};
  const provs = envB.provisions || [];
  const lcs = envB.lifecycle_runs || [];
  renderDualTelemetrySvg(
    "environments-telemetry-chart", "environments-telemetry-meta",
    rts.length + " Runtime · " + bps.length + " Browser · " + lcs.length + " 生命周期记录",
    "各节点运行环境与并发能力环形图",
    rts.slice(0, 4).map((r) => ({
      tag: (r.os || "OS").slice(0, 3).toUpperCase(),
      label: r.profile_id, value: Number(r.max_concurrency || 4), max: 12,
      display: (r.worker_id || "-") + " · 并发" + (r.max_concurrency || 4),
      tone: r.enabled ? "emerald" : "amber",
    })),
    "环境构建、盘位配置与隔离验证环形图",
    [
      { tag: "PROV", label: "远程受控构建", value: provs.length, max: Math.max(5, provs.length), display: provs.length + " 次构建", tone: "cyan" },
      { tag: "DISK", label: "盘位探测节点", value: (envB.disk_reports || []).length, max: 3, display: (envB.disk_reports || []).length + " 台节点", tone: "violet" },
      { tag: "OPT", label: "安装源配置", value: (envB.install_options || []).length, max: 5, display: (envB.install_options || []).length + " 条配置", tone: "amber" },
      { tag: "CLN", label: "隔离验证与清理", value: lcs.length, max: Math.max(6, lcs.length), display: lcs.length + " 次验后即删", tone: "emerald" },
    ],
    "💡 左环: 各节点已登记运行环境与并发能力    右环: 依赖构建、盘位配置与隔离测试验证统计"
  );

  // 5. Files
  const files = cache.managedFiles || [];
  const quotas = cache.fileQuotas || [];
  const pDataCnt = files.filter((f) => f.namespace === "PROJECT_DATA").length;
  const rOutCnt = files.filter((f) => f.namespace === "RUN_OUTPUT").length;
  renderDualTelemetrySvg(
    "files-telemetry-chart", "files-telemetry-meta",
    files.length + " 个受管文件 · " + quotas.length + " 个配额项目",
    "各爬虫项目存储文件与容量占比环形图",
    (quotas.length ? quotas.slice(0, 4).map((q) => ({
      tag: "QTA", label: q.project_id, value: Number(q.active_files || 0), max: Number(q.max_files || 64),
      display: (q.active_files || 0) + "/" + (q.max_files || 64) + " 文件 · " + (q.used_bytes || 0) + "B",
      tone: "cyan",
    })) : [{ tag: "QTA", label: "默认配额水位", value: files.length, max: 64, display: files.length + " / 64 文件", tone: "cyan" }]),
    "文件用途分类占比环形图",
    [
      { tag: "DATA", label: "爬虫输入配置/种子文件", value: pDataCnt, max: Math.max(1, files.length), display: pDataCnt + " 个输入配置文件", tone: "emerald" },
      { tag: "OUT", label: "任务抓取结果归档报告", value: rOutCnt, max: Math.max(1, files.length), display: rOutCnt + " 个结果归档报告", tone: "violet" },
    ],
    "💡 左环: 各爬虫项目文件数量与配额水位    右环: 爬虫输入种子文件与抓取结果归档报告占比"
  );

  // 7. Workers
  const ovs = (cache.workersOverview && cache.workersOverview.length) ? cache.workersOverview : (cache.workers || []);
  renderDualTelemetrySvg(
    "workers-telemetry-chart", "workers-telemetry-meta",
    ovs.filter((w) => w.online).length + " / " + ovs.length + " 节点 ONLINE",
    "各节点 CPU / 内存 / 磁盘综合负载环形图",
    ovs.slice(0, 4).map((w) => {
      const tel = w.telemetry;
      return {
        tag: w.online ? "ON" : "OFF", label: w.worker_id,
        value: tel ? Math.max(5, Math.round((Number(tel.cpu_percent || 0) + Number(tel.mem_percent || 0) + Number(tel.disk_percent || 0)) / 3)) : (w.online ? 24 : 5),
        max: 100,
        display: tel
          ? ("CPU " + Math.round(tel.cpu_percent) + "% · 存" + Math.round(tel.mem_percent) + "% · 盘" + Math.round(tel.disk_percent) + "%")
          : ("心跳 " + (w.heartbeat_age_seconds ?? "-") + "s前 · 证书" + (w.valid_certificates ?? 1) + "张"),
        tone: w.online ? "emerald" : "crimson",
      };
    }),
    "各节点实时上下行网速与任务吞吐环形图",
    ovs.slice(0, 4).map((w) => {
      const tel = w.telemetry;
      return {
        tag: tel ? "NET" : "LOAD", label: w.worker_id,
        value: tel ? Math.max(20, Math.min(2000, Math.round(Number(tel.net_rx_kbps || 0) + Number(tel.net_tx_kbps || 0)))) : Math.max(1, Number(w.succeeded_runs || 1)),
        max: tel ? 1200 : Math.max(1, Number(w.succeeded_runs || 0) + Number(w.failed_runs || 0)),
        display: tel
          ? ("↓" + tel.net_rx_kbps + " ↑" + tel.net_tx_kbps + " KB/s · 成" + (w.succeeded_runs ?? 0))
          : ("成" + (w.succeeded_runs ?? 0) + "/败" + (w.failed_runs ?? 0) + " · 部署" + (w.deployed_versions_count ?? 0)),
        tone: "cyan",
      };
    }),
    "💡 左环: 集群节点实时 CPU/内存/磁盘综合水位    右环: 集群节点实时上下行网速 (KB/s) 与成功运行数"
  );

  // 8. Alerts
  const rules = cache.alertRules || [];
  const evts = cache.alertEvents || [];
  const firingEvts = evts.filter((e) => e.status === "FIRING").length;
  const ackedEvts = evts.filter((e) => e.acknowledged).length;
  renderDualTelemetrySvg(
    "alerts-telemetry-chart", "alerts-telemetry-meta",
    rules.length + " 条规则 · " + evts.length + " 条事件",
    "告警规则监控状态与阈值对比环形图",
    rules.slice(0, 4).map((r) => ({
      tag: r.last_alert_status || "OK", label: r.rule_id,
      value: Number(r.last_observed_value ?? 0) + 1, max: Math.max(2, Number(r.threshold || 1) * 2),
      display: "观测 " + (r.last_observed_value ?? 0) + " / 阈值 " + (r.threshold ?? 1),
      tone: r.last_alert_status === "FIRING" ? "crimson" : "emerald",
    })),
    "告警事件触发与已确认闭环占比环形图",
    [
      { tag: "FIRE", label: "FIRING 告警事件", value: firingEvts, max: Math.max(1, evts.length), display: firingEvts + " 条触发", tone: "amber" },
      { tag: "ACK", label: "已确认 (ACK)", value: ackedEvts, max: Math.max(1, evts.length), display: ackedEvts + " 条已确认", tone: "emerald" },
      { tag: "OK", label: "恢复 / OK 事件", value: Math.max(0, evts.length - firingEvts), max: Math.max(1, evts.length), display: Math.max(0, evts.length - firingEvts) + " 条正常", tone: "cyan" },
    ],
    "💡 左环: 各告警规则当前观测值与阈值对比    右环: 告警事件触发与已确认 (ACK) 闭环占比"
  );

  // 9. Templates
  const tpls = cache.templates || [];
  const tplNodeBars = ((cache.workers && cache.workers.length) ? cache.workers.slice(0, 4) : [{ worker_id: "master" }]).map((w, idx) => {
    const cnt = tpls.filter((t) => (t.worker_ids || []).includes(w.worker_id)).length;
    return { tag: "N" + (idx + 1), label: w.worker_id + " 覆盖", value: cnt, max: Math.max(1, tpls.length), display: cnt + " 个可用模板", tone: ringTones[idx % ringTones.length] };
  });
  renderDualTelemetrySvg(
    "templates-telemetry-chart", "templates-telemetry-meta",
    "生效模板 " + tpls.length + " 个",
    "动态注册模板与系统预装模板占比环形图",
    [
      { tag: "CAT", label: "可信目录动态模板", value: Number(cache.catalogCount || 0), max: Math.max(1, tpls.length), display: (cache.catalogCount || 0) + " 个动态注册", tone: "emerald" },
      { tag: "STA", label: "只读预装静态模板", value: Number(cache.staticCount || tpls.length), max: Math.max(1, tpls.length), display: (cache.staticCount || tpls.length) + " 个静态预装", tone: "cyan" },
    ],
    "集群各节点可用启动模板覆盖环形图",
    tplNodeBars,
    "💡 左环: 动态注册模板与预装模板构成占比    右环: 集群各节点已绑定可用启动模板数量占比"
  );

  // 10. Access
  const pols = cache.accessPolicies || [];
  const rots = cache.credRotations || [];
  const allowCnt = pols.filter((p) => p.effect === "ALLOW").length;
  const denyCnt = pols.filter((p) => p.effect === "DENY").length;
  renderDualTelemetrySvg(
    "access-telemetry-chart", "access-telemetry-meta",
    pols.length + " 策略 · " + rots.length + " 凭据轮换",
    "三大用户组与允许/禁止规则环形图",
    [
      { tag: "ALW", label: "ALLOW 允许规则", value: allowCnt, max: Math.max(1, pols.length), display: allowCnt + " 条允许", tone: "emerald" },
      { tag: "DNY", label: "DENY 禁止规则", value: denyCnt, max: Math.max(1, pols.length), display: denyCnt + " 条优先拒绝", tone: "crimson" },
      { tag: "USR", label: "系统内置用户组", value: (cache.accessPrincipals || []).length, max: 4, display: (cache.accessPrincipals || []).length + " 个内置用户", tone: "cyan" },
    ],
    "各用户组权限级别与安全轮换环形图",
    [
      { tag: "ADM", label: "admin 超级管理员组", value: 1, max: 3, display: "全模块最高管理权限", tone: "emerald" },
      { tag: "OPS", label: "operator 运维操作员组", value: 1, max: 3, display: "项目部署与任务调度权限", tone: "cyan" },
      { tag: "VW", label: "viewer 只读观察员组", value: 1, max: 3, display: "安全只读观察权限", tone: "violet" },
    ],
    "💡 左环: 允许 (ALLOW) 与禁止 (DENY) 规则占比    右环: 超级管理员 (admin) / 操作员 / 观察员三组权限体系"
  );

  // 12. Audit
  const uniEvts = cache.unifiedAuditEvents || [];
  const modCounts = new Map();
  for (const e of uniEvts) {
    const m = e.module || "CORE";
    modCounts.set(m, (modCounts.get(m) || 0) + 1);
  }
  const sortedMods = [...modCounts.entries()].sort((a, b) => b[1] - a[1]);
  renderDualTelemetrySvg(
    "audit-telemetry-chart", "audit-telemetry-meta",
    "联合审计 " + uniEvts.length + " 条 · 核心审计 " + (cache.auditEvents || []).length + " 条",
    "高频业务模块审计事件占比环形图",
    sortedMods.slice(0, 4).map(([m, cnt], i) => ({
      tag: m.slice(0, 4), label: m, value: cnt, max: Math.max(1, uniEvts.length),
      display: cnt + " 条事件 (" + Math.round(cnt * 100 / Math.max(1, uniEvts.length)) + "%)",
      tone: i === 0 ? "cyan" : (i === 1 ? "emerald" : (i === 2 ? "violet" : "amber")),
    })),
    "其余模块安全审计记录占比环形图",
    sortedMods.slice(4, 8).map(([m, cnt]) => ({
      tag: m.slice(0, 4), label: m, value: cnt, max: Math.max(1, uniEvts.length),
      display: cnt + " 条只追加记录", tone: "emerald",
    })),
    "💡 左环与右环: 全平台 9 大模块只追加审计事件实时分布与占比"
  );

  // 13. Settings
  const st = cache.settings || {};
  const cap = st.capacity || {};
  const h = st.health || {};
  const ckpts = st.checkpoints || [];
  const rels = st.releases || [];
  renderDualTelemetrySvg(
    "settings-telemetry-chart", "settings-telemetry-meta",
    "PG " + (h.postgres_major ?? 17) + " · Schema v" + (h.schema_version ?? 34) + " · 检查点 " + ckpts.length,
    "数据库各模块账本数据量占比环形图",
    [
      { tag: "RUN", label: "任务运行与定时计划", value: Number(cap.runs_count || 0), max: Math.max(20, Number(cap.runs_count || 0)), display: (cap.runs_count || 0) + " 运行 · " + (cap.schedules_count || 0) + " 计划", tone: "cyan" },
      { tag: "PRJ", label: "项目版本与节点部署", value: Number(cap.deployments_count || 0), max: Math.max(20, Number(cap.deployments_count || 0)), display: (cap.project_versions_count || 0) + " 版本 · " + (cap.deployments_count || 0) + " 部署", tone: "emerald" },
      { tag: "ENV", label: "运行环境与浏览器配置", value: Number(cap.runtimes_count || 0) + Number(cap.browsers_count || 0), max: 20, display: (cap.runtimes_count || 0) + " 环境 · " + (cap.browsers_count || 0) + " 浏览器", tone: "violet" },
      { tag: "GOV", label: "告警事件与受管文件", value: Number(cap.alert_events_count || 0) + Number(cap.managed_files_count || 0), max: 40, display: (cap.alert_events_count || 0) + " 告警 · " + (cap.managed_files_count || 0) + " 文件", tone: "amber" },
    ],
    "节点证书、备份检查点与组件版本环形图",
    [
      { tag: "CERT", label: "mTLS 有效证书", value: Number(h.valid_certificates || 0), max: Math.max(3, Number(h.valid_certificates || 0)), display: (h.valid_certificates || 0) + " 张有效 / " + (h.revoked_certificates || 0) + " 吊销", tone: "emerald" },
      { tag: "CKPT", label: "不可变备份检查点", value: ckpts.length, max: Math.max(5, ckpts.length), display: ckpts.length + " 个快照", tone: "cyan" },
      { tag: "REL", label: "组件版本回滚台账", value: rels.length, max: Math.max(5, rels.length), display: rels.length + " 条组件记录", tone: "violet" },
    ],
    "💡 左环: 数据库各模块权威账本记录数量占比    右环: 节点 mTLS 证书、备份快照与组件版本记录分布"
  );
}

let cmdPaletteSelectedIndex = -1;

function canAccessCommandPath(reqPath) {
  if (!reqPath) return true;
  if (!role) return !IS_REAL_BROWSER;
  if (role === "admin" || tpRole === "admin") return true;
  if (!Array.isArray(currentAllowedPaths) || !currentAllowedPaths.length || currentAllowedPaths.includes("*")) return true;
  if (reqPath === "/metrics") return currentAllowedPaths.includes("/metrics") || currentAllowedPaths.includes("/");
  if (reqPath === "/workflows") return currentAllowedPaths.includes("/workflows") || currentAllowedPaths.includes("/tasks");
  if (reqPath === "/python-versions") return currentAllowedPaths.includes("/python-versions") || currentAllowedPaths.includes("/environments");
  if (reqPath === "/alerts/bots") return currentAllowedPaths.includes("/alerts");
  if (reqPath === "/settings/env-var" || reqPath === "/settings/maintenance") return currentAllowedPaths.includes("/settings");
  if (reqPath === "/profile") return true;
  return currentAllowedPaths.includes(reqPath);
}

function updateCommandSelectionHighlight(pop, nextIdx) {
  if (!pop || !pop.children) return;
  const items = [...pop.children].filter((el) => el && el.tagName && el.tagName.toLowerCase() === "button");
  if (!items.length) { cmdPaletteSelectedIndex = -1; return; }
  cmdPaletteSelectedIndex = ((nextIdx % items.length) + items.length) % items.length;
  items.forEach((el, idx) => {
    const sel = idx === cmdPaletteSelectedIndex;
    if (el.classList) el.classList.toggle("is-selected", sel);
    if (typeof el.setAttribute === "function") el.setAttribute("aria-selected", sel ? "true" : "false");
  });
}

function runGlobalCommandSearch(rawQuery) {
  const pop = $("global-command-results");
  if (!pop) return [];
  const q = String(rawQuery || "").trim().toLowerCase();
  pop.textContent = "";
  cmdPaletteSelectedIndex = -1;
  if (!q) {
    pop.hidden = true;
    return [];
  }
  if (IS_REAL_BROWSER && !role) {
    pop.hidden = true;
    return [];
  }
  const matches = [];
  const matchAll = (q === "*");
  if (IS_REAL_BROWSER) {
    const slimMenuEntries = [
      ["总览 · 集群概览", "/ dashboard overview 总览 仪表盘", "/", () => { tpActiveDashTab = "overview"; showPage("dashboard"); switchTpDashTab("overview"); }],
      ["总览 · 采集指标与性能", "/metrics perf 采集指标 性能 趋势", "/metrics", () => { tpActiveDashTab = "perf"; showPage("dashboard"); switchTpDashTab("perf"); }],
      ["任务管理", "/tasks runs 任务 调度 日志", "/tasks", () => showPage("runs")],
      ["流程编排", "/workflows schedules dag 流程 编排 工作流", "/workflows", () => showPage("schedules")],
      ["项目管理", "/projects 项目 代码 版本", "/projects", () => showPage("projects")],
      ["分布式节点", "/distribution workers 节点 worker", "/distribution", () => showPage("workers")],
      ["环境管理", "/environments 环境 python node pip npm shell", "/environments", () => showPage("environments")],
      ["Python 版本管理 (抽屉)", "/python-versions templates python 版本", "/python-versions", () => { showPage("environments"); if (typeof openSpPyverDrawer === "function") openSpPyverDrawer(); }],
      ["告警与通知", "/alerts 告警 监控 通知", "/alerts", () => { showPage("alerts"); if (typeof switchSpAlertsSubTab === "function") switchSpAlertsSubTab("rules"); }],
      ["群机器人通知配置", "/alerts/bots 飞书 钉钉 企微 机器人", "/alerts/bots", () => { showPage("alerts"); if (typeof switchSpAlertsSubTab === "function") switchSpAlertsSubTab("bots"); }],
      ["全局变量 / 密钥", "/settings/env-var 环境变量 密钥", "/settings/env-var", () => { spActiveSettingsSub = "envvar"; showPage("settings"); showTpSettingsSubPane("envvar"); }],
      ["权限与审计 · 用户角色", "/users access 用户 权限 rbac", "/users", () => { showPage("access"); if (typeof switchSpSecuritySubTab === "function") switchSpSecuritySubTab("users"); }],
      ["权限与审计 · 操作审计", "/audit 审计 记录", "/audit", () => { showPage("access"); if (typeof switchSpSecuritySubTab === "function") switchSpSecuritySubTab("audit"); }],
      ["系统维护 (日志清理 / 存储 / 更新)", "/settings/maintenance 维护 日志 存储 更新", "/settings/maintenance", () => { spActiveSettingsSub = "maintenance"; showPage("settings"); showTpSettingsSubPane("maintenance"); }],
      ["AI 运维副驾驶 (抽屉)", "/chat ai 助手 诊断", "/chat", () => { if (typeof openSpAiDrawer === "function") openSpAiDrawer("chat"); }],
      ["AI 模型配置 (抽屉)", "/chat/settings ai 模型 deepseek", "/chat", () => { if (typeof openSpAiDrawer === "function") openSpAiDrawer("settings"); }],
      ["个人资料与修改密码 (抽屉)", "/profile 个人资料 密码 账号", "/profile", () => { if (typeof openSpProfileDrawer === "function") openSpProfileDrawer(); }],
    ];
    for (const [label, keywords, reqPath, actFn] of slimMenuEntries) {
      if (!canAccessCommandPath(reqPath)) continue;
      if (matchAll || label.toLowerCase().includes(q) || keywords.toLowerCase().includes(q)) {
        matches.push({
          kind: "MENU", label, sub: "跳转 " + keywords.split(" ")[0],
          act: actFn,
        });
      }
    }
  } else {
    const pageToPath = new Map((typeof TASKPYRO_PAGE_SPEC !== "undefined" ? TASKPYRO_PAGE_SPEC : []).map((x) => [x.page, x.path]));
    for (const [pageKey, title] of Object.entries(PAGE_TITLES)) {
      if (pageKey === "detail") continue;
      const reqPath = pageToPath.get(pageKey) || "";
      if (role && reqPath && !canAccessCommandPath(reqPath)) continue;
      const routePath = "/" + pageKey;
      if (matchAll || pageKey.toLowerCase().includes(q) || title.toLowerCase().includes(q) || routePath.toLowerCase().includes(q)) {
        matches.push({
          kind: "MENU", label: title, sub: "跳转栏目 " + routePath,
          act: () => showPage(pageKey),
        });
      }
    }
  }
  for (const [themeName, themeKey, btnIcon] of [
    ["☀ 浅色外观 (Light)", "light-theme", "☀"],
    ["🌙 深色外观 (Dark)", "obsidian", "🌙"],
  ]) {
    if ("主题 theme".includes(q) || themeName.toLowerCase().includes(q)) {
      matches.push({
        kind: "THEME", label: themeName, sub: "一键切换全站视觉主题",
        act: () => {
          const shell = $("app-shell");
          if (!shell) return;
          shell.classList.remove("cyber-theme");
          shell.classList.remove("light-theme");
          if (themeKey === "light-theme") shell.classList.add("light-theme");
          if ($("theme-toggle")) $("theme-toggle").textContent = btnIcon;
        },
      });
    }
  }
  if (canAccessCommandPath("/projects")) {
    const seenProjs = new Set();
    const mergedProjs = [...(Array.isArray(tpProjectCardsCache) ? tpProjectCardsCache : []), ...(cache.projects || [])];
    for (const p of mergedProjs) {
      const pid = String((p && p.project_id) || "");
      if (!pid || seenProjs.has(pid)) continue;
      seenProjs.add(pid);
      if (pid.toLowerCase().includes(q)) {
        matches.push({
          kind: "PROJ", label: pid, sub: (p.versions || 0) + " 个版本 · 查看项目",
          act: async () => {
            showPage("projects");
            if (IS_REAL_BROWSER) {
              if ($("tp-proj-search-input")) $("tp-proj-search-input").value = pid;
              if (typeof renderTpProjectCards === "function") renderTpProjectCards();
            } else {
              $("project-id").value = pid;
              await loadVersions();
            }
          },
        });
      }
    }
  }
  if (canAccessCommandPath("/distribution")) {
    for (const w of cache.workers || []) {
      if (String(w.worker_id || "").toLowerCase().includes(q)) {
        matches.push({
          kind: "NODE", label: w.worker_id, sub: (w.status || "-") + " · " + (w.online ? "ONLINE" : "offline"),
          act: () => showPage("workers"),
        });
      }
    }
  }
  const seenTaskIds = new Set();
  if (canAccessCommandPath("/tasks")) {
    for (const t of (IS_REAL_BROWSER && Array.isArray(tpTasksApiCache) ? tpTasksApiCache : [])) {
      const hayT = [t.id, t.project_id, t.worker_id, t.command].map((x) => String(x || "").toLowerCase()).join(" ");
      if (hayT.includes(q)) {
        seenTaskIds.add(t.id);
        matches.push({
          kind: "TASK", label: t.id, sub: (t.worker_id || "-") + " · " + (t.sched_rule || "调度任务"),
          act: () => {
            showPage("runs");
            if ($("tp-task-search-input")) $("tp-task-search-input").value = t.id;
            tpPagerStates.tasks.page = 1;
            renderTpTasksFromCache();
          },
        });
      }
    }
    for (const s of cache.schedules || []) {
      if (seenTaskIds.has(s.schedule_id)) continue;
      const hayS = [s.schedule_id, s.template_id, s.worker_id].map((x) => String(x || "").toLowerCase()).join(" ");
      if (hayS.includes(q)) {
        matches.push({
          kind: "TASK", label: s.schedule_id, sub: s.worker_id + " · 定时任务 " + s.template_id,
          act: () => {
            showPage("runs");
            if (IS_REAL_BROWSER && $("tp-task-search-input")) {
              $("tp-task-search-input").value = s.schedule_id;
              tpPagerStates.tasks.page = 1;
              renderTpTasksFromCache();
            } else {
              if ($("tp-task-card-node-filter")) $("tp-task-card-node-filter").value = s.worker_id;
              renderTpUnifiedTasks();
            }
          },
        });
      }
    }
  }
  if (canAccessCommandPath("/environments")) {
    const seenEnvs = new Set();
    const mergedRts = [...(Array.isArray(tpDistEnvsCache) ? tpDistEnvsCache : []), ...(cache.runtimes || [])];
    for (const rt of mergedRts) {
      const eid = String((rt && (rt.profile_id || rt.id)) || "");
      if (!eid || seenEnvs.has(eid)) continue;
      seenEnvs.add(eid);
      const hayRt = [eid, rt.worker_id, rt.python_version, rt.node_version].map((x) => String(x || "").toLowerCase()).join(" ");
      if (hayRt.includes(q)) {
        matches.push({
          kind: "ENV", label: eid, sub: (rt.worker_id || "-") + " · " + (rt.python_version ? ("Python " + rt.python_version) : (rt.node_version || "env")),
          act: () => { showPage("environments"); openTpPipModal(eid); },
        });
      }
    }
  }
  if (canAccessCommandPath("/tasks")) {
    for (const r of (cache.runs || []).slice(0, 40)) {
      const hay = [r.run_id, r.worker_id, r.project_version_id, r.state].map((x) => String(x || "").toLowerCase()).join(" ");
      if (hay.includes(q)) {
        matches.push({
          kind: "RUN", label: short(r.run_id, 18),
          sub: (r.state || "-") + " · " + (r.worker_id || "-") + " · " + String(r.project_version_id || "").split("@")[0],
          act: async () => { await loadRun(r.run_id); },
        });
      }
    }
  }
  if (!IS_REAL_BROWSER && canAccessCommandPath("/python-versions")) {
    for (const t of cache.templates || []) {
      if (String(t.template_id || "").toLowerCase().includes(q) || String(t.project_version_id || "").toLowerCase().includes(q)) {
        matches.push({
          kind: "TPL", label: t.template_id, sub: short(t.project_version_id || "-", 24),
          act: () => showPage("templates"),
        });
      }
    }
  }
  if (canAccessCommandPath("/workflows")) {
    for (const wf of cache.workflows || []) {
      if (String(wf.workflow_id || "").toLowerCase().includes(q) || String(wf.name || "").toLowerCase().includes(q)) {
        matches.push({
          kind: "DAG", label: wf.workflow_id, sub: wf.name || "多步工作流",
          act: () => showPage("schedules"),
        });
      }
    }
  }
  const topMatches = matches.slice(0, 8);
  if (!topMatches.length) {
    const empty = document.createElement("div");
    empty.className = "command-result-item";
    empty.textContent = "未找到匹配 \"" + rawQuery + "\" 的栏目、项目、Run 或节点";
    pop.appendChild(empty);
    pop.hidden = false;
    return [];
  }
  topMatches.forEach((item, idx) => {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "command-result-item" + (idx === 0 ? " is-selected" : "");
    btn.setAttribute("role", "option");
    btn.setAttribute("aria-selected", idx === 0 ? "true" : "false");
    const left = document.createElement("span");
    left.className = "row-actions";
    const tag = document.createElement("span");
    tag.className = "command-tag";
    tag.textContent = item.kind;
    const strong = document.createElement("strong");
    strong.textContent = item.label;
    left.appendChild(tag);
    left.appendChild(strong);
    const right = document.createElement("span");
    right.className = "command-sub";
    right.textContent = item.sub;
    btn.appendChild(left);
    btn.appendChild(right);
    btn.addEventListener("mouseenter", () => updateCommandSelectionHighlight(pop, idx));
    btn.addEventListener("click", async () => {
      pop.hidden = true;
      cmdPaletteSelectedIndex = -1;
      $("global-command-input").value = "";
      if (typeof $("global-command-input").blur === "function") $("global-command-input").blur();
      try { clearError(); await item.act(); } catch (err) { fail(err); }
    });
    pop.appendChild(btn);
  });
  cmdPaletteSelectedIndex = 0;
  pop.hidden = false;
  return topMatches;
}

async function probeAllActiveRuntimesNow() {
  const active = (cache.runtimes || []).filter((r) => r.enabled);
  if (!active.length) throw new Error("当前没有启用中的 Runtime Profile");
  $("runtime-status").textContent = "正在批量派发 " + active.length + " 个 Runtime 探针…";
  let dispatched = 0;
  let skipped = 0;
  for (const r of active) {
    try {
      await post("/api/v1/environments/runtimes/" + segment(r.profile_id) + "/probe", {});
      dispatched += 1;
    } catch (_) {
      skipped += 1;
    }
  }
  if (!dispatched) throw new Error("所有启用 Runtime 均未找到已部署可匹配的探针模板");
  $("runtime-status").textContent = "已批量派发 " + dispatched + " 个 Runtime 探针验证任务" + (skipped ? "（跳过 " + skipped + " 个无匹配模板）" : "");
  await Promise.all([loadEnvironments(), loadRuns()]);
  return { dispatched, skipped };
}

async function evaluateAllAlertRulesNow() {
  const active = (cache.alertRules || []).filter((r) => r.enabled);
  if (!active.length) throw new Error("当前没有启用中的告警规则");
  $("alert-status").textContent = "正在批量评估 " + active.length + " 条告警规则…";
  let firingCnt = 0;
  for (const r of active) {
    const ev = await post("/api/v1/alerts/rules/" + segment(r.rule_id) + "/evaluate", {});
    if (ev && ev.status === "FIRING") firingCnt += 1;
  }
  $("alert-status").textContent = "已批量评估 " + active.length + " 条规则 · 触发 FIRING " + firingCnt + " 条";
  await loadAlerts();
  return { evaluated: active.length, firing: firingCnt };
}

async function ackAllFiringAlertsNow() {
  const unacked = (cache.alertEvents || []).filter((e) => e.status === "FIRING" && !e.acknowledged);
  const note = ($("alert-ack-note").value || "批量核实确认处理").trim();
  if (!unacked.length) {
    $("alert-status").textContent = "当前没有未确认的 FIRING 告警事件";
    return { acked: 0 };
  }
  $("alert-status").textContent = "正在批量确认 " + unacked.length + " 条未确认 FIRING 告警…";
  let acked = 0;
  for (const e of unacked) {
    const aid = e.alert_id || e.event_id;
    await post("/api/v1/alerts/events/" + segment(aid) + "/ack", { note });
    acked += 1;
  }
  $("alert-status").textContent = "已一键确认全部 " + acked + " 条 FIRING 告警 (" + note + ")";
  await loadAlerts();
  return { acked };
}

if ($("layout-toggle")) {
  $("layout-toggle").addEventListener("click", () => {
    if (window.innerWidth <= 640) document.body.classList.toggle("mobile-nav-open");
    else document.body.classList.toggle("nav-collapsed");
  });
}

function initDashboardComposition() {
  const page = document.querySelector('.page[data-view="dashboard"]');
  if (!page || page.querySelector(".dashboard-top-layout")) return;
  const primary = page.querySelector(":scope > .stat-grid");
  const secondary = page.querySelector(":scope > .sub-stat-grid");
  const telemetry = page.querySelector(":scope > .telemetry-banner-panel");
  if (!primary || !secondary || !telemetry) return;
  const top = document.createElement("div");
  top.className = "dashboard-top-layout";
  const kpis = document.createElement("div");
  kpis.className = "dashboard-kpi-zone";
  page.insertBefore(top, primary);
  top.appendChild(kpis);
  kpis.appendChild(primary);
  kpis.appendChild(secondary);
  top.appendChild(telemetry);
}
initDashboardComposition();
document.querySelector(".nav-more-toggle")?.addEventListener("click", () => {
  document.querySelector(".nav-list")?.classList.toggle("more-open");
});

let tpActiveDashTab = "tasks";
let tpActiveChartSub = "hourly";
let tpDayModalState = { dateKey: "", filter: "ALL", page: 1 };
let tpHoveredHour = null;
let tpUiLang = "zh";

function switchTpDashTab(tabName, opts = {}) {
  let resolved = tabName || "overview";
  if (IS_REAL_BROWSER && (resolved === "tasks" || resolved === "nodes" || resolved === "charts")) {
    resolved = resolved === "charts" ? "perf" : "overview";
  }
  tpActiveDashTab = resolved;
  if (IS_REAL_BROWSER && currentPage === "dashboard" && !(opts && opts.skipHash) && typeof syncUrlHashForPage === "function") {
    syncUrlHashForPage("dashboard");
  }
  if (IS_REAL_BROWSER) scheduleDashOpsPoll(true);
  const tabIds = {
    overview: ["tp-tab-overview", "tp-pane-overview"],
    tasks: ["tp-tab-tasks", "tp-pane-tasks"],
    nodes: ["tp-tab-nodes", "tp-pane-nodes"],
    perf: ["tp-tab-perf", "tp-pane-perf"],
    charts: ["tp-tab-charts", "tp-pane-charts"],
  };
  for (const [key, [btnId, paneId]] of Object.entries(tabIds)) {
    const btn = $(btnId);
    const pane = $(paneId);
    const isActive = key === tpActiveDashTab;
    if (btn) btn.classList.toggle("active", isActive);
    if (pane) pane.hidden = !isActive;
  }
  if (tpActiveDashTab !== "perf" && typeof stopMetricsLivePoll === "function") {
    stopMetricsLivePoll();
  }
  if (IS_REAL_BROWSER && role) {
    if (typeof renderTaskPyroDashboardPanes === "function") renderTaskPyroDashboardPanes();
    if (tpActiveDashTab === "perf" && typeof loadMetrics === "function") {
      loadMetrics({ respectTtl: true, swallowError: true }).catch(() => null);
    }
  }
}

function switchTpChartSub(subName) {
  tpActiveChartSub = subName || "hourly";
  const subs = {
    hourly: ["tp-subtab-hourly", "tp-chart-sub-hourly"],
    daily: ["tp-subtab-daily", "tp-chart-sub-daily"],
    gantt: ["tp-subtab-gantt", "tp-chart-sub-gantt"],
  };
  for (const [key, [btnId, paneId]] of Object.entries(subs)) {
    const btn = $(btnId);
    const pane = $(paneId);
    const isActive = key === tpActiveChartSub;
    if (btn) btn.classList.toggle("active", isActive);
    if (pane) pane.hidden = !isActive;
  }
}

function syncTpChartNodeSelect(workers) {
  const sel = $("tp-chart-node-select");
  if (!sel) return;
  const prev = sel.value || "";
  sel.textContent = "";
  const allOpt = document.createElement("option");
  allOpt.value = "";
  allOpt.textContent = tpUiLang === "en" ? "All Nodes" : "全部节点";
  sel.appendChild(allOpt);
  const ovById = new Map((cache.workersOverview || []).map((w) => [w.worker_id, w]));
  for (const w of workers) {
    const ov = ovById.get(w.worker_id) || w;
    const opt = document.createElement("option");
    opt.value = w.worker_id;
    const hostNote = ov.host_label && ov.host_label !== w.worker_id ? (" (" + ov.host_label + ")") : "";
    opt.textContent = w.worker_id + hostNote;
    sel.appendChild(opt);
  }
  if (prev && workers.some((w) => w.worker_id === prev)) sel.value = prev;
}

function renderTaskPyroDashboardPanes() {
  const runs = Array.isArray(cache.runs) ? cache.runs : [];
  const workers = Array.isArray(cache.workers) ? cache.workers : [];
  const schedules = Array.isArray(cache.schedules) ? cache.schedules : [];
  const projects = Array.isArray(cache.projects) ? cache.projects : [];
  const runtimes = Array.isArray(cache.runtimes) ? cache.runtimes : [];

  if ($("tp-version-badge")) {
    $("tp-version-badge").hidden = true;
  }

  const renderLegacyDashTabs = !IS_REAL_BROWSER;
  const renderPerfPane = !IS_REAL_BROWSER || (currentPage === "dashboard" && tpActiveDashTab === "perf");
  const renderOverviewPane = !IS_REAL_BROWSER || (currentPage === "dashboard" && tpActiveDashTab === "overview");

  if (renderLegacyDashTabs) {
    syncTpChartNodeSelect(workers);

    // Tab 2: 任务监控 (Image #2)
    const activeRuns = runs.filter((r) => ACTIVE_STATES.has(r.state)).length;
    const activeScheds = schedules.filter((s) => s.state === "ACTIVE" || s.enabled !== false).length;
    const completedRuns = runs.filter((r) => r.state === "SUCCEEDED").length;
    const errorRuns = runs.filter((r) => ["FAILED", "TIMED_OUT", "LOST"].includes(r.state)).length;
    const pausedScheds = schedules.filter((s) => s.state === "PAUSED" || s.enabled === false).length;
    if ($("tp-count-active")) $("tp-count-active").textContent = String(activeRuns + activeScheds);
    if ($("tp-count-completed")) $("tp-count-completed").textContent = String(completedRuns);
    if ($("tp-count-error")) $("tp-count-error").textContent = String(errorRuns);
    if ($("tp-count-paused")) $("tp-count-paused").textContent = String(pausedScheds);

    // 项目任务分布
    const projBox = $("tp-project-dist-list");
    if (projBox) {
      projBox.textContent = "";
      const countsByProj = new Map();
      for (const p of projects) countsByProj.set(p.project_id, 0);
      for (const r of runs) {
        const pid = String(r.project_version_id || "").split("@")[0] || "default";
        countsByProj.set(pid, (countsByProj.get(pid) || 0) + 1);
      }
      if (!countsByProj.size) {
        emptyText(projBox, "暂无已发布项目记录。");
      } else {
        const sortedProjs = [...countsByProj.entries()].sort((a, b) => b[1] - a[1]).slice(0, 5);
        for (const [pid, cnt] of sortedProjs) {
        const item = document.createElement("button");
        item.type = "button";
        item.className = "tp-dist-item";
        const left = document.createElement("div");
        left.className = "tp-dist-left";
        const dot = document.createElement("span");
        dot.className = "tp-dist-dot tp-dist-dot-green";
        const copy = document.createElement("div");
        copy.className = "tp-dist-copy";
        const st = document.createElement("strong");
        st.textContent = pid;
        const sm = document.createElement("small");
        sm.textContent = cnt + " 任务";
        copy.appendChild(st);
        copy.appendChild(sm);
        left.appendChild(dot);
        left.appendChild(copy);
        const num = document.createElement("strong");
        num.className = "tp-dist-num-green";
        num.textContent = String(cnt);
        item.appendChild(left);
        item.appendChild(num);
        item.addEventListener("click", () => {
          showPage("runs");
          if ($("filter-project")) $("filter-project").value = pid;
          if (tablePagination.has("runs")) tablePagination.get("runs").page = 1;
          loadRuns().catch(fail);
        });
        projBox.appendChild(item);
        }
      }
    }

    // 环境任务分布
    const envBox = $("tp-env-dist-list");
    if (envBox) {
      envBox.textContent = "";
      const countsByEnv = new Map();
      for (const r of runs) {
        const wid = r.worker_id || "";
        const matchedRt = runtimes.find((rt) => rt.worker_id === wid && rt.enabled);
        const envLabel = matchedRt ? matchedRt.profile_id : (wid || "unassigned-runtime");
        countsByEnv.set(envLabel, (countsByEnv.get(envLabel) || 0) + 1);
      }
      for (const rt of runtimes) {
        const key = rt.profile_id || rt.python_version || "";
        if (key && !countsByEnv.has(key)) countsByEnv.set(key, 0);
      }
      if (!countsByEnv.size) {
        emptyText(envBox, "暂无运行环境记录。");
      } else {
      const sortedEnvs = [...countsByEnv.entries()].sort((a, b) => b[1] - a[1]).slice(0, 5);
      for (const [envName, cnt] of sortedEnvs) {
        const item = document.createElement("button");
        item.type = "button";
        item.className = "tp-dist-item";
        const left = document.createElement("div");
        left.className = "tp-dist-left";
        const dot = document.createElement("span");
        dot.className = "tp-dist-dot tp-dist-dot-purple";
        const copy = document.createElement("div");
        copy.className = "tp-dist-copy";
        const st = document.createElement("strong");
        st.textContent = envName;
        const sm = document.createElement("small");
        sm.textContent = cnt + " 任务";
        copy.appendChild(st);
        copy.appendChild(sm);
        left.appendChild(dot);
        left.appendChild(copy);
        const num = document.createElement("strong");
        num.className = "tp-dist-num-purple";
        num.textContent = String(cnt);
        item.appendChild(left);
        item.appendChild(num);
        item.addEventListener("click", () => {
          showPage("environments");
          if (IS_REAL_BROWSER) {
            if ($("tp-dist-env-filter")) $("tp-dist-env-filter").value = envName;
            if (typeof loadTpDistributedEnvs === "function") loadTpDistributedEnvs().catch(() => null);
            return;
          }
          const matchedRt = runtimes.find((rt) => rt.profile_id === envName);
          if (matchedRt && matchedRt.profile_id && typeof showRuntimeDetail === "function") {
            showRuntimeDetail(matchedRt.profile_id).catch(fail);
          }
        });
        envBox.appendChild(item);
      }
      }
    }

    // Tab 3: 工作节点 (Image #3)
    if ($("tp-node-total")) $("tp-node-total").textContent = String(workers.length);
    if ($("tp-node-online")) $("tp-node-online").textContent = String(workers.filter((w) => w.online).length);
    if ($("tp-node-active-runs")) $("tp-node-active-runs").textContent = String(activeRuns);
    if ($("tp-node-total-runs")) $("tp-node-total-runs").textContent = String(runs.length);
  }

  // Tab 4: 性能 (Image #1) — 100% real host / telemetry metrics
  const ovList = Array.isArray(cache.workersOverview) && (dashOps.nodeSnapshot || cache.workersOverview.length) ? cache.workersOverview : workers;
  const hl = cache.masterHostLive;
  if (renderPerfPane) {
  const mainTel = (ovList.find((w) => w.telemetry)?.telemetry) || {};
  const hasRealHost = !!(hl || mainTel.cpu_percent !== undefined);
  const cpuCores = hl && hl.cpu_cores ? Number(hl.cpu_cores) : 8;
  const avgCpu = hl ? Number(hl.cpu_percent || 0) : (mainTel.cpu_percent !== undefined ? Number(mainTel.cpu_percent) : 0);
  const peakCpu = hl && hl.peak_cpu_percent !== undefined ? Number(hl.peak_cpu_percent) : avgCpu;
  const load1m = hl && hl.load_1m !== undefined ? Number(hl.load_1m) : null;
  const freqMhz = hl && hl.cpu_freq_mhz ? Number(hl.cpu_freq_mhz) : null;
  const perCore = hl && Array.isArray(hl.per_core_percent) && hl.per_core_percent.length
    ? hl.per_core_percent
    : Array.from({ length: cpuCores }, () => avgCpu);

  const memUsedMb = hl ? Number(hl.mem_used_mb || 0) : Number(mainTel.mem_used_mb || 0);
  const memTotalMb = hl ? Number(hl.mem_total_mb || 0) : Number(mainTel.mem_total_mb || 0);
  const memAvailMb = hl && hl.mem_available_mb !== undefined ? Number(hl.mem_available_mb) : Math.max(0, memTotalMb - memUsedMb);
  const memCachedMb = hl && hl.mem_cached_mb !== undefined ? Number(hl.mem_cached_mb) : 0;
  const memUsedGb = memUsedMb / 1024;
  const memTotalGb = memTotalMb / 1024;
  const memFreeGb = memAvailMb / 1024;
  const memPct = hl ? Number(hl.mem_percent || 0) : (memTotalGb > 0 ? Number(((memUsedGb / memTotalGb) * 100).toFixed(1)) : 0);

  const swapTotalMb = hl ? Number(hl.swap_total_mb || 0) : 0;
  const swapUsedMb = hl ? Number(hl.swap_used_mb || 0) : 0;
  const swapPct = hl ? Number(hl.swap_percent || 0) : 0;
  const diskUsedGb = hl ? Number(hl.disk_used_gb || 0) : Number(mainTel.disk_used_gb || 0);
  const diskTotalGb = hl ? Number(hl.disk_total_gb || 0) : Number(mainTel.disk_total_gb || 0);
  const diskPct = hl ? Number(hl.disk_percent || 0) : (diskTotalGb > 0 ? Number(((diskUsedGb / diskTotalGb) * 100).toFixed(1)) : 0);

  const storedCount = cache.metrics && cache.metrics.telemetry && cache.metrics.telemetry.stored_succeeded !== undefined
    ? Number(cache.metrics.telemetry.stored_succeeded)
    : null;

  if ($("tp-cpu-cores-label")) $("tp-cpu-cores-label").textContent = hasRealHost ? (perCore.length + " 核心") : "—";
  if ($("tp-cpu-avg")) $("tp-cpu-avg").textContent = hasRealHost ? (avgCpu.toFixed(1) + "%") : "—";
  if ($("tp-cpu-freq")) $("tp-cpu-freq").textContent = freqMhz ? (freqMhz + " MHz") : (hasRealHost ? "动态睿频" : "—");
  if ($("tp-cpu-peak")) $("tp-cpu-peak").textContent = hasRealHost ? (peakCpu.toFixed(1) + "%") : "—";
  if ($("tp-cpu-load")) $("tp-cpu-load").textContent = load1m !== null ? load1m.toFixed(2) : "—";

  const coreGrid = $("tp-cpu-core-grid");
  if (coreGrid) {
    coreGrid.textContent = "";
    perCore.forEach((rawPct, i) => {
      const cVal = Math.max(0, Math.min(100, Math.round(Number(rawPct) || 0)));
      const col = document.createElement("div");
      col.className = "tp-core-col";
      const bar = document.createElement("div");
      bar.className = "tp-core-bar";
      bar.textContent = cVal + "%";
      const lbl = document.createElement("span");
      lbl.className = "tp-core-label";
      lbl.textContent = "C" + i;
      col.appendChild(bar);
      col.appendChild(lbl);
      coreGrid.appendChild(col);
    });
  }

  const cacheDisplay = memCachedMb > 0
    ? (memCachedMb >= 1024 ? ((memCachedMb / 1024).toFixed(2) + " GB") : (memCachedMb + " MB"))
    : (storedCount !== null ? (storedCount.toLocaleString() + " 条入库") : "0 MB");
  if ($("tp-mem-total-label")) $("tp-mem-total-label").textContent = memTotalGb > 0 ? ("总计: " + memTotalGb.toFixed(2) + " GB") : "总计: —";
  if ($("tp-mem-pct")) $("tp-mem-pct").textContent = memTotalGb > 0 ? (memPct.toFixed(1) + "%") : "—";
  if ($("tp-mem-free")) $("tp-mem-free").textContent = memTotalGb > 0 ? (memFreeGb.toFixed(2) + " GB") : "—";
  if ($("tp-mem-cache")) $("tp-mem-cache").textContent = hasRealHost ? cacheDisplay : "—";
  if ($("tp-mem-bar-text")) $("tp-mem-bar-text").textContent = memTotalGb > 0 ? (memUsedGb.toFixed(2) + " GB / " + memTotalGb.toFixed(2) + " GB") : "—";
  if ($("tp-mem-bar-fill")) $("tp-mem-bar-fill").className = "tp-progress-fill tp-fill-amber " + pctBucketClass(memPct);
  if (swapTotalMb > 0) {
    if ($("tp-swap-or-disk-label")) $("tp-swap-or-disk-label").textContent = "交换分区占用";
    if ($("tp-second-bar-title")) $("tp-second-bar-title").textContent = "交换分区";
    if ($("tp-disk-pct")) $("tp-disk-pct").textContent = swapPct.toFixed(1) + "%";
    if ($("tp-disk-bar-text")) $("tp-disk-bar-text").textContent = (swapUsedMb / 1024).toFixed(2) + " GB / " + (swapTotalMb / 1024).toFixed(2) + " GB";
    if ($("tp-disk-bar-fill")) $("tp-disk-bar-fill").className = "tp-progress-fill tp-fill-green " + pctBucketClass(swapPct);
  } else {
    if ($("tp-swap-or-disk-label")) $("tp-swap-or-disk-label").textContent = "系统磁盘占用 (Swap未开启)";
    if ($("tp-second-bar-title")) $("tp-second-bar-title").textContent = "系统磁盘分区";
    if ($("tp-disk-pct")) $("tp-disk-pct").textContent = diskTotalGb > 0 ? (diskPct.toFixed(1) + "%") : "—";
    if ($("tp-disk-bar-text")) $("tp-disk-bar-text").textContent = diskTotalGb > 0 ? (diskUsedGb.toFixed(2) + " GB / " + diskTotalGb.toFixed(2) + " GB") : "—";
    if ($("tp-disk-bar-fill")) $("tp-disk-bar-fill").className = "tp-progress-fill tp-fill-green " + pctBucketClass(diskPct);
  }
  }

  // Populate 1:1 SpiderPro System Overview Card (demo-01-dash-overview.png)
  const allTasksList = Array.isArray(tpTasksApiCache) ? tpTasksApiCache : schedules;
  const totalTasksCnt = allTasksList.length;
  const activeTasksCnt = allTasksList.filter((t) => t.active !== false && t.state !== "PAUSED").length;
  const envCnt = (Array.isArray(tpDistEnvsCache) && tpDistEnvsCache.length)
    ? tpDistEnvsCache.filter((r) => r && r.enabled !== false).length
    : runtimes.filter((r) => r && r.enabled !== false).length;
  const projCnt = (Array.isArray(tpProjectCardsCache) && tpProjectCardsCache.length) ? tpProjectCardsCache.length : projects.length;
  const onlineNodeCnt = workers.filter((w) => w.online).length;
  if ($("tp-sysov-total-tasks")) $("tp-sysov-total-tasks").textContent = String(totalTasksCnt);
  if ($("tp-sysov-active-tasks")) $("tp-sysov-active-tasks").textContent = String(activeTasksCnt);
  if ($("tp-sysov-envs")) $("tp-sysov-envs").textContent = String(envCnt);
  if ($("tp-sysov-projects")) $("tp-sysov-projects").textContent = String(projCnt);
  if ($("tp-sysov-nodes-conn")) $("tp-sysov-nodes-conn").textContent = onlineNodeCnt + " / " + workers.length;
  if (workers.length > 0) spWorkersFetched = true;
  syncTopClusterPill();
  if ($("tp-sysov-uptime")) $("tp-sysov-uptime").textContent = (hl && hl.uptime_seconds) ? formatUptimeSeconds(hl.uptime_seconds) : "—";
  if ($("tp-sysov-host-id")) $("tp-sysov-host-id").textContent = (hl && hl.hostname) ? hl.hostname : (getDefaultWorkerId() || "master");

  if ($("tp-sysov-plat")) $("tp-sysov-plat").textContent = "平台: " + ((hl && hl.platform_str) ? hl.platform_str : "—");
  if ($("tp-sysov-arch")) $("tp-sysov-arch").textContent = "架构: " + ((hl && hl.arch_bits) ? hl.arch_bits : "—");
  if ($("tp-sysov-py")) $("tp-sysov-py").textContent = "Python: " + ((hl && hl.python_version) ? hl.python_version : "—");

  if (renderOverviewPane) {
    renderSpatialBentoPanels(ovList, runs, envCnt, hl);
    if ($("sp-stream-chart-pane") && !$("sp-stream-chart-pane").hidden) {
      renderTpDailyTrendChart();
    }
  }
  if (renderLegacyDashTabs) {
    renderTpDailyTrendChart();
    renderTpHourlyAreaChart();
    renderTpCalendarAndGantt();
  }
}

function buildSpatialRingSvg(pct, tone) {
  const p = Math.max(0, Math.min(100, Math.round(Number(pct) || 0)));
  const r = 27;
  const circ = 169.65;
  const offset = (circ * (1 - p / 100)).toFixed(2);
  const svg = svgEl("svg", { class: "sp-ring-svg sp-ring-" + tone, viewBox: "0 0 68 68", "aria-hidden": "true" });
  svg.appendChild(svgEl("circle", { class: "sp-ring-track", cx: "34", cy: "34", r: String(r), fill: "none", "stroke-width": "5.5" }));
  svg.appendChild(svgEl("circle", {
    class: "sp-ring-arc", cx: "34", cy: "34", r: String(r), fill: "none", "stroke-width": "5.5",
    "stroke-linecap": "round", "stroke-dasharray": String(circ), "stroke-dashoffset": offset,
    transform: "rotate(-90 34 34)",
  }));
  const txt = svgEl("text", { class: "sp-ring-txt", x: "34", y: "38", "text-anchor": "middle" });
  txt.textContent = p + "%";
  svg.appendChild(txt);
  return svg;
}

// Dashboard-only, read-only activity feed. No point or day is synthesized from cached run pages.
const dashOps = {
  data: null, epoch: -1, actor: null, accepted: 0, failed: false, nodeSnapshot: false,
  timer: null, inFlight: false, inFlightPromise: null, inFlightEpoch: -1, inFlightActor: null,
};
function dashOverviewVisible() { return IS_REAL_BROWSER && Boolean(role) && currentPage === "dashboard" && tpActiveDashTab === "overview" && !document.hidden; }
function scheduleDashOpsPoll(immediate = false) {
  if (dashOps.timer !== null) { clearTimeout(dashOps.timer); dashOps.timer = null; }
  if (!dashOverviewVisible()) return;
  if (dashOps.inFlight && !immediate) return;
  dashOps.timer = setTimeout(refreshDashOps, immediate ? 0 : 15000);
}
async function refreshDashOps(opts = {}) {
  dashOps.timer = null;
  if (!dashOverviewVisible()) return;
  const epoch = authEpoch, actor = currentActorId;
  if (dashOps.inFlight && !opts?.force && dashOps.inFlightEpoch === epoch && dashOps.inFlightActor === actor && dashOps.inFlightPromise) {
    return dashOps.inFlightPromise;
  }
  if (dashOps.epoch !== epoch || dashOps.actor !== actor) Object.assign(dashOps, { data: null, epoch, actor, accepted: 0, failed: false, nodeSnapshot: false });
  if (!(bearer || bridgeSession || cookieSessionActive)) { renderDashActivity(); scheduleDashOpsPoll(); return; }
  dashOps.inFlight = true;
  dashOps.inFlightEpoch = epoch;
  dashOps.inFlightActor = actor;
  const actPromise = request("/api/v1/dashboard/activity").then(
    (a) => {
      if (epoch !== authEpoch || actor !== currentActorId || !dashOverviewVisible()) return;
      if (a?.time_zone === "Asia/Shanghai" && a.days?.length === 30 && a.hours?.length === 24 && a.trailing_24h && Number.isFinite(Date.parse(a.sampled_at))) {
        dashOps.data = a; dashOps.accepted = Date.now(); dashOps.failed = false;
      } else { dashOps.failed = true; }
      scheduleDashboardUpdate();
    },
    () => {
      if (epoch !== authEpoch || actor !== currentActorId || !dashOverviewVisible()) return;
      dashOps.failed = true;
      scheduleDashboardUpdate();
    },
  );
  const nodesPromise = request("/api/v1/workers/overview").then(
    (nv) => {
      if (epoch !== authEpoch || actor !== currentActorId || !dashOverviewVisible()) return;
      if (Array.isArray(nv?.workers)) {
        cache.workers = nv.workers; cache.workersOverview = nv.workers; cache.masterHostLive = nv.master_host_live || null; dashOps.nodeSnapshot = true;
        scheduleDashboardUpdate();
      }
    },
    () => null,
  );
  const combined = Promise.allSettled([actPromise, nodesPromise]);
  dashOps.inFlightPromise = combined;
  try {
    await combined;
  } finally {
    if (dashOps.inFlightPromise === combined) {
      dashOps.inFlight = false;
      dashOps.inFlightPromise = null;
    }
    scheduleDashOpsPoll(epoch !== authEpoch || actor !== currentActorId);
  }
  return combined;
}
if (IS_REAL_BROWSER) document.addEventListener("visibilitychange", () => scheduleDashOpsPoll(true));
function dashInspect(el, title, detail, readout, allowNativeTitle = true) {
  const summary = title + " · " + detail;
  if (allowNativeTitle) el.title = summary;
  else if (typeof el.removeAttribute === "function") el.removeAttribute("title");
  el.setAttribute("aria-label", summary);
  function show(ev) {
    const r = el.getBoundingClientRect?.();
    const hasCoords = ev && typeof ev.clientX === "number" && typeof ev.clientY === "number" && (ev.clientX > 0 || ev.clientY > 0);
    const point = hasCoords ? ev : (r ? { clientX: r.left + r.width / 2, clientY: r.top } : null);
    showSvgTooltip(title, detail, point);
    if (readout) readout.textContent = summary;
  }
  for (const name of ["mouseenter", "focus", "click"]) el.addEventListener(name, show);
  for (const name of ["mouseleave", "blur"]) el.addEventListener(name, hideSvgTooltip);
  el.addEventListener("keydown", (e) => { if (e.key === "Escape") hideSvgTooltip(); });
}
function dashBucketText(b) {
  return `${b.total} 次 · 成功 ${b.succeeded} · 失败/超时/失联 ${b.failed} · 已取消 ${b.cancelled} · 运行/已派发 ${b.active} · 待派发 ${b.pending}`;
}
function renderDashActivity() {
  const a = dashOps.epoch === authEpoch && dashOps.actor === currentActorId && (bearer || bridgeSession || cookieSessionActive) ? dashOps.data : null;
  const bars = $("sp-pulse-series"), heat = $("sp-bento-heatmap"); if (!bars || !heat) return;
  const last = a ? formatMasterTime(a.sampled_at) : "";
  const age = a ? Math.max(0, Date.now() - dashOps.accepted, Date.now() - Date.parse(a.sampled_at)) : null;
  const stale = Boolean(a && (dashOps.failed || age > 45000));
  $("sp-pulse-freshness").textContent = a ? `${stale ? "数据已过期" : "已同步"} · ${last} 北京时间 · ${dashOps.failed ? "刷新失败，保留上次数据" : "每 15 秒刷新"}` : (dashOps.failed ? "暂未取得数据 · 自动重试中" : "等待 PostgreSQL 数据 · 尚无快照");
  $("sp-pulse-freshness").dataset.stale = String(stale || !a);
  if (heat.dataset) heat.dataset.emptyMsg = dashOps.failed ? "暂未取得数据 · 自动重试中" : "等待 PostgreSQL 30 天快照…";
  const t = a?.trailing_24h;
  $("tp-sysov-24h-runs").textContent = t ? String(t.total) : "—"; $("tp-sysov-24h-succ").textContent = t ? String(t.succeeded) : "—";
  $("tp-sysov-24h-rate").textContent = t?.total ? Math.round(100 * t.succeeded / t.total) + "%" : "—";
  const sig = (a?.sampled_at || "none") + ":" + authEpoch;
  if (bars.dataset.snapshot === sig) return;
  const focused = document.activeElement?.dataset?.dashKey;
  bars.dataset.snapshot = sig; bars.textContent = ""; heat.textContent = "";
  $("sp-pulse-detail").textContent = a ? (t.total ? "悬停或 Tab 聚焦查看每小时实际运行次数与结果" : "近 24 小时无运行记录（已查询）") : "尚无可展示的历史";
  $("sp-heat-detail").textContent = a ? "上海时间 · 以运行创建时间归日，结果按本次快照统计" : "数据未取得，不能视为零次";
  $("sp-heatmap-range").textContent = a ? (a.days[0].day + " — " + a.today + "（含今天）") : "最近 30 天";
  if(!a) return;
  const max=Math.max(1,...a.hours.map(b=>b.total)), peak=Math.max(1,...a.days.map(b=>b.total));
  function bucketButton(host,b,key,title,cls,text,readout) {
    const el=document.createElement("button");el.type="button";el.dataset.dashKey=key;el.className=cls;el.textContent=text;
    dashInspect(el,title,dashBucketText(b),readout,false);host.appendChild(el);return el;
  }
  for(const [i,b] of a.hours.entries()) {
    const el=bucketButton(bars,b,"h"+i,formatMasterTime(b.start_at).slice(5,16)+"–"+formatMasterTime(b.end_at).slice(5,16)+" 北京时间","sp-hour-hit","",$("sp-pulse-detail"));
    el.dataset.empty=String(b.total===0);
    const ink=document.createElement("i");if(ink.style) ink.style.height=(b.total ? Math.max(5,b.total/max*100) : 1)+"%";el.appendChild(ink);
    if(focused===el.dataset.dashKey) el.focus?.({preventScroll:true});
  }
  for(const b of a.days) {
    const today=b.day===a.today;const lv=b.total? Math.max(1,Math.ceil(4*b.total/peak)):0;
    const el=bucketButton(heat,b,b.day,b.day+(today?" 今天":"")+" · Asia/Shanghai", "sp-hm-cell sp-hm-lv"+lv+(today?" is-today":""),b.day.slice(-2),$("sp-heat-detail"));
    if(today) el.setAttribute("aria-current","date");if(focused===b.day) el.focus?.({preventScroll:true});
  }
}

function renderSpatialBentoPanels(workers, runs, envCnt, hl) {
  const list = Array.isArray(workers) ? workers : [];
  const onlineCnt = list.filter((w) => w.online).length;
  const clamp = (v) => Math.max(0, Math.min(100, Math.round(Number(v) || 0)));

  const pulsePill = $("sp-pulse-status-pill");
  if (pulsePill) {
    pulsePill.textContent = onlineCnt > 0 ? (onlineCnt === list.length ? "● 运行正常" : "● 部分在线") : "● 等待节点";
    pulsePill.className = "sp-status-chip " + (onlineCnt === list.length && onlineCnt > 0 ? "is-ok" : "is-warn");
  }
  if ($("sp-ai-cluster-badge")) {
    $("sp-ai-cluster-badge").textContent = "已连接 " + onlineCnt + "/" + list.length + " 节点 · " + (envCnt || 0) + " 环境实时同步";
  }
  if ($("sp-prof-nodes-stat")) $("sp-prof-nodes-stat").textContent = onlineCnt + " / " + list.length + " 在线";
  if ($("sp-prof-envs-stat")) $("sp-prof-envs-stat").textContent = (envCnt || 0) + " 个";
  const diskRingHost = $("sp-files-disk-ring-host");
  if (diskRingHost && hl) {
    const dp = clamp(hl.disk_percent);
    diskRingHost.textContent = "";
    diskRingHost.appendChild(buildSpatialRingSvg(dp, dp >= 85 ? "rose" : (dp >= 70 ? "amber" : "cyan")));
    if ($("sp-files-disk-text")) {
      const usedG = Number(hl.disk_used_gb || 0).toFixed(1);
      const totG = Number(hl.disk_total_gb || 0).toFixed(1);
      $("sp-files-disk-text").textContent = dp + "% · " + (Number(hl.disk_total_gb) > 0 ? (usedG + "/" + totG + " GB") : "LocalFS");
    }
  }

  const nodePills = $("sp-hero-node-pills");
  if (nodePills) {
    nodePills.textContent = "";
    for (const w of list.slice(0, 2)) {
      const chip = document.createElement("button");
      chip.type = "button";
      chip.className = "sp-node-micro-pill " + (w.online ? "is-on" : "is-off");
      chip.textContent = (w.online ? "● " : "○ ") + w.worker_id;
      chip.title = w.worker_id + (w.online ? " (在线)" : " (离线)");
      chip.addEventListener("click", () => showPage("workers"));
      nodePills.appendChild(chip);
    }
    if (list.length > 2) {
      const more = document.createElement("button");
      more.type = "button";
      more.className = "sp-node-micro-pill sp-node-more-pill";
      more.textContent = "+" + (list.length - 2);
      more.title = "共 " + list.length + " 个节点，点击查看全部";
      more.addEventListener("click", () => showPage("workers"));
      nodePills.appendChild(more);
    }
  }

  renderDashActivity();

  // Live circular SVG ring gauges for cluster nodes
  const ringsBox = $("sp-bento-nodes-rings");
  if (ringsBox) {
    ringsBox.textContent = "";
    if ($("sp-node-ring-count")) $("sp-node-ring-count").textContent = list.length + " 个节点 · 在线 " + onlineCnt;
    if (!list.length) {
      emptyText(ringsBox, "尚未接入节点，点击「节点」一键上线。");
    } else {
      for (const w of list) {
        const isMaster = (typeof isLocalMasterWorker === "function") && isLocalMasterWorker(w) && Boolean(hl);
        const tel = w.telemetry || {};
        const cpu = isMaster ? hl.cpu_percent : tel.cpu_percent;
        const mem = isMaster ? hl.mem_percent : tel.mem_percent;
        const roleTag = isMaster
          ? "Master"
          : (String(w.deploy_mode || "").toLowerCase() === "docker"
            ? "Docker"
            : (String(w.os || "").toLowerCase() === "windows" ? "Windows" : "Linux"));
        const nodeEnvs = (Array.isArray(tpDistEnvsCache) && tpDistEnvsCache.length ? tpDistEnvsCache : (cache.runtimes || []))
          .filter((e) => e.worker_id === w.worker_id);
        const pyVer = nodeEnvs.find((e) => e.python_version)?.python_version || "";

        const card = document.createElement("div");
        card.className = "sp-ring-node-card";
        card.setAttribute("role", "button");
        card.setAttribute("tabindex", "0");
        card.addEventListener("click", () => showPage("workers"));
        if (Number.isFinite(cpu)) card.appendChild(buildSpatialRingSvg(cpu, isMaster ? "cyan" : "emerald"));
        else { const unknown=document.createElement("span");unknown.className="sp-ring-unknown";unknown.textContent="CPU —";card.appendChild(unknown); }
        card.addEventListener("keydown",ev=>{if(ev.key==="Enter"||ev.key===" "){ev.preventDefault();showPage("workers");}});

        const nm = document.createElement("strong");
        nm.className = "sp-ring-node-title";
        nm.textContent = w.worker_id;
        card.appendChild(nm);

        const sub = document.createElement("small");
        sub.className = "sp-ring-node-sub";
        sub.textContent = roleTag + " · 内存 " + (Number.isFinite(mem) ? clamp(mem) + "%" : "—");
        card.appendChild(sub);

        const badge = document.createElement("span");
        badge.className = "sp-ring-env-pill";
        badge.textContent = pyVer ? ("Python " + pyVer) : (nodeEnvs.length + " 个环境");
        card.appendChild(badge);
        ringsBox.appendChild(card);
      }
    }
  }

  // Live recent task stream
  const streamBox = $("sp-bento-recent-runs");
  if (streamBox) {
    streamBox.textContent = "";
    const recent = (Array.isArray(runs) ? runs : []).slice(0, 5);
    if (!recent.length) {
      emptyText(streamBox, "暂无执行记录，可在「任务」中一键触发运行或定时调度。");
    } else {
      for (const r of recent) {
        const row = document.createElement("div");
        row.className = "sp-stream-row";
        row.setAttribute("role", "button");
        row.setAttribute("tabindex", "0");
        const openStreamLog = () => {
          const lbl = r.template_id || r.project_id || short(r.run_id, 12);
          if (r.run_id && typeof openTpLogDrawer === "function") openTpLogDrawer(r.run_id, lbl);
          else showPage("runs");
        };
        row.addEventListener("click", openStreamLog);
        row.addEventListener("keydown", (ev) => {
          if (ev && (ev.key === "Enter" || ev.key === " ")) {
            if (typeof ev.preventDefault === "function") ev.preventDefault();
            openStreamLog();
          }
        });
        const ok = r.state === "SUCCEEDED";
        const running = r.state === "RUNNING" || r.state === "LEASED";
        const dot = document.createElement("i");
        dot.className = "sp-stream-dot " + (ok ? "is-ok" : (running ? "is-run" : "is-fail"));
        const name = document.createElement("span");
        name.className = "sp-stream-name";
        name.textContent = r.template_id || r.project_id || short(r.run_id, 16);
        const wTag = document.createElement("span");
        wTag.className = "sp-stream-node";
        wTag.textContent = r.worker_id || "master";
        const tm = document.createElement("span");
        tm.className = "sp-stream-time";
        const tsStr = formatMasterTime(r.started_at || r.created_at || "");
        tm.textContent = tsStr.length >= 16 ? tsStr.slice(11, 16) : (tsStr || "—");
        row.appendChild(dot); row.appendChild(name); row.appendChild(wTag); row.appendChild(tm);
        streamBox.appendChild(row);
      }
    }
  }

  // Mini console & alert guard
  const runningCnt = (Array.isArray(runs) ? runs : []).filter((r) => r.state === "RUNNING" || r.state === "LEASED").length;
  if ($("sp-term-status-line")) {
    $("sp-term-status-line").textContent = onlineCnt + "/" + list.length + " nodes online · " + String(envCnt || 0) + " envs · " + runningCnt + " running";
  }
  const allAlerts = Array.isArray(cache.alertEvents) && cache.alertEvents.length
    ? cache.alertEvents
    : (Array.isArray(cache.alerts) ? cache.alerts : []);
  const firing = allAlerts.filter((a) => String((a && (a.status || a.state)) || "").toUpperCase() === "FIRING" && !a.acknowledged).length;
  if ($("sp-bento-alert-badge")) {
    $("sp-bento-alert-badge").textContent = firing ? (firing + " firing alerts · attention needed") : "0 active alerts · guard healthy";
    $("sp-bento-alert-badge").className = "sp-term-out " + (firing ? "is-warn" : "is-info");
  }
  if ($("sp-home-ai-summary-text")) {
    $("sp-home-ai-summary-text").textContent = list.length
      ? (onlineCnt + "/" + list.length + " 节点在线 · " + (firing ? (firing + " 条告警待处理") : "告警守卫正常"))
      : "等待接入工作节点 · 点击左侧「节点」上线";
  }
}

function stepDateString(yyyyMmDd, deltaDays) {
  const m = /^(\d{4})-(\d{2})-(\d{2})$/.exec(yyyyMmDd || "");
  if (!m) return yyyyMmDd;
  const dt = new Date(Date.UTC(Number(m[1]), Number(m[2]) - 1, Number(m[3]) + deltaDays));
  return dt.getUTCFullYear() + "-" + pad2(dt.getUTCMonth() + 1) + "-" + pad2(dt.getUTCDate());
}

function buildDailyBuckets() {
  if (dashOps && dashOps.data && Array.isArray(dashOps.data.days) && dashOps.data.days.length) {
    return dashOps.data.days.map((d) => ({
      dayKey: d.day,
      ok: Number(d.succeeded || 0),
      fail: Number(d.failed || 0),
      skip: Number(d.cancelled || 0) + Number(d.pending || 0),
      running: Number(d.active || 0),
      runs: [],
    }));
  }
  const runs = Array.isArray(cache.runs) ? cache.runs : [];
  const byDay = new Map();
  let latestRunDay = "";
  for (const r of runs) {
    const ts = formatMasterTime(r.created_at || r.started_at || "");
    const dayKey = ts && /^\d{4}-\d{2}-\d{2}/.test(ts) ? ts.slice(0, 10) : "";
    if (!dayKey) continue;
    if (dayKey > latestRunDay) latestRunDay = dayKey;
    if (!byDay.has(dayKey)) byDay.set(dayKey, { dayKey, ok: 0, fail: 0, skip: 0, running: 0, runs: [] });
    const b = byDay.get(dayKey);
    b.runs.push(r);
    if (r.state === "SUCCEEDED") b.ok += 1;
    else if (["FAILED", "TIMED_OUT", "LOST"].includes(r.state)) b.fail += 1;
    else if (["RUNNING", "LEASED"].includes(r.state)) b.running += 1;
    else b.skip += 1;
  }
  const anchorDay = latestServerDateStr || latestRunDay || formatMasterTime(new Date().toISOString()).slice(0, 10);
  for (let offset = -6; offset <= 0; offset += 1) {
    const d = stepDateString(anchorDay, offset);
    if (!byDay.has(d)) byDay.set(d, { dayKey: d, ok: 0, fail: 0, skip: 0, running: 0, runs: [] });
  }
  return [...byDay.values()].sort((a, b) => a.dayKey.localeCompare(b.dayKey)).slice(-7);
}

function renderTpDailyTrendChart() {
  const box = $("tp-daily-trend-chart");
  if (!box) return;
  box.textContent = "";
  const buckets = buildDailyBuckets();
  const maxVal = Math.max(12, ...buckets.map((b) => b.ok + b.fail + b.skip + (b.running || 0)));
  const yMax = Math.ceil(maxVal / 4) * 4;
  const svg = svgEl("svg", { viewBox: "0 0 920 280", role: "img", "aria-label": "每日调度任务次数趋势" });

  for (let i = 0; i <= 4; i += 1) {
    const val = Math.round((yMax / 4) * i);
    const y = 230 - (i / 4) * 190;
    svg.appendChild(svgEl("line", { x1: 58, y1: y, x2: 890, y2: y, stroke: "#e2e8f0", "stroke-dasharray": "4 4" }));
    const t = svgEl("text", { x: 48, y: y + 4, "text-anchor": "end", fill: "#64748b", "font-size": "11" });
    t.textContent = String(val);
    svg.appendChild(t);
  }

  const dense = buckets.length > 10;
  const plotW = 810;
  const step = plotW / Math.max(1, buckets.length);
  const barW = dense ? Math.max(10, Math.min(20, Math.floor(step * 0.68))) : 54;
  const labelStride = dense ? Math.max(1, Math.ceil(buckets.length / 6)) : 1;
  buckets.forEach((b, idx) => {
    const cx = dense ? (72 + idx * step + step / 2) : (98 + idx * (800 / Math.max(1, buckets.length)));
    const hOk = ((b.ok + (b.running || 0)) / yMax) * 190;
    const hSkip = (b.skip / yMax) * 190;
    const hFail = (b.fail / yMax) * 190;
    const grp = svgEl("g", { cursor: "pointer" });
    const hitW = Math.max(barW + 6, step);
    grp.appendChild(svgEl("rect", { x: cx - hitW / 2, y: 36, width: hitW, height: 226, fill: "transparent" }));
    let curY = 230;
    if (hOk > 0) {
      curY -= hOk;
      grp.appendChild(svgEl("rect", { x: cx - barW / 2, y: curY, width: barW, height: Math.max(3, hOk), rx: 3, fill: "#10b981" }));
    }
    if (hSkip > 0) {
      curY -= hSkip;
      grp.appendChild(svgEl("rect", { x: cx - barW / 2, y: curY, width: barW, height: Math.max(3, hSkip), rx: 3, fill: "#f59e0b" }));
    }
    if (hFail > 0) {
      curY -= hFail;
      grp.appendChild(svgEl("rect", { x: cx - barW / 2, y: curY, width: barW, height: Math.max(3, hFail), rx: 3, fill: "#ef4444" }));
    }
    if (hOk + hSkip + hFail === 0) {
      grp.appendChild(svgEl("rect", { x: cx - barW / 2, y: 226, width: barW, height: 4, rx: 2, fill: "#cbd5e1", class: "tp-daily-empty-bar" }));
    }
    if (!dense || idx % labelStride === 0 || idx === buckets.length - 1) {
      const lbl = svgEl("text", { x: cx, y: 254, "text-anchor": "middle", fill: "#64748b", "font-size": "11" });
      lbl.textContent = dense ? b.dayKey.slice(5).replace(/-/g, "/") : b.dayKey.replace(/-/g, "/");
      grp.appendChild(lbl);
    }
    grp.addEventListener("click", () => openTpDayModal(b.dayKey));
    svg.appendChild(grp);
  });
  box.appendChild(svg);
}

function openTpDayModal(dateKey) {
  const fallbackDay = latestServerDateStr || formatMasterTime(new Date().toISOString()).slice(0, 10);
  tpDayModalState.dateKey = dateKey || fallbackDay;
  tpDayModalState.filter = "ALL";
  tpDayModalState.page = 1;
  renderTpDayModal();
  if ($("tp-day-modal")) $("tp-day-modal").hidden = false;
}

function renderTpDayModal() {
  const modal = $("tp-day-modal");
  if (!modal) return;
  const allRuns = Array.isArray(cache.runs) ? cache.runs : [];
  const sourceRuns = allRuns.filter((r) => formatMasterTime(r.created_at || r.started_at || "").startsWith(tpDayModalState.dateKey));
  const okList = sourceRuns.filter((r) => r.state === "SUCCEEDED");
  const failList = sourceRuns.filter((r) => ["FAILED", "TIMED_OUT", "LOST"].includes(r.state));
  const activeList = sourceRuns.filter((r) => ["RUNNING", "LEASED"].includes(r.state));
  const cancelList = sourceRuns.filter((r) => r.state === "CANCELLED");
  const skipList = sourceRuns.filter((r) => !["SUCCEEDED", "FAILED", "TIMED_OUT", "LOST", "RUNNING", "LEASED", "CANCELLED"].includes(r.state));

  if ($("tp-day-modal-title")) $("tp-day-modal-title").textContent = tpDayModalState.dateKey + " 任务执行详情";
  if ($("tp-day-modal-ok")) $("tp-day-modal-ok").textContent = "✓ 成功: " + okList.length;
  if ($("tp-day-modal-fail")) $("tp-day-modal-fail").textContent = "⊗ 失败: " + failList.length;
  if ($("tp-day-modal-skip")) $("tp-day-modal-skip").textContent = "⊘ 取消/待执行: " + (cancelList.length + skipList.length) + (activeList.length ? (" · 进行中 " + activeList.length) : "");

  const filterBox = $("tp-day-modal-filters");
  if (filterBox) {
    filterBox.textContent = "";
    const label = document.createElement("span");
    label.textContent = "状态筛选：";
    filterBox.appendChild(label);
    for (const [fKey, fText, fClass] of [
      ["ALL", "全部 (" + sourceRuns.length + ")", "tp-f-all"],
      ["OK", "成功 (" + okList.length + ")", "tp-f-ok"],
      ["FAIL", "失败 (" + failList.length + ")", "tp-f-fail"],
      ["ACTIVE", "进行中 (" + activeList.length + ")", "tp-f-all"],
      ["CANCEL", "已取消 (" + cancelList.length + ")", "tp-f-skip"],
      ["SKIP", "错过 (" + skipList.length + ")", "tp-f-skip"],
    ]) {
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = "tp-filter-pill " + fClass + (tpDayModalState.filter === fKey ? " active" : "");
      btn.textContent = fText;
      btn.addEventListener("click", () => {
        tpDayModalState.filter = fKey;
        tpDayModalState.page = 1;
        renderTpDayModal();
      });
      filterBox.appendChild(btn);
    }
  }

  const filtered = tpDayModalState.filter === "OK" ? okList
    : tpDayModalState.filter === "FAIL" ? failList
    : tpDayModalState.filter === "ACTIVE" ? activeList
    : tpDayModalState.filter === "CANCEL" ? cancelList
    : tpDayModalState.filter === "SKIP" ? skipList
    : sourceRuns;
  const pageSize = 9;
  const totalPages = Math.max(1, Math.ceil(filtered.length / pageSize));
  tpDayModalState.page = Math.min(totalPages, Math.max(1, tpDayModalState.page));
  const slice = filtered.slice((tpDayModalState.page - 1) * pageSize, tpDayModalState.page * pageSize);

  const tbody = $("tp-day-modal-table")?.querySelector("tbody");
  if (tbody) {
    tbody.textContent = "";
    if (!slice.length) {
      const tr = document.createElement("tr");
      const td = document.createElement("td");
      td.setAttribute("colspan", "7");
      td.textContent = tpDayModalState.dateKey + " 当日暂无匹配的任务执行记录。";
      tr.appendChild(td);
      tbody.appendChild(tr);
    }
    for (const r of slice) {
      const tr = document.createElement("tr");
      const proj = String(r.project_version_id || "").split("@")[0] || "crawler-task";
      const startStr = formatMasterTime(r.started_at || r.created_at || "").slice(11, 19) || "-";
      const endStr = r.finished_at ? (formatMasterTime(r.finished_at).slice(11, 19) || "-") : "-";
      const mr = (cache.metrics && Array.isArray(cache.metrics.recent_runs))
        ? cache.metrics.recent_runs.find((x) => x && x.run_id === r.run_id)
        : null;
      const durVal = calcRunDurationSec(r);
      const dur = durVal !== null ? durVal : "-";
      const stText = r.state === "SUCCEEDED" ? "✓ 成功"
        : (["FAILED", "TIMED_OUT", "LOST"].includes(r.state) ? "⊗ 失败"
        : (r.state === "CANCELLED" ? "⊘ 已取消"
        : (["RUNNING", "LEASED"].includes(r.state) ? "▶ 进行中" : "! 错过")));
      const errInfo = r.failure_kind || (mr && mr.items_succeeded ? ("采集 " + mr.items_succeeded + " / 入库 " + (mr.stored_succeeded ?? 0)) : "-");
      for (const val of [
        stText,
        proj + "-" + short(r.run_id, 6),
        proj + " / " + (r.worker_id || "-"),
        startStr,
        endStr,
        dur,
        errInfo,
      ]) {
        const td = document.createElement("td");
        td.textContent = val;
        tr.appendChild(td);
      }
      tr.addEventListener("click", () => {
        modal.hidden = true;
        loadRun(r.run_id).catch(fail);
      });
      tbody.appendChild(tr);
    }
  }
  if ($("tp-day-modal-count")) $("tp-day-modal-count").textContent = "共 " + filtered.length + " 条";
  if ($("tp-day-page-label")) $("tp-day-page-label").textContent = "第 " + tpDayModalState.page + " 页";
  if ($("tp-day-prev-btn")) $("tp-day-prev-btn").disabled = tpDayModalState.page <= 1;
  if ($("tp-day-next-btn")) $("tp-day-next-btn").disabled = tpDayModalState.page >= totalPages;
}

function renderTpHourlyAreaChart() {
  const box = $("tp-hourly-area-chart");
  if (!box) return;
  box.textContent = "";
  const nodeFilter = $("tp-chart-node-select") ? $("tp-chart-node-select").value : "";
  const runs = (Array.isArray(cache.runs) ? cache.runs : []).filter((r) => !nodeFilter || r.worker_id === nodeFilter);
  const counts = new Array(24).fill(0);
  for (const r of runs) {
    const ts = formatMasterTime(r.created_at || "");
    const hr = Number(ts.slice(11, 13));
    if (!Number.isNaN(hr) && hr >= 0 && hr < 24) counts[hr] += 1;
  }
  const totalRuns = counts.reduce((a, b) => a + b, 0);
  let peakHour = 0;
  let peakCount = 0;
  counts.forEach((c, h) => {
    if (c >= peakCount) { peakCount = c; peakHour = h; }
  });
  const storedTotal = cache.metrics && cache.metrics.telemetry && cache.metrics.telemetry.stored_succeeded !== undefined
    ? Number(cache.metrics.telemetry.stored_succeeded).toLocaleString()
    : null;

  if ($("tp-hourly-total")) $("tp-hourly-total").textContent = String(totalRuns);
  if ($("tp-hourly-total-sub")) $("tp-hourly-total-sub").textContent = storedTotal !== null ? ("累计入库 " + storedTotal + " 条") : ("共 " + totalRuns + " 次运行");
  if ($("tp-hourly-peak-hour")) $("tp-hourly-peak-hour").textContent = peakHour + ":00";
  if ($("tp-hourly-peak-count")) $("tp-hourly-peak-count").textContent = String(peakCount);
  if ($("tp-hourly-peak-pct")) {
    const pct = totalRuns > 0 ? ((peakCount * 100) / totalRuns).toFixed(1) : "0.0";
    $("tp-hourly-peak-pct").textContent = pct + "% 占总数";
  }
  if ($("tp-hourly-avg")) $("tp-hourly-avg").textContent = (totalRuns / 24).toFixed(1);

  const yMax = Math.max(8, Math.ceil(peakCount / 4) * 4);
  const svg = svgEl("svg", { viewBox: "0 0 940 290", role: "img", "aria-label": "任务小时分布曲线图" });
  const defs = svgEl("defs");
  const grad = svgEl("linearGradient", { id: "tpHourlyGrad", x1: "0", y1: "0", x2: "0", y2: "1" });
  grad.appendChild(svgEl("stop", { offset: "0%", "stop-color": "#3b82f6", "stop-opacity": "0.38" }));
  grad.appendChild(svgEl("stop", { offset: "100%", "stop-color": "#3b82f6", "stop-opacity": "0.02" }));
  defs.appendChild(grad);
  svg.appendChild(defs);

  for (let i = 0; i <= 4; i += 1) {
    const val = Math.round((yMax / 4) * i);
    const y = 235 - (i / 4) * 190;
    svg.appendChild(svgEl("line", { x1: 52, y1: y, x2: 910, y2: y, stroke: "#e2e8f0", "stroke-dasharray": "4 4" }));
    const t = svgEl("text", { x: 42, y: y + 4, "text-anchor": "end", fill: "#64748b", "font-size": "11" });
    t.textContent = String(val);
    svg.appendChild(t);
  }

  const pts = counts.map((c, h) => ({
    h,
    c,
    x: 56 + (h / 23) * 848,
    y: 235 - (c / yMax) * 190,
  }));
  let dLine = "M " + pts[0].x.toFixed(1) + " " + pts[0].y.toFixed(1);
  for (let i = 0; i < pts.length - 1; i += 1) {
    const p0 = pts[i];
    const p1 = pts[i + 1];
    const mx = ((p0.x + p1.x) / 2).toFixed(1);
    dLine += " C " + mx + " " + p0.y.toFixed(1) + ", " + mx + " " + p1.y.toFixed(1) + ", " + p1.x.toFixed(1) + " " + p1.y.toFixed(1);
  }
  const dArea = dLine + " L " + pts[pts.length - 1].x.toFixed(1) + " 235 L " + pts[0].x.toFixed(1) + " 235 Z";
  svg.appendChild(svgEl("path", { d: dArea, fill: "url(#tpHourlyGrad)" }));
  svg.appendChild(svgEl("path", { d: dLine, fill: "none", stroke: "#2563eb", "stroke-width": "2.5" }));

  const activeHour = tpHoveredHour !== null && pts[tpHoveredHour] ? tpHoveredHour : peakHour;
  const focusPt = pts[activeHour] || pts[0];
  if (focusPt) {
    svg.appendChild(svgEl("line", { x1: focusPt.x, y1: 45, x2: focusPt.x, y2: 235, stroke: "#3b82f6", "stroke-dasharray": "3 3" }));
    const tipX = focusPt.x > 710 ? (focusPt.x - 190) : Math.max(64, focusPt.x + 14);
    const tipY = Math.max(48, focusPt.y - 10);
    const tipGrp = svgEl("g", { cursor: "pointer" });
    tipGrp.appendChild(svgEl("rect", { x: tipX, y: tipY, width: 176, height: 64, rx: 8, fill: "#ffffff", stroke: "#cbd5e1", "stroke-width": "1" }));
    const t1 = svgEl("text", { x: tipX + 12, y: tipY + 20, fill: "#0f172a", "font-size": "12", "font-weight": "700" });
    t1.textContent = focusPt.h + ":00";
    const t2 = svgEl("text", { x: tipX + 12, y: tipY + 38, fill: "#2563eb", "font-size": "11.5", "font-weight": "600" });
    const pctStr = totalRuns > 0 ? ((focusPt.c * 100) / totalRuns).toFixed(1) : "0.0";
    t2.textContent = "● 计划任务: " + focusPt.c + " (" + pctStr + "%)";
    const t3 = svgEl("text", { x: tipX + 12, y: tipY + 54, fill: "#64748b", "font-size": "10.5" });
    t3.textContent = "💡 点击查看详情";
    tipGrp.appendChild(t1);
    tipGrp.appendChild(t2);
    tipGrp.appendChild(t3);
    tipGrp.addEventListener("click", () => openTpHourModal(focusPt.h));
    svg.appendChild(tipGrp);
  }

  for (const p of pts) {
    const dot = svgEl("circle", { cx: p.x, cy: p.y, r: p.h === activeHour ? 5.5 : 3.5, fill: "#2563eb", stroke: "#ffffff", "stroke-width": "1.5", cursor: "pointer" });
    dot.addEventListener("click", () => openTpHourModal(p.h));
    svg.appendChild(dot);
    const xl = svgEl("text", { x: p.x, y: 256, "text-anchor": "middle", fill: "#64748b", "font-size": "10.5", cursor: "pointer" });
    xl.textContent = p.h + ":00";
    xl.addEventListener("click", () => openTpHourModal(p.h));
    svg.appendChild(xl);
    const hitStrip = svgEl("rect", { x: p.x - 18, y: 38, width: 36, height: 224, fill: "transparent", cursor: "pointer" });
    hitStrip.addEventListener("mouseenter", () => {
      if (tpHoveredHour !== p.h) {
        tpHoveredHour = p.h;
        renderTpHourlyAreaChart();
      }
    });
    hitStrip.addEventListener("click", () => openTpHourModal(p.h));
    svg.appendChild(hitStrip);
  }
  box.appendChild(svg);
}

function openTpHourModal(hour) {
  const h = Number(hour) || 0;
  const hLabel = pad2(h) + ":00";
  const runs = (Array.isArray(cache.runs) ? cache.runs : []).filter((r) => Number(formatMasterTime(r.created_at || "").slice(11, 13)) === h);
  const scheds = Array.isArray(cache.schedules) ? cache.schedules : [];
  if ($("tp-hour-modal-title")) $("tp-hour-modal-title").textContent = hLabel + " 时 - 计划任务";
  if ($("tp-hour-modal-sub")) $("tp-hour-modal-sub").textContent = "总任务数: " + (runs.length + scheds.length);

  const list = $("tp-hour-modal-list");
  if (list) {
    list.textContent = "";
    const combined = [
      ...scheds.map((s, idx) => ({
        name: s.schedule_id || ("定时调度-" + (idx + 1)),
        idBadge: "ID: " + (idx + 1),
        kind: (s.trigger_kind || "interval").toLowerCase(),
        execTime: formatMasterTime(s.next_run_at || s.updated_at || "-"),
        expr: JSON.stringify({ interval_seconds: s.interval_seconds || 1800, overlap: s.overlap_policy || "SKIP" }),
        hourText: hLabel,
        onActivate: () => {
          if ($("tp-hour-modal")) $("tp-hour-modal").hidden = true;
          showPage("schedules");
          if (s.schedule_id && typeof showScheduleDetail === "function") showScheduleDetail(s.schedule_id).catch(fail);
        },
      })),
      ...runs.map((r, idx) => ({
        name: (String(r.project_version_id || "").split("@")[0] || "task") + " (" + short(r.run_id, 8) + ")",
        idBadge: "Run #" + (idx + 1),
        kind: "agent-dispatch",
        execTime: formatMasterTime(r.created_at || ""),
        expr: JSON.stringify({ worker_id: r.worker_id || "-", state: r.state || "-" }),
        hourText: hLabel,
        onActivate: () => {
          if ($("tp-hour-modal")) $("tp-hour-modal").hidden = true;
          loadRun(r.run_id).catch(fail);
        },
      })),
    ];
    for (const item of combined) {
      const card = document.createElement("article");
      card.className = "tp-hour-task-card";
      const head = document.createElement("div");
      head.className = "tp-hour-task-head";
      const title = document.createElement("span");
      title.textContent = "🏷️ " + item.name;
      const badge = document.createElement("span");
      badge.className = "tp-pill tp-pill-blue";
      badge.textContent = item.idBadge;
      head.appendChild(title);
      head.appendChild(badge);

      const meta = document.createElement("div");
      meta.className = "tp-hour-task-meta";
      const m1 = document.createElement("span");
      m1.textContent = "触发类型: " + item.kind;
      const m2 = document.createElement("span");
      m2.textContent = "执行时间: " + item.execTime;
      meta.appendChild(m1);
      meta.appendChild(m2);

      const cfgRow = document.createElement("div");
      const cfgLbl = document.createElement("small");
      cfgLbl.textContent = "触发器配置: ";
      const chip = document.createElement("code");
      chip.className = "tp-code-chip";
      chip.textContent = item.expr;
      cfgRow.appendChild(cfgLbl);
      cfgRow.appendChild(chip);

      const foot = document.createElement("small");
      foot.textContent = "执行小时: " + item.hourText;

      card.appendChild(head);
      card.appendChild(meta);
      card.appendChild(cfgRow);
      card.appendChild(foot);
      if (item.onActivate) card.addEventListener("click", item.onActivate);
      list.appendChild(card);
    }
  }
  if ($("tp-hour-modal")) $("tp-hour-modal").hidden = false;
}

function renderTpCalendarAndGantt() {
  const cal = $("tp-calendar-grid");
  if (cal) {
    cal.textContent = "";
    for (const b of buildDailyBuckets()) {
      const cell = document.createElement("button");
      cell.type = "button";
      cell.className = "tp-cal-cell";
      const st = document.createElement("strong");
      st.textContent = b.dayKey;
      const sm = document.createElement("small");
      sm.textContent = "成功 " + b.ok + " · 失败 " + b.fail;
      cell.appendChild(st);
      cell.appendChild(sm);
      cell.addEventListener("click", () => openTpDayModal(b.dayKey));
      cal.appendChild(cell);
    }
  }
  const gantt = $("tp-gantt-stage");
  if (gantt) {
    gantt.textContent = "";
    const runs = (Array.isArray(cache.runs) ? cache.runs : []).slice(0, 8);
    const svg = svgEl("svg", { viewBox: "0 0 900 220", role: "img", "aria-label": "任务执行甘特图" });
    runs.forEach((r, idx) => {
      const y = 24 + idx * 23;
      const rowGrp = svgEl("g", { cursor: "pointer" });
      const lbl = svgEl("text", { x: 12, y: y + 11, fill: "#334155", "font-size": "11" });
      const durVal = calcRunDurationSec(r);
      lbl.textContent = (String(r.project_version_id || "").split("@")[0] || "task") + " · " + (r.worker_id || "-") + (durVal ? (" (" + durVal + "s)") : "");
      rowGrp.appendChild(lbl);
      rowGrp.appendChild(svgEl("rect", { x: 230, y, width: 640, height: 14, rx: 4, fill: "#f1f5f9" }));
      const barWidth = durVal ? Math.max(28, Math.min(480, Math.round(Number(durVal) * 12))) : 120;
      rowGrp.appendChild(svgEl("rect", { x: 230 + (idx * 55) % (640 - barWidth), y, width: barWidth, height: 14, rx: 4, fill: r.state === "SUCCEEDED" ? "#10b981" : (["FAILED", "TIMED_OUT", "LOST"].includes(r.state) ? "#ef4444" : "#3b82f6") }));
      rowGrp.addEventListener("click", () => loadRun(r.run_id).catch(fail));
      svg.appendChild(rowGrp);
    });
    gantt.appendChild(svg);
  }
}

for (const [btnId, tabName] of [
  ["tp-tab-overview", "overview"],
  ["tp-tab-tasks", "tasks"],
  ["tp-tab-nodes", "nodes"],
  ["tp-tab-perf", "perf"],
  ["tp-tab-charts", "charts"],
]) {
  if ($(btnId)) $(btnId).addEventListener("click", () => switchTpDashTab(tabName));
}
for (const [btnId, subName] of [
  ["tp-subtab-hourly", "hourly"],
  ["tp-subtab-daily", "daily"],
  ["tp-subtab-gantt", "gantt"],
]) {
  if ($(btnId)) $(btnId).addEventListener("click", () => switchTpChartSub(subName));
}
if ($("tp-status-box-active")) {
  $("tp-status-box-active").addEventListener("click", () => {
    if (IS_REAL_BROWSER) {
      showPage("runs");
      if ($("tp-task-card-state-filter")) $("tp-task-card-state-filter").value = "active";
      if (typeof loadTpTasksList === "function") loadTpTasksList().catch(() => null);
      return;
    }
    const hasActiveRuns = (cache.runs || []).some((r) => ACTIVE_STATES.has(r.state));
    if (hasActiveRuns) {
      showPage("runs");
      $("filter-state").value = "RUNNING";
      if (tablePagination.has("runs")) tablePagination.get("runs").page = 1;
      loadRuns().catch(fail);
    } else {
      showPage("schedules");
    }
  });
}
if ($("tp-status-box-completed")) {
  $("tp-status-box-completed").addEventListener("click", () => {
    showPage("runs");
    if (IS_REAL_BROWSER) {
      if ($("tp-task-card-state-filter")) $("tp-task-card-state-filter").value = "";
      if (typeof loadTpTasksList === "function") loadTpTasksList().catch(() => null);
      return;
    }
    $("filter-state").value = "SUCCEEDED";
    if (tablePagination.has("runs")) tablePagination.get("runs").page = 1;
    loadRuns().catch(fail);
  });
}
if ($("tp-status-box-error")) {
  $("tp-status-box-error").addEventListener("click", () => {
    showPage("runs");
    if (IS_REAL_BROWSER) {
      if ($("tp-task-card-state-filter")) $("tp-task-card-state-filter").value = "";
      if (typeof loadTpTasksList === "function") loadTpTasksList().catch(() => null);
      return;
    }
    $("filter-state").value = "FAILED";
    if (tablePagination.has("runs")) tablePagination.get("runs").page = 1;
    loadRuns().catch(fail);
  });
}
if ($("tp-status-box-paused")) {
  $("tp-status-box-paused").addEventListener("click", () => {
    if (IS_REAL_BROWSER) {
      showPage("runs");
      if ($("tp-task-card-state-filter")) $("tp-task-card-state-filter").value = "paused";
      if (typeof loadTpTasksList === "function") loadTpTasksList().catch(() => null);
      return;
    }
    showPage("schedules");
  });
}
for (const [kpiId, target] of [
  ["tp-kpi-nodes-all", "workers"],
  ["tp-kpi-nodes-online", "workers"],
  ["tp-kpi-nodes-active", "runs"],
  ["tp-kpi-nodes-runs", "runs"],
]) {
  if ($(kpiId)) $(kpiId).addEventListener("click", () => showPage(target));
}
let tpEnvPopoverAnchorBtn = null;
let tpPyVerPopoverAnchorBtn = null;

function closeAllFloatingPopovers(exceptId = null) {
  for (const id of ["tp-settings-subnav", "tp-sidebar-user-menu", "global-command-results", "tp-env-row-menu", "tp-pyver-row-menu"]) {
    if (id === exceptId) continue;
    if ($(id)) $(id).hidden = true;
  }
  if (exceptId !== "tp-settings-subnav" && $("tp-nav-settings-toggle")) {
    $("tp-nav-settings-toggle").setAttribute("aria-expanded", "false");
  }
  if (exceptId !== "tp-env-row-menu") tpEnvPopoverAnchorBtn = null;
  if (exceptId !== "tp-pyver-row-menu") tpPyVerPopoverAnchorBtn = null;
}

function positionFixedPopover(pop, anchorBtn, fallbackWidth = 196, fallbackHeight = 260) {
  if (!pop || !anchorBtn || typeof anchorBtn.getBoundingClientRect !== "function") return;
  const r = anchorBtn.getBoundingClientRect();
  const vw = (typeof window !== "undefined" && window.innerWidth) || 1280;
  const vh = (typeof window !== "undefined" && window.innerHeight) || 800;
  const popW = pop.offsetWidth || fallbackWidth;
  const popH = pop.offsetHeight || fallbackHeight;
  let top = r.bottom + 6;
  if (top + popH > vh - 12 && r.top - popH - 6 >= 12) {
    top = r.top - popH - 6;
  }
  top = Math.max(12, Math.min(vh - popH - 12, top));
  let left = r.right - popW;
  left = Math.max(12, Math.min(vw - popW - 12, left));
  pop.style.top = Math.round(top) + "px";
  pop.style.left = Math.round(left) + "px";
}

if ($("sidebar-user-card")) {
  $("sidebar-user-card").addEventListener("click", (ev) => {
    if (ev && typeof ev.stopPropagation === "function") ev.stopPropagation();
    const menu = $("tp-sidebar-user-menu");
    if (menu) {
      const wasTop = menu.classList.contains("tp-user-popover-top");
      const willOpen = !(!wasTop && !menu.hidden);
      closeAllFloatingPopovers(willOpen ? "tp-sidebar-user-menu" : null);
      menu.classList.remove("tp-user-popover-top");
      menu.hidden = !willOpen;
    }
    if ($("auth-panel") && !IS_REAL_BROWSER) $("auth-panel").hidden = !$("auth-panel").hidden;
  });
}
if ($("tp-top-avatar-btn")) {
  $("tp-top-avatar-btn").addEventListener("click", (ev) => {
    if (ev && typeof ev.stopPropagation === "function") ev.stopPropagation();
    if (IS_REAL_BROWSER && $("tp-sidebar-user-menu")) {
      const menu = $("tp-sidebar-user-menu");
      const wasTop = menu.classList.contains("tp-user-popover-top");
      const willOpen = !(wasTop && !menu.hidden);
      closeAllFloatingPopovers(willOpen ? "tp-sidebar-user-menu" : null);
      menu.classList.add("tp-user-popover-top");
      menu.hidden = !willOpen;
      return;
    }
    if ($("auth-panel")) $("auth-panel").hidden = !$("auth-panel").hidden;
  });
}
if ($("tp-lang-toggle")) {
  $("tp-lang-toggle").addEventListener("click", () => {
    tpUiLang = tpUiLang === "zh" ? "en" : "zh";
    $("tp-lang-toggle").textContent = tpUiLang === "en" ? "EN" : "文A";
    applyTpLanguageLabels();
    syncTpChartNodeSelect(cache.workers || []);
  });
}
if ($("global-command-input")) {
  let cmdBlurTimer = null;
  $("global-command-input").addEventListener("focus", () => {
    if (cmdBlurTimer) { clearTimeout(cmdBlurTimer); cmdBlurTimer = null; }
    closeAllFloatingPopovers("global-command-results");
    runGlobalCommandSearch($("global-command-input").value || "*");
  });
  $("global-command-input").addEventListener("blur", () => {
    cmdBlurTimer = setTimeout(() => {
      const pop = $("global-command-results");
      const wrap = $("command-bar-wrap");
      const active = typeof document !== "undefined" ? document.activeElement : null;
      if (pop && (!wrap || !active || !wrap.contains(active))) pop.hidden = true;
    }, 160);
  });
  $("global-command-input").addEventListener("keydown", (ev) => {
    const pop = $("global-command-results");
    if (!ev) return;
    if (ev.key === "Escape") {
      if (pop) pop.hidden = true;
      cmdPaletteSelectedIndex = -1;
      if (typeof $("global-command-input").blur === "function") $("global-command-input").blur();
      return;
    }
    if (pop && !pop.hidden && (ev.key === "ArrowDown" || ev.key === "ArrowUp")) {
      if (typeof ev.preventDefault === "function") ev.preventDefault();
      const delta = ev.key === "ArrowDown" ? 1 : -1;
      updateCommandSelectionHighlight(pop, cmdPaletteSelectedIndex < 0 ? 0 : cmdPaletteSelectedIndex + delta);
      return;
    }
    if (pop && !pop.hidden && ev.key === "Enter") {
      const items = [...(pop.children || [])].filter((el) => el && el.tagName && el.tagName.toLowerCase() === "button");
      if (items.length) {
        if (typeof ev.preventDefault === "function") ev.preventDefault();
        const targetBtn = items[cmdPaletteSelectedIndex >= 0 && cmdPaletteSelectedIndex < items.length ? cmdPaletteSelectedIndex : 0];
        if (targetBtn && typeof targetBtn.click === "function") targetBtn.click();
      }
    }
  });
}
if (typeof document !== "undefined" && typeof document.addEventListener === "function") {
  const dismissFloatingOnOutside = (ev) => {
    const tgt = ev && ev.target;
    if (!tgt) return;
    const cmdPop = $("global-command-results");
    const cmdWrap = $("command-bar-wrap");
    if (cmdPop && !cmdPop.hidden && (!cmdWrap || !cmdWrap.contains(tgt))) {
      cmdPop.hidden = true;
    }
    const sysSub = $("tp-settings-subnav");
    const sysTog = $("tp-nav-settings-toggle");
    if (sysSub && !sysSub.hidden && !sysSub.contains(tgt) && (!sysTog || !sysTog.contains(tgt))) {
      sysSub.hidden = true;
      if (sysTog) sysTog.setAttribute("aria-expanded", "false");
    }
    const usrMenu = $("tp-sidebar-user-menu");
    if (usrMenu && !usrMenu.hidden && !usrMenu.contains(tgt) && !($("tp-top-avatar-btn") && $("tp-top-avatar-btn").contains(tgt)) && !($("sidebar-user-card") && $("sidebar-user-card").contains(tgt))) {
      usrMenu.hidden = true;
    }
    const envPop = $("tp-env-row-menu");
    if (envPop && !envPop.hidden && !envPop.contains(tgt) && (!tpEnvPopoverAnchorBtn || !tpEnvPopoverAnchorBtn.contains(tgt))) {
      envPop.hidden = true;
      tpEnvPopoverAnchorBtn = null;
    }
    const pvPop = $("tp-pyver-row-menu");
    if (pvPop && !pvPop.hidden && !pvPop.contains(tgt) && (!tpPyVerPopoverAnchorBtn || !tpPyVerPopoverAnchorBtn.contains(tgt))) {
      pvPop.hidden = true;
      tpPyVerPopoverAnchorBtn = null;
    }
  };
  document.addEventListener("pointerdown", dismissFloatingOnOutside);
  document.addEventListener("click", dismissFloatingOnOutside);
}
if ($("tp-chart-node-select")) {
  $("tp-chart-node-select").addEventListener("change", () => renderTpHourlyAreaChart());
}
for (const closeId of ["tp-day-modal-close", "tp-day-modal-close-btn"]) {
  if ($(closeId)) $(closeId).addEventListener("click", () => { if ($("tp-day-modal")) $("tp-day-modal").hidden = true; });
}
if ($("tp-day-modal")) {
  $("tp-day-modal").addEventListener("click", (ev) => {
    if (ev && ev.target === $("tp-day-modal")) $("tp-day-modal").hidden = true;
  });
}
if ($("tp-day-prev-btn")) {
  $("tp-day-prev-btn").addEventListener("click", () => {
    if (tpDayModalState.page > 1) { tpDayModalState.page -= 1; renderTpDayModal(); }
  });
}
if ($("tp-day-next-btn")) {
  $("tp-day-next-btn").addEventListener("click", () => {
    tpDayModalState.page += 1;
    renderTpDayModal();
  });
}
for (const closeId of ["tp-hour-modal-close", "tp-hour-modal-close-btn"]) {
  if ($(closeId)) $(closeId).addEventListener("click", () => { if ($("tp-hour-modal")) $("tp-hour-modal").hidden = true; });
}
if ($("tp-hour-modal")) {
  $("tp-hour-modal").addEventListener("click", (ev) => {
    if (ev && ev.target === $("tp-hour-modal")) $("tp-hour-modal").hidden = true;
  });
}
if (!IS_REAL_BROWSER && typeof document !== "undefined" && typeof document.addEventListener === "function") {
  document.addEventListener("keydown", (ev) => {
    if (!ev) return;
    if (ev.key === "Escape") {
      if ($("tp-day-modal")) $("tp-day-modal").hidden = true;
      if ($("tp-hour-modal")) $("tp-hour-modal").hidden = true;
      if ($("global-command-results")) $("global-command-results").hidden = true;
    } else if ((ev.ctrlKey || ev.metaKey) && String(ev.key || "").toLowerCase() === "k") {
      if (typeof ev.preventDefault === "function") ev.preventDefault();
      if ($("global-command-input") && typeof $("global-command-input").focus === "function") {
        $("global-command-input").focus();
      }
    }
  });
}

const tpPageTabState = new Map();

function switchPageSubTab(viewName, tabIndex) {
  const entry = tpPageTabState.get(viewName);
  if (!entry) return;
  entry.buttons.forEach((b, idx) => b.classList.toggle("active", idx === tabIndex));
  entry.panes.forEach((p, idx) => { p.hidden = idx !== tabIndex; });
}

function revealElementSubTab(el) {
  if (!el || typeof el.closest !== "function") return;
  const pane = el.closest(".tp-view-pane");
  const sec = el.closest("section.page[data-view]");
  if (!pane || !sec) return;
  const entry = tpPageTabState.get(sec.dataset.view);
  if (!entry) return;
  const idx = entry.panes.indexOf(pane);
  if (idx >= 0) switchPageSubTab(sec.dataset.view, idx);
}

function initTaskPyroWorkspaceTabs() {
  if (!IS_REAL_BROWSER || typeof document.querySelectorAll !== "function") return;

  const pageIcons = {
    projects: "❐", runs: "☰", schedules: "◷", environments: "❖",
    files: "📁", logs: "▤", workers: "☍", metrics: "📈",
    alerts: "🔔", templates: "🐍", access: "👥",
    audit: "⌁", settings: "⚙",
  };
  for (const [view, glyph] of Object.entries(pageIcons)) {
    const heading = document.querySelector(`.page[data-view="${view}"] > .page-heading`);
    if (!heading || heading.querySelector(".tp-dash-icon")) continue;
    heading.classList.add("tp-dash-header");
    const firstDiv = heading.querySelector(":scope > div:first-child");
    if (firstDiv) {
      const wrap = document.createElement("div");
      wrap.className = "tp-dash-title-wrap";
      const icon = document.createElement("span");
      icon.className = "tp-dash-icon";
      icon.setAttribute("aria-hidden", "true");
      icon.textContent = glyph;
      heading.insertBefore(wrap, firstDiv);
      wrap.appendChild(icon);
      wrap.appendChild(firstDiv);
    }
  }

  // Split #template-catalog table out of the creation form panel on templates page
  const tplCatTable = $("template-catalog");
  const tplFormPanel = $("catalog-template-id")?.closest(".panel");
  if (tplCatTable && tplFormPanel && tplFormPanel.contains(tplCatTable)) {
    const catCard = document.createElement("article");
    catCard.className = "panel tp-card";
    const ch = document.createElement("div");
    ch.className = "tp-card-head";
    const ci = document.createElement("span");
    ci.className = "tp-card-icon tp-icon-blue";
    ci.textContent = "🐍";
    const cd = document.createElement("div");
    const h3 = document.createElement("h3");
    h3.textContent = "可信动态爬虫启动模板目录";
    const cp = document.createElement("p");
    cp.textContent = "展示已绑定的节点 Python Runtime 与项目版本快捷启动模板，支持在线启停。";
    cd.appendChild(h3);
    cd.appendChild(cp);
    ch.appendChild(ci);
    ch.appendChild(cd);
    catCard.appendChild(ch);
    const tw = tplCatTable.closest(".table-wrap");
    const pg = $("template-catalog-pager");
    if (tw) catCard.appendChild(tw);
    if (pg) catCard.appendChild(pg);
    tplFormPanel.parentNode.insertBefore(catCard, tplFormPanel);
  }

  function buildSubTabs(viewName, anchorAfter, tabSpecs, createBtnText, createTabIdx) {
    const sec = document.querySelector(`.page[data-view="${viewName}"]`);
    if (!sec || tpPageTabState.has(viewName)) return;
    const validSpecs = tabSpecs
      .map(([label, els]) => [label, (els || []).filter(Boolean)])
      .filter(([, els]) => els.length > 0);
    if (validSpecs.length < 2) return;

    const bar = document.createElement("div");
    bar.className = "tp-segmented-tabs";
    bar.setAttribute("role", "tablist");
    const insertBeforeNode = anchorAfter ? anchorAfter.nextSibling : sec.querySelector(":scope > .page-heading")?.nextSibling;
    sec.insertBefore(bar, insertBeforeNode || null);

    const buttons = [];
    const panes = [];
    validSpecs.forEach(([label, els], idx) => {
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = "tp-seg-tab" + (idx === 0 ? " active" : "");
      btn.textContent = label;
      btn.addEventListener("click", () => switchPageSubTab(viewName, idx));
      bar.appendChild(btn);
      buttons.push(btn);

      const pane = document.createElement("div");
      pane.className = "tp-view-pane";
      pane.hidden = idx !== 0;
      sec.appendChild(pane);
      for (const el of els) {
        if (el.tagName === "DETAILS") el.open = true;
        pane.appendChild(el);
      }
      panes.push(pane);
    });
    tpPageTabState.set(viewName, { buttons, panes });
    sec.querySelectorAll(":scope > details, :scope > .equal-grid, :scope > .split-grid").forEach((shell) => {
      if (!shell.querySelector(".panel, table, input, select")) shell.hidden = true;
    });

    if (createBtnText && typeof createTabIdx === "number") {
      const heading = sec.querySelector(":scope > .page-heading");
      if (heading) {
        let actBox = heading.querySelector(":scope > .row-actions");
        if (!actBox) {
          actBox = document.createElement("div");
          actBox.className = "row-actions";
          const existingBtn = heading.querySelector(":scope > button, :scope > label");
          if (existingBtn) actBox.appendChild(existingBtn);
          heading.appendChild(actBox);
        }
        const addBtn = document.createElement("button");
        addBtn.type = "button";
        addBtn.className = "primary-button";
        addBtn.textContent = createBtnText;
        addBtn.addEventListener("click", () => {
          switchPageSubTab(viewName, createTabIdx);
          const firstInput = panes[createTabIdx]?.querySelector("input:not([type='file']):not([type='checkbox']), select");
          if (firstInput && typeof firstInput.focus === "function") firstInput.focus();
        });
        actBox.insertBefore(addBtn, actBox.firstChild);
      }
    }
  }

  // 1. runs: keep #runs-state-cards above tabs; Tab 0 = Quick Launch + Runs Table; Tab 1 = 10-window Analytics
  if (IS_REAL_BROWSER) return;
  buildSubTabs("runs", $("runs-state-cards"), [
    ["任务管理与执行历史", [$("tp-unified-tasks-panel"), $("runs-quick-launch-panel"), $("runs")?.closest(".panel")]],
    ["多时间窗采集报表", [$("runs-spider-drilldown-panel")]],
  ]);

  // 2. projects: Tab 0 = Project Cards + Table + Versions; Tab 1 = Split IDE + Upload; Tab 2 = Pointers
  buildSubTabs("projects", null, [
    ["项目卡片与版本", [$("tp-projects-cards-panel"), $("projects")?.closest(".panel"), $("versions")?.closest(".panel")]],
    ["上传 / 在线编辑发布", [$("project-id")?.closest(".panel")]],
    ["版本指针与回滚", [$("project-pointers")?.closest("details") || $("project-pointers")?.closest(".panel")]],
  ]);

  // 3. environments: Tab 0 = SpiderPro Distributed Python + Node.js Table; Tab 1 = Advanced Wizard + Probe Table; Tab 2 = Browser & Disks
  buildSubTabs("environments", null, [
    ["分布式环境列表 (Python / Node.js)", [$("tp-dist-env-main-panel")]],
    ["高级节点合装与探针表", [$("unified-env-panel"), $("runtimes")?.closest(".panel")]],
    ["浏览器与磁盘配置", [$("runtime-id")?.closest("details")]],
  ]);

  // 4. templates: Tab 0 = Dynamic Catalog + Static Templates; Tab 1 = Create Template
  const tplPreinstalled = $("templates")?.closest("details") || $("templates")?.closest(".panel");
  buildSubTabs("templates", null, [
    ["已安装 Python 版本", [$("tp-python-versions-panel")]],
    ["启动模板列表", [$("template-catalog")?.closest(".panel"), tplPreinstalled]],
    ["新建启动模板", [$("catalog-template-id")?.closest(".panel")]],
  ], "+ 新建启动模板", 2);

  // 5. workers: Keep 5 KPI cards on top; Tab 0 = SpiderPro Node Cards + Overview Table; Tab 1 = Manual Cert Wizard; Tab 2 = Telemetry History
  buildSubTabs("workers", $("tp-dist-kpi-grid"), [
    ["分布式节点面板", [$("tp-dist-nodes-panel"), $("workers-overview")?.closest(".panel")]],
    ["高级手动证书向导", [$("onboard-worker-id")?.closest(".equal-grid"), $("worker-cards")]],
    ["硬件遥测流水", [$("worker-telemetry-history")?.closest(".panel")]],
  ]);

  // 6. schedules: Tab 0 = Schedules List; Tab 1 = Workflow DAG; Tab 2 = Create Schedule; Tab 3 = Unattended Patrol
  buildSubTabs("schedules", null, [
    ["定时计划列表", [$("schedules")?.closest(".panel")]],
    ["可视化流程编排 (DAG)", [$("workflows-table")?.closest(".panel")]],
    ["新建定时计划", [$("schedule-id")?.closest(".panel")]],
    ["无人值守守护", [$("unattended-enabled")?.closest(".panel"), $("unattended-patrol-runs")?.closest(".panel")]],
  ], "+ 新建定时计划", 2);

  // 7. files: Tab 0 = Netdisk Folder Explorer + Managed Files; Tab 1 = Advanced Upload / Archive
  buildSubTabs("files", null, [
    ["网盘目录与映射文件", [$("tp-netdisk-panel"), $("managed-files")?.closest(".panel"), $("managed-file-quotas")?.closest(".panel")]],
    ["写入配置 / 归档报告", [$("file-scene-seeds")?.closest(".scene-card-grid"), $("create-managed-file")?.closest(".panel")]],
  ]);

  // 7b. logs: Tab 0 = Task Log Files Manager (.log); Tab 1 = 3-Stream Raw Terminal Debugger
  buildSubTabs("logs", null, [
    ["任务日志文件 (.log)", [$("tp-logs-file-manager-panel")]],
    ["三栏实时流调试", [$("logs-status-board"), $("logs-inline-console-panel"), $("log-runs")?.closest(".panel")]],
  ]);

  // 7c. chat: Tab 0 = AI Chat; Tab 1 = AI Model Keys; Tab 2 = Feishu/DingTalk/WeCom Bots
  buildSubTabs("chat", null, [
    ["💬 AI 智能对话", [$("tp-ai-chat-panel")]],
    ["🔑 AI 配置 (API Key)", [$("tp-ai-config-panel")]],
    ["🤖 飞书/钉钉/企微机器人", [$("tp-ai-bots-panel")]],
  ]);

  // 8. alerts: Tab 0 = Alert Rules; Tab 1 = Alert Events; Tab 2 = Create Rule
  buildSubTabs("alerts", null, [
    ["告警规则列表", [$("alert-rules")?.closest(".panel")]],
    ["告警事件流水", [$("alert-events")?.closest(".panel")]],
    ["新建告警规则", [$("create-alert-rule")?.closest(".panel")]],
  ], "+ 新建告警规则", 2);

  // 9. access: Tab 0 = Users & Policies; Tab 1 = Assign/Check Policy; Tab 2 = Credential Rotations
  buildSubTabs("access", null, [
    ["用户管理列表", [$("tp-users-main-panel")]],
    ["细粒度资源策略", [$("group-card-admin")?.closest(".scene-card-grid"), $("check-acl-policy")?.closest(".panel"), $("access-principals")?.closest(".panel"), $("access-policies")?.closest(".panel")]],
    ["凭据轮换台账", [$("rotate-credential")?.closest("details")]],
  ]);

  // 11. audit: Tab 0 = Unified Audit; Tab 1 = Core Dispatch Audit
  buildSubTabs("audit", null, [
    ["全模块联合审计", [$("audit-unified")?.closest(".panel")]],
    ["底层核心派发审计", [$("audit")?.closest("details")]],
  ]);

  // 12. settings: keep 4 clickable feature-cards on top -> switch directly to matching tab!
  const settingsGrid = document.querySelector('.page[data-view="settings"] > .feature-grid');
  buildSubTabs("settings", settingsGrid, [
    ["个人资料与改密", [$("tp-profile-settings-panel")]],
    ["全局环境变量 (env-var)", [$("tp-envvars-panel")]],
    ["平台健康与容量", [$("settings-capacity")?.closest(".panel")]],
    ["mTLS 节点证书", [$("settings-certificates")?.closest(".panel")]],
    ["备份快照与组件版本", [$("create-checkpoint")?.closest("details")]],
  ]);
  if (settingsGrid) {
    const fCards = [...settingsGrid.querySelectorAll(".feature-card")];
    const cardTargets = [
      [4, "已切换至「备份快照与组件版本」台账"],
      [3, "已切换至「mTLS 节点证书」生命周期清单"],
      [4, "已切换至「Agent 与组件版本回滚」台账"],
      [3, "已切换至「平台健康与账本容量」边界视图"],
    ];
    fCards.forEach((fc, idx) => {
      const tgt = cardTargets[idx];
      if (tgt) {
        fc.addEventListener("click", () => {
          switchPageSubTab("settings", tgt[0]);
          showToast(tgt[1]);
        });
      }
    });
  }
}
initTaskPyroWorkspaceTabs();

// -------------------------------------------------------------------------
// SpiderPro /users 1:1 Management, Modal Form, Login Switcher & Page RBAC
// -------------------------------------------------------------------------
const TASKPYRO_PAGE_SPEC = [
  { path: "/", page: "dashboard", label: "Dashboard · 仪表盘" },
  { path: "/tasks", page: "runs", label: "Tasks · 任务管理" },
  { path: "/projects", page: "projects", label: "Projects · 项目管理" },
  { path: "/environments", page: "environments", label: "Environments · 环境管理" },
  { path: "/python-versions", page: "templates", label: "Python Versions · Python版本" },
  { path: "/distribution", page: "workers", label: "Distribution · 分布式节点" },
  { path: "/users", page: "access", label: "Users · 用户管理" },
  { path: "/logs", page: "logs", label: "Logs · 系统日志" },
  { path: "/chat", page: "chat", label: "AI Assistant · AI 助手" },
  { path: "/workflows", page: "schedules", label: "Workflows · 流程与定时调度" },
  { path: "/metrics", page: "metrics", label: "Metrics · 采集指标报表" },
  { path: "/settings/persistent-files", page: "files", label: "Persistent Files · 持久化文件" },
  { path: "/alerts", page: "alerts", label: "Alerts · 告警监控" },
  { path: "/settings", page: "settings", label: "Settings · 系统设置" },
  { path: "/audit", page: "audit", label: "Audit · 审计记录" },
];

let tpUsersSortKey = "username";
let tpUsersSortAsc = true;
let tpEditingUsername = null;
let tpEditingUserPreservedPaths = [];
let tpUserModalOpenSeq = 0;

function getMergedProjectsList() {
  const byId = new Map();
  for (const p of (Array.isArray(tpProjectCardsCache) ? tpProjectCardsCache : [])) {
    if (p && p.project_id) byId.set(p.project_id, p);
  }
  for (const p of (Array.isArray(cache.projects) ? cache.projects : [])) {
    if (p && p.project_id && !byId.has(p.project_id)) byId.set(p.project_id, p);
  }
  return [...byId.values()];
}

function getMergedRuntimesList() {
  const byId = new Map();
  for (const r of (Array.isArray(tpDistEnvsCache) ? tpDistEnvsCache : [])) {
    const pid = r && (r.profile_id || r.id);
    if (pid) byId.set(pid, { ...r, profile_id: pid, enabled: r.enabled !== false });
  }
  for (const r of (Array.isArray(cache.runtimes) ? cache.runtimes : [])) {
    if (r && r.profile_id && !byId.has(r.profile_id)) byId.set(r.profile_id, r);
  }
  return [...byId.values()];
}

function syncUserMenuIdentityHeader() {
  const nameEl = $("tp-user-pop-name");
  const roleEl = $("tp-user-pop-role");
  if (nameEl) {
    const srcName = ($("sidebar-user-name") && $("sidebar-user-name").textContent) || currentActorId || "未登录";
    nameEl.textContent = srcName;
  }
  if (roleEl) {
    const srcRole = ($("sidebar-role-label") && $("sidebar-role-label").textContent) || (tpRole || role || "等待鉴权");
    roleEl.textContent = srcRole;
  }
}

function isPathAllowedForSession(reqPath, overrideRoleKind) {
  const isAdminSession = overrideRoleKind !== undefined
    ? overrideRoleKind === "admin"
    : ((tpRole === "admin" || role === "admin") && tpRole !== "readonly" && role !== "viewer");
  const allowAll = isAdminSession
    || !Array.isArray(currentAllowedPaths)
    || !currentAllowedPaths.length
    || currentAllowedPaths.includes("*");
  if (allowAll || !reqPath) return true;
  return currentAllowedPaths.includes(reqPath);
}

function isPageAllowed(pageName, overrideRoleKind) {
  if (!pageName) return true;
  const check = (p) => isPathAllowedForSession(p, overrideRoleKind);
  if (pageName === "dashboard") return check("/") || check("/metrics");
  if (pageName === "metrics") return check("/metrics") || check("/");
  if (pageName === "runs") return check("/tasks");
  if (pageName === "schedules") return check("/workflows") || check("/tasks");
  if (pageName === "projects") return check("/projects");
  if (pageName === "workers") return check("/distribution");
  if (pageName === "environments") return check("/environments");
  if (pageName === "templates") return check("/python-versions") || check("/environments");
  if (pageName === "alerts") return check("/alerts");
  if (pageName === "settings") return check("/settings");
  if (pageName === "logs") return check("/settings") || check("/logs");
  if (pageName === "files") return check("/settings") || check("/settings/persistent-files");
  if (pageName === "access") return check("/users") || check("/audit");
  if (pageName === "audit") return check("/audit") || check("/users");
  if (pageName === "chat") return check("/chat") || check("/") || check("/settings");
  if (pageName === "detail") return check("/tasks") || check("/");
  const spec = TASKPYRO_PAGE_SPEC.find((x) => x.page === pageName);
  return spec ? check(spec.path) : true;
}

function getFirstAllowedPage(overrideRoleKind) {
  const order = ["dashboard", "runs", "projects", "workers", "environments", "alerts", "settings", "access", "schedules", "audit", "metrics", "files", "logs", "templates", "chat"];
  for (const p of order) {
    if (isPageAllowed(p, overrideRoleKind)) return p;
  }
  return "dashboard";
}

function applyAllowedPathsGuard(allowedPaths, roleKind) {
  currentAllowedPaths = Array.isArray(allowedPaths) && allowedPaths.length
    ? allowedPaths
    : TASKPYRO_PAGE_SPEC.map((x) => x.path);
  const allowAll = roleKind === "admin" || !currentAllowedPaths.length || currentAllowedPaths.includes("*");
  const isPathAllowed = (reqPath) => isPathAllowedForSession(reqPath, roleKind);
  if (typeof document !== "undefined" && typeof document.querySelectorAll === "function") {
    let firstAllowedPage = getFirstAllowedPage(roleKind);
    let foundFirst = false;
    document.querySelectorAll(".nav-item").forEach((btn) => {
      if (btn.classList && btn.classList.contains("sp-retired-nav")) {
        btn.hidden = true;
        return;
      }
      if (btn.id === "tp-nav-sub-envvar" || btn.id === "sp-nav-sub-maint") {
        btn.hidden = !isPathAllowed("/settings");
        return;
      }
      if (btn.id === "tp-nav-settings-toggle") {
        const hasAnySys = allowAll || ["/alerts", "/settings", "/users", "/audit"].some((p) => currentAllowedPaths.includes(p));
        btn.hidden = !hasAnySys;
        return;
      }
      const pg = btn.dataset && btn.dataset.page;
      const permitted = isPageAllowed(pg, roleKind);
      btn.hidden = !permitted;
      if (permitted && !foundFirst && pg) {
        firstAllowedPage = pg;
        foundFirst = true;
      }
    });
    const govPills = $("sp-gov-subnav") && typeof $("sp-gov-subnav").querySelectorAll === "function"
      ? $("sp-gov-subnav").querySelectorAll(".sp-subnav-pill")
      : [];
    govPills.forEach((pillBtn) => {
      const tgt = pillBtn.dataset && (pillBtn.dataset.spGov || pillBtn.dataset.spTarget || pillBtn.dataset.spSettings);
      if (tgt === "alerts") pillBtn.hidden = !isPathAllowed("/alerts");
      else if (tgt === "envvar" || tgt === "maintenance") pillBtn.hidden = !isPathAllowed("/settings");
      else if (tgt === "access") pillBtn.hidden = !(isPathAllowed("/users") || isPathAllowed("/audit"));
    });
    const tasksSubnavPills = $("sp-tasks-subnav") && typeof $("sp-tasks-subnav").querySelectorAll === "function"
      ? $("sp-tasks-subnav").querySelectorAll(".sp-subnav-pill")
      : [];
    tasksSubnavPills.forEach((pillBtn) => {
      const tgt = pillBtn.dataset && pillBtn.dataset.spTarget;
      if (tgt === "runs") pillBtn.hidden = !isPathAllowed("/tasks");
      else if (tgt === "schedules") pillBtn.hidden = !(isPathAllowed("/workflows") || isPathAllowed("/tasks"));
    });
    if ($("sp-subnav-tasks-list")) $("sp-subnav-tasks-list").hidden = !isPathAllowed("/tasks");
    if ($("sp-subnav-workflows")) $("sp-subnav-workflows").hidden = !(isPathAllowed("/workflows") || isPathAllowed("/tasks"));
    if ($("sp-top-cluster-pill")) $("sp-top-cluster-pill").hidden = !isPathAllowed("/distribution");
    if ($("sp-dock-new-task")) $("sp-dock-new-task").hidden = !isPathAllowed("/tasks");
    if ($("sp-dock-workflow")) {
      const wfDock = $("sp-dock-workflow");
      const retiredDock = String(wfDock.className || "").split(/\s+/).includes("sp-retired-nav");
      wfDock.hidden = retiredDock || !(isPathAllowed("/workflows") || isPathAllowed("/tasks"));
    }
    if ($("sp-dock-shell")) $("sp-dock-shell").hidden = !isPathAllowed("/environments");
    if ($("sp-dock-ai")) $("sp-dock-ai").hidden = !(isPathAllowed("/chat") || isPathAllowed("/") || isPathAllowed("/settings"));
    if ($("sp-dock-settings")) $("sp-dock-settings").hidden = !isPathAllowed("/alerts");
    const hasUsersPath = isPathAllowed("/users");
    const hasAuditPath = isPathAllowed("/audit");
    if ($("sp-sec-subtab-users")) $("sp-sec-subtab-users").hidden = !hasUsersPath;
    if ($("sp-sec-subtab-audit")) $("sp-sec-subtab-audit").hidden = !(hasAuditPath || hasUsersPath);
    if (!hasUsersPath && hasAuditPath) {
      spActiveSecuritySub = "audit";
      if (typeof switchSpSecuritySubTab === "function") switchSpSecuritySubTab("audit", { skipLoad: true });
    }
    if (!allowAll && !isPageAllowed(currentPage, roleKind)) {
      showPage(firstAllowedPage);
    }
  }
  if ($("tp-open-add-user-btn")) {
    const canAdminUsers = operator() && (tpRole === "admin" || !tpRole);
    if ($("tp-open-add-user-btn").dataset) $("tp-open-add-user-btn").dataset.admin = "true";
    $("tp-open-add-user-btn").disabled = !canAdminUsers;
  }
  syncUserMenuIdentityHeader();
}

async function loadTaskPyroUsers() {
  const body = await request("/api/v1/users");
  cache.tpUsers = Array.isArray(body.users) ? body.users : [];
  renderTpUsersTable();
  return cache.tpUsers;
}

function renderTpUsersTable() {
  const tbl = $("tp-users-table");
  if (!tbl || !tbl.tBodies || !tbl.tBodies[0]) return;
  const tbody = tbl.tBodies[0];
  tbody.textContent = "";
  const q = ($("tp-users-filter-input") ? $("tp-users-filter-input").value : "").trim().toLowerCase();
  const rf = ($("tp-users-role-filter") ? $("tp-users-role-filter").value : "").trim().toLowerCase();

  const allUsersList = Array.isArray(cache.tpUsers) ? cache.tpUsers : [];
  const adminUsersCnt = allUsersList.filter((u) => u.role === "admin").length;
  if ($("sp-users-kpi-total")) $("sp-users-kpi-total").textContent = String(allUsersList.length);
  if ($("sp-users-kpi-admin")) $("sp-users-kpi-admin").textContent = String(adminUsersCnt);
  if ($("sp-users-kpi-members")) $("sp-users-kpi-members").textContent = String(Math.max(0, allUsersList.length - adminUsersCnt));

  const filtered = allUsersList.filter((u) => {
    if (rf && u.role !== rf) return false;
    if (q && !String(u.username || "").toLowerCase().includes(q) && !String(u.name || "").toLowerCase().includes(q)) return false;
    return true;
  });
  filtered.sort((a, b) => {
    const av = String(a[tpUsersSortKey] || "").toLowerCase();
    const bv = String(b[tpUsersSortKey] || "").toLowerCase();
    return tpUsersSortAsc ? av.localeCompare(bv) : bv.localeCompare(av);
  });

  const canManageUsers = operator() && (tpRole === "admin" || !tpRole);
  const pagerSt = tpPagerStates.users || (tpPagerStates.users = { page: 1, size: 10 });
  if (!filtered.length) {
    const tr = document.createElement("tr");
    const td = document.createElement("td");
    td.colSpan = 7;
    td.className = "empty-state";
    td.textContent = (cache.tpUsers || []).length
      ? "没有匹配当前过滤条件的用户。"
      : "当前暂无用户记录，请点击右上角「👤+ 添加用户」创建账号。";
    tr.appendChild(td);
    tbody.appendChild(tr);
    if (typeof renderTpStandardPager === "function") renderTpStandardPager("tp-users-pager-bar", 0, pagerSt, renderTpUsersTable);
  } else {
    const pagedUsers = typeof sliceByTpPager === "function" ? sliceByTpPager(filtered, pagerSt) : filtered;
    if (typeof renderTpStandardPager === "function") renderTpStandardPager("tp-users-pager-bar", filtered.length, pagerSt, renderTpUsersTable);
    for (const u of pagedUsers) {
      const tr = document.createElement("tr");
      const tdChk = document.createElement("td");
      const chk = document.createElement("input");
      chk.type = "checkbox";
      chk.className = "tp-user-row-chk";
      chk.setAttribute("aria-label", "选择用户 " + u.username);
      tdChk.appendChild(chk);

      const tdUser = document.createElement("td");
      const stUser = document.createElement("strong");
      stUser.textContent = u.username;
      tdUser.appendChild(stUser);

      const tdName = document.createElement("td");
      tdName.textContent = u.name || u.username;

      const tdRole = document.createElement("td");
      const rPill = document.createElement("span");
      rPill.className = "tp-pill " + (u.role === "admin" ? "tp-pill-blue" : (u.role === "readonly" ? "tp-pill-amber" : "tp-pill-gray"));
      rPill.textContent = u.role;
      tdRole.appendChild(rPill);

      const tdPaths = document.createElement("td");
      const wrap = document.createElement("div");
      wrap.className = "tp-path-badge-wrap";
      for (const pStr of (u.allowed_paths || [])) {
        const chip = document.createElement("span");
        chip.className = "tp-path-chip";
        chip.textContent = pStr;
        wrap.appendChild(chip);
      }
      tdPaths.appendChild(wrap);

      const tdScopes = document.createElement("td");
      const scopeWrap = document.createElement("div");
      scopeWrap.className = "tp-path-badge-wrap";
      const pList = Array.isArray(u.allowed_projects) ? u.allowed_projects : ["*"];
      const eList = Array.isArray(u.allowed_environments) ? u.allowed_environments : ["*"];
      const scopeText = (pList.includes("*") ? "全部项目" : (pList.includes("none") || !pList.length ? "无项目" : ("项目:" + pList.join(","))))
        + " · " + (eList.includes("*") ? "全部环境" : (eList.includes("none") || !eList.length ? "无环境" : ("环境:" + eList.join(","))));
      const sChip = document.createElement("span");
      sChip.className = "tp-path-chip tp-user-scope-pill";
      sChip.textContent = scopeText;
      sChip.title = scopeText;
      scopeWrap.appendChild(sChip);
      tdScopes.appendChild(scopeWrap);

      const tdAct = document.createElement("td");
      const actBox = document.createElement("div");
      actBox.className = "row-actions";
      const editBtn = button("编辑", async () => openTpUserModal(u), true, "secondary-button");
      const delBtn = button("删除", async () => deleteTpUserNow(u.username), true, "danger-button");
      if (editBtn.dataset) editBtn.dataset.admin = "true";
      if (delBtn.dataset) delBtn.dataset.admin = "true";
      editBtn.disabled = !canManageUsers;
      delBtn.disabled = !canManageUsers;
      actBox.appendChild(editBtn);
      actBox.appendChild(delBtn);
      tdAct.appendChild(actBox);

      for (const cell of [tdChk, tdUser, tdName, tdRole, tdPaths, tdScopes, tdAct]) tr.appendChild(cell);
      tbody.appendChild(tr);
    }
  }
  const totalUsers = filtered.length;
  const totalUserPages = Math.max(1, Math.ceil(totalUsers / pagerSt.size));
  const fromUserIdx = totalUsers === 0 ? 0 : ((pagerSt.page - 1) * pagerSt.size + 1);
  const toUserIdx = Math.min(totalUsers, pagerSt.page * pagerSt.size);
  if ($("tp-users-footer-summary")) {
    $("tp-users-footer-summary").textContent = totalUsers
      ? ("显示 " + fromUserIdx + " 到 " + toUserIdx + " 条，共 " + totalUsers + " 条")
      : "显示 0 到 0 条，共 0 条";
  }
  if ($("tp-users-page-indicator")) {
    $("tp-users-page-indicator").textContent = "第 " + pagerSt.page + " 页，共 " + totalUserPages + " 页";
  }
}

function renderTpModalCheckboxes(selectedPaths, selectedProjects, selectedEnvs) {
  const grid = $("tp-form-paths-grid");
  const retiredPaths = new Set(["/workflows", "/logs", "/settings/persistent-files", "/python-versions", "/chat", "/metrics"]);
  tpEditingUserPreservedPaths = IS_REAL_BROWSER
    ? (Array.isArray(selectedPaths) ? selectedPaths.filter((p) => retiredPaths.has(p)) : [])
    : [];
  if (grid) {
    grid.textContent = "";
    const set = new Set(selectedPaths || []);
    for (const item of TASKPYRO_PAGE_SPEC) {
      if (IS_REAL_BROWSER && retiredPaths.has(item.path)) continue;
      const lbl = document.createElement("label");
      lbl.className = "tp-chk-row";
      const cb = document.createElement("input");
      cb.type = "checkbox";
      cb.value = item.path;
      cb.checked = set.has(item.path);
      cb.dataset.tpPath = item.path;
      const sp = document.createElement("span");
      sp.textContent = item.label;
      lbl.appendChild(cb);
      lbl.appendChild(sp);
      grid.appendChild(lbl);
    }
  }
  const sGrid = $("tp-form-scopes-grid");
  if (sGrid) {
    sGrid.textContent = "";
    const pSet = new Set(selectedProjects || []);
    const eSet = new Set(selectedEnvs || []);
    const isAllProj = pSet.has("*");
    const isAllEnv = eSet.has("*");
    const mergedProjs = getMergedProjectsList();
    const mergedRts = getMergedRuntimesList();

    const makeAllChk = (kind, labelText, checked) => {
      const lbl = document.createElement("label");
      lbl.className = "tp-chk-row";
      const cb = document.createElement("input");
      cb.type = "checkbox";
      cb.value = "*";
      cb.checked = checked;
      cb.dataset.scopeAll = kind;
      cb.addEventListener("change", () => {
        if (cb.checked && typeof sGrid.querySelectorAll === "function") {
          sGrid.querySelectorAll('input[data-scope-kind="' + kind + '"]').forEach((c) => { c.checked = false; });
        }
      });
      const sp = document.createElement("span");
      sp.textContent = labelText;
      lbl.appendChild(cb);
      lbl.appendChild(sp);
      return lbl;
    };
    sGrid.appendChild(makeAllChk("project", "全部项目 (*)", isAllProj));
    sGrid.appendChild(makeAllChk("env", "全部环境 (*)", isAllEnv));

    for (const p of mergedProjs) {
      const lbl = document.createElement("label");
      lbl.className = "tp-chk-row";
      const cb = document.createElement("input");
      cb.type = "checkbox";
      cb.value = p.project_id;
      cb.checked = !isAllProj && pSet.has(p.project_id);
      cb.dataset.scopeKind = "project";
      cb.addEventListener("change", () => {
        if (cb.checked && typeof sGrid.querySelector === "function") {
          const allBox = sGrid.querySelector('input[data-scope-all="project"]');
          if (allBox) allBox.checked = false;
        }
      });
      const sp = document.createElement("span");
      sp.textContent = "项目: " + p.project_id;
      lbl.appendChild(cb);
      lbl.appendChild(sp);
      sGrid.appendChild(lbl);
    }
    for (const rt of mergedRts) {
      const lbl = document.createElement("label");
      lbl.className = "tp-chk-row";
      const cb = document.createElement("input");
      cb.type = "checkbox";
      cb.value = rt.profile_id;
      cb.checked = !isAllEnv && eSet.has(rt.profile_id);
      cb.dataset.scopeKind = "env";
      cb.addEventListener("change", () => {
        if (cb.checked && typeof sGrid.querySelector === "function") {
          const allBox = sGrid.querySelector('input[data-scope-all="env"]');
          if (allBox) allBox.checked = false;
        }
      });
      const sp = document.createElement("span");
      sp.textContent = "环境: " + rt.profile_id;
      lbl.appendChild(cb);
      lbl.appendChild(sp);
      sGrid.appendChild(lbl);
    }
  }
}

async function openTpUserModal(editUser = null) {
  const openSeq = ++tpUserModalOpenSeq;
  const epoch = authEpoch;
  tpEditingUsername = editUser ? editUser.username : null;
  if ($("tp-user-modal-title")) $("tp-user-modal-title").textContent = editUser ? ("编辑用户 · " + editUser.username) : "添加用户";
  if ($("tp-user-modal-sub")) $("tp-user-modal-sub").textContent = editUser ? "修改用户姓名、角色、密码及允许访问页面。" : "在此处添加新的用户。";
  if ($("tp-form-username")) {
    $("tp-form-username").value = editUser ? editUser.username : "";
    $("tp-form-username").disabled = !!editUser;
  }
  if ($("tp-form-name")) $("tp-form-name").value = editUser ? (editUser.name || "") : "";
  if ($("tp-form-password")) {
    $("tp-form-password").type = "password";
    $("tp-form-password").value = "";
    $("tp-form-password").placeholder = editUser ? "留空则保持原密码不变" : "密码（至少 6 位）";
  }
  const roleVal = editUser ? editUser.role : "user";
  if ($("tp-form-role")) $("tp-form-role").value = roleVal;
  const defaultPaths = editUser
    ? editUser.allowed_paths
    : TASKPYRO_PAGE_SPEC.filter((x) => x.path !== "/users").map((x) => x.path);
  const initProjs = editUser ? editUser.allowed_projects : ["*"];
  const initEnvs = editUser ? editUser.allowed_environments : ["*"];
  if (role && (!getMergedProjectsList().length || !getMergedRuntimesList().length)) {
    await Promise.all([
      !getMergedProjectsList().length ? loadProjects({ skipCards: true }).catch(() => null) : null,
      !getMergedRuntimesList().length ? loadEnvironments({ skipDist: true }).catch(() => null) : null,
    ].filter(Boolean));
  }
  if (openSeq !== tpUserModalOpenSeq || epoch !== authEpoch) return;
  renderTpModalCheckboxes(defaultPaths, initProjs, initEnvs);
  if ($("tp-user-modal-status")) $("tp-user-modal-status").textContent = "";
  if ($("tp-user-modal")) $("tp-user-modal").hidden = false;
}

async function submitTpUserModalNow() {
  const username = ($("tp-form-username").value || "").trim();
  const name = ($("tp-form-name").value || "").trim() || username;
  const password = ($("tp-form-password").value || "").trim();
  const uRole = ($("tp-form-role").value || "user").trim();
  if (!/^[A-Za-z0-9][A-Za-z0-9._@-]{0,63}$/.test(username)) throw new Error("请输入合法的用户名（字母/数字开头）");
  if (!tpEditingUsername && password.length < 6) throw new Error("新建用户密码长度至少为 6 位");
  if (tpEditingUsername && password && password.length < 6) throw new Error("新密码长度至少为 6 位");

  const pathGrid = $("tp-form-paths-grid");
  const checkedPaths = pathGrid && typeof pathGrid.querySelectorAll === "function"
    ? [...pathGrid.querySelectorAll("input[type='checkbox']")].filter((c) => c.checked).map((c) => c.value)
    : (pathGrid ? pathGrid.children.map((lbl) => lbl.children[0]).filter((c) => c && c.checked).map((c) => c.value) : ["/"]);
  const mergedPaths = [...new Set([...checkedPaths, ...(tpEditingUserPreservedPaths || [])])];
  const scopeGrid = $("tp-form-scopes-grid");
  const scopeInputs = scopeGrid && typeof scopeGrid.querySelectorAll === "function"
    ? [...scopeGrid.querySelectorAll("input[type='checkbox']")]
    : [];
  const allProjBox = scopeInputs.find((c) => c.dataset && c.dataset.scopeAll === "project");
  const allEnvBox = scopeInputs.find((c) => c.dataset && c.dataset.scopeAll === "env");
  const checkedProjs = scopeInputs.filter((c) => c.dataset && c.dataset.scopeKind === "project" && c.checked).map((c) => c.value);
  const checkedEnvs = scopeInputs.filter((c) => c.dataset && c.dataset.scopeKind === "env" && c.checked).map((c) => c.value);
  const resolvedProjs = (uRole === "admin" || (allProjBox && allProjBox.checked))
    ? ["*"]
    : (checkedProjs.length ? checkedProjs : ["none"]);
  const resolvedEnvs = (uRole === "admin" || (allEnvBox && allEnvBox.checked))
    ? ["*"]
    : (checkedEnvs.length ? checkedEnvs : ["none"]);

  const payload = {
    name,
    role: uRole,
    allowed_paths: mergedPaths.length ? mergedPaths : ["/"],
    allowed_projects: resolvedProjs,
    allowed_environments: resolvedEnvs,
  };
  if (tpEditingUsername) {
    if (password) payload.password = password;
    await post("/api/v1/users/" + segment(tpEditingUsername) + "/update", payload);
    showToast("已更新用户 " + tpEditingUsername);
  } else {
    await post("/api/v1/users", { username, password, ...payload });
    showToast("已创建用户 " + username);
  }
  if ($("tp-user-modal")) $("tp-user-modal").hidden = true;
  await Promise.all([loadTaskPyroUsers(), loadAccess()]);
}

async function deleteTpUserNow(username) {
  if (!(await spConfirm("确认删除用户 " + username + " ？删除后该用户将立即失去登录与访问权限。", { title: "删除用户", confirmText: "确认删除" }))) return;
  await post("/api/v1/users/" + segment(username) + "/delete", {});
  showToast("已删除用户 " + username);
  await Promise.all([loadTaskPyroUsers(), loadAccess()]);
}

let tpModalLoginBusy = false;
async function loginTpUserNow() {
  if (tpModalLoginBusy) return;
  const username = ($("tp-login-username").value || "").trim();
  const password = $("tp-login-password").value || "";
  if (!username || !password) throw new Error("请输入用户名与密码");
  tpModalLoginBusy = true;
  const submitBtn = $("tp-login-submit");
  if (submitBtn) submitBtn.disabled = true;
  try {
    $("tp-login-status").textContent = "正在验证账号密码…";
    const res = await request("/api/v1/users/login", {
      method: "POST",
      body: JSON.stringify({ username, password, cookie_only: true, remember_me: Boolean($("tp-login-remember")?.checked) }),
      headers: { "Content-Type": "application/json" },
    });
    $("tp-login-password").value = "";
    resetWorkspaceSessionState();
    tpSessionToken = ""; bearer = ""; cookieSessionActive = true;
    const me = await request("/api/v1/me");
    if ($("tp-login-modal")) $("tp-login-modal").hidden = true;
    $("tp-login-status").textContent = "";
    await hydrateSessionAndLoadWorkspace(me);
    showToast("已登录切换为 " + formatDisplayActor(me) + " (" + (me.tp_role || res.user.role) + ")");
  } finally {
    tpModalLoginBusy = false;
    if (submitBtn) submitBtn.disabled = false;
  }
}
if ($("tp-login-password") && $("tp-login-submit")) {
  $("tp-login-password").addEventListener("keydown", (ev) => {
    if (ev.key === "Enter") { ev.preventDefault(); $("tp-login-submit").click(); }
  });
}

async function restoreDefaultAdminNow() {
  tpSessionToken = "";
  await request("/api/v1/users/bridge-resume", {
    method: "POST",
    body: "{}",
    headers: { "Content-Type": "application/json" },
  }).catch(() => null);
  bridgeSession = BRIDGE_SESSION || BRIDGE_LOGGED_OUT;
  if (!bridgeSession) {
    $("tp-login-status").textContent = "当前非托管桥接会话，请在右上角 ⚙ 输入管理员令牌";
    return;
  }
  resetWorkspaceSessionState();
  const me = await request("/api/v1/me");
  if ($("tp-login-modal")) $("tp-login-modal").hidden = true;
  await hydrateSessionAndLoadWorkspace(me);
  showToast("已恢复默认系统管理员会话");
  await loadTaskPyroUsers().catch(() => null);
}

if ($("tp-open-add-user-btn")) {
  $("tp-open-add-user-btn").addEventListener("click", () => openTpUserModal(null));
}
if ($("tp-users-filter-input")) {
  $("tp-users-filter-input").addEventListener("input", () => { tpPagerStates.users.page = 1; renderTpUsersTable(); });
}
if ($("tp-users-role-filter")) {
  $("tp-users-role-filter").addEventListener("change", () => { tpPagerStates.users.page = 1; renderTpUsersTable(); });
}
if ($("tp-users-reset-btn")) {
  $("tp-users-reset-btn").addEventListener("click", () => {
    if ($("tp-users-filter-input")) $("tp-users-filter-input").value = "";
    if ($("tp-users-role-filter")) $("tp-users-role-filter").value = "";
    tpPagerStates.users.page = 1;
    renderTpUsersTable();
    showToast("已重置用户筛选条件");
  });
}
if ($("tp-sort-name")) {
  $("tp-sort-name").addEventListener("click", () => {
    tpUsersSortAsc = tpUsersSortKey === "name" ? !tpUsersSortAsc : true;
    tpUsersSortKey = "name";
    tpPagerStates.users.page = 1;
    renderTpUsersTable();
  });
}
if ($("tp-sort-role")) {
  $("tp-sort-role").addEventListener("click", () => {
    tpUsersSortAsc = tpUsersSortKey === "role" ? !tpUsersSortAsc : true;
    tpUsersSortKey = "role";
    tpPagerStates.users.page = 1;
    renderTpUsersTable();
  });
}
if ($("tp-users-select-all")) {
  $("tp-users-select-all").addEventListener("change", () => {
    const checked = $("tp-users-select-all").checked;
    const tbl = $("tp-users-table");
    if (tbl && typeof tbl.querySelectorAll === "function") {
      tbl.querySelectorAll(".tp-user-row-chk").forEach((c) => { c.checked = checked; });
    }
  });
}
if ($("tp-toggle-pwd-vis")) {
  $("tp-toggle-pwd-vis").addEventListener("click", () => {
    const pIn = $("tp-form-password");
    if (pIn) pIn.type = pIn.type === "password" ? "text" : "password";
  });
}
if ($("tp-form-role")) {
  $("tp-form-role").addEventListener("change", () => {
    if ($("tp-form-role").value === "admin" && $("tp-form-paths-grid") && typeof $("tp-form-paths-grid").querySelectorAll === "function") {
      $("tp-form-paths-grid").querySelectorAll("input[type='checkbox']").forEach((c) => { c.checked = true; });
    }
  });
}
if ($("tp-paths-select-all")) {
  $("tp-paths-select-all").addEventListener("click", () => {
    const g = $("tp-form-paths-grid");
    if (g && typeof g.querySelectorAll === "function") g.querySelectorAll("input[type='checkbox']").forEach((c) => { c.checked = true; });
  });
}
if ($("tp-paths-clear-all")) {
  $("tp-paths-clear-all").addEventListener("click", () => {
    const g = $("tp-form-paths-grid");
    if (g && typeof g.querySelectorAll === "function") g.querySelectorAll("input[type='checkbox']").forEach((c) => { c.checked = false; });
  });
}
if ($("tp-scopes-select-all")) {
  $("tp-scopes-select-all").addEventListener("click", () => {
    const g = $("tp-form-scopes-grid");
    if (g && typeof g.querySelectorAll === "function") {
      g.querySelectorAll("input[type='checkbox']").forEach((c) => {
        c.checked = Boolean(c.dataset && c.dataset.scopeAll);
      });
    }
  });
}
if ($("tp-scopes-clear-all")) {
  $("tp-scopes-clear-all").addEventListener("click", () => {
    const g = $("tp-form-scopes-grid");
    if (g && typeof g.querySelectorAll === "function") {
      g.querySelectorAll("input[type='checkbox']").forEach((c) => { c.checked = false; });
    }
  });
}
for (const cid of ["tp-user-modal-close", "tp-user-modal-cancel"]) {
  if ($(cid)) $(cid).addEventListener("click", () => { tpUserModalOpenSeq += 1; if ($("tp-user-modal")) $("tp-user-modal").hidden = true; });
}
if ($("tp-user-modal-submit")) {
  $("tp-user-modal-submit").addEventListener("click", async () => {
    const btn = $("tp-user-modal-submit");
    if (btn.dataset.busy) return;
    btn.dataset.busy = "true";
    btn.disabled = true;
    try {
      clearError();
      await submitTpUserModalNow();
    } catch (err) {
      fail(err, $("tp-user-modal-status"));
    } finally {
      delete btn.dataset.busy;
      updatePermissions();
    }
  });
}
if ($("tp-open-login-modal-btn")) {
  $("tp-open-login-modal-btn").addEventListener("click", () => {
    if ($("tp-login-status")) $("tp-login-status").textContent = "";
    if ($("tp-login-modal")) $("tp-login-modal").hidden = false;
  });
}
for (const cid of ["tp-login-modal-close", "tp-login-cancel"]) {
  if ($(cid)) $(cid).addEventListener("click", () => { if ($("tp-login-modal")) $("tp-login-modal").hidden = true; });
}
if ($("tp-login-submit")) {
  $("tp-login-submit").addEventListener("click", async () => {
    try { clearError(); await loginTpUserNow(); } catch (err) { fail(err, $("tp-login-status")); }
  });
}
if ($("tp-login-restore-admin")) {
  $("tp-login-restore-admin").addEventListener("click", () => {
    clearError();
    restoreDefaultAdminNow().catch((err) => fail(err, $("tp-login-status")));
  });
}

// -------------------------------------------------------------------------
// Upgrade #1..#6: Full SpiderPro Logic Controllers
// -------------------------------------------------------------------------
if ($("tp-menu-profile")) {
  $("tp-menu-profile").addEventListener("click", () => {
    if ($("tp-sidebar-user-menu")) $("tp-sidebar-user-menu").hidden = true;
    if (IS_REAL_BROWSER && typeof openSpProfileDrawer === "function") {
      openSpProfileDrawer();
      return;
    }
    showPage("settings");
    switchPageSubTab("settings", 0);
  });
}
if ($("tp-menu-switch-user")) {
  $("tp-menu-switch-user").addEventListener("click", () => {
    if ($("tp-sidebar-user-menu")) $("tp-sidebar-user-menu").hidden = true;
    if ($("tp-login-status")) $("tp-login-status").textContent = "";
    if ($("tp-login-modal")) $("tp-login-modal").hidden = false;
  });
}
if ($("tp-menu-logout")) {
  $("tp-menu-logout").addEventListener("click", async () => {
    if ($("tp-sidebar-user-menu")) $("tp-sidebar-user-menu").hidden = true;
    try {
      await request("/api/v1/users/logout", {method: "POST", body: "{}", headers: {"Content-Type": "application/json"}});
    } catch (error) {
      if (error.status !== 401) { showToast("退出未确认，恢复连接后请重试", "error"); return; }
    }
    resetWorkspaceSessionState();
    tpSessionToken = "";
    cookieSessionActive = false;
    bridgeSession = false;
    bearer = "";
    role = "";
    tpRole = "";
    syncIdentityBadges("", "");
    if ($("identity")) $("identity").textContent = "未登录";
    updatePermissions();
    if ($("tp-fullscreen-login")) $("tp-fullscreen-login").hidden = false;
  });
}
if ($("tp-fs-submit")) {
  $("tp-fs-submit").addEventListener("click", async () => {
    const btn = $("tp-fs-submit");
    if (btn && btn.dataset && btn.dataset.busy) return;
    const username = ($("tp-fs-username").value || "").trim();
    const password = $("tp-fs-password").value || "";
    if (!username || !password) {
      $("tp-fs-status").textContent = "请输入用户名与密码";
      return;
    }
    if (btn) {
      if (btn.dataset) btn.dataset.busy = "true";
      btn.disabled = true;
    }
    try {
      $("tp-fs-status").textContent = "登录验证中…";
      await request("/api/v1/users/login", {
        method: "POST",
        body: JSON.stringify({ username, password, cookie_only: true, remember_me: Boolean($("tp-fs-remember")?.checked) }),
        headers: { "Content-Type": "application/json" },
      });
      $("tp-fs-password").value = "";
      resetWorkspaceSessionState();
      tpSessionToken = ""; bearer = ""; cookieSessionActive = true;
      if ($("tp-fs-retry")) $("tp-fs-retry").hidden = true;
      const me = await request("/api/v1/me");
      $("tp-fs-status").textContent = "";
      await hydrateSessionAndLoadWorkspace(me);
      showToast("欢迎回来，" + formatDisplayActor(me));
    } catch (err) {
      $("tp-fs-status").textContent = err.message || "用户名或密码错误";
    } finally {
      if (btn) {
        if (btn.dataset) delete btn.dataset.busy;
        btn.disabled = false;
      }
    }
  });
}
if ($("tp-fs-username") && $("tp-fs-password")) {
  $("tp-fs-username").addEventListener("keydown", (ev) => {
    if (ev.key === "Enter") {
      ev.preventDefault();
      if ($("tp-fs-password").value) {
        if ($("tp-fs-submit")) $("tp-fs-submit").click();
      } else if (typeof $("tp-fs-password").focus === "function") {
        $("tp-fs-password").focus();
      }
    }
  });
}
if ($("tp-fs-password") && $("tp-fs-submit")) {
  $("tp-fs-password").addEventListener("keydown", (ev) => {
    if (ev.key === "Enter") { ev.preventDefault(); $("tp-fs-submit").click(); }
  });
}
if ($("tp-fs-bridge-admin")) {
  $("tp-fs-bridge-admin").addEventListener("click", async () => {
    try {
      await restoreDefaultAdminNow();
      if (role && $("tp-fullscreen-login")) $("tp-fullscreen-login").hidden = true;
    } catch (err) {
      if ($("tp-fs-status")) $("tp-fs-status").textContent = err.message || "无法恢复管理员会话";
    }
  });
}
if ($("tp-prof-update-pwd-btn")) {
  $("tp-prof-update-pwd-btn").addEventListener("click", async () => {
    const curP = $("tp-prof-cur-pwd").value || "";
    const newP = $("tp-prof-new-pwd").value || "";
    const cfmP = $("tp-prof-confirm-pwd").value || "";
    if (!curP || newP.length < 6) {
      fail(new Error("请输入当前密码，且新密码长度至少为 6 位"), $("tp-prof-status"));
      return;
    }
    if (newP !== cfmP) {
      fail(new Error("两次输入的新密码不一致"), $("tp-prof-status"));
      return;
    }
    try {
      clearError();
      await request("/api/v1/users/me/password", {
        method: "POST",
        body: JSON.stringify({ current_password: curP, new_password: newP }),
        headers: { "Content-Type": "application/json", "Idempotency-Key": makeUuidV4() },
      });
      $("tp-prof-cur-pwd").value = "";
      $("tp-prof-new-pwd").value = "";
      $("tp-prof-confirm-pwd").value = "";
      $("tp-prof-status").textContent = "密码已更新，此账号已登录的设备需重新登录。";
      showToast("账户密码已更新，请重新登录");
      if ($("sp-profile-drawer")) $("sp-profile-drawer").hidden = true;
      if (cookieSessionActive) {
        resetWorkspaceSessionState();
        cookieSessionActive = false; tpSessionToken = ""; bearer = ""; role = ""; tpRole = "";
        updatePermissions();
        if ($("tp-fullscreen-login")) $("tp-fullscreen-login").hidden = false;
      }
    } catch (err) {
      fail(err, $("tp-prof-status"));
    }
  });
}

function renderTpUnifiedTasks() {
  if (IS_REAL_BROWSER && typeof loadTpTasksList === "function") {
    loadTpTasksList().catch(() => null);
    return;
  }
  const box = $("tp-unified-tasks-list");
  if (!box) return;
  box.textContent = "";

  const nSel = $("tp-task-card-node-filter");
  if (nSel && nSel.options && nSel.options.length <= 1 && (cache.workers || []).length) {
    for (const w of cache.workers) {
      const o = document.createElement("option");
      o.value = w.worker_id;
      o.textContent = w.worker_id;
      nSel.appendChild(o);
    }
  }
  const pSel = $("tp-task-card-proj-filter");
  if (pSel && pSel.options && pSel.options.length <= 1 && (cache.projects || []).length) {
    for (const p of cache.projects) {
      const o = document.createElement("option");
      o.value = p.project_id;
      o.textContent = p.project_id;
      pSel.appendChild(o);
    }
  }

  const nodeF = nSel ? nSel.value : "";
  const projF = pSel ? pSel.value : "";
  const stateF = $("tp-task-card-state-filter") ? $("tp-task-card-state-filter").value : "";
  const qF = String($("tp-task-search-input") ? $("tp-task-search-input").value : "").trim().toLowerCase();
  const schedByTpl = new Map();
  for (const s of (cache.schedules || [])) schedByTpl.set(s.template_id + "@" + s.worker_id, s);

  const items = [];
  for (const s of (cache.schedules || [])) {
    if (String(s.schedule_id || "").startsWith("r48smoke")) continue;
    const projId = String(s.project_version_id || "").split("@")[0] || "-";
    const matchedRt = (cache.runtimes || []).find((r) => r.worker_id === s.worker_id && r.enabled);
    const lastRun = (cache.runs || []).find((r) => r.worker_id === s.worker_id && String(r.project_version_id || "").startsWith(projId + "@"));
    items.push({
      id: s.schedule_id,
      isSchedule: true,
      schedule: s,
      templateId: s.template_id,
      workerId: s.worker_id,
      projectId: projId,
      envId: matchedRt ? matchedRt.profile_id : (s.worker_id + "-python"),
      schedRule: s.trigger_kind === "CRON" ? ("Cron: " + s.cron_expr) : ("每 " + (s.interval_seconds || 1800) + "s"),
      nextRun: formatMasterTime(s.next_run_at || ""),
      lastRun,
      active: s.state === "ACTIVE" || s.enabled !== false,
    });
  }
  for (const t of (cache.templates || []).filter((x) => !String(x.template_id || "").includes("smoke")).slice(0, 6)) {
      const wid = (t.worker_ids && t.worker_ids[0]) || getDefaultWorkerId();
    if (schedByTpl.has(t.template_id + "@" + wid)) continue;
    const projId = String(t.project_version_id || "").split("@")[0] || "-";
    const matchedRt = (cache.runtimes || []).find((r) => r.worker_id === wid && r.enabled);
    const lastRun = (cache.runs || []).find((r) => r.worker_id === wid && r.project_version_id === t.project_version_id);
    items.push({
      id: t.template_id,
      isSchedule: false,
      templateId: t.template_id,
      workerId: wid,
      projectId: projId,
      envId: matchedRt ? matchedRt.profile_id : (wid + "-python"),
      schedRule: "手动按需触发",
      nextRun: "-",
      lastRun,
      active: true,
    });
  }

  const filtered = items.filter((it) => {
    if (nodeF && it.workerId !== nodeF) return false;
    if (projF && it.projectId !== projF) return false;
    if (stateF === "active" && !it.active) return false;
    if (stateF === "paused" && it.active) return false;
    if (qF && ![it.id, it.projectId, it.envId, it.workerId].join(" ").toLowerCase().includes(qF)) return false;
    return true;
  });
  if (!filtered.length) {
    emptyText(box, "未找到匹配任务，点击右上角「+ 创建任务」开始。");
    return;
  }
  filtered.sort((a, b) => Number(b.active) - Number(a.active));
  for (const it of filtered.slice(0, 12)) {
    const card = document.createElement("article");
    card.className = "tp-horiz-card";
    const main = document.createElement("div");
    main.className = "tp-task-main";
    const titleRow = document.createElement("div");
    titleRow.className = "tp-task-title-row";
    const st = document.createElement("strong");
    st.textContent = it.id;
    const badge = document.createElement("span");
    badge.className = "tp-pill " + (it.active ? "tp-pill-green" : "tp-pill-amber");
    badge.textContent = it.isSchedule ? (it.active ? "活跃" : "已暂停") : "就绪";
    titleRow.appendChild(st);
    titleRow.appendChild(badge);

    const cmdLine = document.createElement("code");
    cmdLine.className = "tp-cmd-code-line";
    cmdLine.textContent = it.command || "python main.py";
    main.appendChild(titleRow);
    main.appendChild(cmdLine);

    const metaCols = document.createElement("div");
    metaCols.className = "tp-horiz-meta-cols";
    for (const [mLbl, mVal] of [
      ["调度", it.schedRule],
      ["下次运行", it.nextRun || "未调度"],
      ["上次运行", it.lastRun ? formatMasterTime(it.lastRun.created_at) : "-"],
    ]) {
      const mc = document.createElement("div");
      const ms = document.createElement("small");
      ms.textContent = mLbl;
      const mv = document.createElement("span");
      mv.textContent = mVal;
      mc.appendChild(ms);
      mc.appendChild(mv);
      metaCols.appendChild(mc);
    }

    const acts = document.createElement("div");
    acts.className = "row-actions";
    if (it.isSchedule && it.schedule) {
      acts.appendChild(button(it.active ? "⏸" : "▶", async () => {
        const sid = (it.schedule && it.schedule.schedule_id) || it.scheduleId || it.id;
        await post("/api/v1/schedules/" + segment(sid) + "/state", { enabled: !it.active });
        showToast((it.active ? "已暂停" : "已恢复") + "任务 " + it.id);
        await loadSchedules();
      }, true, "secondary-button"));
    }
    acts.appendChild(button("▶ 运行", async () => {
      const created = await post("/api/v1/runs", { template_id: it.templateId, worker_id: it.workerId });
      showToast("已派发任务 Run " + short(created.run_id, 12));
      await loadRuns();
    }, true, "primary-button tp-dark-btn"));
    acts.appendChild(button("历史", () => openTpTaskHistoryModal(it), false, "secondary-button"));
    if (it.lastRun) {
      acts.appendChild(button("日志", async () => openTpLogDrawer(it.lastRun.run_id, it.id), false, "secondary-button"));
    }
    acts.appendChild(button("编辑", () => openTpCreateTaskModal(it), true, "text-button"));
    acts.appendChild(button("删除", async () => {
      await post("/api/v1/spiderpro/entities", { entity_type: "task", entity_id: it.id, action: "DELETE", payload: {} });
      showToast("已删除任务 " + it.id);
      await Promise.all([loadSchedules(), loadTpTasksList()]);
    }, true, "danger-button"));
    card.appendChild(main);
    card.appendChild(metaCols);
    card.appendChild(acts);
    box.appendChild(card);
  }
}
function filterTpTasksLocallyOrFallback() {
  tpPagerStates.tasks.page = 1;
  if (IS_REAL_BROWSER && Array.isArray(tpTasksApiCache) && typeof renderTpTasksFromCache === "function") {
    renderTpTasksFromCache();
  } else {
    renderTpUnifiedTasks();
  }
}
if ($("tp-task-card-node-filter")) $("tp-task-card-node-filter").addEventListener("change", filterTpTasksLocallyOrFallback);
if ($("tp-task-card-proj-filter")) $("tp-task-card-proj-filter").addEventListener("change", filterTpTasksLocallyOrFallback);
if ($("tp-task-more-filters-btn")) {
  $("tp-task-more-filters-btn").addEventListener("click", () => {
    const box = $("tp-task-secondary-filters");
    if (!box) return;
    box.hidden = !box.hidden;
    const expanded = !box.hidden;
    $("tp-task-more-filters-btn").classList.toggle("active", expanded);
    $("tp-task-more-filters-btn").setAttribute("aria-expanded", expanded ? "true" : "false");
    $("tp-task-more-filters-btn").textContent = expanded ? "收起筛选 ▴" : "更多筛选 ▾";
  });
}

let tpEditingTaskId = "";

function normalizeDateTimeLocalValue(raw) {
  const s = String(raw || "").trim();
  if (!s) return "";
  const m = /^(\d{4}-\d{2}-\d{2})[T\s](\d{2}:\d{2})/.exec(s);
  if (m) return m[1] + "T" + m[2];
  return "";
}

function ensureSelectOptionExists(sel, val, labelText) {
  if (!sel || !val) return;
  const exists = Array.from(sel.options || sel.children || []).some((o) => o && o.value === val);
  if (!exists) {
    const o = document.createElement("option");
    o.value = val;
    o.textContent = labelText || val;
    sel.appendChild(o);
  }
}

function syncTpTaskTriggerVisibility() {
  const kind = $("tp-ct-sched-kind") ? $("tp-ct-sched-kind").value : "INTERVAL";
  if ($("tp-ct-interval-wrap")) $("tp-ct-interval-wrap").hidden = (kind !== "INTERVAL");
  if ($("tp-ct-expr-wrap")) $("tp-ct-expr-wrap").hidden = (kind === "INTERVAL" || kind === "IMMEDIATE");
}

function _populateTpCreateTaskDropdowns(isEdit, editTask) {
  const pSel = $("tp-ct-project");
  const wSel = $("tp-ct-worker");
  const mergedProjs = getMergedProjectsList();
  if (pSel) {
    pSel.textContent = "";
    for (const p of mergedProjs) {
      const o = document.createElement("option");
      o.value = p.project_id;
      o.textContent = p.project_id;
      pSel.appendChild(o);
    }
    if (isEdit && editTask && editTask.projectId) {
      ensureSelectOptionExists(pSel, editTask.projectId, editTask.projectId + " (已保存)");
      pSel.value = editTask.projectId;
    } else if (!isEdit && mergedProjs.length) {
      pSel.value = mergedProjs[0].project_id;
    }
  }
  if (wSel) {
    wSel.textContent = "";
    const masterWid = getDefaultWorkerId();
    for (const [sVal, sLbl] of [
      ["AUTO", "⚡ 自动选择 (智能负载均衡)"],
      ["ROUND_ROBIN", "↻ 轮询分配 (ROUND_ROBIN)"],
      ["LEAST_LOADED", "⚖ 最低负载优先 (LEAST_LOADED)"],
      ["MASTER", "🏠 主控节点执行" + (masterWid ? (" (" + masterWid + ")") : "")],
      ["LINUX_POOL", "🐧 仅限 Linux 节点自动分配"],
      ["WINDOWS_POOL", "⊞ 仅限 Windows 节点自动分配"],
    ]) {
      const optS = document.createElement("option");
      optS.value = sVal;
      optS.textContent = sLbl;
      wSel.appendChild(optS);
    }
    for (const w of (cache.workers || [])) {
      const o = document.createElement("option");
      o.value = w.worker_id;
      o.textContent = formatWorkerDisplayLabel(w.worker_id) + (w.online ? " · 在线" : " · 离线");
      wSel.appendChild(o);
    }
    if (isEdit && editTask) {
      const wVal = (editTask.nodeStrategy && editTask.nodeStrategy !== "SPECIFIC" && editTask.nodeStrategy !== "PINNED")
        ? editTask.nodeStrategy
        : (editTask.workerId || masterWid);
      ensureSelectOptionExists(wSel, wVal, wVal + " (已保存)");
      wSel.value = wVal;
    } else if (!isEdit && masterWid && (cache.workers || []).some((w) => w.worker_id === masterWid)) {
      wSel.value = masterWid;
    }
  }
}

let tpCreateTaskModalSeq = 0;
function openTpCreateTaskModal(editTask = null, prefill = null) {
  const openSeq = ++tpCreateTaskModalSeq;
  const epoch = authEpoch;
  const isEdit = Boolean(editTask && editTask.id);
  tpEditingTaskId = isEdit ? editTask.id : "";
  if ($("tp-ct-modal-title")) $("tp-ct-modal-title").textContent = isEdit ? ("编辑任务 · " + editTask.id) : "创建任务";
  _populateTpCreateTaskDropdowns(isEdit, editTask);
  if (isEdit) {
    if ($("tp-ct-name")) { $("tp-ct-name").value = editTask.id; $("tp-ct-name").readOnly = true; }
    if ($("tp-ct-desc")) $("tp-ct-desc").value = editTask.description || "";
    if ($("tp-ct-command")) {
      $("tp-ct-command").value = editTask.command || "python main.py";
      if ($("tp-ct-command").dataset) {
        delete $("tp-ct-command").dataset.autoCommand;
        delete $("tp-ct-command").dataset.manualPrefill;
      }
    }
    if ($("tp-ct-backfill-command")) {
      $("tp-ct-backfill-command").value = editTask.backfillCommand || "";
      $("tp-ct-backfill-command").dataset.prevBackfill = editTask.backfillCommand || "";
    }
    if ($("tp-ct-sched-kind")) $("tp-ct-sched-kind").value = editTask.triggerKind || "INTERVAL";
    if ($("tp-ct-interval-val")) $("tp-ct-interval-val").value = String(editTask.intervalValue || 30);
    if ($("tp-ct-interval-unit")) $("tp-ct-interval-unit").value = editTask.intervalUnit || "分";
    if ($("tp-ct-sched-expr")) {
      $("tp-ct-sched-expr").value = editTask.triggerKind === "ONCE"
        ? (editTask.onceAt || "")
        : (editTask.cronExpr || "0 * * * *");
    }
    if ($("tp-ct-first-start")) $("tp-ct-first-start").value = normalizeDateTimeLocalValue(editTask.firstStartAt);
    if ($("tp-ct-timeout")) $("tp-ct-timeout").value = String(editTask.timeoutSec || 900);
    if ($("tp-ct-tags")) $("tp-ct-tags").value = (editTask.tags || []).join(",");
    const mc = Math.max(1, Math.min(5, Number(editTask.maxConcurrency || 1)));
    if ($("tp-ct-headed-chk")) $("tp-ct-headed-chk").checked = Boolean(editTask.headed);
    if ($("tp-ct-concurrency-chk")) $("tp-ct-concurrency-chk").checked = mc > 1;
    if ($("tp-ct-concurrency-wrap")) $("tp-ct-concurrency-wrap").hidden = !(mc > 1);
    if ($("tp-ct-concurrency-val")) $("tp-ct-concurrency-val").value = String(mc > 1 ? mc : 2);
  } else {
    if ($("tp-ct-name")) { $("tp-ct-name").value = ""; $("tp-ct-name").readOnly = false; }
    if ($("tp-ct-desc")) $("tp-ct-desc").value = "";
    if ($("tp-ct-command")) {
      $("tp-ct-command").value = "python main.py";
      if ($("tp-ct-command").dataset) {
        $("tp-ct-command").dataset.autoCommand = "python main.py";
        delete $("tp-ct-command").dataset.manualPrefill;
      }
    }
    if ($("tp-ct-backfill-command")) {
      $("tp-ct-backfill-command").value = "";
      $("tp-ct-backfill-command").dataset.prevBackfill = "";
    }
    if ($("tp-ct-sched-kind")) $("tp-ct-sched-kind").value = "INTERVAL";
    if ($("tp-ct-interval-val")) $("tp-ct-interval-val").value = "30";
    if ($("tp-ct-interval-unit")) $("tp-ct-interval-unit").value = "分";
    if ($("tp-ct-sched-expr")) $("tp-ct-sched-expr").value = "0 * * * *";
    if ($("tp-ct-first-start")) $("tp-ct-first-start").value = "";
    if ($("tp-ct-timeout")) $("tp-ct-timeout").value = "900";
    if ($("tp-ct-tags")) $("tp-ct-tags").value = "";
    if ($("tp-ct-headed-chk")) $("tp-ct-headed-chk").checked = false;
    if ($("tp-ct-concurrency-chk")) $("tp-ct-concurrency-chk").checked = false;
    if ($("tp-ct-concurrency-wrap")) $("tp-ct-concurrency-wrap").hidden = true;
    if ($("tp-ct-concurrency-val")) $("tp-ct-concurrency-val").value = "2";
  }
  const applyTaskPrefill = () => {
    if (isEdit || !prefill || typeof prefill !== "object") return;
    if (prefill.projectId && $("tp-ct-project")) {
      ensureSelectOptionExists($("tp-ct-project"), prefill.projectId, prefill.projectId);
      $("tp-ct-project").value = prefill.projectId;
    }
    if (prefill.workerId && $("tp-ct-worker")) {
      ensureSelectOptionExists($("tp-ct-worker"), prefill.workerId, prefill.workerId);
      $("tp-ct-worker").value = prefill.workerId;
    }
    if (prefill.command && $("tp-ct-command")) {
      $("tp-ct-command").value = prefill.command;
      if ($("tp-ct-command").dataset) {
        delete $("tp-ct-command").dataset.autoCommand;
        $("tp-ct-command").dataset.manualPrefill = "true";
      }
    }
    syncTpCreateTaskRuntimes();
    if (prefill.envId && $("tp-ct-runtime")) {
      ensureSelectOptionExists($("tp-ct-runtime"), prefill.envId, prefill.envId);
      $("tp-ct-runtime").value = prefill.envId;
    }
  };
  syncTpCreateTaskRuntimes();
  if (isEdit && $("tp-ct-runtime") && editTask.envId) {
    ensureSelectOptionExists($("tp-ct-runtime"), editTask.envId, editTask.envId + " (已保存)");
    $("tp-ct-runtime").value = editTask.envId;
  } else {
    applyTaskPrefill();
  }
  syncTpTaskTriggerVisibility();
  syncTpCreateTaskScripts().catch(() => null);
  if ($("tp-ct-status")) $("tp-ct-status").textContent = "";
  if ($("tp-create-task-modal")) $("tp-create-task-modal").hidden = false;
  if (IS_REAL_BROWSER && role && (!getMergedProjectsList().length || !getMergedRuntimesList().length || !(tpDistEnvsCache && tpDistEnvsCache.length) || !(cache.workers || []).length)) {
    const needRuntimes = !getMergedRuntimesList().length;
    const needDist = !(tpDistEnvsCache && tpDistEnvsCache.length) && typeof loadTpDistributedEnvs === "function";
    Promise.all([
      !getMergedProjectsList().length ? loadProjects({ skipCards: true }).catch(() => null) : null,
      needDist ? loadTpDistributedEnvs().catch(() => null) : null,
      needRuntimes ? loadEnvironments({ skipDist: true }).catch(() => null) : null,
      !(cache.workers || []).length ? loadWorkers().catch(() => null) : null,
    ].filter(Boolean)).then(() => {
      if (openSeq === tpCreateTaskModalSeq && epoch === authEpoch && $("tp-create-task-modal") && !$("tp-create-task-modal").hidden && tpEditingTaskId === (isEdit ? editTask.id : "")) {
        _populateTpCreateTaskDropdowns(isEdit, editTask);
        syncTpCreateTaskRuntimes();
        if (isEdit && $("tp-ct-runtime") && editTask.envId) {
          ensureSelectOptionExists($("tp-ct-runtime"), editTask.envId, editTask.envId + " (已保存)");
          $("tp-ct-runtime").value = editTask.envId;
        } else {
          applyTaskPrefill();
        }
        syncTpCreateTaskScripts().catch(() => null);
      }
    }).catch(() => null);
  }
}
async function syncTpCreateTaskScripts() {
  const pSel = $("tp-ct-project");
  const sInp = $("tp-ct-script");
  const cmdInp = $("tp-ct-command");
  if (!pSel || !sInp || !pSel.value) return;
  const pid = pSel.value;
  const verRes = await request("/api/v1/projects/" + segment(pid) + "/versions");
  const latest = (verRes.versions || [])[0];
  if (!latest) return;
  const listing = await request("/api/v1/projects/" + segment(pid) + "/versions/" + latest.archive_sha256 + "/files");
  const runnable = (listing.files || []).filter((f) => !/(^|\/)\./.test(f.path || "") && /\.(py|js|mjs|cjs)$/.test(f.path || ""));
  if (!runnable.length) return;
  const best = runnable.find((f) => f.path === "main.py")
    || runnable.find((f) => /(^|\/)(main|run|spider|app|index)\.(py|js|mjs|cjs)$/.test(f.path))
    || runnable[0];
  if (best && pSel.value === pid) {
    sInp.value = best.path;
    const isManualPrefill = Boolean(cmdInp && cmdInp.dataset && cmdInp.dataset.manualPrefill === "true");
    if (cmdInp && !tpEditingTaskId && !isManualPrefill) {
      const curCmd = String(cmdInp.value || "").trim();
      const prevAuto = String((cmdInp.dataset && cmdInp.dataset.autoCommand) || "").trim();
      const isDefaultOrAuto = !curCmd || curCmd === "python main.py" || curCmd === "node index.js" || (prevAuto && curCmd === prevAuto);
      if (isDefaultOrAuto) {
        const isJs = /\.(js|mjs|cjs)$/i.test(best.path);
        const nextCmd = (isJs ? "node " : "python ") + best.path;
        cmdInp.value = nextCmd;
        if (cmdInp.dataset) cmdInp.dataset.autoCommand = nextCmd;
        syncTpCreateTaskRuntimes();
      }
    }
  }
}
function syncTpCreateTaskRuntimes() {
  const rSel = $("tp-ct-runtime");
  const wid = $("tp-ct-worker") ? $("tp-ct-worker").value : "";
  if (!rSel) return;
  const prevVal = rSel.value;
  rSel.textContent = "";
  const isPoolStrategy = ["AUTO", "ROUND_ROBIN", "LEAST_LOADED", "LINUX_POOL", "WINDOWS_POOL"].includes(wid);
  const matchWid = wid === "MASTER" ? getDefaultWorkerId() : wid;
  const workerById = new Map();
  for (const w of (cache.workersOverview || [])) {
    if (w && w.worker_id) workerById.set(w.worker_id, w);
  }
  for (const w of (cache.workers || [])) {
    if (w && w.worker_id && !workerById.has(w.worker_id)) workerById.set(w.worker_id, w);
  }
  const pyPathOf = (r) => String((r && (r.python_path || (r.python && r.python.path))) || "");
  const pyVerOf = (r) => String((r && (r.python_version || (r.python && r.python.version))) || "");
  const nodePathOf = (r) => String((r && (r.node_path || (r.node && r.node.path))) || "");
  const nodeVerOf = (r) => String((r && (r.node_version || (r.node && r.node.version))) || "");
  const resolveRuntimeOs = (r) => {
    const p = pyPathOf(r) || nodePathOf(r);
    if (/^[A-Za-z]:[\\/]/.test(p)) return "windows";
    const wObj = workerById.get(r && r.worker_id) || { worker_id: r && r.worker_id };
    return resolveTpNodeOs(wObj);
  };
  const enabledAll = getMergedRuntimesList().filter((r) => r && r.enabled);
  let rts;
  if (wid === "LINUX_POOL") {
    rts = enabledAll.filter((r) => resolveRuntimeOs(r) === "linux");
  } else if (wid === "WINDOWS_POOL") {
    rts = enabledAll.filter((r) => resolveRuntimeOs(r) === "windows");
  } else if (isPoolStrategy || !matchWid) {
    rts = enabledAll;
  } else {
    rts = enabledAll.filter((r) => r.worker_id === matchWid);
  }
  if (!rts.length) rts = enabledAll;
  const cmdHead = String($("tp-ct-command") ? $("tp-ct-command").value : "").trim().split(/\s+/)[0].toLowerCase();
  const wantsNode = cmdHead === "node" || cmdHead === "npm";
  rts = [...rts].sort((a, b) => {
    const score = (r) => (wantsNode ? (nodePathOf(r) ? 0 : 1) : (pyPathOf(r) ? 0 : 1));
    return score(a) - score(b);
  });
  for (const r of rts) {
    const o = document.createElement("option");
    o.value = r.profile_id;
    o.textContent = r.profile_id + " (" + r.worker_id + " · " + (pyVerOf(r) || nodeVerOf(r) || "python") + ")";
    rSel.appendChild(o);
  }
  if (prevVal && rts.some((r) => r.profile_id === prevVal)) {
    rSel.value = prevVal;
  }
}
if ($("tp-ct-worker")) $("tp-ct-worker").addEventListener("change", syncTpCreateTaskRuntimes);
if ($("tp-ct-project")) $("tp-ct-project").addEventListener("change", () => syncTpCreateTaskScripts().catch(() => null));
if ($("tp-ct-sched-kind")) $("tp-ct-sched-kind").addEventListener("change", syncTpTaskTriggerVisibility);
if ($("tp-ct-concurrency-chk")) {
  $("tp-ct-concurrency-chk").addEventListener("change", () => {
    if ($("tp-ct-concurrency-wrap")) $("tp-ct-concurrency-wrap").hidden = !$("tp-ct-concurrency-chk").checked;
  });
}
if ($("tp-open-create-task-btn")) $("tp-open-create-task-btn").addEventListener("click", () => openTpCreateTaskModal(null));
for (const cid of ["tp-ct-close", "tp-ct-cancel"]) {
  if ($(cid)) $(cid).addEventListener("click", () => { if ($("tp-create-task-modal")) $("tp-create-task-modal").hidden = true; });
}
if ($("tp-ct-submit")) {
  $("tp-ct-submit").addEventListener("click", async () => {
    const btn = $("tp-ct-submit");
    if (btn.dataset.busy) return;
    btn.dataset.busy = "true";
    btn.disabled = true;
    try {
      clearError();
      const taskName = ($("tp-ct-name").value || "").trim();
      const projId = ($("tp-ct-project").value || "").trim();
      const workerId = ($("tp-ct-worker").value || "").trim();
      const runtimeId = ($("tp-ct-runtime").value || "").trim();
      const command = ($("tp-ct-command") ? $("tp-ct-command").value : "python main.py").trim() || "python main.py";
      const bfEl = $("tp-ct-backfill-command");
      const rawBackfill = bfEl ? (bfEl.value || "").trim() : "";
      const prevBackfill = bfEl && bfEl.dataset ? (bfEl.dataset.prevBackfill || "").trim() : "";
      const backfillCommand = (Boolean(tpEditingTaskId) && !rawBackfill && prevBackfill) ? "__CLEAR__" : rawBackfill;
      const description = ($("tp-ct-desc") ? $("tp-ct-desc").value : "").trim();
      const schedKind = ($("tp-ct-sched-kind").value || "INTERVAL").trim();
      const intervalValRaw = Number($("tp-ct-interval-val") ? $("tp-ct-interval-val").value : 30);
      const intervalVal = Number.isFinite(intervalValRaw) && intervalValRaw > 0
        ? Math.max(1, Math.min(525600, Math.round(intervalValRaw)))
        : 30;
      const intervalUnit = $("tp-ct-interval-unit") ? $("tp-ct-interval-unit").value : "分";
      const schedExpr = ($("tp-ct-sched-expr").value || "0 * * * *").trim();
      const firstStart = ($("tp-ct-first-start") ? $("tp-ct-first-start").value : "").trim();
      const timeoutSecRaw = Number($("tp-ct-timeout") ? $("tp-ct-timeout").value : 900);
      const timeoutSec = Number.isFinite(timeoutSecRaw) ? Math.max(10, Math.min(86400, Math.round(timeoutSecRaw))) : 900;
      const taskTags = ($("tp-ct-tags") ? $("tp-ct-tags").value : "").split(",").map((s) => s.trim()).filter(Boolean);
      const isStrat = ["AUTO", "ROUND_ROBIN", "LEAST_LOADED", "MASTER", "LINUX_POOL", "WINDOWS_POOL"].includes(workerId);
      const maxConcRaw = Number($("tp-ct-concurrency-val") ? $("tp-ct-concurrency-val").value : 2);
      const maxConc = ($("tp-ct-concurrency-chk") && $("tp-ct-concurrency-chk").checked)
        ? (Number.isFinite(maxConcRaw) && maxConcRaw > 0 ? Math.max(1, Math.min(5, Math.round(maxConcRaw))) : 2)
        : 1;
      if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,55}$/.test(taskName)) throw new Error("请输入合法的任务名称（字母或数字开头）");
      if (!projId || !workerId || !runtimeId) throw new Error("请选择工作节点、项目与运行环境");
      $("tp-ct-status").textContent = "正在保存任务配置…";
      const savedTask = await post("/api/v1/spiderpro/tasks", {
        name: taskName,
        description,
        command,
        backfill_command: backfillCommand,
        trigger_kind: schedKind,
        interval_value: intervalVal,
        interval_unit: intervalUnit,
        cron_expr: schedKind === "CRON" ? schedExpr : "0 * * * *",
        once_at: schedKind === "ONCE" ? schedExpr : "",
        first_start_at: firstStart,
        worker_id: isStrat ? (getDefaultWorkerId() || "AUTO") : workerId,
        node_strategy: isStrat ? workerId : "SPECIFIC",
        project_id: projId,
        env_id: runtimeId,
        max_concurrency: maxConc,
        timeout_sec: timeoutSec,
        tags: taskTags,
        headed: Boolean($("tp-ct-headed-chk") && $("tp-ct-headed-chk").checked),
        is_edit: Boolean(tpEditingTaskId),
      });
      if (savedTask && savedTask.schedule_paused_warning) {
        showToast("已更新任务 " + taskName + "（注意：该任务定时调度当前仍处于「已暂停」状态，点击「恢复」后才会按新计划触发）");
      } else {
        showToast((tpEditingTaskId ? "已更新任务 " : "已创建任务 ") + taskName);
      }
      if ($("tp-create-task-modal")) $("tp-create-task-modal").hidden = true;
      await Promise.all([loadTemplates(), loadSchedules(), loadRuns(), loadTpTasksList()]);
    } catch (err) {
      fail(err, $("tp-ct-status"));
    } finally {
      delete btn.dataset.busy;
      updatePermissions();
    }
  });
}

let tpCollabCtx = null;
async function openTpCollabModal(kind, resourceId) {
  await Promise.all([
    loadTaskPyroUsers().catch(() => null),
    kind === "project" && !getMergedProjectsList().length ? loadProjects({ skipCards: true }).catch(() => null) : null,
    kind === "env" && !getMergedRuntimesList().length ? loadEnvironments({ skipDist: true }).catch(() => null) : null,
  ].filter(Boolean));
  tpCollabCtx = { kind, resourceId };
  if ($("tp-collab-modal-title")) $("tp-collab-modal-title").textContent = (kind === "project" ? "项目协作者 · " : "环境协作者 · ") + resourceId;
  const box = $("tp-collab-users-list");
  if (box) {
    box.textContent = "";
    const nonAdmins = (cache.tpUsers || []).filter((u) => u.role !== "admin");
    if (!nonAdmins.length) {
      emptyText(box, "当前暂无非管理员普通用户；可前往「用户管理」添加团队成员后再分配协同权限。");
    } else {
      for (const u of nonAdmins) {
        const list = kind === "project" ? (u.allowed_projects || []) : (u.allowed_environments || []);
        const lbl = document.createElement("label");
        lbl.className = "tp-chk-row";
        const cb = document.createElement("input");
        cb.type = "checkbox";
        cb.value = u.username;
        const initChecked = list.includes("*") || list.includes(resourceId);
        cb.checked = initChecked;
        cb.dataset.initialChecked = initChecked ? "1" : "0";
        const sp = document.createElement("span");
        sp.textContent = u.name + " (" + u.username + " · " + u.role + (list.includes("*") ? " · 全部*" : "") + ")";
        lbl.appendChild(cb);
        lbl.appendChild(sp);
        box.appendChild(lbl);
      }
    }
  }
  if ($("tp-collab-status")) $("tp-collab-status").textContent = "";
  if ($("tp-collab-modal")) $("tp-collab-modal").hidden = false;
}
for (const cid of ["tp-collab-modal-close", "tp-collab-cancel"]) {
  if ($(cid)) $(cid).addEventListener("click", () => { if ($("tp-collab-modal")) $("tp-collab-modal").hidden = true; });
}
if ($("tp-collab-save")) {
  $("tp-collab-save").addEventListener("click", async () => {
    if (!tpCollabCtx) return;
    const btn = $("tp-collab-save");
    if (btn && btn.dataset && btn.dataset.busy) return;
    const box = $("tp-collab-users-list");
    const cbs = box && typeof box.querySelectorAll === "function" ? [...box.querySelectorAll("input[type='checkbox']")] : [];
    if (btn) {
      if (btn.dataset) btn.dataset.busy = "true";
      btn.disabled = true;
    }
    try {
      let updatedCount = 0;
      const allIds = tpCollabCtx.kind === "project"
        ? getMergedProjectsList().map((p) => p.project_id)
        : getMergedRuntimesList().map((r) => r.profile_id);
      for (const cb of cbs) {
        const wasChecked = cb.dataset && cb.dataset.initialChecked === "1";
        if (cb.checked === wasChecked) continue;
        const u = (cache.tpUsers || []).find((x) => x.username === cb.value);
        if (!u) continue;
        const field = tpCollabCtx.kind === "project" ? "allowed_projects" : "allowed_environments";
        const origList = Array.isArray(u[field]) ? u[field] : [];
        const baseItems = origList.includes("*")
          ? allIds
          : origList.filter((x) => x && x !== "none");
        const curSet = new Set(baseItems);
        if (cb.checked) curSet.add(tpCollabCtx.resourceId);
        else curSet.delete(tpCollabCtx.resourceId);
        const nextArr = [...curSet];
        await post("/api/v1/users/" + segment(u.username) + "/update", {
          name: u.name,
          role: u.role,
          allowed_paths: u.allowed_paths,
          allowed_projects: tpCollabCtx.kind === "project" ? (nextArr.length ? nextArr : ["none"]) : u.allowed_projects,
          allowed_environments: tpCollabCtx.kind === "env" ? (nextArr.length ? nextArr : ["none"]) : u.allowed_environments,
        });
        updatedCount += 1;
      }
      if ($("tp-collab-modal")) $("tp-collab-modal").hidden = true;
      const refreshes = [loadTaskPyroUsers()];
      if (tpCollabCtx.kind === "project") {
        refreshes.push(loadProjects());
        if (typeof loadTpProjectCards === "function") refreshes.push(loadTpProjectCards().catch(() => null));
      } else if (typeof loadTpDistributedEnvs === "function") {
        refreshes.push(loadTpDistributedEnvs().catch(() => null));
      }
      await Promise.all(refreshes);
      showToast(updatedCount ? ("已更新 " + updatedCount + " 名协作者权限") : "协作者权限未变更");
    } catch (err) {
      fail(err, $("tp-collab-status"));
    } finally {
      if (btn) {
        if (btn.dataset) delete btn.dataset.busy;
        updatePermissions();
      }
    }
  });
}

function buildTpPyVersionRowDataFromRuntimes() {
  const rts = cache.runtimes || [];
  const seenFirstByNode = new Set();
  return rts.map((rt) => {
    const isDefault = !seenFirstByNode.has(rt.worker_id) && rt.enabled;
    if (isDefault) seenFirstByNode.add(rt.worker_id);
    return {
      version: String(rt.python_version || "3.10").replace(/^Python\s+/i, ""),
      worker_id: rt.worker_id,
      executable_path: rt.python_path || "/usr/bin/python3",
      status: rt.enabled ? "READY" : "DISABLED",
      is_default: isDefault,
      profile_id: rt.profile_id,
    };
  });
}

function renderTpPythonVersions() {
  const tbl = $("tp-python-versions-table");
  if (!tbl || !tbl.tBodies || !tbl.tBodies[0]) return;
  const tbody = tbl.tBodies[0];
  tbody.textContent = "";
  const rows = Array.isArray(tpManagedPyVersionsCache) ? tpManagedPyVersionsCache : buildTpPyVersionRowDataFromRuntimes();
  if ($("sp-pyver-kpi-total")) $("sp-pyver-kpi-total").textContent = String(rows.length);
  const defRow = rows.find((r) => r.is_default) || rows[0];
  if ($("sp-pyver-kpi-default")) $("sp-pyver-kpi-default").textContent = defRow ? ("Python " + (defRow.version || "—")) : "Python —";
  const coveredNodes = new Set(rows.map((r) => r.worker_id).filter(Boolean)).size;
  const totalNodes = (cache.workers || []).length || coveredNodes;
  if ($("sp-pyver-kpi-nodes")) $("sp-pyver-kpi-nodes").textContent = coveredNodes + " / " + totalNodes + " 节点";
  const pagerSt = tpPagerStates.pyVersions || (tpPagerStates.pyVersions = { page: 1, size: 10 });
  if (!rows.length) {
    const tr = document.createElement("tr");
    const td = document.createElement("td");
    td.colSpan = 6;
    td.className = "empty-state";
    td.textContent = "等待同步节点 Python 解释器版本…";
    tr.appendChild(td);
    tbody.appendChild(tr);
    if (typeof renderTpStandardPager === "function") renderTpStandardPager("tp-pyvers-pager-bar", 0, pagerSt, renderTpPythonVersions);
    return;
  }
  const pagedRows = typeof sliceByTpPager === "function" ? sliceByTpPager(rows, pagerSt) : rows;
  if (typeof renderTpStandardPager === "function") renderTpStandardPager("tp-pyvers-pager-bar", rows.length, pagerSt, renderTpPythonVersions);
  for (const pv of pagedRows) {
    const tr = document.createElement("tr");
    const pathCode = document.createElement("code");
    const execPathStr = pv.executable_path || "/usr/bin/python3";
    pathCode.className = "tp-pyver-path-code";
    pathCode.textContent = execPathStr;
    pathCode.title = execPathStr;

    const actWrap = document.createElement("div");
    actWrap.className = "row-actions";
    const probeBtn = button("探针核验", async () => {
      const res = await post("/api/v1/environments/runtimes/" + segment(pv.profile_id) + "/probe", {});
      const verLabel = res.verified_version
        ? ("Python " + res.verified_version + " (" + (res.executable_path || pv.executable_path || "/usr/bin/python3") + ")")
        : (res.run_id ? ("探针任务 " + short(res.run_id, 12)) : ("Python " + pv.version));
      showToast("✓ 探针核验通过 · " + pv.worker_id + " · " + verLabel);
    }, true, "secondary-button");
    actWrap.appendChild(probeBtn);

    if (pv.protected) {
      const protSpan = document.createElement("span");
      protSpan.className = "tp-prot-badge";
      protSpan.textContent = "🛡 运行保护";
      protSpan.title = pv.protect_reason || "系统/运行中环境受保护";
      actWrap.appendChild(protSpan);
    } else {
      const delPyBtn = button("🗑 删除", async () => {
        await deleteTpPythonVersionRowNow(pv);
      }, true, "danger-button");
      actWrap.appendChild(delPyBtn);
    }

    if (IS_REAL_BROWSER) {
      const dotsBtn = document.createElement("button");
      dotsBtn.type = "button";
      dotsBtn.className = "tp-dots-btn";
      dotsBtn.title = "打开操作菜单";
      dotsBtn.setAttribute("aria-label", "打开操作菜单");
      dotsBtn.textContent = "⋯";
      dotsBtn.addEventListener("click", (ev) => {
        ev.stopPropagation();
        const pop = $("tp-pyver-row-menu");
        if (!pop) return;
        const isSameOpen = !pop.hidden && tpPyVerPopoverAnchorBtn === dotsBtn;
        closeAllFloatingPopovers(isSameOpen ? null : "tp-pyver-row-menu");
        if (isSameOpen) {
          pop.hidden = true;
          tpPyVerPopoverAnchorBtn = null;
          return;
        }
        tpPyVerPopoverTarget = pv;
        tpPyVerPopoverAnchorBtn = dotsBtn;
        pop.hidden = false;
        positionFixedPopover(pop, dotsBtn, 168, 136);
      });
      actWrap.appendChild(dotsBtn);
    }

    const cleanVer = String(pv.version || "3.10").replace(/^Python\s+/i, "");
    const cells = [
      "Python " + cleanVer,
      formatWorkerDisplayLabel(pv.worker_id),
      pathCode,
      pill(pv.status === "READY" || pv.enabled ? "就绪" : "已停用"),
      pv.is_default ? pill("默认") : "-",
      actWrap,
    ];
    for (const c of cells) {
      const td = document.createElement("td");
      if (c && typeof c === "object" && c.tagName) td.appendChild(c);
      else td.textContent = String(c);
      tr.appendChild(td);
    }
    tbody.appendChild(tr);
  }
}

const tpWfStepsState = [
  { name: "step1-smoke", templateId: "", workerId: "" },
  { name: "step2-verify", templateId: "", workerId: "" },
];
function syncTpWorkflowSpecFromSteps() {
  const specInput = $("workflow-steps-spec");
  if (!specInput) return;
  const valid = tpWfStepsState.filter((s) => s.name && s.templateId && s.workerId);
  if (valid.length) {
    specInput.value = valid.map((s) => s.name + ":" + s.templateId + ":" + s.workerId).join(",");
  }
}
function renderTpWorkflowStepBuilder() {
  const box = $("tp-wf-steps-container");
  if (!box || !IS_REAL_BROWSER) return;
  box.textContent = "";
  const tpls = cache.templates || [];
  const wrks = cache.workers || [];
  tpWfStepsState.forEach((step, idx) => {
    if (!step.templateId && tpls[idx % Math.max(1, tpls.length)]) step.templateId = tpls[idx % tpls.length].template_id;
    const matchedTpl = tpls.find((t) => t.template_id === step.templateId);
    if (!step.workerId) step.workerId = (matchedTpl && matchedTpl.worker_ids && matchedTpl.worker_ids[0]) || (wrks[0]?.worker_id || getDefaultWorkerId());

    const row = document.createElement("div");
    row.className = "tp-wf-step-row";
    const num = document.createElement("span");
    num.className = "tp-wf-step-num";
    num.textContent = String(idx + 1);

    const nameIn = document.createElement("input");
    nameIn.type = "text";
    nameIn.value = step.name;
    nameIn.placeholder = "步骤名";
    nameIn.addEventListener("input", () => { step.name = nameIn.value.trim(); syncTpWorkflowSpecFromSteps(); });

    const tplSel = document.createElement("select");
    const wrkSel = document.createElement("select");
    for (const t of tpls) {
      const o = document.createElement("option");
      o.value = t.template_id;
      o.textContent = "模板: " + t.template_id;
      tplSel.appendChild(o);
    }
    tplSel.value = step.templateId;
    tplSel.addEventListener("change", () => {
      step.templateId = tplSel.value;
      const mt = tpls.find((t) => t.template_id === step.templateId);
      if (mt && mt.worker_ids && mt.worker_ids[0]) {
        step.workerId = mt.worker_ids[0];
        wrkSel.value = step.workerId;
      }
      syncTpWorkflowSpecFromSteps();
    });

    for (const w of wrks) {
      const o = document.createElement("option");
      o.value = w.worker_id;
      o.textContent = "节点: " + w.worker_id;
      wrkSel.appendChild(o);
    }
    wrkSel.value = step.workerId;
    wrkSel.addEventListener("change", () => { step.workerId = wrkSel.value; syncTpWorkflowSpecFromSteps(); });

    const rmBtn = button("删除", async () => {
      if (tpWfStepsState.length > 1) {
        tpWfStepsState.splice(idx, 1);
        renderTpWorkflowStepBuilder();
        syncTpWorkflowSpecFromSteps();
      }
    }, false, "text-button");

    for (const el of [num, nameIn, tplSel, wrkSel, rmBtn]) row.appendChild(el);
    box.appendChild(row);
  });
  syncTpWorkflowSpecFromSteps();
  renderTpDagFlowPreview();
}
if ($("tp-wf-add-step-btn")) {
  $("tp-wf-add-step-btn").addEventListener("click", () => {
    tpWfStepsState.push({ name: "step" + (tpWfStepsState.length + 1), templateId: "", workerId: "" });
    renderTpWorkflowStepBuilder();
  });
}

function renderTpEnvVarsTable() {
  const rows = Array.isArray(cache.tpEnvVars) ? cache.tpEnvVars : [];
  if ($("tp-envvars-count")) $("tp-envvars-count").textContent = rows.length + " 个变量";
  const tbl = $("tp-envvars-table");
  if (!tbl || !tbl.tBodies || !tbl.tBodies[0]) return;
  const tbody = tbl.tBodies[0];
  tbody.textContent = "";
  const pagerSt = tpPagerStates.envVars || (tpPagerStates.envVars = { page: 1, size: 10 });
  if (!rows.length) {
    const tr = document.createElement("tr");
    const td = document.createElement("td");
    td.colSpan = 6;
    td.className = "empty-state";
    td.textContent = "暂无全局环境变量，在上方输入大写变量名与值点击「创建 / 更新变量」即可添加。";
    tr.appendChild(td);
    tbody.appendChild(tr);
    if (typeof renderTpStandardPager === "function") renderTpStandardPager("tp-envvars-pager-bar", 0, pagerSt, renderTpEnvVarsTable);
    return;
  }
  const pagedRows = typeof sliceByTpPager === "function" ? sliceByTpPager(rows, pagerSt) : rows;
  if (typeof renderTpStandardPager === "function") renderTpStandardPager("tp-envvars-pager-bar", rows.length, pagerSt, renderTpEnvVarsTable);
  for (const ev of pagedRows) {
    const tr = document.createElement("tr");
    const codeEl = document.createElement("code");
    codeEl.className = "tp-code-chip";
    codeEl.textContent = ev.name;
    const valEl = document.createElement("code");
    valEl.textContent = ev.value;
    const opWrap = document.createElement("div");
    opWrap.className = "row-actions";
    const editEvBtn = button("编辑", async () => {
      if ($("tp-envvar-name")) $("tp-envvar-name").value = ev.name || "";
      if ($("tp-envvar-value")) {
        $("tp-envvar-value").value = ev.is_secret ? "" : (ev.value || "");
        $("tp-envvar-value").placeholder = ev.is_secret ? "留空保持原密钥；输入新值则覆盖" : "变量值 VALUE";
        if (typeof $("tp-envvar-value").focus === "function") $("tp-envvar-value").focus();
      }
      if ($("tp-envvar-desc")) $("tp-envvar-desc").value = ev.description || "";
      if ($("tp-envvar-secret")) $("tp-envvar-secret").checked = Boolean(ev.is_secret);
      if ($("tp-envvar-status")) $("tp-envvar-status").textContent = "正在编辑变量 " + ev.name + (ev.is_secret ? "（密钥留空将保留原值）" : "");
    }, true, "secondary-button");
    const delEvBtn = button("删除", async () => {
      if (!(await spConfirm("确认删除全局环境变量 " + ev.name + " ？", { title: "删除环境变量", confirmText: "确认删除" }))) return;
      await post("/api/v1/settings/env-vars/" + segment(ev.name) + "/delete", {});
      showToast("已删除环境变量 " + ev.name);
      await loadTpEnvVars();
    }, true, "danger-button");
    const canAdminEnvVars = isAdminOperator();
    if (editEvBtn.dataset) editEvBtn.dataset.admin = "true";
    if (delEvBtn.dataset) delEvBtn.dataset.admin = "true";
    editEvBtn.disabled = !canAdminEnvVars;
    delEvBtn.disabled = !canAdminEnvVars;
    opWrap.appendChild(editEvBtn);
    opWrap.appendChild(delEvBtn);
    const cells = [
      codeEl,
      valEl,
      pill(ev.is_secret ? "SECRET 脱敏" : "PLAIN 常规"),
      ev.description || "-",
      formatMasterTime(ev.updated_at),
      opWrap,
    ];
    for (const c of cells) {
      const td = document.createElement("td");
      if (c && typeof c === "object" && c.tagName) td.appendChild(c);
      else td.textContent = String(c);
      tr.appendChild(td);
    }
    tbody.appendChild(tr);
  }
}

async function loadTpEnvVars() {
  if (!IS_REAL_BROWSER) return;
  const body = await request("/api/v1/settings/env-vars").catch(() => ({ env_vars: [] }));
  cache.tpEnvVars = body.env_vars || [];
  renderTpEnvVarsTable();
}
if ($("tp-envvar-create-btn")) {
  $("tp-envvar-create-btn").addEventListener("click", async () => {
    const name = ($("tp-envvar-name").value || "").trim().toUpperCase();
    const value = $("tp-envvar-value").value || "";
    const description = ($("tp-envvar-desc").value || "").trim();
    const isSecret = !!($("tp-envvar-secret") && $("tp-envvar-secret").checked);
    if (!/^[A-Z][A-Z0-9_]{0,63}$/.test(name)) {
      fail(new Error("变量名须以大写字母开头，仅含 A-Z / 0-9 / _"), $("tp-envvar-status"));
      return;
    }
    try {
      clearError();
      await post("/api/v1/settings/env-vars", { name, value, is_secret: isSecret, description });
      $("tp-envvar-name").value = "";
      $("tp-envvar-value").value = "";
      $("tp-envvar-desc").value = "";
      $("tp-envvar-status").textContent = "✅ 已保存全局环境变量 " + name;
      showToast("已保存环境变量 " + name);
      await loadTpEnvVars();
    } catch (err) {
      fail(err, $("tp-envvar-status"));
    }
  });
}
if ($("tp-new-folder-btn")) {
  $("tp-new-folder-btn").addEventListener("click", () => {
    if ($("tp-mk-name")) $("tp-mk-name").value = "";
    if ($("tp-mk-status")) $("tp-mk-status").textContent = "";
    if ($("tp-mkdir-modal")) $("tp-mkdir-modal").hidden = false;
  });
}
if (IS_REAL_BROWSER) {
  setTimeout(() => {
    if (currentPage === "schedules") renderTpWorkflowStepBuilder();
    if (currentPage === "projects") syncTpIdeProjects();
  }, 1500);
}

/* ========================================================================
 * r48: URL Hash Routing + Full i18n + Split Web IDE + pip Manager + Dark Log Drawer + DAG Preview + ⌘K
 * ======================================================================== */
const TP_PAGE_TO_HASH = {
  dashboard: "/",
  runs: "/tasks",
  projects: "/projects",
  environments: "/environments",
  templates: "/python-versions",
  workers: "/distribution",
  access: "/users",
  logs: "/logs",
  schedules: "/workflows",
  metrics: "/metrics",
  files: "/settings/persistent-files",
  alerts: "/alerts",
  settings: "/settings",
  audit: "/audit",
  chat: "/chat",
};
const TP_HASH_TO_PAGE = Object.fromEntries(Object.entries(TP_PAGE_TO_HASH).map(([k, v]) => [v, k]));

function syncUrlHashForPage(pageName) {
  const h = (IS_REAL_BROWSER && pageName === "dashboard" && tpActiveDashTab === "perf")
    ? "/metrics"
    : TP_PAGE_TO_HASH[pageName];
  if (!h || typeof window === "undefined" || !window.history || typeof window.history.replaceState !== "function") return;
  try {
    window.history.replaceState(null, "", "#" + h);
  } catch (_) {}
}

function applyInitialHashRouteVisualOnly() {
  if (!IS_REAL_BROWSER || typeof window === "undefined" || !window.location) return;
  const raw = String(window.location.hash || "").replace(/^#/, "").trim();
  if (!raw || raw === "/" || raw === "/dashboard") return;
  if (raw === "/metrics") {
    tpActiveDashTab = "perf";
    document.querySelectorAll(".nav-item").forEach((node) => {
      const active = node.dataset && node.dataset.page === "dashboard";
      node.classList.toggle("active", active);
      if (active) node.setAttribute("aria-current", "page"); else node.removeAttribute("aria-current");
    });
    document.querySelectorAll("main > .page").forEach((n) => n.classList.toggle("active", n.dataset && n.dataset.view === "dashboard"));
    if ($("tp-pane-overview")) $("tp-pane-overview").hidden = true;
    if ($("tp-pane-perf")) $("tp-pane-perf").hidden = false;
    if ($("tp-tab-overview")) $("tp-tab-overview").classList.remove("active");
    if ($("tp-tab-perf")) $("tp-tab-perf").classList.add("active");
    currentPage = "dashboard";
    if ($("page-title")) $("page-title").textContent = TP_REAL_PAGE_TITLES.metrics || "采集指标";
    syncSpatialSubnavs("dashboard");
    return;
  }
  if (raw === "/settings/env-var" || raw === "/settings/update" || raw === "/settings/maintenance") {
    spActiveSettingsSub = (raw === "/settings/env-var") ? "envvar" : "maintenance";
    document.querySelectorAll("main > .page").forEach((n) => n.classList.toggle("active", n.dataset && n.dataset.view === "settings"));
    currentPage = "settings";
    showTpSettingsSubPane(spActiveSettingsSub, { skipLoad: true });
    activateCustomSidebarNav($(spActiveSettingsSub === "envvar" ? "tp-nav-sub-envvar" : "sp-nav-sub-maint"), raw);
    syncSpatialSubnavs("settings");
    return;
  }
  const target = TP_HASH_TO_PAGE[raw];
  if (!target || target === "dashboard") return;
  document.querySelectorAll(".nav-item").forEach((node) => {
    const tabs = (node.dataset.tabs || "").split(",");
    const active = node.dataset.page === target || tabs.includes(target);
    node.classList.toggle("active", active);
    if (active) node.setAttribute("aria-current", "page"); else node.removeAttribute("aria-current");
  });
  document.querySelectorAll("main > .page").forEach((node) => {
    node.classList.toggle("active", node.dataset && node.dataset.view === target);
  });
  currentPage = target;
  if ($("page-title")) $("page-title").textContent = TP_REAL_PAGE_TITLES[target] || PAGE_TITLES[target] || "爬虫任务管理系统";
  syncSpatialSubnavs(target);
}

function restorePageFromUrlHash() {
  if (typeof window === "undefined" || !window.location) return;
  const raw = String(window.location.hash || "").replace(/^#/, "").trim();
  const redirectDisallowed = () => {
    const firstAllowed = typeof getFirstAllowedPage === "function" ? getFirstAllowedPage() : "dashboard";
    showPage(firstAllowed);
  };
  if (raw === "/chat/settings") {
    if (role && typeof isPageAllowed === "function" && !isPageAllowed("chat")) { redirectDisallowed(); return; }
    if ($("tp-nav-ai-settings")) { $("tp-nav-ai-settings").click(); return; }
  }
  if (raw === "/chat/bot") {
    const reqPg = IS_REAL_BROWSER ? "alerts" : "chat";
    if (role && typeof isPageAllowed === "function" && !isPageAllowed(reqPg)) { redirectDisallowed(); return; }
    if ($("tp-nav-ai-bot")) { $("tp-nav-ai-bot").click(); return; }
  }
  if (raw === "/settings/env-var") {
    if (role && typeof isPageAllowed === "function" && !isPageAllowed("settings")) { redirectDisallowed(); return; }
    if ($("tp-nav-sub-envvar")) { $("tp-nav-sub-envvar").click(); return; }
  }
  if (raw === "/settings/update" || raw === "/settings/maintenance") {
    if (role && typeof isPageAllowed === "function" && !isPageAllowed("settings")) { redirectDisallowed(); return; }
    if ($("sp-nav-sub-maint")) { $("sp-nav-sub-maint").click(); return; }
  }
  const target = TP_HASH_TO_PAGE[raw];
  if (target) {
    if (role && typeof isPageAllowed === "function" && !isPageAllowed(target)) {
      redirectDisallowed();
      return;
    }
    if (IS_REAL_BROWSER && target === "dashboard" && raw === "/") {
      tpActiveDashTab = "overview";
      showPage("dashboard");
      if (typeof switchTpDashTab === "function") switchTpDashTab("overview");
      return;
    }
    showPage(target);
    return;
  }
  if (role && typeof isPageAllowed === "function" && !isPageAllowed(currentPage || "dashboard")) {
    redirectDisallowed();
  }
}

if (IS_REAL_BROWSER && typeof window !== "undefined" && typeof window.addEventListener === "function") {
  window.addEventListener("hashchange", restorePageFromUrlHash);
  window.addEventListener("keydown", (ev) => {
    if ((ev.metaKey || ev.ctrlKey) && String(ev.key || "").toLowerCase() === "k") {
      ev.preventDefault();
      closeAllFloatingPopovers("global-command-results");
      const inp = $("global-command-input");
      if (inp && typeof inp.focus === "function") {
        inp.focus();
        runGlobalCommandSearch(inp.value || "*");
      }
    } else if (ev.key === "Escape") {
      if (typeof hideSvgTooltip === "function") hideSvgTooltip();
      if ($("tp-confirm-modal") && !$("tp-confirm-modal").hidden) {
        resolveSpConfirm(false);
        return;
      }
      const popIds = ["global-command-results", "tp-settings-subnav", "tp-sidebar-user-menu", "tp-env-row-menu", "tp-pyver-row-menu"];
      const hadOpenPop = popIds.some((id) => $(id) && !$(id).hidden);
      if (hadOpenPop) {
        closeAllFloatingPopovers();
        if ($("global-command-input") && typeof document !== "undefined" && document.activeElement === $("global-command-input")) {
          $("global-command-input").blur();
        }
        return;
      }
      if ($("tp-log-drawer-backdrop") && !$("tp-log-drawer-backdrop").hidden) {
        closeTpLogDrawer();
        return;
      }
      if ($("tp-add-pyver-modal") && !$("tp-add-pyver-modal").hidden) {
        $("tp-add-pyver-modal").hidden = true;
        return;
      }
      if (typeof document !== "undefined" && typeof document.querySelectorAll === "function") {
        const drawerSet = new Set(["sp-ai-drawer", "sp-pyver-drawer", "sp-profile-drawer"]);
        const openModals = Array.from(document.querySelectorAll(".tp-modal-backdrop")).filter((m) => !m.hidden && !drawerSet.has(m.id));
        if (openModals.length) {
          openModals.forEach((m) => {
            if (m.id === "tp-env-shell-modal" && typeof closeTpEnvShellModal === "function") {
              closeTpEnvShellModal();
            } else if (m.id === "tp-wf-webhook-modal" && typeof closeTpWfWebhookModal === "function") {
              closeTpWfWebhookModal();
            } else {
              if (m.id === "tp-user-modal") tpUserModalOpenSeq += 1;
              if (m.id === "tp-pip-modal") tpPkgLoadSeq += 1;
              m.hidden = true;
            }
          });
          return;
        }
        const openDrawers = Array.from(document.querySelectorAll(".tp-modal-backdrop")).filter((m) => !m.hidden && drawerSet.has(m.id));
        if (openDrawers.length) {
          openDrawers.forEach((m) => { m.hidden = true; });
          if ($("tp-pyver-row-menu")) $("tp-pyver-row-menu").hidden = true;
          tpPyVerPopoverAnchorBtn = null;
        }
      }
    }
  });
  window.addEventListener("scroll", (ev) => {
    const tgt = ev && ev.target;
    const envPop = $("tp-env-row-menu");
    if (envPop && !envPop.hidden && (!tgt || tgt === document || (typeof envPop.contains === "function" && !envPop.contains(tgt)))) {
      envPop.hidden = true;
      tpEnvPopoverAnchorBtn = null;
    }
    const pvPop = $("tp-pyver-row-menu");
    if (pvPop && !pvPop.hidden && (!tgt || tgt === document || (typeof pvPop.contains === "function" && !pvPop.contains(tgt)))) {
      pvPop.hidden = true;
      tpPyVerPopoverAnchorBtn = null;
    }
  }, { capture: true, passive: true });
  if (typeof document !== "undefined" && typeof document.querySelectorAll === "function") {
    const shell = $("app-shell");
    if (shell) {
      for (const trappedId of ["tp-day-modal", "tp-hour-modal", "tp-collab-modal", "tp-create-task-modal", "tp-user-modal", "tp-login-modal"]) {
        const node = $(trappedId);
        if (node && node.parentElement && node.parentElement !== shell) {
          shell.appendChild(node);
        }
      }
    }
    document.querySelectorAll(".tp-modal-backdrop").forEach((m) => {
      if (m.id === "tp-day-modal" || m.id === "tp-hour-modal" || m.id === "tp-confirm-modal") return;
      m.addEventListener("click", (ev) => {
        if (ev && ev.target === m) {
          if (m.id === "tp-env-shell-modal" && typeof closeTpEnvShellModal === "function") {
            closeTpEnvShellModal();
          } else if (m.id === "tp-wf-webhook-modal" && typeof closeTpWfWebhookModal === "function") {
            closeTpWfWebhookModal();
          } else {
            if (m.id === "tp-user-modal") tpUserModalOpenSeq += 1;
            if (m.id === "tp-pip-modal") tpPkgLoadSeq += 1;
            m.hidden = true;
          }
          if (m.id === "sp-pyver-drawer") {
            if ($("tp-pyver-row-menu")) $("tp-pyver-row-menu").hidden = true;
            tpPyVerPopoverAnchorBtn = null;
          }
        }
      });
    });
  }
}

const TP_NAV_I18N = {
  dashboard: ["总览", "Overview"],
  runs: ["任务", "Tasks"],
  projects: ["项目", "Projects"],
  environments: ["环境", "Envs"],
  templates: ["Python版本", "Python"],
  workers: ["节点", "Nodes"],
  access: ["权限与审计", "Security"],
  logs: ["系统日志", "Logs"],
  schedules: ["流程", "Flows"],
  metrics: ["采集指标", "Metrics"],
  files: ["持久化文件", "Files"],
  alerts: ["告警与通知", "Alerts"],
  settings: ["系统维护", "System"],
  audit: ["操作审计", "Audit"],
  chat: ["AI 副驾驶", "AI Copilot"],
};

const TP_SUBCOPY_EN = {
  dashboard: "Live monitoring of distributed nodes, task pulse, crawl metrics, and host health.",
  projects: "Manage spider projects & source bundles: ZIP upload, Git sync, paths, tags, and Web IDE.",
  runs: "Manage and monitor your crawl tasks.",
  schedules: "Orchestrate script execution graphs with sequential and parallel steps.",
  environments: "Detect Python, Conda, and Node.js runtimes, executables, versions, and packages across nodes.",
  files: "Manage persistent assets: crawl seeds/inputs, run output archives, and published project bundles.",
  logs: "Inspect live task logs across nodes with severity filters, retention, and export.",
  workers: "Manage distributed worker nodes and inspect online status & quick deployment commands.",
  metrics: "Aggregate requests, items, and byte throughput from live runs and structured events.",
  alerts: "Configure task failure and node offline rules with Feishu / DingTalk / WeCom webhooks.",
  templates: "Manage installed Python interpreters and default runtime baselines across workers.",
  access: "Role-based access control (RBAC) and immutable platform audit stream.",
  audit: "Immutable audit trail for node dispatch, env changes, secrets, and RBAC.",
  settings: "Manage account credentials, global env vars, storage capacity, mTLS certs, and snapshots.",
  chat: "Connect DeepSeek or OpenAI-compatible models with live cluster diagnostics.",
};

function applyTpLanguageLabels() {
  const isEn = tpUiLang === "en";
  if (typeof document !== "undefined" && document.documentElement) {
    document.documentElement.lang = isEn ? "en" : "zh-CN";
  }
  const setI18nText = (el, enText, fallbackZh = "") => {
    if (!el) return;
    if (el.dataset) {
      if (!el.dataset.spZh) el.dataset.spZh = (el.textContent || "").trim() || fallbackZh;
      el.textContent = isEn ? enText : (el.dataset.spZh || fallbackZh);
    } else {
      if (!el._spZh) el._spZh = (el.textContent || "").trim() || fallbackZh;
      el.textContent = isEn ? enText : (el._spZh || fallbackZh);
    }
  };
  const tabLabels = isEn
    ? [["tp-tab-overview", "Overview"], ["tp-tab-tasks", "Tasks"], ["tp-tab-nodes", "Nodes"], ["tp-tab-perf", "Metrics & Perf"], ["tp-tab-charts", "Charts"]]
    : [["tp-tab-overview", "集群概览"], ["tp-tab-tasks", "任务监控"], ["tp-tab-nodes", "工作节点"], ["tp-tab-perf", "采集指标与性能"], ["tp-tab-charts", "详细图表"]];
  for (const [id, text] of tabLabels) {
    if ($(id)) $(id).textContent = text;
  }
  document.querySelectorAll(".nav-item").forEach((btn) => {
    if (btn.id === "tp-nav-settings-toggle") {
      const spans = btn.querySelectorAll("span");
      if (spans && spans.length >= 2) spans[1].textContent = isEn ? "System" : "系统";
      return;
    }
    if (btn.id === "tp-nav-sub-envvar") {
      const spans = btn.querySelectorAll("span");
      if (spans && spans.length >= 1) spans[spans.length - 1].textContent = isEn ? "Env Vars" : "全局变量";
      return;
    }
    if (btn.id === "sp-nav-sub-maint") {
      const spans = btn.querySelectorAll("span");
      if (spans && spans.length >= 1) spans[spans.length - 1].textContent = isEn ? "Maintenance" : "系统维护";
      return;
    }
    const p = btn.dataset.page;
    const pair = TP_NAV_I18N[p];
    if (!pair) return;
    const spans = btn.querySelectorAll("span");
    if (spans && spans.length >= 1) spans[spans.length - 1].textContent = isEn ? pair[1] : pair[0];
  });
  const dockPairs = [
    ["sp-dock-new-task", "新建任务", "New Task"],
    ["sp-dock-workflow", "流程画布", "Workflows"],
    ["sp-dock-shell", "环境终端", "Env Shell"],
    ["sp-dock-ai", "AI 副驾驶", "AI Copilot"],
    ["sp-dock-settings", "系统告警", "Alerts"],
  ];
  for (const [id, zh, en] of dockPairs) {
    const b = $(id);
    if (!b || typeof b.querySelectorAll !== "function") continue;
    const spans = b.querySelectorAll("span");
    if (spans && spans.length >= 2) spans[spans.length - 1].textContent = isEn ? en : zh;
  }
  if ($("sp-subnav-tasks-list")) $("sp-subnav-tasks-list").textContent = isEn ? "Tasks" : "任务列表";
  if ($("sp-subnav-workflows")) $("sp-subnav-workflows").textContent = isEn ? "Workflows" : "流程编排";
  const govSubI18n = {
    alerts: ["告警与通知", "Alerts"],
    envvar: ["全局变量", "Env Vars"],
    access: ["权限与审计", "Access & Audit"],
    maintenance: ["系统维护", "Maintenance"],
  };
  if ($("sp-gov-subnav") && typeof $("sp-gov-subnav").querySelectorAll === "function") {
    $("sp-gov-subnav").querySelectorAll(".sp-subnav-pill").forEach((pillBtn) => {
      const key = pillBtn.dataset && (pillBtn.dataset.spGov || pillBtn.dataset.spTarget || pillBtn.dataset.spSettings);
      if (key && govSubI18n[key]) pillBtn.textContent = isEn ? govSubI18n[key][1] : govSubI18n[key][0];
    });
  }
  if ($("sp-alerts-subtab-rules")) $("sp-alerts-subtab-rules").textContent = isEn ? "Alert Policies & History" : "⚡ 告警策略与记录";
  if ($("sp-alerts-subtab-bots")) $("sp-alerts-subtab-bots").textContent = isEn ? "Bot & Email Channels" : "🤖 群机器人通知";
  if ($("sp-sec-subtab-users")) $("sp-sec-subtab-users").textContent = isEn ? "Users & Roles" : "👥 用户与角色";
  if ($("sp-sec-subtab-audit")) $("sp-sec-subtab-audit").textContent = isEn ? "Audit Logs" : "🛡️ 操作审计";
  const userMenuI18n = [
    ["tp-menu-profile", "个人资料与修改密码", "Profile & Password"],
    ["tp-menu-switch-user", "切换账号登录", "Switch Account"],
    ["tp-menu-logout", "退出登录", "Sign Out"],
  ];
  for (const [id, zh, en] of userMenuI18n) {
    const btn = $(id);
    if (!btn) continue;
    const sp = typeof btn.querySelector === "function" ? btn.querySelector("span") : null;
    if (sp) sp.textContent = isEn ? en : zh;
    else btn.textContent = isEn ? en : zh;
  }
  const crumbEl = typeof document !== "undefined" && typeof document.querySelector === "function" ? document.querySelector(".topbar .crumb") : null;
  if (crumbEl) crumbEl.textContent = isEn ? "Workspace" : "工作台";
  if ($("global-command-input")) {
    $("global-command-input").placeholder = isEn ? "Search…  ⌘K" : "搜索…  ⌘K";
  }
  const groups = document.querySelectorAll(".nav-group");
  const groupPairs = [["通用", "General"], ["编排与监控", "Orchestration"], ["其他", "System"]];
  groups.forEach((g, idx) => {
    if (groupPairs[idx]) g.textContent = isEn ? groupPairs[idx][1] : groupPairs[idx][0];
  });
  const curPair = TP_NAV_I18N[currentPage];
  const zhTitle = (IS_REAL_BROWSER ? TP_REAL_PAGE_TITLES[currentPage] : null) || PAGE_TITLES[currentPage] || (curPair ? curPair[0] : "爬虫任务管理系统");
  if ($("page-title")) {
    if (currentPage === "settings" && spActiveSettingsSub === "envvar") {
      $("page-title").textContent = isEn ? "Global Env Vars" : "全局变量与密钥";
    } else if (currentPage === "settings" && spActiveSettingsSub === "maintenance") {
      $("page-title").textContent = isEn ? "System Maintenance" : "系统维护";
    } else {
      $("page-title").textContent = isEn ? (curPair ? curPair[1] : zhTitle) : zhTitle;
    }
  }
  const pageNodes = typeof document !== "undefined" && typeof document.querySelectorAll === "function"
    ? [...document.querySelectorAll(".page[data-view]")]
    : [];
  if (pageNodes.length) {
    pageNodes.forEach((pageNode) => {
      const view = pageNode.dataset && pageNode.dataset.view;
      const pair = view && TP_NAV_I18N[view];
      if (pair && typeof pageNode.querySelector === "function") {
        const h2 = pageNode.querySelector(".page-heading h2");
        if (h2) {
          const enH2 = (view === "settings" && spActiveSettingsSub === "envvar")
            ? "Global Env Vars"
            : ((view === "settings" && spActiveSettingsSub === "maintenance") ? "System Maintenance" : pair[1]);
          setI18nText(h2, enH2, h2.textContent);
        }
        const sub = pageNode.querySelector(".page-heading .subcopy");
        if (sub && TP_SUBCOPY_EN[view]) {
          const enSub = (view === "settings" && spActiveSettingsSub === "envvar")
            ? "Centrally maintain masked global API keys, proxy settings, and environment variables across nodes."
            : ((view === "settings" && spActiveSettingsSub === "maintenance")
              ? "Manage historical log display retention, LocalFS storage watermark, and master upgrades."
              : TP_SUBCOPY_EN[view]);
          setI18nText(sub, enSub, sub.textContent);
        }
      }
    });
  } else if (curPair && typeof document !== "undefined" && typeof document.querySelector === "function") {
    const activeH2 = document.querySelector(`.page[data-view="${currentPage}"] .page-heading h2`);
    if (activeH2) setI18nText(activeH2, curPair[1], activeH2.textContent);
    const activeSub = document.querySelector(`.page[data-view="${currentPage}"] .page-heading .subcopy`);
    if (activeSub && TP_SUBCOPY_EN[currentPage]) setI18nText(activeSub, TP_SUBCOPY_EN[currentPage], activeSub.textContent);
  }
  setI18nText($("tp-open-create-task-btn"), "+ Create Task", "创建任务 +");
  setI18nText($("tp-open-add-user-btn"), "👤+ Add User", "👤+ 添加用户");
}

/* --- Graphical Workflow DAG Flow Preview --- */
function renderTpDagFlowPreview() {
  const canvas = $("tp-dag-flow-preview");
  if (!canvas || !IS_REAL_BROWSER) return;
  canvas.textContent = "";
  const track = document.createElement("div");
  track.className = "tp-dag-track";
  tpWfStepsState.forEach((step, idx) => {
    const node = document.createElement("div");
    node.className = "tp-dag-node-card";
    const top = document.createElement("div");
    top.className = "tp-dag-node-top";
    const sIdx = document.createElement("span");
    sIdx.className = "tp-dag-step-idx";
    sIdx.textContent = "STEP " + (idx + 1);
    const wChip = document.createElement("span");
    wChip.className = "tp-dag-worker-chip";
    wChip.textContent = "☍ " + (step.workerId || getDefaultWorkerId());
    top.appendChild(sIdx);
    top.appendChild(wChip);
    const title = document.createElement("strong");
    title.textContent = step.name || ("step" + (idx + 1));
    const tpl = document.createElement("span");
    tpl.className = "tp-dag-tpl-label";
    tpl.textContent = step.templateId || "选择模板…";
    node.appendChild(top);
    node.appendChild(title);
    node.appendChild(tpl);
    track.appendChild(node);
    if (idx < tpWfStepsState.length - 1) {
      const arrow = document.createElement("span");
      arrow.className = "tp-dag-arrow";
      arrow.textContent = "──▶";
      track.appendChild(arrow);
    }
  });
  canvas.appendChild(track);
}

/* --- Same-Screen Split Web IDE (/projects Tab 2) --- */
let tpIdeActiveFile = "";
function syncTpIdeProjects() {
  const sel = $("tp-ide-project");
  if (!sel || !IS_REAL_BROWSER) return;
  const cur = sel.value || ($("project-id") ? $("project-id").value.trim() : "");
  sel.textContent = "";
  for (const p of (cache.projects || [])) {
    const o = document.createElement("option");
    o.value = p.project_id;
    o.textContent = p.project_id + " (" + (p.versions || 0) + " 版本)";
    sel.appendChild(o);
  }
  if (cur && (cache.projects || []).some((p) => p.project_id === cur)) sel.value = cur;
  else if ((cache.projects || []).length) sel.value = cache.projects[0].project_id;
  if (sel.value && $("tp-ide-version") && !$("tp-ide-version").options.length) {
    loadTpIdeVersions(sel.value).catch(() => null);
  }
}

async function loadTpIdeVersions(projectId) {
  const vSel = $("tp-ide-version");
  if (!vSel || !projectId) return;
  const res = await request("/api/v1/projects/" + segment(projectId) + "/versions");
  const vers = res.versions || [];
  vSel.textContent = "";
  for (const v of vers) {
    const o = document.createElement("option");
    o.value = v.archive_sha256;
    o.textContent = short(v.archive_sha256, 16) + " · " + formatMasterTime(v.created_at);
    vSel.appendChild(o);
  }
  if (vers.length) {
    vSel.value = vers[0].archive_sha256;
    await loadTpIdeFileTree(projectId, vers[0].archive_sha256);
  }
}

async function loadTpIdeFileTree(projectId, sha256) {
  const tree = $("tp-ide-file-tree");
  const pid = projectId || ($("tp-ide-project") ? $("tp-ide-project").value : "");
  const sha = sha256 || ($("tp-ide-version") ? $("tp-ide-version").value : "");
  if (!tree || !pid || !sha) return;
  if ($("project-id")) $("project-id").value = pid;
  if ($("edit-base-sha")) $("edit-base-sha").value = sha;
  const listing = await request("/api/v1/projects/" + segment(pid) + "/versions/" + sha + "/files");
  const files = (listing.files || []).filter((f) => !/(^|\/)\./.test(f.path || "") && !/__pycache__|\.pyc$/.test(f.path || ""));
  if ($("tp-ide-tree-count")) $("tp-ide-tree-count").textContent = files.length + " 个文件";
  tree.textContent = "";
  if (!files.length) {
    emptyText(tree, "该版本归档为空");
    return;
  }
  for (const f of files) {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "tp-ide-file-item" + (tpIdeActiveFile === f.path ? " active" : "");
    const nameSpan = document.createElement("span");
    nameSpan.textContent = (f.path.endsWith(".py") ? "🐍 " : "📄 ") + f.path;
    const sizeSmall = document.createElement("small");
    sizeSmall.textContent = f.size + " B";
    btn.appendChild(nameSpan);
    btn.appendChild(sizeSmall);
    btn.addEventListener("click", async () => {
      tpIdeActiveFile = f.path;
      tree.querySelectorAll(".tp-ide-file-item").forEach((el) => el.classList.remove("active"));
      btn.classList.add("active");
      await loadTpIdeFileContent(pid, sha, f.path);
    });
    tree.appendChild(btn);
  }
  const preferred = files.find((f) => f.path === "main.py")
    || files.find((f) => f.path.endsWith(".py"))
    || files.find((f) => f.previewable)
    || files[0];
  if (preferred) {
    tpIdeActiveFile = preferred.path;
    const idx = files.indexOf(preferred);
    if (tree.children[idx]) tree.children[idx].classList.add("active");
    await loadTpIdeFileContent(pid, sha, preferred.path).catch(() => null);
  }
}

async function loadTpIdeFileContent(pid, sha, filePath) {
  const body = await request("/api/v1/projects/" + segment(pid) + "/versions/" + sha + "/file?path=" + encodeURIComponent(filePath));
  if ($("project-id")) $("project-id").value = pid;
  if ($("edit-base-sha")) $("edit-base-sha").value = sha;
  if ($("edit-file-path")) $("edit-file-path").value = filePath;
  if ($("edit-file-content")) $("edit-file-content").value = body.text || "";
  if ($("edit-version-status")) $("edit-version-status").textContent = "✅ 已加载 " + pid + " / " + filePath + " (" + body.size + " B)";
}

async function openProjectInTpIde(projectId) {
  if ($("tp-projects-cards-panel")) $("tp-projects-cards-panel").hidden = true;
  const ideHost = $("project-id")?.closest(".panel");
  if (ideHost) ideHost.hidden = false;
  syncTpIdeProjects();
  if ($("tp-ide-project")) $("tp-ide-project").value = projectId;
  if ($("project-id")) $("project-id").value = projectId;
  await loadTpIdeVersions(projectId);
  showToast("已打开项目「" + projectId + "」代码浏览与编辑");
}

if ($("tp-ide-project")) {
  $("tp-ide-project").addEventListener("change", () => {
    const pid = $("tp-ide-project").value;
    if (pid) loadTpIdeVersions(pid).catch((e) => fail(e, $("edit-version-status")));
  });
}
if ($("tp-ide-version")) {
  $("tp-ide-version").addEventListener("change", () => {
    loadTpIdeFileTree().catch((e) => fail(e, $("edit-version-status")));
  });
}
if ($("tp-ide-load-btn")) {
  $("tp-ide-load-btn").addEventListener("click", () => {
    const pid = $("tp-ide-project") ? $("tp-ide-project").value : "";
    if (pid) loadTpIdeVersions(pid).catch((e) => fail(e, $("edit-version-status")));
  });
}

/* --- Dual-Stack (Python pip + Node.js npm) Package Manager Modal --- */
let tpPipCurrentProfile = "";
let tpPkgEcosystem = "pip";
let tpPipPackagesCache = [];
let tpPkgLoadSeq = 0;

function renderTpPipLoadingRow() {
  const tbody = $("tp-pip-tbody");
  if (!tbody) return;
  tbody.textContent = "";
  const tr = document.createElement("tr");
  const td = document.createElement("td");
  td.colSpan = 6;
  td.className = "empty-state";
  td.textContent = "正在读取依赖包列表…";
  tr.appendChild(td);
  tbody.appendChild(tr);
}

async function openTpPipModal(profileId, initialEco = "pip") {
  tpPipCurrentProfile = profileId;
  tpPkgEcosystem = initialEco === "npm" ? "npm" : "pip";
  tpPipPackagesCache = [];
  if (tpPagerStates.pipPackages) tpPagerStates.pipPackages.page = 1;
  syncTpPkgModalTabs();
  if ($("tp-pip-modal-title")) $("tp-pip-modal-title").textContent = "📦 分布式环境依赖包管理 · " + profileId;
  if ($("tp-pip-status")) $("tp-pip-status").textContent = "正在读取依赖包列表…";
  renderTpPipLoadingRow();
  if ($("tp-pip-modal")) $("tp-pip-modal").hidden = false;
  await reloadTpPipPackages();
}

function syncTpPkgModalTabs() {
  const isNpm = tpPkgEcosystem === "npm";
  if ($("tp-pkg-tab-pip")) $("tp-pkg-tab-pip").classList.toggle("active", !isNpm);
  if ($("tp-pkg-tab-npm")) $("tp-pkg-tab-npm").classList.toggle("active", isNpm);
  if ($("tp-pip-spec-input")) {
    $("tp-pip-spec-input").placeholder = isNpm
      ? "输入 npm 包名或锁定版本，例如 axios@1.7.7 或 playwright@1.48.0"
      : "输入 pip 包名或锁定版本，例如 httpx==0.27.2 或 DrissionPage==4.1.0";
  }
}

async function reloadTpPipPackages() {
  if (!tpPipCurrentProfile) return;
  const seq = ++tpPkgLoadSeq;
  const reqProfile = tpPipCurrentProfile;
  const reqEco = tpPkgEcosystem;
  try {
    const ep = reqEco === "npm" ? "/npm-packages" : "/packages";
    const res = await request("/api/v1/environments/runtimes/" + segment(reqProfile) + ep);
    if (seq !== tpPkgLoadSeq || reqProfile !== tpPipCurrentProfile || reqEco !== tpPkgEcosystem) return;
    tpPipPackagesCache = res.packages || [];
    if ($("tp-pip-modal-sub")) {
      $("tp-pip-modal-sub").textContent = reqEco === "npm"
        ? ("节点 " + res.worker_id + " · Node.js " + (res.node_version || "20.x") + " · 路径 " + (res.node_path || "/usr/bin/node") + " · 共 " + tpPipPackagesCache.length + " 个 npm 包")
        : ("节点 " + res.worker_id + " · Python " + (res.python_version || "3.x") + " · 路径 " + (res.python_path || "/usr/bin/python3") + " · 共 " + tpPipPackagesCache.length + " 个 pip 包");
    }
    if ($("tp-pip-status")) $("tp-pip-status").textContent = "";
    renderTpPipTable();
  } catch (err) {
    if (seq === tpPkgLoadSeq) fail(err, $("tp-pip-status"));
  }
}

function renderTpPipTable() {
  const tbody = $("tp-pip-tbody");
  if (!tbody) return;
  tbody.textContent = "";
  const q = String($("tp-pip-filter-input") ? $("tp-pip-filter-input").value : "").trim().toLowerCase();
  const rows = tpPipPackagesCache.filter((p) => !q || p.name.toLowerCase().includes(q) || String(p.version || "").toLowerCase().includes(q));
  const pagerSt = tpPagerStates.pipPackages || (tpPagerStates.pipPackages = { page: 1, size: 10 });
  if (!rows.length) {
    pagerSt.page = 1;
    const tr = document.createElement("tr");
    const td = document.createElement("td");
    td.colSpan = 6;
    td.className = "empty-state";
    td.textContent = "未找到匹配的依赖包";
    tr.appendChild(td);
    tbody.appendChild(tr);
    if (typeof renderTpStandardPager === "function") {
      renderTpStandardPager("tp-pip-pager-bar", 0, pagerSt, renderTpPipTable);
    }
    return;
  }
  const pagedRows = typeof sliceByTpPager === "function" ? sliceByTpPager(rows, pagerSt) : rows;
  const rowProfile = tpPipCurrentProfile;
  const rowEco = tpPkgEcosystem;
  for (const pkg of pagedRows) {
    const tr = document.createElement("tr");
    const nameCode = document.createElement("code");
    nameCode.className = "tp-code-chip";
    nameCode.textContent = pkg.name;
    const verCode = document.createElement("code");
    verCode.textContent = pkg.version;
    const srcBadge = pill(pkg.source === "builtin" ? "基础内置" : ((pkg.source === "venv_sync" || pkg.source === "npm_ci") ? "锁文件同步" : (rowEco + " 安装")));
    const stBadge = pill(pkg.status === "SYNCED" ? "已下发同步" : "已登记就绪");
    const opCell = pkg.source === "builtin"
      ? "系统核心"
      : button("卸载", async () => {
          if (!rowProfile || rowProfile !== tpPipCurrentProfile || rowEco !== tpPkgEcosystem) return;
          let uRes = null;
          if (rowEco === "npm") {
            uRes = await post("/api/v1/environments/runtimes/" + segment(rowProfile) + "/npm-packages/delete", { package_name: pkg.name });
          } else {
            uRes = await post("/api/v1/environments/runtimes/" + segment(rowProfile) + "/packages/" + segment(pkg.name) + "/delete", {});
          }
          const modeTxt = uRes && uRes.execution_mode === "local_realtime" ? "（主控节点实时卸载）"
            : (uRes && uRes.execution_mode === "agent_realtime" ? "（远端节点实时卸载）" : "");
          showToast("已卸载依赖包 " + pkg.name + modeTxt);
          if (rowProfile === tpPipCurrentProfile && rowEco === tpPkgEcosystem) {
            await reloadTpPipPackages();
          }
          loadTpDistributedEnvs().catch(() => null);
        }, true, "danger-button");
    for (const c of [nameCode, verCode, srcBadge, stBadge, formatMasterTime(pkg.updated_at || ""), opCell]) {
      const td = document.createElement("td");
      if (c && typeof c === "object" && c.tagName) td.appendChild(c);
      else td.textContent = String(c);
      tr.appendChild(td);
    }
    tbody.appendChild(tr);
  }
  if (typeof renderTpStandardPager === "function") {
    renderTpStandardPager("tp-pip-pager-bar", rows.length, pagerSt, renderTpPipTable);
  }
}

if ($("tp-pip-close")) {
  $("tp-pip-close").addEventListener("click", () => { tpPkgLoadSeq += 1; if ($("tp-pip-modal")) $("tp-pip-modal").hidden = true; });
}
if ($("tp-pip-modal")) {
  $("tp-pip-modal").addEventListener("click", (ev) => {
    if (ev && ev.target === $("tp-pip-modal")) { tpPkgLoadSeq += 1; $("tp-pip-modal").hidden = true; }
  });
}
if ($("tp-pip-filter-input")) {
  $("tp-pip-filter-input").addEventListener("input", () => {
    tpPagerStates.pipPackages.page = 1;
    renderTpPipTable();
  });
}
if ($("tp-pkg-tab-pip")) {
  $("tp-pkg-tab-pip").addEventListener("click", () => {
    tpPkgEcosystem = "pip";
    tpPipPackagesCache = [];
    tpPagerStates.pipPackages.page = 1;
    syncTpPkgModalTabs();
    renderTpPipLoadingRow();
    reloadTpPipPackages();
  });
}
if ($("tp-pkg-tab-npm")) {
  $("tp-pkg-tab-npm").addEventListener("click", () => {
    tpPkgEcosystem = "npm";
    tpPipPackagesCache = [];
    tpPagerStates.pipPackages.page = 1;
    syncTpPkgModalTabs();
    renderTpPipLoadingRow();
    reloadTpPipPackages();
  });
}
if ($("tp-pip-install-btn")) {
  $("tp-pip-install-btn").addEventListener("click", async () => {
    const btn = $("tp-pip-install-btn");
    if (btn && btn.dataset && btn.dataset.busy) return;
    const spec = ($("tp-pip-spec-input") ? $("tp-pip-spec-input").value : "").trim();
    if (!spec) {
      fail(new Error(tpPkgEcosystem === "npm" ? "请输入 npm 包名或 包名@版本号，如 axios@1.7.7" : "请输入 pip 包名或 包名==版本号，如 httpx==0.27.2"), $("tp-pip-status"));
      return;
    }
    if (btn) {
      if (btn.dataset) btn.dataset.busy = "true";
      btn.disabled = true;
    }
    const reqProfile = tpPipCurrentProfile;
    const reqEco = tpPkgEcosystem;
    const reqSeq = ++tpPkgLoadSeq;
    try {
      clearError();
      if ($("tp-pip-status")) $("tp-pip-status").textContent = "正在登记并同步 " + reqEco + " 依赖包…";
      const ep = reqEco === "npm" ? "/npm-packages" : "/packages";
      const res = await post("/api/v1/environments/runtimes/" + segment(reqProfile) + ep, { package_spec: spec });
      const syncNote = res.execution_mode === "local_realtime"
        ? " · 已在主控节点真实安装"
        : (res.execution_mode === "agent_realtime"
          ? " · 已在远端节点真实安装"
          : (res.sync_run_id ? (" · 已触发节点同步 Run " + short(res.sync_run_id, 10)) : " · 已写入环境账本"));
      if (reqSeq === tpPkgLoadSeq && reqProfile === tpPipCurrentProfile && reqEco === tpPkgEcosystem) {
        if ($("tp-pip-spec-input")) $("tp-pip-spec-input").value = "";
        tpPipPackagesCache = res.packages || [];
        renderTpPipTable();
        if ($("tp-pip-status")) $("tp-pip-status").textContent = "✅ 已安装依赖包 " + spec + syncNote;
      }
      showToast("已安装依赖包 " + spec + syncNote);
      loadTpDistributedEnvs().catch(() => null);
    } catch (err) {
      if (reqSeq === tpPkgLoadSeq && reqProfile === tpPipCurrentProfile && reqEco === tpPkgEcosystem) {
        fail(err, $("tp-pip-status"));
      } else {
        fail(err);
      }
    } finally {
      if (btn) {
        if (btn.dataset) delete btn.dataset.busy;
        updatePermissions();
      }
    }
  });
}

/* --- Slide-over Dark Terminal Log Drawer (/tasks) --- */
const TP_LOG_DRAWER_MAX_DOM_LINES = 1500;
const TP_LOG_DRAWER_BACKTRACK_MAX_DOM_LINES = 12000;
const TP_LOG_DRAWER_MAX_MEMORY_LINES = 20000;
let tpDrawerOpenSeq = 0;
let tpDrawerState = {
  runId: "", attemptId: "", stream: "STDOUT", title: "", plainText: "",
  metaLines: [], logLines: [], rawRecords: [], rawByteSize: 0,
  decoder: null, pendingCr: false, trailingIncomplete: false, flushedTerminal: false,
  domRendered: false, domMetaCount: 0,
  after: -1, firstSeq: null, hasEarlier: false,
  hasMore: false, chunks: 0, state: "", hasStderr: false, autoSwitchedStderr: false,
  openSeq: 0, inFlight: false, domLineCap: TP_LOG_DRAWER_MAX_DOM_LINES, preferHeadWindow: false,
};
let tpLogPollTimer = null;

function _syncTpDrawerPlainText() {
  const combined = [];
  if (Array.isArray(tpDrawerState.metaLines) && tpDrawerState.metaLines.length) {
    for (const ln of tpDrawerState.metaLines) combined.push(ln);
  }
  if (Array.isArray(tpDrawerState.logLines) && tpDrawerState.logLines.length) {
    for (const ln of tpDrawerState.logLines) combined.push(ln);
  }
  tpDrawerState.plainText = combined.join("\n");
}

function _isTpLogErrorLine(ln) {
  const s = String(ln || "");
  if (/^\s*\[META\]/i.test(s)) return false;
  const scrubbed = s.replace(/\b[A-Za-z0-9_.-]*(?:error|errors|fail|failed|failures)\s*=\s*\S+/gi, "");
  if (/\[(?:ERROR|CRITICAL|FATAL|ERR)\]/i.test(scrubbed)) return true;
  if (/\|\s*(?:ERROR|CRITICAL|FATAL)\s*\|/i.test(scrubbed)) return true;
  if (/\b(?:TRACEBACK|CRITICAL|FATAL|EXCEPTION)\b/i.test(scrubbed)) return true;
  if (/\bERROR\b/i.test(scrubbed) && !/\[INFO\]|\|\s*INFO\s*\|/i.test(scrubbed)) return true;
  if (/^\s*(?:[A-Za-z_][A-Za-z0-9_.]*(?:Error|Exception)):/.test(scrubbed)) return true;
  return false;
}

function _isTpLogWarnLine(ln) {
  const s = String(ln || "");
  return /\[(?:WARN|WARNING)\]|\|\s*(?:WARN|WARNING)\s*\||\bWARNING\b/i.test(s);
}

function _classifyTpLogLine(ln) {
  const s = String(ln || "");
  let cls = "tp-log-line";
  if (s.startsWith("[META]")) return cls + " tp-log-line-meta";
  if (_isTpLogErrorLine(s)) return cls + " tp-log-line-err";
  if (_isTpLogWarnLine(s)) return cls + " tp-log-line-warn";
  if (s.startsWith("[INFO]")) return cls + " tp-log-line-meta";
  if (/\[INFO\]|\|\s*INFO\s*\|/i.test(s)) return cls;
  if (/\b(?:SUCCEEDED|COMPLETED)\b/i.test(s)) return cls + " tp-log-line-ok";
  return cls;
}

function _syncTpLogScrollBottomBtn() {
  const btn = $("tp-log-scroll-bottom-btn");
  const out = $("tp-log-drawer-output");
  if (!btn || !out) return;
  const hasOverflow = typeof out.scrollHeight === "number" && typeof out.clientHeight === "number"
    && out.scrollHeight > out.clientHeight + 80;
  const nearBottom = !hasOverflow || (out.scrollHeight - (out.scrollTop || 0) - out.clientHeight) < 80;
  btn.hidden = nearBottom;
}

const TP_LOG_DRAWER_MAX_RAW_BYTES = 8 * 1024 * 1024;
function _applyTpDrawerRecords(records, direction, terminal) {
  // Keep complete raw records for the visible window: a UTF-8 character,
  // CRLF, or text line can straddle a poll *or* a reverse-page boundary.
  // Validate the whole response before changing either data or its cursor.
  const batch = records.map((r) => {
    const data = Uint8Array.from(atob(r.data_base64), (c) => c.charCodeAt(0));
    return { seq: r.seq, data };
  });
  let batchBytes = 0;
  for (const r of batch) batchBytes += r.data.length;

  const prevBuf = Array.isArray(tpDrawerState.rawRecords) ? tpDrawerState.rawRecords : [];
  const prevBytes = typeof tpDrawerState.rawByteSize === "number"
    ? tpDrawerState.rawByteSize
    : prevBuf.reduce((n, r) => n + r.data.length, 0);

  const canIncremental = direction === "newer"
    && prevBuf.length > 0
    && tpDrawerState.decoder
    && (!tpDrawerState.flushedTerminal || batch.length === 0)
    && (prevBytes + batchBytes <= TP_LOG_DRAWER_MAX_RAW_BYTES);

  if (canIncremental) {
    if (batch.length === 0 && (!terminal || tpDrawerState.flushedTerminal)) {
      return { mode: "noop", changed: false, patchedLast: false, patchedText: "", addedLines: [] };
    }
    for (const r of batch) prevBuf.push(r);
    tpDrawerState.rawRecords = prevBuf;
    tpDrawerState.rawByteSize = prevBytes + batchBytes;
    if (prevBuf.length) {
      tpDrawerState.firstSeq = prevBuf[0].seq;
      tpDrawerState.after = prevBuf[prevBuf.length - 1].seq;
    }
    let piece = "";
    for (const r of batch) piece += tpDrawerState.decoder.decode(r.data, { stream: true });
    if (terminal && !tpDrawerState.flushedTerminal) {
      piece += tpDrawerState.decoder.decode();
      tpDrawerState.flushedTerminal = true;
    }
    if (tpDrawerState.pendingCr) {
      if (piece.startsWith("\n")) {
        tpDrawerState.pendingCr = false;
        if (!tpDrawerState.trailingIncomplete) {
          if (!Array.isArray(tpDrawerState.logLines)) tpDrawerState.logLines = [];
          tpDrawerState.logLines.push("");
        } else {
          tpDrawerState.trailingIncomplete = false;
        }
        piece = piece.slice(1);
      } else if (piece.length > 0 || terminal) {
        piece = "\r" + piece;
        tpDrawerState.pendingCr = false;
      }
    }
    if (!terminal && piece.endsWith("\r")) {
      piece = piece.slice(0, -1);
      tpDrawerState.pendingCr = true;
    }
    if (!piece.length) {
      return { mode: "noop", changed: false, patchedLast: false, patchedText: "", addedLines: [] };
    }
    const endedWithNewline = piece.endsWith("\n");
    const parts = piece.split(/\r?\n/);
    if (endedWithNewline) parts.pop();
    const lines = Array.isArray(tpDrawerState.logLines) ? tpDrawerState.logLines : [];
    let patchedLast = false;
    let patchedText = "";
    const addedLines = [];
    if (parts.length) {
      if (tpDrawerState.trailingIncomplete && lines.length > 0) {
        if (parts[0].length > 0) {
          lines[lines.length - 1] += parts[0];
          patchedLast = true;
          patchedText = lines[lines.length - 1];
        }
        for (let i = 1; i < parts.length; i += 1) {
          lines.push(parts[i]);
          addedLines.push(parts[i]);
        }
      } else {
        for (let i = 0; i < parts.length; i += 1) {
          lines.push(parts[i]);
          addedLines.push(parts[i]);
        }
      }
    }
    tpDrawerState.trailingIncomplete = !endedWithNewline;
    if (lines.length > TP_LOG_DRAWER_MAX_MEMORY_LINES) {
      tpDrawerState.logLines = lines.slice(-TP_LOG_DRAWER_MAX_MEMORY_LINES);
      return { mode: "rebuild", changed: true, patchedLast: false, patchedText: "", addedLines: [] };
    }
    tpDrawerState.logLines = lines;
    return {
      mode: "append",
      changed: Boolean(patchedLast || addedLines.length),
      patchedLast,
      patchedText,
      addedLines,
    };
  }

  let buf = direction === "reset" ? [] : prevBuf.slice();
  if (direction === "earlier") buf = batch.concat(buf);
  else buf = buf.concat(batch);
  let size = buf.reduce((n, r) => n + r.data.length, 0);
  let removed = false;
  while (size > TP_LOG_DRAWER_MAX_RAW_BYTES && buf.length > 1) {
    const r = direction === "earlier" ? buf.pop() : buf.shift();
    size -= r.data.length;
    removed = true;
  }
  const decoder = new TextDecoder("utf-8", { fatal: false });
  const willFlush = Boolean(terminal && !(removed && direction === "earlier"));
  let text = buf.map((r) => decoder.decode(r.data, { stream: true })).join("")
    + (willFlush ? decoder.decode() : "");
  let pendingCr = false;
  if (!willFlush && text.endsWith("\r")) {
    text = text.slice(0, -1);
    pendingCr = true;
  }
  const endedWithNewline = text.length === 0 || text.endsWith("\n");
  let lines = text.split(/\r?\n/);
  if (lines[lines.length - 1] === "") lines.pop();
  if (lines.length > TP_LOG_DRAWER_MAX_MEMORY_LINES) {
    lines = direction === "earlier" ? lines.slice(0, TP_LOG_DRAWER_MAX_MEMORY_LINES) : lines.slice(-TP_LOG_DRAWER_MAX_MEMORY_LINES);
  }
  tpDrawerState.rawRecords = buf;
  tpDrawerState.rawByteSize = size;
  tpDrawerState.decoder = decoder;
  tpDrawerState.pendingCr = pendingCr;
  tpDrawerState.trailingIncomplete = buf.length > 0 && !endedWithNewline;
  tpDrawerState.flushedTerminal = willFlush;
  if (buf.length) {
    tpDrawerState.firstSeq = buf[0].seq;
    tpDrawerState.after = buf[buf.length - 1].seq;
    if (removed && direction === "earlier") tpDrawerState.hasMore = true;
    else if (removed) tpDrawerState.hasEarlier = true;
  }
  tpDrawerState.logLines = lines;
  return { mode: "rebuild", changed: true, patchedLast: false, patchedText: "", addedLines: [] };
}

function stopTpLogDrawerPoll() {
  if (tpLogPollTimer) { clearInterval(tpLogPollTimer); tpLogPollTimer = null; }
}

function closeTpLogDrawer() {
  tpDrawerOpenSeq += 1;
  tpDrawerState.openSeq = tpDrawerOpenSeq;
  tpDrawerState.inFlight = false;
  stopTpLogDrawerPoll();
  if ($("tp-log-auto-poll")) $("tp-log-auto-poll").checked = false;
  if ($("tp-log-drawer-backdrop")) $("tp-log-drawer-backdrop").hidden = true;
}

function startTpLogDrawerPoll() {
  stopTpLogDrawerPoll();
  if (!$("tp-log-auto-poll") || !$("tp-log-auto-poll").checked) return;
  tpLogPollTimer = setInterval(() => {
    if ($("tp-log-drawer-backdrop") && !$("tp-log-drawer-backdrop").hidden) {
      if (!tpDrawerState.inFlight) {
        refreshTpLogDrawer({ incremental: true }).catch(() => null);
      }
    } else {
      stopTpLogDrawerPoll();
    }
  }, 2500);
}

function decodeB64Utf8(b64) {
  try {
    const bin = atob(b64);
    const bytes = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i += 1) bytes[i] = bin.charCodeAt(i);
    return new TextDecoder("utf-8", { fatal: false }).decode(bytes);
  } catch (_) {
    return "";
  }
}

function updateTpLogDrawerFooter() {
  const moreBtn = $("tp-log-drawer-more");
  const cntEl = $("tp-log-drawer-count");
  const totalLines = Array.isArray(tpDrawerState.logLines) ? tpDrawerState.logLines.length : 0;
  const canLoadNewer = Boolean(tpDrawerState.hasMore);
  const canLoadEarlier = !canLoadNewer && Boolean(tpDrawerState.hasEarlier && tpDrawerState.firstSeq !== null && tpDrawerState.firstSeq > 0);
  if (moreBtn) {
    moreBtn.hidden = !(canLoadNewer || canLoadEarlier);
    if (canLoadNewer) moreBtn.textContent = "⬇ 加载后续日志";
    else if (canLoadEarlier) moreBtn.textContent = "⬆ 加载更早日志";
  }
  if (cntEl) {
    let suffix = "（已加载完整日志）";
    if (canLoadNewer) suffix = "（还有后续日志，可点击右侧加载）";
    else if (canLoadEarlier) suffix = "（当前为最新尾部，可点击右侧回溯更早日志）";
    cntEl.textContent = "流: " + tpDrawerState.stream
      + " · 已加载 " + tpDrawerState.chunks + " 块 / " + totalLines + " 行"
      + suffix;
  }
  const errTab = $("tp-log-stream-stderr");
  if (errTab) {
    errTab.classList.toggle("tp-term-tab-has-err", Boolean(tpDrawerState.hasStderr));
    errTab.textContent = tpDrawerState.hasStderr ? "STDERR ●" : "STDERR";
  }
}

async function openTpLogDrawer(runId, taskLabel) {
  stopTpLogDrawerPoll();
  const seq = ++tpDrawerOpenSeq;
  tpDrawerState = {
    runId, attemptId: "", stream: "STDOUT", title: taskLabel || short(runId, 12), plainText: "",
    metaLines: [], logLines: [], rawRecords: [], rawByteSize: 0,
    decoder: null, pendingCr: false, trailingIncomplete: false, flushedTerminal: false,
    domRendered: false, domMetaCount: 0,
    after: -1, firstSeq: null, hasEarlier: false,
    hasMore: false, chunks: 0, state: "", hasStderr: false, autoSwitchedStderr: false,
    openSeq: seq, inFlight: false, domLineCap: TP_LOG_DRAWER_MAX_DOM_LINES, preferHeadWindow: false,
  };
  if ($("tp-log-filter-q")) $("tp-log-filter-q").value = "";
  if ($("tp-log-level-filter")) $("tp-log-level-filter").value = "";
  if ($("tp-log-scroll-bottom-btn")) $("tp-log-scroll-bottom-btn").hidden = true;
  if ($("tp-log-drawer-title")) $("tp-log-drawer-title").textContent = "🖥 终端运行日志 · " + tpDrawerState.title;
  if ($("tp-log-drawer-meta")) $("tp-log-drawer-meta").textContent = "正在加载执行摘要…";
  if ($("tp-log-drawer-output")) $("tp-log-drawer-output").textContent = "[INFO] 正在拉取最新终端日志…";
  if ($("tp-log-drawer-count")) $("tp-log-drawer-count").textContent = "正在连接日志流…";
  if ($("tp-log-drawer-more")) $("tp-log-drawer-more").hidden = true;
  if ($("tp-log-drawer-backdrop")) $("tp-log-drawer-backdrop").hidden = false;
  await refreshTpLogDrawer({ initialOpen: true, openSeq: seq });
}

async function fetchTpLogTail(runId, attId, stream, limit = 16) {
  const logRes = await request(
    "/api/v1/runs/" + segment(runId) + "/logs?attempt_id=" + segment(attId)
    + "&stream=" + stream + "&after=-1&tail=true&limit=" + limit
  );
  const recs = logRes.records || [];
  const nextAfter = typeof logRes.next_after === "number"
    ? logRes.next_after
    : (recs.length && typeof recs[recs.length - 1].seq === "number" ? recs[recs.length - 1].seq : -1);
  const firstSeq = typeof logRes.first_seq === "number"
    ? logRes.first_seq
    : (recs.length && typeof recs[0].seq === "number" ? recs[0].seq : null);
  const hasEarlier = typeof logRes.has_earlier === "boolean"
    ? logRes.has_earlier
    : Boolean(firstSeq !== null && firstSeq > 0);
  return { records: recs, nextAfter, firstSeq, hasEarlier, hasMore: Boolean(logRes.has_more) };
}

async function fetchTpLogBefore(runId, attId, stream, beforeSeq, maxPages = 3) {
  let cursor = beforeSeq;
  const pageChunks = [];
  let hasEarlier = false;
  for (let p = 0; p < maxPages; p += 1) {
    if (cursor === null || cursor <= 0) {
      hasEarlier = false;
      break;
    }
    const logRes = await request(
      "/api/v1/runs/" + segment(runId) + "/logs?attempt_id=" + segment(attId)
      + "&stream=" + stream + "&after=-1&before=" + cursor + "&limit=16"
    );
    const recs = logRes.records || [];
    if (!recs.length) {
      hasEarlier = false;
      break;
    }
    pageChunks.unshift(recs);
    const firstSeq = typeof logRes.first_seq === "number"
      ? logRes.first_seq
      : (typeof recs[0].seq === "number" ? recs[0].seq : 0);
    cursor = firstSeq;
    hasEarlier = typeof logRes.has_earlier === "boolean" ? logRes.has_earlier : (recs.length >= 16 && firstSeq > 0);
    if (!hasEarlier) break;
  }
  const records = [];
  for (const ch of pageChunks) {
    for (const r of ch) records.push(r);
  }
  return { records, firstSeq: cursor, hasEarlier };
}

async function fetchTpLogPages(runId, attId, stream, startAfter, maxPages = 2) {
  let cursor = startAfter;
  let allRecs = [];
  let hasMore = false;
  for (let p = 0; p < maxPages; p += 1) {
    const logRes = await request(
      "/api/v1/runs/" + segment(runId) + "/logs?attempt_id=" + segment(attId)
      + "&stream=" + stream + "&after=" + cursor + "&limit=16"
    );
    const recs = logRes.records || [];
    allRecs = allRecs.concat(recs);
    if (typeof logRes.next_after === "number" && logRes.next_after > cursor) {
      cursor = logRes.next_after;
    } else if (recs.length) {
      const lastSeq = recs[recs.length - 1].seq;
      if (typeof lastSeq === "number" && lastSeq > cursor) cursor = lastSeq;
    }
    if (typeof logRes.has_more === "boolean") {
      hasMore = logRes.has_more;
    } else {
      hasMore = recs.length >= 16;
    }
    if (!hasMore || !recs.length) {
      break;
    }
  }
  return { records: allRecs, nextAfter: cursor, hasMore };
}

async function refreshTpLogDrawer(opts = {}) {
  if (!tpDrawerState.runId) return;
  const out = $("tp-log-drawer-output");
  if (!out) return;
  let incremental = Boolean(opts && opts.incremental && tpDrawerState.attemptId);
  const initialOpen = Boolean(opts && opts.initialOpen);
  if (incremental && tpDrawerState.inFlight) return;
  const reqSeq = (opts && opts.openSeq) || tpDrawerState.openSeq;
  for (const [id, st] of [["tp-log-stream-stdout", "STDOUT"], ["tp-log-stream-stderr", "STDERR"], ["tp-log-stream-event", "EVENT"]]) {
    if ($(id)) $(id).classList.toggle("active", tpDrawerState.stream === st);
  }
  const prevScrollTop = typeof out.scrollTop === "number" ? out.scrollTop : 0;
  const wasNearBottom = !out.scrollHeight || (out.scrollHeight - prevScrollTop - (out.clientHeight || 0)) < 80;
  tpDrawerState.inFlight = true;
  let applyRes = { mode: "rebuild", changed: true, patchedLast: false, patchedText: "", addedLines: [] };
  try {
    const detail = await request("/api/v1/runs/" + segment(tpDrawerState.runId));
    if (reqSeq !== tpDrawerState.openSeq) return;
    const attId = detail.attempt_id || detail.current_attempt_id || ((detail.attempts || [])[0] && detail.attempts[0].attempt_id) || "";
    if (attId !== tpDrawerState.attemptId) incremental = false;
    tpDrawerState.attemptId = attId;
    tpDrawerState.state = detail.state || "";
    const isActive = ACTIVE_STATES.has(tpDrawerState.state);
    const isFailed = ["FAILED", "TIMED_OUT", "LOST"].includes(tpDrawerState.state);
    if ($("tp-log-drawer-meta")) {
      const dt = detail.telemetry || null;
      const parts = [
        "Run " + short(detail.run_id, 12),
        "节点 " + (detail.worker_id || "-"),
        "状态 " + (detail.state || "-"),
      ];
      if (dt && dt.progress_total > 0) {
        parts.push("进度 " + dt.progress_current + "/" + dt.progress_total + " (" + dt.progress_pct + "%)");
      }
      if (dt && ((dt.requests_succeeded || 0) + (dt.requests_failed || 0) + (dt.items_succeeded || 0) + (dt.items_failed || 0) > 0)) {
        const dReqTot = (dt.requests_succeeded || 0) + (dt.requests_failed || 0);
        const dRateSrc = (dt.task_success_rate_pct !== null && dt.task_success_rate_pct !== undefined)
          ? dt.task_success_rate_pct
          : dt.route_success_rate_pct;
        const dRate = dRateSrc !== null && dRateSrc !== undefined
          ? dRateSrc
          : (dReqTot > 0 ? Number(((dt.requests_succeeded || 0) * 100 / dReqTot).toFixed(1)) : null);
        const dEmptyCnt = Number(dt.empty_results ?? dt.no_nonstop_routes ?? 0);
        const dTechCnt = Number(dt.technical_failures || 0);
        const dFailDetail = (dEmptyCnt > 0 || dTechCnt > 0)
          ? (" (" + (dEmptyCnt > 0 ? ("空结果" + dEmptyCnt + "/") : "") + "异常" + dTechCnt + ")")
          : "";
        parts.push(
          "成功 " + (dt.requests_succeeded || 0) + " / 失败 " + (dt.requests_failed || 0) + dFailDetail
          + (dRate !== null ? (" · 成功率 " + dRate + "%") : "")
          + " · 数据 " + (dt.items_succeeded || 0) + " · 入库 " + (dt.stored_succeeded || 0)
          + ((dt.requests_retried || 0) > 0 ? (" · 重试 " + dt.requests_retried) : "")
        );
      }
      parts.push(formatMasterTime(detail.created_at || ""));
      $("tp-log-drawer-meta").textContent = parts.join(" · ");
    }
    const baseMeta = "[META] run_id=" + detail.run_id + " worker=" + (detail.worker_id || "-") + " state=" + (detail.state || "-") + " project=" + (detail.project_version_id || "-");
    if (attId && initialOpen && tpDrawerState.stream === "STDOUT") {
      const [outPage, errProbe] = await Promise.all([
        fetchTpLogTail(detail.run_id, attId, "STDOUT", 16),
        request("/api/v1/runs/" + segment(detail.run_id) + "/logs?attempt_id=" + segment(attId) + "&stream=STDERR&after=-1&limit=1").catch(() => ({ records: [] })),
      ]);
      if (reqSeq !== tpDrawerState.openSeq) return;
      tpDrawerState.hasStderr = Boolean((errProbe.records || []).length > 0);
      if (isFailed && tpDrawerState.hasStderr && !outPage.records.length) {
        tpDrawerState.stream = "STDERR";
        tpDrawerState.autoSwitchedStderr = true;
        for (const [id, st] of [["tp-log-stream-stdout", "STDOUT"], ["tp-log-stream-stderr", "STDERR"], ["tp-log-stream-event", "EVENT"]]) {
          if ($(id)) $(id).classList.toggle("active", tpDrawerState.stream === st);
        }
        const errPage = await fetchTpLogTail(detail.run_id, attId, "STDERR", 16);
        if (reqSeq !== tpDrawerState.openSeq) return;
        tpDrawerState.metaLines = [baseMeta, "[WARN] 任务执行失败且 STDOUT 无输出，已自动切换至 STDERR 错误流："];
        tpDrawerState.after = errPage.nextAfter;
        tpDrawerState.firstSeq = errPage.firstSeq;
        tpDrawerState.hasEarlier = errPage.hasEarlier;
        tpDrawerState.hasMore = errPage.hasMore;
        tpDrawerState.chunks = errPage.records.length;
        _applyTpDrawerRecords(errPage.records, "reset", !isActive && !errPage.hasMore);
        _syncTpDrawerPlainText();
      } else {
        const metaLines = [baseMeta];
        if (isFailed && tpDrawerState.hasStderr) {
          metaLines.push("[WARN] 该任务存在 STDERR 错误输出，可点击上方「STDERR ●」查看完整异常堆栈。");
        }
        if (outPage.hasEarlier) {
          metaLines.push("[INFO] 日志量较大，已自动定位至最新尾部输出（点击底部「⬆ 加载更早日志」可回溯历史记录）。");
        }
        tpDrawerState.metaLines = metaLines;
        tpDrawerState.after = outPage.nextAfter;
        tpDrawerState.firstSeq = outPage.firstSeq;
        tpDrawerState.hasEarlier = outPage.hasEarlier;
        tpDrawerState.hasMore = outPage.hasMore;
        tpDrawerState.chunks = outPage.records.length;
        _applyTpDrawerRecords(outPage.records, "reset", !isActive && !outPage.hasMore);
        if (!outPage.records.length) tpDrawerState.logLines = ["[INFO] 当前 STDOUT 流暂无输出记录（可切换上方 STDOUT / STDERR / EVENT 查看）。"];
        _syncTpDrawerPlainText();
      }
    } else if (attId && incremental) {
      const page = await fetchTpLogPages(detail.run_id, attId, tpDrawerState.stream, tpDrawerState.after, 8);
      if (reqSeq !== tpDrawerState.openSeq) return;
      if (wasNearBottom && tpDrawerState.preferHeadWindow) {
        tpDrawerState.preferHeadWindow = false;
      }
      applyRes = { mode: "noop", changed: false, patchedLast: false, patchedText: "", addedLines: [] };
      if (page.records.length) {
        tpDrawerState.hasMore = page.hasMore;
        applyRes = _applyTpDrawerRecords(page.records, "newer", !isActive && !page.hasMore);
        tpDrawerState.chunks += page.records.length;
        _syncTpDrawerPlainText();
      } else {
        tpDrawerState.hasMore = page.hasMore;
        if (!isActive && !page.hasMore && tpDrawerState.rawRecords?.length && !tpDrawerState.flushedTerminal) {
          applyRes = _applyTpDrawerRecords([], "newer", true);
          if (applyRes.changed) _syncTpDrawerPlainText();
        }
      }
      if (!isActive && isFailed && !page.hasMore && tpDrawerState.stream === "STDOUT" && !tpDrawerState.hasStderr) {
        const errProbe = await request(
          "/api/v1/runs/" + segment(detail.run_id) + "/logs?attempt_id=" + segment(attId) + "&stream=STDERR&after=-1&limit=1"
        ).catch(() => ({ records: [] }));
        if (reqSeq !== tpDrawerState.openSeq) return;
        if ((errProbe.records || []).length > 0) {
          tpDrawerState.hasStderr = true;
          if (tpDrawerState.chunks === 0) {
            tpDrawerState.stream = "STDERR";
            tpDrawerState.autoSwitchedStderr = true;
            for (const [id, st] of [["tp-log-stream-stdout", "STDOUT"], ["tp-log-stream-stderr", "STDERR"], ["tp-log-stream-event", "EVENT"]]) {
              if ($(id)) $(id).classList.toggle("active", tpDrawerState.stream === st);
            }
            const errPage = await fetchTpLogTail(detail.run_id, attId, "STDERR", 16);
            if (reqSeq !== tpDrawerState.openSeq) return;
            tpDrawerState.metaLines = [baseMeta, "[WARN] 任务执行失败且 STDOUT 无输出，已自动切换至 STDERR 错误流："];
            tpDrawerState.after = errPage.nextAfter;
            tpDrawerState.firstSeq = errPage.firstSeq;
            tpDrawerState.hasEarlier = errPage.hasEarlier;
            tpDrawerState.hasMore = errPage.hasMore;
            tpDrawerState.chunks = errPage.records.length;
            applyRes = _applyTpDrawerRecords(errPage.records, "reset", true);
            _syncTpDrawerPlainText();
          } else {
            const warnLine = "[WARN] 该任务存在 STDERR 错误输出，可点击上方「STDERR ●」查看完整异常堆栈。";
            if (!tpDrawerState.metaLines.includes(warnLine)) {
              tpDrawerState.metaLines = [...tpDrawerState.metaLines, warnLine];
              _syncTpDrawerPlainText();
              applyRes = { mode: "rebuild", changed: true, patchedLast: false, patchedText: "", addedLines: [] };
            }
          }
        }
      }
      if (!isActive && !tpDrawerState.hasMore && $("tp-log-auto-poll") && $("tp-log-auto-poll").checked) {
        $("tp-log-auto-poll").checked = false;
        stopTpLogDrawerPoll();
      }
    } else {
      const metaLines = [baseMeta];
      let logLines = [];
      if (attId) {
        const page = await fetchTpLogTail(detail.run_id, attId, tpDrawerState.stream, 16);
        if (reqSeq !== tpDrawerState.openSeq) return;
        tpDrawerState.after = page.nextAfter;
        tpDrawerState.firstSeq = page.firstSeq;
        tpDrawerState.hasEarlier = page.hasEarlier;
        tpDrawerState.hasMore = page.hasMore;
        tpDrawerState.chunks = page.records.length;
        if (tpDrawerState.stream === "STDERR" && page.records.length) tpDrawerState.hasStderr = true;
        if (page.hasEarlier) {
          metaLines.push("[INFO] 已自动定位至最新尾部输出（点击底部「⬆ 加载更早日志」可回溯历史记录）。");
        }
        _applyTpDrawerRecords(page.records, "reset", !isActive && !page.hasMore);
        logLines = page.records.length ? tpDrawerState.logLines : ["[INFO] 当前 " + tpDrawerState.stream + " 流暂无输出记录（可切换上方 STDOUT / STDERR / EVENT 查看）。"];
      } else {
        tpDrawerState.after = -1;
        tpDrawerState.firstSeq = null;
        tpDrawerState.hasEarlier = false;
        tpDrawerState.hasMore = false;
        tpDrawerState.chunks = 0;
        logLines = ["[WARN] 该 Run 尚未分配执行 Attempt。"];
      }
      tpDrawerState.metaLines = metaLines;
      tpDrawerState.logLines = logLines;
      _syncTpDrawerPlainText();
    }
    if (initialOpen && isActive && $("tp-log-auto-poll")) {
      $("tp-log-auto-poll").checked = true;
      startTpLogDrawerPoll();
    } else if (!isActive && initialOpen && $("tp-log-auto-poll")) {
      $("tp-log-auto-poll").checked = false;
      stopTpLogDrawerPoll();
    }
    if (incremental) {
      if (applyRes && applyRes.changed) {
        if (applyRes.mode === "append") {
          appendTpLogDrawerLines(applyRes, { scrollToBottom: wasNearBottom, prevScrollTop });
        } else {
          renderTpFilteredLogDrawerLines({ scrollToBottom: wasNearBottom, prevScrollTop });
        }
      }
    } else {
      renderTpFilteredLogDrawerLines({ scrollToBottom: true });
    }
    updateTpLogDrawerFooter();
  } catch (err) {
    if (reqSeq === tpDrawerState.openSeq) {
      if (incremental && Array.isArray(tpDrawerState.logLines) && tpDrawerState.logLines.length > 0) {
        if ($("tp-log-drawer-count")) {
          $("tp-log-drawer-count").textContent = "流: " + tpDrawerState.stream
            + " · 已加载 " + tpDrawerState.chunks + " 块 / " + tpDrawerState.logLines.length + " 行"
            + "（⚠ 临时网络波动，自动重试中…）";
        }
      } else {
        out.textContent = "[ERROR] 加载日志失败：" + (err.message || String(err));
      }
    }
  } finally {
    if (reqSeq === tpDrawerState.openSeq) tpDrawerState.inFlight = false;
  }
}

async function loadMoreTpLogDrawer() {
  if (!tpDrawerState.runId || !tpDrawerState.attemptId || tpDrawerState.inFlight) return;
  const reqSeq = tpDrawerState.openSeq;
  tpDrawerState.inFlight = true;
  try {
    if (tpDrawerState.hasMore) {
      const page = await fetchTpLogPages(tpDrawerState.runId, tpDrawerState.attemptId, tpDrawerState.stream, tpDrawerState.after, 3);
      if (reqSeq !== tpDrawerState.openSeq) return;
      tpDrawerState.hasMore = page.hasMore;
      _applyTpDrawerRecords(page.records, "newer", !ACTIVE_STATES.has(tpDrawerState.state) && !page.hasMore);
      tpDrawerState.chunks += page.records.length;
      _syncTpDrawerPlainText();
      renderTpFilteredLogDrawerLines({ scrollToBottom: true });
      updateTpLogDrawerFooter();
    } else if (tpDrawerState.hasEarlier && tpDrawerState.firstSeq !== null && tpDrawerState.firstSeq > 0) {
      const page = await fetchTpLogBefore(tpDrawerState.runId, tpDrawerState.attemptId, tpDrawerState.stream, tpDrawerState.firstSeq, 4);
      if (reqSeq !== tpDrawerState.openSeq) return;
      tpDrawerState.hasEarlier = page.hasEarlier;
      _applyTpDrawerRecords(page.records, "earlier", !ACTIVE_STATES.has(tpDrawerState.state) && !tpDrawerState.hasMore);
      tpDrawerState.chunks += page.records.length;
      const totalLoaded = (tpDrawerState.metaLines ? tpDrawerState.metaLines.length : 0) + tpDrawerState.logLines.length;
      tpDrawerState.domLineCap = Math.min(
        TP_LOG_DRAWER_BACKTRACK_MAX_DOM_LINES,
        Math.max(tpDrawerState.domLineCap || TP_LOG_DRAWER_MAX_DOM_LINES, totalLoaded)
      );
      tpDrawerState.preferHeadWindow = true;
      _syncTpDrawerPlainText();
      renderTpFilteredLogDrawerLines({ scrollToBottom: false, scrollToTop: true });
      updateTpLogDrawerFooter();
    }
  } catch (err) {
    showToast("加载更多日志失败：" + (err.message || String(err)), "warn");
  } finally {
    if (reqSeq === tpDrawerState.openSeq) tpDrawerState.inFlight = false;
  }
}

function appendTpLogDrawerLines(diff, opts = {}) {
  const out = $("tp-log-drawer-output");
  if (!out) return;
  const q = String($("tp-log-filter-q") ? $("tp-log-filter-q").value : "").trim().toLowerCase();
  const lvl = $("tp-log-level-filter") ? $("tp-log-level-filter").value : "";
  const lineCap = Math.max(TP_LOG_DRAWER_MAX_DOM_LINES, Number(tpDrawerState.domLineCap) || TP_LOG_DRAWER_MAX_DOM_LINES);
  const nonEmptyAdded = (diff.addedLines || []).filter(Boolean);
  const canFastAppend = !q && !lvl && tpDrawerState.domRendered && !tpDrawerState.preferHeadWindow
    && (out.children.length + nonEmptyAdded.length <= lineCap);
  if (!canFastAppend) {
    renderTpFilteredLogDrawerLines(opts);
    return;
  }
  if (diff.patchedLast && diff.patchedText) {
    if (out.children.length > (tpDrawerState.domMetaCount || 0)) {
      const lastNode = out.children[out.children.length - 1];
      lastNode.className = _classifyTpLogLine(diff.patchedText);
      lastNode.textContent = diff.patchedText;
    } else {
      const div = document.createElement("div");
      div.className = _classifyTpLogLine(diff.patchedText);
      div.textContent = diff.patchedText;
      out.appendChild(div);
    }
  }
  if (nonEmptyAdded.length) {
    const frag = typeof document.createDocumentFragment === "function" ? document.createDocumentFragment() : null;
    const host = frag || out;
    for (const ln of nonEmptyAdded) {
      const div = document.createElement("div");
      div.className = _classifyTpLogLine(ln);
      div.textContent = ln;
      host.appendChild(div);
    }
    if (frag) out.appendChild(frag);
  }
  if (opts && opts.scrollToBottom && typeof out.scrollHeight === "number") {
    out.scrollTop = out.scrollHeight;
  }
  _syncTpLogScrollBottomBtn();
}

function renderTpFilteredLogDrawerLines(opts = {}) {
  const out = $("tp-log-drawer-output");
  if (!out) return;
  const savedScrollTop = (opts && typeof opts.prevScrollTop === "number")
    ? opts.prevScrollTop
    : (typeof out.scrollTop === "number" ? out.scrollTop : 0);
  out.textContent = "";
  const q = String($("tp-log-filter-q") ? $("tp-log-filter-q").value : "").trim().toLowerCase();
  const lvl = $("tp-log-level-filter") ? $("tp-log-level-filter").value : "";
  const rawLines = (tpDrawerState.plainText || "").split(/\r?\n/);
  const matched = [];
  for (const ln of rawLines) {
    if (!ln) continue;
    if (lvl === "ERROR" && !(_isTpLogErrorLine(ln) || _isTpLogWarnLine(ln))) continue;
    if (lvl === "INFO" && _isTpLogErrorLine(ln)) continue;
    if (q && !ln.toLowerCase().includes(q)) continue;
    matched.push(ln);
  }
  const lineCap = Math.max(TP_LOG_DRAWER_MAX_DOM_LINES, Number(tpDrawerState.domLineCap) || TP_LOG_DRAWER_MAX_DOM_LINES);
  let visible = matched;
  let truncatedCount = 0;
  let foldedHead = true;
  if (matched.length > lineCap) {
    truncatedCount = matched.length - lineCap;
    if (tpDrawerState.preferHeadWindow && !q) {
      visible = matched.slice(0, lineCap);
      foldedHead = false;
    } else {
      visible = matched.slice(-lineCap);
      foldedHead = true;
    }
  }
  const frag = typeof document.createDocumentFragment === "function" ? document.createDocumentFragment() : null;
  const host = frag || out;
  if (truncatedCount > 0) {
    const note = document.createElement("div");
    note.className = "tp-log-line tp-log-line-meta";
    note.textContent = foldedHead
      ? ("[INFO] 已加载共 " + rawLines.length + " 行（匹配 " + matched.length + " 行），为保持终端流畅当前窗口展示最新 "
        + lineCap + " 行（已折叠前 " + truncatedCount + " 行；上方搜索/级别筛选覆盖全部已加载日志）。")
      : ("[INFO] 已回溯加载共 " + rawLines.length + " 行，当前窗口优先展示更早 "
        + lineCap + " 行（尾部折叠 " + truncatedCount + " 行；上方搜索/级别筛选覆盖全部已加载日志）。");
    host.appendChild(note);
  }
  for (const ln of visible) {
    const div = document.createElement("div");
    div.className = _classifyTpLogLine(ln);
    div.textContent = ln;
    host.appendChild(div);
  }
  if (frag) out.appendChild(frag);
  tpDrawerState.domRendered = !q && !lvl && truncatedCount === 0 && !tpDrawerState.preferHeadWindow;
  tpDrawerState.domMetaCount = (tpDrawerState.metaLines || []).filter(Boolean).length;
  if (opts && opts.scrollToTop && !q && typeof out.scrollTop === "number") {
    out.scrollTop = 0;
  } else if (opts && opts.scrollToBottom && !q && typeof out.scrollHeight === "number") {
    out.scrollTop = out.scrollHeight;
  } else if (typeof out.scrollTop === "number") {
    out.scrollTop = savedScrollTop;
  }
  _syncTpLogScrollBottomBtn();
}
if ($("tp-log-drawer-output")) {
  $("tp-log-drawer-output").addEventListener("scroll", _syncTpLogScrollBottomBtn);
}
if ($("tp-log-scroll-bottom-btn")) {
  $("tp-log-scroll-bottom-btn").addEventListener("click", () => {
    const out = $("tp-log-drawer-output");
    if (out && typeof out.scrollHeight === "number") {
      out.scrollTop = out.scrollHeight;
    }
    _syncTpLogScrollBottomBtn();
  });
}
if ($("tp-log-filter-q")) $("tp-log-filter-q").addEventListener("input", renderTpFilteredLogDrawerLines);
if ($("tp-log-level-filter")) $("tp-log-level-filter").addEventListener("change", renderTpFilteredLogDrawerLines);
if ($("tp-log-auto-poll")) {
  $("tp-log-auto-poll").addEventListener("change", () => {
    if ($("tp-log-auto-poll").checked) startTpLogDrawerPoll();
    else stopTpLogDrawerPoll();
  });
}
if ($("tp-log-drawer-more")) $("tp-log-drawer-more").addEventListener("click", loadMoreTpLogDrawer);

for (const [btnId, st] of [["tp-log-stream-stdout", "STDOUT"], ["tp-log-stream-stderr", "STDERR"], ["tp-log-stream-event", "EVENT"]]) {
  if ($(btnId)) {
    $(btnId).addEventListener("click", () => {
      tpDrawerState.openSeq = ++tpDrawerOpenSeq;
      tpDrawerState.inFlight = false;
      tpDrawerState.rawRecords = [];
      tpDrawerState.rawByteSize = 0;
      tpDrawerState.decoder = null;
      tpDrawerState.pendingCr = false;
      tpDrawerState.trailingIncomplete = false;
      tpDrawerState.flushedTerminal = false;
      tpDrawerState.domRendered = false;
      tpDrawerState.domMetaCount = 0;
      tpDrawerState.stream = st;
      tpDrawerState.after = -1;
      tpDrawerState.firstSeq = null;
      tpDrawerState.hasEarlier = false;
      tpDrawerState.hasMore = false;
      tpDrawerState.chunks = 0;
      tpDrawerState.metaLines = [];
      tpDrawerState.logLines = [];
      tpDrawerState.domLineCap = TP_LOG_DRAWER_MAX_DOM_LINES;
      tpDrawerState.preferHeadWindow = false;
      if ($("tp-log-drawer-output")) $("tp-log-drawer-output").textContent = "[INFO] 正在切换至 " + st + " 流…";
      refreshTpLogDrawer({ openSeq: tpDrawerState.openSeq });
    });
  }
}
if ($("tp-log-drawer-refresh")) {
  $("tp-log-drawer-refresh").addEventListener("click", () => {
    tpDrawerState.openSeq = ++tpDrawerOpenSeq;
    tpDrawerState.inFlight = false;
    tpDrawerState.domLineCap = TP_LOG_DRAWER_MAX_DOM_LINES;
    tpDrawerState.preferHeadWindow = false;
    refreshTpLogDrawer({ openSeq: tpDrawerState.openSeq });
  });
}
if ($("tp-log-drawer-copy")) {
  $("tp-log-drawer-copy").addEventListener("click", async () => {
    const txt = tpDrawerState.plainText || "";
    let copied = false;
    if (typeof navigator !== "undefined" && navigator.clipboard && navigator.clipboard.writeText) {
      try {
        await navigator.clipboard.writeText(txt);
        copied = true;
      } catch (_) {}
    }
    if (!copied && typeof document !== "undefined" && document.createElement && document.body && typeof document.execCommand === "function") {
      try {
        const ta = document.createElement("textarea");
        ta.value = txt;
        ta.setAttribute("readonly", "readonly");
        ta.className = "sp-sr-only";
        document.body.appendChild(ta);
        ta.select();
        copied = Boolean(document.execCommand("copy"));
        document.body.removeChild(ta);
      } catch (_) {}
    }
    if (copied) showToast("终端日志已复制到剪贴板");
    else showToast("当前浏览器/HTTP 环境限制剪贴板访问，请手动全选复制", "warn");
  });
}
if ($("tp-log-drawer-jump")) {
  $("tp-log-drawer-jump").addEventListener("click", () => {
    const rid = tpDrawerState.runId;
    closeTpLogDrawer();
    if (rid) loadRun(rid).catch(fail);
  });
}
if ($("tp-log-drawer-close")) {
  $("tp-log-drawer-close").addEventListener("click", closeTpLogDrawer);
}
if ($("tp-log-drawer-backdrop")) {
  $("tp-log-drawer-backdrop").addEventListener("click", (ev) => {
    if (ev && ev.target === $("tp-log-drawer-backdrop")) closeTpLogDrawer();
  });
}

/* ========================================================================
 * r49: SpiderPro /distribution Dual-Mode Nodes + /environments Python & Node.js
 * ======================================================================== */
function downloadBase64Zip(b64Data, filename) {
  if (!b64Data || typeof document === "undefined" || !document.createElement) return;
  try {
    const a = document.createElement("a");
    let objectUrl = "";
    if (typeof URL !== "undefined" && typeof URL.createObjectURL === "function" && typeof Blob === "function" && typeof atob === "function") {
      const binStr = atob(b64Data);
      const bytes = new Uint8Array(binStr.length);
      for (let i = 0; i < binStr.length; i += 1) bytes[i] = binStr.charCodeAt(i);
      const blob = new Blob([bytes], { type: "application/zip" });
      objectUrl = URL.createObjectURL(blob);
      a.href = objectUrl;
    } else {
      a.href = "data:application/zip;base64," + b64Data;
    }
    a.download = filename;
    if (document.body && document.body.appendChild) {
      document.body.appendChild(a);
      if (typeof a.click === "function") a.click();
      a.remove();
    }
    if (objectUrl && typeof URL.revokeObjectURL === "function") {
      setTimeout(() => { try { URL.revokeObjectURL(objectUrl); } catch (_) {} }, 30000);
    }
  } catch (_) {}
}

/* --- 1. /distribution Node Cards + 5 Status KPIs + Dual-Mode Add Node + Schedule Check --- */
let tpAddNodeMode = "docker";
let tpAddNodeDockerOs = "linux";
let tpLastIssuedNodeBundle = null;
const tpDistGridState = { cols: 3, page: 1 };

function resolveTpNodeOs(w) {
  const wid = String((w && w.worker_id) || "").toLowerCase();
  const rawOs = String((w && w.os) || "").toLowerCase();
  const hostLbl = String((w && w.host_label) || "").toLowerCase();
  const telOs = String((w && w.telemetry && w.telemetry.os) || "").toLowerCase();
  const instDir = String((w && w.install_dir) || "");
  if (rawOs === "windows" || telOs === "windows" || wid.includes("win") || hostLbl.includes("windows") || /^[A-Za-z]:[\\/]/.test(instDir)) {
    return "windows";
  }
  return "linux";
}

function createTpPlatformBadge(isWin) {
  const wrap = document.createElement("span");
  wrap.className = "tp-plat-badge " + (isWin ? "tp-plat-win" : "tp-plat-linux");
  wrap.setAttribute("aria-hidden", "true");
  wrap.title = isWin ? "Windows 节点" : "Linux 节点";
  const ns = "http://www.w3.org/2000/svg";
  if (typeof document.createElementNS === "function") {
    const svg = document.createElementNS(ns, "svg");
    svg.setAttribute("viewBox", "0 0 16 16");
    if (isWin) {
      for (const [x, y] of [[1.5, 1.5], [8.5, 1.5], [1.5, 8.5], [8.5, 8.5]]) {
        const rect = document.createElementNS(ns, "rect");
        rect.setAttribute("x", String(x));
        rect.setAttribute("y", String(y));
        rect.setAttribute("width", "6");
        rect.setAttribute("height", "6");
        rect.setAttribute("rx", "1");
        rect.setAttribute("fill", "currentColor");
        svg.appendChild(rect);
      }
    } else {
      for (const [x, y, w, h] of [[2, 2.5, 12, 3.2], [2, 6.8, 12, 3.2], [2, 11.1, 12, 2.6]]) {
        const rect = document.createElementNS(ns, "rect");
        rect.setAttribute("x", String(x));
        rect.setAttribute("y", String(y));
        rect.setAttribute("width", String(w));
        rect.setAttribute("height", String(h));
        rect.setAttribute("rx", "1");
        rect.setAttribute("fill", "currentColor");
        svg.appendChild(rect);
      }
    }
    wrap.appendChild(svg);
  } else {
    wrap.textContent = isWin ? "⊞" : "❖";
  }
  return wrap;
}

function renderTpDistributionNodes() {
  const ovRows = cache.workersOverview || cache.workers || [];
  const onboardRecs = cache.workerOnboardingRecords || [];
  const registeredIds = new Set(ovRows.map((w) => w.worker_id));
  const pendingRecs = [];
  const seenPending = new Set();
  for (const ob of onboardRecs) {
    if (!registeredIds.has(ob.worker_id) && !seenPending.has(ob.worker_id)) {
      seenPending.add(ob.worker_id);
      pendingRecs.push({
        worker_id: ob.worker_id,
        os: ob.os || "linux",
        host_label: ob.host_label || ob.worker_id,
        status: "PENDING",
        online: false,
        isPendingJoin: true,
        deploy_mode: ob.install_dir === "/data" ? "docker" : (ob.os === "windows" ? "windows_exe" : "docker"),
      });
    }
  }
  const allNodes = [...ovRows, ...pendingRecs];
  const connectedCnt = allNodes.filter((n) => n.online).length;
  const connectingCnt = pendingRecs.length;
  const errorCnt = allNodes.filter((n) => n.status === "DISABLED").length;
  const disconnectedCnt = Math.max(0, allNodes.length - connectedCnt - connectingCnt - errorCnt);

  if ($("tp-dist-kpi-total")) $("tp-dist-kpi-total").textContent = String(allNodes.length);
  if ($("tp-dist-kpi-connected")) $("tp-dist-kpi-connected").textContent = String(connectedCnt);
  if ($("tp-dist-kpi-connecting")) $("tp-dist-kpi-connecting").textContent = String(connectingCnt);
  if ($("tp-dist-kpi-disconnected")) $("tp-dist-kpi-disconnected").textContent = String(disconnectedCnt);
  if ($("tp-dist-kpi-error")) $("tp-dist-kpi-error").textContent = String(errorCnt);

  const grid = $("tp-dist-node-cards");
  if (!grid) return;
  grid.textContent = "";
  const colSel = $("tp-dist-cols-select");
  const chosenCols = Number(colSel ? colSel.value : tpDistGridState.cols);
  tpDistGridState.cols = (chosenCols === 4 || chosenCols === 6) ? chosenCols : 3;
  if (colSel && colSel.value !== String(tpDistGridState.cols)) {
    colSel.value = String(tpDistGridState.cols);
  }
  grid.className = "tp-dist-cards-grid tp-dist-cols-" + tpDistGridState.cols;

  const q = String($("tp-dist-node-search") ? $("tp-dist-node-search").value : "").trim().toLowerCase();
  const stF = $("tp-dist-node-status-filter") ? $("tp-dist-node-status-filter").value : "";
  const osF = $("tp-dist-node-os-filter") ? $("tp-dist-node-os-filter").value : "";

  const filtered = allNodes.filter((w) => {
    const nodeOs = resolveTpNodeOs(w);
    const hay = [w.worker_id, nodeOs, w.host_label].map((x) => String(x || "").toLowerCase()).join(" ");
    if (q && !hay.includes(q)) return false;
    if (stF === "connected" && !w.online) return false;
    if (stF === "disconnected" && w.online) return false;
    if (osF && nodeOs !== osF) return false;
    return true;
  });

  if (!filtered.length) {
    emptyText(grid, "未找到匹配的工作节点，点击右上角「+ 添加节点」通过 Docker 或 Windows 免安装绿色包快速扩容。");
    const pagerEmpty = $("tp-dist-nodes-pager");
    if (pagerEmpty) pagerEmpty.textContent = "";
    return;
  }

  const rowsPerPage = 3;
  const pageSize = tpDistGridState.cols * rowsPerPage;
  const totalPages = Math.max(1, Math.ceil(filtered.length / pageSize));
  if (tpDistGridState.page > totalPages) tpDistGridState.page = totalPages;
  if (tpDistGridState.page < 1) tpDistGridState.page = 1;
  const startIdx = (tpDistGridState.page - 1) * pageSize;
  const pageSlice = filtered.slice(startIdx, startIdx + pageSize);

  for (const w of pageSlice) {
    const card = document.createElement("article");
    const isDisabledNode = w.status === "DISABLED";
    card.className = "tp-dist-node-box" + (isDisabledNode ? " is-disabled" : "");

    const head = document.createElement("div");
    head.className = "tp-dist-node-head";
    const topRow = document.createElement("div");
    topRow.className = "tp-dist-node-toprow";
    const isWin = resolveTpNodeOs(w) === "windows";
    const nameWrap = document.createElement("div");
    nameWrap.className = "tp-dist-node-name-wrap";
    nameWrap.appendChild(createTpPlatformBadge(isWin));
    const stTitle = document.createElement("strong");
    stTitle.textContent = w.worker_id;
    stTitle.title = w.worker_id;
    nameWrap.appendChild(stTitle);

    const stPill = document.createElement("span");
    const isProbeOnly = Boolean(w.online && w.connection_mode === "portable_probe");
    if (isDisabledNode) {
      stPill.className = "tp-pill tp-dist-status-pill tp-pill-red";
      stPill.textContent = "⊘ 已停用";
      stPill.title = "节点已被管理员停用，不参与新任务调度";
    } else {
      stPill.className = "tp-pill tp-dist-status-pill " + ((w.online && !isProbeOnly) ? "tp-pill-green" : "tp-pill-amber");
      stPill.textContent = isProbeOnly
        ? "◐ 仅探针在线 (未连 mTLS)"
        : (w.online ? "● 已连接" : (w.isPendingJoin ? "◔ 待连接" : "○ 已断开"));
      if (isProbeOnly) {
        stPill.title = "仅环境探针在线，尚未通过 Go worker-agent 建立 mTLS :443 连接，暂无法执行爬虫采集任务";
      }
    }
    topRow.appendChild(nameWrap);
    topRow.appendChild(stPill);

    const subHost = document.createElement("small");
    subHost.className = "tp-dist-node-sub";
    const isDockerNode = String(w.deploy_mode || "").toLowerCase() === "docker";
    subHost.textContent = (isWin ? "Windows 节点 · 支持绿色 .exe & Docker" : (isDockerNode ? "Linux / Docker 容器节点" : "Linux 原生节点")) + (w.host_label ? (" · " + w.host_label) : "");
    subHost.title = subHost.textContent;

    head.appendChild(topRow);
    head.appendChild(subHost);
    card.appendChild(head);

    const hostLive = cache.masterHostLive;
    const isMaster = isLocalMasterWorker(w) && Boolean(hostLive);
    const tel = w.telemetry || {};
    const clampPct = (v) => Math.max(0, Math.min(100, Math.round(Number(v) || 0)));
    const cpuPct = clampPct(isMaster ? hostLive.cpu_percent : tel.cpu_percent);
    const memPct = clampPct(isMaster ? hostLive.mem_percent : tel.mem_percent);
    const diskPct = clampPct(isMaster ? hostLive.disk_percent : tel.disk_percent);

    const barsRow = document.createElement("div");
    barsRow.className = "tp-dist-bars-row sp-node-rings-3";
    for (const [lbl, pct, tone] of [["CPU", cpuPct, "cyan"], ["内存", memPct, "emerald"], ["磁盘", diskPct, "indigo"]]) {
      const bi = document.createElement("div");
      bi.className = "tp-dist-bar-item sp-ring-metric";
      bi.appendChild(buildSpatialRingSvg(pct, pct >= 85 ? "rose" : (pct >= 70 ? "amber" : tone)));
      const bt = document.createElement("div");
      bt.className = "tp-dist-bar-top sp-ring-meta";
      const s1 = document.createElement("span");
      s1.textContent = lbl;
      const s2 = document.createElement("strong");
      s2.textContent = pct + "%";
      bt.appendChild(s1);
      bt.appendChild(s2);
      const pg = document.createElement("div");
      pg.className = "tp-dist-progress";
      const fill = document.createElement("div");
      const toneCls = pct >= 85 ? "tp-fill-red" : (pct >= 70 ? "tp-fill-amber" : "tp-fill-green");
      fill.className = "tp-dist-progress-fill " + toneCls;
      fill.setAttribute("data-pct", String(pct));
      if (fill.style) fill.style.width = pct + "%";
      pg.appendChild(fill);
      bi.appendChild(bt);
      bi.appendChild(pg);
      barsRow.appendChild(bi);
    }
    card.appendChild(barsRow);

    const distNodeEnvs = (tpDistEnvsCache.length ? tpDistEnvsCache : (cache.runtimes || []))
      .filter((r) => r && r.worker_id === w.worker_id && r.enabled !== false);
    const foot = document.createElement("div");
    foot.className = "tp-dist-stats-foot";
    const statLeft = document.createElement("span");
    statLeft.textContent = "环境 " + distNodeEnvs.length + " · 完成 " + (w.succeeded_runs ?? 0) + " · 运行 " + (w.active_runs ?? 0) + " · 失败 " + (w.failed_runs ?? 0);
    const acts = document.createElement("div");
    acts.className = "row-actions";
    acts.appendChild(button("管理节点环境", () => openNodeEnvironmentsAndDiscover(w.worker_id), false, "secondary-button tp-dist-act-btn"));
    const deployCmdBtn = button("部署命令", () => {
      if (!isAdminOperator()) return;
      openTpAddNodeModal(w.worker_id, isWin ? "windows_exe" : (isDockerNode ? "docker" : "linux_bin"));
    }, true, "secondary-button tp-dist-act-btn");
    if (deployCmdBtn.dataset) deployCmdBtn.dataset.admin = "true";
    deployCmdBtn.disabled = !isAdminOperator();
    acts.appendChild(deployCmdBtn);
    if (!w.isPendingJoin) {
      acts.appendChild(button("采集遥测", () => collectWorkerTelemetryNow(w.worker_id), true, "secondary-button tp-dist-act-btn"));
    }
    if (isLocalMasterWorker(w)) {
      const protNode = document.createElement("span");
      protNode.className = "tp-prot-badge";
      protNode.textContent = "🛡 主控本机";
      protNode.title = "主控所在本地节点受保护不可删除";
      acts.appendChild(protNode);
    } else {
      if (!w.isPendingJoin) {
        const nextStatus = isDisabledNode ? "ACTIVE" : "DISABLED";
        const actionLabel = isDisabledNode ? "启用" : "停用";
        acts.appendChild(button(actionLabel, async () => {
          if (!(await spConfirm(
            "确认" + actionLabel + "工作节点「" + w.worker_id + "」？" + (isDisabledNode ? "启用后将恢复承接新任务调度。" : "停用后该节点将不再承接新任务调度。"),
            { title: actionLabel + "工作节点", confirmText: "确认" + actionLabel },
          ))) return;
          try {
            await post("/api/v1/workers/" + segment(w.worker_id) + "/state", {
              status: nextStatus,
              note: "节点管理页面" + actionLabel + "节点",
            });
            showToast("✓ 已" + actionLabel + "节点 " + w.worker_id);
            await loadWorkers();
          } catch (err) {
            fail(err);
          }
        }, true, "secondary-button tp-dist-act-btn"));
      }
      const delNodeBtn = button("🗑 删除", () => deleteTpWorkerNodeNow(w.worker_id), true, "secondary-button tp-dist-act-btn tp-dist-del-btn");
      if (delNodeBtn.dataset) delNodeBtn.dataset.admin = "true";
      delNodeBtn.disabled = !isAdminOperator();
      acts.appendChild(delNodeBtn);
    }
    foot.appendChild(statLeft);
    foot.appendChild(acts);
    card.appendChild(foot);
    grid.appendChild(card);
  }

  const pagerBar = $("tp-dist-nodes-pager");
  if (pagerBar) {
    pagerBar.textContent = "";
    const fromNum = startIdx + 1;
    const toNum = Math.min(filtered.length, startIdx + pageSlice.length);
    const leftMeta = document.createElement("span");
    leftMeta.textContent = "显示 " + fromNum + " 到 " + toNum + " 个节点，共 " + filtered.length + " 个（每行 " + tpDistGridState.cols + " 个 × 3 行）";

    const rightCtrl = document.createElement("div");
    rightCtrl.className = "tp-std-pager-right";
    const colLbl = document.createElement("span");
    colLbl.textContent = "每行展示";
    const colPicker = document.createElement("select");
    colPicker.setAttribute("aria-label", "分页栏选择每行展示节点数");
    for (const cOpt of [3, 4, 6]) {
      const o = document.createElement("option");
      o.value = String(cOpt);
      o.textContent = cOpt + " 个";
      if (cOpt === tpDistGridState.cols) o.selected = true;
      colPicker.appendChild(o);
    }
    colPicker.addEventListener("change", () => {
      const nextC = Number(colPicker.value);
      tpDistGridState.cols = (nextC === 4 || nextC === 6) ? nextC : 3;
      tpDistGridState.page = 1;
      if ($("tp-dist-cols-select")) $("tp-dist-cols-select").value = String(tpDistGridState.cols);
      renderTpDistributionNodes();
    });

    const pageLbl = document.createElement("span");
    pageLbl.textContent = "第 " + tpDistGridState.page + " 页，共 " + totalPages + " 页";
    const mkBtn = (txt, title, targetP, dis) => {
      const b = document.createElement("button");
      b.type = "button";
      b.className = "tp-std-pager-btn";
      b.textContent = txt;
      b.title = title;
      b.setAttribute("aria-label", title);
      b.disabled = dis;
      b.addEventListener("click", () => {
        tpDistGridState.page = targetP;
        renderTpDistributionNodes();
      });
      return b;
    };
    rightCtrl.appendChild(colLbl);
    rightCtrl.appendChild(colPicker);
    rightCtrl.appendChild(pageLbl);
    rightCtrl.appendChild(mkBtn("«", "第一页", 1, tpDistGridState.page <= 1));
    rightCtrl.appendChild(mkBtn("‹", "上一页", tpDistGridState.page - 1, tpDistGridState.page <= 1));
    rightCtrl.appendChild(mkBtn("›", "下一页", tpDistGridState.page + 1, tpDistGridState.page >= totalPages));
    rightCtrl.appendChild(mkBtn("»", "最后一页", totalPages, tpDistGridState.page >= totalPages));
    pagerBar.appendChild(leftMeta);
    pagerBar.appendChild(rightCtrl);
  }
}

if ($("tp-dist-node-search")) {
  $("tp-dist-node-search").addEventListener("input", () => debounceUiInput("dist-nodes", () => { tpDistGridState.page = 1; renderTpDistributionNodes(); }));
}
for (const fid of ["tp-dist-node-status-filter", "tp-dist-node-os-filter"]) {
  if ($(fid)) {
    $(fid).addEventListener("change", () => { tpDistGridState.page = 1; renderTpDistributionNodes(); });
  }
}
if ($("tp-dist-cols-select")) {
  $("tp-dist-cols-select").addEventListener("change", () => {
    const nextC = Number($("tp-dist-cols-select").value);
    tpDistGridState.cols = (nextC === 4 || nextC === 6) ? nextC : 3;
    tpDistGridState.page = 1;
    renderTpDistributionNodes();
  });
}

function getTpAddNodeCopyCommand(mode, bundle, dockerOs = tpAddNodeDockerOs) {
  if (!bundle) return "";
  if (mode === "linux_bin") return String(bundle.linux_green_command || "").trim();
  if (mode === "windows_exe") return String(bundle.windows_green_command || "").trim();
  if (dockerOs === "windows") {
    return String(bundle.docker_windows_command || bundle.docker_linux_command || "").trim();
  }
  return String(bundle.docker_linux_command || bundle.docker_windows_command || "").trim();
}

function setTpAddNodeDockerOs(osKey) {
  tpAddNodeDockerOs = osKey === "windows" ? "windows" : "linux";
  if ($("tp-an-docker-os-linux")) $("tp-an-docker-os-linux").classList.toggle("active", tpAddNodeDockerOs === "linux");
  if ($("tp-an-docker-os-win")) $("tp-an-docker-os-win").classList.toggle("active", tpAddNodeDockerOs === "windows");
  setTpAddNodeMode(tpAddNodeMode);
}

function _syncTpAddNodeGenerateBtnStyle() {
  const genBtn = $("tp-an-generate-btn");
  if (!genBtn) return;
  const hasResult = Boolean(tpLastIssuedNodeBundle && $("tp-an-result-box") && !$("tp-an-result-box").hidden);
  genBtn.classList.toggle("primary-button", !hasResult);
  genBtn.classList.toggle("tp-dark-btn", !hasResult);
  genBtn.classList.toggle("secondary-button", hasResult);
}

function setTpAddNodeMode(mode) {
  tpAddNodeMode = (mode === "windows_exe" || mode === "linux_bin") ? mode : "docker";
  if ($("tp-an-mode-docker")) $("tp-an-mode-docker").classList.toggle("active", tpAddNodeMode === "docker");
  if ($("tp-an-mode-linuxbin")) $("tp-an-mode-linuxbin").classList.toggle("active", tpAddNodeMode === "linux_bin");
  if ($("tp-an-mode-winexe")) $("tp-an-mode-winexe").classList.toggle("active", tpAddNodeMode === "windows_exe");
  if ($("tp-an-docker-os-row")) $("tp-an-docker-os-row").hidden = tpAddNodeMode !== "docker";
  if ($("tp-an-docker-os-linux")) $("tp-an-docker-os-linux").classList.toggle("active", tpAddNodeDockerOs === "linux");
  if ($("tp-an-docker-os-win")) $("tp-an-docker-os-win").classList.toggle("active", tpAddNodeDockerOs === "windows");
  if ($("tp-an-dl-docker-btn")) {
    $("tp-an-dl-docker-btn").classList.toggle("primary-button", tpAddNodeMode === "docker");
    $("tp-an-dl-docker-btn").classList.toggle("secondary-button", tpAddNodeMode !== "docker");
  }
  if ($("tp-an-dl-linux-btn")) {
    $("tp-an-dl-linux-btn").classList.toggle("primary-button", tpAddNodeMode === "linux_bin");
    $("tp-an-dl-linux-btn").classList.toggle("secondary-button", tpAddNodeMode !== "linux_bin");
  }
  if ($("tp-an-dl-win-btn")) {
    $("tp-an-dl-win-btn").classList.toggle("primary-button", tpAddNodeMode === "windows_exe");
    $("tp-an-dl-win-btn").classList.toggle("secondary-button", tpAddNodeMode !== "windows_exe");
  }
  _syncTpAddNodeGenerateBtnStyle();
  if (tpLastIssuedNodeBundle && $("tp-an-cmd-preview")) {
    const gwEp = tpLastIssuedNodeBundle.master_tls_endpoint || ":443";
    const mtlsNote = tpLastIssuedNodeBundle.mtls_ready
      ? "# [mTLS 就绪] 已内置 CA 签发 mTLS 证书与 worker-agent 配置，启动后即可接入 Gateway (" + gwEp + ") 执行爬虫任务。"
      : "# [注意] Master 未开启在线自动签发 mTLS 私钥，当前包仅含环境探针与标准 worker.json 模板；\n"
        + "# 生产执行爬虫任务请在 Master 宿主机执行 deploy/scripts/onboard_worker_node.py 签发 mTLS 证书并生成完整安装包。";
    const activeDockerCmd = getTpAddNodeCopyCommand("docker", tpLastIssuedNodeBundle, tpAddNodeDockerOs);
    const activeDockerHeading = tpAddNodeDockerOs === "windows"
      ? "# 【Windows 已装 Docker Desktop 一键部署】（点击「复制启动命令」将仅复制下方可执行命令）"
      : "# 【Linux 服务器 Docker 一键部署】（点击「复制启动命令」将仅复制下方可执行命令）";
    $("tp-an-cmd-preview").textContent = tpAddNodeMode === "docker"
      ? (mtlsNote + "\n\n" + activeDockerHeading + "\n" + activeDockerCmd
         + (tpLastIssuedNodeBundle.docker_compose_preview ? ("\n\n# --- docker-compose.yml 预览（仅供查看，不包含在复制命令中）---\n" + tpLastIssuedNodeBundle.docker_compose_preview) : ""))
      : (tpAddNodeMode === "linux_bin"
        ? (mtlsNote + "\n\n" + (tpLastIssuedNodeBundle.linux_green_command || "") + "\n\n"
           + "# 说明：无需安装 Docker 或配置 systemd，支持 Linux x86_64 与 ARM64；解压后运行 start_worker.sh 自动校验并常驻启动 Go worker-agent 与环境探针（停止可执行 bash stop_worker.sh）。")
        : (mtlsNote + "\n\n" + tpLastIssuedNodeBundle.windows_green_command + "\n\n"
           + "# 说明：解压后双击「start-worker.bat」（或「一键启动节点.bat」，调用 start_worker.ps1 自动锁紧目录权限、重写 etc\\worker.json 并在后台启动 worker-agent.exe、可选 interactive-runner.exe 与环境探针），\n"
           + "# 节点主动加密连回主控网关 (" + gwEp + ")，无需开放 Windows 防火墙端口，原生支持桌面有头 Chrome 浏览器！"));
  }
}

async function deleteTpWorkerNodeNow(workerId) {
  if (!workerId) return;
  if (!(await spConfirm("确认彻底删除工作节点「" + workerId + "」？删除后该节点及其关联环境将从集群移除。", { title: "删除工作节点", confirmText: "确认删除" }))) return;
  await post("/api/v1/workers/" + segment(workerId) + "/delete", {});
  await Promise.all([
    loadWorkers().catch(() => null),
    loadEnvironments().catch(() => null),
    loadTpDistributedEnvs().catch(() => null),
    reloadTpManagedPyVersions().catch(() => null),
  ]);
  showToast("✓ 已彻底删除节点 " + workerId);
}

async function deleteTpPythonVersionRowNow(pv) {
  if (!pv) return;
  if (pv.protected) {
    showToast("🛡 受保护不可删除：" + (pv.protect_reason || "系统或运行中环境受保护"));
    return;
  }
  if (!(await spConfirm("确认从节点「" + pv.worker_id + "」彻底卸载并删除 Python " + pv.version + " (" + (pv.executable_path || "") + ")？删除后重新扫描节点也将无法获取该版本。", { title: "卸载 Python 版本", confirmText: "确认卸载" }))) return;
  await post("/api/v1/spiderpro/entities", {
    entity_type: "pyver",
    entity_id: pv.worker_id + ":" + pv.version,
    action: "DELETE",
    payload: { path: pv.executable_path || "", profile_id: pv.profile_id || "" },
  });
  await Promise.all([
    loadEnvironments().catch(() => null),
    loadTpDistributedEnvs().catch(() => null),
    reloadTpManagedPyVersions().catch(() => null),
    loadWorkers().catch(() => null),
  ]);
  showToast("✓ 已从节点 " + pv.worker_id + " 彻底删除 Python " + pv.version);
}

async function deleteTpEnvironmentRowNow(envItem) {
  if (!envItem) return false;
  if (envItem.protected) {
    showToast("🛡 受保护不可删除：" + (envItem.protect_reason || "系统或运行中环境受保护"));
    return false;
  }
  const pth = envItem.python_path || envItem.node_path || "";
  if (!(await spConfirm("确认从节点「" + envItem.worker_id + "」移除环境「" + envItem.profile_id + "」(" + pth + ")？托管隔离虚拟环境将尝试物理卸载，宿主机共享/外部目录仅从平台移除且重新扫描不会自动重新接入。", { title: "删除运行环境", confirmText: "确认删除" }))) return false;
  const res = await post("/api/v1/environments/runtimes/" + segment(envItem.profile_id) + "/admin", { action: "DELETE" });
  await Promise.all([
    loadEnvironments().catch(() => null),
    loadTpDistributedEnvs().catch(() => null),
    reloadTpManagedPyVersions().catch(() => null),
    loadWorkers().catch(() => null),
  ]);
  const delSuffix = (res && res.physical_removed)
    ? "（节点磁盘目录已物理卸载）"
    : ((res && res.duplicate_alias_removed)
      ? "（重复环境别名已移除）"
      : "（已从平台移除，宿主机共享/外部目录已保留）");
  showToast("✓ 已删除环境 " + envItem.profile_id + delSuffix);
  return true;
}

function openTpAddNodeModal(prefillId = "", mode = "docker") {
  const existingNode = prefillId ? (cache.workers || []).find((w) => w.worker_id === prefillId) : null;
  if ($("tp-an-worker-id")) $("tp-an-worker-id").value = prefillId || "";
  if ($("tp-an-host")) $("tp-an-host").value = (existingNode && existingNode.host_label) ? existingNode.host_label : "";
  if ($("tp-an-desc")) $("tp-an-desc").value = "";
  if ($("tp-an-status")) $("tp-an-status").textContent = "";
  if (!isAdminOperator() || !prefillId || !tpLastIssuedNodeBundle || tpLastIssuedNodeBundle.worker_id !== prefillId) {
    tpLastIssuedNodeBundle = null;
    if ($("tp-an-result-box")) $("tp-an-result-box").hidden = true;
    if ($("tp-an-cmd-preview")) $("tp-an-cmd-preview").textContent = "";
    if ($("tp-an-token-label")) $("tp-an-token-label").textContent = "";
  }
  if ($("tp-an-generate-btn")) $("tp-an-generate-btn").disabled = !isAdminOperator();
  setTpAddNodeMode(mode);
  if ($("tp-add-node-modal")) $("tp-add-node-modal").hidden = false;
}

if ($("tp-open-add-node-btn")) $("tp-open-add-node-btn").addEventListener("click", () => openTpAddNodeModal("", "docker"));
if ($("tp-an-mode-docker")) $("tp-an-mode-docker").addEventListener("click", () => setTpAddNodeMode("docker"));
if ($("tp-an-mode-linuxbin")) $("tp-an-mode-linuxbin").addEventListener("click", () => setTpAddNodeMode("linux_bin"));
if ($("tp-an-mode-winexe")) $("tp-an-mode-winexe").addEventListener("click", () => setTpAddNodeMode("windows_exe"));
if ($("tp-an-docker-os-linux")) $("tp-an-docker-os-linux").addEventListener("click", () => setTpAddNodeDockerOs("linux"));
if ($("tp-an-docker-os-win")) $("tp-an-docker-os-win").addEventListener("click", () => setTpAddNodeDockerOs("windows"));
if ($("tp-an-close")) $("tp-an-close").addEventListener("click", () => { if ($("tp-add-node-modal")) $("tp-add-node-modal").hidden = true; });
if ($("tp-an-generate-btn")) {
  $("tp-an-generate-btn").addEventListener("click", async () => {
    const btn = $("tp-an-generate-btn");
    if (btn && btn.dataset.busy) return;
    const wid = ($("tp-an-worker-id") ? $("tp-an-worker-id").value : "").trim();
    const host = ($("tp-an-host") ? $("tp-an-host").value : "").trim();
    const desc = ($("tp-an-desc") ? $("tp-an-desc").value : "").trim();
    if (!/^[A-Za-z0-9._-]{1,64}$/.test(wid)) {
      fail(new Error("请输入合法节点标识（字母/数字/连字符，如 docker-node-01）"), $("tp-an-status"));
      return;
    }
    if (btn) {
      btn.dataset.busy = "true";
      btn.disabled = true;
    }
    try {
      clearError();
      if ($("tp-an-status")) $("tp-an-status").textContent = "正在签发 JOIN_TOKEN 并打包三端部署组件…";
      const res = await post("/api/v1/workers/join-tokens", {
        worker_id: wid,
        deploy_mode: tpAddNodeMode,
        os_family: tpAddNodeMode === "windows_exe" ? "windows" : "linux",
        host_hint: host || wid,
        description: desc,
      });
      tpLastIssuedNodeBundle = res;
      const agentBundled = tpAddNodeMode === "windows_exe"
        ? res.windows_agent_bundled
        : (tpAddNodeMode === "linux_bin" ? (res.linux_agent_bundled ?? res.docker_agent_bundled) : res.docker_agent_bundled);
      const bundledOk = !!(res.mtls_ready && agentBundled);
      if ($("tp-an-result-title")) {
        $("tp-an-result-title").textContent = bundledOk
          ? "✅ 节点「" + wid + "」完整 mTLS 一键接入包已就绪（含证书与可执行程序）"
          : "⚠️ 节点「" + wid + "」仅生成探针包（Master 未配置在线 CA 或 Worker 二进制，无法执行任务）";
      }
      if ($("tp-an-token-label")) $("tp-an-token-label").textContent = "JOIN_TOKEN: " + short(res.join_token, 24) + "… (已内置到下载包 .env 中)";
      if ($("tp-an-result-box")) $("tp-an-result-box").hidden = false;
      setTpAddNodeMode(tpAddNodeMode);
      if ($("tp-an-status")) $("tp-an-status").textContent = "";
      showToast(bundledOk ? ("已生成节点 " + wid + " 的完整 mTLS 一键部署包") : ("已生成节点 " + wid + " 的探针包（请先在 Master 配置 CA 与 worker-bins）"), bundledOk ? "ok" : "warn");
      await loadWorkers();
    } catch (err) {
      fail(err, $("tp-an-status"));
    } finally {
      if (btn) {
        delete btn.dataset.busy;
        btn.disabled = !isAdminOperator();
      }
    }
  });
}
if ($("tp-an-dl-docker-btn")) {
  $("tp-an-dl-docker-btn").addEventListener("click", () => {
    setTpAddNodeMode("docker");
    if (isAdminOperator() && tpLastIssuedNodeBundle) {
      downloadBase64Zip(tpLastIssuedNodeBundle.docker_bundle_base64, tpLastIssuedNodeBundle.docker_bundle_filename);
      showToast("已开始下载 " + tpLastIssuedNodeBundle.docker_bundle_filename);
    }
  });
}
if ($("tp-an-dl-linux-btn")) {
  $("tp-an-dl-linux-btn").addEventListener("click", () => {
    setTpAddNodeMode("linux_bin");
    if (isAdminOperator() && tpLastIssuedNodeBundle && tpLastIssuedNodeBundle.linux_bundle_base64) {
      downloadBase64Zip(tpLastIssuedNodeBundle.linux_bundle_base64, tpLastIssuedNodeBundle.linux_bundle_filename);
      showToast("已开始下载 " + tpLastIssuedNodeBundle.linux_bundle_filename);
    }
  });
}
if ($("tp-an-dl-win-btn")) {
  $("tp-an-dl-win-btn").addEventListener("click", () => {
    setTpAddNodeMode("windows_exe");
    if (isAdminOperator() && tpLastIssuedNodeBundle) {
      downloadBase64Zip(tpLastIssuedNodeBundle.windows_bundle_base64, tpLastIssuedNodeBundle.windows_bundle_filename);
      showToast("已开始下载 " + tpLastIssuedNodeBundle.windows_bundle_filename);
    }
  });
}
if ($("tp-an-copy-cmd-btn")) {
  $("tp-an-copy-cmd-btn").addEventListener("click", async () => {
    if (!isAdminOperator()) return;
    const pureCmd = getTpAddNodeCopyCommand(tpAddNodeMode, tpLastIssuedNodeBundle, tpAddNodeDockerOs);
    const txt = pureCmd || ($("tp-an-cmd-preview") ? $("tp-an-cmd-preview").textContent : "");
    if (txt && typeof navigator !== "undefined" && navigator.clipboard && navigator.clipboard.writeText) {
      await navigator.clipboard.writeText(txt).catch(() => null);
    }
    showToast("可执行启动命令已复制到剪贴板");
  });
}

/* --- Node Schedule Check Modal (/distribution 调度检查管理) --- */
let tpNodeCheckLoadFailed = false;
if ($("tp-open-node-check-btn")) {
  $("tp-open-node-check-btn").addEventListener("click", async () => {
    const sel = $("tp-nc-target");
    if (sel) {
      sel.textContent = "";
      const allOpt = document.createElement("option");
      allOpt.value = "";
      allOpt.textContent = "检查所有节点";
      sel.appendChild(allOpt);
      for (const w of (cache.workers || [])) {
        const o = document.createElement("option");
        o.value = w.worker_id;
        o.textContent = w.worker_id;
        sel.appendChild(o);
      }
    }
    tpNodeCheckLoadFailed = false;
    let cfg = null;
    try {
      cfg = await request("/api/v1/workers/schedule-check");
    } catch (err) {
      tpNodeCheckLoadFailed = true;
      if ($("tp-nc-status")) {
        $("tp-nc-status").textContent = "读取当前巡检配置失败：" + (err && err.message ? err.message : String(err)) + "（请关闭重试，避免覆盖原有配置）";
      }
    }
    if (cfg) {
      if ($("tp-nc-enabled")) $("tp-nc-enabled").checked = Boolean(cfg.enabled);
      if ($("tp-nc-hours")) $("tp-nc-hours").value = String(cfg.interval_hours || 1);
      if ($("tp-nc-target")) $("tp-nc-target").value = cfg.target_worker_id || "";
      if ($("tp-nc-status")) $("tp-nc-status").textContent = cfg.updated_at ? ("上次更新: " + formatMasterTime(cfg.updated_at)) : "当前尚未开启定时巡检";
    }
    if ($("tp-nc-save")) {
      $("tp-nc-save").dataset.condDisabled = tpNodeCheckLoadFailed ? "true" : "false";
      $("tp-nc-save").disabled = tpNodeCheckLoadFailed || !operator();
    }
    if ($("tp-node-check-modal")) $("tp-node-check-modal").hidden = false;
  });
}
for (const cid of ["tp-nc-close", "tp-nc-cancel"]) {
  if ($(cid)) $(cid).addEventListener("click", () => { if ($("tp-node-check-modal")) $("tp-node-check-modal").hidden = true; });
}
if ($("tp-nc-save")) {
  $("tp-nc-save").addEventListener("click", async () => {
    const btn = $("tp-nc-save");
    if (btn && btn.dataset.busy) return;
    if (tpNodeCheckLoadFailed) {
      fail(new Error("巡检配置加载失败，已禁止覆盖保存，请重新打开弹窗重试"), $("tp-nc-status"));
      return;
    }
    const rawHours = String($("tp-nc-hours") ? $("tp-nc-hours").value : "").trim();
    const hours = Number(rawHours);
    if (!rawHours || !Number.isFinite(hours) || hours < 0.1 || hours > 168) {
      fail(new Error("巡检间隔需为 0.1 至 168 之间的有效小时数"), $("tp-nc-status"));
      return;
    }
    if (btn) {
      btn.dataset.busy = "true";
      btn.disabled = true;
    }
    try {
      clearError();
      const enabled = Boolean($("tp-nc-enabled") && $("tp-nc-enabled").checked);
      const target = ($("tp-nc-target") ? $("tp-nc-target").value : "").trim() || null;
      await post("/api/v1/workers/schedule-check", { enabled, interval_hours: hours, target_worker_id: target });
      if ($("tp-node-check-modal")) $("tp-node-check-modal").hidden = true;
      showToast(enabled ? ("已开启每 " + hours + " 小时节点健康检查") : "已暂停节点定时检查");
    } catch (err) {
      fail(err, $("tp-nc-status"));
    } finally {
      if (btn) {
        delete btn.dataset.busy;
        btn.disabled = tpNodeCheckLoadFailed || !operator();
      }
    }
  });
}

/* --- 2. /environments Distributed Python + Node.js Table + Smart Mirrors + Cross-Node Sync --- */
let tpNodeScansCache = {};
let tpMirrorsCache = { pypi: [], npm: [] };
let tpMirrorActiveTab = "pypi";
let tpSyncSourceProfile = "";

function ensureEnvNodeFilterOption(workerId) {
  const nSel = $("tp-dist-env-node-filter");
  if (!nSel || !workerId) return;
  const hasOpt = Array.from(nSel.options || []).some((o) => o.value === workerId);
  if (!hasOpt) {
    const o = document.createElement("option");
    o.value = workerId;
    o.textContent = workerId;
    nSel.appendChild(o);
  }
  nSel.value = workerId;
}

let tpEnvDiscoverBusy = false;

async function discoverNodeEnvironmentsNow(workerId = "", forceRescan = false) {
  if (!IS_REAL_BROWSER || !operator()) return null;
  if (tpEnvDiscoverBusy) return null;
  tpEnvDiscoverBusy = true;
  const discoverBtn = $("tp-discover-envs-top-btn");
  if (discoverBtn) discoverBtn.disabled = true;
  const banner = $("tp-node-env-scan-banner");
  if (banner) {
    banner.hidden = false;
    banner.textContent = "正在自动探测识别 " + (workerId || "全部在线节点") + " 上的 Python / Conda / Node.js 环境、可执行路径与版本…";
  }
  try {
    const res = await post("/api/v1/environments/discover", {
      worker_id: workerId || "",
      force_rescan: Boolean(forceRescan),
    }, { timeoutMs: 180000 });
    if (res && Array.isArray(res.environments)) {
      tpDistEnvsCache = res.environments;
    }
    if (res && res.node_scans) {
      tpNodeScansCache = res.node_scans;
    }
    await Promise.all([
      loadEnvironments().catch(() => null),
      loadTpDistributedEnvs().catch(() => null),
      reloadTpManagedPyVersions().catch(() => null),
      loadWorkers().catch(() => null),
    ]);
    if (workerId) ensureEnvNodeFilterOption(workerId);
    renderTpDistEnvTable();
    showToast("✓ 已完成 " + (workerId || "全部节点") + " 的 Python / Node.js 环境自动识别");
    return res;
  } catch (err) {
    if (banner) {
      banner.hidden = false;
      banner.textContent = "自动探测节点环境失败：" + (err && err.message ? err.message : String(err));
    }
    throw err;
  } finally {
    tpEnvDiscoverBusy = false;
    if (discoverBtn) discoverBtn.disabled = !operator();
  }
}

async function openNodeEnvironmentsAndDiscover(workerId) {
  showPage("environments");
  if ($("tp-dist-env-filter")) $("tp-dist-env-filter").value = "";
  if ($("tp-dist-env-state-filter")) $("tp-dist-env-state-filter").value = "";
  if ($("tp-dist-env-kind-filter")) $("tp-dist-env-kind-filter").value = "";
  ensureEnvNodeFilterOption(workerId);
  tpPagerStates.envs.page = 1;
  renderTpDistEnvTable();
  const existingForNode = tpDistEnvsCache.filter((e) => e.worker_id === workerId);
  const hasScan = Boolean(tpNodeScansCache && tpNodeScansCache[workerId]);
  if (!existingForNode.length || !hasScan) {
    await discoverNodeEnvironmentsNow(workerId, false).catch(fail);
  }
}

function renderTpNodeScanBanner(selectedNode) {
  const banner = $("tp-node-env-scan-banner");
  if (!banner) return;
  banner.textContent = "";
  const targetWids = selectedNode ? [selectedNode] : Object.keys(tpNodeScansCache || {});
  if (!targetWids.length) {
    banner.hidden = true;
    return;
  }
  const scans = targetWids.map((wid) => ({ wid, scan: (tpNodeScansCache || {})[wid] })).filter((x) => x.scan);
  if (!scans.length) {
    if (!selectedNode) {
      banner.hidden = true;
      return;
    }
    banner.hidden = false;
    const head = document.createElement("div");
    head.className = "tp-node-scan-head";
    const txt = document.createElement("strong");
    txt.textContent = "🖥 节点 " + selectedNode + " 尚未缓存环境快照，可点击右侧按钮实时探测识别本机 Python 与 Node.js 环境";
    head.appendChild(txt);
    head.appendChild(button("🔍 立即扫描识别 " + selectedNode, () => discoverNodeEnvironmentsNow(selectedNode, true), true, "secondary-button"));
    banner.appendChild(head);
    return;
  }
  banner.hidden = false;
  let totalPy = 0;
  let totalNode = 0;
  const chips = document.createElement("div");
  chips.className = "tp-node-scan-chips";
  for (const { wid, scan } of scans) {
    const pys = scan.pythons || [];
    const nds = scan.nodes || [];
    totalPy += pys.length;
    totalNode += nds.length;
    for (const p of pys) {
      const chip = document.createElement("span");
      chip.className = "tp-path-chip";
      chip.textContent = (selectedNode ? "" : ("[" + wid + "] ")) + "🐍 Python " + p.version + " · " + p.path;
      chips.appendChild(chip);
    }
    for (const n of nds) {
      const chip = document.createElement("span");
      chip.className = "tp-path-chip";
      chip.textContent = (selectedNode ? "" : ("[" + wid + "] ")) + "🟩 Node.js v" + n.version + (n.npm_version ? (" (npm " + n.npm_version + ")") : "") + " · " + n.path;
      chips.appendChild(chip);
    }
  }
  const head = document.createElement("div");
  head.className = "tp-node-scan-head";
  const title = document.createElement("strong");
  title.textContent = (selectedNode ? ("🖥 节点 " + selectedNode + " 自动识别环境清单：") : "🖥 集群节点已自动识别环境汇总：")
    + "🐍 Python 环境 " + totalPy + " 个 · 🟩 Node.js 环境 " + totalNode + " 个";
  const rescanBtn = button(
    selectedNode ? ("🔍 重新扫描 " + selectedNode) : "🔍 重新扫描全部节点",
    () => discoverNodeEnvironmentsNow(selectedNode || "", true),
    true,
    "secondary-button"
  );
  head.appendChild(title);
  head.appendChild(rescanBtn);
  banner.appendChild(head);
  banner.appendChild(chips);
}

async function loadTpDistributedEnvs() {
  if (!IS_REAL_BROWSER) return;
  const res = await request("/api/v1/environments/distributed").catch(() => null);
  if (!res) return;
  tpDistEnvsCache = res.environments || [];
  tpNodeScansCache = res.node_scans || {};
  if (Array.isArray(tpDistEnvsCache) && tpDistEnvsCache.length) {
    const byId = new Map((cache.runtimes || []).map((r) => [r.profile_id, r]));
    for (const e of tpDistEnvsCache) {
      if (e && e.profile_id) {
        byId.set(e.profile_id, Object.assign({}, byId.get(e.profile_id) || {}, e));
      }
    }
    cache.runtimes = [...byId.values()];
  }
  if (res.active_pypi_mirror && $("tp-active-pypi-pill")) {
    $("tp-active-pypi-pill").textContent = "默认 PyPI 源: " + res.active_pypi_mirror.key + " (" + res.active_pypi_mirror.url + ")";
  }
  if (res.active_npm_mirror && $("tp-active-npm-pill")) {
    $("tp-active-npm-pill").textContent = "默认 npm 源: " + res.active_npm_mirror.key + " (" + res.active_npm_mirror.url + ")";
  }
  if (typeof renderTaskPyroDashboardPanes === "function") renderTaskPyroDashboardPanes();
  const nSel = $("tp-dist-env-node-filter");
  if (nSel) {
    const prev = nSel.value;
    nSel.textContent = "";
    const baseOpt = document.createElement("option");
    baseOpt.value = "";
    baseOpt.textContent = "所有节点";
    nSel.appendChild(baseOpt);
    const seenW = new Set();
    for (const w of (cache.workers || [])) seenW.add(w.worker_id);
    for (const e of tpDistEnvsCache) seenW.add(e.worker_id);
    for (const wid of seenW) {
      const o = document.createElement("option");
      o.value = wid;
      o.textContent = wid;
      nSel.appendChild(o);
    }
    if ([...seenW].includes(prev)) nSel.value = prev;
  }
  renderTpDistEnvTable();
  if (typeof renderTpDistributionNodes === "function") renderTpDistributionNodes();
}

function renderTpDistEnvTable() {
  const tbody = $("tp-dist-env-tbody");
  if (!tbody) return;
  tbody.textContent = "";
  const q = String($("tp-dist-env-filter") ? $("tp-dist-env-filter").value : "").trim().toLowerCase();
  const kindF = $("tp-dist-env-kind-filter") ? $("tp-dist-env-kind-filter").value : "";
  const stateF = $("tp-dist-env-state-filter") ? $("tp-dist-env-state-filter").value : "";
  const nodeF = $("tp-dist-env-node-filter") ? $("tp-dist-env-node-filter").value : "";
  renderTpNodeScanBanner(nodeF);

  const rows = tpDistEnvsCache.filter((e) => {
    const hay = [
      e.profile_id, e.worker_id, e.python_version, e.python_path, e.node_version, e.node_path, e.display_note,
      ...(e.pip_packages || []), ...(e.npm_packages || []),
    ].map((x) => String(x || "").toLowerCase()).join(" ");
    if (q && !hay.includes(q)) return false;
    if (kindF && e.env_kind !== kindF) return false;
    if (stateF && e.status !== stateF) return false;
    if (nodeF && e.worker_id !== nodeF) return false;
    return true;
  });

  if (!rows.length) {
    const tr = document.createElement("tr");
    const td = document.createElement("td");
    td.colSpan = 9;
    td.className = "empty-state";
    td.textContent = nodeF
      ? ("当前节点 " + nodeF + " 暂无匹配环境，可点击上方「🔍 自动识别节点环境」扫描本机 Python 与 Node.js。")
      : "暂无运行环境，点击右上角「🔍 自动识别节点环境」或「+ 创建环境」开始。";
    tr.appendChild(td);
    tbody.appendChild(tr);
    if (typeof renderTpStandardPager === "function") renderTpStandardPager("tp-env-pager-bar", 0, tpPagerStates.envs, renderTpDistEnvTable);
    return;
  }

  const pagedEnvs = typeof sliceByTpPager === "function" ? sliceByTpPager(rows, tpPagerStates.envs) : rows;
  if (typeof renderTpStandardPager === "function") renderTpStandardPager("tp-env-pager-bar", rows.length, tpPagerStates.envs, renderTpDistEnvTable);
  for (const e of pagedEnvs) {
    const tr = document.createElement("tr");
    const nameBox = document.createElement("div");
    const st = document.createElement("strong");
    st.textContent = e.profile_id;
    const sm = document.createElement("div");
    sm.className = "panel-meta";
    sm.textContent = (e.display_note ? (e.display_note + " · ") : "") + "登记于 " + formatMasterTime(e.created_at || "");
    nameBox.appendChild(st);
    nameBox.appendChild(sm);

    const stBadge = document.createElement("span");
    stBadge.className = "tp-pill " + (e.enabled ? "tp-pill-green" : "tp-pill-amber");
    stBadge.textContent = e.enabled ? "✓ 就绪" : "已停用";
    const stCellWrap = document.createElement("div");
    stCellWrap.className = "row-actions";
    stCellWrap.appendChild(stBadge);
    if (e.protected) {
      const protChip = document.createElement("span");
      protChip.className = "tp-prot-badge";
      protChip.textContent = "🛡 保护";
      protChip.title = e.protect_reason || "系统/运行中环境受保护";
      stCellWrap.appendChild(protChip);
    }

    const verBox = document.createElement("div");
    verBox.className = "row-actions";
    if (e.python_version || e.python_path) {
      const pyBadge = document.createElement("span");
      pyBadge.className = "tp-pill tp-pill-blue";
      pyBadge.textContent = "Python " + (e.python_version || "3.10");
      verBox.appendChild(pyBadge);
    }
    if (e.node_version || e.node_path) {
      const ndBadge = document.createElement("span");
      ndBadge.className = "tp-pill tp-pill-green";
      ndBadge.textContent = "Node.js v" + String(e.node_version || "20.x").replace(/^v/i, "");
      verBox.appendChild(ndBadge);
    }

    const pathBox = document.createElement("div");
    pathBox.className = "tp-env-exec-stack";
    if (e.python_path) {
      const pyCode = document.createElement("code");
      pyCode.className = "tp-env-exec-code";
      pyCode.textContent = e.python_path;
      pyCode.title = e.python_path;
      pathBox.appendChild(pyCode);
    }
    if (e.node_path) {
      const ndCode = document.createElement("code");
      ndCode.className = "tp-env-exec-code";
      ndCode.textContent = e.node_path;
      ndCode.title = e.node_path;
      pathBox.appendChild(ndCode);
    }
    if (!e.python_path && !e.node_path) {
      pathBox.textContent = "-";
    }

    const nodeText = formatWorkerDisplayLabel(e.worker_id);

    const depWrap = document.createElement("div");
    depWrap.className = "tp-env-deps-row";
    const allDepNames = [
      ...(e.pip_packages || []).map((d) => String(d).split("==")[0]),
      ...(e.npm_packages || []).map((d) => String(d)),
    ].filter(Boolean);
    const totalDeps = Math.max(allDepNames.length, (e.pip_count || 0) + (e.npm_count || 0));
    if (!allDepNames.length) {
      const baseChip = document.createElement("span");
      baseChip.className = "tp-env-dep-chip";
      baseChip.textContent = e.env_kind === "node" ? "Node 内置库" : "pip / 标准库";
      depWrap.appendChild(baseChip);
    } else {
      const shownDeps = allDepNames.slice(0, 2);
      for (const pd of shownDeps) {
        const dc = document.createElement("span");
        dc.className = "tp-env-dep-chip";
        dc.textContent = pd;
        dc.title = pd;
        depWrap.appendChild(dc);
      }
      const extra = totalDeps - shownDeps.length;
      if (extra > 0) {
        const more = document.createElement("span");
        more.className = "tp-env-dep-more";
        more.textContent = "+" + extra;
        more.title = allDepNames.join(", ");
        depWrap.appendChild(more);
      }
    }

    const collabSpan = document.createElement("span");
    collabSpan.textContent = "👥 " + ((e.collaborators || []).length);

    const dotsBtn = document.createElement("button");
    dotsBtn.type = "button";
    dotsBtn.className = "tp-dots-btn";
    dotsBtn.title = "打开操作菜单";
    dotsBtn.setAttribute("aria-label", "打开操作菜单");
    dotsBtn.textContent = "⋯";
    dotsBtn.addEventListener("click", (ev) => {
      ev.stopPropagation();
      openTpEnvRowPopover(e, dotsBtn);
    });

    for (const c of [nameBox, stCellWrap, verBox, pathBox, nodeText, depWrap, (e.task_count || 0) + " 总计", collabSpan, dotsBtn]) {
      const td = document.createElement("td");
      if (c && typeof c === "object" && c.tagName) td.appendChild(c);
      else td.textContent = String(c);
      tr.appendChild(td);
    }
    tbody.appendChild(tr);
  }
}

if ($("tp-dist-env-filter")) {
  $("tp-dist-env-filter").addEventListener("input", () => debounceUiInput("dist-envs", () => { tpPagerStates.envs.page = 1; renderTpDistEnvTable(); }));
}
for (const fid of ["tp-dist-env-kind-filter", "tp-dist-env-state-filter", "tp-dist-env-node-filter"]) {
  if ($(fid)) {
    $(fid).addEventListener("change", () => { tpPagerStates.envs.page = 1; renderTpDistEnvTable(); });
  }
}
if ($("tp-dist-env-reset-btn")) {
  $("tp-dist-env-reset-btn").addEventListener("click", () => {
    for (const fid of ["tp-dist-env-filter", "tp-dist-env-kind-filter", "tp-dist-env-state-filter", "tp-dist-env-node-filter"]) {
      if ($(fid)) $(fid).value = "";
    }
    tpPagerStates.envs.page = 1;
    renderTpDistEnvTable();
  });
}
if ($("tp-discover-envs-top-btn")) {
  $("tp-discover-envs-top-btn").addEventListener("click", () => {
    const curNode = $("tp-dist-env-node-filter") ? $("tp-dist-env-node-filter").value : "";
    discoverNodeEnvironmentsNow(curNode, true).catch(fail);
  });
}

/* --- Smart Mirror Manager Modal (PyPI + npm) --- */
async function openTpMirrorsModal() {
  if ($("tp-mr-status")) $("tp-mr-status").textContent = "";
  if ($("tp-mirrors-modal")) $("tp-mirrors-modal").hidden = false;
  tpMirrorsCache = await request("/api/v1/environments/mirrors").catch(() => ({ pypi: [], npm: [] }));
  renderTpMirrorsModal();
}

function renderTpMirrorsModal() {
  if ($("tp-mr-tab-pypi")) $("tp-mr-tab-pypi").classList.toggle("active", tpMirrorActiveTab === "pypi");
  if ($("tp-mr-tab-npm")) $("tp-mr-tab-npm").classList.toggle("active", tpMirrorActiveTab === "npm");
  const box = $("tp-mr-list");
  if (!box) return;
  box.textContent = "";
  const items = tpMirrorsCache[tpMirrorActiveTab] || [];
  const tbl = document.createElement("table");
  const thead = document.createElement("thead");
  const hr = document.createElement("tr");
  for (const h of ["源名称", "源地址", "描述", "默认", "操作"]) {
    const th = document.createElement("th");
    th.textContent = h;
    hr.appendChild(th);
  }
  thead.appendChild(hr);
  tbl.appendChild(thead);
  const tbody = document.createElement("tbody");
  for (const m of items) {
    const tr = document.createElement("tr");
    const chkBtn = button("✓", async () => {
      if (!m.is_default) {
        tpMirrorsCache = await post("/api/v1/environments/mirrors", {
          ecosystem: tpMirrorActiveTab, key: m.key, url: m.url, description: m.description, is_default: true,
        });
        renderTpMirrorsModal();
        await loadTpDistributedEnvs();
        showToast("已将 " + m.key + " 设为默认镜像源");
      }
    }, true, "secondary-button tp-mr-check-btn" + (m.is_default ? " active" : ""));
    chkBtn.title = "设为默认镜像源";
    chkBtn.setAttribute("aria-label", "设为默认镜像源");
    const delBtn = button("🗑", async () => {
      if (m.builtin) {
        showToast("内置官方推荐镜像源不可删除", "warn");
        return;
      }
      tpMirrorsCache = await post("/api/v1/environments/mirrors/delete", { ecosystem: tpMirrorActiveTab, key: m.key });
      renderTpMirrorsModal();
      await loadTpDistributedEnvs();
    }, true, "danger-button tp-icon-act-btn");
    delBtn.title = "删除镜像源";
    delBtn.setAttribute("aria-label", "删除镜像源");
    for (const c of [m.key, m.url, m.description || "-", chkBtn, delBtn]) {
      const td = document.createElement("td");
      if (c && typeof c === "object" && c.tagName) td.appendChild(c);
      else td.textContent = String(c);
      tr.appendChild(td);
    }
    tbody.appendChild(tr);
  }
  tbl.appendChild(tbody);
  box.appendChild(tbl);
}

if ($("tp-mr-cancel-btn")) {
  $("tp-mr-cancel-btn").addEventListener("click", () => { if ($("tp-mirrors-modal")) $("tp-mirrors-modal").hidden = true; });
}
if ($("tp-mr-save-close-btn")) {
  $("tp-mr-save-close-btn").addEventListener("click", async () => {
    const k = ($("tp-mr-custom-key") ? $("tp-mr-custom-key").value : "").trim().toLowerCase();
    const u = ($("tp-mr-custom-url") ? $("tp-mr-custom-url").value : "").trim();
    if (k || u) {
      if (!k || !u) {
        fail(new Error("请填写完整的自定义镜像源标识与 https:// 地址"), $("tp-mr-status"));
        return;
      }
      const d = ($("tp-mr-custom-desc") ? $("tp-mr-custom-desc").value : "").trim() || "企业自定义镜像源";
      try {
        clearError();
        tpMirrorsCache = await post("/api/v1/environments/mirrors", {
          ecosystem: tpMirrorActiveTab, key: k, url: u, description: d, is_default: true,
        });
        if ($("tp-mr-custom-key")) $("tp-mr-custom-key").value = "";
        if ($("tp-mr-custom-url")) $("tp-mr-custom-url").value = "";
        if ($("tp-mr-custom-desc")) $("tp-mr-custom-desc").value = "";
        renderTpMirrorsModal();
        await loadTpDistributedEnvs();
        showToast("已保存并启用自定义镜像源 " + k);
      } catch (err) {
        fail(err, $("tp-mr-status"));
        return;
      }
    }
    if ($("tp-mirrors-modal")) $("tp-mirrors-modal").hidden = true;
  });
}

if ($("tp-open-mirrors-btn")) $("tp-open-mirrors-btn").addEventListener("click", openTpMirrorsModal);
if ($("tp-mr-close")) $("tp-mr-close").addEventListener("click", () => { if ($("tp-mirrors-modal")) $("tp-mirrors-modal").hidden = true; });
if ($("tp-mr-tab-pypi")) $("tp-mr-tab-pypi").addEventListener("click", () => { tpMirrorActiveTab = "pypi"; renderTpMirrorsModal(); });
if ($("tp-mr-tab-npm")) $("tp-mr-tab-npm").addEventListener("click", () => { tpMirrorActiveTab = "npm"; renderTpMirrorsModal(); });
if ($("tp-mr-add-btn")) {
  $("tp-mr-add-btn").addEventListener("click", async () => {
    const k = ($("tp-mr-custom-key") ? $("tp-mr-custom-key").value : "").trim().toLowerCase();
    const u = ($("tp-mr-custom-url") ? $("tp-mr-custom-url").value : "").trim();
    const d = ($("tp-mr-custom-desc") ? $("tp-mr-custom-desc").value : "").trim() || "企业自定义镜像源";
    if (!k || !u) {
      fail(new Error("请填写自定义镜像源标识与 https:// 地址"), $("tp-mr-status"));
      return;
    }
    try {
      clearError();
      tpMirrorsCache = await post("/api/v1/environments/mirrors", {
        ecosystem: tpMirrorActiveTab, key: k, url: u, description: d, is_default: true,
      });
      if ($("tp-mr-custom-key")) $("tp-mr-custom-key").value = "";
      if ($("tp-mr-custom-url")) $("tp-mr-custom-url").value = "";
      if ($("tp-mr-custom-desc")) $("tp-mr-custom-desc").value = "";
      renderTpMirrorsModal();
      await loadTpDistributedEnvs();
      showToast("已添加并启用自定义镜像源 " + k);
    } catch (err) {
      fail(err, $("tp-mr-status"));
    }
  });
}

/* --- Create Distributed Environment Modal (Python + Node.js + Multi-Node + Collaborators) --- */
function syncTpCdeStackVisibility() {
  const nodeChecked = $("tp-cde-enable-node-chk") ? $("tp-cde-enable-node-chk").checked : false;
  if ($("tp-cde-stack")) $("tp-cde-stack").value = nodeChecked ? "python+node" : "python";
  const st = $("tp-cde-stack") ? $("tp-cde-stack").value : "python";
  if ($("tp-cde-py-section")) $("tp-cde-py-section").hidden = (st === "node");
  if ($("tp-cde-node-section")) $("tp-cde-node-section").hidden = (st === "python");
}
if ($("tp-cde-enable-node-chk")) $("tp-cde-enable-node-chk").addEventListener("change", syncTpCdeStackVisibility);

async function openTpCreateDistEnvModal() {
  await loadTaskPyroUsers().catch(() => null);
  const wSel = $("tp-cde-worker-select");
  if (wSel) {
    wSel.textContent = "";
    const workers = (cache.workers && cache.workers.length) ? cache.workers : [];
    for (const w of workers) {
      const o = document.createElement("option");
      o.value = w.worker_id;
      o.textContent = formatWorkerDisplayLabel(w.worker_id) + (w.online ? " (在线)" : " (离线)");
      wSel.appendChild(o);
    }
    if (workers.length > 1) {
      const oAll = document.createElement("option");
      oAll.value = "__ALL_ONLINE__";
      oAll.textContent = "⚡ 全部在线节点同步创建 (" + workers.filter((x) => x.online).length + " 台)";
      wSel.appendChild(oAll);
    }
    const defW = getDefaultWorkerId();
    if (defW) wSel.value = defW;
  }
  const wBox = $("tp-cde-workers-box");
  if (wBox) {
    wBox.textContent = "";
    for (const w of (cache.workers || [])) {
      const lbl = document.createElement("label");
      lbl.className = "tp-chk-row";
      const cb = document.createElement("input");
      cb.type = "checkbox";
      cb.value = w.worker_id;
      cb.checked = Boolean(w.online);
      const sp = document.createElement("span");
      sp.textContent = w.worker_id + (w.online ? " (在线)" : " (离线)");
      lbl.appendChild(cb);
      lbl.appendChild(sp);
      wBox.appendChild(lbl);
    }
  }
  const cBox = $("tp-cde-collabs-box");
  if (cBox) {
    cBox.textContent = "";
    const nonAdmins = (cache.tpUsers || []).filter((u) => u.role !== "admin");
    if (!nonAdmins.length) {
      const sm = document.createElement("small");
      sm.textContent = "管理员默认拥有全部权限；添加普通团队用户后可在此勾选协同授权。";
      cBox.appendChild(sm);
    } else {
      for (const u of nonAdmins) {
        const lbl = document.createElement("label");
        lbl.className = "tp-chk-row";
        const cb = document.createElement("input");
        cb.type = "checkbox";
        cb.value = u.username;
        const sp = document.createElement("span");
        sp.textContent = u.name + " (" + u.username + ")";
        lbl.appendChild(cb);
        lbl.appendChild(sp);
        cBox.appendChild(lbl);
      }
    }
  }
  syncTpCdeStackVisibility();
  if ($("tp-cde-status")) $("tp-cde-status").textContent = "";
  if ($("tp-create-dist-env-modal")) $("tp-create-dist-env-modal").hidden = false;
}

if ($("tp-open-create-env-btn")) $("tp-open-create-env-btn").addEventListener("click", openTpCreateDistEnvModal);
if ($("tp-cde-stack")) $("tp-cde-stack").addEventListener("change", syncTpCdeStackVisibility);
for (const cid of ["tp-cde-close", "tp-cde-cancel"]) {
  if ($(cid)) $(cid).addEventListener("click", () => { if ($("tp-create-dist-env-modal")) $("tp-create-dist-env-modal").hidden = true; });
}
if ($("tp-cde-submit")) {
  $("tp-cde-submit").addEventListener("click", async () => {
    const btn = $("tp-cde-submit");
    if (btn && btn.dataset.busy) return;
    const envName = ($("tp-cde-name") ? $("tp-cde-name").value : "").trim();
    const stack = $("tp-cde-stack") ? $("tp-cde-stack").value : "python+node";
    const wSel = $("tp-cde-worker-select");
    let chosenWorkers = [];
    if (wSel && wSel.value === "__ALL_ONLINE__") {
      chosenWorkers = (cache.workers || []).filter((w) => w.online).map((w) => w.worker_id);
    } else if (wSel && wSel.value) {
      chosenWorkers = [wSel.value];
    } else {
      const wBox = $("tp-cde-workers-box");
      chosenWorkers = wBox ? [...wBox.querySelectorAll("input[type='checkbox']:checked")].map((c) => c.value) : (getDefaultWorkerId() ? [getDefaultWorkerId()] : []);
    }
    const cBox = $("tp-cde-collabs-box");
    const chosenCollabs = cBox ? [...cBox.querySelectorAll("input[type='checkbox']:checked")].map((c) => c.value) : [];
    if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,44}$/.test(envName)) {
      fail(new Error("请输入合法的环境名称（字母或数字开头，如 spider-py-node）"), $("tp-cde-status"));
      return;
    }
    if (!chosenWorkers.length) {
      fail(new Error("请至少勾选一个目标工作节点"), $("tp-cde-status"));
      return;
    }
    if (btn) {
      btn.dataset.busy = "true";
      btn.disabled = true;
    }
    try {
      clearError();
      if ($("tp-cde-status")) $("tp-cde-status").textContent = "正在跨 " + chosenWorkers.length + " 台节点创建分布式环境并登记依赖…";
      const res = await post("/api/v1/environments/distributed", {
        env_name: envName,
        worker_ids: chosenWorkers,
        python_enabled: stack !== "node",
        python_version: $("tp-cde-py-ver") ? $("tp-cde-py-ver").value : "3.11",
        python_path: ($("tp-cde-py-path") ? $("tp-cde-py-path").value : "").trim(),
        pip_packages_spec: $("tp-cde-pip-deps") ? $("tp-cde-pip-deps").value : "",
        node_enabled: stack !== "python",
        node_version: $("tp-cde-node-ver") ? $("tp-cde-node-ver").value : "20.11",
        node_path: ($("tp-cde-node-path") ? $("tp-cde-node-path").value : "").trim(),
        npm_packages_spec: $("tp-cde-npm-deps") ? $("tp-cde-npm-deps").value : "",
        collaborator_usernames: chosenCollabs,
      }, { timeoutMs: 180000 });
      if ($("tp-create-dist-env-modal")) $("tp-create-dist-env-modal").hidden = true;
      if (res.physical_provisioned === false) {
        showToast("已在 " + res.count + " 台节点登记环境「" + envName + "」，但节点侧 venv 未创建（只读/权限受限），请检查节点写权限", "warn");
      } else {
        showToast("已在 " + res.count + " 台节点上成功创建分布式环境「" + envName + "」");
      }
      await loadEnvironments();
    } catch (err) {
      fail(err, $("tp-cde-status"));
    } finally {
      if (btn) {
        delete btn.dataset.busy;
        btn.disabled = !operator();
      }
    }
  });
}

/* --- Cross-Node Sync Environment Modal --- */
function openTpSyncEnvModal(profileId, sourceWorkerId) {
  tpSyncSourceProfile = profileId;
  if ($("tp-se-title")) $("tp-se-title").textContent = "🔄 跨节点同步环境 · " + profileId;
  const box = $("tp-se-workers-box");
  if (box) {
    box.textContent = "";
    for (const w of (cache.workers || [])) {
      if (w.worker_id === sourceWorkerId) continue;
      const lbl = document.createElement("label");
      lbl.className = "tp-chk-row";
      const cb = document.createElement("input");
      cb.type = "checkbox";
      cb.value = w.worker_id;
      cb.checked = Boolean(w.online);
      const sp = document.createElement("span");
      sp.textContent = "同步至节点 " + w.worker_id + " (" + (w.os || "linux") + ")";
      lbl.appendChild(cb);
      lbl.appendChild(sp);
      box.appendChild(lbl);
    }
  }
  if ($("tp-se-status")) $("tp-se-status").textContent = "";
  if ($("tp-sync-env-modal")) $("tp-sync-env-modal").hidden = false;
}

for (const cid of ["tp-se-close", "tp-se-cancel"]) {
  if ($(cid)) $(cid).addEventListener("click", () => { if ($("tp-sync-env-modal")) $("tp-sync-env-modal").hidden = true; });
}
if ($("tp-se-submit")) {
  $("tp-se-submit").addEventListener("click", async () => {
    const btn = $("tp-se-submit");
    if (btn && btn.dataset.busy) return;
    const box = $("tp-se-workers-box");
    const targets = box ? [...box.querySelectorAll("input[type='checkbox']:checked")].map((c) => c.value) : [];
    if (!targets.length) {
      fail(new Error("请至少勾选一个要同步的目标工作节点"), $("tp-se-status"));
      return;
    }
    if (btn) {
      btn.dataset.busy = "true";
      btn.disabled = true;
    }
    try {
      clearError();
      if ($("tp-se-status")) $("tp-se-status").textContent = "正在将 Python/Node 配置与依赖克隆同步至目标节点…";
      const res = await post("/api/v1/environments/runtimes/" + segment(tpSyncSourceProfile) + "/sync-nodes", {
        target_worker_ids: targets,
      }, { timeoutMs: 180000 });
      if ($("tp-sync-env-modal")) $("tp-sync-env-modal").hidden = true;
      showToast("已将环境同步复制至 " + res.count + " 台节点");
      await loadEnvironments();
    } catch (err) {
      fail(err, $("tp-se-status"));
    } finally {
      if (btn) {
        delete btn.dataset.busy;
        btn.disabled = !operator();
      }
    }
  });
}

/* ========================================================================
 * r50: All 10 SpiderPro Full Parity Features (Frontend Wiring)
 * ======================================================================== */

/* --- 1, 2, 3: Environment Web Shell + Install Logs + Proxy/Offline/Delete + Mirror Speed Test --- */
let tpEnvShellCurrent = null;
let tpEnvShellHistory = [];
let tpEnvShellHistIdx = -1;
let tpEnvShellAbortCtrl = null;
let tpEnvShellRunSeq = 0;
let tpEnvInstallLogsSeq = 0;

function switchTpEnvShellTab(tabName) {
  for (const [tid, pid, key] of [
    ["tp-es-tab-shell", "tp-es-pane-shell", "shell"],
    ["tp-es-tab-logs", "tp-es-pane-logs", "logs"],
    ["tp-es-tab-edit", "tp-es-pane-edit", "edit"],
  ]) {
    if ($(tid)) $(tid).classList.toggle("active", tabName === key);
    if ($(pid)) $(pid).hidden = (tabName !== key);
  }
  if (tabName === "logs" && tpEnvShellCurrent) {
    loadTpEnvInstallLogsNow(tpEnvShellCurrent.profile_id);
  }
}

async function openTpEnvShellModal(envObj, initialTab = "shell") {
  tpEnvShellRunSeq += 1;
  tpEnvInstallLogsSeq += 1;
  if (tpEnvShellAbortCtrl) {
    try { tpEnvShellAbortCtrl.abort(); } catch (_) {}
    tpEnvShellAbortCtrl = null;
  }
  tpEnvShellCurrent = envObj;
  const isShell = initialTab === "shell";
  const hasNode = Boolean(envObj && (envObj.node_path || envObj.env_kind === "node" || envObj.env_kind === "python+node"));
  const isNodeOnly = Boolean(envObj && (envObj.env_kind === "node" || (!envObj.python_path && envObj.node_path)));
  const defaultCmd = isNodeOnly ? "npm list" : "pip list";
  if ($("tp-es-title")) {
    $("tp-es-title").textContent = isShell
      ? "Shell 终端（虚拟环境）"
      : (initialTab === "logs" ? ("安装与同步日志 · " + envObj.profile_id) : ("环境配置管理 · " + envObj.profile_id));
  }
  if ($("tp-es-mode-tabs")) $("tp-es-mode-tabs").hidden = false;
  if ($("tp-es-env-name-lbl")) $("tp-es-env-name-lbl").textContent = envObj.profile_id;
  if ($("tp-es-prompt-prefix")) $("tp-es-prompt-prefix").textContent = "(" + envObj.profile_id + ") $";
  if ($("tp-es-cwd-lbl")) $("tp-es-cwd-lbl").textContent = "默认虚拟环境目录";
  if ($("tp-es-sub")) $("tp-es-sub").textContent = "节点 " + envObj.worker_id + " · " + (envObj.python_path || envObj.node_path || "");
  if ($("tp-es-note-input")) $("tp-es-note-input").value = envObj.display_note || "";
  if ($("tp-es-proxy-input")) $("tp-es-proxy-input").value = envObj.http_proxy || "";
  if ($("tp-es-edit-status")) $("tp-es-edit-status").textContent = "";
  if ($("tp-es-quick-node-btn")) $("tp-es-quick-node-btn").hidden = !hasNode;
  if ($("tp-es-workdir-input")) $("tp-es-workdir-input").value = "";
  if ($("tp-es-timeout-input")) $("tp-es-timeout-input").value = "120";
  if ($("tp-es-cmd-input")) $("tp-es-cmd-input").value = defaultCmd;
  if ($("tp-es-stop-btn")) $("tp-es-stop-btn").disabled = true;
  if ($("tp-es-run-btn")) $("tp-es-run-btn").disabled = !operator();
  if ($("tp-es-shell-out")) $("tp-es-shell-out").textContent = "终端连接已建立\n已连接: " + envObj.profile_id + (operator() ? "\n" : "\n[只读权限] 当前账号为只读角色，无法在远端节点执行 Shell 命令。\n");
  switchTpEnvShellTab(initialTab);
  if ($("tp-env-shell-modal")) $("tp-env-shell-modal").hidden = false;
  if (initialTab === "shell" && operator()) await runTpEnvShellCommandNow(defaultCmd);
}

async function runTpEnvShellCommandNow(overrideCmd) {
  if (!tpEnvShellCurrent) return;
  if (!operator()) {
    showToast("只读账号无法在节点执行 Shell 命令", "warn");
    return;
  }
  const cmd = (overrideCmd || ($("tp-es-cmd-input") ? $("tp-es-cmd-input").value : "")).trim();
  if (!cmd) return;
  tpEnvShellHistory.push(cmd);
  tpEnvShellHistIdx = tpEnvShellHistory.length;
  if ($("tp-es-cmd-input")) $("tp-es-cmd-input").value = cmd;
  const workdirVal = ($("tp-es-workdir-input") ? $("tp-es-workdir-input").value : "").trim();
  const rawTimeout = Number($("tp-es-timeout-input") ? $("tp-es-timeout-input").value : 120);
  const timeoutSec = Math.max(5, Math.min(600, Number.isFinite(rawTimeout) ? Math.round(rawTimeout) : 120));
  const outBox = $("tp-es-shell-out");
  const profileId = tpEnvShellCurrent.profile_id;
  if (tpEnvShellAbortCtrl) {
    try { tpEnvShellAbortCtrl.abort(); } catch (_) {}
  }
  const runSeq = ++tpEnvShellRunSeq;
  const ctrl = typeof AbortController !== "undefined" ? new AbortController() : null;
  tpEnvShellAbortCtrl = ctrl;
  if ($("tp-es-stop-btn")) $("tp-es-stop-btn").disabled = false;
  if ($("tp-es-run-btn")) $("tp-es-run-btn").disabled = true;
  try {
    const res = await post(
      "/api/v1/environments/runtimes/" + segment(profileId) + "/shell",
      { command: cmd, workdir: workdirVal, timeout_sec: timeoutSec },
      ctrl ? { signal: ctrl.signal, timeoutMs: timeoutSec * 1000 + 10000 } : { timeoutMs: timeoutSec * 1000 + 10000 },
    );
    if (tpEnvShellAbortCtrl !== ctrl || runSeq !== tpEnvShellRunSeq) return;
    if (outBox) {
      const prevTxt = outBox.textContent || "";
      outBox.textContent = prevTxt
        + "(" + profileId + ") $ " + res.command + "\n"
        + (res.output || "(无输出)") + "\n"
        + "命令结束，退出码: " + res.exit_code + "\n[exit " + res.exit_code + "]\n\n";
      outBox.scrollTop = outBox.scrollHeight;
    }
  } catch (err) {
    if (tpEnvShellAbortCtrl === ctrl && runSeq === tpEnvShellRunSeq) {
      if (outBox) outBox.textContent += "[ERROR] " + (err.message || String(err)) + "\n";
    }
  } finally {
    if (tpEnvShellAbortCtrl === ctrl && runSeq === tpEnvShellRunSeq) {
      tpEnvShellAbortCtrl = null;
      if ($("tp-es-stop-btn")) $("tp-es-stop-btn").disabled = true;
      if ($("tp-es-run-btn")) $("tp-es-run-btn").disabled = !operator();
    }
  }
}
if ($("tp-es-clear-btn")) {
  $("tp-es-clear-btn").addEventListener("click", () => {
    if ($("tp-es-shell-out")) $("tp-es-shell-out").textContent = "";
  });
}
if ($("tp-es-workdir-input")) {
  $("tp-es-workdir-input").addEventListener("input", () => {
    if ($("tp-es-cwd-lbl")) $("tp-es-cwd-lbl").textContent = $("tp-es-workdir-input").value.trim() || "默认虚拟环境目录";
  });
}
if ($("tp-es-cmd-input")) {
  $("tp-es-cmd-input").addEventListener("keydown", (ev) => {
    if (ev.key === "Enter") {
      ev.preventDefault();
      runTpEnvShellCommandNow();
    } else if (ev.key === "ArrowUp" && tpEnvShellHistory.length) {
      ev.preventDefault();
      tpEnvShellHistIdx = Math.max(0, tpEnvShellHistIdx - 1);
      $("tp-es-cmd-input").value = tpEnvShellHistory[tpEnvShellHistIdx] || "";
    } else if (ev.key === "ArrowDown" && tpEnvShellHistory.length) {
      ev.preventDefault();
      tpEnvShellHistIdx = Math.min(tpEnvShellHistory.length, tpEnvShellHistIdx + 1);
      $("tp-es-cmd-input").value = tpEnvShellHistory[tpEnvShellHistIdx] || "";
    } else if (ev.ctrlKey && String(ev.key || "").toLowerCase() === "l") {
      ev.preventDefault();
      if ($("tp-es-shell-out")) $("tp-es-shell-out").textContent = "";
    }
  });
}

async function loadTpEnvInstallLogsNow(profileId) {
  const box = $("tp-es-logs-out");
  if (!box) return;
  const seq = ++tpEnvInstallLogsSeq;
  box.textContent = "正在读取环境构建与依赖变更日志…";
  const res = await request("/api/v1/environments/runtimes/" + segment(profileId) + "/install-logs").catch((e) => ({ log_text: e.message }));
  if (seq !== tpEnvInstallLogsSeq || (tpEnvShellCurrent && tpEnvShellCurrent.profile_id !== profileId)) return;
  box.textContent = res.log_text || "暂无构建日志";
}

function closeTpEnvShellModal() {
  tpEnvShellRunSeq += 1;
  tpEnvInstallLogsSeq += 1;
  if (tpEnvShellAbortCtrl) {
    try { tpEnvShellAbortCtrl.abort(); } catch (_) {}
    tpEnvShellAbortCtrl = null;
  }
  tpEnvShellCurrent = null;
  if ($("tp-env-shell-modal")) $("tp-env-shell-modal").hidden = true;
}
if ($("tp-es-close")) {
  $("tp-es-close").addEventListener("click", closeTpEnvShellModal);
}
if ($("tp-es-stop-btn")) {
  $("tp-es-stop-btn").addEventListener("click", () => {
    if (!tpEnvShellAbortCtrl) return;
    tpEnvShellAbortCtrl.abort();
    if ($("tp-es-shell-out")) {
      $("tp-es-shell-out").textContent += "[中断] 已手动停止命令执行\n";
      $("tp-es-shell-out").scrollTop = $("tp-es-shell-out").scrollHeight;
    }
    showToast("已停止当前终端命令");
  });
}
if ($("tp-es-tab-shell")) $("tp-es-tab-shell").addEventListener("click", () => switchTpEnvShellTab("shell"));
if ($("tp-es-tab-logs")) $("tp-es-tab-logs").addEventListener("click", () => switchTpEnvShellTab("logs"));
if ($("tp-es-tab-edit")) $("tp-es-tab-edit").addEventListener("click", () => switchTpEnvShellTab("edit"));
if ($("tp-es-run-btn")) $("tp-es-run-btn").addEventListener("click", () => runTpEnvShellCommandNow());
if ($("tp-es-quick-node-btn")) $("tp-es-quick-node-btn").addEventListener("click", () => runTpEnvShellCommandNow("npm list"));
if ($("tp-es-save-cfg-btn")) {
  $("tp-es-save-cfg-btn").addEventListener("click", async () => {
    if (!tpEnvShellCurrent) return;
    try {
      await post("/api/v1/environments/runtimes/" + segment(tpEnvShellCurrent.profile_id) + "/admin", {
        action: "UPDATE",
        display_note: $("tp-es-note-input") ? $("tp-es-note-input").value : "",
        http_proxy: $("tp-es-proxy-input") ? $("tp-es-proxy-input").value : "",
      });
      if ($("tp-es-edit-status")) $("tp-es-edit-status").textContent = "✅ 已保存环境备注与装包代理设置";
      showToast("已更新环境配置");
      await loadTpDistributedEnvs();
    } catch (err) {
      fail(err, $("tp-es-edit-status"));
    }
  });
}
if ($("tp-es-upload-whl-btn")) {
  $("tp-es-upload-whl-btn").addEventListener("click", async () => {
    const btn = $("tp-es-upload-whl-btn");
    if (!tpEnvShellCurrent || (btn && btn.dataset.busy)) return;
    const targetProfileId = tpEnvShellCurrent.profile_id;
    const epoch = authEpoch;
    const wasModalVisible = Boolean($("tp-env-shell-modal") && !$("tp-env-shell-modal").hidden);
    const fileIn = $("tp-es-offline-file");
    const f = fileIn && fileIn.files && fileIn.files[0];
    if (!f) {
      fail(new Error("请先选择要上传的离线安装包 (.whl / .tgz / .tar.gz / .zip)"), $("tp-es-edit-status"));
      return;
    }
    if (f.size > 16 * 1024 * 1024) {
      fail(new Error("离线安装包大小不能超过 16 MiB"), $("tp-es-edit-status"));
      return;
    }
    if (btn) {
      btn.dataset.busy = "true";
      btn.disabled = true;
    }
    const fname = f.name;
    try {
      if ($("tp-es-edit-status")) $("tp-es-edit-status").textContent = "⏳ 正在编码并上传安装离线包 " + fname + " …";
      const buf = new Uint8Array(await f.arrayBuffer());
      if (epoch !== authEpoch || !tpEnvShellCurrent || tpEnvShellCurrent.profile_id !== targetProfileId || (wasModalVisible && $("tp-env-shell-modal") && $("tp-env-shell-modal").hidden)) {
        return;
      }
      const parts = [];
      for (let i = 0; i < buf.length; i += 0x8000) {
        parts.push(String.fromCharCode.apply(null, buf.subarray(i, i + 0x8000)));
      }
      const b64 = btoa(parts.join(""));
      await post("/api/v1/environments/runtimes/" + segment(targetProfileId) + "/admin", {
        action: "OFFLINE_PKG",
        offline_filename: fname,
        offline_content_b64: b64,
      }, { timeoutMs: 180000 });
      if (epoch === authEpoch && tpEnvShellCurrent && tpEnvShellCurrent.profile_id === targetProfileId) {
        if ($("tp-es-edit-status")) $("tp-es-edit-status").textContent = "✅ 已上传并安装离线包 " + fname;
      }
      showToast("已安装离线安装包 " + fname);
      await loadTpDistributedEnvs();
    } catch (err) {
      if (epoch === authEpoch && tpEnvShellCurrent && tpEnvShellCurrent.profile_id === targetProfileId) {
        fail(err, $("tp-es-edit-status"));
      }
    } finally {
      if (btn) {
        delete btn.dataset.busy;
        btn.disabled = !operator();
      }
    }
  });
}
if ($("tp-es-delete-env-btn")) {
  $("tp-es-delete-env-btn").addEventListener("click", async () => {
    const targetEnv = tpEnvShellCurrent;
    if (!targetEnv) return;
    try {
      const deleted = await deleteTpEnvironmentRowNow(targetEnv);
      if (deleted) closeTpEnvShellModal();
    } catch (err) {
      fail(err, $("tp-es-edit-status"));
    }
  });
}
if ($("tp-mr-speedtest-btn")) {
  $("tp-mr-speedtest-btn").addEventListener("click", async () => {
    const btn = $("tp-mr-speedtest-btn");
    if (btn && btn.dataset.busy) return;
    if (btn) {
      btn.dataset.busy = "true";
      btn.disabled = true;
    }
    if ($("tp-mr-status")) $("tp-mr-status").textContent = "正在实测各镜像源连接延迟…";
    try {
      const res = await post("/api/v1/environments/mirrors/speed-test", { ecosystem: tpMirrorActiveTab });
      const summary = (res.results || []).map((r) => r.key + ":" + (r.reachable ? (r.latency_ms + "ms") : "超时")).join(" · ");
      if ($("tp-mr-status")) $("tp-mr-status").textContent = "⚡ 测速完成（最快: " + (res.fastest || "-") + "）— " + summary;
      showToast("镜像源测速完成，最快源：" + (res.fastest || "-"));
    } catch (err) {
      fail(err, $("tp-mr-status"));
    } finally {
      if (btn) {
        delete btn.dataset.busy;
        btn.disabled = !operator();
      }
    }
  });
}

/* --- 4 & 5: Project Cards View + Git Repo Import & Auto-Pull --- */
let tpCreateProjSource = "git";

async function loadTpProjectCards() {
  if (!IS_REAL_BROWSER) return;
  const res = await request("/api/v1/projects/cards").catch(() => ({ projects: [] }));
  tpProjectCardsCache = res.projects || [];
  if (Array.isArray(tpProjectCardsCache) && tpProjectCardsCache.length) {
    const byPid = new Map((cache.projects || []).map((p) => [p.project_id, p]));
    for (const p of tpProjectCardsCache) {
      if (p && p.project_id) {
        byPid.set(p.project_id, Object.assign({}, byPid.get(p.project_id) || {}, p));
      }
    }
    cache.projects = [...byPid.values()];
  }
  const tagSel = $("tp-proj-tag-filter");
  const nodeSel = $("tp-proj-node-filter");
  if (nodeSel) {
    const prevN = nodeSel.value;
    nodeSel.textContent = "";
    const baseN = document.createElement("option");
    baseN.value = "";
    baseN.textContent = "全部工作节点";
    nodeSel.appendChild(baseN);
    const nodesSet = new Set();
    for (const w of (cache.workers || [])) nodesSet.add(w.worker_id);
    for (const p of tpProjectCardsCache) {
      if (p.worker_id) nodesSet.add(p.worker_id);
      for (const wid of (p.worker_ids || [])) nodesSet.add(wid);
    }
    for (const wid of nodesSet) {
      const o = document.createElement("option");
      o.value = wid;
      o.textContent = formatWorkerDisplayLabel(wid);
      nodeSel.appendChild(o);
    }
    if (nodesSet.has(prevN)) nodeSel.value = prevN;
  }
  if (tagSel) {
    const prev = tagSel.value;
    tagSel.textContent = "";
    const base = document.createElement("option");
    base.value = "";
    base.textContent = "全部标签";
    tagSel.appendChild(base);
    const tags = new Set();
    for (const p of tpProjectCardsCache) {
      for (const t of (p.tags || [])) tags.add(t);
    }
    for (const t of tags) {
      const o = document.createElement("option");
      o.value = t;
      o.textContent = "🏷 " + t;
      tagSel.appendChild(o);
    }
    if (tags.has(prev)) tagSel.value = prev;
  }
  renderTpProjectCards();
}

function renderTpProjectCards() {
  const grid = $("tp-project-cards-grid");
  if (!grid) return;
  grid.textContent = "";
  const q = String($("tp-proj-search-input") ? $("tp-proj-search-input").value : "").trim().toLowerCase();
  const nodeF = $("tp-proj-node-filter") ? $("tp-proj-node-filter").value : "";
  const srcF = $("tp-proj-source-filter") ? $("tp-proj-source-filter").value : "";
  const tagF = $("tp-proj-tag-filter") ? $("tp-proj-tag-filter").value : "";
  const rows = tpProjectCardsCache.filter((p) => {
    const hay = [p.project_id, p.description, p.repo_url, ...(p.tags || [])].map((x) => String(x || "").toLowerCase()).join(" ");
    if (q && !hay.includes(q)) return false;
    if (nodeF && p.worker_id !== nodeF && !(p.worker_ids || []).includes(nodeF)) return false;
    if (srcF && p.source_kind !== srcF) return false;
    if (tagF && !(p.tags || []).includes(tagF)) return false;
    return true;
  });
  if (!rows.length) {
    emptyText(grid, "未找到匹配项目，点击右上角「+ 创建项目」支持 Git 仓库导入或 ZIP 上传。");
    if (typeof renderTpStandardPager === "function") renderTpStandardPager("tp-proj-pager-bar", 0, tpPagerStates.projects, renderTpProjectCards);
    return;
  }
  const pagedProjs = typeof sliceByTpPager === "function" ? sliceByTpPager(rows, tpPagerStates.projects) : rows;
  if (typeof renderTpStandardPager === "function") renderTpStandardPager("tp-proj-pager-bar", rows.length, tpPagerStates.projects, renderTpProjectCards);
  for (const p of pagedProjs) {
    const card = document.createElement("article");
    card.className = "tp-horiz-card";
    const tWrap = document.createElement("div");
    tWrap.className = "tp-dist-node-title";
    const titleLine = document.createElement("div");
    titleLine.className = "tp-task-title-row";
    const st = document.createElement("strong");
    st.textContent = p.project_id;
    titleLine.appendChild(st);
    for (const tg of (p.tags || []).slice(0, 3)) {
      const tc = document.createElement("span");
      tc.className = "tp-path-chip";
      tc.textContent = tg;
      titleLine.appendChild(tc);
    }
    const sub = document.createElement("small");
    sub.textContent = p.description || "未填写项目描述";
    const pathRow = document.createElement("div");
    pathRow.className = "tp-task-tags-row";
    const wd = document.createElement("span");
    wd.className = "tp-path-chip";
    wd.textContent = "📁 " + (p.workdir || "/");
    const srcChip = document.createElement("span");
    srcChip.className = "tp-path-chip";
    srcChip.textContent = p.source_kind === "git" ? ("🌿 Git · " + p.branch) : ("📦 " + p.project_id + ".zip (" + p.versions + "版)");
    pathRow.appendChild(wd);
    pathRow.appendChild(srcChip);
    tWrap.appendChild(titleLine);
    tWrap.appendChild(sub);
    tWrap.appendChild(pathRow);

    const metaCols = document.createElement("div");
    metaCols.className = "tp-horiz-meta-cols";
    const workerText = (p.worker_ids && p.worker_ids.length) ? p.worker_ids.join(", ") : (p.worker_id || "全节点可调度");
    const safeProjTime = (v) => {
      const s = String(v || "").trim();
      if (!s || /^[a-f0-9]{40,64}$/i.test(s)) return "";
      return s;
    };
    const createdStr = formatMasterTime(safeProjTime(p.created_at) || safeProjTime(p.updated_at)) || "—";
    const updatedStr = formatMasterTime(safeProjTime(p.updated_at) || safeProjTime(p.created_at)) || "—";
    for (const [mLbl, mVal] of [
      ["任务管理", String(p.task_count || 0)],
      ["协作者", (p.collaborators || []).join(", ") || "admin"],
      ["工作节点", workerText],
      ["创建时间", createdStr],
      ["更新时间", updatedStr],
    ]) {
      const mc = document.createElement("div");
      const ms = document.createElement("small");
      ms.textContent = mLbl;
      const mv = document.createElement("span");
      mv.textContent = mVal;
      mv.title = mVal;
      mc.appendChild(ms);
      mc.appendChild(mv);
      metaCols.appendChild(mc);
    }

    const acts = document.createElement("div");
    acts.className = "row-actions";
    acts.appendChild(button("💻 在线 IDE 与调试", () => openTpProIdeForProject(p), false, "secondary-button sp-tinted-action-btn"));
    if (p.source_kind === "git") {
      acts.appendChild(button("🔄 拉取 Git", async () => {
        const pulled = await post("/api/v1/projects/" + segment(p.project_id) + "/git-pull", {});
        showToast("已同步 Git 最新代码并发布版本 " + short(pulled.project_version_id || "", 18));
        await loadProjects();
      }, true, "secondary-button"));
    }
    acts.appendChild(button("编辑", () => openTpEditProjectModal(p), true, "secondary-button"));
    const projCollabBtn = button("协作者", () => openTpCollabModal("project", p.project_id), true, "secondary-button");
    if (projCollabBtn.dataset) projCollabBtn.dataset.admin = "true";
    projCollabBtn.disabled = !isAdminOperator();
    acts.appendChild(projCollabBtn);
    acts.appendChild(button("删除", async () => {
      if (!(await spConfirm("确认彻底删除项目「" + p.project_id + "」？删除后该项目的版本与关联配置将无法恢复。", { title: "删除项目", confirmText: "确认删除" }))) return;
      try {
        await post("/api/v1/spiderpro/entities", { entity_type: "project", entity_id: p.project_id, action: "DELETE", payload: {} });
        showToast("已删除项目 " + p.project_id);
        await Promise.all([loadProjects().catch(() => null), loadTpProjectCards().catch(() => null)]);
        scheduleDashboardUpdate();
      } catch (err) {
        fail(err);
      }
    }, true, "danger-button"));
    card.appendChild(tWrap);
    card.appendChild(metaCols);
    card.appendChild(acts);
    grid.appendChild(card);
  }
}

if ($("tp-proj-search-input")) {
  $("tp-proj-search-input").addEventListener("input", () => {
    debounceUiInput("proj-cards", () => {
      tpPagerStates.projects.page = 1;
      renderTpProjectCards();
    });
  });
}
for (const fid of ["tp-proj-node-filter", "tp-proj-source-filter", "tp-proj-tag-filter"]) {
  if ($(fid)) {
    $(fid).addEventListener("change", () => {
      tpPagerStates.projects.page = 1;
      renderTpProjectCards();
    });
  }
}
if ($("tp-proj-filter-reset")) {
  $("tp-proj-filter-reset").addEventListener("click", () => {
    if ($("tp-proj-search-input")) $("tp-proj-search-input").value = "";
    if ($("tp-proj-node-filter")) $("tp-proj-node-filter").value = "";
    if ($("tp-proj-source-filter")) $("tp-proj-source-filter").value = "";
    if ($("tp-proj-tag-filter")) $("tp-proj-tag-filter").value = "";
    tpPagerStates.projects.page = 1;
    renderTpProjectCards();
  });
}
if ($("tp-open-create-project-btn")) {
  $("tp-open-create-project-btn").addEventListener("click", () => {
    if ($("tp-cp-git-token")) $("tp-cp-git-token").value = "";
    if ($("tp-cp-status")) $("tp-cp-status").textContent = "";
    if ($("tp-create-project-modal")) $("tp-create-project-modal").hidden = false;
  });
}
for (const cid of ["tp-cp-close", "tp-cp-cancel"]) {
  if ($(cid)) $(cid).addEventListener("click", () => { if ($("tp-create-project-modal")) $("tp-create-project-modal").hidden = true; });
}
if ($("tp-cp-tab-git")) {
  $("tp-cp-tab-git").addEventListener("click", () => {
    tpCreateProjSource = "git";
    $("tp-cp-tab-git").classList.add("active");
    if ($("tp-cp-tab-zip")) $("tp-cp-tab-zip").classList.remove("active");
    if ($("tp-cp-git-box")) $("tp-cp-git-box").hidden = false;
    if ($("tp-cp-zip-box")) $("tp-cp-zip-box").hidden = true;
  });
}
if ($("tp-cp-tab-zip")) {
  $("tp-cp-tab-zip").addEventListener("click", () => {
    tpCreateProjSource = "zip";
    $("tp-cp-tab-zip").classList.add("active");
    if ($("tp-cp-tab-git")) $("tp-cp-tab-git").classList.remove("active");
    if ($("tp-cp-git-box")) $("tp-cp-git-box").hidden = true;
    if ($("tp-cp-zip-box")) $("tp-cp-zip-box").hidden = false;
  });
}
if ($("tp-cp-submit")) {
  $("tp-cp-submit").addEventListener("click", async () => {
    const btn = $("tp-cp-submit");
    if (btn && btn.dataset.busy) return;
    const pid = ($("tp-cp-id") ? $("tp-cp-id").value : "").trim();
    const wdir = ($("tp-cp-workdir") ? $("tp-cp-workdir").value : "/").trim() || "/";
    const tags = ($("tp-cp-tags") ? $("tp-cp-tags").value : "").split(",").map((s) => s.trim()).filter(Boolean);
    const desc = ($("tp-cp-desc") ? $("tp-cp-desc").value : "").trim();
    if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(pid)) {
      fail(new Error("请输入合法项目名称（字母或数字开头）"), $("tp-cp-status"));
      return;
    }
    if (btn) {
      btn.dataset.busy = "true";
      btn.disabled = true;
    }
    try {
      clearError();
      if (tpCreateProjSource === "git") {
        const repo = ($("tp-cp-repo") ? $("tp-cp-repo").value : "").trim();
        if (!repo.startsWith("http")) throw new Error("请输入 https:// 开头的 Git 仓库地址");
        if ($("tp-cp-status")) $("tp-cp-status").textContent = "正在拉取 Git 仓库并生成不可变归档版本…";
        const res = await post("/api/v1/projects/git-sync", {
          project_id: pid,
          source_kind: "git",
          repo_url: repo,
          branch: ($("tp-cp-branch") ? $("tp-cp-branch").value : "main").trim() || "main",
          workdir: wdir,
          description: desc,
          tags,
          auto_pull_enabled: Boolean($("tp-cp-autopull") && $("tp-cp-autopull").checked),
          pull_interval_minutes: (() => {
            const raw = Number($("tp-cp-interval") ? $("tp-cp-interval").value : 60);
            return Number.isFinite(raw) && raw > 0 ? Math.max(1, Math.min(43200, Math.round(raw))) : 60;
          })(),
          auth_username: ($("tp-cp-git-user") ? $("tp-cp-git-user").value : "").trim(),
          auth_secret: $("tp-cp-git-token") ? $("tp-cp-git-token").value : "",
          auto_deploy: Boolean($("tp-cp-autodeploy") && $("tp-cp-autodeploy").checked),
        });
        if ($("tp-cp-git-token")) $("tp-cp-git-token").value = "";
        if ($("tp-create-project-modal")) $("tp-create-project-modal").hidden = true;
        showToast("Git 项目 " + pid + " 已拉取发布（分发 " + res.deployed_workers + " 台节点）");
      } else {
        const zf = $("tp-cp-zip-file") && $("tp-cp-zip-file").files && $("tp-cp-zip-file").files[0];
        if (!zf) throw new Error("请选择要上传的 .zip 代码压缩包");
        if (!/\.zip$/i.test(zf.name) || zf.size < 22 || zf.size > 32 * 1024 * 1024) {
          throw new Error("请选择 22 bytes～32 MiB 的合法 .zip 压缩包");
        }
        if ($("project-id")) $("project-id").value = pid;
        if ($("tp-cp-status")) $("tp-cp-status").textContent = "正在计算 SHA-256 并上传 ZIP 代码包…";
        const buffer = await zf.arrayBuffer();
        const dHex = await sha256Hex(new Uint8Array(buffer));
        await request("/api/v1/projects/" + segment(pid) + "/versions", {
          method: "POST",
          body: buffer,
          headers: { "x-archive-sha256": dHex, "Content-Type": "application/zip" },
        });
        const zipSync = await post("/api/v1/projects/git-sync", {
          project_id: pid, source_kind: "zip", workdir: wdir, description: desc, tags, auto_deploy: true,
        });
        if ($("tp-create-project-modal")) $("tp-create-project-modal").hidden = true;
        showToast("ZIP 项目 " + pid + " 已上传发布（分发 " + (zipSync.deployed_workers ?? 0) + " 台节点）");
      }
      await loadProjects();
    } catch (err) {
      fail(err, $("tp-cp-status"));
    } finally {
      if (btn) {
        delete btn.dataset.busy;
        btn.disabled = !operator();
      }
    }
  });
}

/* --- 6: Python Version Management (+ 添加版本) --- */
let tpPyVerPopoverTarget = null;

async function reloadTpManagedPyVersions() {
  if (!IS_REAL_BROWSER) return;
  const res = await request("/api/v1/environments/python-versions").catch(() => null);
  if (!res || !Array.isArray(res.python_versions)) return;
  tpManagedPyVersionsCache = res.python_versions;
  renderTpPythonVersions();
}

if ($("tp-open-add-pyver-btn")) {
  $("tp-open-add-pyver-btn").addEventListener("click", () => {
    const sel = $("tp-apv-worker");
    if (sel) {
      sel.textContent = "";
      for (const w of (cache.workers || [])) {
        const o = document.createElement("option");
        o.value = w.worker_id;
        o.textContent = w.worker_id;
        sel.appendChild(o);
      }
    }
    if ($("tp-apv-status")) $("tp-apv-status").textContent = "";
    if ($("tp-add-pyver-modal")) $("tp-add-pyver-modal").hidden = false;
  });
}
for (const cid of ["tp-apv-close", "tp-apv-cancel"]) {
  if ($(cid)) $(cid).addEventListener("click", () => { if ($("tp-add-pyver-modal")) $("tp-add-pyver-modal").hidden = true; });
}
if ($("tp-apv-submit")) {
  $("tp-apv-submit").addEventListener("click", async () => {
    const btn = $("tp-apv-submit");
    if (btn && btn.dataset.busy) return;
    if (btn) {
      btn.dataset.busy = "true";
      btn.disabled = true;
    }
    try {
      clearError();
      const ver = $("tp-apv-ver") ? $("tp-apv-ver").value : "3.12.7";
      const wid = ($("tp-apv-worker") ? $("tp-apv-worker").value : "") || getDefaultWorkerId();
      const pth = ($("tp-apv-path") ? $("tp-apv-path").value : "").trim();
      const isDef = Boolean($("tp-apv-default") && $("tp-apv-default").checked);
      await post("/api/v1/environments/python-versions", {
        version: ver, worker_id: wid, executable_path: pth, is_default: isDef,
      });
      if ($("tp-add-pyver-modal")) $("tp-add-pyver-modal").hidden = true;
      showToast("已为节点 " + wid + " 添加 Python " + ver);
      await Promise.all([loadEnvironments(), loadTpDistributedEnvs(), reloadTpManagedPyVersions(), loadWorkers()]);
    } catch (err) {
      fail(err, $("tp-apv-status"));
    } finally {
      if (btn) {
        delete btn.dataset.busy;
        btn.disabled = !operator();
      }
    }
  });
}

/* --- 7: Workflow External HTTP Webhook Modal --- */
let tpCurrentWebhookWfId = "";
let tpCurrentRawHookToken = "";
let tpWfWebhookSeq = 0;

async function openTpWfWebhookModal(wf) {
  const reqSeq = ++tpWfWebhookSeq;
  const wfId = wf.workflow_id;
  tpCurrentWebhookWfId = wfId;
  tpCurrentRawHookToken = "";
  if ($("tp-wh-title")) $("tp-wh-title").textContent = "🌐 外部触发 (HTTP Webhook) · " + wf.name;
  if ($("tp-wh-status")) $("tp-wh-status").textContent = "";
  if ($("tp-wh-test-btn")) $("tp-wh-test-btn").hidden = true;
  const info = await request("/api/v1/workflows/" + segment(wfId) + "/webhook").catch(() => ({ enabled: false }));
  if (reqSeq !== tpWfWebhookSeq || tpCurrentWebhookWfId !== wfId) return;
  if ($("tp-wh-state-badge")) $("tp-wh-state-badge").textContent = info.enabled ? ("🟢 已开启 · 令牌 " + (info.token_preview || "")) : "⚪ 状态：未开启";
  if ($("tp-wh-meta-text")) $("tp-wh-meta-text").textContent = info.last_triggered_at ? ("最近外部触发: " + formatMasterTime(info.last_triggered_at)) : "生成令牌后即可通过 HTTP POST 触发流程";
  const curOrigin = (typeof window !== "undefined" && window.location && window.location.origin) ? window.location.origin : "";
  if ($("tp-wh-url")) $("tp-wh-url").value = info.enabled ? (curOrigin + "/api/v1/workflows/hooks/<" + info.token_preview + ">") : "";
  if ($("tp-wh-curl")) $("tp-wh-curl").textContent = info.enabled ? "# 出于安全保护，旧令牌仅展示摘要；点击「生成 / 轮换令牌」获取完整可执行 cURL 命令" : "# 尚未启用外部触发";
  if ($("tp-wf-webhook-modal")) $("tp-wf-webhook-modal").hidden = false;
}

function closeTpWfWebhookModal() {
  tpWfWebhookSeq += 1;
  tpCurrentWebhookWfId = "";
  tpCurrentRawHookToken = "";
  if ($("tp-wh-url")) $("tp-wh-url").value = "";
  if ($("tp-wh-curl")) $("tp-wh-curl").textContent = "";
  if ($("tp-wh-status")) $("tp-wh-status").textContent = "";
  if ($("tp-wh-test-btn")) $("tp-wh-test-btn").hidden = true;
  if ($("tp-wf-webhook-modal")) $("tp-wf-webhook-modal").hidden = true;
}

if ($("tp-wh-close")) $("tp-wh-close").addEventListener("click", closeTpWfWebhookModal);
if ($("tp-wh-rotate-btn")) {
  $("tp-wh-rotate-btn").addEventListener("click", async () => {
    const btn = $("tp-wh-rotate-btn");
    const wfId = tpCurrentWebhookWfId;
    const reqSeq = tpWfWebhookSeq;
    const epoch = authEpoch;
    if (!wfId || (btn && btn.dataset && btn.dataset.busy)) return;
    if (btn) { if (btn.dataset) btn.dataset.busy = "true"; btn.disabled = true; }
    try {
      const res = await post("/api/v1/workflows/" + segment(wfId) + "/webhook", { action: "ROTATE" });
      if (epoch !== authEpoch || wfId !== tpCurrentWebhookWfId || reqSeq !== tpWfWebhookSeq) return;
      tpCurrentRawHookToken = res.raw_token || "";
      if ($("tp-wh-state-badge")) $("tp-wh-state-badge").textContent = "🟢 已开启 · 新令牌已签发（请立即复制保存）";
      if ($("tp-wh-url")) $("tp-wh-url").value = res.hook_url || "";
      if ($("tp-wh-curl")) $("tp-wh-curl").textContent = res.curl_command || "";
      if ($("tp-wh-test-btn")) $("tp-wh-test-btn").hidden = !tpCurrentRawHookToken;
      showToast("已生成工作流外部触发 Webhook 令牌");
    } catch (err) {
      if (epoch === authEpoch && wfId === tpCurrentWebhookWfId && reqSeq === tpWfWebhookSeq) {
        fail(err, $("tp-wh-status"));
      }
    } finally {
      if (btn) { if (btn.dataset) delete btn.dataset.busy; btn.disabled = !operator(); }
    }
  });
}
if ($("tp-wh-test-btn")) {
  $("tp-wh-test-btn").addEventListener("click", async () => {
    const btn = $("tp-wh-test-btn");
    const wfId = tpCurrentWebhookWfId;
    const rawTok = tpCurrentRawHookToken;
    const reqSeq = tpWfWebhookSeq;
    const epoch = authEpoch;
    if (!rawTok || !wfId || (btn && btn.dataset && btn.dataset.busy)) return;
    if (btn) { if (btn.dataset) btn.dataset.busy = "true"; btn.disabled = true; }
    try {
      const res = await post("/api/v1/workflows/hooks/" + segment(rawTok), {
        trace_id: "webui-test-" + Date.now(),
        node_inputs: { step1: { source: "webhook-test" } },
      });
      if (epoch !== authEpoch || wfId !== tpCurrentWebhookWfId || reqSeq !== tpWfWebhookSeq) return;
      if ($("tp-wh-status")) $("tp-wh-status").textContent = "✅ 外部 Webhook 实测触发成功！批次 trace_id=" + res.trace_id;
      showToast("Webhook 触发工作流成功");
      await Promise.all([loadWorkflows(), loadRuns()]);
    } catch (err) {
      if (epoch === authEpoch && wfId === tpCurrentWebhookWfId && reqSeq === tpWfWebhookSeq) {
        fail(err, $("tp-wh-status"));
      }
    } finally {
      if (btn) { if (btn.dataset) delete btn.dataset.busy; btn.disabled = !operator(); }
    }
  });
}
if ($("tp-wh-disable-btn")) {
  $("tp-wh-disable-btn").addEventListener("click", async () => {
    const btn = $("tp-wh-disable-btn");
    const wfId = tpCurrentWebhookWfId;
    const reqSeq = tpWfWebhookSeq;
    const epoch = authEpoch;
    if (!wfId || (btn && btn.dataset && btn.dataset.busy)) return;
    if (btn) { if (btn.dataset) btn.dataset.busy = "true"; btn.disabled = true; }
    try {
      await post("/api/v1/workflows/" + segment(wfId) + "/webhook", { action: "DISABLE" });
      if (epoch !== authEpoch || wfId !== tpCurrentWebhookWfId || reqSeq !== tpWfWebhookSeq) return;
      tpCurrentRawHookToken = "";
      if ($("tp-wh-state-badge")) $("tp-wh-state-badge").textContent = "⚪ 状态：已关闭";
      if ($("tp-wh-url")) $("tp-wh-url").value = "";
      if ($("tp-wh-curl")) $("tp-wh-curl").textContent = "# 外部触发已关闭";
      if ($("tp-wh-test-btn")) $("tp-wh-test-btn").hidden = true;
      showToast("已关闭外部 Webhook 触发");
    } catch (err) {
      if (epoch === authEpoch && wfId === tpCurrentWebhookWfId && reqSeq === tpWfWebhookSeq) {
        fail(err, $("tp-wh-status"));
      }
    } finally {
      if (btn) { if (btn.dataset) delete btn.dataset.busy; btn.disabled = !operator(); }
    }
  });
}
if ($("tp-wh-copy-btn")) {
  $("tp-wh-copy-btn").addEventListener("click", async () => {
    const txt = $("tp-wh-curl") ? $("tp-wh-curl").textContent : "";
    if (txt && typeof navigator !== "undefined" && navigator.clipboard && navigator.clipboard.writeText) {
      await navigator.clipboard.writeText(txt).catch(() => null);
    }
    showToast("cURL 命令已复制到剪贴板");
  });
}
if ($("tp-wf-exec-mode")) {
  $("tp-wf-exec-mode").addEventListener("change", () => {
    renderTpDagFlowPreview();
    showToast("已切换流程编排模式为：" + ($("tp-wf-exec-mode").value === "PARALLEL" ? "多节点并发分支" : "顺序串联执行"));
  });
}

/* --- 8: Task Log Files Manager (/logs) --- */
let tpTaskLogFilesCache = [];
let tpLogPolicyDraftDirty = false;
let tpLogLoadSeq = 0;
let tpLogSavedPolicy = null;

function formatBytesHuman(b) {
  const n = Number(b || 0);
  if (n >= 1024 * 1024) return (n / (1024 * 1024)).toFixed(2) + " MB";
  if (n >= 1024) return (n / 1024).toFixed(2) + " KB";
  return n + " Bytes";
}

async function loadTpTaskLogFiles() {
  if (!IS_REAL_BROWSER) return;
  const seq = ++tpLogLoadSeq;
  let res;
  try {
    res = await request("/api/v1/logs/files");
  } catch (err) {
    if (seq === tpLogLoadSeq && $("sp-maint-log-summary")) $("sp-maint-log-summary").textContent = "读取历史日志策略失败，请刷新重试。";
    throw err;
  }
  if (seq !== tpLogLoadSeq) return;
  tpTaskLogFilesCache = res.log_files || [];
  tpLogSavedPolicy = { days: res.retention_days, auto: Boolean(res.auto_clean_enabled) };
  if (!tpLogPolicyDraftDirty) {
    const daySel = $("tp-log-days-select");
    if (daySel) {
      const targetDays = String(tpLogSavedPolicy.days);
      const hasOpt = Array.from(daySel.options || []).some((o) => o.value === targetDays);
      if (!hasOpt && targetDays && targetDays !== "undefined" && targetDays !== "null") {
        const customOpt = document.createElement("option");
        customOpt.value = targetDays;
        customOpt.textContent = "保留最近 " + targetDays + " 天 (自定义)";
        daySel.appendChild(customOpt);
      }
      daySel.value = targetDays;
    }
    if ($("tp-log-autoclean-chk")) $("tp-log-autoclean-chk").checked = tpLogSavedPolicy.auto;
  }
  renderTpTaskLogFilesTable();
}

let spLiveLogRunId = "";
let spLiveLogTaskName = "";
let spLiveLogLines = [];
let spLiveLogLevel = "ALL";

function renderSpLiveLogPre() {
  const pre = $("sp-logs-live-pre");
  if (!pre) return;
  if (!spLiveLogLines.length) {
    pre.textContent = "$ spiderpro logs --follow\n[READY] 当前列表暂无可见日志流；运行任务后可在此查看实时日志。";
    return;
  }
  const filtered = spLiveLogLevel === "ALL"
    ? spLiveLogLines
    : spLiveLogLines.filter((l) => l.toUpperCase().includes(spLiveLogLevel));
  pre.textContent = filtered.length ? filtered.join("\n") : ("[FILTER: " + spLiveLogLevel + "] 当前日志中无匹配该级别的记录。");
}

async function loadSpLiveLogStudio(runId, taskName) {
  if (!runId || !IS_REAL_BROWSER || currentPage !== "logs") return;
  spLiveLogRunId = runId;
  spLiveLogTaskName = taskName || runId;
  if ($("sp-logs-live-title")) $("sp-logs-live-title").textContent = "实时日志 · " + spLiveLogTaskName;
  if ($("sp-logs-live-meta")) $("sp-logs-live-meta").textContent = "Run ID: " + short(runId, 16);
  const detail = await request("/api/v1/runs/" + segment(runId)).catch(() => null);
  const attId = (detail && (detail.attempt_id || detail.current_attempt_id || ((detail.attempts || [])[0] && detail.attempts[0].attempt_id))) || "";
  const res = attId
    ? await request("/api/v1/runs/" + segment(runId) + "/logs?attempt_id=" + segment(attId) + "&stream=STDOUT&after=-1&limit=16").catch(() => null)
    : null;
  const recs = (res && Array.isArray(res.records)) ? res.records : [];
  spLiveLogLines = recs.map((r) => decodeB64Utf8(r.data_base64 || "").trim()).filter(Boolean);
  if (!spLiveLogLines.length) {
    spLiveLogLines = ["[" + formatMasterTime(new Date().toISOString()) + "] [INFO] 任务 " + spLiveLogTaskName + " (" + short(runId, 12) + ") 暂无更多正文输出。"];
  }
  renderSpLiveLogPre();
}

function renderTpTaskLogFilesTable() {
  const tbody = $("tp-log-files-tbody");
  if (!tbody) return;
  tbody.textContent = "";
  const q = String($("tp-log-file-filter") ? $("tp-log-file-filter").value : "").trim().toLowerCase();
  const rows = tpTaskLogFilesCache.filter((f) => !q || f.task_name.toLowerCase().includes(q) || f.file_name.toLowerCase().includes(q));
  if ($("sp-logs-file-cnt")) $("sp-logs-file-cnt").textContent = rows.length + " 个文件";
  if ($("sp-maint-log-badge")) $("sp-maint-log-badge").textContent = tpTaskLogFilesCache.length + " 组可见日志";
  if ($("sp-maint-log-summary") && tpLogSavedPolicy) {
    $("sp-maint-log-summary").textContent = "已保存策略：" + (tpLogSavedPolicy.auto ? "仅显示最近 " + tpLogSavedPolicy.days + " 天结束的历史日志" : "不按天数隐藏历史日志") + "。运行中日志始终可见。";
  }
  const pagerSt = tpPagerStates.logFiles || (tpPagerStates.logFiles = { page: 1, size: 10 });
  if (!rows.length) {
    pagerSt.page = 1;
    const tr = document.createElement("tr");
    const td = document.createElement("td");
    td.colSpan = 6;
    td.className = "empty-state";
    td.textContent = "当前列表没有匹配的可见日志。";
    tr.appendChild(td);
    tbody.appendChild(tr);
    spLiveLogLines = [];
    renderSpLiveLogPre();
    if (typeof renderTpStandardPager === "function") {
      renderTpStandardPager("tp-log-files-pager-bar", 0, pagerSt, renderTpTaskLogFilesTable);
    }
    return;
  }
  if (!spLiveLogRunId && rows[0] && rows[0].latest_run_id) {
    loadSpLiveLogStudio(rows[0].latest_run_id, rows[0].task_name).catch(() => null);
  }
  const pagedRows = typeof sliceByTpPager === "function" ? sliceByTpPager(rows, pagerSt) : rows;
  for (const lf of pagedRows) {
    const tr = document.createElement("tr");
    if (lf.latest_run_id && lf.latest_run_id === spLiveLogRunId) tr.classList.add("sp-log-row-active");
    tr.addEventListener("click", () => {
      if (lf.latest_run_id) loadSpLiveLogStudio(lf.latest_run_id, lf.task_name).catch(() => null);
    });
    const fnCode = document.createElement("code");
    fnCode.className = "tp-code-chip";
    fnCode.textContent = lf.file_name;
    const acts = document.createElement("div");
    acts.className = "row-actions";
    acts.appendChild(button("查看终端", (ev) => { if (ev) ev.stopPropagation(); openTpLogDrawer(lf.latest_run_id, lf.task_name); }, false, "secondary-button"));
    acts.appendChild(button("下载 .log", async (ev) => {
      if (ev && typeof ev.stopPropagation === "function") ev.stopPropagation();
      let content = "[SpiderPro Log Archive] task=" + lf.task_name + " latest_run=" + lf.latest_run_id + " runs=" + lf.run_count + " updated=" + lf.updated_at + "\n";
      if (lf.latest_run_id) {
        try {
          const dl = await request("/api/v1/runs/" + segment(lf.latest_run_id) + "/logs/download").catch(() => null);
          if (dl && typeof dl.log_text === "string" && dl.log_text.length) {
            content = dl.log_text;
          }
        } catch (_) {}
      }
      const a = document.createElement("a");
      let objUrl = "";
      if (typeof URL !== "undefined" && typeof URL.createObjectURL === "function" && typeof Blob === "function") {
        objUrl = URL.createObjectURL(new Blob([content], { type: "text/plain;charset=utf-8" }));
        a.href = objUrl;
      } else {
        a.href = "data:text/plain;charset=utf-8," + encodeURIComponent(content);
      }
      a.download = lf.file_name;
      if (document.body && document.body.appendChild) {
        document.body.appendChild(a);
        if (typeof a.click === "function") a.click();
        a.remove();
      }
      if (objUrl && typeof URL.revokeObjectURL === "function") {
        setTimeout(() => { try { URL.revokeObjectURL(objUrl); } catch (_) {} }, 30000);
      }
      showToast("已下载 " + lf.file_name);
    }, false, "text-button"));
    acts.appendChild(button("隐藏历史", async () => {
      await post("/api/v1/logs/cleanup", { retention_days: 0, target_task: lf.task_name });
      showToast("已隐藏该任务已结束的历史日志，原始记录保留");
      await loadTpTaskLogFiles();
    }, true, "danger-button"));
    for (const c of [lf.task_name, fnCode, lf.worker_id, formatBytesHuman(lf.estimated_bytes), formatMasterTime(lf.updated_at), acts]) {
      const td = document.createElement("td");
      if (c && typeof c === "object" && c.tagName) td.appendChild(c);
      else td.textContent = String(c);
      tr.appendChild(td);
    }
    tbody.appendChild(tr);
  }
  if (typeof renderTpStandardPager === "function") {
    renderTpStandardPager("tp-log-files-pager-bar", rows.length, pagerSt, renderTpTaskLogFilesTable);
  }
}

if ($("tp-log-file-filter")) $("tp-log-file-filter").addEventListener("input", () => {
  tpPagerStates.logFiles.page = 1;
  renderTpTaskLogFilesTable();
});
for (const id of ["tp-log-days-select", "tp-log-autoclean-chk"]) {
  if ($(id)) $(id).addEventListener("change", () => { tpLogPolicyDraftDirty = true; });
}
if ($("tp-log-save-policy-btn")) {
  $("tp-log-save-policy-btn").addEventListener("click", async () => {
    const days = Number($("tp-log-days-select") ? $("tp-log-days-select").value : 7) || 7;
    const auto = Boolean($("tp-log-autoclean-chk") && $("tp-log-autoclean-chk").checked);
    try {
      await post("/api/v1/logs/cleanup", { retention_days: days, auto_clean_enabled: auto });
      tpLogPolicyDraftDirty = false;
      await loadTpTaskLogFiles();
      showToast("已保存历史列表显示策略，原始日志未删除");
    } catch (err) { fail(err); }
  });
}
if ($("tp-log-clean-all-btn")) {
  $("tp-log-clean-all-btn").addEventListener("click", async () => {
    const btn = $("tp-log-clean-all-btn");
    if (btn.dataset.busy) return;
    if (!(await spConfirm("仅从历史列表隐藏到现在为止已结束的任务。不改保留策略，不删除原始日志。", { title: "隐藏已结束的历史日志？", confirmText: "确认隐藏" }))) return;
    btn.dataset.busy = "true";
    btn.disabled = true;
    try {
      await post("/api/v1/logs/cleanup", { retention_days: 0, auto_clean_enabled: true });
      showToast("已隐藏当前已结束的历史日志，运行中日志不受影响");
      await loadTpTaskLogFiles();
    } catch (err) {
      fail(err);
    } finally {
      delete btn.dataset.busy;
      btn.disabled = !operator();
    }
  });
}

/* --- 9: Netdisk Breadcrumb Folder Explorer & Upload File / Folder & Delete (/settings/persistent-files) --- */
let tpNetdiskPrefix = "";

function renderTpNetdiskExplorer() {
  const bc = $("tp-netdisk-breadcrumbs");
  const tbody = $("tp-netdisk-tbody");
  if (!bc || !tbody) return;
  bc.textContent = "";
  const rootBtn = button("🏠 /data/persistent", () => { tpNetdiskPrefix = ""; tpPagerStates.netdisk.page = 1; renderTpNetdiskExplorer(); }, false, "text-button");
  bc.appendChild(rootBtn);
  const parts = tpNetdiskPrefix ? tpNetdiskPrefix.split("/").filter(Boolean) : [];
  let acc = "";
  for (const seg of parts) {
    acc = acc ? (acc + "/" + seg) : seg;
    const curAcc = acc;
    const sep = document.createElement("span");
    sep.textContent = "/";
    bc.appendChild(sep);
    bc.appendChild(button(seg, () => { tpNetdiskPrefix = curAcc; tpPagerStates.netdisk.page = 1; renderTpNetdiskExplorer(); }, false, "text-button"));
  }

  tbody.textContent = "";
  const activeFiles = (cache.managedFiles || []).filter((f) => !f.archived && f.status !== "ARCHIVED");
  const seedsCnt = activeFiles.filter((f) => String(f.namespace || "").toUpperCase() === "PROJECT_DATA").length;
  const outCnt = activeFiles.filter((f) => String(f.namespace || "").toUpperCase() === "RUN_OUTPUT").length;
  const topDirs = new Set();
  for (const f of activeFiles) {
    const rel0 = String(f.relative_path || "").replace(/^\/+/, "");
    if (rel0.includes("/")) topDirs.add(rel0.split("/")[0]);
    else if (f.project_id) topDirs.add(f.project_id);
  }
  if ($("sp-files-cnt-seeds")) $("sp-files-cnt-seeds").textContent = String(seedsCnt);
  if ($("sp-files-cnt-outputs")) $("sp-files-cnt-outputs").textContent = String(outCnt);
  if ($("sp-files-cnt-projects")) $("sp-files-cnt-projects").textContent = String(Math.max(topDirs.size, (cache.projects || []).length));
  const treeBox = $("sp-netdisk-sidebar-tree");
  if (treeBox) {
    treeBox.textContent = "";
    const mkTreeBtn = (label, prefixVal) => {
      const b = document.createElement("button");
      b.type = "button";
      b.className = "sp-finder-node" + (tpNetdiskPrefix === prefixVal ? " active" : "");
      b.textContent = label;
      b.addEventListener("click", () => { tpNetdiskPrefix = prefixVal; tpPagerStates.netdisk.page = 1; renderTpNetdiskExplorer(); });
      return b;
    };
    treeBox.appendChild(mkTreeBtn("🏠 全部目录 (/data/persistent)", ""));
    for (const d of [...topDirs].sort()) {
      treeBox.appendChild(mkTreeBtn("📁 " + d, d));
    }
    if (!topDirs.size) {
      for (const p of (cache.projects || []).slice(0, 8)) {
        treeBox.appendChild(mkTreeBtn("📁 " + p.project_id, p.project_id));
      }
    }
  }
  const prefixWithSlash = tpNetdiskPrefix ? (tpNetdiskPrefix + "/") : "";
  const isTopLevelPrefix = Boolean(tpNetdiskPrefix && !tpNetdiskPrefix.includes("/"));
  const folders = new Map();
  const directFiles = [];
  for (const f of activeFiles) {
    const rel = String(f.relative_path || "").replace(/^\/+/, "");
    let rest = rel;
    if (prefixWithSlash) {
      if (rel.startsWith(prefixWithSlash)) {
        rest = rel.slice(prefixWithSlash.length);
      } else if (isTopLevelPrefix && !rel.includes("/") && f.project_id === tpNetdiskPrefix) {
        rest = rel;
      } else {
        continue;
      }
    }
    if (!rest) continue;
    if (rest.includes("/")) {
      const dirName = rest.split("/")[0];
      folders.set(dirName, (folders.get(dirName) || 0) + 1);
    } else {
      directFiles.push({ ...f, leafName: rest });
    }
  }
  const pagerSt = tpPagerStates.netdisk || (tpPagerStates.netdisk = { page: 1, size: 10 });
  const allEntries = [
    ...[...folders.entries()].map(([dirName, count]) => ({ kind: "dir", dirName, count })),
    ...directFiles.map((f) => ({ kind: "file", f })),
  ];
  if (!allEntries.length) {
    pagerSt.page = 1;
    const tr = document.createElement("tr");
    const td = document.createElement("td");
    td.colSpan = 5;
    td.className = "empty-state";
    td.textContent = "当前目录为空，可点击右上角「新建文件夹」、「上传文件」或「上传文件夹」。";
    tr.appendChild(td);
    tbody.appendChild(tr);
    if (typeof renderTpStandardPager === "function") {
      renderTpStandardPager("tp-netdisk-pager-bar", 0, pagerSt, renderTpNetdiskExplorer);
    }
    return;
  }
  const pagedEntries = typeof sliceByTpPager === "function" ? sliceByTpPager(allEntries, pagerSt) : allEntries;
  for (const item of pagedEntries) {
    if (item.kind === "dir") {
      const { dirName, count } = item;
      const tr = document.createElement("tr");
      const fullDir = prefixWithSlash + dirName;
      const openDirBtn = button("📁 " + dirName, () => { tpNetdiskPrefix = fullDir; tpPagerStates.netdisk.page = 1; renderTpNetdiskExplorer(); }, false, "text-button");
      const acts = document.createElement("div");
      acts.className = "row-actions";
      acts.appendChild(button("打开目录", () => { tpNetdiskPrefix = fullDir; tpPagerStates.netdisk.page = 1; renderTpNetdiskExplorer(); }, false, "secondary-button"));
      acts.appendChild(button("复制路径", async () => {
        const vp = "/data/persistent/" + fullDir;
        if (navigator.clipboard && navigator.clipboard.writeText) await navigator.clipboard.writeText(vp).catch(() => null);
        showToast("已复制目录路径：" + vp);
      }, false, "text-button"));
      for (const c of [openDirBtn, "文件夹 (" + count + " 项)", "-", "-", acts]) {
        const td = document.createElement("td");
        if (c && typeof c === "object" && c.tagName) td.appendChild(c);
        else td.textContent = String(c);
        tr.appendChild(td);
      }
      tbody.appendChild(tr);
    } else {
      const f = item.f;
      const tr = document.createElement("tr");
      const fBtn = button("📄 " + f.leafName, () => showManagedFilePreview(f), false, "text-button");
      const acts = document.createElement("div");
      acts.className = "row-actions";
      acts.appendChild(button("复制路径", async () => {
        const vp = "/data/persistent/" + f.relative_path;
        if (navigator.clipboard && navigator.clipboard.writeText) await navigator.clipboard.writeText(vp).catch(() => null);
        showToast("已复制文件路径：" + vp);
      }, false, "secondary-button"));
      acts.appendChild(button("删除", async () => {
        await toggleManagedFileState(f.file_id, true);
        showToast("已删除文件 " + f.leafName);
      }, true, "danger-button"));
      for (const c of [fBtn, formatBytesHuman(f.size_bytes), f.project_id || "全局共享", formatMasterTime(f.created_at || ""), acts]) {
        const td = document.createElement("td");
        if (c && typeof c === "object" && c.tagName) td.appendChild(c);
        else td.textContent = String(c);
        tr.appendChild(td);
      }
      tbody.appendChild(tr);
    }
  }
  if (typeof renderTpStandardPager === "function") {
    renderTpStandardPager("tp-netdisk-pager-bar", allEntries.length, pagerSt, renderTpNetdiskExplorer);
  }
}

async function resolveNetdiskUploadProjectId() {
  let merged = typeof getMergedProjectsList === "function" ? getMergedProjectsList() : (cache.projects || []);
  if (!merged.length && role) {
    await loadProjects({ skipCards: true }).catch(() => null);
    merged = typeof getMergedProjectsList === "function" ? getMergedProjectsList() : (cache.projects || []);
  }
  if (merged.length && merged[0] && merged[0].project_id) {
    return merged[0].project_id;
  }
  const existingFileProj = (cache.managedFiles || []).find((f) => f && f.project_id);
  if (existingFileProj) return existingFileProj.project_id;
  return "default-workspace";
}

async function uploadFilesToNetdisk(fileList) {
  if (!fileList || !fileList.length) return;
  const fallbackProj = await resolveNetdiskUploadProjectId();
  let uploaded = 0;
  for (const f of [...fileList].slice(0, 12)) {
    const relName = (f.webkitRelativePath || f.name || "uploaded.txt").replace(/^\/+/, "");
    const targetPath = (tpNetdiskPrefix ? (tpNetdiskPrefix + "/") : "") + relName;
    const text = (await f.text().catch(() => "")) || "# uploaded binary/empty placeholder\n";
    await post("/api/v1/files", {
      namespace: "PROJECT_DATA",
      project_id: fallbackProj,
      relative_path: targetPath.slice(0, 180),
      content_type: "text/plain",
      retention_days: 90,
      content_text: text.slice(0, 60000),
    });
    uploaded += 1;
  }
  showToast("已上传 " + uploaded + " 个持久化文件");
  await loadManagedFiles();
}
if ($("tp-netdisk-file-input")) {
  $("tp-netdisk-file-input").addEventListener("change", async (ev) => {
    const inputEl = ev && ev.target;
    const files = inputEl && inputEl.files ? [...inputEl.files] : [];
    try {
      await uploadFilesToNetdisk(files);
    } catch (err) {
      fail(err);
    } finally {
      if (inputEl) inputEl.value = "";
    }
  });
}
if ($("tp-netdisk-dir-input")) {
  $("tp-netdisk-dir-input").addEventListener("change", async (ev) => {
    const inputEl = ev && ev.target;
    const files = inputEl && inputEl.files ? [...inputEl.files] : [];
    try {
      await uploadFilesToNetdisk(files);
    } catch (err) {
      fail(err);
    } finally {
      if (inputEl) inputEl.value = "";
    }
  });
}

/* --- 10: AI Assistant (/chat) + AI Model Keys (/chat/settings) + IM Bots (/chat/bot) + SMTP Email --- */
let tpAiSettingsCache = { providers: [], bots: [] };
function ensureTpAiSettingsCache() {
  if (!tpAiSettingsCache || typeof tpAiSettingsCache !== "object") {
    tpAiSettingsCache = { providers: [], bots: [] };
  }
  if (!Array.isArray(tpAiSettingsCache.providers)) tpAiSettingsCache.providers = [];
  if (!Array.isArray(tpAiSettingsCache.bots)) tpAiSettingsCache.bots = [];
  return tpAiSettingsCache;
}
let tpActiveBotTab = "feishu";
let tpBotWebhookBaseline = { platform: "", displayed: "", configured: false };
let tpBotWebhookEdited = false;
let tpAiSendBusy = false;
let tpAiCfgDirty = false;
let tpAiSettingsForbidden = false;
let tpAiCenterLoadSeq = 0;
let tpAiModelsFetchSeq = 0;

function _selectedTpAiProviderInfo() {
  const aiCache = ensureTpAiSettingsCache();
  const prov = $("tp-ai-provider-select") ? $("tp-ai-provider-select").value : "deepseek";
  const found = (aiCache.providers || []).find((p) => p.provider === prov);
  return found || { provider: prov, model_name: prov, configured: false };
}

function renderTpAiModelStatus() {
  const badge = $("tp-ai-model-status");
  if (!badge) return;
  if (tpAiSettingsForbidden) {
    badge.textContent = "🔒 当前账号无权查看模型配置状态（可直接尝试对话，或联系管理员授权）";
    badge.classList.remove("tp-ai-status-ready", "tp-ai-status-unconfigured");
    return;
  }
  const info = _selectedTpAiProviderInfo();
  if (info.configured) {
    badge.textContent = "✅ 已就绪: " + info.provider.toUpperCase() + " · " + info.model_name;
    badge.classList.remove("tp-ai-status-unconfigured");
    badge.classList.add("tp-ai-status-ready");
  } else {
    badge.textContent = "⚠️ 当前未配置 " + info.provider.toUpperCase() + " API Key（请先点击右上角「模型配置」）";
    badge.classList.remove("tp-ai-status-ready");
    badge.classList.add("tp-ai-status-unconfigured");
  }
}

async function loadTpAiCenter() {
  if (!IS_REAL_BROWSER) return;
  const reqSeq = ++tpAiCenterLoadSeq;
  const epoch = authEpoch;
  let settingsForbidden = false;
  const [cfg, msgRes, smtpCfg] = await Promise.all([
    request("/api/v1/ai/settings").catch((err) => {
      if (err && err.status === 403) settingsForbidden = true;
      return { providers: [], bots: [] };
    }),
    request("/api/v1/ai/messages?session_id=default").catch(() => ({ messages: [] })),
    request("/api/v1/settings/email").catch(() => null),
  ]);
  if (reqSeq !== tpAiCenterLoadSeq || epoch !== authEpoch) return;
  tpAiSettingsForbidden = settingsForbidden;
  tpAiSettingsCache = (cfg && typeof cfg === "object") ? cfg : { providers: [], bots: [] };
  const aiCache = ensureTpAiSettingsCache();
  if (smtpCfg && typeof smtpCfg === "object") {
    aiCache.smtp = smtpCfg;
  }
  renderTpAiModelStatus();
  renderTpAiMessages(msgRes.messages || []);
  syncTpAiProviderForm({ preserveDirty: true });
  syncTpBotFormByTab();
}

function _appendTpAiBubble(box, role, text) {
  const b = document.createElement("div");
  if (role === "error") {
    b.className = "tp-ai-bubble tp-ai-bubble-assistant tp-ai-bubble-error";
  } else {
    b.className = "tp-ai-bubble " + (role === "user" ? "tp-ai-bubble-user" : "tp-ai-bubble-assistant");
  }
  b.textContent = text;
  box.appendChild(b);
  box.scrollTop = box.scrollHeight;
  return b;
}

function renderTpAiMessages(msgs) {
  const box = $("tp-ai-messages-list");
  if (!box) return;
  box.textContent = "";
  if (!msgs.length) {
    const info = _selectedTpAiProviderInfo();
    if (tpAiSettingsForbidden) {
      _appendTpAiBubble(box, "assistant", "🔒 当前账号无权读取大模型配置状态；如管理员已配置模型，您仍可直接尝试对话，或联系管理员确认授权。");
    } else if (info.configured) {
      _appendTpAiBubble(box, "assistant", "👋 已连接大模型 " + info.provider.toUpperCase() + " (" + info.model_name + ")，请在下方输入问题或点击左侧快捷指令开始对话。");
    } else {
      _appendTpAiBubble(box, "error", "⚠️ 当前未配置大模型 API Key（" + info.provider.toUpperCase() + "）。\n请先点击右上角「模型配置」填写并保存有效的 API Key 后再发送消息。");
    }
    return;
  }
  for (const m of msgs) {
    _appendTpAiBubble(box, m.role, m.content);
  }
}

async function sendTpAiPromptNow(overrideText) {
  if (tpAiSendBusy || !operator()) return;
  const inp = $("tp-ai-prompt-input");
  const sendBtn = $("tp-ai-send-btn");
  const prompt = (overrideText || (inp ? inp.value : "")).trim();
  if (!prompt) return;
  tpAiSendBusy = true;
  if (inp) inp.value = "";
  const box = $("tp-ai-messages-list");
  if (box) {
    if (box.children.length === 1 && box.firstChild && ((box.firstChild.textContent || "").startsWith("⚠️ 当前未配置") || (box.firstChild.textContent || "").startsWith("👋 已连接") || (box.firstChild.textContent || "").startsWith("🔒 当前账号无权"))) {
      box.textContent = "";
    }
    _appendTpAiBubble(box, "user", prompt);
  }
  const pendingBubble = box ? _appendTpAiBubble(box, "assistant", "⏳ 正在请求大模型，请稍候…") : null;
  if (sendBtn) sendBtn.disabled = true;
  const prov = $("tp-ai-provider-select") ? $("tp-ai-provider-select").value : "deepseek";
  const think = Boolean($("tp-ai-thinking-chk") && $("tp-ai-thinking-chk").checked);
  try {
    const res = await post("/api/v1/ai/chat", {
      session_id: "default", prompt, provider: prov, thinking_mode: think,
    });
    renderTpAiMessages(res.messages || []);
  } catch (err) {
    const code = (err && (err.code || err.message)) || String(err || "");
    let msg = "❌ 请求失败: " + code;
    if (code.includes("MANAGEMENT_AI_MODEL_NOT_CONFIGURED")) {
      msg = "❌ 当前没有可用大模型：未配置 " + prov.toUpperCase() + " API Key，请先点击右上角「模型配置」填写密钥后再试。";
    } else if (code.includes("MANAGEMENT_AI_PROVIDER_ERROR")) {
      msg = "❌ 大模型接口调用失败：请检查 API Key、API Base URL 或网络连通性。";
    }
    if (pendingBubble) {
      pendingBubble.classList.add("tp-ai-bubble-error");
      pendingBubble.textContent = msg;
    }
    showToast(msg);
  } finally {
    tpAiSendBusy = false;
    if (sendBtn) sendBtn.disabled = !operator();
  }
}

if ($("tp-ai-provider-select")) {
  $("tp-ai-provider-select").addEventListener("change", () => {
    renderTpAiModelStatus();
  });
}
if ($("tp-ai-clear-btn")) {
  $("tp-ai-clear-btn").addEventListener("click", async () => {
    try {
      await post("/api/v1/ai/messages/clear", {});
      renderTpAiMessages([]);
      showToast("已清空 AI 对话记录");
    } catch (err) {
      fail(err);
    }
  });
}

if ($("tp-ai-send-btn")) $("tp-ai-send-btn").addEventListener("click", () => sendTpAiPromptNow().catch(fail));
if ($("tp-ai-prompt-input")) {
  $("tp-ai-prompt-input").addEventListener("keydown", (ev) => {
    if (ev.key === "Enter") { ev.preventDefault(); sendTpAiPromptNow().catch(fail); }
  });
}
if (typeof document !== "undefined" && typeof document.querySelectorAll === "function") {
  document.querySelectorAll(".tp-ai-quick-btn").forEach((btn) => {
    btn.addEventListener("click", () => {
      const p = btn.getAttribute("data-prompt") || "";
      if (p) sendTpAiPromptNow(p).catch(fail);
    });
  });
}

function renderTpAiProviderCards() {
  const grid = $("tp-aicfg-cards");
  if (!grid) return;
  grid.textContent = "";
  const zhNames = {
    deepseek: "深度求索 DeepSeek",
    custom: "自定义模型 (OpenAI 兼容)",
  };
  const aiCache = ensureTpAiSettingsCache();
  const activeProv = $("tp-aicfg-provider") ? $("tp-aicfg-provider").value : "deepseek";
  const list = (aiCache.providers && aiCache.providers.length)
    ? aiCache.providers
    : [
      { provider: "deepseek", model_name: "deepseek-chat", base_url: "https://api.deepseek.com", configured: false },
      { provider: "custom", model_name: "", base_url: "", configured: false },
    ];
  for (const p of list) {
    const card = document.createElement("button");
    card.type = "button";
    card.className = "sp-ai-provider-hero" + (p.provider === activeProv ? " active" : "");
    const top = document.createElement("div");
    top.className = "sp-ai-hero-top";
    const orb = document.createElement("span");
    orb.className = "sp-orb-ico " + (p.provider === "deepseek" ? "sp-orb-cyan" : "sp-orb-indigo");
    orb.textContent = p.provider === "deepseek" ? "DS" : "OA";
    const titleWrap = document.createElement("div");
    titleWrap.className = "sp-ai-hero-titles";
    const st = document.createElement("strong");
    st.textContent = zhNames[p.provider] || p.provider.toUpperCase();
    const md = document.createElement("small");
    md.textContent = p.model_name || "待配置模型 ID";
    titleWrap.appendChild(st);
    titleWrap.appendChild(md);
    const pillEl = document.createElement("span");
    pillEl.className = "tp-pill " + (p.configured ? "tp-pill-green" : "tp-pill-amber");
    pillEl.textContent = p.configured ? "● 已配置" : "○ 未配置";
    top.appendChild(orb);
    top.appendChild(titleWrap);
    top.appendChild(pillEl);
    const u = document.createElement("div");
    u.className = "sp-ai-hero-url";
    u.textContent = p.base_url || "自定义 OpenAI 兼容 Base URL";
    card.appendChild(top);
    card.appendChild(u);
    card.addEventListener("click", () => {
      if ($("tp-aicfg-provider")) {
        $("tp-aicfg-provider").value = p.provider;
        $("tp-aicfg-provider").dispatchEvent(new Event("change"));
      }
      renderTpAiProviderCards();
    });
    grid.appendChild(card);
  }
}

function syncTpAiProviderForm(opts) {
  if (opts && opts.preserveDirty && tpAiCfgDirty) {
    renderTpAiProviderCards();
    return;
  }
  const aiCache = ensureTpAiSettingsCache();
  const pv = $("tp-aicfg-provider") ? $("tp-aicfg-provider").value : "deepseek";
  if ($("tp-aicfg-key")) $("tp-aicfg-key").value = "";
  const saved = (aiCache.providers || []).find((p) => p.provider === pv);
  const defaults = {
    deepseek: ["deepseek-chat", "https://api.deepseek.com"],
    custom: ["", ""],
  };
  if ($("tp-aicfg-model-select")) {
    const sel = $("tp-aicfg-model-select");
    sel.disabled = true;
    sel.textContent = "";
    const opt = document.createElement("option");
    opt.value = "";
    opt.textContent = "请先点击「获取模型」";
    sel.appendChild(opt);
  }
  if (saved && (saved.model_name || saved.base_url)) {
    if ($("tp-aicfg-model")) $("tp-aicfg-model").value = saved.model_name || "";
    if ($("tp-aicfg-baseurl")) $("tp-aicfg-baseurl").value = saved.base_url || "";
  } else if (defaults[pv]) {
    if ($("tp-aicfg-model")) $("tp-aicfg-model").value = defaults[pv][0];
    if ($("tp-aicfg-baseurl")) $("tp-aicfg-baseurl").value = defaults[pv][1];
  }
  tpAiCfgDirty = false;
  renderTpAiProviderCards();
}
for (const cfgId of ["tp-aicfg-key", "tp-aicfg-model", "tp-aicfg-baseurl"]) {
  if ($(cfgId)) $(cfgId).addEventListener("input", () => { tpAiCfgDirty = true; });
}
if ($("tp-aicfg-provider")) $("tp-aicfg-provider").addEventListener("change", () => { tpAiModelsFetchSeq += 1; tpAiCfgDirty = false; syncTpAiProviderForm(); });
if ($("tp-aicfg-fetch-models-btn")) {
  $("tp-aicfg-fetch-models-btn").addEventListener("click", async () => {
    const prov = $("tp-aicfg-provider") ? $("tp-aicfg-provider").value : "custom";
    const baseUrl = $("tp-aicfg-baseurl") ? $("tp-aicfg-baseurl").value.trim() : "";
    const apiKey = $("tp-aicfg-key") ? $("tp-aicfg-key").value.trim() : "";
    const btn = $("tp-aicfg-fetch-models-btn");
    const sel = $("tp-aicfg-model-select");
    const reqSeq = ++tpAiModelsFetchSeq;
    const epoch = authEpoch;
    if (btn) btn.disabled = true;
    try {
      const res = await post("/api/v1/ai/models", { provider: prov, base_url: baseUrl, api_key: apiKey });
      const curProv = $("tp-aicfg-provider") ? $("tp-aicfg-provider").value : "";
      if (reqSeq !== tpAiModelsFetchSeq || epoch !== authEpoch || curProv !== prov) return;
      const models = res.models || [];
      if (sel) {
        sel.textContent = "";
        for (const m of models) {
          const opt = document.createElement("option");
          opt.value = m;
          opt.textContent = m;
          sel.appendChild(opt);
        }
        sel.disabled = !models.length;
        const curModel = $("tp-aicfg-model") ? $("tp-aicfg-model").value.trim() : "";
        if (models.length) {
          if (curModel && models.includes(curModel)) {
            sel.value = curModel;
          } else {
            sel.value = models[0];
            if ($("tp-aicfg-model")) $("tp-aicfg-model").value = models[0];
          }
        }
      }
      if ($("tp-aicfg-status")) $("tp-aicfg-status").textContent = "✅ 已获取 " + models.length + " 个可用模型，请在下拉框选择";
      showToast("已获取 " + models.length + " 个模型");
    } catch (err) {
      const curProv = $("tp-aicfg-provider") ? $("tp-aicfg-provider").value : "";
      if (reqSeq === tpAiModelsFetchSeq && epoch === authEpoch && curProv === prov) {
        fail(err, $("tp-aicfg-status"));
      }
    } finally {
      if (btn) btn.disabled = !isAdminOperator();
    }
  });
}
if ($("tp-aicfg-model-select")) {
  $("tp-aicfg-model-select").addEventListener("change", () => {
    if ($("tp-aicfg-model")) $("tp-aicfg-model").value = $("tp-aicfg-model-select").value;
  });
}
if ($("tp-aicfg-save-btn")) {
  $("tp-aicfg-save-btn").addEventListener("click", async () => {
    const rawKey = $("tp-aicfg-key") ? $("tp-aicfg-key").value.trim() : "";
    const provider = $("tp-aicfg-provider").value;
    const aiCache = ensureTpAiSettingsCache();
    const configured = (aiCache.providers || []).find((p) => p.provider === provider)?.configured;
    if (!rawKey && !configured) {
      fail(new Error("尚未配置该服务商，请输入 API Key"), $("tp-aicfg-status"));
      return;
    }
    try {
      const saved = await post("/api/v1/ai/settings", {
        provider,
        model_name: $("tp-aicfg-model").value.trim(),
        base_url: $("tp-aicfg-baseurl").value.trim(),
        api_key: rawKey,
        action: "UPSERT",
      });
      Object.assign(ensureTpAiSettingsCache(), saved);
      syncTpAiProviderForm();
      renderTpAiModelStatus();
      if ($("tp-aicfg-status")) $("tp-aicfg-status").textContent = "✅ 已保存并脱敏存储 API Key";
      showToast("AI 模型配置已保存");
    } catch (err) {
      fail(err, $("tp-aicfg-status"));
    }
  });
}
if ($("tp-aicfg-del-btn")) {
  $("tp-aicfg-del-btn").addEventListener("click", async () => {
    try {
      const pv = $("tp-aicfg-provider").value;
      const saved = await post("/api/v1/ai/settings", {
        provider: pv,
        model_name: $("tp-aicfg-model").value.trim() || (pv === "deepseek" ? "deepseek-chat" : "custom-model"),
        base_url: $("tp-aicfg-baseurl").value.trim() || (pv === "deepseek" ? "https://api.deepseek.com" : "https://example.invalid"),
        api_key: "",
        action: "DELETE",
      });
      Object.assign(ensureTpAiSettingsCache(), saved);
      syncTpAiProviderForm();
      renderTpAiModelStatus();
      if ($("tp-aicfg-status")) $("tp-aicfg-status").textContent = "🗑 已删除该平台 API Key";
      showToast("已删除该平台 API Key");
    } catch (err) {
      fail(err, $("tp-aicfg-status"));
    }
  });
}

function syncTpClearSecretToggle(inputId, toggleId, hasSavedSecret) {
  const input = $(inputId), toggle = $(toggleId);
  if (toggle) { toggle.checked = false; toggle.disabled = !hasSavedSecret; }
  if (input) { input.value = ""; input.disabled = false; }
}
for (const [inputId, toggleId] of [["tp-smtp-pass", "tp-smtp-pass-clear"], ["tp-bot-secret", "tp-bot-secret-clear"]]) {
  if ($(toggleId) && $(inputId)) $(toggleId).addEventListener("change", () => {
    $(inputId).disabled = $(toggleId).checked;
    if ($(toggleId).checked) $(inputId).value = "";
  });
}

function syncTpBotFormByTab() {
  const aiCache = ensureTpAiSettingsCache();
  const botMeta = {
    feishu: ["tp-bot-tab-feishu", "sp-bot-badge-feishu", "飞书机器人配置"],
    dingtalk: ["tp-bot-tab-dingtalk", "sp-bot-badge-dingtalk", "钉钉加签机器人配置"],
    wecom: ["tp-bot-tab-wecom", "sp-bot-badge-wecom", "企业微信机器人配置"],
  };
  for (const [pf, [tabId, badgeId]] of Object.entries(botMeta)) {
    if ($(tabId)) $(tabId).classList.toggle("active", tpActiveBotTab === pf);
    const rec = (aiCache.bots || []).find((b) => b.platform === pf) || {};
    const hasCfg = Boolean(rec.webhook_configured || rec.webhook_url || rec.app_id || rec.app_secret_masked);
    if ($(badgeId)) {
      $(badgeId).textContent = rec.enabled ? "● 已启用" : (hasCfg ? "○ 已配置 · 未启用" : "○ 未启用");
      $(badgeId).className = rec.enabled ? "sp-bot-on" : "sp-bot-off";
    }
  }
  const smtpCfg = aiCache.smtp || {};
  const smtpConfigured = Boolean(smtpCfg.configured || (smtpCfg.smtp_host && smtpCfg.to_emails));
  if ($("tp-bot-tab-smtp")) $("tp-bot-tab-smtp").classList.toggle("active", tpActiveBotTab === "smtp");
  if ($("sp-bot-badge-smtp")) {
    $("sp-bot-badge-smtp").textContent = !smtpConfigured ? "○ 未配置" : smtpCfg.enabled ? "● 已启用" : "○ 已配置 · 未启用";
    $("sp-bot-badge-smtp").className = smtpConfigured && smtpCfg.enabled ? "sp-bot-on" : "sp-bot-off";
  }
  const isSmtp = tpActiveBotTab === "smtp";
  if ($("tp-bot-im-pane")) $("tp-bot-im-pane").hidden = isSmtp;
  if ($("tp-bot-smtp-pane")) $("tp-bot-smtp-pane").hidden = !isSmtp;
  if (isSmtp) {
    if ($("tp-smtp-enabled")) $("tp-smtp-enabled").checked = smtpCfg.enabled === true;
    if ($("tp-smtp-host")) $("tp-smtp-host").value = smtpCfg.smtp_host || "";
    if ($("tp-smtp-port")) $("tp-smtp-port").value = String(smtpCfg.smtp_port || 465);
    if ($("tp-smtp-user")) $("tp-smtp-user").value = smtpCfg.smtp_user || "";
    syncTpClearSecretToggle("tp-smtp-pass", "tp-smtp-pass-clear", Boolean(smtpCfg.smtp_password_masked));
    if ($("tp-smtp-from")) $("tp-smtp-from").value = smtpCfg.from_email || "";
    if ($("tp-smtp-to")) $("tp-smtp-to").value = smtpCfg.to_emails || "";
    if ($("tp-smtp-tls")) $("tp-smtp-tls").checked = smtpCfg.use_tls !== false;
    return;
  }
  if ($("sp-bot-active-title") && botMeta[tpActiveBotTab]) {
    $("sp-bot-active-title").textContent = botMeta[tpActiveBotTab][2];
  }
  const cur = (aiCache.bots || []).find((b) => b.platform === tpActiveBotTab) || {};
  if ($("tp-bot-enabled")) $("tp-bot-enabled").checked = Boolean(cur.enabled);
  if ($("tp-bot-appid")) $("tp-bot-appid").value = cur.app_id || "";
  syncTpClearSecretToggle("tp-bot-secret", "tp-bot-secret-clear", Boolean(cur.app_secret_masked));
  tpBotWebhookBaseline = {
    platform: tpActiveBotTab, displayed: cur.webhook_url || "",
    configured: Boolean(cur.webhook_configured || cur.webhook_url),
  };
  tpBotWebhookEdited = false;
  if ($("tp-bot-webhook")) $("tp-bot-webhook").value = tpBotWebhookBaseline.displayed;
  if ($("tp-bot-model")) $("tp-bot-model").value = cur.model_provider || "deepseek";
}
for (const [id, pf] of [["tp-bot-tab-feishu", "feishu"], ["tp-bot-tab-dingtalk", "dingtalk"], ["tp-bot-tab-wecom", "wecom"], ["tp-bot-tab-smtp", "smtp"]]) {
  if ($(id)) $(id).addEventListener("click", () => { tpActiveBotTab = pf; syncTpBotFormByTab(); });
}
if ($("tp-smtp-save-btn")) {
  $("tp-smtp-save-btn").addEventListener("click", async () => {
    try {
      const saved = await post("/api/v1/settings/email", {
        enabled: Boolean($("tp-smtp-enabled") && $("tp-smtp-enabled").checked),
        smtp_host: ($("tp-smtp-host") ? $("tp-smtp-host").value : "").trim(),
        smtp_port: (() => {
          const raw = Number($("tp-smtp-port") ? $("tp-smtp-port").value : 465);
          return Number.isFinite(raw) && raw >= 1 ? Math.max(1, Math.min(65535, Math.round(raw))) : 465;
        })(),
        smtp_user: ($("tp-smtp-user") ? $("tp-smtp-user").value : "").trim(),
        smtp_password: $("tp-smtp-pass") ? $("tp-smtp-pass").value : "",
        clear_password: Boolean($("tp-smtp-pass-clear")?.checked),
        from_email: ($("tp-smtp-from") ? $("tp-smtp-from").value : "").trim(),
        to_emails: ($("tp-smtp-to") ? $("tp-smtp-to").value : "").trim(),
        use_tls: Boolean($("tp-smtp-tls") && $("tp-smtp-tls").checked),
      });
      ensureTpAiSettingsCache().smtp = saved;
      syncTpBotFormByTab();
      if ($("tp-smtp-status")) $("tp-smtp-status").textContent = "✅ 已保存 SMTP 邮件告警配置";
      showToast("已保存 SMTP 邮件告警配置");
      if (typeof loadTpCleanAlertsCenter === "function") loadTpCleanAlertsCenter().catch(() => null);
    } catch (err) {
      fail(err, $("tp-smtp-status"));
    }
  });
}
if ($("tp-smtp-test-btn")) {
  $("tp-smtp-test-btn").addEventListener("click", async () => {
    const btn = $("tp-smtp-test-btn");
    if (btn) btn.disabled = true;
    if ($("tp-smtp-status")) $("tp-smtp-status").textContent = "⏳ 正在连接 SMTP 服务器并发送测试邮件…";
    try {
      const res = await post("/api/v1/settings/email/test", {
        smtp_host: ($("tp-smtp-host") ? $("tp-smtp-host").value : "").trim(),
        smtp_port: (() => {
          const raw = Number($("tp-smtp-port") ? $("tp-smtp-port").value : 465);
          return Number.isFinite(raw) && raw >= 1 ? Math.max(1, Math.min(65535, Math.round(raw))) : 465;
        })(),
        smtp_user: ($("tp-smtp-user") ? $("tp-smtp-user").value : "").trim(),
        smtp_password: $("tp-smtp-pass") ? $("tp-smtp-pass").value : "",
        clear_password: Boolean($("tp-smtp-pass-clear")?.checked),
        from_email: ($("tp-smtp-from") ? $("tp-smtp-from").value : "").trim(),
        to_emails: ($("tp-smtp-to") ? $("tp-smtp-to").value : "").trim(),
        use_tls: Boolean($("tp-smtp-tls") && $("tp-smtp-tls").checked),
      });
      const delivered = Boolean(res && res.delivered === true);
      const tcpOnly = Boolean(!delivered && res && res.reachable === true);
      const detail = (res && (res.detail || res.error))
        || (delivered ? "SMTP 测试邮件发送成功" : (tcpOnly ? "SMTP 端口可达但测试邮件未送达，请检查认证与发件人配置" : "SMTP 连接或认证失败"));
      if ($("tp-smtp-status")) $("tp-smtp-status").textContent = (delivered ? "✅ " : (tcpOnly ? "⚠️ " : "❌ ")) + detail;
      showToast(detail, delivered ? "ok" : "warn");
    } catch (err) {
      fail(err, $("tp-smtp-status"));
    } finally {
      if (btn) btn.disabled = !operator();
    }
  });
}
if ($("tp-bot-webhook")) {
  $("tp-bot-webhook").addEventListener("input", () => { tpBotWebhookEdited = true; });
}

function tpWebhookUpdateFor(platform) {
  const field = $("tp-bot-webhook");
  if (!field || tpBotWebhookBaseline.platform !== platform) return "";
  const value = field.value.trim();
  if (value === tpBotWebhookBaseline.displayed) return ""; // untouched: keep the server's current secret
  if (value) return value;
  return tpBotWebhookEdited && tpBotWebhookBaseline.configured ? "__CLEAR__" : "";
}

if ($("tp-bot-save-btn")) {
  $("tp-bot-save-btn").addEventListener("click", async () => {
    const platform = tpActiveBotTab;
    try {
      const saved = await post("/api/v1/ai/bots", {
        platform,
        enabled: Boolean($("tp-bot-enabled") && $("tp-bot-enabled").checked),
        app_id: ($("tp-bot-appid") ? $("tp-bot-appid").value : "").trim(),
        app_secret: $("tp-bot-secret-clear")?.checked ? "__CLEAR__" : ($("tp-bot-secret")?.value || ""),
        webhook_url: tpWebhookUpdateFor(platform),
        model_provider: $("tp-bot-model") ? $("tp-bot-model").value : "deepseek",
      });
      Object.assign(ensureTpAiSettingsCache(), saved);
      if (tpActiveBotTab === platform) {
        syncTpBotFormByTab();
        if ($("tp-bot-status")) $("tp-bot-status").textContent = "✅ 已保存 " + platform + " 群机器人配置";
      }
      showToast("已保存群聊机器人配置");
      if (typeof loadTpCleanAlertsCenter === "function") loadTpCleanAlertsCenter().catch(() => null);
    } catch (err) {
      fail(err, $("tp-bot-status"));
    }
  });
}

if (IS_REAL_BROWSER) {
  let workersPollInFlight = false;
  setInterval(() => {
    if (typeof document !== "undefined" && document.hidden) return;
    if (!role || workersPollInFlight) return;
    const activeSec = document.querySelector(".page.active");
    const view = activeSec ? activeSec.getAttribute("data-view") : "";
    if (view === "workers") {
      workersPollInFlight = true;
      loadWorkers().catch(() => null).finally(() => { workersPollInFlight = false; });
    }
  }, 10000);
}

/* ========================================================================
 * r51: 1:1 SpiderPro Single-View Minimalist De-Clutter & Row Popover Controller
 * ======================================================================== */
let tpEnvPopoverTarget = null;

function openTpEnvRowPopover(envObj, anchorBtn) {
  const pop = $("tp-env-row-menu");
  if (!pop || !anchorBtn) return;
  const isSameOpen = !pop.hidden && tpEnvPopoverAnchorBtn === anchorBtn;
  closeAllFloatingPopovers(isSameOpen ? null : "tp-env-row-menu");
  if (isSameOpen) {
    pop.hidden = true;
    tpEnvPopoverAnchorBtn = null;
    return;
  }
  tpEnvPopoverTarget = envObj;
  tpEnvPopoverAnchorBtn = anchorBtn;
  const delBtn = $("tp-erm-delete");
  if (delBtn) {
    const isProt = Boolean(envObj && envObj.protected);
    delBtn.textContent = isProt ? "🛡 受保护不可删除" : "🗑 删除环境";
    delBtn.title = isProt ? (envObj.protect_reason || "系统或运行中环境受保护") : "从平台移除或卸载此环境";
    delBtn.style.opacity = isProt ? "0.55" : "";
  }
  pop.hidden = false;
  positionFixedPopover(pop, anchorBtn, 196, 268);
}
if ($("tp-erm-shell")) {
  $("tp-erm-shell").addEventListener("click", () => {
    if ($("tp-env-row-menu")) $("tp-env-row-menu").hidden = true;
    if (tpEnvPopoverTarget) openTpEnvShellModal(tpEnvPopoverTarget, "shell");
  });
}
if ($("tp-erm-logs")) {
  $("tp-erm-logs").addEventListener("click", () => {
    if ($("tp-env-row-menu")) $("tp-env-row-menu").hidden = true;
    if (tpEnvPopoverTarget) openTpEnvShellModal(tpEnvPopoverTarget, "logs");
  });
}
if ($("tp-erm-pkgs")) {
  $("tp-erm-pkgs").addEventListener("click", () => {
    if ($("tp-env-row-menu")) $("tp-env-row-menu").hidden = true;
    if (tpEnvPopoverTarget) openTpPipModal(tpEnvPopoverTarget.profile_id, tpEnvPopoverTarget.env_kind === "node" ? "npm" : "pip");
  });
}
if ($("tp-erm-edit")) {
  $("tp-erm-edit").addEventListener("click", () => {
    if ($("tp-env-row-menu")) $("tp-env-row-menu").hidden = true;
    if (tpEnvPopoverTarget) openTpEnvShellModal(tpEnvPopoverTarget, "edit");
  });
}
if ($("tp-erm-sync")) {
  $("tp-erm-sync").addEventListener("click", () => {
    if ($("tp-env-row-menu")) $("tp-env-row-menu").hidden = true;
    if (tpEnvPopoverTarget) openTpSyncEnvModal(tpEnvPopoverTarget.profile_id, tpEnvPopoverTarget.worker_id);
  });
}
if ($("tp-erm-collab")) {
  $("tp-erm-collab").addEventListener("click", () => {
    if ($("tp-env-row-menu")) $("tp-env-row-menu").hidden = true;
    if (tpEnvPopoverTarget) openTpCollabModal("env", tpEnvPopoverTarget.profile_id);
  });
}
if ($("tp-erm-delete")) {
  $("tp-erm-delete").addEventListener("click", async () => {
    if ($("tp-env-row-menu")) $("tp-env-row-menu").hidden = true;
    if (!tpEnvPopoverTarget) return;
    try {
      await deleteTpEnvironmentRowNow(tpEnvPopoverTarget);
    } catch (err) {
      fail(err);
    }
  });
}

/* --- Task Execution History Modal (/tasks 历史) --- */
function renderTpTaskHistoryModalRows() {
  const tbody = $("tp-th-tbody");
  if (!tbody) return;
  tbody.textContent = "";
  const taskItem = tpTaskHistoryModalState.taskItem;
  const related = Array.isArray(tpTaskHistoryModalState.rows) ? tpTaskHistoryModalState.rows : [];
  const pagerSt = tpPagerStates.taskHistory || (tpPagerStates.taskHistory = { page: 1, size: 10 });
  if (!related.length) {
    pagerSt.page = 1;
    const tr = document.createElement("tr");
    const td = document.createElement("td");
    td.colSpan = 5;
    td.className = "empty-state";
    td.textContent = "暂无执行记录";
    tr.appendChild(td);
    tbody.appendChild(tr);
    if (typeof renderTpStandardPager === "function") {
      renderTpStandardPager("tp-th-pager-bar", 0, pagerSt, renderTpTaskHistoryModalRows);
    }
    return;
  }
  const paged = typeof sliceByTpPager === "function" ? sliceByTpPager(related, pagerSt) : related;
  for (const r of paged) {
    const tr = document.createElement("tr");
    const logBtn = button("查看日志", () => {
      if ($("tp-task-history-modal")) $("tp-task-history-modal").hidden = true;
      openTpLogDrawer(r.run_id, taskItem ? taskItem.id : "");
    }, false, "secondary-button");
    for (const c of [short(r.run_id, 14), r.worker_id, stateNode(r.state), formatMasterTime(r.created_at), logBtn]) {
      const td = document.createElement("td");
      if (c && typeof c === "object" && c.tagName) td.appendChild(c);
      else td.textContent = String(c);
      tr.appendChild(td);
    }
    tbody.appendChild(tr);
  }
  if (typeof renderTpStandardPager === "function") {
    renderTpStandardPager("tp-th-pager-bar", related.length, pagerSt, renderTpTaskHistoryModalRows);
  }
}

function openTpTaskHistoryModal(taskItem) {
  if ($("tp-th-title")) $("tp-th-title").textContent = "🕒 执行历史 · " + taskItem.id;
  const tplSet = new Set([taskItem.templateId, taskItem.backfillTemplateId].filter(Boolean));
  const related = (cache.runs || []).filter((r) => {
    if (r.template_id && tplSet.size) return tplSet.has(r.template_id);
    return r.worker_id === taskItem.workerId && String(r.project_version_id || "").startsWith(taskItem.projectId + "@");
  });
  tpTaskHistoryModalState = { taskItem, rows: related };
  tpPagerStates.taskHistory.page = 1;
  renderTpTaskHistoryModalRows();
  if ($("tp-task-history-modal")) $("tp-task-history-modal").hidden = false;
}
if ($("tp-th-close")) $("tp-th-close").addEventListener("click", () => { if ($("tp-task-history-modal")) $("tp-task-history-modal").hidden = true; });
if ($("tp-refresh-tasks-btn")) $("tp-refresh-tasks-btn").addEventListener("click", () => Promise.all([loadSchedules(), loadRuns()]).catch(fail));
if ($("tp-task-search-input")) $("tp-task-search-input").addEventListener("input", () => debounceUiInput("task-cards", filterTpTasksLocallyOrFallback));
if ($("tp-task-card-state-filter")) $("tp-task-card-state-filter").addEventListener("change", filterTpTasksLocallyOrFallback);
if ($("tp-task-filter-reset")) {
  $("tp-task-filter-reset").addEventListener("click", () => {
    if ($("tp-task-search-input")) $("tp-task-search-input").value = "";
    if ($("tp-task-card-node-filter")) $("tp-task-card-node-filter").value = "";
    if ($("tp-task-card-state-filter")) $("tp-task-card-state-filter").value = "";
    if ($("tp-task-card-proj-filter")) $("tp-task-card-proj-filter").value = "";
    if ($("tp-task-card-env-filter")) $("tp-task-card-env-filter").value = "";
    if ($("tp-task-card-tag-filter")) $("tp-task-card-tag-filter").value = "";
    if ($("tp-task-card-sched-filter")) $("tp-task-card-sched-filter").value = "";
    tpTaskRunningOnlyFilter = false;
    if ($("tp-task-running-only-btn")) $("tp-task-running-only-btn").classList.remove("active");
    tpPagerStates.tasks.page = 1;
    renderTpTasksFromCache();
  });
}

/* --- SpiderPro Clean Workflow Cards (/workflows) --- */
let tpCurrentSchedWf = null;

function renderTpCleanWorkflows(workflows, stepRuns) {
  const box = $("tp-workflows-clean-list");
  if (!box) return;
  box.textContent = "";
  const list = workflows || cache.workflows || [];
  if (!list.length) {
    emptyText(box, "暂无流程，点击右上角「+ 新建流程」开始编排。");
    return;
  }
  for (const wf of list) {
    const card = document.createElement("article");
    card.className = "tp-wf-clean-card";
    const top = document.createElement("div");
    top.className = "tp-wf-clean-top";
    const left = document.createElement("div");
    left.className = "tp-dist-node-title";
    const st = document.createElement("strong");
    st.textContent = wf.name || wf.workflow_id;
    const sm = document.createElement("small");
    const steps = wf.steps_json || [];
    sm.textContent = steps.map((s) => (s.step_index + 1) + ". " + s.step_name + " (" + s.worker_id + ")").join("  ──▶  ") || wf.workflow_id;
    left.appendChild(st);
    left.appendChild(sm);

    const right = document.createElement("div");
    right.className = "tp-wf-meta-pills";
    const mkMetaPill = (txt, cls = "tp-path-chip") => {
      const sp = document.createElement("span");
      sp.className = cls;
      sp.textContent = txt;
      return sp;
    };
    const isPub = wf.published !== false && wf.enabled !== false;
    right.appendChild(mkMetaPill(steps.length + " 节点"));
    if (wf.cron_expr) right.appendChild(mkMetaPill("Cron: " + wf.cron_expr));
    const wfUpd = formatMasterTime(wf.updated_at || wf.created_at || "");
    if (wfUpd) right.appendChild(mkMetaPill("更新 " + wfUpd));
    right.appendChild(mkMetaPill(wf.version_tag || "v1"));
    right.appendChild(mkMetaPill(isPub ? "已发布" : "草稿", "tp-pill " + (isPub ? "tp-pill-green" : "tp-pill-amber")));
    top.appendChild(left);
    top.appendChild(right);

    const acts = document.createElement("div");
    acts.className = "tp-wf-clean-actions";
    acts.appendChild(button("编辑", () => {
      openTpProWorkflowCanvas(wf);
    }, false, "secondary-button"));
    acts.appendChild(button("运行记录", () => {
      openTpWorkflowHistoryModal(wf, stepRuns);
    }, false, "secondary-button"));
    acts.appendChild(button(isPub ? "取消发布" : "发布", async () => {
      await post("/api/v1/spiderpro/entities", {
        entity_type: "workflow", entity_id: wf.workflow_id, action: isPub ? "UNPUBLISH" : "PUBLISH", payload: {},
      });
      showToast((isPub ? "已取消发布流程 " : "已发布流程 ") + wf.name);
      await loadWorkflows();
    }, true, "secondary-button"));
    acts.appendChild(button("外部触发", () => openTpWfWebhookModal(wf), false, "secondary-button"));
    acts.appendChild(button("定时调度", () => {
      tpCurrentSchedWf = wf;
      if ($("tp-wfs-title")) $("tp-wfs-title").textContent = "⏱ 流程定时调度 · " + wf.name;
      if ($("tp-wfs-cron")) $("tp-wfs-cron").value = wf.cron_expr || "0 2 * * *";
      if ($("tp-wf-sched-modal")) $("tp-wf-sched-modal").hidden = false;
    }, true, "secondary-button"));
    acts.appendChild(button("▶ 运行", () => openTpWorkflowRunInputsModal(wf), true, "secondary-button sp-tinted-action-btn"));
    acts.appendChild(button("删除", async () => {
      if (!(await spConfirm("确认彻底删除工作流「" + (wf.name || wf.workflow_id) + "」？删除后关联的定时调度与外部触发配置将一并失效。", { title: "删除工作流", confirmText: "确认删除" }))) return;
      try {
        await post("/api/v1/workflows/" + segment(wf.workflow_id) + "/webhook", { action: "DISABLE" }).catch(() => null);
        await post("/api/v1/spiderpro/entities", {
          entity_type: "workflow", entity_id: wf.workflow_id, action: "DELETE", payload: {},
        });
        showToast("已删除流程 " + wf.name);
        await loadWorkflows();
      } catch (err) {
        fail(err);
      }
    }, true, "danger-button"));

    card.appendChild(top);
    card.appendChild(acts);
    box.appendChild(card);
  }
}
if ($("tp-open-wf-builder-btn")) {
  $("tp-open-wf-builder-btn").addEventListener("click", () => {
    openTpProWorkflowCanvas(null);
  });
}

let spActiveAiSub = "chat";
let spActiveSettingsSub = "envvar";
let spActiveAlertsSub = "rules";
let spActiveSecuritySub = "users";
let spSlimMounted = false;

function syncSpatialSubnavs(page) {
  const envNav = $("sp-env-subnav");
  const aiNav = $("sp-ai-subnav");
  const tasksNav = $("sp-tasks-subnav");
  const govNav = $("sp-gov-subnav");
  const govPages = ["alerts", "settings", "access"];
  if (envNav) envNav.hidden = true;
  if (aiNav) aiNav.hidden = true;
  if (tasksNav) tasksNav.hidden = !(page === "runs" || page === "schedules");
  if (govNav) govNav.hidden = !govPages.includes(page);

  if (typeof document !== "undefined" && typeof document.querySelectorAll === "function") {
    document.querySelectorAll(".sp-subnav-pill").forEach((btn) => {
      let on = false;
      if (btn.dataset.spTarget) on = (btn.dataset.spTarget === page);
      else if (btn.dataset.spSettings) on = (page === "settings" && btn.dataset.spSettings === spActiveSettingsSub);
      btn.classList.toggle("active", on);
    });
  }
}

/* --- Consolidated Drawers & Merged Sub-Tab Controllers --- */
function showTpAiSubPane(which) {
  spActiveAiSub = (which === "settings") ? "settings" : (which === "bot" && !IS_REAL_BROWSER ? "bot" : "chat");
  if ($("tp-ai-chat-panel")) $("tp-ai-chat-panel").hidden = (spActiveAiSub !== "chat");
  if ($("tp-ai-config-panel")) $("tp-ai-config-panel").hidden = (spActiveAiSub !== "settings");
  if (!IS_REAL_BROWSER && $("tp-ai-bots-panel")) $("tp-ai-bots-panel").hidden = (spActiveAiSub !== "bot");
  if ($("sp-ai-drawer-tab-chat")) $("sp-ai-drawer-tab-chat").classList.toggle("active", spActiveAiSub === "chat");
  if ($("sp-ai-drawer-tab-cfg")) $("sp-ai-drawer-tab-cfg").classList.toggle("active", spActiveAiSub === "settings");
  if ($("sp-ai-drawer-toolbar")) $("sp-ai-drawer-toolbar").hidden = (spActiveAiSub !== "chat");
  syncSpatialSubnavs(currentPage);
}
function openSpAiDrawer(which, prefillPrompt) {
  closeAllFloatingPopovers();
  if ($("sp-pyver-drawer")) $("sp-pyver-drawer").hidden = true;
  if ($("sp-profile-drawer")) $("sp-profile-drawer").hidden = true;
  const drawer = $("sp-ai-drawer");
  if (drawer) drawer.hidden = false;
  showTpAiSubPane(which === "settings" ? "settings" : "chat");
  if (typeof loadTpAiCenter === "function") loadTpAiCenter().catch(() => null);
  if (prefillPrompt && $("tp-ai-prompt-input")) {
    $("tp-ai-prompt-input").value = prefillPrompt;
    if (typeof $("tp-ai-prompt-input").focus === "function") $("tp-ai-prompt-input").focus();
  }
}
function openSpPyverDrawer() {
  closeAllFloatingPopovers();
  if ($("sp-ai-drawer")) $("sp-ai-drawer").hidden = true;
  if ($("sp-profile-drawer")) $("sp-profile-drawer").hidden = true;
  const drawer = $("sp-pyver-drawer");
  if (drawer) drawer.hidden = false;
  if (typeof reloadTpManagedPyVersions === "function") reloadTpManagedPyVersions().catch(() => null);
}
function openSpProfileDrawer() {
  closeAllFloatingPopovers();
  if ($("sp-ai-drawer")) $("sp-ai-drawer").hidden = true;
  if ($("sp-pyver-drawer")) $("sp-pyver-drawer").hidden = true;
  const drawer = $("sp-profile-drawer");
  if ($("tp-profile-settings-panel")) $("tp-profile-settings-panel").hidden = false;
  if (drawer) drawer.hidden = false;
}
function switchSpAlertsSubTab(which, botChannel, opts) {
  spActiveAlertsSub = (which === "bots") ? "bots" : "rules";
  const isBots = spActiveAlertsSub === "bots";
  if ($("sp-alerts-subtab-rules")) $("sp-alerts-subtab-rules").classList.toggle("active", !isBots);
  if ($("sp-alerts-subtab-bots")) $("sp-alerts-subtab-bots").classList.toggle("active", isBots);
  if ($("tp-clean-alerts-panel")) $("tp-clean-alerts-panel").hidden = isBots;
  if ($("sp-alerts-bots-mount")) $("sp-alerts-bots-mount").hidden = !isBots;
  if ($("tp-ai-bots-panel")) $("tp-ai-bots-panel").hidden = false;
  if (role && !(opts && opts.skipLoad)) {
    if (isBots) {
      ensureTpAiSettingsCache();
      if (typeof loadTpAiCenter === "function") loadTpAiCenter().catch(() => null);
      if (botChannel && $("tp-bot-tab-" + botChannel)) $("tp-bot-tab-" + botChannel).click();
    } else if (typeof loadTpCleanAlertsCenter === "function") {
      loadTpCleanAlertsCenter().catch(() => null);
    }
  }
}
function switchSpSecuritySubTab(which, opts) {
  const canUsers = typeof isPathAllowedForSession === "function" ? isPathAllowedForSession("/users") : true;
  const canAudit = typeof isPathAllowedForSession === "function" ? isPathAllowedForSession("/audit") : true;
  if ($("sp-sec-subtab-users")) $("sp-sec-subtab-users").hidden = Boolean(role && !canUsers);
  const effectiveWhich = (role && !canUsers && canAudit) ? "audit" : which;
  spActiveSecuritySub = (effectiveWhich === "audit") ? "audit" : "users";
  const isAudit = spActiveSecuritySub === "audit";
  if ($("sp-sec-subtab-users")) $("sp-sec-subtab-users").classList.toggle("active", !isAudit);
  if ($("sp-sec-subtab-audit")) $("sp-sec-subtab-audit").classList.toggle("active", isAudit);
  if ($("sp-sec-users-pane")) $("sp-sec-users-pane").hidden = isAudit;
  if ($("sp-sec-audit-mount")) $("sp-sec-audit-mount").hidden = !isAudit;
  if ($("tp-open-add-user-btn")) $("tp-open-add-user-btn").hidden = isAudit;
  if (role && !(opts && opts.skipLoad)) {
    if (isAudit) {
      if (typeof loadAudit === "function") loadAudit().catch(() => null);
    } else if (typeof loadTaskPyroUsers === "function") {
      loadTaskPyroUsers().catch(() => null);
    }
  }
}
function loadSpMaintenanceData() {
  if (!IS_REAL_BROWSER) return Promise.resolve([]);
  const jobs = [
    typeof loadTpTaskLogFiles === "function" ? loadTpTaskLogFiles().catch(() => null) : null,
    typeof loadTpSystemUpdateStatus === "function" ? loadTpSystemUpdateStatus().catch(() => null) : null,
    typeof loadManagedFiles === "function" ? loadManagedFiles().catch(() => null) : null,
  ];
  if (!cache.masterHostLive && typeof loadWorkers === "function") {
    jobs.push(loadWorkers().catch(() => null));
  }
  return Promise.all(jobs);
}

function activateCustomSidebarNav(btnEl, hashPath) {
  document.querySelectorAll(".nav-item").forEach((node) => {
    const isTarget = node === btnEl || (node.id === "tp-nav-settings-toggle" && btnEl && btnEl.closest && btnEl.closest("#tp-settings-subnav"));
    node.classList.toggle("active", Boolean(isTarget));
    if (isTarget) node.setAttribute("aria-current", "page");
    else node.removeAttribute("aria-current");
  });
  if ($("tp-settings-subnav")) $("tp-settings-subnav").hidden = true;
  if (IS_REAL_BROWSER && hashPath && typeof window !== "undefined" && window.history && typeof window.history.replaceState === "function") {
    try { window.history.replaceState(null, "", "#" + hashPath); } catch (_) {}
  }
}

if ($("tp-nav-ai-settings")) {
  $("tp-nav-ai-settings").addEventListener("click", () => {
    if (IS_REAL_BROWSER) { openSpAiDrawer("settings"); return; }
    showPage("chat");
    showTpAiSubPane("settings");
    $("page-title").textContent = "AI 配置";
    activateCustomSidebarNav($("tp-nav-ai-settings"), "/chat/settings");
  });
}
if ($("tp-nav-ai-bot")) {
  $("tp-nav-ai-bot").addEventListener("click", () => {
    if (IS_REAL_BROWSER) {
      showPage("alerts");
      switchSpAlertsSubTab("bots");
      return;
    }
    showPage("chat");
    showTpAiSubPane("bot");
    $("page-title").textContent = "机器人配置";
    activateCustomSidebarNav($("tp-nav-ai-bot"), "/chat/bot");
  });
}

function showTpSettingsSubPane(which, opts) {
  if (IS_REAL_BROWSER) {
    if (which === "profile") {
      openSpProfileDrawer();
      return;
    }
    const norm = (which === "maintenance" || which === "update") ? "maintenance" : "envvar";
    spActiveSettingsSub = norm;
    if ($("tp-envvars-panel")) $("tp-envvars-panel").hidden = (norm !== "envvar");
    if ($("sp-maintenance-panel")) $("sp-maintenance-panel").hidden = (norm !== "maintenance");
    if ($("tp-update-settings-panel")) $("tp-update-settings-panel").hidden = false;
    const isEn = tpUiLang === "en";
    const zhH2 = norm === "maintenance" ? "系统维护" : "全局变量与密钥";
    const enH2 = norm === "maintenance" ? "System Maintenance" : "Global Env Vars";
    const zhSub = norm === "maintenance"
      ? "管理历史日志列表的显示策略、LocalFS 存储水位与主控版本更新。"
      : "集中维护跨节点爬虫任务的全局 API 密钥、代理配置与脱敏环境变量。";
    const enSub = norm === "maintenance"
      ? "Manage historical log display retention, LocalFS storage watermark, and master upgrades."
      : "Centrally maintain masked global API keys, proxy settings, and environment variables across nodes.";
    const h2 = typeof document !== "undefined" && typeof document.querySelector === "function"
      ? document.querySelector('.page[data-view="settings"] .page-heading h2') : null;
    const sub = typeof document !== "undefined" && typeof document.querySelector === "function"
      ? document.querySelector('.page[data-view="settings"] .page-heading .subcopy') : null;
    if (h2) {
      if (h2.dataset) h2.dataset.spZh = zhH2;
      h2.textContent = isEn ? enH2 : zhH2;
    }
    if (sub) {
      if (sub.dataset) sub.dataset.spZh = zhSub;
      sub.textContent = isEn ? enSub : zhSub;
    }
    if ($("page-title") && currentPage === "settings") {
      if ($("page-title").dataset) $("page-title").dataset.spZh = zhH2;
      $("page-title").textContent = isEn ? enH2 : zhH2;
    }
    if (currentPage === "settings" && !(opts && opts.skipHash) && typeof window !== "undefined" && window.history && typeof window.history.replaceState === "function") {
      try { window.history.replaceState(null, "", norm === "maintenance" ? "#/settings/maintenance" : "#/settings/env-var"); } catch (_) {}
    }
    if (role && !(opts && opts.skipLoad)) {
      if (norm === "envvar" && typeof loadTpEnvVars === "function") loadTpEnvVars().catch(() => null);
      if (norm === "maintenance") loadSpMaintenanceData();
    }
    syncSpatialSubnavs(currentPage);
    return;
  }
  spActiveSettingsSub = which || "profile";
  if ($("tp-profile-settings-panel")) $("tp-profile-settings-panel").hidden = (which !== "profile");
  if ($("tp-envvars-panel")) $("tp-envvars-panel").hidden = (which !== "envvar");
  if ($("tp-update-settings-panel")) $("tp-update-settings-panel").hidden = (which !== "update");
  syncSpatialSubnavs(currentPage);
}
if ($("tp-nav-settings-toggle")) {
  $("tp-nav-settings-toggle").addEventListener("click", (ev) => {
    if (ev && typeof ev.stopPropagation === "function") ev.stopPropagation();
    const sub = $("tp-settings-subnav");
    if (!sub) return;
    const willOpen = sub.hidden;
    closeAllFloatingPopovers(willOpen ? "tp-settings-subnav" : null);
    sub.hidden = !willOpen;
    $("tp-nav-settings-toggle").setAttribute("aria-expanded", String(willOpen));
  });
}
if (typeof document !== "undefined" && typeof document.querySelectorAll === "function") {
  document.querySelectorAll(".sp-subnav-pill").forEach((btn) => {
    btn.addEventListener("click", () => {
      if (btn.dataset.spTarget) {
        showPage(btn.dataset.spTarget);
      } else if (btn.dataset.spAi) {
        openSpAiDrawer(btn.dataset.spAi);
      } else if (btn.dataset.spSettings) {
        const wasSettings = currentPage === "settings";
        spActiveSettingsSub = btn.dataset.spSettings;
        showPage("settings");
        showTpSettingsSubPane(btn.dataset.spSettings, { skipLoad: !wasSettings });
      }
    });
  });
}
if ($("sp-open-pyver-drawer-btn")) $("sp-open-pyver-drawer-btn").addEventListener("click", () => openSpPyverDrawer());
if ($("sp-pyver-drawer-close")) $("sp-pyver-drawer-close").addEventListener("click", () => {
  if ($("sp-pyver-drawer")) $("sp-pyver-drawer").hidden = true;
  if ($("tp-pyver-row-menu")) $("tp-pyver-row-menu").hidden = true;
  tpPyVerPopoverAnchorBtn = null;
});
if ($("sp-ai-drawer-close")) $("sp-ai-drawer-close").addEventListener("click", () => { if ($("sp-ai-drawer")) $("sp-ai-drawer").hidden = true; });
if ($("sp-ai-drawer-tab-chat")) $("sp-ai-drawer-tab-chat").addEventListener("click", () => showTpAiSubPane("chat"));
if ($("sp-ai-drawer-tab-cfg")) $("sp-ai-drawer-tab-cfg").addEventListener("click", () => showTpAiSubPane("settings"));
if ($("sp-profile-drawer-close")) $("sp-profile-drawer-close").addEventListener("click", () => { if ($("sp-profile-drawer")) $("sp-profile-drawer").hidden = true; });
if ($("sp-alerts-subtab-rules")) $("sp-alerts-subtab-rules").addEventListener("click", () => switchSpAlertsSubTab("rules"));
if ($("sp-alerts-subtab-bots")) $("sp-alerts-subtab-bots").addEventListener("click", () => switchSpAlertsSubTab("bots"));
if ($("sp-sec-subtab-users")) $("sp-sec-subtab-users").addEventListener("click", () => switchSpSecuritySubTab("users"));
if ($("sp-sec-subtab-audit")) $("sp-sec-subtab-audit").addEventListener("click", () => switchSpSecuritySubTab("audit"));
if ($("sp-nav-sub-maint")) {
  $("sp-nav-sub-maint").addEventListener("click", () => {
    if (role && typeof isPageAllowed === "function" && !isPageAllowed("settings")) return;
    const wasSettings = currentPage === "settings";
    spActiveSettingsSub = "maintenance";
    showPage("settings");
    if (wasSettings) showTpSettingsSubPane("maintenance");
    activateCustomSidebarNav($("sp-nav-sub-maint"), "/settings/maintenance");
  });
}
if ($("sp-maint-purge-files-btn")) {
  $("sp-maint-purge-files-btn").addEventListener("click", async () => {
    const node = $("sp-maint-purge-files-btn");
    if (node.dataset.busy) return;
    node.dataset.busy = "true";
    node.disabled = true;
    try {
      clearError();
      await purgeExpiredFilesNow();
      if ($("sp-maint-files-status")) {
        $("sp-maint-files-status").textContent = ($("managed-file-status") && $("managed-file-status").textContent) || "已完成到期临时文件清理";
      }
      showToast("已完成 LocalFS 到期文件清理");
    } catch (error) {
      fail(error, $("sp-maint-files-status"));
    } finally {
      delete node.dataset.busy;
      updatePermissions();
    }
  });
}
if ($("sp-top-cluster-pill")) $("sp-top-cluster-pill").addEventListener("click", () => showPage("workers"));
if ($("sp-bento-goto-workers")) $("sp-bento-goto-workers").addEventListener("click", () => showPage("workers"));
if ($("sp-home-shell-open")) $("sp-home-shell-open").addEventListener("click", () => showPage("environments"));
if ($("sp-stream-tab-runs") && $("sp-stream-tab-chart")) {
  $("sp-stream-tab-runs").addEventListener("click", () => {
    $("sp-stream-tab-runs").classList.add("active");
    $("sp-stream-tab-chart").classList.remove("active");
    if ($("sp-stream-runs-pane")) $("sp-stream-runs-pane").hidden = false;
    if ($("sp-stream-chart-pane")) $("sp-stream-chart-pane").hidden = true;
  });
  $("sp-stream-tab-chart").addEventListener("click", () => {
    $("sp-stream-tab-chart").classList.add("active");
    $("sp-stream-tab-runs").classList.remove("active");
    if ($("sp-stream-runs-pane")) $("sp-stream-runs-pane").hidden = true;
    if ($("sp-stream-chart-pane")) $("sp-stream-chart-pane").hidden = false;
    renderTpDailyTrendChart();
  });
}
function launchHomeAiPrompt(text) {
  if (IS_REAL_BROWSER) {
    openSpAiDrawer("chat", text);
    return;
  }
  showPage("chat");
  showTpAiSubPane("chat");
  if ($("tp-ai-prompt-input") && text) {
    $("tp-ai-prompt-input").value = text;
    if (typeof $("tp-ai-prompt-input").focus === "function") $("tp-ai-prompt-input").focus();
  }
}
if ($("sp-home-ai-diag-btn")) $("sp-home-ai-diag-btn").addEventListener("click", () => launchHomeAiPrompt("当前集群节点、项目与任务整体运行状态如何？"));
if ($("sp-home-ai-fail-btn")) $("sp-home-ai-fail-btn").addEventListener("click", () => launchHomeAiPrompt("帮我排查最近失败的爬虫任务并给出修复建议"));
if ($("sp-home-ai-send")) $("sp-home-ai-send").addEventListener("click", () => launchHomeAiPrompt(($("sp-home-ai-input") && $("sp-home-ai-input").value.trim()) || "请帮我检查集群健康状态"));
if ($("sp-home-ai-input")) {
  $("sp-home-ai-input").addEventListener("keydown", (ev) => {
    if (ev && ev.key === "Enter") launchHomeAiPrompt($("sp-home-ai-input").value.trim());
  });
}
if ($("sp-dock-new-task")) {
  $("sp-dock-new-task").addEventListener("click", () => {
    showPage("runs");
    if ($("tp-open-create-task-btn") && !$("tp-open-create-task-btn").disabled) $("tp-open-create-task-btn").click();
  });
}
if ($("sp-dock-workflow")) $("sp-dock-workflow").addEventListener("click", () => showPage("schedules"));
if ($("sp-dock-shell")) $("sp-dock-shell").addEventListener("click", () => showPage("environments"));
if ($("sp-dock-ai")) $("sp-dock-ai").addEventListener("click", () => openSpAiDrawer("chat"));
if ($("sp-dock-settings")) $("sp-dock-settings").addEventListener("click", () => { showPage("alerts"); switchSpAlertsSubTab("rules"); });
if ($("tp-nav-sub-envvar")) {
  $("tp-nav-sub-envvar").addEventListener("click", () => {
    if (role && typeof isPageAllowed === "function" && !isPageAllowed("settings")) return;
    const wasSettings = currentPage === "settings";
    spActiveSettingsSub = "envvar";
    showPage("settings");
    if (wasSettings) showTpSettingsSubPane("envvar");
    activateCustomSidebarNav($("tp-nav-sub-envvar"), "/settings/env-var");
  });
}

/* --- Hide All Legacy Complex Engineering Panels & Consolidate Streamlined IA in Real Browser Mode --- */
function applyTaskPyroCleanMinimalistMode() {
  if (!IS_REAL_BROWSER) return;
  if ($("tp-version-badge")) $("tp-version-badge").hidden = true;

  // Add "← 返回项目列表" button inside #project-id IDE panel
  const ideHost = $("project-id")?.closest(".panel");
  if (ideHost) {
    ideHost.hidden = true;
    const backBtn = button("← 返回项目卡片列表", () => {
      ideHost.hidden = true;
      if ($("tp-projects-cards-panel")) $("tp-projects-cards-panel").hidden = false;
    }, false, "secondary-button");
    ideHost.insertBefore(backBtn, ideHost.firstChild);
  }

  // Idempotent DOM Consolidation: re-parent live functional widgets into streamlined 6-nav IA
  if (!spSlimMounted) {
    spSlimMounted = true;
    // 1. Merge Crawl Metrics into Dashboard Tab 2 (#sp-dash-metrics-mount)
    const metricsSec = document.querySelector('.page[data-view="metrics"]');
    const dashMetricsMount = $("sp-dash-metrics-mount");
    if (metricsSec && dashMetricsMount) {
      [...metricsSec.children].forEach((ch) => {
        if (!ch.classList.contains("page-heading")) dashMetricsMount.appendChild(ch);
      });
    }
    // 2. Move IM Bots Config into Alerts & Notifications Tab 2 (#sp-alerts-bots-mount)
    if ($("tp-ai-bots-panel") && $("sp-alerts-bots-mount")) {
      $("tp-ai-bots-panel").hidden = false;
      $("sp-alerts-bots-mount").appendChild($("tp-ai-bots-panel"));
    }
    // 3. Move Unified Audit Trail into Access & Audit Tab 2 (#sp-sec-audit-mount)
    const auditCard = document.querySelector('.page[data-view="audit"] > .sp-detail-shell');
    if (auditCard && $("sp-sec-audit-mount")) {
      $("sp-sec-audit-mount").appendChild(auditCard);
    }
    // 4. Assemble System Maintenance (Log Retention + LocalFS Gauge + Version Update)
    const logsSlot = $("sp-maint-logs-slot");
    if (logsSlot) {
      if ($("tp-log-days-select")) logsSlot.appendChild($("tp-log-days-select"));
      const autoLbl = $("tp-log-autoclean-chk")?.closest("label");
      if (autoLbl) logsSlot.appendChild(autoLbl);
      if ($("tp-log-save-policy-btn")) logsSlot.appendChild($("tp-log-save-policy-btn"));
      if ($("tp-log-clean-all-btn")) logsSlot.appendChild($("tp-log-clean-all-btn"));
    }
    const ringCard = document.querySelector(".sp-file-ring-card");
    if (ringCard && $("sp-maint-storage-slot")) {
      $("sp-maint-storage-slot").appendChild(ringCard);
    }
    if ($("tp-update-settings-panel") && $("sp-maint-update-slot")) {
      $("tp-update-settings-panel").hidden = false;
      $("sp-maint-update-slot").appendChild($("tp-update-settings-panel"));
    }
    // 5. Move Python Versions into Slide-Over Drawer (#sp-pyver-drawer)
    if ($("tp-open-add-pyver-btn") && $("sp-pyver-drawer-actions")) {
      $("sp-pyver-drawer-actions").appendChild($("tp-open-add-pyver-btn"));
    }
    const pyverKpi = document.querySelector('.page[data-view="templates"] > .sp-kpi-3-grid');
    if ($("sp-pyver-drawer-body")) {
      if (pyverKpi) $("sp-pyver-drawer-body").appendChild(pyverKpi);
      if ($("tp-python-versions-panel")) $("sp-pyver-drawer-body").appendChild($("tp-python-versions-panel"));
    }
    // 6. Move AI Chat & Model Config into Slide-Over AI Copilot Drawer (#sp-ai-drawer)
    const chatTopTools = document.querySelector('.page[data-view="chat"] > .page-heading > .row-actions');
    if (chatTopTools && $("sp-ai-drawer-toolbar")) {
      $("sp-ai-drawer-toolbar").appendChild(chatTopTools);
    }
    if ($("sp-ai-drawer-body")) {
      if ($("tp-ai-chat-panel")) $("sp-ai-drawer-body").appendChild($("tp-ai-chat-panel"));
      if ($("tp-ai-config-panel")) $("sp-ai-drawer-body").appendChild($("tp-ai-config-panel"));
    }
    // 7. Move Profile & Password into Avatar Slide-Over Drawer (#sp-profile-drawer)
    if ($("tp-profile-settings-panel") && $("sp-profile-drawer-body")) {
      $("tp-profile-settings-panel").hidden = false;
      $("sp-profile-drawer-body").appendChild($("tp-profile-settings-panel"));
    }
  }

  // Hide legacy panels & cluttered buttons across all sections
  const hideElements = [
    // dashboard redundant sub-tabs & legacy 10 cards
    $("tp-tab-tasks"),
    $("tp-tab-nodes"),
    $("tp-tab-charts"),
    $("tp-pane-tasks"),
    $("tp-pane-nodes"),
    $("tp-pane-charts"),
    ...document.querySelectorAll('#tp-pane-overview > .stat-grid'),
    // runs (/tasks)
    $("auto-refresh")?.closest("label"),
    $("runs-state-cards"),
    $("runs-quick-launch-panel"),
    $("runs-spider-drilldown-panel"),
    $("runs")?.closest(".panel"),
    // schedules (/workflows)
    $("run-due-schedules"),
    $("run-automation-tick"),
    ...document.querySelectorAll('.page[data-view="schedules"] .plain-guide-strip'),
    $("schedule-id")?.closest(".equal-grid"),
    $("schedules")?.closest(".panel"),
    $("unattended-enabled")?.closest(".panel"),
    $("unattended-patrol-runs")?.closest(".panel"),
    $("tp-wf-editor-panel"),
    ...document.querySelectorAll('.page[data-view="schedules"] details > summary'),
    $("workflows-table")?.closest(".table-wrap"),
    $("workflow-runs-table")?.closest(".table-wrap"),
    // projects (/projects)
    $("download-scaffold-btn"),
    $("renew-all-deployments-btn"),
    $("projects")?.closest(".panel"),
    $("versions")?.closest(".panel"),
    $("project-pointers")?.closest("details"),
    // environments (/environments)
    $("unified-env-panel"),
    $("runtimes")?.closest(".panel"),
    $("runtime-id")?.closest("details"),
    // python-versions (/templates)
    document.querySelector('.page[data-view="templates"] button[data-action="templates"]'),
    $("catalog-template-id")?.closest(".panel"),
    $("template-catalog")?.closest(".panel"),
    $("templates")?.closest("details") || $("templates")?.closest(".panel"),
    // distribution (/workers)
    $("maintain-all-journals-btn"),
    $("collect-all-workers-telemetry"),
    document.querySelector('.page[data-view="workers"] button[data-action="workers"]'),
    $("worker-cards"),
    $("onboard-worker-id")?.closest(".equal-grid"),
    $("workers-overview")?.closest(".panel"),
    $("worker-telemetry-history")?.closest(".panel"),
    // users (/access)
    $("group-card-admin")?.closest(".scene-card-grid"),
    $("check-acl-policy")?.closest(".panel"),
    $("access-principals")?.closest(".panel"),
    $("access-policies")?.closest(".panel"),
    $("rotate-credential")?.closest("details"),
    // logs (/logs)
    document.querySelector('.page[data-view="logs"] button[data-action="runs"]'),
    $("logs-status-board"),
    $("logs-inline-console-panel"),
    $("log-runs")?.closest(".panel"),
    // persistent files (/files)
    $("browse-project-files"),
    $("purge-expired-files"),
    $("file-scene-seeds")?.closest(".scene-card-grid"),
    $("create-managed-file")?.closest(".panel"),
    $("managed-files")?.closest(".panel"),
    $("managed-file-quotas")?.closest(".panel"),
    // settings (/settings)
    document.querySelector('.page[data-view="settings"] button[data-action="settings"]'),
    document.querySelector('.page[data-view="settings"] > .feature-grid'),
    $("settings-capacity")?.closest(".panel"),
    $("settings-certificates")?.closest(".panel"),
    $("create-checkpoint")?.closest("details"),
    // alerts (/alerts) — replace legacy complex threshold panels with SpiderPro Clean Alert Center
    document.querySelector('.page[data-view="alerts"] .telemetry-banner-panel'),
    $("alert-rule-id")?.closest(".panel"),
    $("alert-rules")?.closest(".panel"),
    $("alert-events")?.closest(".panel"),
    // hide noisy legacy dual-circle banners & guide strips on detailed sub-pages
    document.querySelector('.page[data-view="templates"] .plain-guide-strip'),
    document.querySelector('.page[data-view="templates"] .telemetry-banner-panel'),
    document.querySelector('.page[data-view="logs"] .telemetry-banner-panel'),
    document.querySelector('.page[data-view="files"] .telemetry-banner-panel'),
    document.querySelector('.page[data-view="audit"] .telemetry-banner-panel'),
    document.querySelector('.page[data-view="settings"] .telemetry-banner-panel'),
  ];
  for (const el of hideElements) {
    if (el) el.hidden = true;
  }
  switchTpDashTab("overview", { skipHash: true });
  showTpAiSubPane("chat");
  showTpSettingsSubPane("envvar", { skipLoad: true });
  switchSpAlertsSubTab("rules", null, { skipLoad: true });
  switchSpSecuritySubTab("users", { skipLoad: true });
  syncSpatialSubnavs(currentPage);
}
if (typeof document !== "undefined" && typeof document.querySelectorAll === "function") {
  document.querySelectorAll("[data-sp-log-lvl]").forEach((btn) => {
    btn.addEventListener("click", () => {
      spLiveLogLevel = btn.dataset.spLogLvl || "ALL";
      document.querySelectorAll("[data-sp-log-lvl]").forEach((b) => b.classList.toggle("active", b === btn));
      renderSpLiveLogPre();
    });
  });
}
if ($("sp-logs-live-refresh")) {
  $("sp-logs-live-refresh").addEventListener("click", () => {
    if (spLiveLogRunId) loadSpLiveLogStudio(spLiveLogRunId, spLiveLogTaskName).catch(() => null);
    else loadTpTaskLogFiles().catch(() => null);
  });
}
if ($("sp-logs-live-export")) {
  $("sp-logs-live-export").addEventListener("click", () => {
    const pre = $("sp-logs-live-pre");
    const txt = pre ? pre.textContent : "";
    const a = document.createElement("a");
    a.href = "data:text/plain;charset=utf-8," + encodeURIComponent(txt);
    a.download = (spLiveLogTaskName || "spiderpro") + ".log";
    document.body.appendChild(a);
    a.click();
    a.remove();
    showToast("已导出日志正文");
  });
}
if ($("tp-prof-new-pwd")) {
  $("tp-prof-new-pwd").addEventListener("input", () => {
    const v = $("tp-prof-new-pwd").value || "";
    let score = 0;
    if (v.length >= 6) score += 1;
    if (v.length >= 10) score += 1;
    if (/[a-z]/.test(v) && /[A-Z]/.test(v)) score += 1;
    if (/\d/.test(v)) score += 1;
    if (/[^A-Za-z0-9]/.test(v)) score += 1;
    const bars = $("sp-pwd-strength-bars");
    const lbl = $("sp-pwd-strength-lbl");
    if (bars && typeof bars.querySelectorAll === "function") {
      bars.querySelectorAll("i").forEach((seg, idx) => {
        seg.className = idx < score ? (score >= 4 ? "is-strong" : (score >= 2 ? "is-mid" : "is-weak")) : "";
      });
    }
    if (lbl) {
      lbl.textContent = !v ? "输入新密码检测强度" : (score >= 4 ? "高强度" : (score >= 2 ? "中等强度" : "强度偏弱"));
    }
  });
}
applyTaskPyroCleanMinimalistMode();

/* ========================================================================
 * r52: Complete Functional Wiring (Tasks API, Project Edit, Workflow Cron, PyVer ⋯ Menu, Netdisk Mkdir, Clean Notifications)
 * ======================================================================== */
let tpTaskRunningOnlyFilter = false;
const tpSelectedTaskIds = new Set();

function syncTpTasksBatchBar() {
  const bar = $("tp-tasks-batch-bar");
  if (!bar) return;
  bar.hidden = tpSelectedTaskIds.size === 0;
  if ($("tp-tasks-batch-count")) $("tp-tasks-batch-count").textContent = "已选 " + tpSelectedTaskIds.size + " 项";
}
const tpPagerStates = {
  tasks: { page: 1, size: 10 },
  projects: { page: 1, size: 10 },
  envs: { page: 1, size: 10 },
  alertHistory: { page: 1, size: 10 },
  pipPackages: { page: 1, size: 10 },
  logFiles: { page: 1, size: 10 },
  netdisk: { page: 1, size: 10 },
  taskHistory: { page: 1, size: 10 },
  workflowHistory: { page: 1, size: 10 },
  users: { page: 1, size: 10 },
  envVars: { page: 1, size: 10 },
  pyVersions: { page: 1, size: 10 },
};
let tpAlertHistoryCache = [];
let tpTaskHistoryModalState = { taskItem: null, rows: [] };
let tpWorkflowHistoryModalState = { wf: null, hist: [] };

function sliceByTpPager(items, st) {
  const totalPages = Math.max(1, Math.ceil(items.length / st.size));
  if (st.page > totalPages) st.page = totalPages;
  if (st.page < 1) st.page = 1;
  const start = (st.page - 1) * st.size;
  return items.slice(start, start + st.size);
}

function renderTpStandardPager(barId, totalCount, st, onChange) {
  const bar = $(barId);
  if (!bar) return;
  bar.textContent = "";
  const totalPages = Math.max(1, Math.ceil(totalCount / st.size));
  if (st.page > totalPages) st.page = totalPages;
  const fromIdx = totalCount === 0 ? 0 : ((st.page - 1) * st.size + 1);
  const toIdx = Math.min(totalCount, st.page * st.size);

  const left = document.createElement("span");
  left.textContent = "显示 " + fromIdx + " 到 " + toIdx + " 条，共 " + totalCount + " 条";

  const right = document.createElement("div");
  right.className = "tp-std-pager-right";
  const sizeLbl = document.createElement("span");
  sizeLbl.textContent = "每页行数";
  const sizeSel = document.createElement("select");
  for (const sz of [10, 20, 50]) {
    const o = document.createElement("option");
    o.value = String(sz);
    o.textContent = String(sz);
    if (sz === st.size) o.selected = true;
    sizeSel.appendChild(o);
  }
  sizeSel.addEventListener("change", () => {
    st.size = Number(sizeSel.value) || 10;
    st.page = 1;
    onChange();
  });
  const pageInfo = document.createElement("span");
  pageInfo.textContent = "第 " + st.page + " 页，共 " + totalPages + " 页";

  const mkNav = (txt, title, targetPage, disabled) => {
    const b = document.createElement("button");
    b.type = "button";
    b.className = "tp-std-pager-btn";
    b.textContent = txt;
    b.title = title;
    b.setAttribute("aria-label", title);
    b.disabled = disabled;
    b.addEventListener("click", () => {
      st.page = targetPage;
      onChange();
    });
    return b;
  };
  right.appendChild(sizeLbl);
  right.appendChild(sizeSel);
  right.appendChild(pageInfo);
  right.appendChild(mkNav("«", "转到第一页", 1, st.page <= 1));
  right.appendChild(mkNav("‹", "上一页", st.page - 1, st.page <= 1));
  right.appendChild(mkNav("›", "下一页", st.page + 1, st.page >= totalPages));
  right.appendChild(mkNav("»", "转到最后一页", totalPages, st.page >= totalPages));

  bar.appendChild(left);
  bar.appendChild(right);
}

let tpTasksLivePollTimer = null;
let tpTasksLastLoadAt = 0;

function stopTpTasksPoll() {
  if (tpTasksLivePollTimer) {
    clearTimeout(tpTasksLivePollTimer);
    tpTasksLivePollTimer = null;
  }
}

let tpTaskStripActiveDragCount = 0;
let tpTasksRenderDeferred = false;
const tpTaskScrollState = new Map();
const tpTaskCardMeta = new WeakMap();

function flushDeferredTpTasksRender() {
  if (tpTaskStripActiveDragCount <= 0 && tpTasksRenderDeferred) {
    tpTasksRenderDeferred = false;
    renderTpTasksFromCache();
  }
}

async function loadTpTasksList() {
  if (!IS_REAL_BROWSER) return;
  const epoch = authEpoch;
  tpTasksLastLoadAt = Date.now();
  stopTpTasksPoll();
  let hasRunning = false;
  try {
    const res = await request("/api/v1/spiderpro/tasks").catch(() => null);
    if (epoch !== authEpoch || !role) return;
    if (res && Array.isArray(res.tasks)) {
      tpTasksApiCache = res.tasks;
      if (tpTaskStripActiveDragCount > 0) {
        tpTasksRenderDeferred = true;
      } else {
        tpTasksRenderDeferred = false;
        renderTpTasksFromCache();
      }
      hasRunning = res.tasks.some((t) => Boolean(t && t.is_running));
    } else if (Array.isArray(tpTasksApiCache)) {
      hasRunning = tpTasksApiCache.some((t) => Boolean(t && t.is_running));
    }
  } finally {
    const tasksActive = Boolean(document.body && !document.hidden
      && role
      && epoch === authEpoch
      && document.querySelector('.page[data-view="runs"].active'));
    if (tasksActive) {
      const intervalMs = hasRunning ? 2500 : 15000;
      tpTasksLivePollTimer = setTimeout(() => {
        tpTasksLivePollTimer = null;
        if (role && epoch === authEpoch && !document.hidden && document.querySelector('.page[data-view="runs"].active')) {
          loadTpTasksList().catch(() => null);
        }
      }, intervalMs);
    }
  }
}

function getMasterDayKey(ts) {
  const d = ts ? new Date(ts) : new Date();
  if (Number.isNaN(d.getTime())) return "";
  try {
    const parts = new Intl.DateTimeFormat("en-CA", {
      timeZone: "Asia/Shanghai",
      year: "numeric",
      month: "2-digit",
      day: "2-digit",
    }).formatToParts(d);
    const get = (t) => (parts.find((p) => p.type === t) || {}).value || "";
    return get("year") + "-" + get("month") + "-" + get("day");
  } catch (_) {
    return new Date(d.getTime() + 8 * 3600 * 1000).toISOString().slice(0, 10);
  }
}

function isTaskRunTodayOrLive(it) {
  if (!it || !it.lastRun) return false;
  if (it.isRunning || ["RUNNING", "LEASED"].includes(String(it.lastRun.state || "").toUpperCase())) {
    return true;
  }
  const runTs = it.lastRun.finished_at || it.lastRun.started_at || it.lastRun.created_at || "";
  if (!runTs) return false;
  if (getMasterDayKey(runTs) === getMasterDayKey(null)) return true;
  const runMs = new Date(runTs).getTime();
  if (!Number.isFinite(runMs)) return false;
  const ageMs = Date.now() - runMs;
  return ageMs >= -300000 && ageMs <= 24 * 3600 * 1000;
}

function isTaskRunPrevNightCycle(it) {
  if (!it || !it.lastRun || it.isRunning) return false;
  if (["RUNNING", "LEASED"].includes(String(it.lastRun.state || "").toUpperCase())) return false;
  const runTs = it.lastRun.finished_at || it.lastRun.started_at || it.lastRun.created_at || "";
  if (!runTs || getMasterDayKey(runTs) === getMasterDayKey(null)) return false;
  return isTaskRunTodayOrLive(it);
}

function syncTpStatsNavButtons(meta) {
  if (!meta || !meta.statWrap || !meta.navBar || !meta.progBox) return;
  const el = meta.statWrap;
  const maxScroll = Math.max(0, (el.scrollWidth || 0) - (el.clientWidth || 0));
  const hasOverflow = maxScroll > 2;
  meta.navBar.hidden = !hasOverflow;
  if (meta.progBox.classList && typeof meta.progBox.classList.toggle === "function") {
    meta.progBox.classList.toggle("has-stats-overflow", hasOverflow);
  }
  if (!hasOverflow) return;
  const cur = Math.max(0, Number(el.scrollLeft || 0));
  if (meta.prevBtn) meta.prevBtn.disabled = cur <= 1;
  if (meta.nextBtn) meta.nextBtn.disabled = cur >= maxScroll - 1;
}

function slideTpStatsStripBy(meta, direction) {
  if (!meta || !meta.statWrap) return;
  const el = meta.statWrap;
  const maxScroll = Math.max(0, (el.scrollWidth || 0) - (el.clientWidth || 0));
  if (maxScroll <= 1) return;
  const step = Math.max(180, Math.round((el.clientWidth || 260) * 0.72));
  const next = Math.max(0, Math.min(maxScroll, Number(el.scrollLeft || 0) + direction * step));
  if (meta.it && meta.it.id) {
    tpTaskScrollState.set(meta.it.id + ":stats", next);
  }
  if (typeof el.scrollTo === "function") {
    try { el.scrollTo({ left: next, behavior: "smooth" }); }
    catch (_) { el.scrollLeft = next; }
  } else {
    el.scrollLeft = next;
  }
  if (Math.abs(Number(el.scrollLeft || 0) - next) > 1 && typeof el.scrollTo !== "function") {
    el.scrollLeft = next;
  }
  syncTpStatsNavButtons(meta);
}

function bindTpHorizDragAndWheelScroll(el, scrollKey = "", onScrollSync = null) {
  if (!el || typeof el.addEventListener !== "function") return;
  let pointerDown = false;
  let dragging = false;
  let startX = 0;
  let startScrollLeft = 0;
  let lastX = 0;
  let lastT = 0;
  let velocityPxPerMs = 0;
  let inertiaRaf = 0;
  const hasWinEvents = Boolean(typeof window !== "undefined" && typeof window.addEventListener === "function" && typeof window.removeEventListener === "function");

  const cancelInertia = () => {
    if (inertiaRaf && typeof cancelAnimationFrame === "function") {
      cancelAnimationFrame(inertiaRaf);
    }
    inertiaRaf = 0;
  };

  const persistScroll = (val) => {
    if (scrollKey) tpTaskScrollState.set(scrollKey, Math.max(0, Number(val) || 0));
    if (typeof onScrollSync === "function") onScrollSync();
  };

  el.addEventListener("scroll", () => {
    persistScroll(el.scrollLeft);
  });

  el.addEventListener("wheel", (e) => {
    const maxScroll = Math.max(0, (el.scrollWidth || 0) - (el.clientWidth || 0));
    if (maxScroll <= 1) return;
    cancelInertia();
    let dy = Number(e && e.deltaY) || 0;
    let dx = Number(e && e.deltaX) || 0;
    if (e && e.deltaMode === 1) {
      dy *= 36;
      dx *= 36;
    }
    let delta = Math.abs(dx) > Math.abs(dy) ? dx : dy;
    if (delta === 0) return;
    if (IS_REAL_BROWSER && Math.abs(dx) === 0 && Math.abs(delta) > 0 && Math.abs(delta) < 110) {
      delta = Math.sign(delta) * Math.max(Math.abs(delta) * 1.4, 110);
    }
    const prev = Number(el.scrollLeft || 0);
    const next = Math.max(0, Math.min(maxScroll, prev + delta));
    if (next !== prev) {
      if (typeof e.preventDefault === "function") e.preventDefault();
      el.scrollLeft = next;
      persistScroll(next);
    }
  }, { passive: false });

  const onMove = (e) => {
    if (!pointerDown) return;
    const curX = Number((e && (e.clientX ?? e.pageX)) || 0);
    const dx = curX - startX;
    if (!dragging) {
      if (Math.abs(dx) < (IS_REAL_BROWSER ? 3 : 1)) return;
      dragging = true;
      if (el.classList && typeof el.classList.add === "function") el.classList.add("is-dragging");
    }
    if (e && typeof e.preventDefault === "function") e.preventDefault();
    const now = Date.now();
    const dt = Math.max(1, now - lastT);
    velocityPxPerMs = 0.7 * (-(curX - lastX) / dt) + 0.3 * velocityPxPerMs;
    lastX = curX;
    lastT = now;
    const maxScroll = Math.max(0, (el.scrollWidth || 0) - (el.clientWidth || 0));
    const next = Math.max(0, Math.min(maxScroll > 0 ? maxScroll : Infinity, startScrollLeft - dx));
    el.scrollLeft = next;
    persistScroll(next);
  };

  const stopDrag = () => {
    if (!pointerDown) return;
    const wasDragging = dragging;
    pointerDown = false;
    dragging = false;
    tpTaskStripActiveDragCount = Math.max(0, tpTaskStripActiveDragCount - 1);
    if (el.classList && typeof el.classList.remove === "function") el.classList.remove("is-dragging");
    if (hasWinEvents) {
      window.removeEventListener("mousemove", onMove, true);
      window.removeEventListener("mouseup", stopDrag, true);
    }
    if (IS_REAL_BROWSER && wasDragging && Math.abs(velocityPxPerMs) > 0.22 && typeof requestAnimationFrame === "function") {
      let v = velocityPxPerMs * 16;
      const stepGlide = () => {
        const maxScroll = Math.max(0, (el.scrollWidth || 0) - (el.clientWidth || 0));
        if (Math.abs(v) < 0.6 || maxScroll <= 1) {
          inertiaRaf = 0;
          persistScroll(el.scrollLeft);
          flushDeferredTpTasksRender();
          return;
        }
        const cur = Number(el.scrollLeft || 0);
        const nxt = Math.max(0, Math.min(maxScroll, cur + v));
        el.scrollLeft = nxt;
        persistScroll(nxt);
        if (nxt <= 0 || nxt >= maxScroll) {
          inertiaRaf = 0;
          flushDeferredTpTasksRender();
          return;
        }
        v *= 0.91;
        inertiaRaf = requestAnimationFrame(stepGlide);
      };
      inertiaRaf = requestAnimationFrame(stepGlide);
    } else {
      flushDeferredTpTasksRender();
    }
  };

  el.addEventListener("mousedown", (e) => {
    if ((e && e.button !== undefined && e.button !== 0) || (el.scrollWidth || 0) <= (el.clientWidth || 0) + 1) return;
    cancelInertia();
    const ch = Number(el.clientHeight || 0);
    // Any click directly on `el` when `el` wraps `.tp-crawl-progress-stats-inner` (or within 2px of scrollbar bottom)
    // is a native scrollbar thumb/track interaction: NEVER preventDefault and NEVER run reverse grab-pan!
    const firstChild = el.firstElementChild || (el.children && el.children[0]) || null;
    const hasInnerTrack = Boolean(firstChild && String(firstChild.className || "").includes("tp-crawl-progress-stats-inner"));
    const directScrollbarTarget = Boolean(hasInnerTrack && e && e.target === el);
    let hitScrollbarZone = directScrollbarTarget;
    if (!hitScrollbarZone && ch > 0 && e && e.target === el) {
      if (typeof e.offsetY === "number" && (el.offsetHeight || 0) > ch && e.offsetY >= ch - 2) {
        hitScrollbarZone = true;
      } else if (typeof el.getBoundingClientRect === "function" && typeof e.clientY === "number") {
        const rect = el.getBoundingClientRect();
        if (rect && rect.height > ch && (e.clientY - rect.top) >= ch - 2) {
          hitScrollbarZone = true;
        }
      }
    }
    if (hitScrollbarZone) {
      tpTaskStripActiveDragCount += 1;
      const onScrollbarUp = () => {
        tpTaskStripActiveDragCount = Math.max(0, tpTaskStripActiveDragCount - 1);
        if (hasWinEvents) window.removeEventListener("mouseup", onScrollbarUp, true);
        persistScroll(el.scrollLeft);
        flushDeferredTpTasksRender();
      };
      if (hasWinEvents) window.addEventListener("mouseup", onScrollbarUp, true);
      return;
    }
    pointerDown = true;
    dragging = false;
    tpTaskStripActiveDragCount += 1;
    startX = Number((e && (e.clientX ?? e.pageX)) || 0);
    lastX = startX;
    lastT = Date.now();
    velocityPxPerMs = 0;
    startScrollLeft = Number(el.scrollLeft || 0);
    // Intentionally do NOT call e.preventDefault() on mousedown (CSS user-select:none already blocks selection,
    // and preserving default mousedown guarantees native scrollbar dragging can never be cancelled).
    if (hasWinEvents) {
      window.addEventListener("mousemove", onMove, true);
      window.addEventListener("mouseup", stopDrag, true);
    }
  });

  if (!hasWinEvents) {
    el.addEventListener("mousemove", onMove);
    el.addEventListener("mouseup", stopDrag);
    el.addEventListener("mouseleave", stopDrag);
  }

  el.addEventListener("touchstart", () => {
    cancelInertia();
    tpTaskStripActiveDragCount += 1;
  }, { passive: true });
  const onTouchEnd = () => {
    tpTaskStripActiveDragCount = Math.max(0, tpTaskStripActiveDragCount - 1);
    persistScroll(el.scrollLeft);
    flushDeferredTpTasksRender();
  };
  el.addEventListener("touchend", onTouchEnd, { passive: true });
  el.addEventListener("touchcancel", onTouchEnd, { passive: true });
}

function syncTpSelectOptionsIfChanged(sel, defaultLabel, pairs) {
  if (!sel) return;
  const prev = sel.value;
  const sig = pairs.map((p) => p[0] + "\t" + p[1]).join("\n");
  if (sel.dataset && sel.dataset.optSig === sig && sel.children && sel.children.length === pairs.length + 1) {
    return;
  }
  if (sel.dataset) sel.dataset.optSig = sig;
  sel.textContent = "";
  const b0 = document.createElement("option");
  b0.value = "";
  b0.textContent = defaultLabel;
  sel.appendChild(b0);
  const valSet = new Set();
  for (const [val, lbl] of pairs) {
    valSet.add(val);
    const o = document.createElement("option");
    o.value = val;
    o.textContent = lbl;
    sel.appendChild(o);
  }
  if (valSet.has(prev)) sel.value = prev;
}

function syncTpStatPillsInPlace(statWrap, pillSpecs) {
  for (let i = 0; i < pillSpecs.length; i += 1) {
    const spec = pillSpecs[i];
    let sp = statWrap.children[i];
    if (!sp) {
      sp = document.createElement("span");
      statWrap.appendChild(sp);
    }
    if (sp.className !== spec.cls) sp.className = spec.cls;
    if (sp.textContent !== spec.text) sp.textContent = spec.text;
    if (spec.title) {
      if (sp.title !== spec.title) sp.title = spec.title;
    } else if (sp.title) {
      sp.removeAttribute("title");
    }
  }
  while (statWrap.children.length > pillSpecs.length) {
    if (typeof statWrap.removeChild === "function") {
      statWrap.removeChild(statWrap.lastElementChild || statWrap.children[statWrap.children.length - 1]);
    } else {
      statWrap.children.pop();
    }
  }
}

function reconcileTpTaskCardsContainer(box, desiredCards) {
  if (!box) return;
  if (typeof box.insertBefore !== "function" || typeof box.removeChild !== "function") {
    const same = Array.isArray(box.children)
      && box.children.length === desiredCards.length
      && desiredCards.every((c, idx) => box.children[idx] === c);
    if (!same) {
      box.textContent = "";
      for (const c of desiredCards) box.appendChild(c);
    }
    return;
  }
  const desiredSet = new Set(desiredCards);
  for (const child of Array.from(box.childNodes)) {
    if (!desiredSet.has(child)) {
      box.removeChild(child);
    }
  }
  let cursor = box.firstChild;
  for (const card of desiredCards) {
    if (card === cursor) {
      cursor = cursor.nextSibling;
    } else {
      box.insertBefore(card, cursor);
    }
  }
}

// The process result and collector counters are separate observations. Older servers only
// expose active_run_id + last_run; never attribute a different run's counters to that ID.
function tpTaskCardRun(t) {
  const active = t.active_run, last = t.last_run;
  const live = (r) => r && ["LEASED", "RUNNING"].includes(String(r.state || "").toUpperCase());
  const id = String(t.active_run_id || active?.run_id || "");
  if (t.is_running || live(active)) {
    const current = (live(active) && (!id || active.run_id === id)) ? active
      : (live(last) && (!id || last.run_id === id)) ? last : null;
    return { current, live: true, activeId: id || current?.run_id || "" };
  }
  return { current: last || null, live: Boolean(live(last)), activeId: id };
}

function tpTaskCardProcessError(t) {
  const r = tpTaskCardRun(t);
  if (r.live) return false;
  const state = String(r.current?.state || "").toUpperCase();
  if (!state) return Boolean(t.has_error);
  return ["FAILED", "TIMED_OUT", "LOST"].includes(state);
}

function buildTpTaskCardView(t) {
  const selected = tpTaskCardRun(t);
  const it = {
    id: t.id,
    scheduleId: t.schedule_id || t.id,
    isSchedule: t.is_schedule,
    schedule: { schedule_id: t.schedule_id || t.id },
    templateId: t.template_id,
    workerId: t.worker_id,
    nodeStrategy: t.node_strategy || "SPECIFIC",
    firstStartAt: t.first_start_at || "",
    onceAt: t.once_at || "",
    timeoutSec: Number(t.timeout_sec) || 900,
    maxConcurrency: Number(t.max_concurrency) || 1,
    tags: t.tags || [],
    activeRunId: selected.activeId,
    logRunId: (selected.live ? selected.activeId : selected.current?.run_id) || "",
    isRunning: selected.live,
    hasError: Boolean(t.has_error),
    projectId: t.project_id,
    envId: t.env_id,
    description: t.description,
    command: t.command,
    backfillCommand: t.backfill_command || "",
    backfillTemplateId: t.backfill_template_id || "",
    headed: Boolean(t.headed),
    triggerKind: t.trigger_kind,
    intervalValue: t.interval_value,
    intervalUnit: t.interval_unit,
    cronExpr: t.cron_expr,
    schedRule: t.sched_rule,
    nextRun: t.next_run ? formatMasterTime(t.next_run) : "未调度",
    lastRun: selected.current,
    active: t.active,
  };
  const showTodayTel = isTaskRunTodayOrLive(it);
  const prevNightCycle = isTaskRunPrevNightCycle(it);
  const run = it.lastRun;
  const runState = String(run?.state || "").toUpperCase();
  const rawTel = run?.telemetry;
  const matchingTelemetry = rawTel && (!rawTel.run_id || rawTel.run_id === run?.run_id)
    && (!rawTel.attempt_id || !run?.attempt_id || rawTel.attempt_id === run.attempt_id);
  const lrTel = showTodayTel && matchingTelemetry ? rawTel : null;
  const emptyCnt = Number(lrTel?.empty_results ?? lrTel?.no_nonstop_routes ?? 0);
  const techFailCnt = Number(lrTel?.technical_failures || 0);
  const hasReqSamples = [lrTel?.requests_succeeded, lrTel?.requests_failed, emptyCnt, techFailCnt].some(n => Number(n) > 0);
  const explicitlyZero = [lrTel?.requests_succeeded, lrTel?.requests_failed].every(n => n === 0);
  const hasTelBox = Boolean(lrTel && (hasReqSamples || typeof lrTel.report_ok === "boolean" ||
    [lrTel.progress_total, lrTel.progress_current, lrTel.items_succeeded, lrTel.items_failed,
      lrTel.stored_succeeded, lrTel.stored_failed, lrTel.requests_retried].some(n => Number(n) > 0)));
  const evidenceOfProblems = techFailCnt > 0 || Number(lrTel?.stored_failed || 0) > 0 || Number(lrTel?.items_failed || 0) > 0
    || Number(lrTel?.requests_failed || 0) > emptyCnt;
  const collectionNote = lrTel?.report_ok === false ? "采集报告异常" : evidenceOfProblems ? "局部异常" : "";
  const terminal = { FAILED: "执行失败", TIMED_OUT: "执行超时", LOST: "执行失联", CANCELLED: "已取消", SUCCEEDED: "执行成功" };
  const processError = tpTaskCardProcessError(t);
  const processText = it.isRunning ? (runState === "LEASED" ? "已派发 · 等待开始" : "▶ 运行中")
    : terminal[runState] ? "上次" + terminal[runState] : runState === "QUEUED" ? "等待派发"
    : processError ? "上次执行异常" : (it.active ? "调度活跃" : "调度已暂停");
  const badgeText = processText + (collectionNote ? " · " + collectionNote : "");
  const color = processError ? "red" : runState === "CANCELLED" ? "gray" : collectionNote ? "amber"
    : it.isRunning ? "blue" : runState === "SUCCEEDED" || it.active ? "green" : "amber";
  const badgeCls = "tp-pill tp-pill-" + color;
  const badgeTitle = [processText, it.active ? "调度活跃" : "调度已暂停",
    Number.isInteger(run?.exit_code) ? "退出码 " + run.exit_code : "",
    collectionNote, emptyCnt > 0 ? "局部空结果 " + emptyCnt + "（不等于执行失败）" : "",
    "请求健康率仅反映已上报样本，不等于执行状态"].filter(Boolean).join(" · ");
  let titleText = "";
  const statPills = [];
  let hasBar = false;
  let barCls = "";
  let barVal = 0;
  let idleTitleText = "";
  let idleSubText = "";

  if (hasTelBox) {
    const cyclePrefix = prevNightCycle
      ? ("上轮 (" + formatMasterTime(it.lastRun.created_at || it.lastRun.finished_at).slice(5, 16) + ") · ")
      : "";
    titleText = lrTel.progress_total > 0
      ? (cyclePrefix + "采集进度 " + (lrTel.progress_label || (lrTel.progress_current + "/" + lrTel.progress_total + " (" + lrTel.progress_pct + "%)")))
      : (cyclePrefix + "最近采集统计");
    const reqTot = (lrTel.requests_succeeded || 0) + (lrTel.requests_failed || 0);
    const rateSrc = (lrTel.task_success_rate_pct !== null && lrTel.task_success_rate_pct !== undefined)
      ? lrTel.task_success_rate_pct
      : lrTel.route_success_rate_pct;
    const rateVal = rateSrc !== null && rateSrc !== undefined
      ? rateSrc
      : (reqTot > 0 ? Number(((lrTel.requests_succeeded || 0) * 100 / reqTot).toFixed(1)) : null);
    if (hasReqSamples && rateVal !== null) {
      statPills.push({
        cls: "tp-stat-rate",
        text: "成功率 " + rateVal + "%",
        title: (lrTel.request_health_rate_pct !== null && lrTel.request_health_rate_pct !== undefined)
          ? ("有数据命中率 " + rateVal + "% · 非技术异常率 " + lrTel.request_health_rate_pct + "%")
          : "",
      });
    }
    if (hasReqSamples && lrTel.request_health_rate_pct !== null && lrTel.request_health_rate_pct !== undefined) {
      const hVal = Number(lrTel.request_health_rate_pct);
      statPills.push({
        cls: "tp-stat-health" + (hVal < 95 ? " is-warn" : ""),
        text: "请求健康 " + hVal + "%",
        title: "非技术异常健康率（仅排除真实超时/协议异常，业务空结果不计为技术故障）",
      });
    }
    statPills.push({
      cls: "tp-stat-ok",
      text: "成功 " + (lrTel.requests_succeeded ?? 0) + (lrTel.items_succeeded && lrTel.items_succeeded !== lrTel.requests_succeeded ? (" (数据 " + lrTel.items_succeeded + ")") : ""),
      title: "",
    });
    const hasSplit = emptyCnt > 0 || techFailCnt > 0;
    statPills.push({
      cls: "tp-stat-fail",
      text: "失败 " + (lrTel.requests_failed ?? 0) + (hasSplit ? (" (" + (emptyCnt > 0 ? ("空结果" + emptyCnt + "·") : "") + "异常" + techFailCnt + ")") : ""),
      title: (Array.isArray(lrTel.top_failure_reasons) && lrTel.top_failure_reasons.length)
        ? lrTel.top_failure_reasons.map((fr) => fr.reason + " (" + fr.count + ")").join(" | ")
        : "",
    });
    if ((lrTel.stored_succeeded || 0) > 0 || (lrTel.stored_failed || 0) > 0) {
      statPills.push({
        cls: "tp-stat-store",
        text: "入库 " + (lrTel.stored_succeeded ?? 0) + (lrTel.stored_failed ? ("/败" + lrTel.stored_failed) : ""),
        title: "",
      });
    }
    if ((lrTel.requests_retried || 0) > 0) {
      statPills.push({
        cls: "tp-stat-retry",
        text: "重试 " + lrTel.requests_retried,
        title: "",
      });
    }
    if (lrTel.progress_total > 0) {
      hasBar = true;
      barCls = "tp-crawl-progress-bar" + (it.isRunning ? " is-running" : "");
      barVal = Math.max(0, Math.min(100, Number(lrTel.progress_pct) || 0));
    }
  } else {
    const prevRunShort = (it.lastRun && (it.lastRun.created_at || it.lastRun.finished_at))
      ? formatMasterTime(it.lastRun.created_at || it.lastRun.finished_at).slice(5, 16)
      : "";
    idleTitleText = !it.active
      ? "任务已暂停"
      : (prevRunShort ? ("上次已于 " + prevRunShort + " 运行") : "今日待运行");
    idleSubText = !it.active
      ? "恢复调度或手动点击运行后展示实时统计"
      : ((it.nextRun && it.nextRun !== "未调度")
        ? ((prevRunShort ? "本轮待触发 · 下次计划 " : "下次计划 ") + it.nextRun)
        : "等待下次计划触发或手动运行");
    if (it.isRunning) {
      idleTitleText = runState === "LEASED" ? "已派发 · 等待开始" : "本轮执行中";
      idleSubText = "等待本轮采集统计；尚不能判定数据健康";
    } else if (run && showTodayTel) {
      idleSubText = (terminal[runState] || "本轮") + " · 无可用采集统计" + (explicitlyZero ? "（计数为 0）" : "") + "；不能据此判断采集健康";
    }
  }

  const hasLogRun = Boolean(it.logRunId);
  const metaTriplet = [
    it.schedRule,
    it.nextRun,
    it.lastRun ? formatMasterTime(it.lastRun.created_at) : "-",
  ];
  const structSig = [
    it.id,
    Boolean(it.isSchedule),
    Boolean(it.active),
    Boolean(it.isRunning),
    String(it.activeRunId || ""),
    String(it.templateId || ""),
    String(it.workerId || ""),
    String(it.backfillTemplateId || ""),
    Boolean(it.backfillCommand),
    hasTelBox,
    hasBar,
    hasLogRun,
  ].join("\x1f");

  return {
    it, hasTelBox, hasBar, hasLogRun,
    badgeCls, badgeText, badgeTitle,
    titleText, statPills, barCls, barVal,
    idleTitleText, idleSubText, metaTriplet, structSig,
  };
}

function applyTpTaskCardViewInPlace(meta, view) {
  meta.it = view.it;
  const { it } = view;
  const wantChecked = tpSelectedTaskIds.has(it.id);
  if (meta.chk.checked !== wantChecked) meta.chk.checked = wantChecked;
  const descTitle = it.description || "无描述";
  if (meta.infoIco.title !== descTitle) meta.infoIco.title = descTitle;
  if (meta.badge.className !== view.badgeCls) meta.badge.className = view.badgeCls;
  if (meta.badge.textContent !== view.badgeText) meta.badge.textContent = view.badgeText;
  if (view.badgeTitle) {
    if (meta.badge.title !== view.badgeTitle) meta.badge.title = view.badgeTitle;
  } else if (meta.badge.title) {
    meta.badge.removeAttribute("title");
  }
  if (meta.bfBadge && it.backfillCommand) {
    const bfTitle = "局部技术异常时自动触发断点补采:\n" + it.backfillCommand;
    if (meta.bfBadge.title !== bfTitle) meta.bfBadge.title = bfTitle;
  }
  const cmdTxt = it.command || "python main.py";
  const cmdTitle = "点击展开/收起完整命令\n" + cmdTxt;
  if (meta.cmdLine.textContent !== cmdTxt) meta.cmdLine.textContent = cmdTxt;
  if (meta.cmdLine.title !== cmdTitle) meta.cmdLine.title = cmdTitle;

  if (view.hasTelBox) {
    if (meta.leftLbl.textContent !== view.titleText) meta.leftLbl.textContent = view.titleText;
    syncTpStatPillsInPlace(meta.statInner || meta.statWrap, view.statPills);
    if (view.hasBar && meta.bar) {
      if (meta.bar.className !== view.barCls) meta.bar.className = view.barCls;
      if (Number(meta.bar.value) !== view.barVal) meta.bar.value = view.barVal;
    }
    syncTpStatsNavButtons(meta);
  } else {
    if (meta.idleTitle.textContent !== view.idleTitleText) meta.idleTitle.textContent = view.idleTitleText;
    if (meta.idleSub.textContent !== view.idleSubText) meta.idleSub.textContent = view.idleSubText;
  }

  for (let i = 0; i < 3; i += 1) {
    if (meta.metaVals[i] && meta.metaVals[i].textContent !== view.metaTriplet[i]) {
      meta.metaVals[i].textContent = view.metaTriplet[i];
    }
  }
}

function createTpTaskCardElement(view) {
  const { it } = view;
  const meta = { it, structSig: view.structSig, metaVals: [] };
  const card = document.createElement("article");
  card.className = "tp-task-card-with-chk";

  const chk = document.createElement("input");
  chk.type = "checkbox";
  chk.checked = tpSelectedTaskIds.has(it.id);
  chk.addEventListener("change", () => {
    const curId = meta.it.id;
    if (chk.checked) tpSelectedTaskIds.add(curId);
    else tpSelectedTaskIds.delete(curId);
    syncTpTasksBatchBar();
  });
  meta.chk = chk;

  const main = document.createElement("div");
  main.className = "tp-task-main";
  const titleRow = document.createElement("div");
  titleRow.className = "tp-task-title-row";
  const st = document.createElement("strong");
  st.textContent = it.id;
  const infoIco = document.createElement("span");
  infoIco.className = "panel-meta";
  infoIco.title = it.description || "无描述";
  infoIco.textContent = "ⓘ";
  meta.infoIco = infoIco;

  const badge = document.createElement("span");
  badge.className = view.badgeCls;
  badge.textContent = view.badgeText;
  if (view.badgeTitle) badge.title = view.badgeTitle;
  meta.badge = badge;

  titleRow.appendChild(st);
  titleRow.appendChild(infoIco);
  titleRow.appendChild(badge);
  if (it.backfillCommand) {
    const bfBadge = document.createElement("span");
    bfBadge.className = "tp-pill tp-pill-blue sp-backfill-pill";
    bfBadge.textContent = "🔄 自动补采";
    bfBadge.title = "局部技术异常时自动触发断点补采:\n" + it.backfillCommand;
    titleRow.appendChild(bfBadge);
    meta.bfBadge = bfBadge;
  }

  const cmdLine = document.createElement("code");
  cmdLine.className = "tp-cmd-code-line";
  cmdLine.textContent = it.command || "python main.py";
  cmdLine.title = "点击展开/收起完整命令\n" + (it.command || "python main.py");
  cmdLine.addEventListener("click", () => {
    if (cmdLine.classList) cmdLine.classList.toggle("is-expanded");
  });
  meta.cmdLine = cmdLine;
  main.appendChild(titleRow);
  main.appendChild(cmdLine);

  if (view.hasTelBox) {
    const progBox = document.createElement("div");
    progBox.className = "tp-crawl-progress-box";
    const headLine = document.createElement("div");
    headLine.className = "tp-crawl-progress-head";
    const leftLbl = document.createElement("span");
    leftLbl.className = "tp-crawl-progress-title";
    leftLbl.textContent = view.titleText;
    const statWrap = document.createElement("div");
    statWrap.className = "tp-crawl-progress-stats";
    const statInner = document.createElement("div");
    statInner.className = "tp-crawl-progress-stats-inner";
    syncTpStatPillsInPlace(statInner, view.statPills);
    statWrap.appendChild(statInner);

    const navBar = document.createElement("div");
    navBar.className = "tp-stats-nav-bar";
    navBar.hidden = true;
    const prevBtn = document.createElement("button");
    prevBtn.type = "button";
    prevBtn.className = "tp-stats-nav-btn";
    prevBtn.textContent = "‹";
    prevBtn.title = "向左滑动查看指标";
    prevBtn.addEventListener("click", (ev) => {
      if (ev && typeof ev.stopPropagation === "function") ev.stopPropagation();
      slideTpStatsStripBy(meta, -1);
    });
    const nextBtn = document.createElement("button");
    nextBtn.type = "button";
    nextBtn.className = "tp-stats-nav-btn";
    nextBtn.textContent = "›";
    nextBtn.title = "向右滑动查看指标";
    nextBtn.addEventListener("click", (ev) => {
      if (ev && typeof ev.stopPropagation === "function") ev.stopPropagation();
      slideTpStatsStripBy(meta, 1);
    });
    navBar.appendChild(prevBtn);
    navBar.appendChild(nextBtn);

    meta.progBox = progBox;
    meta.leftLbl = leftLbl;
    meta.statWrap = statWrap;
    meta.statInner = statInner;
    meta.navBar = navBar;
    meta.prevBtn = prevBtn;
    meta.nextBtn = nextBtn;

    bindTpHorizDragAndWheelScroll(leftLbl, it.id + ":title");
    bindTpHorizDragAndWheelScroll(statWrap, it.id + ":stats", () => syncTpStatsNavButtons(meta));
    headLine.appendChild(leftLbl);
    headLine.appendChild(statWrap);
    progBox.appendChild(headLine);
    if (view.hasBar) {
      const bar = document.createElement("progress");
      bar.className = view.barCls;
      bar.max = 100;
      bar.value = view.barVal;
      progBox.appendChild(bar);
      meta.bar = bar;
    }
    progBox.appendChild(navBar);
    main.appendChild(progBox);
  } else {
    const idleBox = document.createElement("div");
    idleBox.className = "tp-crawl-progress-box is-idle";
    const idleHead = document.createElement("div");
    idleHead.className = "tp-crawl-progress-head";
    const idleTitle = document.createElement("span");
    idleTitle.className = "tp-crawl-progress-title";
    idleTitle.textContent = view.idleTitleText;
    const idleSub = document.createElement("span");
    idleSub.className = "tp-crawl-progress-stats";
    idleSub.textContent = view.idleSubText;
    idleHead.appendChild(idleTitle);
    idleHead.appendChild(idleSub);
    const idleBar = document.createElement("progress");
    idleBar.className = "tp-crawl-progress-bar is-idle";
    idleBar.max = 100;
    idleBar.value = 0;
    idleBox.appendChild(idleHead);
    idleBox.appendChild(idleBar);
    main.appendChild(idleBox);
    meta.idleTitle = idleTitle;
    meta.idleSub = idleSub;
  }

  const metaCols = document.createElement("div");
  metaCols.className = "tp-horiz-meta-cols";
  for (const [mLbl, mVal] of [
    ["调度", view.metaTriplet[0]],
    ["下次运行", view.metaTriplet[1]],
    ["上次运行", view.metaTriplet[2]],
  ]) {
    const mc = document.createElement("div");
    const ms = document.createElement("small");
    ms.textContent = mLbl;
    const mv = document.createElement("span");
    mv.textContent = mVal;
    mc.appendChild(ms);
    mc.appendChild(mv);
    metaCols.appendChild(mc);
    meta.metaVals.push(mv);
  }

  const acts = document.createElement("div");
  acts.className = "row-actions";
  if (it.isSchedule) {
    const pBtn = button(it.active ? "⏸" : "▶", async () => {
      const cur = meta.it;
      await post("/api/v1/schedules/" + segment(cur.scheduleId || cur.id) + "/state", { enabled: !cur.active });
      showToast((cur.active ? "已暂停" : "已恢复") + "任务 " + cur.id);
      await Promise.all([loadSchedules(), loadTpTasksList()]);
    }, true, "secondary-button tp-icon-act-btn");
    pBtn.title = it.active ? "暂停调度" : "恢复调度";
    pBtn.setAttribute("aria-label", it.active ? "暂停调度" : "恢复调度");
    acts.appendChild(pBtn);
  }
  acts.appendChild(button("▶ 运行", async () => {
    const cur = meta.it;
    try {
      const payload = { template_id: cur.templateId, worker_id: cur.workerId };
      if (cur.nodeStrategy && cur.nodeStrategy !== "SPECIFIC" && cur.nodeStrategy !== "PINNED") {
        payload.node_strategy = cur.nodeStrategy;
      }
      const created = await post("/api/v1/runs", payload);
      showToast("已派发任务 Run " + short(created.run_id, 12));
      await Promise.all([loadRuns(), loadTpTasksList()]);
    } catch (err) {
      const code = String((err && (err.code || err.message)) || err || "");
      if (code.includes("MANAGEMENT_PROJECT_NOT_DEPLOYED")) {
        showToast("项目版本尚未同步到节点 " + cur.workerId + "（刚上传请等 3–15 秒重试；远程节点请确认 Go Worker Agent 已连 443 端口）", "warn");
        return;
      }
      throw err;
    }
  }, true, "secondary-button sp-tinted-action-btn tp-task-act-pill"));
  if (it.backfillTemplateId) {
    const bfBtn = button("🔄 补采", async () => {
      const cur = meta.it;
      try {
        const payload = { template_id: cur.backfillTemplateId, worker_id: cur.workerId };
        if (cur.nodeStrategy && cur.nodeStrategy !== "SPECIFIC" && cur.nodeStrategy !== "PINNED") {
          payload.node_strategy = cur.nodeStrategy;
        }
        const created = await post("/api/v1/runs", payload);
        showToast("已派发断点补采 Run " + short(created.run_id, 12));
        await Promise.all([loadRuns(), loadTpTasksList()]);
      } catch (err) {
        const code = String((err && (err.code || err.message)) || err || "");
        if (code.includes("MANAGEMENT_PROJECT_NOT_DEPLOYED")) {
          showToast("项目版本尚未同步到节点 " + cur.workerId + "，请稍后重试", "warn");
          return;
        }
        throw err;
      }
    }, true, "secondary-button tp-task-act-pill");
    bfBtn.title = "手动触发一次断点补采:\n" + (it.backfillCommand || it.backfillTemplateId);
    acts.appendChild(bfBtn);
  }
  if (it.activeRunId) {
    acts.appendChild(button("⏹ 终止", async () => {
      const cur = meta.it;
      await post("/api/v1/runs/" + segment(cur.activeRunId) + "/cancel", {});
      showToast("已强制终止运行实例 " + short(cur.activeRunId, 10));
      await Promise.all([loadRuns(), loadTpTasksList()]);
    }, true, "danger-button tp-icon-act-btn tp-task-act-pill"));
  }
  const hBtn = button("🕒", () => openTpTaskHistoryModal(meta.it), false, "secondary-button tp-icon-act-btn");
  hBtn.title = "执行历史";
  hBtn.setAttribute("aria-label", "执行历史");
  acts.appendChild(hBtn);
  const lBtn = button("▤", () => {
    const cur = meta.it;
    if (cur.logRunId) openTpLogDrawer(cur.logRunId, cur.id);
  }, false, "secondary-button tp-icon-act-btn");
  if (view.hasLogRun) {
    lBtn.title = "查看运行日志";
    lBtn.setAttribute("aria-label", "查看运行日志");
  } else {
    lBtn.disabled = true;
    lBtn.title = "暂无运行日志";
    lBtn.setAttribute("aria-label", "暂无运行日志");
  }
  acts.appendChild(lBtn);
  const eBtn = button("✎", () => openTpCreateTaskModal(meta.it), true, "secondary-button tp-icon-act-btn");
  eBtn.title = "编辑任务";
  eBtn.setAttribute("aria-label", "编辑任务");
  acts.appendChild(eBtn);
  const dBtn = button("🗑", async () => {
    const cur = meta.it;
    if (dBtn.dataset && dBtn.dataset.busy) return;
    if (!(await spConfirm("确认删除任务「" + cur.id + "」？删除后将停用关联调度且无法恢复。", { title: "删除采集任务", confirmText: "确认删除" }))) return;
    if (dBtn.dataset) dBtn.dataset.busy = "true";
    dBtn.disabled = true;
    try {
      await post("/api/v1/spiderpro/entities", { entity_type: "task", entity_id: cur.id, action: "DELETE", payload: {} });
      tpSelectedTaskIds.delete(cur.id);
      syncTpTasksBatchBar();
      showToast("已删除任务 " + cur.id);
      await Promise.all([loadSchedules().catch(() => null), loadTpTasksList().catch(() => null)]);
      scheduleDashboardUpdate();
    } catch (err) {
      fail(err);
    } finally {
      if (dBtn.dataset) delete dBtn.dataset.busy;
      dBtn.disabled = !operator();
    }
  }, true, "danger-button tp-icon-act-btn");
  dBtn.title = "删除任务";
  dBtn.setAttribute("aria-label", "删除任务");
  acts.appendChild(dBtn);

  card.appendChild(chk);
  card.appendChild(main);
  card.appendChild(metaCols);
  card.appendChild(acts);
  tpTaskCardMeta.set(card, meta);
  return card;
}

function renderTpTasksFromCache() {
  const list = Array.isArray(tpTasksApiCache) ? tpTasksApiCache : [];
  if (Array.isArray(tpTasksApiCache) && tpSelectedTaskIds && tpSelectedTaskIds.size > 0) {
    const validIds = new Set(tpTasksApiCache.map((t) => t && t.id).filter(Boolean));
    for (const selId of [...tpSelectedTaskIds]) {
      if (!validIds.has(selId)) tpSelectedTaskIds.delete(selId);
    }
  }
  const box = $("tp-unified-tasks-list");
  if (!box) return;
  const nSel = $("tp-task-card-node-filter");
  const pSel = $("tp-task-card-proj-filter");
  const eSel = $("tp-task-card-env-filter");
  const tSel = $("tp-task-card-tag-filter");

  // Dynamically populate filter dropdowns only when option list changes (never slam open dropdowns on 2.5s poll)
  const nSet = new Set((cache.workers || []).map((w) => w.worker_id));
  for (const t of list) if (t.worker_id) nSet.add(t.worker_id);
  syncTpSelectOptionsIfChanged(nSel, "全部节点", [...nSet].map((wid) => [wid, formatWorkerDisplayLabel(wid)]));

  const pSet = new Set((cache.projects || []).map((p) => p.project_id));
  for (const t of list) if (t.project_id) pSet.add(t.project_id);
  syncTpSelectOptionsIfChanged(pSel, "全部项目", [...pSet].map((pid) => [pid, pid]));

  const eSet = new Set((cache.runtimes || []).map((r) => r.profile_id));
  for (const t of list) if (t.env_id) eSet.add(t.env_id);
  syncTpSelectOptionsIfChanged(eSel, "全部环境", [...eSet].map((eid) => [eid, eid]));

  const tagSet = new Set();
  for (const t of list) for (const tg of (t.tags || [])) tagSet.add(tg);
  syncTpSelectOptionsIfChanged(tSel, "全部标签", [...tagSet].map((tg) => [tg, tg]));

  const nodeF = nSel ? nSel.value : "";
  const projF = pSel ? pSel.value : "";
  const envF = eSel ? eSel.value : "";
  const tagF = tSel ? tSel.value : "";
  const schedF = $("tp-task-card-sched-filter") ? $("tp-task-card-sched-filter").value : "";
  const stateF = $("tp-task-card-state-filter") ? $("tp-task-card-state-filter").value : "";
  const qF = String($("tp-task-search-input") ? $("tp-task-search-input").value : "").trim().toLowerCase();

  const filtered = list.filter((t) => {
    if (nodeF && t.worker_id !== nodeF) return false;
    if (projF && t.project_id !== projF) return false;
    if (envF && t.env_id !== envF) return false;
    if (tagF && !(t.tags || []).includes(tagF)) return false;
    if (schedF && t.trigger_kind !== schedF) return false;
    if (tpTaskRunningOnlyFilter && !t.is_running) return false;
    if (stateF === "active" && !t.active) return false;
    if (stateF === "paused" && t.active) return false;
    if (stateF === "error" && !tpTaskCardProcessError(t)) return false;
    if (qF && ![t.id, t.description, t.project_id, t.env_id, t.worker_id, t.command, ...(t.tags || [])].join(" ").toLowerCase().includes(qF)) return false;
    return true;
  });

  // Snapshot existing cards & their live scrollLeft before any reconciliation
  const existingByTaskId = new Map();
  const prevChildren = Array.from(box.children || []);
  for (const child of prevChildren) {
    const m = tpTaskCardMeta.get(child);
    if (m && m.it && m.it.id) {
      if (m.leftLbl && Number(m.leftLbl.scrollLeft) > 0) {
        tpTaskScrollState.set(m.it.id + ":title", Number(m.leftLbl.scrollLeft));
      }
      if (m.statWrap && Number(m.statWrap.scrollLeft) > 0) {
        tpTaskScrollState.set(m.it.id + ":stats", Number(m.statWrap.scrollLeft));
      }
      existingByTaskId.set(m.it.id, { card: child, meta: m });
    }
  }

  if (!filtered.length) {
    emptyText(box, "未找到匹配任务，点击右上角「+ 创建任务」开始。");
    renderTpStandardPager("tp-tasks-pager-bar", 0, tpPagerStates.tasks, renderTpTasksFromCache);
    syncTpTasksBatchBar();
    return;
  }

  const pagedTasks = sliceByTpPager(filtered, tpPagerStates.tasks);
  renderTpStandardPager("tp-tasks-pager-bar", filtered.length, tpPagerStates.tasks, renderTpTasksFromCache);

  const desiredCards = [];
  const newlyMounted = [];
  for (const t of pagedTasks) {
    const view = buildTpTaskCardView(t);
    const prevEntry = existingByTaskId.get(view.it.id);
    if (prevEntry && prevEntry.meta.structSig === view.structSig) {
      applyTpTaskCardViewInPlace(prevEntry.meta, view);
      desiredCards.push(prevEntry.card);
    } else {
      const freshCard = createTpTaskCardElement(view);
      desiredCards.push(freshCard);
      newlyMounted.push(freshCard);
    }
  }

  reconcileTpTaskCardsContainer(box, desiredCards);

  // Restore persisted scrollLeft on any newly mounted cards & refresh ‹ › overflow indicators
  for (const card of newlyMounted) {
    const m = tpTaskCardMeta.get(card);
    if (!m || !m.it) continue;
    const savedTitle = tpTaskScrollState.get(m.it.id + ":title");
    if (m.leftLbl && savedTitle > 0) m.leftLbl.scrollLeft = savedTitle;
    const savedStats = tpTaskScrollState.get(m.it.id + ":stats");
    if (m.statWrap && savedStats > 0) m.statWrap.scrollLeft = savedStats;
  }
  for (const card of desiredCards) {
    const m = tpTaskCardMeta.get(card);
    if (m) syncTpStatsNavButtons(m);
  }
  if (IS_REAL_BROWSER && newlyMounted.length && typeof requestAnimationFrame === "function") {
    requestAnimationFrame(() => {
      for (const card of newlyMounted) {
        const m = tpTaskCardMeta.get(card);
        if (m) syncTpStatsNavButtons(m);
      }
    });
  }

  syncTpTasksBatchBar();
}

/* --- Python Version ⋯ Popover & XZ Auto-URL --- */
if ($("tp-apv-ver")) {
  $("tp-apv-ver").addEventListener("change", () => {
    const v = $("tp-apv-ver").value;
    if ($("tp-apv-url")) $("tp-apv-url").value = "https://registry.npmmirror.com/-/binary/python/" + v + "/Python-" + v + ".tar.xz";
  });
}
if ($("tp-pvm-copy")) {
  $("tp-pvm-copy").addEventListener("click", async () => {
    if ($("tp-pyver-row-menu")) $("tp-pyver-row-menu").hidden = true;
    if (!tpPyVerPopoverTarget) return;
    if (navigator.clipboard && navigator.clipboard.writeText) {
      await navigator.clipboard.writeText(tpPyVerPopoverTarget.version).catch(() => null);
    }
    showToast("已复制版本号 " + tpPyVerPopoverTarget.version);
  });
}
if ($("tp-pvm-default")) {
  $("tp-pvm-default").addEventListener("click", async () => {
    if ($("tp-pyver-row-menu")) $("tp-pyver-row-menu").hidden = true;
    if (!tpPyVerPopoverTarget) return;
    try {
      clearError();
      await post("/api/v1/spiderpro/entities", {
        entity_type: "pyver",
        entity_id: tpPyVerPopoverTarget.worker_id + ":" + tpPyVerPopoverTarget.version,
        action: "SET_DEFAULT",
        payload: {},
      });
      showToast("已将 Python " + tpPyVerPopoverTarget.version + " 设为默认版本");
      await reloadTpManagedPyVersions();
    } catch (err) {
      fail(err);
    }
  });
}
if ($("tp-pvm-delete")) {
  $("tp-pvm-delete").addEventListener("click", async () => {
    if ($("tp-pyver-row-menu")) $("tp-pyver-row-menu").hidden = true;
    if (!tpPyVerPopoverTarget) return;
    try {
      await deleteTpPythonVersionRowNow(tpPyVerPopoverTarget);
    } catch (err) {
      fail(err);
    }
  });
}

/* --- Edit Project Modal --- */
let tpEditingProjectObj = null;
function openTpEditProjectModal(proj) {
  tpEditingProjectObj = proj;
  if ($("tp-ep-title")) $("tp-ep-title").textContent = "编辑项目 · " + proj.project_id;
  if ($("tp-ep-workdir")) $("tp-ep-workdir").value = proj.workdir || "/";
  if ($("tp-ep-desc")) $("tp-ep-desc").value = proj.description || "";
  if ($("tp-ep-tags")) $("tp-ep-tags").value = (proj.tags || []).join(",");
  if ($("tp-ep-status")) $("tp-ep-status").textContent = "";
  if ($("tp-edit-project-modal")) $("tp-edit-project-modal").hidden = false;
}
for (const cid of ["tp-ep-close", "tp-ep-cancel"]) {
  if ($(cid)) $(cid).addEventListener("click", () => { if ($("tp-edit-project-modal")) $("tp-edit-project-modal").hidden = true; });
}
if ($("tp-ep-save")) {
  $("tp-ep-save").addEventListener("click", async () => {
    const btn = $("tp-ep-save");
    if (!tpEditingProjectObj || (btn && btn.dataset.busy)) return;
    if (btn) {
      btn.dataset.busy = "true";
      btn.disabled = true;
    }
    try {
      const epPayload = {
        workdir: ($("tp-ep-workdir") ? $("tp-ep-workdir").value : "/").trim() || "/",
        description: ($("tp-ep-desc") ? $("tp-ep-desc").value : "").trim(),
        tags: ($("tp-ep-tags") ? $("tp-ep-tags").value : "").split(",").map((s) => s.trim()).filter(Boolean),
      };
      if (tpEditingProjectObj.worker_id) epPayload.worker_id = tpEditingProjectObj.worker_id;
      if (Array.isArray(tpEditingProjectObj.worker_ids) && tpEditingProjectObj.worker_ids.length) {
        epPayload.worker_ids = tpEditingProjectObj.worker_ids;
      }
      await post("/api/v1/spiderpro/entities", {
        entity_type: "project",
        entity_id: tpEditingProjectObj.project_id,
        action: "UPSERT",
        payload: epPayload,
      });
      if ($("tp-edit-project-modal")) $("tp-edit-project-modal").hidden = true;
      showToast("已更新项目 " + tpEditingProjectObj.project_id);
      await loadTpProjectCards();
    } catch (err) {
      fail(err, $("tp-ep-status"));
    } finally {
      if (btn) {
        delete btn.dataset.busy;
        btn.disabled = !operator();
      }
    }
  });
}

/* --- Workflow Cron Schedule Modal --- */
for (const cid of ["tp-wfs-close", "tp-wfs-cancel"]) {
  if ($(cid)) $(cid).addEventListener("click", () => { if ($("tp-wf-sched-modal")) $("tp-wf-sched-modal").hidden = true; });
}
if ($("tp-wfs-save")) {
  $("tp-wfs-save").addEventListener("click", async () => {
    const btn = $("tp-wfs-save");
    if (!tpCurrentSchedWf || (btn && btn.dataset && btn.dataset.busy)) return;
    if (btn) {
      if (btn.dataset) btn.dataset.busy = "true";
      btn.disabled = true;
    }
    try {
      const cron = ($("tp-wfs-cron") ? $("tp-wfs-cron").value : "").trim();
      await post("/api/v1/spiderpro/entities", {
        entity_type: "workflow",
        entity_id: tpCurrentSchedWf.workflow_id,
        action: "UPSERT",
        payload: {
          name: tpCurrentSchedWf.name,
          description: tpCurrentSchedWf.description || "",
          cron_expr: cron,
          version_tag: tpCurrentSchedWf.version_tag || "v1",
        },
      });
      if ($("tp-wf-sched-modal")) $("tp-wf-sched-modal").hidden = true;
      showToast(cron ? ("已为流程绑定 Cron 调度: " + cron) : "已清除流程定时调度");
      await loadWorkflows();
    } catch (err) {
      fail(err, $("tp-wfs-status"));
    } finally {
      if (btn) {
        if (btn.dataset) delete btn.dataset.busy;
        btn.disabled = !operator();
      }
    }
  });
}

/* --- Netdisk Mkdir Modal --- */
for (const cid of ["tp-mk-close", "tp-mk-cancel"]) {
  if ($(cid)) $(cid).addEventListener("click", () => { if ($("tp-mkdir-modal")) $("tp-mkdir-modal").hidden = true; });
}
if ($("tp-mk-save")) {
  $("tp-mk-save").addEventListener("click", async () => {
    const folder = ($("tp-mk-name") ? $("tp-mk-name").value : "").trim().replace(/^\/+|\/+$/g, "");
    if (!/^[A-Za-z0-9._-]{1,48}$/.test(folder)) {
      fail(new Error("请输入合法文件夹名（字母/数字/连字符，如 exports）"), $("tp-mk-status"));
      return;
    }
    try {
      const fallbackProj = await resolveNetdiskUploadProjectId();
      const rel = (tpNetdiskPrefix ? (tpNetdiskPrefix + "/") : "") + folder + "/README.txt";
      await post("/api/v1/files", {
        namespace: "PROJECT_DATA",
        project_id: fallbackProj,
        relative_path: rel,
        content_type: "text/plain",
        retention_days: 365,
        content_text: "# SpiderPro Persistent Directory: " + folder + "\n",
      });
      if ($("tp-mkdir-modal")) $("tp-mkdir-modal").hidden = true;
      showToast("已创建持久化文件夹 /data/persistent/" + (tpNetdiskPrefix ? (tpNetdiskPrefix + "/") : "") + folder);
      await loadManagedFiles();
    } catch (err) {
      fail(err, $("tp-mk-status"));
    }
  });
}

/* --- System Update (/settings/update · GitHub Release Check & Non-Destructive Upgrade) --- */
let tpUpdateRequestSeq = 0;
let tpUpdateChecking = false;
let tpUpdateRepoDirty = false;
let tpUpgradeCommand = "";

function tpUpdateStatusLine(st) {
  const versions = "管理端 " + (st.current_version || "未知") + " · GitHub " + (st.latest_version || "未知");
  if (st.has_update) return "🚀 发现新版本 " + st.latest_version + "（" + versions + "）";
  if (st.version_status === "ahead") return "管理端版本领先于 GitHub 已发布版本（" + versions + "）。";
  if (st.version_status === "no_releases" || st.source === "github_empty") return "此仓库尚无 Release 或 Tag。";
  if (!st.latest_version) return "尚未检查 GitHub。检查只查询发布信息，不会自动升级。";
  if (st.version_status === "up_to_date" || st.current_version === st.latest_version) return "✅ 管理端已是最新版本（" + versions + "）。";
  return "GitHub 未报告更新（" + versions + "）。";
}

function setTpUpgradeCommand(command, upToDateText = "") {
  tpUpgradeCommand = command || "";
  const pre = $("tp-update-cmd-preview");
  if (pre) {
    pre.textContent = tpUpgradeCommand || "";
    pre.hidden = !tpUpgradeCommand;
  }
  const pillEl = $("sp-update-uptodate-pill");
  if (pillEl) {
    pillEl.hidden = Boolean(tpUpgradeCommand) || !upToDateText;
    if (upToDateText) pillEl.textContent = upToDateText;
  }
  if ($("tp-copy-update-cmd-btn")) {
    $("tp-copy-update-cmd-btn").disabled = !tpUpgradeCommand;
    $("tp-copy-update-cmd-btn").hidden = !tpUpgradeCommand;
  }
}

function renderTpSystemUpdateStatus(st) {
  if (!st) return;
  const verStr = st.current_version || "未知";
  if ($("tp-update-cur-ver")) $("tp-update-cur-ver").value = verStr;
  if ($("sp-update-ver-hero")) $("sp-update-ver-hero").textContent = verStr;
  if ($("tp-update-bundle-ver")) $("tp-update-bundle-ver").textContent = "完整安装包：" + (st.bundle_version || "未记录");
  if (tpUpdateRepoDirty) return; // Don't overwrite an edit with the previously checked source.
  if ($("tp-update-repo-input")) $("tp-update-repo-input").value = st.github_repo || "";
  const isUpToDate = !st.has_update && (st.version_status === "up_to_date" || st.version_status === "ahead" || (st.latest_version && st.current_version === st.latest_version));
  setTpUpgradeCommand(st.has_update ? st.upgrade_command : "", isUpToDate ? ("✓ 当前已是最新稳定版 " + verStr) : "");
  const stEl = $("tp-check-update-status");
  if (stEl) {
    stEl.classList.remove("tp-status-ok", "tp-status-neutral", "tp-status-err");
    stEl.classList.add(st.has_update ? "tp-status-ok" : "tp-status-neutral");
    stEl.textContent = tpUpdateStatusLine(st);
  }
  const notes = $("tp-update-release-notes");
  if (notes) {
    notes.textContent = st.latest_version && st.release_notes ? "📋 版本说明 (" + st.latest_version + "): " + st.release_notes : "";
    notes.hidden = !notes.textContent;
  }
}

async function loadTpSystemUpdateStatus() {
  if (!IS_REAL_BROWSER || tpUpdateChecking) return;
  const seq = ++tpUpdateRequestSeq;
  const st = await request("/api/v1/settings/update-status").catch(() => null);
  if (st && seq === tpUpdateRequestSeq) renderTpSystemUpdateStatus(st);
}

if ($("tp-nav-sub-update")) {
  $("tp-nav-sub-update").addEventListener("click", () => {
    const wasSettings = currentPage === "settings";
    spActiveSettingsSub = "maintenance";
    showPage("settings");
    if (wasSettings) showTpSettingsSubPane("maintenance");
    activateCustomSidebarNav($("tp-nav-sub-update"), "/settings/maintenance");
  });
}
if ($("tp-update-repo-input")) {
  $("tp-update-repo-input").addEventListener("input", () => {
    tpUpdateRepoDirty = true;
    setTpUpgradeCommand("");
    if ($("tp-update-release-notes")) $("tp-update-release-notes").hidden = true;
    if ($("tp-check-update-status")) $("tp-check-update-status").textContent = "更新来源已编辑，点击检查以核验。";
  });
}
if ($("tp-check-update-btn")) {
  $("tp-check-update-btn").addEventListener("click", async () => {
    const input = $("tp-update-repo-input");
    const repo = input ? input.value.trim() : ""; // Empty means the configured/default source on the server.
    const seq = ++tpUpdateRequestSeq;
    const epoch = authEpoch;
    tpUpdateChecking = true;
    if (input) input.disabled = true;
    setTpUpgradeCommand("");
    if ($("tp-update-release-notes")) $("tp-update-release-notes").hidden = true;
    const btn = $("tp-check-update-btn");
    if (btn) btn.disabled = true;
    if ($("tp-check-update-status")) $("tp-check-update-status").textContent = "⏳ 正在连接 GitHub 检查最新版本…";
    try {
      const st = await post("/api/v1/settings/check-update", { github_repo: repo });
      if (seq !== tpUpdateRequestSeq || epoch !== authEpoch) return;
      tpUpdateRepoDirty = false;
      renderTpSystemUpdateStatus(st);
      showToast(tpUpdateStatusLine(st));
    } catch (err) {
      if (seq !== tpUpdateRequestSeq || epoch !== authEpoch) return;
      const code = String((err && err.code) || "");
      const rawMsg = String((err && err.message) || err || "");
      if ($("tp-check-update-status")) {
        const stEl = $("tp-check-update-status");
        stEl.classList.remove("tp-status-ok", "tp-status-neutral");
        stEl.classList.add("tp-status-err");
        if (code.includes("MANAGEMENT_UPDATE_REPO_NOT_CONFIGURED") || rawMsg.includes("MANAGEMENT_UPDATE_REPO_NOT_CONFIGURED")) {
          stEl.textContent = "❌ 请输入合法的 GitHub 仓库格式（如 owner/repo）";
        } else if (err && (err.status === 401 || err.status === 403 || code.includes("FORBIDDEN"))) {
          stEl.textContent = "❌ 权限不足：" + (rawMsg || "当前账号无权检查系统更新");
        } else if (rawMsg && !rawMsg.includes("Failed to fetch")) {
          stEl.textContent = "❌ 检查更新失败：" + rawMsg;
        } else {
          stEl.textContent = "❌ 连接 GitHub 检查更新失败，请确认仓库存在且主控网络可访问 api.github.com";
        }
      }
      showToast("检查更新失败" + (rawMsg ? ("：" + rawMsg) : ""), "warn");
    } finally {
      if (seq === tpUpdateRequestSeq || epoch !== authEpoch) {
        tpUpdateChecking = false;
        if (input) input.disabled = false;
        if (btn) btn.disabled = !operator();
      }
    }
  });
}
if ($("tp-copy-update-cmd-btn")) {
  $("tp-copy-update-cmd-btn").addEventListener("click", async () => {
    if (!tpUpgradeCommand) return;
    try {
      await navigator.clipboard.writeText(tpUpgradeCommand);
      showToast("已复制整包升级命令");
    } catch (_) {
      showToast("剪贴板不可用，请手动复制上方命令");
    }
  });
}
for (const fid of ["tp-task-card-env-filter", "tp-task-card-tag-filter", "tp-task-card-sched-filter"]) {
  if ($(fid)) $(fid).addEventListener("change", () => { tpPagerStates.tasks.page = 1; renderTpTasksFromCache(); });
}
if ($("tp-task-running-only-btn")) {
  $("tp-task-running-only-btn").addEventListener("click", () => {
    tpTaskRunningOnlyFilter = !tpTaskRunningOnlyFilter;
    $("tp-task-running-only-btn").classList.toggle("active", tpTaskRunningOnlyFilter);
    tpPagerStates.tasks.page = 1;
    renderTpTasksFromCache();
  });
}
/* ========================================================================
 * r55: 1) SpiderPro Professional Online Web IDE + Live Debug Runner (Projects & Environments)
 * ======================================================================== */
let tpProIdeState = {
  mode: "project", // "project" | "env"
  projectId: "",
  workdir: "/",
  versionSha: "",
  envProfileId: "",
  workerId: "",
  files: new Map(), // path -> content_text
  readOnlyFiles: new Map(), // path -> { size, reason }
  dirtyPaths: new Set(),
  deletedPaths: new Set(),
  activePath: "main.py",
  dirty: false,
  undoStack: [],
  redoStack: [],
  newItemMode: "file",
};

function updateTpProIdeGutter() {
  const ta = $("tp-pide-code-textarea");
  const gut = $("tp-pide-gutter");
  if (!ta || !gut) return;
  const linesCount = Math.max(1, (ta.value || "").split("\n").length);
  const nums = [];
  for (let i = 1; i <= linesCount; i += 1) nums.push(String(i));
  gut.textContent = nums.join("\n");
  const curPath = ($("tp-pide-filepath") ? $("tp-pide-filepath").value : tpProIdeState.activePath) || "main.py";
  const isJs = /\.(js|mjs|cjs)$/i.test(curPath);
  const isJson = /\.json$/i.test(curPath);
  const isMd = /\.(md|txt)$/i.test(curPath);
  if ($("tp-pide-lang-tag")) {
    $("tp-pide-lang-tag").textContent = isJs ? "🟩 Node.js" : (isJson ? "📋 JSON" : (isMd ? "📝 Docs" : "🐍 Python"));
  }
  if ($("tp-pide-file-stats")) {
    $("tp-pide-file-stats").textContent = "UTF-8 · 共 " + linesCount + " 行 · " + (ta.value || "").length + " 字符";
  }
}

function isNodeRuntimeProfile(r) {
  if (!r) return false;
  if (String(r.env_kind || "").toLowerCase() === "node") return true;
  const pid = String(r.profile_id || "").toLowerCase();
  const hasPy = Boolean(r.python_version && String(r.python_version).trim());
  const hasNode = Boolean((r.node_version && String(r.node_version).trim()) || (r.node_path && String(r.node_path).trim()));
  return (!hasPy && hasNode) || (!hasPy && pid.includes("node"));
}

function selectPreferredIdeEnvForFile(fp) {
  const eSel = $("tp-pide-env");
  const wSel = $("tp-pide-worker");
  if (!eSel || tpProIdeState.mode !== "project") return;
  const wantNode = /\.(js|mjs|cjs)$/i.test(String(fp || ""));
  const wantPy = /\.py$/i.test(String(fp || ""));
  if (!wantNode && !wantPy) return;
  const selW = wSel ? wSel.value : getDefaultWorkerId();
  const pool = getMergedRuntimesList().filter((r) => r && r.enabled !== false && (!selW || r.worker_id === selW));
  if (!pool.length) return;
  const curObj = pool.find((r) => r.profile_id === eSel.value);
  if (curObj && (wantNode ? isNodeRuntimeProfile(curObj) : !isNodeRuntimeProfile(curObj))) return;
  const best = pool.find((r) => (wantNode ? isNodeRuntimeProfile(r) : !isNodeRuntimeProfile(r)));
  if (best && [...eSel.options].some((o) => o.value === best.profile_id)) {
    eSel.value = best.profile_id;
  }
}

function populateTpProIdeWorkersAndEnvs(preferredWorker, preferredEnv) {
  const wSel = $("tp-pide-worker");
  const eSel = $("tp-pide-env");
  if (wSel) {
    wSel.textContent = "";
    const workers = (cache.workers && cache.workers.length) ? cache.workers : [];
    for (const w of workers) {
      const o = document.createElement("option");
      o.value = w.worker_id;
      o.textContent = formatWorkerDisplayLabel(w.worker_id) + (w.online ? " · 在线" : "");
      wSel.appendChild(o);
    }
    if (preferredWorker && workers.some((w) => w.worker_id === preferredWorker)) {
      wSel.value = preferredWorker;
    }
  }
  const syncEnvOpts = () => {
    if (!eSel) return;
    const selW = wSel ? wSel.value : getDefaultWorkerId();
    eSel.textContent = "";
    const allEnabled = getMergedRuntimesList().filter((r) => r && r.enabled !== false);
    let rts = selW ? allEnabled.filter((r) => r.worker_id === selW) : allEnabled;
    // Order Python runtimes before Node.js runtimes by default
    rts = [...rts].sort((a, b) => Number(isNodeRuntimeProfile(a)) - Number(isNodeRuntimeProfile(b)));
    if (!rts.length) {
      const ph = document.createElement("option");
      ph.value = "";
      ph.disabled = true;
      ph.selected = true;
      ph.textContent = selW ? ("节点 " + selW + " 暂无可用环境") : "暂无可用虚拟环境";
      eSel.appendChild(ph);
      return;
    }
    for (const r of rts) {
      const o = document.createElement("option");
      o.value = r.profile_id;
      const verLbl = isNodeRuntimeProfile(r)
        ? ("Node.js " + (r.node_version || "v18"))
        : ("Python " + (r.python_version || "3"));
      o.textContent = r.profile_id + " (" + verLbl + ")";
      eSel.appendChild(o);
    }
    if (preferredEnv && rts.some((r) => r.profile_id === preferredEnv)) {
      eSel.value = preferredEnv;
    } else if (tpProIdeState.activePath) {
      selectPreferredIdeEnvForFile(tpProIdeState.activePath);
    }
  };
  syncEnvOpts();
  if (wSel) wSel.onchange = syncEnvOpts;
}

function formatTpIdeSize(bytes) {
  const n = Number(bytes || 0);
  if (n >= 1024 * 1024) return (n / (1024 * 1024)).toFixed(1) + " MB";
  if (n >= 100 * 1024) return Math.round(n / 1024) + " KB";
  if (n >= 1024) return (n / 1024).toFixed(1) + " KB";
  return n + " B";
}

function setTpProIdeOpen(isOpen) {
  const projPage = document.querySelector && document.querySelector('.page[data-view="projects"]');
  if (projPage && projPage.classList) projPage.classList.toggle("sp-projects-ide-active", Boolean(isOpen));
  const appShellEl = $("app-shell");
  if (appShellEl && appShellEl.classList) appShellEl.classList.toggle("sp-ide-focus-mode", Boolean(isOpen));
  if ($("tp-projects-cards-panel")) $("tp-projects-cards-panel").hidden = Boolean(isOpen);
  if ($("tp-pro-ide-workspace")) $("tp-pro-ide-workspace").hidden = !isOpen;
  if (isOpen && typeof window !== "undefined" && typeof window.scrollTo === "function") {
    try { window.scrollTo({ top: 0 }); } catch (_) { window.scrollTo(0, 0); }
  }
}

function getTpIdeUndoStack(fp) {
  if (!(tpProIdeState.undoByPath instanceof Map)) tpProIdeState.undoByPath = new Map();
  if (!tpProIdeState.undoByPath.has(fp)) tpProIdeState.undoByPath.set(fp, []);
  return tpProIdeState.undoByPath.get(fp);
}
function getTpIdeRedoStack(fp) {
  if (!(tpProIdeState.redoByPath instanceof Map)) tpProIdeState.redoByPath = new Map();
  if (!tpProIdeState.redoByPath.has(fp)) tpProIdeState.redoByPath.set(fp, []);
  return tpProIdeState.redoByPath.get(fp);
}
let tpProIdeOpenEpoch = 0;

function isValidTpIdePath(rawPath) {
  const s = String(rawPath || "").trim();
  if (!s || s.length > 240) return false;
  if (s.includes("\\") || /[\x00-\x1f\x7f]/.test(s)) return false;
  if (s.startsWith("/") || s.endsWith("/") || s.includes("//")) return false;
  const segs = s.split("/");
  return segs.every((seg) => seg && seg !== "." && seg !== "..");
}

function rejectOccupiedIdePath(path) {
  const occupied = [tpProIdeState.files, tpProIdeState.lazyFiles, tpProIdeState.readOnlyFiles]
    .some((files) => files instanceof Map && files.has(path));
  if (occupied) showToast("路径已存在，未覆盖：" + path + "。请使用其他名称。", "warn");
  return occupied;
}

function commitActiveIdeBufferAndRename() {
  const roMap = tpProIdeState.readOnlyFiles instanceof Map ? tpProIdeState.readOnlyFiles : new Map();
  const lazyMap = tpProIdeState.lazyFiles instanceof Map ? tpProIdeState.lazyFiles : new Map();
  const dirtySet = tpProIdeState.dirtyPaths instanceof Set ? tpProIdeState.dirtyPaths : new Set();
  const ta = $("tp-pide-code-textarea");
  const curPath = tpProIdeState.activePath;
  if (!ta || !curPath) return true;
  const activeIsRo = Boolean(roMap.has(curPath) && !tpProIdeState.files.has(curPath));
  const activeUnloaded = Boolean(lazyMap.has(curPath) && !tpProIdeState.files.has(curPath));
  if (activeIsRo || activeUnloaded || ta.readOnly) return true;
  const rawInputPath = ($("tp-pide-filepath") ? $("tp-pide-filepath").value : curPath).trim();
  const newPath = rawInputPath.replace(/^\/+|\/+$/g, "");
  if (rawInputPath && newPath !== curPath) {
    if (!isValidTpIdePath(newPath) || rawInputPath.includes("\\") || rawInputPath.startsWith("/")) {
      showToast("非法文件路径（不可包含 ..、反斜杠或以 / 开头）：" + rawInputPath, "warn");
      return false;
    }
    if (rejectOccupiedIdePath(newPath)) return false;
    const prevUndo = getTpIdeUndoStack(curPath);
    const prevRedo = getTpIdeRedoStack(curPath);
    tpProIdeState.files.delete(curPath);
    lazyMap.delete(curPath);
    dirtySet.delete(curPath);
    if (!(tpProIdeState.basePaths instanceof Set) || tpProIdeState.basePaths.has(curPath)) {
      tpProIdeState.deletedPaths.add(curPath);
    }
    tpProIdeState.activePath = newPath;
    tpProIdeState.deletedPaths.delete(newPath);
    dirtySet.add(newPath);
    tpProIdeState.dirty = true;
    if ($("tp-pide-dirty-pill")) $("tp-pide-dirty-pill").hidden = false;
    if (tpProIdeState.undoByPath instanceof Map) {
      tpProIdeState.undoByPath.delete(curPath);
      tpProIdeState.undoByPath.set(newPath, prevUndo);
    }
    if (tpProIdeState.redoByPath instanceof Map) {
      tpProIdeState.redoByPath.delete(curPath);
      tpProIdeState.redoByPath.set(newPath, prevRedo);
    }
  }
  const curVal = ta.value;
  if (tpProIdeState.files.has(tpProIdeState.activePath) && tpProIdeState.files.get(tpProIdeState.activePath) !== curVal) {
    dirtySet.add(tpProIdeState.activePath);
    tpProIdeState.dirty = true;
    if ($("tp-pide-dirty-pill")) $("tp-pide-dirty-pill").hidden = false;
  }
  tpProIdeState.files.set(tpProIdeState.activePath, curVal);
  return true;
}

function renderTpProIdeTree() {
  const treeBox = $("tp-pide-tree-box");
  if (!treeBox) return;
  treeBox.textContent = "";
  const q = String($("tp-pide-tree-search") ? $("tp-pide-tree-search").value : "").trim().toLowerCase();
  const roMap = tpProIdeState.readOnlyFiles instanceof Map ? tpProIdeState.readOnlyFiles : new Map();
  const lazyMap = tpProIdeState.lazyFiles instanceof Map ? tpProIdeState.lazyFiles : new Map();
  const dirtySet = tpProIdeState.dirtyPaths instanceof Set ? tpProIdeState.dirtyPaths : new Set();
  const allPaths = [...new Set([...tpProIdeState.files.keys(), ...lazyMap.keys(), ...roMap.keys()])].sort((a, b) => a.localeCompare(b));
  for (const fp of allPaths) {
    if (q && !fp.toLowerCase().includes(q)) continue;
    const isRo = roMap.has(fp) && !tpProIdeState.files.has(fp);
    const roInfo = isRo ? roMap.get(fp) : null;
    const rawLen = isRo
      ? Number(roInfo && roInfo.size || 0)
      : (tpProIdeState.files.has(fp) ? (tpProIdeState.files.get(fp) || "").length : Number(lazyMap.get(fp) || 0));
    const sizeText = formatTpIdeSize(rawLen);
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "tp-pro-tree-item"
      + (fp === tpProIdeState.activePath ? " active" : "")
      + (isRo ? " is-readonly" : "")
      + (!isRo && dirtySet.has(fp) ? " is-dirty" : "");
    btn.title = fp + " (" + sizeText + (isRo ? " · 只读大文件，保存发布与调试运行自动保留" : (dirtySet.has(fp) ? " · 已修改" : "")) + ")";
    const icoSpan = document.createElement("span");
    icoSpan.className = "tp-pro-tree-ico";
    icoSpan.textContent = isRo ? "🔒" : (fp.endsWith(".py") ? "🐍" : (/\.(js|mjs|cjs)$/.test(fp) ? "🟨" : (fp.endsWith(".json") ? "📋" : "📄")));
    const nameSpan = document.createElement("span");
    nameSpan.className = "tp-pro-tree-name";
    nameSpan.textContent = (!isRo && dirtySet.has(fp) ? "● " : "") + fp;
    const sz = document.createElement("small");
    sz.className = "tp-pro-tree-size";
    sz.textContent = isRo ? ("只读 " + sizeText) : sizeText;
    btn.appendChild(icoSpan);
    btn.appendChild(nameSpan);
    btn.appendChild(sz);
    btn.addEventListener("click", () => { selectTpProIdeFile(fp); });
    treeBox.appendChild(btn);
  }
}

async function selectTpProIdeFile(fp) {
  if (!commitActiveIdeBufferAndRename()) return;
  const openEpoch = tpProIdeOpenEpoch;
  const roMap = tpProIdeState.readOnlyFiles instanceof Map ? tpProIdeState.readOnlyFiles : new Map();
  const lazyMap = tpProIdeState.lazyFiles instanceof Map ? tpProIdeState.lazyFiles : new Map();
  tpProIdeState.activePath = fp;
  if (!tpProIdeState.files.has(fp) && !roMap.has(fp) && lazyMap.has(fp) && tpProIdeState.projectId && tpProIdeState.versionSha) {
    const taLoad = $("tp-pide-code-textarea");
    if (taLoad) { taLoad.readOnly = true; taLoad.value = "# 正在加载 " + fp + " …\n"; }
    let fb = null;
    let loadErr = null;
    try {
      fb = await request("/api/v1/projects/" + segment(tpProIdeState.projectId) + "/versions/" + tpProIdeState.versionSha + "/file?path=" + segment(fp));
    } catch (err) {
      loadErr = err;
    }
    if (openEpoch !== tpProIdeOpenEpoch) return;
    const fileText = fb && (typeof fb.text === "string" ? fb.text : fb.content);
    const sz = Number(lazyMap.get(fp) || 0);
    if (typeof fileText === "string") {
      lazyMap.delete(fp);
      tpProIdeState.files.set(fp, fileText);
    } else if (loadErr && loadErr.status !== 413 && loadErr.status !== 415) {
      showToast("加载文件 " + fp + " 失败，请点击左侧文件重试：" + (loadErr.message || String(loadErr)), "warn");
      if (taLoad && tpProIdeState.activePath === fp) {
        taLoad.readOnly = true;
        taLoad.value = "# [加载失败] " + fp + "\n# 原因：" + (loadErr.message || String(loadErr)) + "\n# 请重新点击左侧文件树中的该文件以重试加载。\n";
      }
      renderTpProIdeTree();
      return;
    } else {
      lazyMap.delete(fp);
      roMap.set(fp, { size: sz, reason: loadErr && loadErr.status === 413 ? "超过在线预览大小上限" : "二进制或非 UTF-8 文本文件" });
    }
    if (tpProIdeState.activePath !== fp) return;
  }
  const isRo = roMap.has(fp) && !tpProIdeState.files.has(fp);
  const ta = $("tp-pide-code-textarea");
  const fpInput = $("tp-pide-filepath");
  if (fpInput) {
    fpInput.value = fp;
    fpInput.readOnly = isRo;
  }
  if (ta) {
    ta.readOnly = isRo;
    if (isRo) {
      const info = roMap.get(fp) || {};
      ta.value = "# [只读文件] " + fp + " (" + formatTpIdeSize(info.size || 0) + ")\n"
        + "# 原因：" + (info.reason || "超过在线编辑预览上限或为二进制文件") + "\n"
        + "# 说明：点击「保存并发布版本」或「在线调试运行」时，平台会从原归档原样保留该文件，无需手动编辑。\n";
    } else {
      ta.value = tpProIdeState.files.get(fp) ?? "";
    }
    ta.scrollTop = 0;
  }
  if ($("tp-pide-gutter")) $("tp-pide-gutter").scrollTop = 0;
  const isJs = /\.(js|mjs|cjs)$/i.test(fp);
  if ($("tp-pide-cmd") && (fp.endsWith(".py") || isJs)) {
    $("tp-pide-cmd").value = (isJs ? "node " : "python ") + fp;
  }
  selectPreferredIdeEnvForFile(fp);
  updateTpProIdeGutter();
  renderTpProIdeTree();
}

async function openTpProIdeForProject(proj) {
  const openEpoch = ++tpProIdeOpenEpoch;
  showPage("projects");
  setTpProIdeOpen(true);
  if ($("tp-pide-save-pub-btn")) $("tp-pide-save-pub-btn").hidden = false;

  tpProIdeState = {
    mode: "project",
    projectId: proj.project_id,
    workdir: proj.workdir || "/",
    versionSha: "",
    envProfileId: "",
    workerId: proj.worker_id || getDefaultWorkerId(),
    files: new Map(),
    lazyFiles: new Map(),
    readOnlyFiles: new Map(),
    basePaths: new Set(),
    dirtyPaths: new Set(),
    deletedPaths: new Set(),
    activePath: "main.py",
    dirty: false,
    undoByPath: new Map(),
    redoByPath: new Map(),
    newItemMode: "file",
  };
  if ($("tp-pide-context-badge")) $("tp-pide-context-badge").textContent = "❐ 项目 IDE · " + proj.project_id + " (工作路径 " + (proj.workdir || "/") + ")";
  if ($("tp-pide-dirty-pill")) $("tp-pide-dirty-pill").hidden = true;
  populateTpProIdeWorkersAndEnvs(tpProIdeState.workerId, "");

  try {
    const verRes = await request("/api/v1/projects/" + segment(proj.project_id) + "/versions");
    if (openEpoch !== tpProIdeOpenEpoch) return;
    const latest = (verRes.versions || [])[0];
    if (latest) {
      tpProIdeState.versionSha = latest.archive_sha256;
      const listing = await request("/api/v1/projects/" + segment(proj.project_id) + "/versions/" + latest.archive_sha256 + "/files");
      if (openEpoch !== tpProIdeOpenEpoch) return;
      const allMeta = listing.files || [];
      for (const fm of allMeta) {
        tpProIdeState.basePaths.add(fm.path);
        if (fm.size <= 256000) {
          tpProIdeState.lazyFiles.set(fm.path, fm.size || 0);
        } else {
          tpProIdeState.readOnlyFiles.set(fm.path, { size: fm.size || 0, reason: "超过 256 KB 在线预览上限" });
        }
      }
      // Eagerly fetch small projects (<= 12 files) so immediate assertions & quick switching stay instant,
      // while lazy-loading larger repos on click without blocking editor open!
      const eagerTargets = allMeta.filter((fm) => fm.size <= 256000);
      const preloadList = eagerTargets.length <= 12
        ? eagerTargets
        : eagerTargets.filter((fm) => fm.path === "main.py").concat(eagerTargets.slice(0, 1)).slice(0, 1);
      for (const fm of preloadList) {
        let fb = null;
        let loadErr = null;
        try {
          fb = await request("/api/v1/projects/" + segment(proj.project_id) + "/versions/" + latest.archive_sha256 + "/file?path=" + segment(fm.path));
        } catch (err) {
          loadErr = err;
        }
        if (openEpoch !== tpProIdeOpenEpoch) return;
        const fileText = fb && (typeof fb.text === "string" ? fb.text : fb.content);
        if (typeof fileText === "string") {
          tpProIdeState.lazyFiles.delete(fm.path);
          tpProIdeState.files.set(fm.path, fileText);
        } else if (!loadErr || loadErr.status === 413 || loadErr.status === 415) {
          tpProIdeState.lazyFiles.delete(fm.path);
          tpProIdeState.readOnlyFiles.set(fm.path, { size: fm.size || 0, reason: "二进制或非 UTF-8 文本文件" });
        }
      }
    }
  } catch (_) {}
  if (openEpoch !== tpProIdeOpenEpoch) return;
  if (!tpProIdeState.files.size && !tpProIdeState.lazyFiles.size && !tpProIdeState.readOnlyFiles.size) {
    tpProIdeState.files.set("main.py", "import os, platform\nprint('Project:', " + JSON.stringify(proj.project_id) + ", 'Python:', platform.python_version())\n");
  }
  const firstFile = (tpProIdeState.files.has("main.py") || tpProIdeState.lazyFiles.has("main.py"))
    ? "main.py"
    : ([...tpProIdeState.files.keys()][0] || [...tpProIdeState.lazyFiles.keys()][0] || [...tpProIdeState.readOnlyFiles.keys()][0]);
  tpProIdeState.activePath = "";
  await selectTpProIdeFile(firstFile);
}

function openTpProIdeForEnv(envObj = null) {
  tpProIdeOpenEpoch += 1;
  showPage("projects");
  setTpProIdeOpen(true);
  const targetEnv = envObj || ((cache.runtimes || []).find((r) => r && r.enabled !== false) || (cache.runtimes || [])[0] || { profile_id: "default-env", worker_id: getDefaultWorkerId() });
  if ($("tp-pide-save-pub-btn")) $("tp-pide-save-pub-btn").hidden = true;

  tpProIdeState = {
    mode: "env",
    projectId: "",
    workdir: "/",
    versionSha: "",
    envProfileId: targetEnv.profile_id,
    workerId: targetEnv.worker_id || getDefaultWorkerId(),
    files: new Map([
      ["debug_main.py", "import os, sys, json\nprint(json.dumps({\n    'env': '" + targetEnv.profile_id + "',\n    'python': sys.version.split()[0],\n    'executable': sys.executable,\n}, ensure_ascii=False, indent=2))\n"],
    ]),
    lazyFiles: new Map(),
    readOnlyFiles: new Map(),
    dirtyPaths: new Set(["debug_main.py"]),
    deletedPaths: new Set(),
    activePath: "debug_main.py",
    dirty: false,
    undoByPath: new Map(),
    redoByPath: new Map(),
    newItemMode: "file",
  };
  if ($("tp-pide-context-badge")) $("tp-pide-context-badge").textContent = "❖ 环境在线调试台 · " + targetEnv.profile_id + " (" + (targetEnv.worker_id || getDefaultWorkerId()) + ")";
  if ($("tp-pide-dirty-pill")) $("tp-pide-dirty-pill").hidden = true;
  populateTpProIdeWorkersAndEnvs(targetEnv.worker_id || getDefaultWorkerId(), targetEnv.profile_id);
  tpProIdeState.activePath = "";
  selectTpProIdeFile("debug_main.py");
}

if ($("tp-erm-ide")) {
  $("tp-erm-ide").addEventListener("click", () => {
    if ($("tp-env-row-menu")) $("tp-env-row-menu").hidden = true;
    if (tpEnvPopoverTarget) openTpProIdeForEnv(tpEnvPopoverTarget);
  });
}
if ($("tp-open-env-ide-btn")) {
  $("tp-open-env-ide-btn").addEventListener("click", () => {
    const firstEnv = (tpDistEnvsCache && tpDistEnvsCache[0]) || (cache.runtimes && cache.runtimes[0]) || null;
    openTpProIdeForEnv(firstEnv);
  });
}
if ($("tp-pide-back-btn")) {
  $("tp-pide-back-btn").addEventListener("click", async () => {
    if (IS_REAL_BROWSER && tpProIdeState.dirty && tpProIdeState.mode === "project") {
      if (!(await spConfirm("当前项目存在未保存发布的代码修改，确定放弃修改并返回？", { title: "放弃未保存修改", confirmText: "放弃并返回" }))) return;
    }
    const wasEnv = tpProIdeState.mode === "env";
    setTpProIdeOpen(false);
    if (wasEnv) showPage("environments");
  });
}
if ($("tp-pide-code-textarea")) {
  $("tp-pide-code-textarea").addEventListener("input", () => {
    const ta = $("tp-pide-code-textarea");
    if (ta.readOnly) return;
    const uStack = getTpIdeUndoStack(tpProIdeState.activePath);
    uStack.push(tpProIdeState.files.get(tpProIdeState.activePath) || "");
    if (uStack.length > 60) uStack.shift();
    if (tpProIdeState.redoByPath instanceof Map) tpProIdeState.redoByPath.set(tpProIdeState.activePath, []);
    tpProIdeState.files.set(tpProIdeState.activePath, ta.value);
    if (tpProIdeState.dirtyPaths instanceof Set) tpProIdeState.dirtyPaths.add(tpProIdeState.activePath);
    tpProIdeState.deletedPaths.delete(tpProIdeState.activePath);
    tpProIdeState.dirty = true;
    if ($("tp-pide-dirty-pill")) $("tp-pide-dirty-pill").hidden = false;
    updateTpProIdeGutter();
    renderTpProIdeTree();
  });
  $("tp-pide-code-textarea").addEventListener("scroll", () => {
    if ($("tp-pide-gutter")) $("tp-pide-gutter").scrollTop = $("tp-pide-code-textarea").scrollTop;
  });
  $("tp-pide-code-textarea").addEventListener("keydown", (ev) => {
    if (ev.key === "Tab") {
      ev.preventDefault();
      const ta = $("tp-pide-code-textarea");
      if (ta.readOnly) return;
      const s = ta.selectionStart;
      const e = ta.selectionEnd;
      ta.value = ta.value.slice(0, s) + "    " + ta.value.slice(e);
      ta.selectionStart = ta.selectionEnd = s + 4;
      ta.dispatchEvent(new Event("input"));
    }
  });
}
if ($("tp-pide-undo-btn")) {
  $("tp-pide-undo-btn").addEventListener("click", () => {
    const ta = $("tp-pide-code-textarea");
    const uStack = getTpIdeUndoStack(tpProIdeState.activePath);
    if (!uStack.length || !ta || ta.readOnly) return;
    getTpIdeRedoStack(tpProIdeState.activePath).push(ta.value);
    const prev = uStack.pop();
    ta.value = prev;
    tpProIdeState.files.set(tpProIdeState.activePath, prev);
    if (tpProIdeState.dirtyPaths instanceof Set) tpProIdeState.dirtyPaths.add(tpProIdeState.activePath);
    updateTpProIdeGutter();
    renderTpProIdeTree();
  });
}
if ($("tp-pide-redo-btn")) {
  $("tp-pide-redo-btn").addEventListener("click", () => {
    const ta = $("tp-pide-code-textarea");
    const rStack = getTpIdeRedoStack(tpProIdeState.activePath);
    if (!rStack.length || !ta || ta.readOnly) return;
    getTpIdeUndoStack(tpProIdeState.activePath).push(ta.value);
    const nxt = rStack.pop();
    ta.value = nxt;
    tpProIdeState.files.set(tpProIdeState.activePath, nxt);
    if (tpProIdeState.dirtyPaths instanceof Set) tpProIdeState.dirtyPaths.add(tpProIdeState.activePath);
    updateTpProIdeGutter();
    renderTpProIdeTree();
  });
}
if ($("tp-pide-find-input")) {
  $("tp-pide-find-input").addEventListener("keydown", (ev) => {
    if (ev.key === "Enter" && $("tp-pide-code-textarea")) {
      const needle = $("tp-pide-find-input").value;
      if (!needle) return;
      const ta = $("tp-pide-code-textarea");
      const idx = ta.value.toLowerCase().indexOf(needle.toLowerCase(), ta.selectionEnd);
      const hit = idx >= 0 ? idx : ta.value.toLowerCase().indexOf(needle.toLowerCase(), 0);
      if (hit >= 0) {
        ta.focus();
        ta.setSelectionRange(hit, hit + needle.length);
        const lineIdx = ta.value.slice(0, hit).split("\n").length - 1;
        const cs = typeof getComputedStyle === "function" ? getComputedStyle(ta) : null;
        const parsedLh = cs ? parseFloat(cs.lineHeight) : NaN;
        const lh = Number.isFinite(parsedLh) && parsedLh > 8 ? parsedLh : 20.15;
        const targetTop = Math.max(0, Math.round(lineIdx * lh - Math.max(80, ta.clientHeight * 0.35)));
        ta.scrollTop = targetTop;
        if ($("tp-pide-gutter")) $("tp-pide-gutter").scrollTop = ta.scrollTop;
      } else {
        showToast("当前文件中未找到 " + needle, "warn");
      }
    }
  });
}
if ($("tp-pide-tree-search")) $("tp-pide-tree-search").addEventListener("input", renderTpProIdeTree);
if ($("tp-pide-new-file-btn")) {
  $("tp-pide-new-file-btn").addEventListener("click", () => {
    tpProIdeState.newItemMode = "file";
    if ($("tp-pide-newpath-input")) $("tp-pide-newpath-input").placeholder = "新文件路径，如 utils/helper.py";
    if ($("tp-pide-newpath-input")) $("tp-pide-newpath-input").value = "";
    if ($("tp-pide-newpath-box")) $("tp-pide-newpath-box").hidden = false;
  });
}
if ($("tp-pide-new-dir-btn")) {
  $("tp-pide-new-dir-btn").addEventListener("click", () => {
    tpProIdeState.newItemMode = "dir";
    if ($("tp-pide-newpath-input")) $("tp-pide-newpath-input").placeholder = "新目录名称，如 spiders";
    if ($("tp-pide-newpath-input")) $("tp-pide-newpath-input").value = "";
    if ($("tp-pide-newpath-box")) $("tp-pide-newpath-box").hidden = false;
  });
}
if ($("tp-pide-newpath-ok")) {
  $("tp-pide-newpath-ok").addEventListener("click", () => {
    const rawIn = ($("tp-pide-newpath-input") ? $("tp-pide-newpath-input").value : "").trim();
    let p = rawIn.replace(/^\/+|\/+$/g, "");
    if (!p) return;
    if (tpProIdeState.newItemMode === "dir") p = p + "/__init__.py";
    if (!isValidTpIdePath(p) || rawIn.includes("\\") || rawIn.startsWith("/")) {
      showToast("非法文件路径（不可包含 ..、反斜杠或以 / 开头）：" + rawIn, "warn");
      return;
    }
    if (rejectOccupiedIdePath(p) || !commitActiveIdeBufferAndRename()) return;
    // A pending rename may itself have claimed the requested new name.
    if (rejectOccupiedIdePath(p)) return;
    tpProIdeState.deletedPaths.delete(p);
    tpProIdeState.files.set(p, "# " + p + "\n");
    if (tpProIdeState.dirtyPaths instanceof Set) tpProIdeState.dirtyPaths.add(p);
    if ($("tp-pide-newpath-box")) $("tp-pide-newpath-box").hidden = true;
    tpProIdeState.dirty = true;
    if ($("tp-pide-dirty-pill")) $("tp-pide-dirty-pill").hidden = false;
    selectTpProIdeFile(p);
  });
}
if ($("tp-pide-del-file-btn")) {
  $("tp-pide-del-file-btn").addEventListener("click", () => {
    const roMap = tpProIdeState.readOnlyFiles instanceof Map ? tpProIdeState.readOnlyFiles : new Map();
    const lazyMap = tpProIdeState.lazyFiles instanceof Map ? tpProIdeState.lazyFiles : new Map();
    if (tpProIdeState.files.size + roMap.size + lazyMap.size <= 1) {
      showToast("至少保留一个项目文件", "warn");
      return;
    }
    const cur = tpProIdeState.activePath;
    tpProIdeState.files.delete(cur);
    roMap.delete(cur);
    lazyMap.delete(cur);
    if (tpProIdeState.dirtyPaths instanceof Set) tpProIdeState.dirtyPaths.delete(cur);
    if (!(tpProIdeState.basePaths instanceof Set) || tpProIdeState.basePaths.has(cur)) {
      tpProIdeState.deletedPaths.add(cur);
    }
    tpProIdeState.dirty = true;
    if ($("tp-pide-dirty-pill")) $("tp-pide-dirty-pill").hidden = false;
    const nextFile = [...tpProIdeState.files.keys()][0] || [...lazyMap.keys()][0] || [...roMap.keys()][0];
    tpProIdeState.activePath = "";
    if (nextFile) selectTpProIdeFile(nextFile);
  });
}
if ($("tp-pide-save-pub-btn")) {
  $("tp-pide-save-pub-btn").addEventListener("click", async () => {
    const btn = $("tp-pide-save-pub-btn");
    if (!tpProIdeState.projectId || (btn && btn.dataset.busy)) return;
    const openEpoch = tpProIdeOpenEpoch;
    const epoch = authEpoch;
    const targetProjectId = tpProIdeState.projectId;
    if (btn) {
      btn.dataset.busy = "true";
      btn.disabled = true;
    }
    try {
      if (!commitActiveIdeBufferAndRename()) return;
      const dirtySet = tpProIdeState.dirtyPaths instanceof Set ? tpProIdeState.dirtyPaths : new Set();
      const hasBase = Boolean(tpProIdeState.versionSha && /^[0-9a-f]{64}$/i.test(tpProIdeState.versionSha));
      const editTargets = hasBase ? [...dirtySet].filter((p) => tpProIdeState.files.has(p)) : [...tpProIdeState.files.keys()];
      const savedEdits = new Map();
      const edits = editTargets.map((path) => {
        const content = tpProIdeState.files.get(path) || "";
        savedEdits.set(path, content);
        return { path, content_text: content };
      });
      const savedDeleted = new Set([...tpProIdeState.deletedPaths]);
      const deletedPaths = [...savedDeleted];
      if (!edits.length && !deletedPaths.length) {
        showToast("当前没有未保存的更改");
        return;
      }
      const payload = {
        edits,
        deleted_paths: deletedPaths,
        auto_deploy: true,
        note: "SpiderPro Web IDE 在线保存发布",
      };
      if (hasBase) payload.base_archive_sha256 = tpProIdeState.versionSha.toLowerCase();
      const pub = await post("/api/v1/projects/" + segment(targetProjectId) + "/versions/from-edits", payload);
      const deployedCnt = Number(pub.deployed_workers || 0);
      if (epoch !== authEpoch) return;
      if (openEpoch !== tpProIdeOpenEpoch || tpProIdeState.projectId !== targetProjectId) {
        showToast("✅ 已保存发布新版本 " + short(pub.project_version_id || "", 22) + (deployedCnt ? ("（已自动下发 " + deployedCnt + " 台节点）") : ""));
        await Promise.all([loadProjects(), loadTpProjectCards()]);
        return;
      }
      const newSha = pub.new_archive_sha256 || pub.archive_sha256 || "";
      if (newSha) tpProIdeState.versionSha = newSha;
      if (tpProIdeState.basePaths instanceof Set) {
        for (const dp of savedDeleted) {
          if (!tpProIdeState.files.has(dp)) tpProIdeState.basePaths.delete(dp);
        }
        for (const ep of savedEdits.keys()) tpProIdeState.basePaths.add(ep);
      }
      const curDirtySet = tpProIdeState.dirtyPaths instanceof Set ? tpProIdeState.dirtyPaths : new Set();
      for (const [ep, savedContent] of savedEdits.entries()) {
        if (tpProIdeState.files.has(ep) && (tpProIdeState.files.get(ep) || "") === savedContent) {
          curDirtySet.delete(ep);
        }
      }
      if (tpProIdeState.deletedPaths instanceof Set) {
        for (const dp of savedDeleted) {
          if (!tpProIdeState.files.has(dp)) tpProIdeState.deletedPaths.delete(dp);
        }
      }
      const stillDirty = curDirtySet.size > 0 || (tpProIdeState.deletedPaths instanceof Set && tpProIdeState.deletedPaths.size > 0);
      tpProIdeState.dirty = stillDirty;
      if ($("tp-pide-dirty-pill")) $("tp-pide-dirty-pill").hidden = !stillDirty;
      renderTpProIdeTree();
      showToast("✅ 已保存发布新版本 " + short(pub.project_version_id || "", 22) + (deployedCnt ? ("（已自动下发 " + deployedCnt + " 台节点）") : ""));
      await Promise.all([loadProjects(), loadTpProjectCards()]);
    } catch (err) {
      if (openEpoch === tpProIdeOpenEpoch && epoch === authEpoch) {
        showToast("保存失败: " + (err.message || err), "warn");
      }
    } finally {
      if (btn) {
        delete btn.dataset.busy;
        btn.disabled = !operator();
      }
    }
  });
}
let tpProIdeDebugBusy = false;
async function executeTpProIdeDebugRunNow() {
  if (tpProIdeDebugBusy) return;
  const openEpoch = tpProIdeOpenEpoch;
  const epoch = authEpoch;
  const consoleEl = $("tp-pide-console-out");
  const exitPill = $("tp-pide-exit-pill");
  if (!commitActiveIdeBufferAndRename()) return;
  const wid = ($("tp-pide-worker") ? $("tp-pide-worker").value : "") || getDefaultWorkerId();
  const envId = $("tp-pide-env") ? $("tp-pide-env").value : "";
  if (tpProIdeState.mode === "project" && !envId && IS_REAL_BROWSER) {
    showToast("节点 " + wid + " 暂无可用运行环境，请先在环境管理页面为该节点创建或识别环境", "warn");
    return;
  }
  tpProIdeDebugBusy = true;
  if ($("tp-pide-run-btn")) $("tp-pide-run-btn").disabled = true;
  if ($("tp-pide-exec-btn")) $("tp-pide-exec-btn").disabled = true;
  const dirtySet = tpProIdeState.dirtyPaths instanceof Set ? tpProIdeState.dirtyPaths : new Set();
  const cmd = ($("tp-pide-cmd") ? $("tp-pide-cmd").value : "python main.py").trim() || "python main.py";
  if (exitPill) { exitPill.className = "tp-pill tp-pill-amber"; exitPill.textContent = "⏳ 正在运行…"; }
  if (consoleEl) consoleEl.textContent = ">>> 正在节点 " + wid + " (" + (envId || "默认环境") + ") 启动调试命令: " + cmd + " …\n";
  try {
    let res;
    if (tpProIdeState.mode === "env") {
      res = await post("/api/v1/environments/runtimes/" + segment(envId || tpProIdeState.envProfileId || "default-env") + "/debug-code", {
        filename: tpProIdeState.activePath || "debug_main.py",
        code_text: tpProIdeState.files.get(tpProIdeState.activePath) || "",
        args_text: cmd.replace(/^(python3?|node)\s+\S+\s*/i, ""),
        timeout_sec: 25,
      });
    } else {
      const hasBase = Boolean(tpProIdeState.versionSha && /^[0-9a-f]{64}$/i.test(tpProIdeState.versionSha));
      const overrideKeys = hasBase ? [...dirtySet].filter((p) => tpProIdeState.files.has(p)) : [...tpProIdeState.files.keys()];
      const filesArr = overrideKeys.map((path) => ({ path, content_text: tpProIdeState.files.get(path) || "" }));
      res = await post("/api/v1/projects/" + segment(tpProIdeState.projectId) + "/debug-run", {
        version_sha256: tpProIdeState.versionSha || "",
        entry_command: cmd,
        workdir: tpProIdeState.workdir || "/",
        runtime_profile_id: envId,
        worker_id: wid,
        files: filesArr,
        deleted_paths: [...tpProIdeState.deletedPaths],
        timeout_sec: 25,
      });
    }
    if (openEpoch !== tpProIdeOpenEpoch || epoch !== authEpoch) return;
    if (exitPill) {
      exitPill.className = "tp-pill " + (res.ok ? "tp-pill-green" : "tp-pill-red");
      exitPill.textContent = (res.ok ? "✓ Exit 0" : ("✕ Exit " + res.exit_code)) + " · " + res.duration_ms + "ms";
    }
    const blocks = [
      "[" + (res.worker_id || wid) + " · " + (res.runtime_profile_id || envId) + "] $ " + (res.command || cmd) + "  (" + res.duration_ms + " ms)",
    ];
    if (res.stdout) blocks.push("--- STDOUT ---\n" + res.stdout.trimEnd());
    if (res.stderr) blocks.push("--- STDERR ---\n" + res.stderr.trimEnd());
    if (!res.stdout && !res.stderr) blocks.push("(进程执行完毕，无标准输出)");
    if (consoleEl) consoleEl.textContent = blocks.join("\n\n");
  } catch (err) {
    if (openEpoch !== tpProIdeOpenEpoch || epoch !== authEpoch) return;
    if (exitPill) { exitPill.className = "tp-pill tp-pill-red"; exitPill.textContent = "✕ 异常"; }
    if (consoleEl) consoleEl.textContent = "[ERROR] 调试运行请求失败: " + (err.message || String(err));
  } finally {
    tpProIdeDebugBusy = false;
    if ($("tp-pide-run-btn")) $("tp-pide-run-btn").disabled = !operator();
    if ($("tp-pide-exec-btn")) $("tp-pide-exec-btn").disabled = !operator();
  }
}
if ($("tp-pide-run-btn")) $("tp-pide-run-btn").addEventListener("click", executeTpProIdeDebugRunNow);
if ($("tp-pide-exec-btn")) $("tp-pide-exec-btn").addEventListener("click", executeTpProIdeDebugRunNow);
if ($("tp-pide-clear-out-btn")) {
  $("tp-pide-clear-out-btn").addEventListener("click", () => {
    if ($("tp-pide-console-out")) $("tp-pide-console-out").textContent = "";
  });
}
if ($("tp-pide-to-task-btn")) {
  $("tp-pide-to-task-btn").addEventListener("click", async () => {
    if (!commitActiveIdeBufferAndRename()) return;
    const hasUnsaved = Boolean(
      tpProIdeState.dirty
      || (tpProIdeState.dirtyPaths instanceof Set && tpProIdeState.dirtyPaths.size > 0)
      || (tpProIdeState.deletedPaths instanceof Set && tpProIdeState.deletedPaths.size > 0)
    );
    if (IS_REAL_BROWSER && hasUnsaved && tpProIdeState.mode === "project" && tpProIdeState.projectId) {
      if (!(await spConfirm("当前修改尚未点击「保存并发布版本」，新建任务将运行旧版本代码。是否仍直接创建任务？", { title: "存在未发布的代码修改", confirmText: "继续创建任务" }))) return;
    }
    const pid = tpProIdeState.projectId;
    const cmd = ($("tp-pide-cmd") ? $("tp-pide-cmd").value : "python main.py").trim();
    const wid = ($("tp-pide-worker") ? $("tp-pide-worker").value : "") || getDefaultWorkerId();
    const eid = $("tp-pide-env") ? $("tp-pide-env").value : "";
    showPage("runs", { forceLeaveIde: true });
    openTpCreateTaskModal(null, {
      projectId: pid,
      workerId: wid,
      envId: eid,
      command: cmd,
    });
  });
}

/* Dashboard System Overview Tile Clicks + Tasks Batch Actions */
for (const [tid, target] of [
  ["tp-sysov-tile-tasks", "runs"],
  ["tp-sysov-tile-envs", "environments"],
  ["tp-sysov-tile-projs", "projects"],
]) {
  if ($(tid)) $(tid).addEventListener("click", () => showPage(target));
}
if ($("tp-sysov-tile-active")) {
  $("tp-sysov-tile-active").addEventListener("click", () => {
    showPage("dashboard");
    switchTpDashTab("perf");
  });
}
  if ($("tp-tasks-batch-pause")) {
    $("tp-tasks-batch-pause").addEventListener("click", async () => {
      const btn = $("tp-tasks-batch-pause");
      if (btn && btn.dataset.busy) return;
      if (btn) { btn.dataset.busy = "true"; btn.disabled = true; }
      let okCount = 0;
      let skippedManual = 0;
      let failed = 0;
      try {
        for (const id of [...tpSelectedTaskIds]) {
          const tObj = (tpTasksApiCache || []).find((x) => x.id === id);
          if (tObj && !tObj.is_schedule) { skippedManual += 1; continue; }
          const sid = (tObj && tObj.schedule_id) || id;
          try { await post("/api/v1/schedules/" + segment(sid) + "/state", { enabled: false }); okCount += 1; }
          catch (_) { failed += 1; }
        }
        const msg = failed
          ? ("批量暂停完成，失败 " + failed + " 项")
          : (okCount
            ? ("已批量暂停 " + okCount + " 项定时任务" + (skippedManual ? ("（跳过 " + skippedManual + " 项手动任务）") : ""))
            : (skippedManual ? ("所选 " + skippedManual + " 项均为手动任务，无定时调度可暂停") : "未选择任务"));
        showToast(msg, (failed || (!okCount && skippedManual)) ? "warn" : "ok");
        await Promise.all([loadSchedules(), loadTpTasksList()]);
      } finally {
        if (btn) { delete btn.dataset.busy; btn.disabled = !operator(); }
      }
    });
  }
  if ($("tp-tasks-batch-resume")) {
    $("tp-tasks-batch-resume").addEventListener("click", async () => {
      const btn = $("tp-tasks-batch-resume");
      if (btn && btn.dataset.busy) return;
      if (btn) { btn.dataset.busy = "true"; btn.disabled = true; }
      let okCount = 0;
      let skippedManual = 0;
      let failed = 0;
      try {
        for (const id of [...tpSelectedTaskIds]) {
          const tObj = (tpTasksApiCache || []).find((x) => x.id === id);
          if (tObj && !tObj.is_schedule) { skippedManual += 1; continue; }
          const sid = (tObj && tObj.schedule_id) || id;
          try { await post("/api/v1/schedules/" + segment(sid) + "/state", { enabled: true }); okCount += 1; }
          catch (_) { failed += 1; }
        }
        const msg = failed
          ? ("批量启动完成，失败 " + failed + " 项")
          : (okCount
            ? ("已批量恢复 " + okCount + " 项定时任务" + (skippedManual ? ("（跳过 " + skippedManual + " 项手动任务）") : ""))
            : (skippedManual ? ("所选 " + skippedManual + " 项均为手动任务，无定时调度可恢复") : "未选择任务"));
        showToast(msg, (failed || (!okCount && skippedManual)) ? "warn" : "ok");
        await Promise.all([loadSchedules(), loadTpTasksList()]);
      } finally {
        if (btn) { delete btn.dataset.busy; btn.disabled = !operator(); }
      }
    });
  }
if ($("tp-tasks-batch-delete")) {
  $("tp-tasks-batch-delete").addEventListener("click", async () => {
    const btn = $("tp-tasks-batch-delete");
    if (!tpSelectedTaskIds.size || (btn && btn.dataset.busy)) return;
    const count = tpSelectedTaskIds.size;
    if (!(await spConfirm("确认批量删除已勾选的 " + count + " 项任务？删除后关联调度将停用且无法恢复。", { title: "批量删除任务", confirmText: "确认删除" }))) return;
    if (btn) { btn.dataset.busy = "true"; btn.disabled = true; }
    let failed = 0;
    try {
      for (const id of [...tpSelectedTaskIds]) {
        try { await post("/api/v1/spiderpro/entities", { entity_type: "task", entity_id: id, action: "DELETE", payload: {} }); }
        catch (_) { failed += 1; }
      }
      tpSelectedTaskIds.clear();
      syncTpTasksBatchBar();
      showToast(failed ? ("批量删除完成，失败 " + failed + " 项") : "已批量删除所选任务", failed ? "warn" : "ok");
      await Promise.all([loadSchedules().catch(() => null), loadTpTasksList().catch(() => null)]);
      scheduleDashboardUpdate();
    } finally {
      if (btn) { delete btn.dataset.busy; btn.disabled = !operator(); }
    }
  });
}

/* ========================================================================
 * r56: 2) SpiderPro 1:1 Visual Workflow Canvas (Start / Script / End + Port Drag-Connect + Zoom + MiniMap + Run Topology + History Cards)
 * ======================================================================== */
let tpWfcState = {
  workflowId: "",
  cronExpr: "",
  published: true,
  nodes: [],
  edges: [],
  selectedNodeId: "",
  draggingId: "",
  dragOffsetX: 0,
  dragOffsetY: 0,
  connectingFromId: "",
  zoom: 1.0,
  locked: false,
};
let tpWfRunTarget = null;
let tpWfcNodeSeq = 0;

function nextTpWfcNodeSeq() {
  let maxNum = tpWfcNodeSeq;
  for (const n of (tpWfcState.nodes || [])) {
    const m = /_(\d+)$/.exec(String(n && n.node_id || ""));
    if (m) maxNum = Math.max(maxNum, Number(m[1]) || 0);
  }
  tpWfcNodeSeq = maxNum + 1;
  return tpWfcNodeSeq;
}

function wouldCreateWfcCycle(fromId, toId) {
  if (!fromId || !toId || fromId === toId) return true;
  const visited = new Set([toId]);
  const queue = [toId];
  while (queue.length) {
    const cur = queue.shift();
    for (const e of (tpWfcState.edges || [])) {
      if (e.from !== cur) continue;
      if (e.to === fromId) return true;
      if (!visited.has(e.to)) {
        visited.add(e.to);
        queue.push(e.to);
      }
    }
  }
  return false;
}

function makeDefaultWfcNode(idx, launchMode = "FUNCTION_WRAP", projectId = "") {
  const seq = Number(idx) || nextTpWfcNodeSeq();
  const nid = "script_" + seq;
  const rts = getMergedRuntimesList();
  const firstRt = rts.find((r) => r.enabled !== false && r.python_version) || rts.find((r) => r.python_version) || rts[0];
  return {
    node_id: nid,
    node_type: "script",
    label: (launchMode === "DIRECT_CMD" ? "命令节点 " : "脚本节点 ") + seq,
    x: 230 + ((seq - 1) % 3) * 260,
    y: 120,
    worker_id: firstRt ? firstRt.worker_id : getDefaultWorkerId(),
    project_id: projectId || "",
    env_id: firstRt ? firstRt.profile_id : "",
    launch_mode: launchMode,
    entry_func: "main",
    script_path: "main.py",
    command: "python main.py",
    timeout_sec: 60,
    inline_code: "def main(x='taskpyro'):\n    return {'result': str(x).upper() + '_OK'}\n",
    arg_mappings: [{ arg: "x", source: "INPUT", upstream_node_id: "", output_key: "result" }],
  };
}

function autoLayoutTpWfcNodes() {
  const nodes = tpWfcState.nodes || [];
  if (!nodes.length) return;
  const edges = tpWfcState.edges || [];
  const startNd = nodes.find((n) => n.node_type === "start");
  const endNd = nodes.find((n) => n.node_type === "end");
  const levelMap = new Map();
  const q = [];
  if (startNd) {
    levelMap.set(startNd.node_id, 0);
    q.push(startNd.node_id);
  }
  while (q.length) {
    const cur = q.shift();
    const curLv = levelMap.get(cur) || 0;
    for (const e of edges) {
      if (e.from !== cur) continue;
      const targetNd = nodes.find((n) => n.node_id === e.to);
      if (!targetNd || targetNd.node_type === "end") continue;
      const prevLv = levelMap.get(e.to);
      if (prevLv === undefined || (prevLv < curLv + 1 && curLv + 1 < nodes.length + 2)) {
        levelMap.set(e.to, curLv + 1);
        q.push(e.to);
      }
    }
  }
  let maxScriptLv = 0;
  for (const nd of nodes) {
    if (nd.node_type === "start" || nd.node_type === "end") continue;
    if (!levelMap.has(nd.node_id)) {
      maxScriptLv += 1;
      levelMap.set(nd.node_id, maxScriptLv);
    } else {
      maxScriptLv = Math.max(maxScriptLv, levelMap.get(nd.node_id) || 0);
    }
  }
  if (endNd) levelMap.set(endNd.node_id, Math.max(1, maxScriptLv + 1));

  const byLevel = new Map();
  for (const nd of nodes) {
    const lv = levelMap.get(nd.node_id) || 0;
    if (!byLevel.has(lv)) byLevel.set(lv, []);
    byLevel.get(lv).push(nd);
  }
  for (const [lv, group] of byLevel.entries()) {
    const xPos = 36 + lv * 255;
    if (group.length === 1) {
      group[0].x = xPos;
      group[0].y = 135;
    } else {
      const startY = Math.max(24, 155 - Math.floor(((group.length - 1) * 125) / 2));
      group.forEach((nd, idx) => {
        nd.x = xPos;
        nd.y = startY + idx * 125;
      });
    }
  }
}

function deleteTpWfcNodeById(delId) {
  const target = tpWfcState.nodes.find((n) => n.node_id === delId);
  if (!target) {
    showToast("请先在画布中点击选中一个可删除的节点", "warn");
    return;
  }
  if (target.node_type === "start") {
    showToast("「开始」节点不可删除", "warn");
    return;
  }
  const incoming = tpWfcState.edges.filter((e) => e.to === delId).map((e) => e.from);
  const outgoing = tpWfcState.edges.filter((e) => e.from === delId).map((e) => e.to);
  tpWfcState.nodes = tpWfcState.nodes.filter((n) => n.node_id !== delId);
  tpWfcState.edges = tpWfcState.edges.filter((e) => e.from !== delId && e.to !== delId);
  if (incoming.length === 1 && outgoing.length === 1 && incoming[0] !== outgoing[0]) {
    if (!tpWfcState.edges.some((e) => e.from === incoming[0] && e.to === outgoing[0])) {
      tpWfcState.edges.push({ from: incoming[0], to: outgoing[0] });
    }
  }
  const nextScript = tpWfcState.nodes.find((n) => (n.node_type || "script") === "script");
  tpWfcState.selectedNodeId = nextScript ? nextScript.node_id : (tpWfcState.nodes[0] ? tpWfcState.nodes[0].node_id : "");
  autoLayoutTpWfcNodes();
  renderTpWfcCanvas();
  renderTpWfcInspector();
}

function setTpWfcFocusMode(active) {
  const shell = $("app-shell");
  if (shell && shell.classList) shell.classList.toggle("sp-wfc-focus-mode", Boolean(active));
}

function openTpProWorkflowCanvas(wf = null) {
  if ($("tp-workflows-clean-list")) $("tp-workflows-clean-list").hidden = true;
  if ($("tp-wf-run-topo-panel")) $("tp-wf-run-topo-panel").hidden = true;
  if ($("tp-pro-wf-canvas-workspace")) $("tp-pro-wf-canvas-workspace").hidden = false;
  setTpWfcFocusMode(true);
  tpWfcState.zoom = 1.0;
  tpWfcState.locked = false;
  tpWfcNodeSeq = 0;
  applyTpWfcZoom();
  if (wf) {
    tpWfcState.workflowId = wf.workflow_id;
    tpWfcState.cronExpr = wf.cron_expr || "";
    tpWfcState.published = wf.published !== false;
    if ($("tp-wfc-id")) $("tp-wfc-id").value = wf.workflow_id;
    if ($("tp-wfc-name")) $("tp-wfc-name").value = wf.name || wf.workflow_id;
    if ($("tp-wfc-head-title")) $("tp-wfc-head-title").textContent = wf.name || wf.workflow_id;
    if ($("tp-wfc-desc")) $("tp-wfc-desc").value = wf.description || "";
    if ($("tp-wfc-mode")) $("tp-wfc-mode").value = wf.exec_mode || "SEQ";
    if (wf.canvas_nodes && wf.canvas_nodes.length) {
      tpWfcState.nodes = JSON.parse(JSON.stringify(wf.canvas_nodes));
      tpWfcState.edges = JSON.parse(JSON.stringify(wf.canvas_edges || []));
    } else {
      const steps = wf.steps_json || [];
      const startNd = { node_id: "start_1", node_type: "start", label: "开始", x: 40, y: 120 };
      const endNd = { node_id: "end_1", node_type: "end", label: "结束", x: 260 + steps.length * 250, y: 120 };
      const sNodes = steps.map((s, i) => ({
        ...makeDefaultWfcNode(i + 1, "FUNCTION_WRAP", ""),
        node_id: s.step_name || ("script_" + (i + 1)),
        label: s.step_name || ("脚本节点 " + (i + 1)),
        worker_id: s.worker_id || getDefaultWorkerId(),
      }));
      tpWfcState.nodes = [startNd, ...sNodes, endNd];
      tpWfcState.edges = [];
      for (let i = 0; i + 1 < tpWfcState.nodes.length; i += 1) {
        tpWfcState.edges.push({ from: tpWfcState.nodes[i].node_id, to: tpWfcState.nodes[i + 1].node_id });
      }
    }
  } else {
    tpWfcState.workflowId = "";
    tpWfcState.cronExpr = "";
    tpWfcState.published = true;
    if ($("tp-wfc-id")) $("tp-wfc-id").value = "";
    if ($("tp-wfc-name")) $("tp-wfc-name").value = "";
    if ($("tp-wfc-head-title")) $("tp-wfc-head-title").textContent = "未命名流程";
    if ($("tp-wfc-desc")) $("tp-wfc-desc").value = "";
    if ($("tp-wfc-mode")) $("tp-wfc-mode").value = "SEQ";
    const startNd = { node_id: "start_1", node_type: "start", label: "开始", x: 36, y: 135 };
    const n1 = makeDefaultWfcNode(1, "FUNCTION_WRAP", "");
    n1.x = 220; n1.y = 115;
    const n2 = makeDefaultWfcNode(2, "FUNCTION_WRAP", "");
    n2.x = 490; n2.y = 115;
    n2.inline_code = "def main(prev=''):\n    return {'result': 'PIPED:' + str(prev)}\n";
    n2.arg_mappings = [{ arg: "prev", source: "NODE_OUTPUT", upstream_node_id: n1.node_id, output_key: "result" }];
    const endNd = { node_id: "end_1", node_type: "end", label: "结束", x: 760, y: 135 };
    tpWfcState.nodes = [startNd, n1, n2, endNd];
    tpWfcState.edges = [
      { from: startNd.node_id, to: n1.node_id },
      { from: n1.node_id, to: n2.node_id },
      { from: n2.node_id, to: endNd.node_id },
    ];
  }
  const firstScript = tpWfcState.nodes.find((n) => (n.node_type || "script") === "script") || tpWfcState.nodes[0];
  tpWfcState.selectedNodeId = firstScript ? firstScript.node_id : "";
  renderTpWfcProjectPalette();
  renderTpWfcCanvas();
  renderTpWfcInspector();
}

function applyTpWfcZoom() {
  const zWrap = $("tp-wfc-zoom-wrap");
  if (zWrap) zWrap.style.transform = "scale(" + tpWfcState.zoom.toFixed(2) + ")";
  if ($("tp-wfc-zoom-lock")) $("tp-wfc-zoom-lock").textContent = tpWfcState.locked ? "🔒" : "🔓";
}
if ($("tp-wfc-name")) {
  $("tp-wfc-name").addEventListener("input", () => {
    if ($("tp-wfc-head-title")) $("tp-wfc-head-title").textContent = $("tp-wfc-name").value.trim() || "未命名流程";
  });
}
if ($("tp-wfc-zoom-in")) $("tp-wfc-zoom-in").addEventListener("click", () => { tpWfcState.zoom = Math.min(1.4, tpWfcState.zoom + 0.1); applyTpWfcZoom(); });
if ($("tp-wfc-zoom-out")) $("tp-wfc-zoom-out").addEventListener("click", () => { tpWfcState.zoom = Math.max(0.65, tpWfcState.zoom - 0.1); applyTpWfcZoom(); });
if ($("tp-wfc-zoom-fit")) $("tp-wfc-zoom-fit").addEventListener("click", () => { tpWfcState.zoom = 1.0; applyTpWfcZoom(); });
if ($("tp-wfc-zoom-lock")) $("tp-wfc-zoom-lock").addEventListener("click", () => { tpWfcState.locked = !tpWfcState.locked; applyTpWfcZoom(); });
if ($("tp-wfc-help-btn")) {
  $("tp-wfc-help-btn").addEventListener("click", () => {
    showToast("操作提示：点底部「>_」添加脚本节点，按住节点右侧黑圆点拖到目标节点左侧黑圆点即可连线！");
  });
}
if ($("tp-wfc-add-end-node")) {
  $("tp-wfc-add-end-node").addEventListener("dragstart", (ev) => {
    if (ev.dataTransfer) ev.dataTransfer.setData("text/plain", "MODE:END");
  });
  $("tp-wfc-add-end-node").addEventListener("click", () => {
    if (tpWfcState.nodes.some((n) => n.node_type === "end")) {
      showToast("画布中已存在结束节点");
      return;
    }
    const endNd = { node_id: "end_" + nextTpWfcNodeSeq(), node_type: "end", label: "结束", x: 780, y: 135 };
    tpWfcState.nodes.push(endNd);
    renderTpWfcCanvas();
  });
}
if ($("tp-wfci-view-code-btn")) {
  $("tp-wfci-view-code-btn").addEventListener("click", () => {
    const nd = tpWfcState.nodes.find((n) => n.node_id === tpWfcState.selectedNodeId);
    const pid = nd && nd.project_id ? nd.project_id : "";
    if (pid) {
      const projObj = (tpProjectCardsCache || []).find((p) => p.project_id === pid) || { project_id: pid, workdir: "/" };
      openTpProIdeForProject(projObj);
    } else {
      if ($("tp-wfci-code")) $("tp-wfci-code").focus();
      showToast("当前节点使用下方内联脚本，也可先关联已创建的项目查看完整目录树");
    }
  });
}

function renderTpWfcProjectPalette() {
  const box = $("tp-wfc-palette-projects");
  if (!box) return;
  box.textContent = "";
  const projs = getMergedProjectsList();
  if (!projs.length) {
    const sm = document.createElement("small");
    sm.className = "panel-meta";
    sm.textContent = "暂无项目，可直接添加上方内联函数节点编排。";
    box.appendChild(sm);
    return;
  }
  for (const p of projs) {
    const b = document.createElement("button");
    b.type = "button";
    b.draggable = true;
    b.className = "tp-wfc-palette-btn";
    b.textContent = "❐ + " + p.project_id;
    b.addEventListener("dragstart", (ev) => {
      if (ev.dataTransfer) ev.dataTransfer.setData("text/plain", "PROJ:" + p.project_id);
    });
    b.addEventListener("click", () => {
      const nd = makeDefaultWfcNode(nextTpWfcNodeSeq(), "FUNCTION_WRAP", p.project_id);
      nd.label = p.project_id + " 节点";
      tpWfcState.nodes.push(nd);
      tpWfcState.selectedNodeId = nd.node_id;
      renderTpWfcCanvas();
      renderTpWfcInspector();
    });
    box.appendChild(b);
  }
}

function syncTpWfcSvgBounds(svg, nodes) {
  if (!svg) return;
  let maxX = 1100;
  let maxY = 540;
  for (const n of (nodes || [])) {
    maxX = Math.max(maxX, Math.round((Number(n.x) || 0) + 280));
    maxY = Math.max(maxY, Math.round((Number(n.y) || 0) + 160));
  }
  if (typeof svg.setAttribute === "function") {
    svg.setAttribute("viewBox", "0 0 " + maxX + " " + maxY);
  }
  if (svg.style) {
    svg.style.width = maxX + "px";
    svg.style.height = maxY + "px";
  }
}

function renderTpWfcEdges() {
  const svg = $("tp-wfc-edges-svg");
  if (!svg) return;
  syncTpWfcSvgBounds(svg, tpWfcState.nodes);
  while (svg.firstChild) svg.removeChild(svg.firstChild);
  const byId = new Map(tpWfcState.nodes.map((n) => [n.node_id, n]));
  for (const ed of tpWfcState.edges) {
    const u = byId.get(ed.from);
    const v = byId.get(ed.to);
    if (!u || !v) continue;
    const uW = (u.node_type === "start" || u.node_type === "end") ? 136 : 214;
    const uH = (u.node_type === "start" || u.node_type === "end") ? 56 : 96;
    const vH = (v.node_type === "start" || v.node_type === "end") ? 56 : 96;
    const x1 = u.x + uW;
    const y1 = u.y + uH / 2;
    const x2 = v.x;
    const y2 = v.y + vH / 2;
    const dx = Math.max(48, Math.abs(x2 - x1) * 0.5);
    const d = "M " + x1 + " " + y1 + " C " + (x1 + dx) + " " + y1 + ", " + (x2 - dx) + " " + y2 + ", " + x2 + " " + y2;
    svg.appendChild(svgEl("path", { d, fill: "none", stroke: "#64748b", "stroke-width": "2" }));
    svg.appendChild(svgEl("circle", { cx: String(x2), cy: String(y2), r: "4", fill: "#0f172a" }));
  }
}

function renderTpWfcCanvas() {
  const layer = $("tp-wfc-nodes-layer");
  if (!layer) return;
  layer.textContent = "";
  const mini = $("tp-wfc-minimap");
  if (mini) mini.textContent = "";
  for (const nd of tpWfcState.nodes) {
    const ntype = nd.node_type || "script";
    const card = document.createElement("div");
    const typeCls = ntype === "start" ? " tp-wfc-node-start" : (ntype === "end" ? " tp-wfc-node-end" : " tp-wfc-node-script");
    card.className = "tp-wfc-node-card" + typeCls + (nd.node_id === tpWfcState.selectedNodeId ? " selected" : "");
    card.style.left = nd.x + "px";
    card.style.top = nd.y + "px";

    if (ntype === "start") {
      const st = document.createElement("strong"); st.textContent = "▶ 开始";
      const sm = document.createElement("small"); sm.textContent = "开始";
      card.appendChild(st); card.appendChild(sm);
    } else if (ntype === "end") {
      const st = document.createElement("strong"); st.textContent = "⇄ 结束";
      const sm = document.createElement("small"); sm.textContent = "结束";
      card.appendChild(st); card.appendChild(sm);
    } else {
      const headRow = document.createElement("div");
      headRow.className = "tp-wfc-script-head-row";
      const head = document.createElement("div");
      head.className = "tp-wfc-script-head";
      head.textContent = (nd.launch_mode === "DIRECT_CMD" ? "⌘ " : "🐍 ") + nd.label;
      const delX = document.createElement("button");
      delX.type = "button";
      delX.className = "tp-wfc-node-del-x";
      delX.title = "删除此节点";
      delX.textContent = "×";
      delX.addEventListener("mousedown", (ev) => ev.stopPropagation());
      delX.addEventListener("click", (ev) => {
        ev.stopPropagation();
        deleteTpWfcNodeById(nd.node_id);
      });
      headRow.appendChild(head);
      headRow.appendChild(delX);
      const sm1 = document.createElement("small");
      sm1.textContent = "项目：" + (nd.project_id || "内联函数脚本");
      const sm2 = document.createElement("small");
      sm2.textContent = "环境：" + (nd.env_id || "默认环境");
      const sm3 = document.createElement("small");
      sm3.textContent = "命令：" + (nd.command || ("python " + (nd.script_path || "main.py")));
      card.appendChild(headRow);
      card.appendChild(sm1);
      card.appendChild(sm2);
      card.appendChild(sm3);
    }

    // Black circular input / output connection handles (drag output -> input to connect!)
    if (ntype !== "start") {
      const portIn = document.createElement("span");
      portIn.className = "tp-wfc-port tp-wfc-port-in";
      portIn.title = "拖线至此连接输入";
      portIn.addEventListener("mouseup", (ev) => {
        ev.stopPropagation();
        if (tpWfcState.connectingFromId && tpWfcState.connectingFromId !== nd.node_id) {
          if (wouldCreateWfcCycle(tpWfcState.connectingFromId, nd.node_id)) {
            showToast("连线将形成循环依赖（DAG 禁止环路），已拒绝连接", "warn");
          } else if (!tpWfcState.edges.some((e) => e.from === tpWfcState.connectingFromId && e.to === nd.node_id)) {
            tpWfcState.edges.push({ from: tpWfcState.connectingFromId, to: nd.node_id });
          }
          tpWfcState.connectingFromId = "";
          renderTpWfcCanvas();
          renderTpWfcInspector();
        }
      });
      card.appendChild(portIn);
    }
    if (ntype !== "end") {
      const portOut = document.createElement("span");
      portOut.className = "tp-wfc-port tp-wfc-port-out";
      portOut.title = "按住拖向目标节点左侧黑点建立连接";
      portOut.addEventListener("mousedown", (ev) => {
        ev.stopPropagation();
        tpWfcState.connectingFromId = nd.node_id;
      });
      card.appendChild(portOut);
    }

    card.addEventListener("mousedown", (ev) => {
      tpWfcState.selectedNodeId = nd.node_id;
      if (!tpWfcState.locked) {
        tpWfcState.draggingId = nd.node_id;
      }
      const z = Math.max(0.25, Number(tpWfcState.zoom) || 1);
      tpWfcState.dragStartClientX = ev.clientX;
      tpWfcState.dragStartClientY = ev.clientY;
      tpWfcState.dragStartNodeX = nd.x;
      tpWfcState.dragStartNodeY = nd.y;
      tpWfcState.dragOffsetX = ev.clientX - nd.x * z;
      tpWfcState.dragOffsetY = ev.clientY - nd.y * z;
      renderTpWfcCanvas();
      renderTpWfcInspector();
    });
    layer.appendChild(card);

    if (mini) {
      const dot = document.createElement("span");
      dot.className = "tp-wfc-mini-dot";
      dot.style.left = Math.min(114, Math.round((nd.x / 1200) * 114)) + "px";
      dot.style.top = Math.min(62, Math.round((nd.y / 600) * 62)) + "px";
      if (ntype === "start") dot.style.background = "#4ade80";
      else if (ntype === "end") dot.style.background = "#94a3b8";
      mini.appendChild(dot);
    }
  }
  renderTpWfcEdges();
}

if (IS_REAL_BROWSER && typeof window !== "undefined") {
  window.addEventListener("mousemove", (ev) => {
    if (!tpWfcState.draggingId) return;
    const nd = tpWfcState.nodes.find((n) => n.node_id === tpWfcState.draggingId);
    if (!nd) return;
    const z = Math.max(0.25, Number(tpWfcState.zoom) || 1);
    const dx = (ev.clientX - (tpWfcState.dragStartClientX ?? ev.clientX)) / z;
    const dy = (ev.clientY - (tpWfcState.dragStartClientY ?? ev.clientY)) / z;
    nd.x = Math.max(12, Math.min(2400, Math.round((tpWfcState.dragStartNodeX ?? nd.x) + dx)));
    nd.y = Math.max(12, Math.min(1200, Math.round((tpWfcState.dragStartNodeY ?? nd.y) + dy)));
    renderTpWfcCanvas();
  });
  window.addEventListener("mouseup", () => {
    tpWfcState.draggingId = "";
    tpWfcState.connectingFromId = "";
  });
}

function renderTpWfcInspector() {
  const nd = tpWfcState.nodes.find((n) => n.node_id === tpWfcState.selectedNodeId);
  if ($("tp-wfci-empty")) $("tp-wfci-empty").hidden = Boolean(nd);
  if ($("tp-wfci-form")) $("tp-wfci-form").hidden = !nd;
  if ($("tp-wfci-del-node-btn")) $("tp-wfci-del-node-btn").hidden = !nd || nd.node_type === "start";
  if ($("tp-wfci-cur-sub")) $("tp-wfci-cur-sub").textContent = nd ? ("当前节点：" + nd.label) : "请选择一个节点";
  if (!nd) return;
  const ntype = nd.node_type || "script";
  if ($("tp-wfci-ntype")) $("tp-wfci-ntype").value = ntype;
  if ($("tp-wfci-script-fields")) $("tp-wfci-script-fields").hidden = (ntype !== "script");

  if ($("tp-wfci-label")) $("tp-wfci-label").value = nd.label || "";
  const wSel = $("tp-wfci-worker");
  if (wSel) {
    wSel.textContent = "";
    for (const w of (cache.workers || [])) {
      const o = document.createElement("option");
      o.value = w.worker_id;
      o.textContent = formatWorkerDisplayLabel(w.worker_id);
      wSel.appendChild(o);
    }
    const targetWorker = nd.worker_id || getDefaultWorkerId();
    if (targetWorker) {
      ensureSelectOptionExists(wSel, targetWorker, targetWorker + " (已保存)");
      wSel.value = targetWorker;
    }
  }
  const pSel = $("tp-wfci-project");
  if (pSel) {
    pSel.textContent = "";
    const b0 = document.createElement("option"); b0.value = ""; b0.textContent = "（使用下方节点内联脚本）"; pSel.appendChild(b0);
    for (const p of getMergedProjectsList()) {
      const o = document.createElement("option"); o.value = p.project_id; o.textContent = p.project_id; pSel.appendChild(o);
    }
    if (nd.project_id) {
      ensureSelectOptionExists(pSel, nd.project_id, nd.project_id + " (已保存)");
    }
    pSel.value = nd.project_id || "";
  }
  const syncWfcInspectorEnvOpts = (workerId) => {
    const eSel = $("tp-wfci-env");
    if (!eSel) return;
    eSel.textContent = "";
    const allRts = getMergedRuntimesList().filter((r) => r && r.enabled !== false);
    if (!allRts.length) {
      if (nd.env_id) {
        ensureSelectOptionExists(eSel, nd.env_id, nd.env_id + " (加载中…)");
        eSel.value = nd.env_id;
      } else {
        const ph = document.createElement("option");
        ph.value = "";
        ph.disabled = true;
        ph.selected = true;
        ph.textContent = workerId ? ("正在加载节点 " + workerId + " 环境…") : "正在加载可用环境…";
        eSel.appendChild(ph);
      }
      return;
    }
    const matched = workerId ? allRts.filter((r) => r.worker_id === workerId) : allRts;
    if (!matched.length) {
      const ph = document.createElement("option");
      ph.value = "";
      ph.disabled = true;
      ph.selected = true;
      ph.textContent = workerId ? ("节点 " + workerId + " 暂无可用环境") : "暂无可用环境";
      eSel.appendChild(ph);
      nd.env_id = "";
      return;
    }
    for (const r of matched) {
      const o = document.createElement("option"); o.value = r.profile_id; o.textContent = r.profile_id; eSel.appendChild(o);
    }
    if (nd.env_id && matched.some((r) => r.profile_id === nd.env_id)) {
      eSel.value = nd.env_id;
    } else {
      nd.env_id = matched[0].profile_id;
      eSel.value = nd.env_id;
    }
  };
  if (ntype === "script") {
    syncWfcInspectorEnvOpts(wSel ? wSel.value : (nd.worker_id || getDefaultWorkerId()));
  }
  if ($("tp-wfci-launch")) $("tp-wfci-launch").value = nd.launch_mode || "FUNCTION_WRAP";
  if ($("tp-wfci-func-wrap")) $("tp-wfci-func-wrap").hidden = (nd.launch_mode === "DIRECT_CMD");
  if ($("tp-wfci-func")) $("tp-wfci-func").value = nd.entry_func || "main";
  if ($("tp-wfci-cmd")) $("tp-wfci-cmd").value = nd.command || ("python " + (nd.script_path || "main.py"));
  if ($("tp-wfci-timeout")) $("tp-wfci-timeout").value = String(nd.timeout_sec ?? 60);
  if ($("tp-wfci-code")) $("tp-wfci-code").value = nd.inline_code || "";

  // Arg mappings list
  const argBox = $("tp-wfci-args-list");
  if (argBox) {
    argBox.textContent = "";
    const otherNodes = tpWfcState.nodes.filter((x) => x.node_id !== nd.node_id && (x.node_type || "script") === "script");
    (nd.arg_mappings || []).forEach((mp, idx) => {
      const wrap = document.createElement("div");
      wrap.className = "tp-list-stack";
      const row = document.createElement("div");
      row.className = "tp-wfc-arg-row";
      const argInp = document.createElement("input");
      argInp.type = "text";
      argInp.placeholder = "裸参数名 (如 x)";
      argInp.value = mp.arg || "";
      argInp.addEventListener("input", () => {
        mp.arg = argInp.value.replace(/^inputs\./, "").trim();
        argInp.value = mp.arg;
        renderTpWfcCanvas();
      });
      const srcSel = document.createElement("select");
      for (const [sv, sl] of [["INPUT", "运行参数 / 外部"], ["NODE_OUTPUT", "来自节点输出"]]) {
        const o = document.createElement("option"); o.value = sv; o.textContent = sl; srcSel.appendChild(o);
      }
      srcSel.value = mp.source || "INPUT";
      srcSel.addEventListener("change", () => {
        mp.source = srcSel.value;
        if (mp.source === "NODE_OUTPUT" && !mp.upstream_node_id && otherNodes[0]) {
          mp.upstream_node_id = otherNodes[0].node_id;
        }
        renderTpWfcInspector();
      });
      const delBtn = button("×", () => {
        nd.arg_mappings.splice(idx, 1);
        renderTpWfcInspector();
        renderTpWfcCanvas();
      }, false, "text-button");
      row.appendChild(argInp);
      row.appendChild(srcSel);
      row.appendChild(delBtn);
      wrap.appendChild(row);

      if (mp.source === "NODE_OUTPUT") {
        const subRow = document.createElement("div");
        subRow.className = "tp-wfc-arg-row";
        const upSel = document.createElement("select");
        for (const on of otherNodes) {
          const o = document.createElement("option"); o.value = on.node_id; o.textContent = "上游: " + on.label; upSel.appendChild(o);
        }
        upSel.value = mp.upstream_node_id || (otherNodes[0] ? otherNodes[0].node_id : "");
        upSel.addEventListener("change", () => { mp.upstream_node_id = upSel.value; });
        const keyInp = document.createElement("input");
        keyInp.type = "text";
        keyInp.placeholder = "输出字段 (默认 result)";
        keyInp.value = mp.output_key || "result";
        keyInp.addEventListener("input", () => { mp.output_key = keyInp.value.trim() || "result"; });
        subRow.appendChild(upSel);
        subRow.appendChild(keyInp);
        wrap.appendChild(subRow);
      }
      argBox.appendChild(wrap);
    });
  }

  // Downstream connection selector
  if ($("tp-wfci-connect-wrap")) $("tp-wfci-connect-wrap").hidden = (ntype === "end");
  const cSel = $("tp-wfci-connect-to");
  if (cSel) {
    cSel.textContent = "";
    for (const on of tpWfcState.nodes) {
      if (on.node_id === nd.node_id || on.node_type === "start") continue;
      const o = document.createElement("option"); o.value = on.node_id; o.textContent = "→ " + on.label; cSel.appendChild(o);
    }
  }
  const edBox = $("tp-wfci-edges-list");
  if (edBox) {
    edBox.textContent = "";
    tpWfcState.edges.filter((e) => e.from === nd.node_id).forEach((ed) => {
      const target = tpWfcState.nodes.find((x) => x.node_id === ed.to);
      const chip = button("→ " + (target ? target.label : ed.to) + " ×", () => {
        tpWfcState.edges = tpWfcState.edges.filter((x) => !(x.from === ed.from && x.to === ed.to));
        renderTpWfcCanvas();
        renderTpWfcInspector();
      }, false, "secondary-button");
      edBox.appendChild(chip);
    });
  }
}

for (const [id, key] of [
  ["tp-wfci-label", "label"],
  ["tp-wfci-worker", "worker_id"],
  ["tp-wfci-project", "project_id"],
  ["tp-wfci-env", "env_id"],
  ["tp-wfci-func", "entry_func"],
  ["tp-wfci-code", "inline_code"],
]) {
  if ($(id)) {
    const syncFn = () => {
      const nd = tpWfcState.nodes.find((n) => n.node_id === tpWfcState.selectedNodeId);
      if (!nd) return;
      nd[key] = $(id).value;
      if (key === "worker_id") {
        renderTpWfcInspector();
      }
      renderTpWfcCanvas();
    };
    $(id).addEventListener("input", syncFn);
    $(id).addEventListener("change", syncFn);
  }
}
if ($("tp-wfci-timeout")) {
  const syncTimeoutFn = () => {
    const nd = tpWfcState.nodes.find((n) => n.node_id === tpWfcState.selectedNodeId);
    if (!nd) return;
    const raw = Number($("tp-wfci-timeout").value);
    nd.timeout_sec = Number.isFinite(raw) ? Math.max(5, Math.min(600, Math.round(raw))) : 60;
  };
  $("tp-wfci-timeout").addEventListener("input", syncTimeoutFn);
  $("tp-wfci-timeout").addEventListener("change", syncTimeoutFn);
}
if ($("tp-wfci-launch")) {
  $("tp-wfci-launch").addEventListener("change", () => {
    const nd = tpWfcState.nodes.find((n) => n.node_id === tpWfcState.selectedNodeId);
    if (!nd) return;
    nd.launch_mode = $("tp-wfci-launch").value;
    renderTpWfcInspector();
    renderTpWfcCanvas();
  });
}
if ($("tp-wfci-cmd")) {
  $("tp-wfci-cmd").addEventListener("input", () => {
    const nd = tpWfcState.nodes.find((n) => n.node_id === tpWfcState.selectedNodeId);
    if (!nd) return;
    const val = $("tp-wfci-cmd").value.trim();
    nd.command = val || "python main.py";
    const tok = val.split(/\s+/).find((x) => /\.(py|js|mjs|cjs)$/.test(x));
    if (tok) nd.script_path = tok;
    renderTpWfcCanvas();
  });
}
if ($("tp-wfci-add-arg-btn")) {
  $("tp-wfci-add-arg-btn").addEventListener("click", () => {
    const nd = tpWfcState.nodes.find((n) => n.node_id === tpWfcState.selectedNodeId);
    if (!nd) return;
    nd.arg_mappings = nd.arg_mappings || [];
    nd.arg_mappings.push({ arg: "PARAM_" + (nd.arg_mappings.length + 1), source: "INPUT", upstream_node_id: "", output_key: "result" });
    renderTpWfcInspector();
    renderTpWfcCanvas();
  });
}
if ($("tp-wfci-add-edge-btn")) {
  $("tp-wfci-add-edge-btn").addEventListener("click", () => {
    const nd = tpWfcState.nodes.find((n) => n.node_id === tpWfcState.selectedNodeId);
    const toId = $("tp-wfci-connect-to") ? $("tp-wfci-connect-to").value : "";
    if (!nd || !toId || toId === nd.node_id) return;
    if (wouldCreateWfcCycle(nd.node_id, toId)) {
      showToast("连线将形成循环依赖（DAG 禁止环路），已拒绝连接", "warn");
      return;
    }
    if (!tpWfcState.edges.some((e) => e.from === nd.node_id && e.to === toId)) {
      tpWfcState.edges.push({ from: nd.node_id, to: toId });
      renderTpWfcCanvas();
      renderTpWfcInspector();
    }
  });
}
if ($("tp-wfci-del-node-btn")) {
  $("tp-wfci-del-node-btn").addEventListener("click", () => {
    deleteTpWfcNodeById(tpWfcState.selectedNodeId);
  });
}
if ($("tp-wfc-del-selected-node")) {
  $("tp-wfc-del-selected-node").addEventListener("click", () => {
    deleteTpWfcNodeById(tpWfcState.selectedNodeId);
  });
}
for (const [btnId, mode] of [["tp-wfc-add-fn-node", "FUNCTION_WRAP"], ["tp-wfc-add-cmd-node", "DIRECT_CMD"]]) {
  if ($(btnId)) {
    $(btnId).addEventListener("dragstart", (ev) => {
      if (ev.dataTransfer) ev.dataTransfer.setData("text/plain", "MODE:" + mode);
    });
    $(btnId).addEventListener("click", () => {
      const nd = makeDefaultWfcNode(nextTpWfcNodeSeq(), mode, "");
      const execMode = $("tp-wfc-mode") ? $("tp-wfc-mode").value : "SEQ";
      const startNd = tpWfcState.nodes.find((n) => n.node_type === "start");
      const endIdx = tpWfcState.nodes.findIndex((n) => n.node_type === "end");
      const endNd = endIdx >= 0 ? tpWfcState.nodes[endIdx] : null;
      if (endIdx >= 0) {
        tpWfcState.nodes.splice(endIdx, 0, nd);
        if (execMode === "PARALLEL") {
          if (startNd) tpWfcState.edges.push({ from: startNd.node_id, to: nd.node_id });
          tpWfcState.edges.push({ from: nd.node_id, to: endNd.node_id });
        } else {
          const prevScript = tpWfcState.nodes[endIdx - 1];
          if (prevScript) {
            tpWfcState.edges = tpWfcState.edges.filter((e) => !(e.from === prevScript.node_id && e.to === endNd.node_id));
            tpWfcState.edges.push({ from: prevScript.node_id, to: nd.node_id });
          }
          tpWfcState.edges.push({ from: nd.node_id, to: endNd.node_id });
        }
      } else {
        const prevLast = tpWfcState.nodes[tpWfcState.nodes.length - 1];
        tpWfcState.nodes.push(nd);
        if (prevLast) tpWfcState.edges.push({ from: prevLast.node_id, to: nd.node_id });
      }
      tpWfcState.selectedNodeId = nd.node_id;
      autoLayoutTpWfcNodes();
      renderTpWfcCanvas();
      renderTpWfcInspector();
    });
  }
}
if ($("tp-wfc-mode")) {
  $("tp-wfc-mode").addEventListener("change", () => {
    const mode = $("tp-wfc-mode").value;
    if (!tpWfcState.edges.length) {
      const startNd = tpWfcState.nodes.find((n) => n.node_type === "start");
      const endNd = tpWfcState.nodes.find((n) => n.node_type === "end");
      const scripts = tpWfcState.nodes.filter((n) => (n.node_type || "script") === "script");
      if (scripts.length) {
        const nextEdges = [];
        if (mode === "PARALLEL") {
          for (const s of scripts) {
            if (startNd) nextEdges.push({ from: startNd.node_id, to: s.node_id });
            if (endNd) nextEdges.push({ from: s.node_id, to: endNd.node_id });
          }
        } else {
          const chain = [startNd, ...scripts, endNd].filter(Boolean);
          for (let i = 0; i + 1 < chain.length; i += 1) {
            nextEdges.push({ from: chain[i].node_id, to: chain[i + 1].node_id });
          }
        }
        tpWfcState.edges = nextEdges;
      }
    } else {
      showToast("已切换执行模式为 " + (mode === "PARALLEL" ? "并行分支" : "顺序串联") + "（已保留现有连线拓扑）");
    }
    renderTpWfcCanvas();
    renderTpWfcInspector();
  });
}
if ($("tp-wfc-stage")) {
  $("tp-wfc-stage").addEventListener("dragover", (ev) => ev.preventDefault());
  $("tp-wfc-stage").addEventListener("drop", (ev) => {
    ev.preventDefault();
    const stg = $("tp-wfc-stage");
    const rect = stg.getBoundingClientRect();
    const z = Math.max(0.25, Number(tpWfcState.zoom) || 1);
    const raw = ev.dataTransfer ? ev.dataTransfer.getData("text/plain") : "";
    const dropX = Math.max(16, Math.min(2400, Math.round((ev.clientX - rect.left + (stg.scrollLeft || 0)) / z - 80)));
    const dropY = Math.max(16, Math.min(1200, Math.round((ev.clientY - rect.top + (stg.scrollTop || 0)) / z - 30)));
    if (raw === "MODE:END") {
      if (tpWfcState.nodes.some((n) => n.node_type === "end")) {
        showToast("画布中已存在结束节点");
        return;
      }
      const endNd = { node_id: "end_" + nextTpWfcNodeSeq(), node_type: "end", label: "结束", x: dropX, y: dropY };
      tpWfcState.nodes.push(endNd);
      tpWfcState.selectedNodeId = endNd.node_id;
      renderTpWfcCanvas();
      renderTpWfcInspector();
      return;
    }
    const nd = raw.startsWith("PROJ:")
      ? makeDefaultWfcNode(nextTpWfcNodeSeq(), "FUNCTION_WRAP", raw.slice(5))
      : makeDefaultWfcNode(nextTpWfcNodeSeq(), raw === "MODE:DIRECT_CMD" ? "DIRECT_CMD" : "FUNCTION_WRAP", "");
    nd.x = dropX;
    nd.y = dropY;
    tpWfcState.nodes.push(nd);
    tpWfcState.selectedNodeId = nd.node_id;
    renderTpWfcCanvas();
    renderTpWfcInspector();
  });
}
if ($("tp-wfc-autolayout-btn")) {
  $("tp-wfc-autolayout-btn").addEventListener("click", () => {
    autoLayoutTpWfcNodes();
    renderTpWfcCanvas();
  });
}
if ($("tp-wfc-back-btn")) {
  $("tp-wfc-back-btn").addEventListener("click", () => {
    setTpWfcFocusMode(false);
    if ($("tp-pro-wf-canvas-workspace")) $("tp-pro-wf-canvas-workspace").hidden = true;
    if ($("tp-workflows-clean-list")) $("tp-workflows-clean-list").hidden = false;
  });
}
async function saveTpProWorkflowCanvasNow() {
  const nameVal = ($("tp-wfc-name") ? $("tp-wfc-name").value : "").trim();
  if (!nameVal) {
    showToast("请输入流程名称", "warn");
    throw new Error("请输入流程名称");
  }
  let wfId = tpWfcState.workflowId || ($("tp-wfc-id") ? $("tp-wfc-id").value : "").trim();
  if (!wfId) {
    const slug = nameVal.toLowerCase().replace(/[^a-z0-9_-]+/g, "-").replace(/^-+|-+$/g, "");
    wfId = (slug && /^[a-z0-9]/.test(slug) ? ("wf-" + slug) : ("wf-" + Date.now().toString().slice(-6))).slice(0, 48);
  }
  const saved = await post("/api/v1/spiderpro/workflows/save", {
    workflow_id: wfId,
    name: nameVal,
    description: ($("tp-wfc-desc") ? $("tp-wfc-desc").value : "").trim(),
    exec_mode: $("tp-wfc-mode") ? $("tp-wfc-mode").value : "SEQ",
    cron_expr: tpWfcState.cronExpr || "",
    published: tpWfcState.published !== false,
    canvas_nodes: tpWfcState.nodes,
    canvas_edges: tpWfcState.edges,
  });
  tpWfcState.workflowId = saved.workflow_id;
  if ($("tp-wfc-id")) $("tp-wfc-id").value = saved.workflow_id;
  showToast("✅ 已保存流程 " + nameVal + " (" + saved.version_tag + ")");
  await loadWorkflows();
  return saved.workflow_id;
}
if ($("tp-wfc-save-btn")) {
  $("tp-wfc-save-btn").addEventListener("click", async () => {
    const btn = $("tp-wfc-save-btn");
    if (btn && btn.dataset.busy) return;
    if (btn) { btn.dataset.busy = "true"; btn.disabled = true; }
    try {
      await saveTpProWorkflowCanvasNow();
      setTpWfcFocusMode(false);
      if ($("tp-pro-wf-canvas-workspace")) $("tp-pro-wf-canvas-workspace").hidden = true;
      if ($("tp-workflows-clean-list")) $("tp-workflows-clean-list").hidden = false;
    } catch (err) {
      fail(err);
    } finally {
      if (btn) { delete btn.dataset.busy; btn.disabled = !operator(); }
    }
  });
}
if ($("tp-wfc-run-btn")) {
  $("tp-wfc-run-btn").addEventListener("click", async () => {
    const btn = $("tp-wfc-run-btn");
    if (btn && btn.dataset.busy) return;
    if (btn) { btn.dataset.busy = "true"; btn.disabled = true; }
    try {
      const wid = await saveTpProWorkflowCanvasNow();
      const wfObj = (cache.workflows || []).find((w) => w.workflow_id === wid) || {
        workflow_id: wid,
        name: $("tp-wfc-name") ? $("tp-wfc-name").value : wid,
        canvas_nodes: tpWfcState.nodes,
      };
      openTpWorkflowRunInputsModal(wfObj);
    } catch (err) {
      fail(err);
    } finally {
      if (btn) { delete btn.dataset.busy; btn.disabled = !operator(); }
    }
  });
}

function openTpWorkflowRunInputsModal(wf) {
  tpWfRunTarget = wf;
  if ($("tp-wfri-title")) $("tp-wfri-title").textContent = "运行参数 · " + (wf.name || wf.workflow_id);
  if ($("tp-wfri-status")) $("tp-wfri-status").textContent = "";
  const fieldsBox = $("tp-wfri-fields");
  const previewEl = $("tp-wfri-json-preview");
  const inputsModel = {};
  if (fieldsBox) {
    fieldsBox.textContent = "";
    const cNodes = wf.canvas_nodes || [];
    for (const nd of cNodes) {
      if ((nd.node_type || "script") !== "script") continue;
      const extArgs = (nd.arg_mappings || []).filter((m) => m.source !== "NODE_OUTPUT");
      if (!extArgs.length) continue;
      inputsModel[nd.node_id] = {};
      const grp = document.createElement("div");
      grp.className = "tp-list-stack";
      const h = document.createElement("strong");
      h.textContent = nd.label + " (" + nd.node_id + ")";
      grp.appendChild(h);
      for (const m of extArgs) {
        inputsModel[nd.node_id][m.arg] = "";
        const lbl = document.createElement("label");
        lbl.className = "tp-field-block";
        const sp = document.createElement("span");
        sp.textContent = "参数 " + m.arg;
        const inp = document.createElement("input");
        inp.type = "text";
        inp.placeholder = "输入 " + m.arg + " 的运行值";
        inp.addEventListener("input", () => {
          inputsModel[nd.node_id][m.arg] = inp.value;
          if (previewEl) previewEl.textContent = JSON.stringify(inputsModel, null, 2);
        });
        lbl.appendChild(sp);
        lbl.appendChild(inp);
        grp.appendChild(lbl);
      }
      fieldsBox.appendChild(grp);
    }
    if (!Object.keys(inputsModel).length) {
      const note = document.createElement("p");
      note.className = "panel-meta";
      note.textContent = "该流程无需外部手动输入参数，可直接点击下方「▶ 运行」执行。";
      fieldsBox.appendChild(note);
    }
  }
  if (previewEl) previewEl.textContent = JSON.stringify(inputsModel, null, 2);
  tpWfRunTarget._liveInputsModel = inputsModel;
  if ($("tp-wf-run-inputs-modal")) $("tp-wf-run-inputs-modal").hidden = false;
}
for (const cid of ["tp-wfri-close", "tp-wfri-cancel"]) {
  if ($(cid)) $(cid).addEventListener("click", () => { if ($("tp-wf-run-inputs-modal")) $("tp-wf-run-inputs-modal").hidden = true; });
}
if ($("tp-wfri-submit")) {
  $("tp-wfri-submit").addEventListener("click", async () => {
    const btn = $("tp-wfri-submit");
    if (!tpWfRunTarget || (btn && btn.dataset.busy)) return;
    const targetWfId = tpWfRunTarget.workflow_id;
    const nodeInputs = tpWfRunTarget._liveInputsModel || {};
    const epoch = authEpoch;
    if (btn) { btn.dataset.busy = "true"; btn.disabled = true; }
    try {
      if ($("tp-wfri-status")) $("tp-wfri-status").textContent = "正在按拓扑顺序执行流程节点并传递数据…";
      const res = await post("/api/v1/spiderpro/workflows/" + segment(targetWfId) + "/run", {
        node_inputs: nodeInputs,
        trigger_source: "MANUAL",
      });
      if (epoch !== authEpoch) return;
      if ($("tp-wf-run-inputs-modal")) $("tp-wf-run-inputs-modal").hidden = true;
      await loadWorkflows();
      if (epoch !== authEpoch) return;
      const rr = res.run_record || {};
      showToast(res.ok ? ("✅ 流程执行成功 (" + (rr.duration_ms || 0) + "ms)") : ("❌ 流程执行失败: " + (rr.error_summary || "")), res.ok ? "ok" : "warn");
      const freshWf = (cache.workflows || []).find((w) => w.workflow_id === targetWfId);
      if (freshWf) openTpWorkflowRunTopologyView(freshWf, rr);
    } catch (err) {
      if (epoch === authEpoch) fail(err, $("tp-wfri-status"));
    } finally {
      if (btn) { delete btn.dataset.busy; btn.disabled = !operator(); }
    }
  });
}

function openTpWorkflowRunTopologyView(wf, runRec) {
  setTpWfcFocusMode(false);
  if ($("tp-workflows-clean-list")) $("tp-workflows-clean-list").hidden = true;
  if ($("tp-pro-wf-canvas-workspace")) $("tp-pro-wf-canvas-workspace").hidden = true;
  if ($("tp-wf-history-modal")) $("tp-wf-history-modal").hidden = true;
  if ($("tp-wf-run-topo-panel")) $("tp-wf-run-topo-panel").hidden = false;
  if ($("tp-wfrt-node-detail")) $("tp-wfrt-node-detail").hidden = true;

  const results = runRec.node_results || [];
  const lastScriptRes = [...results].reverse().find((r) => r.node_type === "script") || results[results.length - 1];
  if ($("tp-wfrt-final-source")) {
    $("tp-wfrt-final-source").textContent = lastScriptRes ? ("来自节点：" + lastScriptRes.node_id) : "来自节点：-";
  }
  if ($("tp-wfrt-final-pre")) {
    $("tp-wfrt-final-pre").textContent = JSON.stringify(lastScriptRes ? (lastScriptRes.outputs || {}) : {}, null, 2);
  }
  const metaBar = $("tp-wfrt-meta-bar");
  if (metaBar) {
    metaBar.textContent = "";
    for (const txt of [
      "状态 " + (runRec.status || "success"),
      "触发方式 " + String(runRec.trigger_source || "manual").toLowerCase(),
      "开始时间 " + formatMasterTime(runRec.started_at || ""),
      "结束时间 " + formatMasterTime(runRec.finished_at || ""),
    ]) {
      const chip = document.createElement("span");
      chip.className = "tp-path-chip";
      chip.textContent = txt;
      metaBar.appendChild(chip);
    }
  }
  const layer = $("tp-wfrt-nodes-layer");
  const svg = $("tp-wfrt-edges-svg");
  if (!layer || !svg) return;
  layer.textContent = "";
  while (svg.firstChild) svg.removeChild(svg.firstChild);

  const cNodes = wf.canvas_nodes || [];
  const cEdges = wf.canvas_edges || [];
  syncTpWfcSvgBounds(svg, cNodes);
  const resById = new Map(results.map((r) => [r.node_id, r]));
  const nodeById = new Map(cNodes.map((n) => [n.node_id, n]));
  const resolveNodeOutcome = (nd) => {
    const ntype = nd.node_type || "script";
    const nr = resById.get(nd.node_id);
    if (ntype === "start") return "success";
    if (ntype === "end") {
      if (nr && nr.status === "failed") return "failed";
      return String(runRec.status || "").toLowerCase() === "success" ? "success" : "skipped";
    }
    if (!nr) return "skipped";
    const st = String(nr.status || "").toLowerCase();
    if (st === "failed" || st === "error" || st === "timed_out") return "failed";
    if (st === "skipped" || st === "not_run" || st === "cancelled") return "skipped";
    return "success";
  };

  for (const ed of cEdges) {
    const u = nodeById.get(ed.from);
    const v = nodeById.get(ed.to);
    if (!u || !v) continue;
    const uState = resolveNodeOutcome(u);
    const vState = resolveNodeOutcome(v);
    const edgeColor = uState === "failed" ? "#ef4444" : (vState === "skipped" ? "#94a3b8" : "#22c55e");
    const uW = (u.node_type === "start" || u.node_type === "end") ? 136 : 228;
    const x1 = u.x + uW;
    const y1 = u.y + 42;
    const x2 = v.x;
    const y2 = v.y + 42;
    const dx = Math.max(40, Math.abs(x2 - x1) * 0.5);
    const d = "M " + x1 + " " + y1 + " C " + (x1 + dx) + " " + y1 + ", " + (x2 - dx) + " " + y2 + ", " + x2 + " " + y2;
    const pathAttrs = { d, fill: "none", stroke: edgeColor, "stroke-width": "2.4" };
    if (vState === "skipped") pathAttrs["stroke-dasharray"] = "5 4";
    svg.appendChild(svgEl("path", pathAttrs));
    svg.appendChild(svgEl("circle", { cx: String(x2), cy: String(y2), r: "4.5", fill: edgeColor }));
  }

  cNodes.forEach((nd, idx) => {
    const nr = resById.get(nd.node_id) || null;
    const outcome = resolveNodeOutcome(nd);
    const outcomeCls = outcome === "failed" ? "tp-wfc-node-fail" : (outcome === "skipped" ? "tp-wfc-node-skip" : "tp-wfc-node-done");
    const outcomeLbl = outcome === "failed" ? "✕ 失败" : (outcome === "skipped" ? "⊘ 已跳过" : "✓ 已完成");
    const card = document.createElement("div");
    card.className = "tp-wfc-node-card " + outcomeCls;
    card.style.left = nd.x + "px";
    card.style.top = nd.y + "px";
    card.style.cursor = "pointer";
    card.title = "点击查看节点执行详情与输出";
    if ((nd.node_type || "script") === "script") card.style.width = "228px";
    const st = document.createElement("strong");
    st.textContent = "#" + (idx + 1) + " " + nd.label + " · " + outcomeLbl;
    card.appendChild(st);
    if ((nd.node_type || "script") === "script") {
      for (const ln of [
        "项目：" + (nd.project_id || "内联脚本"),
        "环境：" + (nd.env_id || "默认环境"),
        "命令：" + (nd.command || "python main.py"),
        "状态：" + outcomeLbl + (nr ? (" (" + (nr.duration_ms || 0) + "ms)") : ""),
      ]) {
        const sm = document.createElement("small");
        sm.textContent = ln;
        card.appendChild(sm);
      }
      for (const pd of ((nr && nr.param_details) || [])) {
        const pSm = document.createElement("small");
        pSm.textContent = "↳ " + pd.arg + " (" + pd.source_label + ") = " + JSON.stringify(pd.value);
        card.appendChild(pSm);
      }
    }
    card.addEventListener("click", () => {
      const box = $("tp-wfrt-node-detail");
      if (!box) return;
      if ($("tp-wfrt-detail-title")) {
        $("tp-wfrt-detail-title").textContent = nd.label + " (" + nd.node_id + ") · " + outcomeLbl;
      }
      if ($("tp-wfrt-detail-pre")) {
        if (!nr && outcome === "skipped") {
          $("tp-wfrt-detail-pre").textContent = "该节点未被执行（上游节点失败或条件跳过）。";
        } else {
          const detailLines = [
            "节点 ID: " + nd.node_id,
            "状态: " + outcomeLbl + (nr && nr.duration_ms !== undefined ? (" · 耗时 " + nr.duration_ms + " ms") : ""),
          ];
          if (nr && nr.exit_code !== undefined && nr.exit_code !== null) detailLines.push("退出码: " + nr.exit_code);
          if (nr && nr.error) detailLines.push("\n--- ERROR ---\n" + nr.error);
          if (nr && nr.outputs && Object.keys(nr.outputs).length) {
            detailLines.push("\n--- OUTPUTS ---\n" + JSON.stringify(nr.outputs, null, 2));
          }
          if (nr && nr.stdout) detailLines.push("\n--- STDOUT ---\n" + String(nr.stdout).trimEnd());
          if (nr && nr.stderr) detailLines.push("\n--- STDERR ---\n" + String(nr.stderr).trimEnd());
          $("tp-wfrt-detail-pre").textContent = detailLines.join("\n");
        }
      }
      box.hidden = false;
    });
    layer.appendChild(card);
  });
}
if ($("tp-wfrt-detail-close")) {
  $("tp-wfrt-detail-close").addEventListener("click", () => {
    if ($("tp-wfrt-node-detail")) $("tp-wfrt-node-detail").hidden = true;
  });
}
if ($("tp-wfrt-toggle-final")) {
  $("tp-wfrt-toggle-final").addEventListener("click", () => {
    const pre = $("tp-wfrt-final-pre");
    if (!pre) return;
    pre.hidden = !pre.hidden;
    $("tp-wfrt-toggle-final").textContent = pre.hidden ? "展开 ▾" : "收起 ▴";
  });
}
if ($("tp-wfrt-back-btn")) {
  $("tp-wfrt-back-btn").addEventListener("click", () => {
    if ($("tp-wf-run-topo-panel")) $("tp-wf-run-topo-panel").hidden = true;
    if ($("tp-workflows-clean-list")) $("tp-workflows-clean-list").hidden = false;
  });
}

function renderTpWorkflowHistoryModalRows() {
  const wf = tpWorkflowHistoryModalState.wf;
  const allHist = Array.isArray(tpWorkflowHistoryModalState.hist) ? tpWorkflowHistoryModalState.hist : [];
  const pagerSt = tpPagerStates.workflowHistory || (tpPagerStates.workflowHistory = { page: 1, size: 10 });
  const cardsBox = $("tp-wfh-cards-list");
  const tbody = $("tp-wfh-tbody");
  const pagedHist = allHist.length
    ? (typeof sliceByTpPager === "function" ? sliceByTpPager(allHist, pagerSt) : allHist)
    : [];
  if (!allHist.length) pagerSt.page = 1;
  if (cardsBox) {
    cardsBox.textContent = "";
    if (!pagedHist.length) {
      emptyText(cardsBox, "暂无运行记录，点击流程卡片「▶ 运行」即可触发追踪。");
    } else {
      for (const h of pagedHist) {
        const card = document.createElement("div");
        card.className = "tp-wfh-run-card";
        const head = document.createElement("div");
        head.className = "tp-pro-ide-sidehead";
        const stTitle = document.createElement("strong");
        stTitle.textContent = (wf && (wf.name || wf.workflow_id)) || "-";
        const stBadge = document.createElement("span");
        stBadge.className = "tp-pill " + (h.status === "success" ? "tp-pill-green" : "tp-pill-red");
        stBadge.textContent = h.status || "success";
        head.appendChild(stTitle);
        head.appendChild(stBadge);

        const m1 = document.createElement("small");
        m1.className = "panel-meta";
        m1.textContent = "版本：" + (h.version_tag || "v1") + " · 触发方式：" + String(h.trigger_source || "manual").toLowerCase();
        const m2 = document.createElement("small");
        m2.className = "panel-meta";
        m2.textContent = "run_id: " + (h.wf_run_id || "-");
        const m3 = document.createElement("small");
        m3.className = "panel-meta";
        m3.textContent = "开始时间: " + formatMasterTime(h.started_at || "") + "  ·  结束时间: " + formatMasterTime(h.finished_at || "");
        card.appendChild(head);
        card.appendChild(m1);
        card.appendChild(m2);
        card.appendChild(m3);
        if (h.error_summary) {
          const errBox = document.createElement("div");
          errBox.className = "tp-wfh-err-box";
          errBox.textContent = "错误摘要：" + h.error_summary;
          card.appendChild(errBox);
        }
        const foot = document.createElement("div");
        foot.className = "row-actions";
        foot.appendChild(button("查看运行拓扑 →", () => openTpWorkflowRunTopologyView(wf, h), false, "secondary-button"));
        card.appendChild(foot);
        cardsBox.appendChild(card);
      }
    }
  }
  if (tbody) {
    tbody.textContent = "";
    if (!pagedHist.length) {
      const tr = document.createElement("tr");
      const td = document.createElement("td");
      td.colSpan = 6;
      td.className = "empty-state";
      td.textContent = "暂无流程运行记录，点击流程卡片右侧「▶ 运行」即可触发追踪。";
      tr.appendChild(td);
      tbody.appendChild(tr);
    } else {
      for (const h of pagedHist) {
        const tr = document.createElement("tr");
        const stBadge = document.createElement("span");
        stBadge.className = "tp-pill " + (h.status === "success" ? "tp-pill-green" : "tp-pill-red");
        stBadge.textContent = h.status;
        const traceTxt = (h.node_results || []).map((nr) =>
          nr.label + "[" + nr.status + "] → " + JSON.stringify(nr.outputs || {})
        ).join("  |  ") || h.error_summary || "-";
        for (const col of [
          h.version_tag || "v1",
          h.trigger_source || "MANUAL",
          stBadge,
          formatMasterTime(h.started_at || ""),
          (h.duration_ms || 0) + " ms",
          traceTxt,
        ]) {
          const td = document.createElement("td");
          if (col && typeof col === "object" && col.tagName) td.appendChild(col);
          else td.textContent = String(col);
          tr.appendChild(td);
        }
        tbody.appendChild(tr);
      }
    }
  }
  if (typeof renderTpStandardPager === "function") {
    renderTpStandardPager("tp-wfh-pager-bar", allHist.length, pagerSt, renderTpWorkflowHistoryModalRows);
  }
}

function openTpWorkflowHistoryModal(wf, stepRuns) {
  const allHist = Array.isArray(wf && wf.run_history) ? wf.run_history : [];
  if ($("tp-wfh-title")) $("tp-wfh-title").textContent = "运行记录";
  if ($("tp-wfh-sub")) $("tp-wfh-sub").textContent = (wf.name || wf.workflow_id) + " | 共 " + allHist.length + " 次运行记录";
  tpWorkflowHistoryModalState = { wf, hist: allHist };
  tpPagerStates.workflowHistory.page = 1;
  renderTpWorkflowHistoryModalRows();
  if ($("tp-wf-history-modal")) $("tp-wf-history-modal").hidden = false;
}
if ($("tp-wfh-close")) $("tp-wfh-close").addEventListener("click", () => { if ($("tp-wf-history-modal")) $("tp-wf-history-modal").hidden = true; });

/* ========================================================================
 * r55: 3) SpiderPro Clean Alert & Monitoring Center (/alerts)
 * ======================================================================== */
let tpLastNodeCheckTargetWorkerId = null;

function renderTpCleanAlertsCenter(ov) {
  if (!ov) return;
  const cfg = ov.notification || {};
  const nc = ov.node_check || {};
  tpLastNodeCheckTargetWorkerId = (nc && nc.target_worker_id) ? nc.target_worker_id : null;
  if ($("tp-alt-kpi-state")) $("tp-alt-kpi-state").textContent = ov.monitoring_enabled ? "守护中" : "未开启";
  if ($("tp-alt-kpi-nodes")) $("tp-alt-kpi-nodes").textContent = ov.online_workers + " / " + ov.total_workers;
  const smtpOv = ov.smtp || {};
  const smtpConfiguredOv = Boolean(smtpOv.configured || (smtpOv.smtp_host && smtpOv.to_emails));
  if (smtpOv && typeof smtpOv === "object") {
    ensureTpAiSettingsCache().smtp = smtpOv;
  }
  const allChannels = [...(ov.channels || [])];
  if (!allChannels.some((c) => String(c.name || "").toUpperCase().includes("SMTP") || String(c.name || "").includes("邮件"))) {
    allChannels.push({ name: "SMTP 邮件告警", configured: smtpConfiguredOv, enabled: Boolean(smtpOv.enabled) });
  }
  const cfgChCount = allChannels.filter((c) => c.configured && c.enabled !== false).length;
  if ($("tp-alt-kpi-channels")) $("tp-alt-kpi-channels").textContent = String(cfgChCount);
  if ($("tp-alt-kpi-events")) $("tp-alt-kpi-events").textContent = String((ov.events || []).length);

  if ($("tp-alt-master-enable")) $("tp-alt-master-enable").checked = Boolean(cfg.enabled);
  if ($("tp-alt-on-fail")) $("tp-alt-on-fail").checked = cfg.notify_on_failure !== false;
  if ($("tp-alt-suppress-high-health")) $("tp-alt-suppress-high-health").checked = cfg.suppress_high_health_failures !== false;
  if ($("tp-alt-health-thresh")) $("tp-alt-health-thresh").value = String(cfg.failure_health_threshold_pct ?? 95);
  if ($("tp-alt-on-rule")) $("tp-alt-on-rule").checked = cfg.notify_on_rule_firing !== false;
  if ($("tp-alt-rule-cooldown")) $("tp-alt-rule-cooldown").value = String(cfg.rule_cooldown_minutes ?? 30);
  if ($("tp-alt-on-stop")) $("tp-alt-on-stop").checked = cfg.notify_on_stopped !== false;
  if ($("tp-alt-on-offline")) $("tp-alt-on-offline").checked = cfg.notify_on_node_offline !== false;
  if ($("tp-alt-on-succ")) $("tp-alt-on-succ").checked = Boolean(cfg.notify_on_success);
  if ($("tp-alt-nodechk-enable")) $("tp-alt-nodechk-enable").checked = Boolean(nc.enabled);
  if ($("tp-alt-nodechk-hours")) $("tp-alt-nodechk-hours").value = String(nc.interval_hours || 1);

  const chList = $("tp-alt-channels-list");
  if (chList) {
    chList.textContent = "";
    for (const ch of allChannels) {
      const row = document.createElement("div");
      row.className = "tp-alt-channel-row";
      const left = document.createElement("div");
      const st = document.createElement("strong");
      st.textContent = ch.name;
      const isEnabledCh = Boolean(ch.configured && ch.enabled !== false);
      const isDisabledCfg = Boolean(ch.configured && ch.enabled === false);
      const pillEl = document.createElement("span");
      pillEl.className = "tp-pill " + (isEnabledCh ? "tp-pill-green" : "tp-pill-amber");
      pillEl.textContent = isEnabledCh ? "✓ 已启用" : (isDisabledCfg ? "已停用 (已配置)" : "未配置");
      left.appendChild(st);
      left.appendChild(document.createTextNode(" "));
      left.appendChild(pillEl);
      const chName = String(ch.name || "").toLowerCase();
      const isMail = chName.includes("smtp") || chName.includes("邮件") || chName.includes("mail");
      const jumpBtn = button(isMail ? "⚙ 邮件配置" : "⚙ 机器人配置", () => {
        const botKind = isMail ? "smtp"
          : (chName.includes("钉") || chName.includes("ding") ? "dingtalk"
            : (chName.includes("企") || chName.includes("wecom") ? "wecom" : "feishu"));
        if (typeof switchSpAlertsSubTab === "function") {
          switchSpAlertsSubTab("bots", botKind);
        } else if ($("tp-nav-ai-bot")) {
          $("tp-nav-ai-bot").click();
        }
      }, false, "secondary-button");
      row.appendChild(left);
      row.appendChild(jumpBtn);
      chList.appendChild(row);
    }
  }

  tpAlertHistoryCache = Array.isArray(ov.events) ? ov.events : [];
  renderTpAlertHistoryTable();
}

function renderTpAlertHistoryTable() {
  const tbody = $("tp-alt-history-tbody");
  if (!tbody) return;
  tbody.textContent = "";
  const evs = Array.isArray(tpAlertHistoryCache) ? tpAlertHistoryCache : [];
  const pagerSt = tpPagerStates.alertHistory || (tpPagerStates.alertHistory = { page: 1, size: 10 });
  if (!evs.length) {
    pagerSt.page = 1;
    const tr = document.createElement("tr");
    const td = document.createElement("td");
    td.colSpan = 6;
    td.className = "empty-state";
    td.textContent = "暂无异常告警推送记录，系统运行正常。";
    tr.appendChild(td);
    tbody.appendChild(tr);
    if (typeof renderTpStandardPager === "function") {
      renderTpStandardPager("tp-alt-history-pager-bar", 0, pagerSt, renderTpAlertHistoryTable);
    }
    return;
  }
  const pagedEvs = typeof sliceByTpPager === "function" ? sliceByTpPager(evs, pagerSt) : evs;
  for (const e of pagedEvs) {
    const tr = document.createElement("tr");
    const stB = document.createElement("span");
    const stCode = String(e.status || "DELIVERED").toUpperCase();
    const stCls = stCode === "DELIVERED" ? "tp-pill-green"
      : (stCode === "FAILED" ? "tp-pill-red"
        : (stCode === "AUTO_BACKFILL" ? "tp-pill-blue" : "tp-pill-amber"));
    stB.className = "tp-pill " + stCls;
    stB.textContent = stCode;
    for (const c of [formatMasterTime(e.occurred_at || ""), e.event_kind, e.target, e.channels, stB, e.summary]) {
      const td = document.createElement("td");
      if (c && typeof c === "object" && c.tagName) td.appendChild(c);
      else td.textContent = String(c || "-");
      tr.appendChild(td);
    }
    tbody.appendChild(tr);
  }
  if (typeof renderTpStandardPager === "function") {
    renderTpStandardPager("tp-alt-history-pager-bar", evs.length, pagerSt, renderTpAlertHistoryTable);
  }
}

async function loadTpCleanAlertsCenter() {
  if (!IS_REAL_BROWSER) return;
  const ov = await request("/api/v1/spiderpro/alerts-overview").catch(() => null);
  renderTpCleanAlertsCenter(ov);
}
if ($("tp-alt-save-policy-btn")) {
  $("tp-alt-save-policy-btn").addEventListener("click", async () => {
    const btn = $("tp-alt-save-policy-btn");
    if (btn.dataset.busy) return;
    btn.dataset.busy = "true";
    btn.disabled = true;
    try {
      await post("/api/v1/spiderpro/alerts-action", {
        action: "SAVE_POLICY",
        enabled: Boolean($("tp-alt-master-enable") && $("tp-alt-master-enable").checked),
        notify_on_failure: Boolean($("tp-alt-on-fail") && $("tp-alt-on-fail").checked),
        notify_on_stopped: Boolean($("tp-alt-on-stop") && $("tp-alt-on-stop").checked),
        notify_on_node_offline: Boolean($("tp-alt-on-offline") && $("tp-alt-on-offline").checked),
        notify_on_success: Boolean($("tp-alt-on-succ") && $("tp-alt-on-succ").checked),
        notify_on_rule_firing: Boolean(!$("tp-alt-on-rule") || $("tp-alt-on-rule").checked),
        suppress_high_health_failures: Boolean(!$("tp-alt-suppress-high-health") || $("tp-alt-suppress-high-health").checked),
        failure_health_threshold_pct: (() => {
          const rawStr = ($("tp-alt-health-thresh") ? String($("tp-alt-health-thresh").value || "") : "").trim();
          if (!rawStr) return 95;
          const raw = Number(rawStr);
          return Number.isFinite(raw) ? Math.max(0, Math.min(100, raw)) : 95;
        })(),
        rule_cooldown_minutes: (() => {
          const raw = Number($("tp-alt-rule-cooldown") ? $("tp-alt-rule-cooldown").value : 30);
          return Number.isFinite(raw) && raw >= 1 ? Math.max(1, Math.min(1440, Math.round(raw))) : 30;
        })(),
      });
      await post("/api/v1/workers/schedule-check", {
        enabled: Boolean($("tp-alt-nodechk-enable") && $("tp-alt-nodechk-enable").checked),
        interval_hours: (() => {
          const rawStr = ($("tp-alt-nodechk-hours") ? String($("tp-alt-nodechk-hours").value || "") : "").trim();
          if (!rawStr) return 1;
          const raw = Number(rawStr);
          return Number.isFinite(raw) ? Math.max(0.1, Math.min(168, raw)) : 1;
        })(),
        target_worker_id: tpLastNodeCheckTargetWorkerId || null,
      });
      if ($("tp-alt-policy-status")) $("tp-alt-policy-status").textContent = "✅ 告警策略与节点定时巡检已保存";
      showToast("已保存监控告警策略");
      await loadTpCleanAlertsCenter();
    } catch (err) {
      fail(err, $("tp-alt-policy-status"));
    } finally {
      delete btn.dataset.busy;
      btn.disabled = !operator();
    }
  });
}
if ($("tp-alert-test-fire-btn")) {
  $("tp-alert-test-fire-btn").addEventListener("click", async () => {
    const btn = $("tp-alert-test-fire-btn");
    if (btn.dataset.busy) return;
    btn.dataset.busy = "true";
    btn.disabled = true;
    try {
      const ov = await post("/api/v1/spiderpro/alerts-action", { action: "TEST" });
      tpPagerStates.alertHistory.page = 1;
      renderTpCleanAlertsCenter(ov);
      const ev0 = ov && Array.isArray(ov.events) ? ov.events[0] : null;
      const evStatus = String((ev0 && ev0.status) || (ov && ov.status) || "").toUpperCase();
      if (evStatus === "FAILED") {
        showToast("测试告警推送失败：" + ((ev0 && ev0.summary) || "请检查机器人 Webhook 或 SMTP 配置"), "warn");
      } else if (evStatus === "LOCAL_ONLY" || evStatus === "PARTIAL" || evStatus === "SKIPPED") {
        showToast("测试告警已记录（状态：" + evStatus + (ev0 && ev0.summary ? (" · " + ev0.summary) : "") + "）", "warn");
      } else {
        showToast("✅ 测试告警已成功生成并投递");
      }
    } catch (err) {
      showToast("发送测试告警失败: " + (err.message || err), "warn");
    } finally {
      delete btn.dataset.busy;
      btn.disabled = !operator();
    }
  });
}
if ($("tp-alt-clear-hist-btn")) {
  $("tp-alt-clear-hist-btn").addEventListener("click", async () => {
    const btn = $("tp-alt-clear-hist-btn");
    if (btn.dataset.busy) return;
    btn.dataset.busy = "true";
    btn.disabled = true;
    try {
      const ov = await post("/api/v1/spiderpro/alerts-action", { action: "CLEAR" });
      tpPagerStates.alertHistory.page = 1;
      renderTpCleanAlertsCenter(ov);
      showToast("已清空告警记录");
    } catch (err) {
      fail(err);
    } finally {
      delete btn.dataset.busy;
      btn.disabled = !operator();
    }
  });
}

/* ========================================================================
 * r58: SpiderPro Scheme A Boot Splash (Dynamic Real Worker Count + Snappy ~0.68s)
 * ======================================================================== */
function initSpiderProBootSplash() {
  const splash = $("sp-boot-splash");
  if (!splash) return;
  if (!IS_REAL_BROWSER) {
    splash.hidden = true;
    return;
  }
  const bar = $("sp-boot-bar");
  const statusEl = $("sp-boot-status");
  let dismissed = false;
  const timers = [];

  const dismissNow = () => {
    if (dismissed) return;
    dismissed = true;
    while (timers.length) clearTimeout(timers.pop());
    splash.classList.add("is-leaving");
    setTimeout(() => {
      splash.hidden = true;
    }, 160);
  };

  splash.addEventListener("click", dismissNow);
  if (typeof window !== "undefined" && typeof window.addEventListener === "function") {
    window.addEventListener("keydown", (ev) => {
      if (ev && ev.key === "Escape") dismissNow();
    }, { once: true });
  }

  const startMs = Date.now();
  const probeLiveNodes = async () => {
    if (BRIDGE_LOGGED_OUT || BRIDGE_AUTH_REQUIRED) return "主控网关在线 · 等待登录鉴权";
    if (Array.isArray(cache.workers) && cache.workers.length > 0) {
      const on = cache.workers.filter((w) => Boolean(w.online)).length;
      return "已连接 " + on + "/" + cache.workers.length + " 分布式节点";
    }
    return role ? "主控网关在线 · 正在加载工作台" : "主控网关在线 · 正在验证会话";
  };

  splash.hidden = true;
}
initSpiderProBootSplash();
if (IS_REAL_BROWSER && typeof applyInitialHashRouteVisualOnly === "function") {
  applyInitialHashRouteVisualOnly();
}
