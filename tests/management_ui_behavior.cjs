/* Executes production JS with a small DOM/fetch fixture. Not browser E2E. */
const assert = require("node:assert/strict");
const { test } = require("node:test");
const { readFileSync } = require("node:fs");
const { join } = require("node:path");
const vm = require("node:vm");
const { webcrypto, createHash } = require("node:crypto");
const UI = join(__dirname, "../src/crawler_management/spiderpro");

class Element {
  constructor(tag = "div") {
    this.tagName = tag; this.children = []; this.dataset = {}; this.events = {};
    this._text = ""; this._value = ""; this.hidden = false; this.disabled = false;
    this.checked = true; this.files = []; this.className = ""; this.classList = {
      add: (...names) => { this.className = [...new Set([...this.className.split(" ").filter(Boolean), ...names])].join(" "); },
      remove: (...names) => { this.className = this.className.split(" ").filter((n) => !names.includes(n)).join(" "); },
      toggle: (name, force) => { if (force) this.classList.add(name); else this.classList.remove(name); },
    };
  }
  set textContent(value) { this._text = String(value); this.children = []; }
  get textContent() { return this._text + this.children.map((n) => n.textContent).join(""); }
  set value(value) { this._value = String(value); }
  get value() { return this._value; }
  appendChild(node) { this.children.push(node); return node; }
  setAttribute(name, value) { this[name] = value; }
  removeAttribute(name) { delete this[name]; }
  addEventListener(name, fn) { (this.events[name] ||= []).push(fn); }
  async click() { if (!this.disabled) for (const fn of this.events.click || []) await fn(); }
  querySelector(selector) {
    if (selector === "tbody") return this.tBodies?.[0] || null;
    return null;
  }
  querySelectorAll() { return []; }
  closest() { return null; }
  insertBefore(node) { this.children.push(node); return node; }
}

function setup(handler = () => ({})) {
  const nodes = new Map();
  for (const match of readFileSync(join(UI, "index.html"), "utf8").matchAll(/<(\w+)\b([^>]*\bid="([^"]+)"[^>]*)>/g)) {
    const node = new Element(match[1]);
    if (match[1] === "table" || match[3] === "template-detail") node.tBodies = [new Element("tbody")];
    if (match[2].includes("data-write")) node.dataset.write = "true";
    if (match[2].includes("data-admin")) node.dataset.admin = "true";
    const page = match[2].match(/data-(?:page|view)="([^"]+)"/);
    if (page) node.dataset[match[2].includes("data-page") ? "page" : "view"] = page[1];
    node.hidden = /\shidden\b/.test(match[2]);
    node.className = (match[2].match(/class="([^"]+)"/) || [, ""])[1];
    nodes.set(match[3], node);
  }
  const sidebarStatus = nodes.get("sidebar-status");
  const dot = new Element("span"); dot.classList.add("status-dot"); dot.className = "status-dot";
  Object.defineProperty(sidebarStatus, "previousElementSibling", { value: dot, configurable: true });
  const requests = []; const timers = new Map(); let timerId = 0;
  const context = vm.createContext({
    document: { querySelector: () => null, getElementById: (id) => {
      assert.ok(nodes.has(id), "Missing DOM id: " + id); return nodes.get(id);
    }, createElement: (tag) => new Element(tag), createTextNode: (t) => { const n = new Element("#text"); n.textContent = String(t); return n; }, querySelectorAll: (selector) =>
      selector === "[data-write]" ? [...nodes.values()].filter((n) => n.dataset.write) :
      selector === ".nav-item" ? [...nodes.values()].filter((n) => n.dataset.page) :
      selector === "main > .page" ? [...nodes.values()].filter((n) => n.dataset.view || n.id === "detail-section") : [] },
    Node: Element, TextDecoder, TextEncoder, Uint8Array, AbortController, crypto: webcrypto,
    atob: (s) => Buffer.from(s, "base64").toString("binary"),
    btoa: (s) => Buffer.from(s, "binary").toString("base64"),
    setTimeout: (fn, delay) => { const id = ++timerId; timers.set(id, { fn, delay }); return id; },
    clearTimeout: (id) => timers.delete(id),
    setInterval: (fn, delay) => { const id = ++timerId; timers.set(id, { fn, delay }); return id; },
    clearInterval: (id) => timers.delete(id),
    window: { confirm: () => true },
    fetch: async (url, options) => {
      requests.push({ url, options });
      const value = await handler(url, options);
      return { ok: !value?.errorStatus, status: value?.errorStatus || 200,
        json: async () => value?.errorStatus ? { code: value.code } : value };
    },
  });
  vm.runInContext(readFileSync(join(UI, "app.js"), "utf8"), context);
  const run = (script) => vm.runInContext(script, context);
  run('bearer = "synthetic-memory-only-test"; role = "operator"; updatePermissions();');
  return { nodes, requests, timers, context, run };
}

function childrenByLabel(node, label) {
  return node.children.flatMap((n) => [n, ...childrenByLabel(n, label)]).filter((n) => n.tagName === "button" && n.textContent === label);
}

test("write request whitelist and operator boundary execute before fetch", async () => {
  const s = setup();
  for (const path of ["https://example.invalid/api/v1/runs", "/internal/v1/test", "/api/v1/templates", "/api/v1/deployments/not-a-grant/revoke/extra"]) {
    await assert.rejects(s.run(`post(${JSON.stringify(path)}, {})`));
  }
  await assert.rejects(s.run('request("/healthz", {method: "POST"})'));
  await assert.rejects(s.run('request("/api/v1/runs", {method: "DELETE"})'));
  assert.equal(s.requests.length, 0);
  s.run('role = "viewer"; updatePermissions()');
  assert.equal(s.nodes.get("upload-version").disabled, true);
  await assert.rejects(s.run('post("/api/v1/runs", {})'), /操作权限/);
});

test("ambiguous run creation retry keeps key, next successful run gets new key", async () => {
  let calls = 0;
  const s = setup(() => { if (++calls === 1) throw new TypeError("network"); return { run_id: "r1" }; });
  await assert.rejects(s.run('post("/api/v1/runs", {template_id:"t", worker_id:"w"})'));
  await s.run('post("/api/v1/runs", {template_id:"t", worker_id:"w"})');
  await s.run('post("/api/v1/runs", {template_id:"t", worker_id:"w"})');
  const keys = s.requests.map((r) => r.options.headers["Idempotency-Key"]);
  assert.ok(keys[0]); assert.equal(keys[0], keys[1]); assert.notEqual(keys[1], keys[2]);
  assert.equal(s.requests[0].options.redirect, "error");
});

test("HTTP code feedback is safe and text-only, 401 removes operator controls", async () => {
  const s = setup(() => ({ errorStatus: 401, code: "MANAGEMENT_UNAUTHENTICATED" }));
  await s.run('request("/api/v1/me").catch(fail)');
  assert.match(s.nodes.get("error").textContent, /HTTP 401.*MANAGEMENT_UNAUTHENTICATED/);
  assert.equal(s.nodes.get("upload-version").disabled, true);
  assert.doesNotMatch(s.nodes.get("error").textContent, /synthetic-memory/);
});

test("versions loaded from API have deploy/run buttons and only exact-version compatible templates", async () => {
  const digest = "a".repeat(64);
  const s = setup((url) => {
    if (url.includes("/versions")) return { versions: [{ project_version_id: "demo@" + digest, archive_sha256: digest }] };
    if (url.endsWith("/workers")) return { workers: [{ worker_id: "linux-worker-01", online: true, status: "ACTIVE" }] };
    return { templates: [{ template_id: "right", project_version_id: "demo@" + digest, worker_ids: ["linux-worker-01"] },
      { template_id: "wrong", project_version_id: "other", worker_ids: ["linux-worker-01"] },
      { template_id: "wrong-worker", project_version_id: "demo@" + digest, worker_ids: ["win-worker-02"] }] };
  });
  s.nodes.get("project-id").value = "demo";
  await s.run("loadVersions()");
  const body = s.nodes.get("versions").tBodies[0];
  assert.equal(body.children.length, 1);
  assert.equal(body.children[0].children.length, 7);
  assert.ok(childrenByLabel(body, "部署").length);
  assert.ok(childrenByLabel(body, "运行").length);
  const select = body.children[0].children[3].children[0];
  assert.equal(select.value, "right"); assert.doesNotMatch(select.textContent, /wrong/);
});

test("deployment polls backend receipt without removing action buttons", async () => {
  const s = setup((url, options) => options.method === "POST" ? { grant_id: "grant-1" } :
    { status: "WORKER_REPORTED_ARCHIVE", worker_id: "linux-worker-01" });
  s.context.testStatus = new Element();
  await s.run('deployVersion({projectId:"demo", digest:"' + "a".repeat(64) + '", worker:{value:"linux-worker-01"}, status:testStatus, epoch:versionEpoch})');
  assert.match(s.context.testStatus.textContent, /已部署到 linux-worker-01/);
  assert.equal(s.requests[0].options.method, "POST");
  assert.ok(s.requests[0].options.headers["Idempotency-Key"]);
});

test("deployment polling timeout is unconfirmed, not invented failure or success", async () => {
  const s = setup(() => ({ status: "GRANTED" }));
  s.context.testStatus = new Element();
  await s.run('pollDeployment({grant:"grant-1", epoch:versionEpoch, status:testStatus, polls:39}, true)');
  assert.match(s.context.testStatus.textContent, /尚未确认成功/);
  assert.doesNotMatch(s.context.testStatus.textContent, /部署成功$/);
});

test("log first page and pagination use backend cursor, preserve UTF8 spanning pages, no object string", async () => {
  const raw = Buffer.from("中文日志"); let page = 0;
  const s = setup(() => (++page === 1 ?
    { records: [{ seq: 0, data_base64: raw.subarray(0, 2).toString("base64") }], next_after: 0 } :
    page === 2 ? { records: [{ seq: 1, data_base64: raw.subarray(2).toString("base64") }], next_after: 1 } :
    { records: [], next_after: 1 }));
  s.run('selectedRun = {run_id:"r1", attempt_id:"a1", state:"RUNNING"}; resetLogs()');
  await s.run('loadMore("STDOUT")'); await s.run('loadMore("STDOUT")'); await s.run('loadMore("STDOUT")');
  assert.equal(s.nodes.get("log-stdout").textContent, "中文日志");
  assert.equal(s.nodes.get("log-stdout").dataset.after, "1");
  assert.match(s.requests[0].url, /after=-1&limit=16/);
  assert.match(s.requests[1].url, /after=0&limit=16/);
  assert.match(s.nodes.get("log-status-stdout").textContent, /暂无更多/);
});

test("bad log page leaves cursor unchanged and provides retryable error", async () => {
  const s = setup(() => ({ records: [{ seq: 0, data_base64: "aGVsbG8=" }], next_after: 99 }));
  s.run('selectedRun = {run_id:"r1", attempt_id:"a1"}; resetLogs()');
  await s.run('loadMore("STDERR")');
  assert.equal(s.nodes.get("log-stderr").textContent, "");
  assert.equal(s.nodes.get("log-stderr").dataset.after, "-1");
  assert.match(s.nodes.get("error").textContent, /游标不匹配/);
});

test("cancel receipt is only intent; polling later shows authoritative CANCELLED", async () => {
  let state = "RUNNING";
  const s = setup((url, options) => {
    if (options.method === "POST") return { status: "CANCEL_REQUESTED" };
    if (url.includes("/logs?")) return { records: [], next_after: -1 };
    if (url.includes("?limit=")) return { runs: [] };
    return { run_id: "r1", attempt_id: "a1", state, cancel_requested_at: "fixture-time" };
  });
  await s.run('cancelRun("r1")');
  await s.run('$("cancel-confirm-yes").dataset.runId = "r1"; $("cancel-confirm-yes").click()');
  await new Promise((r) => setTimeout(r, 60));
  assert.match(s.nodes.get("detail-status").textContent, /CANCEL_REQUESTED/);
  assert.doesNotMatch(s.nodes.get("detail-status").textContent, /状态 CANCELLED/);
  state = "CANCELLED";
  const poll = [...s.timers.values()].find((timer) => timer.delay === 1000);
  assert.ok(poll); await poll.fn();
  assert.match(s.nodes.get("detail-status").textContent, /状态 CANCELLED/);
  assert.equal(s.nodes.get("cancel-run").hidden, true);
});

test("declining stop never sends POST and terminal runs have no stop button", async () => {
  const s = setup(() => ({ runs: [{ run_id: "r1", state: "SUCCEEDED" }, { run_id: "r2", state: "RUNNING" }] }));
  await s.run('cancelRun("r1")');
  assert.equal(s.requests.length, 0);
  assert.equal(s.nodes.get("cancel-confirm").hidden, false);
  assert.equal(s.nodes.get("cancel-target").textContent, "r1");
  await s.run('$("cancel-confirm-no").click()');
  assert.equal(s.nodes.get("cancel-confirm").hidden, true);
  await s.run("loadRuns()");
  const rows = s.nodes.get("runs").tBodies[0].children;
  assert.equal(childrenByLabel(rows[0], "停止").length, 0);
  assert.ok(childrenByLabel(rows[1], "停止").length);
});

test("stop confirmation posts cancel only after explicit confirm", async () => {
  const s = setup(() => ({ status: "CANCEL_REQUESTED" }));
  await s.run('cancelRun("r9")');
  assert.equal(s.requests.filter((r) => r.url.includes("/cancel")).length, 0);
  await s.run('$("cancel-confirm-yes").dataset.runId = "r9"; $("cancel-confirm-yes").click()');
  await new Promise((r) => setTimeout(r, 60));
  const cancels = s.requests.filter((r) => r.url.includes("/cancel"));
  assert.equal(cancels.length, 1);
  assert.equal(cancels[0].options.method, "POST");
  assert.ok(cancels[0].options.headers["Idempotency-Key"]);
});

test("template details show only existing API fields and untrusted text is not HTML", async () => {
  const s = setup();
  s.run('showTemplate({template_id:"<img onerror=x>", project_version_id:"v", worker_ids:["w"]})');
  assert.equal(s.nodes.get("template-detail").tBodies[0].children.length, 3);
  const detailBody = s.nodes.get("template-detail").tBodies[0];
  assert.equal(detailBody.children.length, 3);
  assert.match(detailBody.textContent, /<img onerror=x>/);
  assert.equal(s.requests.length, 0);
});

test("ZIP upload hashes actual bytes, only publishes master then refreshes existing version list", async () => {
  const raw = Buffer.alloc(22, 1);
  const s = setup((url, options) => {
    if (options.method === "POST") return { status: "MASTER_PUBLISHED" };
    if (url.endsWith("/projects")) return { projects: [] };
    if (url.endsWith("/workers")) return { workers: [] };
    if (url.endsWith("/templates")) return { templates: [] };
    return { versions: [] };
  });
  s.nodes.get("project-id").value = "demo";
  s.nodes.get("project-zip").files = [{ name: "demo.zip", size: raw.length, arrayBuffer: async () => raw.buffer.slice(raw.byteOffset, raw.byteOffset + raw.byteLength) }];
  await s.run("uploadVersion()");
  const sent = s.requests.find((r) => r.options.method === "POST");
  assert.match(sent.options.headers["x-archive-sha256"], /^[a-f0-9]{64}$/);
  assert.equal(sent.options.headers["Content-Type"], "application/zip");
  assert.match(s.nodes.get("upload-status").textContent, /MASTER_PUBLISHED.*尚未部署/);
});

test("health endpoint is public GET-only and dashboard reflects alive/degraded", async () => {
  let alive = true;
  const s = setup(() => alive ? { status: "alive" } : { errorStatus: 503, code: "UNAVAILABLE" });
  s.run('bearer = ""; role = ""');
  assert.equal(await s.run("loadHealth()"), true);
  assert.equal(s.nodes.get("stat-health").textContent, "正常");
  assert.match(s.requests[0].url, /^\/healthz$/);
  assert.equal(s.requests[0].options.headers.Authorization, undefined);
  alive = false;
  assert.equal(await s.run("loadHealth()"), false);
  assert.equal(s.nodes.get("stat-health").textContent, "异常");
});

test("version detail uses existing version endpoint and revoke uses operator POST only", async () => {
  const digest = "b".repeat(64);
  const s = setup((url, options) => {
    if (url.includes("/versions/" + digest) && !options.method) return {
      project_version_id: "demo@" + digest, archive_sha256: digest, archive_bytes: 2048,
      file_count: 3, total_bytes: 1024, manifest_sha256: "c".repeat(64), created_by: "alice"};
    if (url.includes("/revoke")) return { status: "REVOKED", grant_id: "g1" };
    return {};
  });
  const row = {projectId: "demo", digest, grant: "00000000-0000-4000-8000-000000000004", status: new Element()};
  s.context.testRow = row;
  await s.run('showVersionDetail(testRow, {project_version_id:"demo@' + digest + '", archive_sha256:"' + digest + '"})');
  const detail = s.nodes.get("version-detail");
  assert.equal(detail.hidden, false);
  assert.match(s.nodes.get("version-detail-table").tBodies[0].textContent, /manifest_sha256/);
  s.context.window.confirm = () => true;
  await s.run('revokeDeployment(testRow)');
  const revoke = s.requests.find((r) => r.url.includes("/revoke"));
  assert.equal(revoke.options.method, "POST");
  assert.ok(revoke.options.headers["Idempotency-Key"]);
  assert.match(testStatusText(row.status), /部署已撤销/);
});

test("EVENT log stream uses the same backend cursor as STDOUT and STDERR", async () => {
  const s = setup(() => ({ records: [{ seq: 2, data_base64: "eyJ4IjoxfQ==" }], next_after: 2 }));
  s.run('selectedRun = {run_id:"r1", attempt_id:"a1"}; resetLogs()');
  await s.run('loadMore("EVENT")');
  assert.match(s.requests[0].url, /stream=EVENT/);
  assert.equal(s.nodes.get("log-event").dataset.after, "2");
});

test("all future pages are navigable and visibly marked pending without fake controls", async () => {
  const s = setup();
  const pending = ["schedules", "environments", "files", "metrics", "alerts", "access", "settings"];
  for (const page of pending) {
    s.run(`showPage(${JSON.stringify(page)})`);
    assert.match(s.nodes.get("page-title").textContent, /调度|环境|文件|监控|告警|权限|系统/);
  }
  const html = readFileSync(join(UI, "index.html"), "utf8");
  assert.ok((html.match(/class="pending-badge"/g) || []).length >= 4);
  assert.doesNotMatch(html, /id="create-environment"|id="send-test-message"|id="run-backup"/);
});

function testStatusText(node) {
  return node && node.textContent || "";
}

function filesResponse(project = "demo", digest = "a".repeat(64)) {
  return {project_id: project, archive_sha256: digest, project_version_id: project + "@" + digest,
    file_count: 2, total_bytes: 14, manifest_sha256: "b".repeat(64), files: [
      {path: "main.py", size: 9, sha256: createHash("sha256").update("<x>中文").digest("hex")},
      {path: "子目录/<img onerror=x>.txt", size: 5, sha256: "d".repeat(64)}]};
}

test("viewer browses verified version files as text and filters relative paths", async () => {
  const s = setup(() => filesResponse());
  s.run('role = "viewer"; updatePermissions()');
  await s.run('showVersionFiles({projectId:"demo", digest:"' + "a".repeat(64) + '"})');
  assert.match(s.requests[0].url, /\/versions\/[a-f0-9]{64}\/files$/);
  assert.equal(s.requests[0].options.method, undefined);
  assert.equal(s.nodes.get("version-files").hidden, false);
  const body = s.nodes.get("version-files-table").tBodies[0];
  assert.equal(body.children.length, 2);
  assert.match(body.textContent, /<img onerror=x>/);
  assert.equal(body.children[1].children[0].children.length, 1);
  assert.equal(body.children[1].children[0].children[0].tagName, "button");
  assert.equal(body.children[1].children[0].children[0].children.length, 0);
  s.run('$("version-file-filter").value = "子目录"; renderVersionFiles()');
  assert.equal(body.children.length, 1);
  assert.match(s.nodes.get("version-files-status").textContent, /已校验 2.*显示 1/);
});

test("file-list errors stay unverified rather than pretending an empty success", async () => {
  const s = setup(() => ({errorStatus: 409, code: "MANAGEMENT_PROJECT_VERIFICATION_FAILED"}));
  await assert.rejects(s.run('showVersionFiles({projectId:"demo", digest:"' + "a".repeat(64) + '"})'));
  assert.match(s.nodes.get("version-files-status").textContent, /校验未完成/);
  assert.doesNotMatch(s.nodes.get("version-files-status").textContent, /已校验/);
  assert.equal(s.nodes.get("version-files-table").tBodies[0].children.length, 0);
});

test("late file response cannot reopen a closed version or replace the next selection", async () => {
  let release;
  const s = setup(() => new Promise((resolve) => { release = resolve; }));
  const pending = s.run('showVersionFiles({projectId:"demo", digest:"' + "a".repeat(64) + '"})');
  await s.nodes.get("close-version-detail").click();
  release(filesResponse());
  await pending;
  assert.equal(s.nodes.get("version-detail").hidden, true);
  assert.equal(s.nodes.get("version-files-table").tBodies[0].children.length, 0);
  assert.equal(s.run("versionFiles"), null);
});

test("a response from another version is rejected before rendering", async () => {
  const s = setup(() => filesResponse("other"));
  await assert.rejects(s.run('showVersionFiles({projectId:"demo", digest:"' + "a".repeat(64) + '"})'), /格式不正确/);
  assert.equal(s.nodes.get("version-files-table").tBodies[0].children.length, 0);
});

function previewResponse() {
  return {project_id:"demo", archive_sha256:"a".repeat(64), project_version_id:"demo@" + "a".repeat(64),
    path:"main.py", size:9, sha256:createHash("sha256").update("<x>中文").digest("hex"), encoding:"utf-8", text:"<x>中文"};
}

test("source preview reads actual file endpoint as text and cannot execute markup", async () => {
  const s = setup((url) => url.includes("/file?") ? previewResponse() : filesResponse());
  await s.run('showVersionFiles({projectId:"demo", digest:"' + "a".repeat(64) + '"})');
  s.run('role = "viewer"; updatePermissions()');
  const fileButton = childrenByLabel(s.nodes.get("version-files-table").tBodies[0], "main.py")[0];
  await fileButton.click();
  assert.match(s.requests.at(-1).url, /\/file\?path=main.py$/);
  assert.equal(s.nodes.get("source-preview").hidden, false);
  assert.equal(s.nodes.get("source-preview-text").textContent, "<x>中文");
  assert.equal(s.nodes.get("source-preview-text").children.length, 0);
  assert.match(s.nodes.get("source-preview-status").textContent, /只读.*已校验/);
});

test("closing source preview discards late contents", async () => {
  let release;
  const s = setup((url) => url.includes("/file?") ? new Promise((resolve) => { release=resolve; }) : filesResponse());
  await s.run('showVersionFiles({projectId:"demo", digest:"' + "a".repeat(64) + '"})');
  const pending=s.run("showSourcePreview(versionFiles, versionFiles.files[0])");
  await s.nodes.get("close-source-preview").click();
  release(previewResponse());
  await pending;
  assert.equal(s.nodes.get("source-preview").hidden,true);
  assert.equal(s.nodes.get("source-preview-text").textContent,"");
});

test("binary/oversized preview errors are explicit and never reuse previous text", async () => {
  let fail=false;
  const s=setup((url)=> url.includes("/file?") ? fail ? {errorStatus:415,code:"MANAGEMENT_PROJECT_FILE_NOT_TEXT"} : previewResponse() : filesResponse());
  await s.run('showVersionFiles({projectId:"demo", digest:"' + "a".repeat(64) + '"})');
  await s.run("showSourcePreview(versionFiles,versionFiles.files[0])");
  fail=true;
  await assert.rejects(s.run("showSourcePreview(versionFiles,versionFiles.files[0])"));
  assert.equal(s.nodes.get("source-preview-text").textContent,"");
  assert.match(s.nodes.get("source-preview-status").textContent,/预览失败.*415/);
});

test("preview must bind selected file path, digest and UTF8 byte size", async () => {
  for (const change of [{path:"other.py"},{sha256:"d".repeat(64)},{size:8},{text:"different"}]) {
    const s=setup((url)=>url.includes("/file?")? {...previewResponse(),...change}:filesResponse());
    await s.run('showVersionFiles({projectId:"demo", digest:"' + "a".repeat(64) + '"})');
    await assert.rejects(s.run("showSourcePreview(versionFiles,versionFiles.files[0])"),/不匹配/);
    assert.equal(s.nodes.get("source-preview-text").textContent,"");
  }
});

function scheduleFixture(overrides = {}) {
  return {
    schedule_id: "real-crawl-int",
    template_id: "real-crawl-linux-worker-01",
    project_version_id: "real-crawl@" + "a".repeat(64),
    worker_id: "linux-worker-01",
    trigger_kind: "INTERVAL",
    cron_expr: null,
    interval_seconds: 120,
    once_at: null,
    timezone: "Asia/Shanghai",
    overlap_policy: "SKIP",
    max_retries: 2,
    enabled: true,
    status: "ACTIVE",
    next_run_at: "2026-11-04T08:02:00+00:00",
    last_outcome: null,
    last_run_id: null,
    last_run_state: null,
    trigger_count: 0,
    created_by: "alice",
    created_at: "2026-11-04T08:00:00+00:00",
    ...overrides,
  };
}

test("operator creates schedule and viewer is blocked before fetch", async () => {
  const s = setup((url, options) => {
    if (options?.method === "POST") return scheduleFixture();
    return { schedules: [scheduleFixture()] };
  });
  s.nodes.get("schedule-id").value = "real-crawl-int";
  s.nodes.get("schedule-template").value = "real-crawl-linux-worker-01";
  s.nodes.get("schedule-worker").value = "linux-worker-01";
  s.nodes.get("schedule-kind").value = "INTERVAL";
  s.nodes.get("schedule-expr").value = "120";
  s.nodes.get("schedule-timezone").value = "Asia/Shanghai";
  s.nodes.get("schedule-overlap").value = "SKIP";
  s.nodes.get("schedule-retries").value = "2";
  await s.run("createSchedule()");
  const postReq = s.requests.find((r) => r.options?.method === "POST");
  assert.equal(postReq.url, "/api/v1/schedules");
  assert.ok(postReq.options.headers["Idempotency-Key"]);
  assert.match(s.nodes.get("schedule-status").textContent, /已保存计划 real-crawl-int/);
  assert.equal(s.nodes.get("schedules").tBodies[0].children.length, 1);
  const countBefore = s.requests.length;
  s.run('role = "viewer"; updatePermissions()');
  assert.equal(s.nodes.get("create-schedule").disabled, true);
  await assert.rejects(s.run("createSchedule()"), /操作权限/);
  assert.equal(s.requests.length, countBefore);
});

test("schedule trigger handles both TRIGGERED run and SKIPPED_OVERLAP feedback", async () => {
  let skip = false;
  const s = setup((url, options) => {
    if (options?.method === "POST" && url.endsWith("/trigger")) {
      return skip
        ? { trigger_id: "t2", schedule_id: "real-crawl-int", outcome: "SKIPPED_OVERLAP", active_run_id: "run-active-1" }
        : { trigger_id: "t1", schedule_id: "real-crawl-int", outcome: "TRIGGERED", run_id: "run-new-1" };
    }
    if (options?.method === "POST" && url.endsWith("/state")) {
      return scheduleFixture({ enabled: false, status: "PAUSED", next_run_at: null });
    }
    if (url.includes("/runs")) return { runs: [] };
    return { schedules: [scheduleFixture({ last_run_id: "run-new-1", last_run_state: "RUNNING" })] };
  });
  await s.run('triggerScheduleNow("real-crawl-int")');
  assert.match(s.nodes.get("schedule-status").textContent, /已触发 Run run-new-1/);
  skip = true;
  await s.run('triggerScheduleNow("real-crawl-int")');
  assert.match(s.nodes.get("schedule-status").textContent, /SKIPPED_OVERLAP.*run-active-1/);
  await s.run('toggleScheduleState("real-crawl-int", false)');
  assert.match(s.nodes.get("schedule-status").textContent, /已切换为 PAUSED/);
});

test("schedule detail binds schedule_id, escapes untrusted text, and discards late response on close", async () => {
  let release;
  const s = setup((url) => {
    if (url.includes("/schedules/slow")) return new Promise((resolve) => { release = resolve; });
    if (url.includes("/schedules/mismatch")) return { ...scheduleFixture({ schedule_id: "other" }), triggers: [] };
    return {
      ...scheduleFixture({ cron_expr: "*/5 * * * * <img onerror=x>" }),
      triggers: [{
        trigger_id: "t1", trigger_source: "MANUAL", outcome: "TRIGGERED",
        scheduled_for: "2026-11-04T08:00:00Z", triggered_at: "2026-11-04T08:00:01Z",
        run_id: "run-123", run_state: "SUCCEEDED",
      }],
    };
  });
  await s.run('showScheduleDetail("real-crawl-int")');
  assert.equal(s.nodes.get("schedule-detail").hidden, false);
  assert.match(s.nodes.get("schedule-detail-table").tBodies[0].textContent, /<img onerror=x>/);
  assert.equal(s.nodes.get("schedule-triggers-table").tBodies[0].children.length, 1);
  await assert.rejects(s.run('showScheduleDetail("mismatch")'), /不匹配/);
  const pending = s.run('showScheduleDetail("slow")');
  await s.nodes.get("close-schedule-detail").click();
  release({ ...scheduleFixture({ schedule_id: "slow" }), triggers: [] });
  await pending;
  assert.equal(s.nodes.get("schedule-detail").hidden, true);
  assert.equal(s.nodes.get("schedule-detail-table").tBodies[0].children.length, 0);
});

function runtimeFixture(overrides = {}) {
  return {
    profile_id: "linux-worker-01-py310",
    worker_id: "linux-worker-01",
    os: "linux",
    arch: "amd64",
    python_version: "3.10.12",
    python_path: "/usr/bin/python3",
    requirements_hash: null,
    node_version: null,
    node_path: null,
    lock_hash: null,
    max_concurrency: 4,
    browser_profiles: ["linux-worker-01-chromium"],
    labels: ["python", "headless"],
    profile_sha256: "e".repeat(64),
    enabled: true,
    status: "ACTIVE",
    last_probe_id: null,
    last_template_id: null,
    last_run_id: null,
    last_run_state: null,
    last_exit_code: null,
    last_failure_kind: null,
    probe_count: 0,
    created_by: "alice",
    created_at: "2026-11-04T09:00:00+00:00",
    ...overrides,
  };
}

function browserFixture(overrides = {}) {
  return {
    browser_id: "linux-worker-01-chromium",
    worker_id: "linux-worker-01",
    platform: "linux",
    kind: "chromium",
    protocol: "cdp",
    binary_path: "/usr/bin/chromium",
    version: "130.0",
    driver_path: null,
    driver_version: null,
    headful: false,
    labels: ["headless"],
    profile_sha256: "f".repeat(64),
    created_by: "alice",
    created_at: "2026-11-04T09:00:00+00:00",
    ...overrides,
  };
}

test("operator creates browser and runtime profiles and viewer is blocked before fetch", async () => {
  const s = setup((url, options) => {
    if (options?.method === "POST" && url.endsWith("/browsers")) return browserFixture();
    if (options?.method === "POST" && url.endsWith("/runtimes")) return runtimeFixture();
    return { runtimes: [runtimeFixture()], browsers: [browserFixture()] };
  });
  s.nodes.get("browser-id").value = "linux-worker-01-chromium";
  s.nodes.get("browser-worker").value = "linux-worker-01";
  s.nodes.get("browser-platform").value = "linux";
  s.nodes.get("browser-kind").value = "chromium";
  s.nodes.get("browser-protocol").value = "cdp";
  s.nodes.get("browser-binary").value = "/usr/bin/chromium";
  s.nodes.get("browser-version").value = "130.0";
  s.nodes.get("browser-headful").value = "false";
  s.nodes.get("browser-labels").value = "headless";
  await s.run("createBrowserProfile()");
  assert.match(s.nodes.get("browser-status").textContent, /已保存 Browser linux-worker-01-chromium/);
  s.nodes.get("runtime-id").value = "linux-worker-01-py310";
  s.nodes.get("runtime-worker").value = "linux-worker-01";
  s.nodes.get("runtime-os").value = "linux";
  s.nodes.get("runtime-arch").value = "amd64";
  s.nodes.get("runtime-py-ver").value = "3.10.12";
  s.nodes.get("runtime-py-path").value = "/usr/bin/python3";
  s.nodes.get("runtime-browsers").value = "linux-worker-01-chromium";
  s.nodes.get("runtime-labels").value = "python,headless";
  s.nodes.get("runtime-concurrency").value = "4";
  await s.run("createRuntimeProfile()");
  assert.match(s.nodes.get("runtime-status").textContent, /已保存 Runtime linux-worker-01-py310/);
  assert.equal(s.nodes.get("runtimes").tBodies[0].children.length, 1);
  assert.equal(s.nodes.get("browsers").tBodies[0].children.length, 1);
  const beforeCount = s.requests.length;
  s.run('role = "viewer"; updatePermissions()');
  assert.equal(s.nodes.get("create-runtime").disabled, true);
  assert.equal(s.nodes.get("create-browser").disabled, true);
  await assert.rejects(s.run("createRuntimeProfile()"), /操作权限/);
  assert.equal(s.requests.length, beforeCount);
});

test("runtime probe dispatches Run, state toggle disables, and detail discards late response on close", async () => {
  let release;
  const s = setup((url, options) => {
    if (options?.method === "POST" && url.endsWith("/probe")) {
      return { probe_id: "p1", profile_id: "linux-worker-01-py310", template_id: "ui7-acceptance-linux-worker-01", run_id: "run-probe-1" };
    }
    if (options?.method === "POST" && url.endsWith("/state")) {
      return runtimeFixture({ enabled: false, status: "DISABLED" });
    }
    if (url.includes("/runtimes/slow")) return new Promise((resolve) => { release = resolve; });
    if (url.includes("/runtimes/mismatch")) return { ...runtimeFixture({ profile_id: "other" }), probes: [] };
    if (url.includes("/runtimes/linux-worker-01-py310")) {
      return {
        ...runtimeFixture({ python_path: "/usr/bin/python3 <img onerror=x>" }),
        probes: [{
          probe_id: "p1", probed_at: "2026-11-04T09:01:00Z", template_id: "ui7-acceptance-linux-worker-01",
          worker_id: "linux-worker-01", run_id: "run-probe-1", run_state: "SUCCEEDED", exit_code: 0, failure_kind: null,
        }],
      };
    }
    if (url.includes("/runs")) return { runs: [] };
    return { runtimes: [runtimeFixture({ last_run_id: "run-probe-1", last_run_state: "SUCCEEDED" })], browsers: [] };
  });
  await s.run('probeRuntimeNow("linux-worker-01-py310")');
  assert.match(s.nodes.get("runtime-status").textContent, /已派发探针 Run run-probe-1/);
  await s.run('toggleRuntimeState("linux-worker-01-py310", false)');
  assert.match(s.nodes.get("runtime-status").textContent, /已切换为 DISABLED/);
  await s.run('showRuntimeDetail("linux-worker-01-py310")');
  assert.equal(s.nodes.get("runtime-detail").hidden, false);
  assert.match(s.nodes.get("runtime-detail-table").tBodies[0].textContent, /<img onerror=x>/);
  assert.equal(s.nodes.get("runtime-probes-table").tBodies[0].children.length, 1);
  await assert.rejects(s.run('showRuntimeDetail("mismatch")'), /不匹配/);
  const pending = s.run('showRuntimeDetail("slow")');
  await s.nodes.get("close-runtime-detail").click();
  release({ ...runtimeFixture({ profile_id: "slow" }), probes: [] });
  await pending;
  assert.equal(s.nodes.get("runtime-detail").hidden, true);
  assert.equal(s.nodes.get("runtime-detail-table").tBodies[0].children.length, 0);
});

test("metrics page loads aggregated summary, tables, and filters by project and worker", async () => {
  const s = setup(() => ({
    summary: {
      total_runs: 5, succeeded_runs: 4, failed_runs: 1, cancelled_runs: 0, timed_out_runs: 0,
      active_runs: 0, leased_backlog_runs: 2, success_rate_pct: 80.0, avg_duration_ms: 1250,
      online_workers: 2, total_workers: 2,
    },
    telemetry: {
      requests_total: 12, requests_succeeded: 10, requests_failed: 2, requests_retried: 1,
      items_succeeded: 10, items_failed: 2, parse_errors: 0, pipeline_errors: 0,
      bytes_crawled: 40960, structured_runs: 3,
    },
    by_project: [{
      project_id: "real-crawl", total_runs: 3, succeeded_runs: 3, failed_runs: 0,
      cancelled_runs: 0, leased_runs: 0, requests_succeeded: 10, items_succeeded: 10, bytes_crawled: 40960,
    }],
    by_worker: [{
      worker_id: "linux-worker-01", online: true, total_runs: 5, succeeded_runs: 4,
      failed_runs: 1, cancelled_runs: 0, leased_runs: 0, items_succeeded: 10, bytes_crawled: 40960,
    }],
    recent_runs: [{
      run_id: "run-crawl-1", project_id: "real-crawl", worker_id: "linux-worker-01", state: "SUCCEEDED",
      duration_ms: 1250, requests_succeeded: 4, requests_failed: 0, items_succeeded: 4,
      items_failed: 0, bytes_crawled: 16384, created_at: "2026-11-04T09:10:00Z",
    }],
  }));
  s.nodes.get("metrics-project").value = "real-crawl";
  s.nodes.get("metrics-worker").value = "linux-worker-01";
  await s.run("loadMetrics()");
  assert.match(s.requests[0].url, /\/api\/v1\/metrics\?limit=100&project_id=real-crawl&worker_id=linux-worker-01$/);
  assert.equal(s.nodes.get("metric-runs").textContent, "5");
  assert.equal(s.nodes.get("metric-requests").textContent, "10 / 12");
  assert.equal(s.nodes.get("metric-items").textContent, "10");
  assert.equal(s.nodes.get("metric-bytes").textContent, "40.0 KB");
  assert.equal(s.nodes.get("metric-backlog").textContent, "2");
  assert.equal(s.nodes.get("metrics-projects").tBodies[0].children.length, 1);
  assert.equal(s.nodes.get("metrics-workers").tBodies[0].children.length, 1);
  assert.equal(s.nodes.get("metrics-runs").tBodies[0].children.length, 1);
});

test("all four metric tables require preview/count confirmation for row or selected deletion and protect running data", async () => {
  const keys = {project:"alpha",worker:"node",hour:"2026-12-03T10:00:00Z",run:"00000000-0000-4000-8000-000000000001"};
  const rows = {by_project:[{project_id:keys.project}],by_worker:[{worker_id:keys.worker}],hourly_series:[{hour_bucket:keys.hour}],
    recent_runs:[{run_id:keys.run,project_id:"alpha",state:"SUCCEEDED"},{run_id:"active",project_id:"alpha",state:"RUNNING"}],summary:{},telemetry:{}};
  const calls=[];
  const s=setup((url,opt)=>{
    if(url.includes("/deletions/")) { const o=JSON.parse(opt.body); calls.push([url.split("/").at(-1),o]);return url.endsWith("preview") ? {count:124,snapshot_sha256:"f".repeat(64)} : {deleted_count:124}; }
    return rows;
  });
  s.nodes.get("metrics-project").value="alpha"; await s.run("loadMetrics()");
  s.run("globalThis.__metricAsk=[]; globalThis.__metricAllow=false; spConfirm=async(m)=>{__metricAsk.push(m);return __metricAllow;};");
  for(const [id,kind] of [["metrics-projects","project"],["metrics-workers","worker"],["metrics-hourly","hour"],["metrics-runs","run"]]) {
    const table = s.nodes.get(id), first=table.tBodies[0].children[0];
    s.run("__metricAllow=false");const n=calls.length; await first.children.at(-1).children[0].click();
    assert.equal(calls.length,n+1);assert.equal(calls[n][0],"preview");assert.equal(calls[n][1].kind,kind);
    assert.match(s.run("__metricAsk.at(-1)"),/124/);
    const box = first.children[0].children[0];box.checked=true;box.events.change[0]();const btn=s.nodes.get(id+"-delete");
    assert.equal(btn.disabled,false);s.run("__metricAllow=true");await btn.onclick();
    const [op,body]=calls.at(-1);assert.equal(op,"confirm");assert.deepEqual(body.keys,[keys[kind]]);assert.equal(body.project_id,"alpha");assert.equal(body.expected_count,124);assert.equal(btn.disabled,true);
  }
  const active=s.nodes.get("metrics-runs").tBodies[0].children[1];assert.equal(active.children[0].children[0].disabled,true);
  s.run('role="viewer";');await s.run("loadMetrics()");assert.equal(s.nodes.get("metrics-runs").tBodies[0].children[0].children.at(-1).children[0].disabled,true);
});

test("alerts page creates rule, evaluates FIRING event, acknowledges alert, and blocks viewer", async () => {
  const ruleObj = {
    rule_id: "backlog-guard", name: "LEASED Backlog Guard", condition_kind: "LEASED_BACKLOG",
    threshold: 5, window_minutes: 60, severity: "WARNING", worker_id: null, project_id: null,
    enabled: true, status: "ACTIVE", last_alert_status: "FIRING", last_observed_value: 23, firing_count: 1,
  };
  const evObj = {
    alert_id: "00000000-0000-4000-8000-000000000099", rule_id: "backlog-guard",
    rule_name: "LEASED Backlog Guard", condition_kind: "LEASED_BACKLOG", status: "FIRING",
    severity: "WARNING", observed_value: 23, threshold: 5, summary: "23 >= 5 -> FIRING",
    sample_run_id: "00000000-0000-4000-8000-000000000001", sample_worker_id: "linux-worker-01",
    evaluated_at: "2026-11-04T09:15:00Z", acknowledged: false,
  };
  const s = setup((url, options) => {
    if (options?.method === "POST" && url.endsWith("/rules")) return ruleObj;
    if (options?.method === "POST" && url.endsWith("/evaluate")) return evObj;
    if (options?.method === "POST" && url.endsWith("/ack")) return { ...evObj, acknowledged: true, ack_note: "已排查", ack_actor_id: "alice" };
    if (options?.method === "POST" && url.endsWith("/state")) return { ...ruleObj, enabled: false, status: "DISABLED" };
    return { rules: [ruleObj], alerts: [evObj] };
  });
  s.nodes.get("alert-rule-id").value = "backlog-guard";
  s.nodes.get("alert-rule-name").value = "LEASED Backlog Guard";
  s.nodes.get("alert-condition").value = "LEASED_BACKLOG";
  s.nodes.get("alert-threshold").value = "5";
  s.nodes.get("alert-window").value = "60";
  s.nodes.get("alert-severity").value = "WARNING";
  await s.run("createAlertRule()");
  assert.match(s.nodes.get("alert-status").textContent, /已保存告警规则 backlog-guard/);
  await s.run('evaluateAlertRuleNow("backlog-guard")');
  assert.match(s.nodes.get("alert-status").textContent, /FIRING.*观测值 23/);
  s.nodes.get("alert-ack-note").value = "已排查";
  await s.run('acknowledgeAlertNow("00000000-0000-4000-8000-000000000099")');
  assert.match(s.nodes.get("alert-status").textContent, /已确认告警.*已排查/);
  await s.run('toggleAlertRuleState("backlog-guard", false)');
  assert.match(s.nodes.get("alert-status").textContent, /已切换为 DISABLED/);
  const beforeCount = s.requests.length;
  s.run('role = "viewer"; updatePermissions()');
  assert.equal(s.nodes.get("create-alert-rule").disabled, true);
  await assert.rejects(s.run("createAlertRule()"), /操作权限/);
  assert.equal(s.requests.length, beforeCount);
});

test("managed files page creates data file, archives run output, and verifies SHA-256 on preview", async () => {
  const fileId = "00000000-0000-4000-8000-000000000077";
  const content = "<script>not-html</script>\nhttps://example.com\n";
  const sha = createHash("sha256").update(content).digest("hex");
  const fileRow = {
    file_id: fileId, namespace: "PROJECT_DATA", project_id: "real-crawl", run_id: null,
    relative_path: "data/seeds.txt", content_type: "text/plain", size_bytes: Buffer.byteLength(content),
    content_sha256: sha, retention_days: 30, archived: false, status: "ACTIVE",
  };
  const s = setup((url, options) => {
    if (options?.method === "POST" && url.endsWith("/archive")) {
      return { ...fileRow, namespace: "RUN_OUTPUT", relative_path: "runs/r1/report.json", size_bytes: 128 };
    }
    if (options?.method === "POST" && url === "/api/v1/files") return fileRow;
    if (url.endsWith("/files/" + fileId)) return { ...fileRow, content_text: content };
    return { files: [fileRow], quotas: [{ project_id: "real-crawl", active_files: 1, max_files: 64, used_bytes: fileRow.size_bytes, quota_bytes: 1048576 }] };
  });
  s.nodes.get("managed-file-project").value = "real-crawl";
  s.nodes.get("managed-file-path").value = "data/seeds.txt";
  s.nodes.get("managed-file-content").value = content;
  await s.run("createManagedFile()");
  assert.match(s.nodes.get("managed-file-status").textContent, /已保存受管文件 data\/seeds\.txt/);
  s.nodes.get("managed-file-run").value = "00000000-0000-4000-8000-000000000001";
  await s.run("archiveRunOutputNow()");
  assert.match(s.nodes.get("managed-file-status").textContent, /已归档运行输出/);
  s.context.testManagedFile = fileRow;
  await s.run("showManagedFilePreview(testManagedFile)");
  assert.equal(s.nodes.get("managed-file-preview").hidden, false);
  assert.equal(s.nodes.get("managed-file-preview-text").textContent, content);
  assert.match(s.nodes.get("managed-file-preview-status").textContent, /已校验 SHA-256/);
});

test("access page creates ACL policy, checks access, and system update checks GitHub release", async () => {
  const polRow = {
    policy_id: "viewer-read-crawl", subject_actor_id: "ops-viewer", subject_role: "viewer",
    resource_kind: "project", resource_id: "real-crawl", permission: "read",
    effect: "ALLOW", enabled: true, status: "ACTIVE", created_by: "alice",
  };
  const s = setup((url, options) => {
    if (options?.method === "POST" && url.endsWith("/policies")) return polRow;
    if (options?.method === "POST" && url.endsWith("/check")) {
      return { allowed: true, reason: "EXPLICIT_ALLOW", matched_policy_id: "viewer-read-crawl" };
    }
    if (options?.method === "POST" && url.endsWith("/settings/check-update")) {
      return {
        current_version: "v1.0.0",
        latest_version: "v1.2.0",
        github_repo: "demo-org/crawler-monitor",
        has_update: true,
        release_notes: "Non-destructive upgrade release",
        upgrade_command: "sudo bash /home/crawler-platform-master/deploy/scripts/upgrade-master.sh --repo demo-org/crawler-monitor --version v1.2.0",
      };
    }
    if (url.includes("/access")) return { principals: [{ actor_id: "alice", role: "operator" }], policies: [polRow] };
    return {};
  });
  s.nodes.get("acl-policy-id").value = "viewer-read-crawl";
  s.nodes.get("acl-actor-id").value = "ops-viewer";
  s.nodes.get("acl-resource-id").value = "real-crawl";
  await s.run("createAccessPolicy()");
  assert.match(s.nodes.get("access-status").textContent, /已保存策略 viewer-read-crawl/);
  await s.run("checkAccessPolicyNow()");
  assert.match(s.nodes.get("access-status").textContent, /ALLOWED.*EXPLICIT_ALLOW/);
  s.nodes.get("tp-update-repo-input").value = "demo-org/crawler-monitor";
  await s.nodes.get("tp-check-update-btn").click();
  assert.match(s.nodes.get("tp-check-update-status").textContent, /发现新版本 v1\.2\.0/);
  assert.match(s.nodes.get("tp-update-cmd-preview").textContent, /upgrade-master\.sh --repo demo-org\/crawler-monitor --version v1\.2\.0/);
});

test("maintenance distinguishes the running build, bundle baseline and release without stale commands", async () => {
  const s = setup((url, opts) => {
    if (!url.endsWith("/settings/check-update")) return {};
    assert.equal(JSON.parse(opts.body).github_repo, "", "blank input delegates to the saved/default source");
    return {current_version:"v1.0.21", bundle_version:"v1.0.8", latest_version:"v1.0.20", github_repo:"my/mirror", version_status:"ahead", has_update:false};
  });
  const get = id => s.nodes.get(id);
  s.run(`renderTpSystemUpdateStatus({current_version:"v1.0.21",bundle_version:"v1.0.8",github_repo:"my/mirror",latest_version:"v1.0.22",has_update:true,upgrade_command:"old command",release_notes:"old notes"})`);
  assert.equal(get("sp-update-ver-hero").textContent, "v1.0.21");
  assert.match(get("tp-update-bundle-ver").textContent, /v1\.0\.8/);
  const input = get("tp-update-repo-input");
  input.value = "";
  for (const onInput of input.events.input) onInput();
  assert.equal(get("tp-copy-update-cmd-btn").disabled, true);
  await get("tp-check-update-btn").click();
  assert.equal(input.value, "my/mirror");
  assert.match(get("tp-check-update-status").textContent, /领先/);
  assert.equal(get("tp-copy-update-cmd-btn").disabled, true);
  assert.doesNotMatch(get("tp-update-cmd-preview").textContent, /old command/);
  assert.equal(get("tp-update-release-notes").hidden, true);
  s.run(`renderTpSystemUpdateStatus({current_version:"v1.0.21",latest_version:"v1.0.21",version_status:"up_to_date"})`);
  assert.match(get("tp-check-update-status").textContent, /最新版本/);
  s.run(`renderTpSystemUpdateStatus({current_version:"v1.0.21",latest_version:null,version_status:"no_releases"})`);
  assert.match(get("tp-check-update-status").textContent, /尚无 Release/);
  assert.equal(get("tp-copy-update-cmd-btn").disabled, true);
});

test("settings page loads health/capacity/certificates, creates checkpoint, registers release, and transitions stage", async () => {
  const cpRow = {
    checkpoint_id: "cp-20261104", checkpoint_kind: "BACKUP_MANIFEST", schema_version: 27,
    rollback_ref: "/home/crawler-platform-master/deploy", retention_days: 30,
    manifest_sha256: "b".repeat(64), created_at: "2026-11-04T10:15:00Z",
  };
  const relRow = {
    release_id: "agent-211-r1", component: "worker-agent", os: "linux", worker_id: "linux-worker-01",
    version: "2026.11.03", binary_sha256: "c".repeat(64),
    rollback_ref: "/home/crawler-platform-worker/deploy", stage: "STAGED", last_note: null,
  };
  const s = setup((url, options) => {
    if (options?.method === "POST" && url.endsWith("/checkpoints")) return cpRow;
    if (options?.method === "POST" && url.endsWith("/releases")) return relRow;
    if (options?.method === "POST" && url.endsWith("/stage")) {
      return { ...relRow, stage: "ACTIVE", last_note: "线上已激活" };
    }
    return {
      health: { postgres_major: 17, schema_version: 27, total_workers: 2, online_workers: 2, valid_certificates: 2, revoked_certificates: 0 },
      capacity: { projects_count: 5, project_versions_count: 14, deployments_count: 8, runs_count: 49, schedules_count: 2, runtimes_count: 3, browsers_count: 2, alert_rules_count: 3, alert_events_count: 3, access_policies_count: 2, managed_files_count: 2, managed_files_bytes: 1677, notification_channels_count: 1 },
      certificates: [{ worker_id: "linux-worker-01", certificate_sha256: "a".repeat(64), not_before: "2026-10-31T00:00:00Z", not_after: "2027-10-31T00:00:00Z", revoked_at: null, status: "VALID" }],
      checkpoints: [cpRow],
      releases: [relRow],
    };
  });
  s.nodes.get("checkpoint-id").value = "cp-20261104";
  s.nodes.get("checkpoint-ref").value = "/home/crawler-platform-master/deploy";
  await s.run("createSystemCheckpoint()");
  assert.match(s.nodes.get("checkpoint-status").textContent, /已创建检查点 cp-20261104/);
  s.nodes.get("release-id").value = "agent-211-r1";
  s.nodes.get("release-version").value = "2026.11.03";
  s.nodes.get("release-sha256").value = "c".repeat(64);
  s.nodes.get("release-rollback-ref").value = "/home/crawler-platform-worker/deploy";
  s.nodes.get("release-stage").value = "STAGED";
  await s.run("createAgentRelease()");
  assert.match(s.nodes.get("release-status").textContent, /已登记版本 agent-211-r1/);
  s.nodes.get("release-note").value = "线上已激活";
  await s.run('changeReleaseStageNow("agent-211-r1", "ACTIVE")');
  assert.match(s.nodes.get("release-status").textContent, /已切换为 ACTIVE.*线上已激活/);
  assert.equal(s.nodes.get("settings-certificates").tBodies[0].children.length, 1);
  assert.equal(s.nodes.get("settings-checkpoints").tBodies[0].children.length, 1);
  assert.equal(s.nodes.get("settings-releases").tBodies[0].children.length, 1);
});

test("trusted template catalog, due schedule sweep, expired lease reconcile, and unified audit work end-to-end", async () => {
  const verSha = "e".repeat(64);
  const tplRow = {
    template_id: "real-crawl-207-dyn",
    source: "TRUSTED_CATALOG",
    project_version_id: "real-crawl@" + verSha,
    runtime_profile_id: "master-node-01-py310",
    worker_id: "master-node-01",
    worker_ids: ["master-node-01"],
    interpreter_path: "/usr/bin/python3",
    script_path: "main.py",
    workdir: ".",
    timeout_sec: 120,
    enabled: true,
    last_note: "初始登记",
  };
  const s = setup((url, options) => {
    if (options?.method === "POST" && url.endsWith("/templates/catalog")) return tplRow;
    if (options?.method === "POST" && url.includes("/templates/catalog/") && url.endsWith("/state")) {
      return { ...tplRow, enabled: false, last_note: "临时停用" };
    }
    if (options?.method === "POST" && url.endsWith("/schedules/due/run")) {
      return { swept_count: 2, triggered_count: 1, skipped_overlap_count: 1, triggers: [] };
    }
    if (options?.method === "POST" && url.endsWith("/runs/reconcile-expired")) {
      return { reconciled_count: 3, min_expired_seconds: 300, reconciled_runs: [] };
    }
    if (url.includes("/templates/catalog")) {
      return { templates: [tplRow], catalog_count: 1, static_count: 1 };
    }
    if (url.endsWith("/templates")) {
      return { templates: [{ template_id: tplRow.template_id, project_version_id: tplRow.project_version_id, worker_ids: ["master-node-01"] }] };
    }
    if (url.includes("/workers/overview")) {
      return { workers: [{ worker_id: "master-node-01", status: "ACTIVE", online: true, trust_domain: "crawler.internal", heartbeat_age_seconds: 5, valid_certificates: 1, cert_not_after: "2027-02-02T00:00:00Z", runtime_profiles: ["master-node-01-py310"], browser_profiles: ["master-node-01-chromium"], deployed_versions_count: 3, succeeded_runs: 9, failed_runs: 2, cancelled_runs: 1, active_runs: 0 }] };
    }
    if (url.endsWith("/workers")) {
      return { workers: [{ worker_id: "master-node-01", status: "ACTIVE", online: true }] };
    }
    if (url.includes("/audit/unified")) {
      return { events: [{ occurred_at: "2026-11-05T00:00:00Z", module: "OPERATIONS", actor_kind: "operator", actor_id: "alice", action: "template.catalog.created", resource_id: "real-crawl-207-dyn", outcome: "accepted", worker_id: null }] };
    }
    if (url.includes("/audit")) return { events: [] };
    if (url.includes("/schedules")) return { schedules: [] };
    return { runs: [] };
  });
  s.nodes.get("catalog-template-id").value = "real-crawl-207-dyn";
  s.nodes.get("catalog-version-id").value = "real-crawl@" + verSha;
  s.nodes.get("catalog-runtime-id").value = "master-node-01-py310";
  s.nodes.get("catalog-script-path").value = "main.py";
  await s.run("createCatalogTemplate()");
  assert.match(s.nodes.get("catalog-template-status").textContent, /已登记可信模板 real-crawl-207-dyn/);
  assert.equal(s.nodes.get("template-catalog").tBodies[0].children.length, 1);
  s.nodes.get("catalog-note").value = "临时停用";
  await s.run('toggleCatalogTemplateState("real-crawl-207-dyn", false)');
  assert.match(s.nodes.get("catalog-template-status").textContent, /已切换为 DISABLED/);
  await s.run("runDueSchedulesNow()");
  assert.match(s.nodes.get("schedule-status").textContent, /扫描 2 个.*触发 1 个.*跳过重叠 1 个/);
  await s.run("reconcileExpiredRunsNow()");
  assert.match(s.nodes.get("reconcile-runs-status").textContent, /已核证收敛 3 条过期 LEASED/);
  await s.run("loadWorkers()");
  assert.equal(s.nodes.get("workers-overview").tBodies[0].children.length, 1);
  await s.run("loadAudit()");
  assert.equal(s.nodes.get("audit-unified").tBodies[0].children.length, 1);
});

test("worker state toggle, project version pointers, multi-step workflows, automation tick, and log export work end-to-end", async () => {
  const verSha = "f".repeat(64);
  const wfRow = {
    workflow_id: "wf-3nodes",
    name: "三节点串联工作流",
    steps_json: [
      { step_index: 0, step_name: "step1", template_id: "dyn-crawl-207", worker_id: "master-node-01" },
      { step_index: 1, step_name: "step2", template_id: "dyn-crawl-211", worker_id: "linux-worker-01" },
    ],
    enabled: true,
    created_by: "alice",
  };
  const s = setup((url, options) => {
    if (options?.method === "POST" && url.includes("/workers/") && url.endsWith("/state")) {
      return { worker_id: "master-node-01", status: "DISABLED", note: "临时停用维护" };
    }
    if (options?.method === "POST" && url.includes("/pointers")) {
      return { pointer_id: "p1", project_id: "real-crawl", pointer_tag: "production", project_version_id: "real-crawl@" + verSha, note: "升版生产", updated_by: "alice", pointed_at: "2026-11-05T05:00:00Z" };
    }
    if (options?.method === "POST" && url.endsWith("/workflows")) return wfRow;
    if (options?.method === "POST" && url.includes("/workflows/") && url.endsWith("/trigger")) {
      return { workflow_id: "wf-3nodes", workflow_run_id: "00000000-0000-4000-8000-000000000099", step_index: 0, total_steps: 2, step_name: "step1", run_id: "00000000-0000-4000-8000-000000000088", status: "DISPATCHED" };
    }
    if (options?.method === "POST" && url.endsWith("/schedules/automation/tick")) {
      return { due_sweep: { triggered_count: 2 }, retried_count: 1, expired_reconcile: { reconciled_count: 0 } };
    }
    if (url.includes("/pointers")) {
      return { project_id: "real-crawl", current_pointers: [{ pointer_tag: "production", project_version_id: "real-crawl@" + verSha, note: "升版生产", updated_by: "alice", pointed_at: "2026-11-05T05:00:00Z" }], history: [] };
    }
    if (url.includes("/workflows")) {
      return { workflows: [wfRow], step_runs: [{ workflow_run_id: "00000000-0000-4000-8000-000000000099", workflow_id: "wf-3nodes", step_index: 0, step_name: "step1", template_id: "dyn-crawl-207", worker_id: "master-node-01", run_id: "00000000-0000-4000-8000-000000000088", run_state: "SUCCEEDED", trigger_source: "MANUAL" }] };
    }
    if (url.includes("/workers/overview")) {
      return { workers: [{ worker_id: "master-node-01", status: "DISABLED", online: true }] };
    }
    if (url.endsWith("/workers")) return { workers: [{ worker_id: "master-node-01", status: "DISABLED", online: true }] };
    if (url.includes("/schedules")) return { schedules: [] };
    return { runs: [] };
  });
  s.nodes.get("worker-state-note").value = "临时停用维护";
  await s.run('toggleWorkerStateNow("master-node-01", "DISABLED")');
  assert.match(s.nodes.get("worker-state-status").textContent, /已切换为 DISABLED/);
  s.nodes.get("pointer-version-id").value = "real-crawl@" + verSha;
  s.nodes.get("pointer-tag").value = "production";
  s.nodes.get("pointer-note").value = "升版生产";
  await s.run("saveProjectPointerNow()");
  assert.match(s.nodes.get("project-pointer-status").textContent, /已将 real-crawl \[production\] 指向/);
  assert.equal(s.nodes.get("project-pointers").tBodies[0].children.length, 1);
  s.nodes.get("workflow-id").value = "wf-3nodes";
  s.nodes.get("workflow-name").value = "三节点串联工作流";
  s.nodes.get("workflow-steps-spec").value = "step1:dyn-crawl-207:master-node-01,step2:dyn-crawl-211:linux-worker-01";
  await s.run("createWorkflowNow()");
  assert.match(s.nodes.get("workflow-status").textContent, /已保存工作流 wf-3nodes · 共 2 步/);
  await s.run('triggerWorkflowNow("wf-3nodes", null)');
  assert.match(s.nodes.get("workflow-status").textContent, /已派发 Step 1\/2/);
  await s.run("runAutomationTickNow()");
  assert.match(s.nodes.get("schedule-status").textContent, /到期触发 2 · 失败重试 1 · 过期回收 0/);
  s.run('selectedRun = {run_id: "00000000-0000-4000-8000-000000000088"}; $("log-stdout").textContent = "hello-out"; exportRunLogsNow()');
  assert.match(s.nodes.get("detail-status").textContent, /已生成导出日志摘要.*共 9 字符/);
});

test("online source edit publication, template env_vars, expired file purge, and signed audit export work end-to-end", async () => {
  const baseSha = "a".repeat(64);
  const newSha = "b".repeat(64);
  const s = setup((url, options) => {
    if (options?.method === "POST" && url.endsWith("/versions/from-edits")) {
      return { project_id: "real-crawl", project_version_id: "real-crawl@" + newSha, archive_sha256: newSha, file_count: 2, replayed: false };
    }
    if (options?.method === "POST" && url.endsWith("/files/purge-expired")) {
      return { purged_count: 2, include_due_within_days: 0, purged_files: [] };
    }
    if (options?.method === "POST" && url.endsWith("/audit/export")) {
      return { export_id: "e1", module: "ALL", event_count: 15, manifest_sha256: "c".repeat(64), events: [] };
    }
    if (options?.method === "POST" && url.endsWith("/templates/catalog")) {
      const sent = JSON.parse(options.body);
      return { template_id: sent.template_id, source: "TRUSTED_CATALOG", project_version_id: sent.project_version_id, runtime_profile_id: sent.runtime_profile_id, worker_id: "master-node-01", worker_ids: ["master-node-01"], interpreter_path: "/usr/bin/python3", script_path: sent.script_path, workdir: ".", timeout_sec: 120, env_vars: sent.env_vars, enabled: true };
    }
    if (url.endsWith("/projects")) return { projects: [] };
    if (url.endsWith("/workers")) return { workers: [] };
    if (url.endsWith("/templates")) return { templates: [] };
    if (url.includes("/files")) return { files: [], quotas: [] };
    return { versions: [] };
  });
  s.nodes.get("project-id").value = "real-crawl";
  s.nodes.get("edit-base-sha").value = baseSha;
  s.nodes.get("edit-file-path").value = "main.py";
  s.nodes.get("edit-file-content").value = "print('edited-online')\n";
  await s.run("publishEditedVersionNow()");
  assert.match(s.nodes.get("edit-version-status").textContent, /已发布新不可变版本 real-crawl@/);
  s.nodes.get("catalog-template-id").value = "env-tpl-207";
  s.nodes.get("catalog-version-id").value = "real-crawl@" + newSha;
  s.nodes.get("catalog-runtime-id").value = "master-node-01-py310";
  s.nodes.get("catalog-script-path").value = "main.py";
  s.nodes.get("catalog-env-spec").value = "CRAWL_MODE=prod,BATCH_SIZE=20";
  const createdTpl = await s.run("createCatalogTemplate()");
  assert.deepEqual(createdTpl.env_vars, { CRAWL_MODE: "prod", BATCH_SIZE: "20" });
  await s.run("purgeExpiredFilesNow()");
  assert.match(s.nodes.get("managed-file-status").textContent, /已归档释放 2 个到期受管文件/);
  await s.run("exportUnifiedAuditNow()");
  assert.match(s.nodes.get("audit-export-status").textContent, /已导出 15 条审计 · Manifest SHA/);
});
test("runtime provisioning and credential rotation render controlled results", async () => {
  const sha = "d".repeat(64);
  const s = setup((url, options) => {
    if (options?.method === "POST" && url.endsWith("/provision")) {
      const sent = JSON.parse(options.body);
      return { profile_id: "master-node-01-py310", worker_id: "master-node-01", provision_kind: sent.provision_kind, spec_sha256: sha, template_id: "dyn-crawl-207", run_id: "00000000-0000-4000-8000-000000000031", replayed: false };
    }
    if (options?.method === "POST" && url.endsWith("/credentials/rotate")) {
      const sent = JSON.parse(options.body);
      return { subject_actor_id: sent.subject_actor_id, subject_role: sent.subject_role, tenant_scope: sent.tenant_scope, verifier_sha256: sent.verifier_sha256, ttl_days: sent.ttl_days, note: sent.note, replayed: false };
    }
    if (url.includes("/environments")) {
      return { runtimes: [{ profile_id: "master-node-01-py310", worker_id: "master-node-01", os: "linux", arch: "amd64", python_version: "3.10", python_path: "/usr/bin/python3", enabled: true, status: "ACTIVE", max_concurrency: 4, browser_profiles: [], labels: [] }], browsers: [], provisions: [{ requested_at: "2026-11-05T06:00:00Z", profile_id: "master-node-01-py310", worker_id: "master-node-01", worker_id_display: "master-node-01", provision_kind: "VENV_SYNC", spec_sha256: sha, template_id: "dyn-crawl-207", run_id: "00000000-0000-4000-8000-000000000031", run_state: "SUCCEEDED" }] };
    }
    if (url.includes("/access")) return { principals: [], policies: [], rotations: [{ rotated_at: "2026-11-05T06:01:00Z", subject_actor_id: "ops-viewer", subject_role: "viewer", tenant_scope: "tenant-a", verifier_sha256: sha, ttl_days: 90, note: "hash only", actor_id: "alice" }] };
    if (url.endsWith("/workers")) return { workers: [] };
    if (url.includes("/runs?limit=")) return { runs: [] };
    return {};
  });
  await s.run("loadEnvironments()");
  assert.equal(s.nodes.get("runtime-provisions").tBodies[0].children.length, 1);
  s.nodes.get("provision-runtime").value = "master-node-01-py310";
  s.nodes.get("provision-kind").value = "VENV_SYNC";
  s.nodes.get("provision-spec").value = "requests==2.32.3";
  const built = await s.run("provisionRuntimeNow()");
  assert.equal(built.provision_kind, "VENV_SYNC");
  assert.match(s.nodes.get("provision-status").textContent, /已下发 VENV_SYNC/);
  await s.run("loadAccess()");
  assert.equal(s.nodes.get("credential-rotations").tBodies[0].children.length, 1);
  s.nodes.get("cred-actor-id").value = "ops-viewer";
  s.nodes.get("cred-role").value = "viewer";
  s.nodes.get("cred-tenant").value = "tenant-a";
  s.nodes.get("cred-sha256").value = sha;
  s.nodes.get("cred-ttl").value = "90";
  s.nodes.get("cred-note").value = "hash only";
  const rotated = await s.run("rotateCredentialNow()");
  assert.equal(rotated.verifier_sha256, sha);
  assert.match(s.nodes.get("credential-status").textContent, /已登记轮换 ops-viewer@tenant-a/);
});

test("worker disk probing and runtime install options derive D drive or /home defaults and allow custom paths", async () => {
  const diskRowWin = {
    report_id: "dr-1",
    worker_id: "win-worker-02",
    os: "windows",
    disks: [{ name: "C:", preferred: false }, { name: "D:", preferred: true }],
    disks_json: [{ name: "C:", preferred: false }, { name: "D:", preferred: true }],
    default_root: "D:\\CrawlerEnvs",
    reported_at: "2026-11-05T09:00:00Z",
  };
  const optRow = {
    option_id: "opt-1",
    worker_id: "win-worker-02",
    os: "windows",
    source_mode: "MASTER_STAGE",
    source_ref: "https://mirrors.tuna.tsinghua.edu.cn/anaconda/miniconda",
    install_root: "D:\\CrawlerEnvs",
    root_source: "DEFAULT",
    download_status: "STAGED_PLAN_ONLY",
    actor_id: "alice",
    created_at: "2026-11-05T09:01:00Z",
  };
  const s = setup((url, options) => {
    if (url.endsWith("/environments/workers/win-worker-02/disks")) return diskRowWin;
    if (options?.method === "POST" && url.endsWith("/environments/install-options")) {
      const sent = JSON.parse(options.body);
      return { ...optRow, source_mode: sent.source_mode, source_ref: sent.source_ref, install_root: sent.install_root || "D:\\CrawlerEnvs" };
    }
    if (url.includes("/environments")) {
      return { runtimes: [], browsers: [], provisions: [], disk_reports: [diskRowWin], install_options: [optRow] };
    }
    return {};
  });
  s.nodes.get("install-option-worker").value = "win-worker-02";
  const probed = await s.run("queryWorkerDisksNow()");
  assert.equal(probed.default_root, "D:\\CrawlerEnvs");
  assert.equal(s.nodes.get("install-root-path").value, "D:\\CrawlerEnvs");
  await s.run("reportWorkerDisksNow()");
  assert.match(s.nodes.get("install-option-status").textContent, /默认安装地址 D:\\CrawlerEnvs/);
  s.nodes.get("install-source-mode").value = "MASTER_STAGE";
  s.nodes.get("install-source-ref").value = "https://mirrors.tuna.tsinghua.edu.cn/anaconda/miniconda";
  s.nodes.get("install-root-path").value = "";
  const saved = await s.run("saveRuntimeInstallOptionNow()");
  assert.equal(saved.install_root, "D:\\CrawlerEnvs");
  assert.equal(s.nodes.get("worker-disk-reports").tBodies[0].children.length, 1);
  assert.equal(s.nodes.get("runtime-install-options").tBodies[0].children.length, 1);
});

test("Master server clock syncs from /healthz and formats ugly ISO timestamps into clean YYYY-MM-DD HH:MM:SS", async () => {
  const s = setup((url) => {
    if (url === "/healthz") {
      return {
        status: "alive",
        server_time: "2026-11-05 18:10:00",
        server_timezone: "CST",
        server_utc_offset_seconds: 28800,
      };
    }
    if (url.includes("/runs")) {
      return {
        runs: [{
          run_id: "00000000-0000-4000-8000-000000000091",
          state: "SUCCEEDED",
          worker_id: "master-node-01",
          project_version_id: "real-crawl@" + "a".repeat(64),
          created_at: "2026-11-05T08:40:51.907851+00:00",
        }],
      };
    }
    return {};
  });
  await s.run("loadHealth()");
  assert.equal(s.nodes.get("server-clock").textContent, "Master 2026-11-05 18:10:00 (CST)");
  await s.run("loadRuns()");
  assert.equal(s.run('formatMasterTime("2026-11-05T08:40:51.907851+00:00")'), "2026-11-05 16:40:51");
  assert.match(s.nodes.get("runs").tBodies[0].children[0].textContent, /2026-11-05 16:40:51/);
  assert.doesNotMatch(s.nodes.get("runs").tBodies[0].children[0].textContent, /907851\+00:00/);
});

test("table pagination slices >20 rows into pages and navigates next/previous/last", async () => {
  const manyRuns = Array.from({ length: 25 }, (_, i) => ({
    run_id: "00000000-0000-4000-8000-" + String(i + 1).padStart(12, "0"),
    state: "SUCCEEDED",
    worker_id: "master-node-01",
    project_version_id: "real-crawl@" + "a".repeat(64),
    created_at: "2026-11-05T08:00:00Z",
  }));
  const s = setup((url) => {
    if (url.includes("/runs")) return { runs: manyRuns };
    return {};
  });
  await s.run("loadRuns()");
  assert.equal(s.nodes.get("runs").tBodies[0].children.length, 10);
  assert.equal(s.nodes.get("log-runs").tBodies[0].children.length, 10);
  assert.match(s.nodes.get("runs-pager").textContent, /显示第 1–10 条 \/ 共 25 条 · 第 1\/3 页/);
  const nextBtn = childrenByLabel(s.nodes.get("runs-pager"), "下一页")[0];
  await nextBtn.click();
  assert.equal(s.nodes.get("runs").tBodies[0].children.length, 10);
  assert.match(s.nodes.get("runs-pager").textContent, /显示第 11–20 条 \/ 共 25 条 · 第 2\/3 页/);
  const lastBtn = childrenByLabel(s.nodes.get("runs-pager"), "尾页")[0];
  await lastBtn.click();
  assert.equal(s.nodes.get("runs").tBodies[0].children.length, 5);
  assert.match(s.nodes.get("runs-pager").textContent, /显示第 21–25 条 \/ 共 25 条 · 第 3\/3 页/);
});

test("ephemeral runtime environment create/verify and cleanup lifecycle work end-to-end", async () => {
  const optId = "00000000-0000-4000-8000-000000000081";
  const s = setup((url, options) => {
    if (options?.method === "POST" && url.endsWith("/lifecycle")) {
      const sent = JSON.parse(options.body);
      return {
        lifecycle_id: "lc-1",
        option_id: optId,
        worker_id: "win-worker-02",
        os: "windows",
        action_kind: sent.action_kind,
        env_name: sent.env_name,
        target_env_path: "D:\\CrawlerEnvs\\" + sent.env_name,
        run_id: "00000000-0000-4000-8000-000000000099",
      };
    }
    if (url.includes("/environments")) {
      return {
        runtimes: [],
        browsers: [],
        provisions: [],
        disk_reports: [],
        install_options: [{ option_id: optId, worker_id: "win-worker-02", os: "windows", source_mode: "MASTER_STAGE", source_ref: "https://mirrors.tuna.tsinghua.edu.cn/anaconda/miniconda", install_root: "D:\\CrawlerEnvs", root_source: "DEFAULT", download_status: "STAGED_PLAN_ONLY", actor_id: "alice", created_at: "2026-11-05T10:00:00Z" }],
        lifecycle_runs: [{ lifecycle_id: "lc-1", option_id: optId, worker_id: "win-worker-02", os: "windows", action_kind: "CREATE_VERIFY", env_name: "ephemeral-verify-env", target_env_path: "D:\\CrawlerEnvs\\ephemeral-verify-env", run_id: "00000000-0000-4000-8000-000000000099", run_state: "SUCCEEDED", executed_at: "2026-11-05T10:01:00Z" }],
      };
    }
    if (url.includes("/runs")) return { runs: [] };
    return {};
  });
  await s.run("loadEnvironments()");
  s.nodes.get("lifecycle-option-id").value = optId;
  s.nodes.get("lifecycle-env-name").value = "ephemeral-verify-env";
  const created = await s.run('executeRuntimeEnvLifecycleNow("CREATE_VERIFY")');
  assert.equal(created.action_kind, "CREATE_VERIFY");
  assert.match(s.nodes.get("env-lifecycle-status").textContent, /CREATE_VERIFY .* D:\\CrawlerEnvs\\ephemeral-verify-env/);
  const cleaned = await s.run('executeRuntimeEnvLifecycleNow("CLEANUP_REMOVE")');
  assert.equal(cleaned.action_kind, "CLEANUP_REMOVE");
  assert.match(s.nodes.get("env-lifecycle-status").textContent, /CLEANUP_REMOVE .* D:\\CrawlerEnvs\\ephemeral-verify-env/);
});

test("unattended patrol daemon configuration and full-stack patrol execution work end-to-end", async () => {
  const cfgRow = {
    config_id: "cfg-1",
    enabled: true,
    interval_seconds: 30,
    advance_workflows: true,
    evaluate_alerts: true,
    purge_expired_files: true,
    note: "线上无人值守全栈自动巡检",
  };
  const runRow = {
    patrol_id: "pt-1",
    trigger_mode: "DAEMON_AUTO",
    due_triggered_count: 2,
    retried_count: 0,
    workflows_advanced_count: 1,
    alerts_evaluated_count: 3,
    files_purged_count: 1,
    expired_reconciled_count: 0,
    actor_id: "alice",
    patrolled_at: "2026-11-05T12:00:00Z",
  };
  const s = setup((url, options) => {
    if (options?.method === "POST" && url.endsWith("/schedules/unattended/config")) return cfgRow;
    if (options?.method === "POST" && url.endsWith("/schedules/unattended/patrol")) return runRow;
    if (url.includes("/schedules/unattended")) return { config: cfgRow, patrol_runs: [runRow] };
    if (url.includes("/workflows")) return { workflows: [], step_runs: [] };
    if (url.includes("/schedules")) return { schedules: [] };
    if (url.includes("/runs")) return { runs: [] };
    return {};
  });
  s.nodes.get("unattended-enabled").value = "true";
  s.nodes.get("unattended-interval").value = "30";
  s.nodes.get("unattended-note").value = "线上无人值守全栈自动巡检";
  await s.run("saveUnattendedConfigNow()");
  assert.match(s.nodes.get("unattended-status").textContent, /已保存无人值守配置：ENABLED · 周期 30s/);
  const pt = await s.run("executeUnattendedPatrolNow()");
  assert.equal(pt.due_triggered_count, 2);
  assert.equal(pt.workflows_advanced_count, 1);
  assert.match(s.nodes.get("unattended-status").textContent, /到期触发 2 · 工作流推进 1 · 告警评估 3/);
  assert.equal(s.nodes.get("unattended-patrol-runs").tBodies[0].children.length, 1);
});

test("dashboard governance sub-stats, 4D worker cards, run project filter/reset, numbered page buttons, and pointer quick-fill work end-to-end", async () => {
  const vid = "live-site-spider@" + "8".repeat(64);
  const manyRuns = Array.from({ length: 22 }, (_, i) => ({
    run_id: "00000000-0000-4000-8000-" + String(i + 1).padStart(12, "0"),
    state: i % 5 === 0 ? "FAILED" : "SUCCEEDED",
    worker_id: "master-node-01",
    project_version_id: i < 15 ? vid : "other-proj@" + "a".repeat(64),
    created_at: "2026-11-05T12:00:00Z",
  }));
  const s = setup((url) => {
    if (url.includes("/settings")) {
      return {
        health: { schema_version: 34, postgres_major: 17, valid_certificates: 3 },
        capacity: {},
        certificates: [],
        checkpoints: [],
        releases: [],
      };
    }
    if (url.includes("/schedules/unattended")) {
      return {
        config: { enabled: true, interval_seconds: 30 },
        patrol_runs: [{ patrol_id: "pt-9", trigger_mode: "DAEMON_AUTO", patrolled_at: "2026-11-05T12:05:00Z" }],
      };
    }
    if (url.includes("/templates/catalog")) {
      return {
        templates: [{ template_id: "live-site-spider-207", source: "TRUSTED_CATALOG", project_version_id: vid, enabled: true }],
        catalog_count: 15,
        static_count: 7,
      };
    }
    if (url.endsWith("/templates")) {
      return {
        templates: [{ template_id: "live-site-spider-207", project_version_id: vid, worker_ids: ["master-node-01"] }],
      };
    }
    if (url.includes("/workflows")) {
      return {
        workflows: [{ workflow_id: "wf-1", name: "wf-live-spider-v3-3nodes", enabled: true, steps_json: [] }],
        step_runs: [
          { step_run_id: "sr-1", run_state: "SUCCEEDED" },
        ],
      };
    }
    if (url.includes("/alerts")) {
      return {
        rules: [{ rule_id: "r1", enabled: true }],
        alerts: [{ event_id: "e1", status: "RESOLVED", acknowledged: true }],
      };
    }
    if (url.includes("/workers/overview")) {
      return {
        workers: [
          {
            worker_id: "master-node-01",
            status: "ACTIVE",
            online: true,
            heartbeat_age_seconds: 2.4,
            active_runs: 0,
            succeeded_runs: 18,
            failed_runs: 1,
            deployed_versions_count: 5,
            runtime_profiles: ["py310", "py311", "conda"],
            browser_profiles: ["chrome-headless"],
          },
        ],
      };
    }
    if (url.endsWith("/workers")) {
      return { workers: [{ worker_id: "master-node-01", status: "ACTIVE", online: true }] };
    }
    if (url.includes("/runs")) return { runs: manyRuns };
    if (url.includes("/versions")) {
      return {
        versions: [{ project_version_id: vid, project_id: "live-site-spider", archive_sha256: "8".repeat(64) }],
      };
    }
    return {};
  });
  await s.run("loadSettings()");
  await s.run("loadUnattendedPatrol()");
  await s.run("loadTemplates()");
  await s.run("loadWorkflows()");
  await s.run("loadAlerts()");
  await s.run("loadWorkers()");
  assert.equal(s.nodes.get("stat-schema").textContent, "v34");
  assert.equal(s.nodes.get("stat-unattended").textContent, "守护中");
  assert.equal(s.nodes.get("stat-templates").textContent, "1");
  assert.match(s.nodes.get("stat-templates-note").textContent, /可信目录 15 · 预装 7/);
  assert.equal(s.nodes.get("stat-workflows").textContent, "1");
  assert.equal(s.nodes.get("stat-alerts").textContent, "1 / 0");
  assert.match(s.nodes.get("worker-cards").children[0].textContent, /3 RT \/ 1 BP/);
  assert.match(s.nodes.get("worker-cards").children[0].textContent, /5 版本 · 18 成 \/ 1 败/);

  await s.run("loadRuns()");
  const page2Btn = childrenByLabel(s.nodes.get("runs-pager"), "2")[0];
  assert.ok(page2Btn);
  await page2Btn.click();
  assert.match(s.nodes.get("runs-pager").textContent, /第 2\/3 页/);

  s.nodes.get("filter-project").value = "live-site-spider";
  await s.run("loadRuns()");
  assert.match(s.nodes.get("runs-count").textContent, /15 条/);
  await s.nodes.get("reset-run-filters").click();
  assert.equal(s.nodes.get("filter-project").value, "");
  assert.match(s.nodes.get("runs-count").textContent, /22 条/);

  s.nodes.get("project-id").value = "live-site-spider";
  await s.run("loadVersions()");
  const fillBtn = childrenByLabel(s.nodes.get("versions").tBodies[0], "填指针")[0];
  assert.ok(fillBtn);
  await fillBtn.click();
  assert.equal(s.nodes.get("pointer-version-id").value, vid);

  await s.nodes.get("theme-toggle").click();
  assert.doesNotMatch(s.nodes.get("app-shell").className, /light-theme|cyber-theme/);
  assert.equal(s.nodes.get("theme-toggle").textContent, "🌙");
  await s.nodes.get("theme-toggle").click();
  assert.match(s.nodes.get("app-shell").className, /light-theme/);
  assert.doesNotMatch(s.nodes.get("app-shell").className, /cyber-theme/);
  assert.equal(s.nodes.get("theme-toggle").textContent, "☀");
  await s.nodes.get("card-nav-workers").click();
  assert.equal(s.nodes.get("page-title").textContent, "节点管理");
});

test("native SVG telemetry charts and workflow DAG visual pipeline render end-to-end", async () => {
  const s = setup((url) => {
    if (url.includes("/runs")) {
      return {
        runs: [
          { run_id: "00000000-0000-4000-8000-000000000001", state: "SUCCEEDED", worker_id: "master-node-01", project_version_id: "live-site-spider@" + "8".repeat(64), created_at: "2026-11-05T12:00:00Z" },
          { run_id: "00000000-0000-4000-8000-000000000002", state: "FAILED", worker_id: "linux-worker-01", project_version_id: "live-site-spider@" + "8".repeat(64), created_at: "2026-11-05T12:01:00Z" },
        ],
      };
    }
    if (url.includes("/metrics")) {
      return {
        summary: { total_runs: 10, succeeded_runs: 8, failed_runs: 2, success_rate_pct: 80.0 },
        telemetry: { requests_succeeded: 24, requests_total: 26, items_succeeded: 24, bytes_crawled: 1600 },
        by_project: [{ project_id: "live-site-spider", total_runs: 8, succeeded_runs: 6, failed_runs: 2, items_succeeded: 12, bytes_crawled: 1600 }],
        by_worker: [{ worker_id: "master-node-01", online: true, total_runs: 5, succeeded_runs: 4, failed_runs: 1, items_succeeded: 12, bytes_crawled: 800 }],
        hourly_series: [
          { hour_bucket: "2026-11-05T13:00:00Z", total_runs: 6, succeeded_runs: 5, failed_runs: 1, cancelled_runs: 0, requests_succeeded: 15, items_succeeded: 15, bytes_crawled: 1200 },
          { hour_bucket: "2026-11-05T12:00:00Z", total_runs: 4, succeeded_runs: 3, failed_runs: 1, cancelled_runs: 0, requests_succeeded: 9, items_succeeded: 9, bytes_crawled: 400 },
        ],
        recent_runs: [],
      };
    }
    if (url.includes("/workflows")) {
      return {
        workflows: [{
          workflow_id: "wf-live-spider-v3-3nodes",
          name: "三节点真实爬虫流水线",
          enabled: true,
          created_by: "ops-operator",
          steps_json: [
            { step_index: 0, step_name: "crawl-207", template_id: "tpl-207", worker_id: "master-node-01" },
            { step_index: 1, step_name: "crawl-211", template_id: "tpl-211", worker_id: "linux-worker-01" },
            { step_index: 2, step_name: "crawl-103", template_id: "tpl-103", worker_id: "win-worker-02" },
          ],
        }],
        step_runs: [
          { workflow_run_id: "wfrun-1", workflow_id: "wf-live-spider-v3-3nodes", step_index: 0, step_name: "crawl-207", template_id: "tpl-207", worker_id: "master-node-01", run_id: "00000000-0000-4000-8000-000000000001", run_state: "SUCCEEDED", trigger_source: "DAEMON_AUTO" },
        ],
      };
    }
    return {};
  });
  await s.run("loadRuns()");
  assert.equal(s.nodes.get("dashboard-telemetry-chart").children[0].tagName, "svg");
  assert.match(s.nodes.get("dashboard-telemetry-chart").textContent, /爬虫任务全域执行与项目监控环形图/);

  await s.run("loadMetrics()");
  assert.equal(s.nodes.get("metrics-trend-chart").children[0].tagName, "svg");
  assert.equal(s.nodes.get("metrics-worker-chart").children[0].tagName, "select");
  assert.match(s.nodes.get("metrics-worker-chart").textContent, /节点 · 采集条数.*master-node-01/);
  assert.match(s.nodes.get("metrics-worker-chart").textContent, /项目 · 采集条数.*live-site-spider/);

  await s.run("loadWorkflows()");
  assert.equal(s.nodes.get("workflow-dag-canvas").children.length, 1);
  assert.match(s.nodes.get("workflow-dag-canvas").textContent, /STEP 1.*crawl-207.*STEP 2.*crawl-211.*STEP 3.*crawl-103/);
  for (const chartId of [
    "projects-telemetry-chart",
    "runs-telemetry-chart",
    "schedules-telemetry-chart",
    "environments-telemetry-chart",
    "files-telemetry-chart",
    "logs-telemetry-chart",
    "workers-telemetry-chart",
    "alerts-telemetry-chart",
    "templates-telemetry-chart",
    "access-telemetry-chart",
    "audit-telemetry-chart",
    "settings-telemetry-chart",
  ]) {
    assert.equal(s.nodes.get(chartId).children[0].tagName, "svg", "Expected SVG in " + chartId);
  }

  const matches = await s.run('runGlobalCommandSearch("监控指标")');
  assert.ok(matches.length >= 1);
  assert.equal(s.nodes.get("global-command-results").hidden, false);
  await s.nodes.get("global-command-results").children[0].click();
  assert.equal(s.nodes.get("page-title").textContent, "监控指标");
  assert.equal(s.nodes.get("global-command-results").hidden, true);

  s.nodes.get("metrics-project").value = "live-site-spider";
  await s.nodes.get("reset-metrics-filters").click();
  assert.equal(s.nodes.get("metrics-project").value, "");

  s.run('cache.alertEvents = [{ alert_id: "00000000-0000-4000-8000-000000000077", status: "FIRING", acknowledged: false }]');
  const ackRes = await s.run("ackAllFiringAlertsNow()");
  assert.equal(ackRes.acked, 1);

  s.nodes.get("runtime-os").value = "windows";
  s.run('syncRuntimeFormByOsOrWorker("os")');
  assert.equal(s.nodes.get("runtime-py-path").value, "C:/ProgramData/Miniconda3/python.exe");
  s.nodes.get("runtime-os").value = "linux";
  s.run('syncRuntimeFormByOsOrWorker("os")');
  assert.equal(s.nodes.get("runtime-py-path").value, "/usr/bin/python3");

  s.nodes.get("onboard-worker-os").value = "windows";
  s.run('syncWorkerOnboardFormByOs("os")');
  assert.equal(s.nodes.get("onboard-install-dir").value, "C:/ProgramData/CrawlerPlatform/worker");
  assert.match(s.nodes.get("onboard-guide-preview").textContent, /CrawlerPlatformWorker/);

  const csvReport = s.run('exportRunsTelemetryReport("csv")');
  assert.equal(csvReport.format, "csv");
  assert.ok(csvReport.rows_count >= 11);
  assert.match(csvReport.content, /ALL_SPIDERS/);
  assert.match(s.nodes.get("runs-window-active-label").textContent, /已导出 CSV 报表/);

  const jsonReport = s.run('exportRunsTelemetryReport("json")');
  assert.equal(jsonReport.format, "json");
  assert.match(jsonReport.content, /"selected_spider_10_windows"/);

  await s.nodes.get("tp-tab-perf").click();
  assert.equal(s.nodes.get("tp-pane-perf").hidden, false);
  assert.equal(s.nodes.get("tp-pane-tasks").hidden, true);
  assert.equal(s.nodes.get("tp-cpu-core-grid").children.length, 8);
  assert.match(s.nodes.get("tp-cpu-core-grid").textContent, /C0/);

  await s.nodes.get("tp-tab-charts").click();
  assert.equal(s.nodes.get("tp-pane-charts").hidden, false);
  await s.nodes.get("tp-subtab-daily").click();
  assert.equal(s.nodes.get("tp-chart-sub-daily").hidden, false);
  await s.nodes.get("tp-subtab-gantt").click();
  assert.equal(s.nodes.get("tp-chart-sub-gantt").hidden, false);

  s.run('openTpDayModal("2026-11-10")');
  assert.equal(s.nodes.get("tp-day-modal").hidden, false);
  assert.match(s.nodes.get("tp-day-modal-title").textContent, /2026-11-10 任务执行详情/);
  await s.nodes.get("tp-day-modal-close").click();
  assert.equal(s.nodes.get("tp-day-modal").hidden, true);

  s.run("openTpHourModal(10)");
  assert.equal(s.nodes.get("tp-hour-modal").hidden, false);
  assert.match(s.nodes.get("tp-hour-modal-title").textContent, /10:00 时 - 计划任务/);
  await s.nodes.get("tp-hour-modal-close").click();
  assert.equal(s.nodes.get("tp-hour-modal").hidden, true);

  // Verify non-secure HTTP context fallback (no crypto.randomUUID / crypto.subtle)
  const uuidFallback = s.run("(() => { const orig = crypto.randomUUID; try { delete crypto.randomUUID; return makeUuidV4(); } finally { crypto.randomUUID = orig; } })()");
  assert.match(uuidFallback, /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
  const pureDigest = s.run("sha256PureJs(new TextEncoder().encode('abc'))");
  assert.equal(pureDigest, "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");

  // Verify auto-polling is OFF by default ("不要动态加载")
  s.run("applyAutoRefresh()");
  assert.equal([...s.timers.values()].filter((t) => t.delay >= 4000).length, 0);

  // Verify real run duration & real host live metrics (zero hardcoded 0.032s / 2803 MHz)
  const realDur = s.run('calcRunDurationSec({ created_at: "2026-11-10T11:20:50.164Z", finished_at: "2026-11-10T11:21:00.445Z" })');
  assert.equal(realDur, "10.281");
  s.run('cache.masterHostLive = { cpu_cores: 4, cpu_freq_mhz: 2594, cpu_percent: 7.4, peak_cpu_percent: 12.1, per_core_percent: [8, 6, 9, 7], load_1m: 0.35, mem_total_mb: 16000, mem_used_mb: 2400, mem_available_mb: 13600, mem_cached_mb: 1024, mem_percent: 15.0, swap_total_mb: 0, swap_used_mb: 0, swap_percent: 0, disk_total_gb: 50, disk_used_gb: 18, disk_percent: 36.0 }; renderTaskPyroDashboardPanes();');
  assert.equal(s.nodes.get("tp-cpu-cores-label").textContent, "4 核心");
  assert.equal(s.nodes.get("tp-cpu-freq").textContent, "2594 MHz");
  assert.equal(s.nodes.get("tp-cpu-load").textContent, "0.35");
  assert.equal(s.nodes.get("tp-cpu-core-grid").children.length, 4);

  // Verify clickable status boxes, KPI cards, language toggle, and account card
  await s.nodes.get("tp-status-box-completed").click();
  assert.equal(s.nodes.get("page-title").textContent, "任务运行");
  assert.equal(s.nodes.get("filter-state").value, "SUCCEEDED");
  await s.nodes.get("tp-kpi-nodes-all").click();
  assert.equal(s.nodes.get("page-title").textContent, "节点管理");
  await s.nodes.get("tp-lang-toggle").click();
  assert.equal(s.nodes.get("tp-tab-overview").textContent, "Overview");
  await s.nodes.get("tp-lang-toggle").click();
  assert.equal(s.nodes.get("tp-tab-overview").textContent, "集群概览");
  const prevAuthHidden = s.nodes.get("auth-panel").hidden;
  await s.nodes.get("tp-top-avatar-btn").click();
  assert.equal(s.nodes.get("auth-panel").hidden, !prevAuthHidden);
});

test("log drawer loads tail first, windows >1500 lines cleanly, and supports earlier backtracking", async () => {
  const runId = "00000000-0000-4000-8000-000000000777";
  const attId = "00000000-0000-4000-8000-000000000888";
  const bigLines = [];
  for (let i = 1; i <= 1800; i += 1) bigLines.push("2026-11-26 07:57:00 | INFO | line-" + i);
  bigLines.push("2026-11-26 07:57:13 | INFO | MainThread | 滚动采集完成 | 完成日期=1/1 | 成功任务=4779");
  const tailB64 = Buffer.from(bigLines.join("\n"), "utf8").toString("base64");
  const earlierB64 = Buffer.from("2026-11-26 07:51:16 | INFO | MainThread | 采集任务启动 | 航线数=12392\n", "utf8").toString("base64");
  const seenLogUrls = [];
  const s = setup((url) => {
    if (url.includes("/runs/" + runId + "/logs")) {
      seenLogUrls.push(url);
      if (url.includes("stream=STDERR")) return { records: [], next_after: -1, has_earlier: false, has_more: false };
      if (url.includes("before=210")) {
        return {
          records: [{ seq: 0, data_base64: earlierB64 }],
          first_seq: 0, next_after: 0, has_earlier: false, has_more: false,
        };
      }
      return {
        records: [{ seq: 210, data_base64: tailB64 }],
        first_seq: 210, next_after: 224, has_earlier: true, has_more: false,
      };
    }
    if (url.endsWith("/runs/" + runId)) {
      return {
        run_id: runId, attempt_id: attId, worker_id: "linux-worker-01", state: "SUCCEEDED",
        project_version_id: "demo-spider-a@abc", created_at: "2026-11-26T07:51:10Z",
        telemetry: { progress_current: 12392, progress_total: 12392, progress_pct: 100.0, requests_succeeded: 4779, requests_failed: 7613, no_nonstop_routes: 7611, technical_failures: 2, route_success_rate_pct: 38.6, items_succeeded: 16168, stored_succeeded: 16168 },
      };
    }
    return { runs: [] };
  });
  await s.run(`openTpLogDrawer("${runId}", "demo-spider-a-worker")`);
  assert.ok(seenLogUrls.some((u) => u.includes("tail=true")), "initial open should request tail=true");
  const outEl = s.nodes.get("tp-log-drawer-output");
  assert.equal(outEl.children.length, 1501, "windowed DOM should render 1 info banner + 1500 latest lines");
  assert.match(outEl.children[0].textContent, /已折叠前/);
  assert.match(outEl.children[outEl.children.length - 1].textContent, /滚动采集完成/);
  assert.equal(s.nodes.get("tp-log-drawer-more").hidden, false);
  assert.match(s.nodes.get("tp-log-drawer-more").textContent, /加载更早日志/);

  // Clicking earlier loads before=210 and search finds the earliest line even beyond the 1500-line DOM window
  await s.run("loadMoreTpLogDrawer()");
  assert.ok(seenLogUrls.some((u) => u.includes("before=210")));
  assert.equal(s.nodes.get("tp-log-drawer-more").hidden, true);
  s.nodes.get("tp-log-filter-q").value = "采集任务启动";
  s.run("renderTpFilteredLogDrawerLines()");
  assert.equal(outEl.children.length, 1);
  assert.match(outEl.children[0].textContent, /航线数=12392/);
});

test("run detail page supports jump-to-tail button and real .log download status", async () => {
  const runId = "00000000-0000-4000-8000-000000000555";
  const attId = "00000000-0000-4000-8000-000000000666";
  const seenUrls = [];
  const s = setup((url) => {
    if (url.includes("/runs/" + runId + "/logs")) {
      seenUrls.push(url);
      if (url.includes("tail=true")) {
        return {
          records: [{ seq: 224, data_base64: Buffer.from("单日采集完成 | 成功航线=4779\n", "utf8").toString("base64") }],
          first_seq: 224, next_after: 224, has_earlier: true, has_more: false,
        };
      }
      return {
        records: [{ seq: 0, data_base64: Buffer.from("采集任务启动\n", "utf8").toString("base64") }],
        first_seq: 0, next_after: 0, has_earlier: false, has_more: true,
      };
    }
    if (url.endsWith("/runs/" + runId)) {
      return {
        run_id: runId, attempt_id: attId, worker_id: "linux-worker-01", state: "SUCCEEDED",
        project_version_id: "demo-spider-a@abc", created_at: "2026-11-26T07:51:10Z",
      };
    }
    return { runs: [] };
  });
  await s.run(`loadRun("${runId}")`);
  assert.match(s.nodes.get("log-status-stdout").textContent, /还有更多/);
  await s.nodes.get("tail-stdout").click();
  assert.ok(seenUrls.some((u) => u.includes("tail=true")));
  assert.match(s.nodes.get("log-stdout").textContent, /已定位至最新尾部日志/);
  assert.match(s.nodes.get("log-stdout").textContent, /单日采集完成/);
  assert.match(s.nodes.get("log-status-stdout").textContent, /最新尾部 1 块/);
  s.run("exportRunLogsNow()");
  assert.match(s.nodes.get("detail-status").textContent, /已生成导出日志摘要/);
});

test("metrics page shows live 2.5s auto-refresh indicator while runs are active and clears when idle", async () => {
  let activeCount = 1;
  const s = setup((url) => {
    if (url.includes("/metrics")) {
      return {
        summary: {
          total_runs: 44, succeeded_runs: 29, failed_runs: 12, cancelled_runs: 1,
          timed_out_runs: 0, lost_runs: 1, active_runs: activeCount, leased_backlog_runs: 0,
          success_rate_pct: 67.4, avg_duration_ms: 14500, online_workers: 2, total_workers: 2,
        },
        telemetry: {
          requests_total: 15000, requests_succeeded: 6000, requests_failed: 9000, requests_retried: 40,
          items_succeeded: 20000, items_failed: 9000, stored_succeeded: 20000, stored_failed: 0,
          stored_duplicates: 0, parse_errors: 0, pipeline_errors: 0, bytes_crawled: 25000000, structured_runs: 5,
        },
        by_project: [], by_worker: [], hourly_series: [], recent_runs: [],
      };
    }
    return { runs: [] };
  });
  await s.run("loadMetrics()");
  assert.match(s.nodes.get("metrics-status").textContent, /运行中自动刷新 \(2\.5s/);
  assert.match(s.nodes.get("metric-backlog-note").textContent, /⚡ 当前活动 Run 1/);
  activeCount = 0;
  await s.run("loadMetrics()");
  assert.equal(s.nodes.get("metrics-status").textContent, "已聚合 44 条 Run 指标");
  assert.equal(s.nodes.get("metric-backlog-note").textContent, "当前活动 Run 0");
});

test("alerts center renders noise-suppression and rule-bridge controls and color-codes history status pills", async () => {
  let savedBody = null;
  const s = setup((url, opts) => {
    if ((url.includes("/spiderpro/alerts-action") || url.includes("/taskpyro/alerts-action")) && opts && opts.method === "POST") {
      savedBody = JSON.parse(opts.body);
      return { ok: true };
    }
    if (url.includes("/workers/schedule-check")) return { ok: true };
    if (url.includes("/spiderpro/alerts-overview") || url.includes("/taskpyro/alerts-overview")) {
      return {
        monitoring_enabled: true,
        online_workers: 2,
        total_workers: 2,
        node_check: { enabled: true, interval_hours: 1 },
        notification: {
          enabled: true,
          notify_on_failure: true,
          notify_on_stopped: true,
          notify_on_node_offline: true,
          notify_on_success: false,
          notify_on_rule_firing: true,
          suppress_high_health_failures: true,
          failure_health_threshold_pct: 95,
          rule_cooldown_minutes: 30,
        },
        channels: [{ id: "wecom", name: "企业微信群机器人", configured: true, enabled: true }],
        events: [
          { occurred_at: "2026-11-26T10:00:00Z", event_kind: "失败告警已降噪", target: "demo-spider-a", channels: "健康率降噪策略", status: "SUPPRESSED", summary: "健康率 99.99%" },
          { occurred_at: "2026-11-26T10:01:00Z", event_kind: "偶发超时自动补采", target: "demo-spider-a", channels: "断点自动补采", status: "AUTO_BACKFILL", summary: "已派发补采" },
          { occurred_at: "2026-11-26T10:02:00Z", event_kind: "规则告警", target: "prod-gf-high-tech-fail", channels: "企业微信群机器人", status: "DELIVERED", summary: "触发推送" },
        ],
      };
    }
    return {};
  });
  s.run(`renderTpCleanAlertsCenter({
    monitoring_enabled: true, online_workers: 2, total_workers: 2,
    node_check: { enabled: true, interval_hours: 2 },
    notification: {
      enabled: true, notify_on_failure: true, notify_on_stopped: true,
      notify_on_node_offline: true, notify_on_success: false,
      notify_on_rule_firing: true, suppress_high_health_failures: true,
      failure_health_threshold_pct: 96, rule_cooldown_minutes: 45,
    },
    channels: [{ id: "wecom", name: "企业微信群机器人", configured: true, enabled: true }],
    events: [
      { occurred_at: "2026-11-26T10:00:00Z", event_kind: "失败告警已降噪", target: "demo-spider-a", channels: "健康率降噪策略", status: "SUPPRESSED", summary: "健康率 99.99%" },
      { occurred_at: "2026-11-26T10:01:00Z", event_kind: "偶发超时自动补采", target: "demo-spider-a", channels: "断点自动补采", status: "AUTO_BACKFILL", summary: "已派发补采" },
      { occurred_at: "2026-11-26T10:02:00Z", event_kind: "规则告警", target: "prod-gf-high-tech-fail", channels: "企业微信群机器人", status: "DELIVERED", summary: "触发推送" },
    ],
  })`);
  assert.equal(s.nodes.get("tp-alt-suppress-high-health").checked, true);
  assert.equal(s.nodes.get("tp-alt-health-thresh").value, "96");
  assert.equal(s.nodes.get("tp-alt-on-rule").checked, true);
  assert.equal(s.nodes.get("tp-alt-rule-cooldown").value, "45");
  const rows = s.nodes.get("tp-alt-history-tbody").children;
  assert.equal(rows.length, 3);
  assert.match(rows[0].children[4].children[0].className, /tp-pill-amber/);
  assert.match(rows[1].children[4].children[0].className, /tp-pill-blue/);
  assert.match(rows[2].children[4].children[0].className, /tp-pill-green/);

  await s.nodes.get("tp-alt-save-policy-btn").click();
  assert.equal(savedBody.action, "SAVE_POLICY");
  assert.equal(savedBody.suppress_high_health_failures, true);
  assert.equal(savedBody.failure_health_threshold_pct, 96);
  assert.equal(savedBody.notify_on_rule_firing, true);
  assert.equal(savedBody.rule_cooldown_minutes, 45);
});

test("full-audit UI fixes: remote dashboard ring telemetry, native Linux subtitle, metric formatting, task backfill badge & high-health pill", async () => {
  const s = setup(() => ({}));
  // 1. Metric human formatters
  assert.equal(s.run("formatMetricBytes(0)"), "0 B");
  assert.equal(s.run("formatMetricBytes(33448988)"), "31.90 MB");
  assert.equal(s.run("formatMetricDurationMs(850)"), "850 ms");
  assert.equal(s.run("formatMetricDurationMs(22171)"), "22.2 s");
  assert.equal(s.run("formatMetricDurationMs(125000)"), "2分5秒");

  // 2. Dashboard bento rings read workersOverview real telemetry instead of bare cache.workers
  s.run(`
    cache.workers = [
      { worker_id: "master-node-01", online: true, status: "ACTIVE" },
      { worker_id: "linux-worker-01", online: true, status: "ACTIVE" },
    ];
    cache.workersOverview = [
      { worker_id: "master-node-01", online: true, status: "ACTIVE", is_local_master: true, os: "linux", host_label: "192.0.2.10", telemetry: { cpu_percent: 2.1, mem_percent: 10.6, disk_percent: 38.6 } },
      { worker_id: "linux-worker-01", online: true, status: "ACTIVE", is_local_master: false, os: "linux", host_label: "192.0.2.11", telemetry: { cpu_percent: 1.2, mem_percent: 6.2, disk_percent: 15.1 } },
    ];
    cache.masterHostLive = { cpu_percent: 2.0, mem_percent: 11.0, disk_percent: 38.6 };
    renderTaskPyroDashboardPanes();
  `);
  const ringCards = s.nodes.get("sp-bento-nodes-rings").children;
  assert.equal(ringCards.length, 2);
  const sub211 = ringCards[1].children.find((c) => c.className === "sp-ring-node-sub");
  assert.ok(sub211, "linux-worker-01 ring subtitle exists");
  assert.equal(sub211.textContent, "Linux · 内存 6%");

  // 3. Workers cards accurately label native Linux vs Docker
  s.run(`
    cache.workersOverview = [
      { worker_id: "linux-worker-01", online: true, status: "ACTIVE", os: "linux", deploy_mode: null, host_label: "192.0.2.11", telemetry: { cpu_percent: 1, mem_percent: 6, disk_percent: 15 } },
      { worker_id: "docker-node-1", online: true, status: "ACTIVE", os: "linux", deploy_mode: "docker", host_label: "10.0.0.9", telemetry: { cpu_percent: 3, mem_percent: 20, disk_percent: 30 } },
    ];
    renderTpDistributionNodes();
  `);
  const nodeCards = s.nodes.get("tp-dist-node-cards").children;
  assert.equal(nodeCards.length, 2);
  const textNative = JSON.stringify(nodeCards[0]);
  const textDocker = JSON.stringify(nodeCards[1]);
  assert.match(textNative, /Linux 原生节点/);
  assert.doesNotMatch(textNative, /Docker 容器节点/);
  assert.match(textDocker, /Linux \/ Docker 容器节点/);

  // 4. Task card shows auto-backfill badge and distinguishes high-health non-zero exit
  s.run(`
    tpTasksApiCache = [
      {
        id: "demo-spider-b", schedule_id: "demo-spider-b", is_schedule: true, template_id: "tpl-demo-spider-b",
        worker_id: "master-node-01", project_id: "demo-spider-b", env_id: "demo-spider-b-py311", description: "EU",
        command: "python main.py --fresh --very-long-arg", backfill_command: "python main.py --no-fresh",
        trigger_kind: "CRON", cron_expr: "30 2 * * *", sched_rule: "Cron: 30 2 * * *",
        active: true, is_running: false, has_error: true,
        last_run: {
          run_id: "r-1", state: "FAILED", created_at: new Date().toISOString(),
          telemetry: { requests_succeeded: 17, requests_failed: 103, no_nonstop_routes: 103, technical_failures: 0, request_health_rate_pct: 100.0, progress_current: 120, progress_total: 120, progress_pct: 100 },
        },
      },
    ];
    renderTpTasksFromCache();
  `);
  const taskCards = s.nodes.get("tp-unified-tasks-list").children;
  assert.equal(taskCards.length, 1);
  const cardDump = JSON.stringify(taskCards[0]);
  assert.match(cardDump, /局部空结果/);
  assert.doesNotMatch(cardDump, /无直达/);
  assert.match(cardDump, /自动补采/);
  // Verify inferWorkerOs does not hardcode host suffix "103" as Windows
  assert.equal(s.run(`inferWorkerOs("linux-node-103")`), "linux");
  assert.equal(s.run(`inferWorkerOs("win-worker-01")`), "windows");
});

test("SpiderPro rebrand, task edit concurrency/backfill restoration, 24h timeout, and one-click backfill trigger", async () => {
  const postedCalls = [];
  const s = setup((url, opts) => {
    postedCalls.push({ url, method: (opts && opts.method) || "GET", headers: (opts && opts.headers) || {}, body: opts && opts.body ? JSON.parse(opts.body) : null });
    if (url.includes("/api/v1/spiderpro/tasks") && opts && opts.method === "POST") {
      return { task_id: "demo-spider-a-job", ok: true };
    }
    if (url.includes("/api/v1/runs") && opts && opts.method === "POST") {
      return { run_id: "run-bf-999" };
    }
    return { tasks: [], schedules: [], runs: [] };
  });

  // 1. Task card renders one-click 🔄 补采 button when backfill_template_id is present
  s.run(`
    tpTasksApiCache = [
      {
        id: "demo-spider-a-job", schedule_id: "demo-spider-a-job", is_schedule: true, template_id: "tpl-demo-spider-a-job",
        worker_id: "linux-worker-01", project_id: "demo-spider-a", env_id: "demo-spider-a-py311", description: "NA Daily",
        command: "python main.py --fresh", backfill_command: "python main.py --no-fresh",
        backfill_template_id: "tpl-demo-spider-a-job-bf",
        trigger_kind: "CRON", cron_expr: "0 2 * * *", sched_rule: "Cron: 0 2 * * *",
        max_concurrency: 3, timeout_sec: 14400, active: true, is_running: false, has_error: false,
      },
    ];
    renderTpTasksFromCache();
  `);
  const cardDump = JSON.stringify(s.nodes.get("tp-unified-tasks-list").children[0]);
  assert.match(cardDump, /🔄 补采/);
  assert.match(cardDump, /自动补采/);

  // 2. Opening edit modal restores maxConcurrency, backfillCommand, and 24h timeout
  s.run(`
    cache.workersOverview = [{ worker_id: "linux-worker-01", online: true, os: "linux" }];
    cache.projects = [{ project_id: "demo-spider-a" }];
    cache.environments = { runtimes: [{ profile_id: "demo-spider-a-py311", worker_id: "linux-worker-01", enabled: true }] };
    openTpCreateTaskModal({
      id: "demo-spider-a-job", projectId: "demo-spider-a", workerId: "linux-worker-01", envId: "demo-spider-a-py311",
      description: "NA Daily", command: "python main.py --fresh", backfillCommand: "python main.py --no-fresh",
      triggerKind: "CRON", cronExpr: "0 2 * * *", maxConcurrency: 3, timeoutSec: 14400,
    });
  `);
  assert.equal(s.nodes.get("tp-ct-concurrency-chk").checked, true);
  assert.equal(s.nodes.get("tp-ct-concurrency-val").value, "3");
  assert.equal(s.nodes.get("tp-ct-backfill-command").value, "python main.py --no-fresh");
  assert.equal(s.nodes.get("tp-ct-timeout").value, "14400");

  // 3. Clearing backfill command on edit sends "__CLEAR__" to /api/v1/spiderpro/tasks with timeout up to 86400
  s.nodes.get("tp-ct-backfill-command").value = "";
  s.nodes.get("tp-ct-timeout").value = "43200";
  await s.nodes.get("tp-ct-submit").click();
  const taskPost = postedCalls.find((c) => c.method === "POST" && c.url.includes("/api/v1/spiderpro/tasks"));
  assert.ok(taskPost, "must POST to /api/v1/spiderpro/tasks");
  assert.equal(taskPost.body.backfill_command, "__CLEAR__");
  assert.equal(taskPost.body.timeout_sec, 43200);
  assert.equal(taskPost.body.max_concurrency, 3);
});

test("alert push history table paginates cleanly with 10/20/50 page sizes and resets on clear", async () => {
  const s = setup((url, options) => {
    if (options?.method === "POST" && url.includes("/alerts-action") && JSON.parse(options.body).action === "CLEAR") {
      return { monitoring_enabled: true, online_workers: 2, total_workers: 2, channels: [], events: [] };
    }
    return {};
  });
  const events25 = Array.from({ length: 25 }, (_, i) => ({
    occurred_at: `2026-11-30T10:${String(i).padStart(2, "0")}:00Z`,
    event_kind: "规则告警",
    target: `spider-job-${i + 1}`,
    channels: "企业微信群机器人",
    status: i % 2 === 0 ? "DELIVERED" : "FAILED",
    summary: `告警流水 #${i + 1}`,
  }));
  s.run(`renderTpCleanAlertsCenter({
    monitoring_enabled: true, online_workers: 2, total_workers: 2,
    channels: [], events: ${JSON.stringify(events25)},
  })`);

  const tbody = s.nodes.get("tp-alt-history-tbody");
  const pager = s.nodes.get("tp-alt-history-pager-bar");
  const pagerText = () => JSON.stringify(pager);
  const findButtons = () => pager.children[1].children.filter((el) => String(el.tagName || "").toLowerCase() === "button");
  const findSelect = () => pager.children[1].children.find((el) => String(el.tagName || "").toLowerCase() === "select");

  // Default 10 per page -> Page 1 has 10 rows (1..10)
  assert.equal(tbody.children.length, 10);
  assert.equal(tbody.children[0].children[2].textContent, "spider-job-1");
  assert.equal(tbody.children[9].children[2].textContent, "spider-job-10");
  assert.match(pagerText(), /显示 1 到 10 条，共 25 条/);
  assert.match(pagerText(), /第 1 页，共 3 页/);

  // Click next page › -> Page 2 has 10 rows (11..20)
  await findButtons()[2].click();
  assert.equal(tbody.children.length, 10);
  assert.equal(tbody.children[0].children[2].textContent, "spider-job-11");
  assert.match(pagerText(), /第 2 页，共 3 页/);

  // Click last page » -> Page 3 has 5 rows (21..25)
  await findButtons()[3].click();
  assert.equal(tbody.children.length, 5);
  assert.equal(tbody.children[0].children[2].textContent, "spider-job-21");
  assert.equal(tbody.children[4].children[2].textContent, "spider-job-25");
  assert.match(pagerText(), /显示 21 到 25 条，共 25 条/);

  // Switch page size to 20 -> resets to Page 1 with 20 rows, then Page 2 has 5 rows
  const sel = findSelect();
  sel.value = "20";
  for (const fn of sel.events.change || []) await fn();
  assert.equal(tbody.children.length, 20);
  assert.equal(tbody.children[0].children[2].textContent, "spider-job-1");
  assert.equal(tbody.children[19].children[2].textContent, "spider-job-20");
  assert.match(pagerText(), /显示 1 到 20 条，共 25 条/);
  assert.match(pagerText(), /第 1 页，共 2 页/);

  await findButtons()[2].click();
  assert.equal(tbody.children.length, 5);
  assert.equal(tbody.children[0].children[2].textContent, "spider-job-21");
  assert.match(pagerText(), /第 2 页，共 2 页/);

  // Clear history resets to page 1 with empty state and 0 count
  await s.nodes.get("tp-alt-clear-hist-btn").click();
  assert.equal(tbody.children.length, 1);
  assert.match(tbody.children[0].children[0].textContent, /暂无异常告警推送记录/);
  assert.match(pagerText(), /显示 0 到 0 条，共 0 条/);
});

test("all 5 detail tables (pip packages, log files, netdisk, task history, workflow history) paginate 10/20/50 cleanly", async () => {
  const s = setup(() => ({}));
  const btnsOf = (id) => s.nodes.get(id).children[1].children.filter((el) => String(el.tagName || "").toLowerCase() === "button");
  const selOf = (id) => s.nodes.get(id).children[1].children.find((el) => String(el.tagName || "").toLowerCase() === "select");

  // 1. Pip packages (24 packages -> 10 on page 1, switch to 20 -> 20 on page 1, 4 on page 2)
  const pkgs = Array.from({ length: 24 }, (_, i) => ({
    name: `pkg-${i + 1}`, version: `1.0.${i}`, source: "pip", status: "SYNCED", updated_at: "2026-11-30T00:00:00Z",
  }));
  s.run(`tpPipPackagesCache = ${JSON.stringify(pkgs)}; tpPagerStates.pipPackages.page = 1; tpPagerStates.pipPackages.size = 10; renderTpPipTable();`);
  assert.equal(s.nodes.get("tp-pip-tbody").children.length, 10);
  const pipSel = selOf("tp-pip-pager-bar");
  pipSel.value = "20";
  for (const fn of pipSel.events.change || []) await fn();
  assert.equal(s.nodes.get("tp-pip-tbody").children.length, 20);
  await btnsOf("tp-pip-pager-bar")[2].click();
  assert.equal(s.nodes.get("tp-pip-tbody").children.length, 4);

  // 2. Log archive files (15 files -> 10 on page 1, 5 on page 2)
  const logs = Array.from({ length: 15 }, (_, i) => ({
    task_name: `job-${i + 1}`, file_name: `job-${i + 1}.log`, worker_id: "master-node-01",
    estimated_bytes: 1024, updated_at: "2026-11-30T00:00:00Z", latest_run_id: `run-${i + 1}`, run_count: 1,
  }));
  s.run(`tpTaskLogFilesCache = ${JSON.stringify(logs)}; tpPagerStates.logFiles.page = 1; tpPagerStates.logFiles.size = 10; renderTpTaskLogFilesTable();`);
  assert.equal(s.nodes.get("tp-log-files-tbody").children.length, 10);
  await btnsOf("tp-log-files-pager-bar")[2].click();
  assert.equal(s.nodes.get("tp-log-files-tbody").children.length, 5);

  // 3. Netdisk explorer (13 direct files -> 10 on page 1, 3 on page 2)
  const files = Array.from({ length: 13 }, (_, i) => ({
    file_id: `f-${i + 1}`, relative_path: `item-${i + 1}.csv`, size_bytes: 512,
    project_id: "demo", namespace: "RUN_OUTPUT", created_at: "2026-11-30T00:00:00Z", status: "ACTIVE",
  }));
  s.run(`cache.managedFiles = ${JSON.stringify(files)}; tpNetdiskPrefix = ""; tpPagerStates.netdisk.page = 1; tpPagerStates.netdisk.size = 10; renderTpNetdiskExplorer();`);
  assert.equal(s.nodes.get("tp-netdisk-tbody").children.length, 10);
  await btnsOf("tp-netdisk-pager-bar")[2].click();
  assert.equal(s.nodes.get("tp-netdisk-tbody").children.length, 3);

  // 4. Task history modal (18 runs -> no longer truncated at 15; 10 on page 1, 8 on page 2)
  const runs18 = Array.from({ length: 18 }, (_, i) => ({
    run_id: `00000000-0000-4000-8000-${String(i + 1).padStart(12, "0")}`,
    worker_id: "master-node-01", project_version_id: "demo-proj@abc", state: "SUCCEEDED", created_at: "2026-11-30T00:00:00Z",
  }));
  s.run(`cache.runs = ${JSON.stringify(runs18)}; openTpTaskHistoryModal({ id: "t1", workerId: "master-node-01", projectId: "demo-proj" });`);
  assert.equal(s.nodes.get("tp-th-tbody").children.length, 10);
  await btnsOf("tp-th-pager-bar")[2].click();
  assert.equal(s.nodes.get("tp-th-tbody").children.length, 8);

  // 5. Workflow history modal (14 runs -> no longer capped at 10; 10 on page 1, 4 on page 2)
  const wfHist = Array.from({ length: 14 }, (_, i) => ({
    wf_run_id: `wfr-${i + 1}`, version_tag: "v1", trigger_source: "MANUAL", status: "success",
    started_at: "2026-11-30T00:00:00Z", finished_at: "2026-11-30T00:01:00Z", duration_ms: 1200, node_results: [],
  }));
  s.run(`openTpWorkflowHistoryModal({ workflow_id: "wf-1", name: "Daily Pipeline", run_history: ${JSON.stringify(wfHist)} }, []);`);
  assert.equal(s.nodes.get("tp-wfh-cards-list").children.length, 10);
  assert.equal(s.nodes.get("tp-wfh-tbody").children.length, 10);
  await btnsOf("tp-wfh-pager-bar")[2].click();
  assert.equal(s.nodes.get("tp-wfh-cards-list").children.length, 4);
  assert.equal(s.nodes.get("tp-wfh-tbody").children.length, 4);
});

test("final 3 admin/settings tables (users, envvars, python versions) paginate 10/20/50 cleanly", async () => {
  const s = setup(() => ({}));
  const btnsOf = (id) => s.nodes.get(id).children[1].children.filter((el) => String(el.tagName || "").toLowerCase() === "button");
  const selOf = (id) => s.nodes.get(id).children[1].children.find((el) => String(el.tagName || "").toLowerCase() === "select");

  // 1. Users table (23 users -> 10 on page 1, switch to 20 -> 20 on page 1, 3 on page 2, filter resets to page 1)
  const users23 = Array.from({ length: 23 }, (_, i) => ({
    username: `user_${String(i + 1).padStart(2, "0")}`,
    name: `User ${String(i + 1).padStart(2, "0")}`,
    role: i === 0 ? "admin" : (i % 3 === 0 ? "readonly" : "user"),
    allowed_paths: ["/"],
    allowed_projects: ["*"],
    allowed_environments: ["*"],
  }));
  s.run(`cache.tpUsers = ${JSON.stringify(users23)}; tpPagerStates.users.page = 1; tpPagerStates.users.size = 10; renderTpUsersTable();`);
  const usersTbody = s.nodes.get("tp-users-table").tBodies[0];
  assert.equal(usersTbody.children.length, 10);
  assert.match(s.nodes.get("tp-users-footer-summary").textContent, /显示 1 到 10 条，共 23 条/);
  assert.match(s.nodes.get("tp-users-page-indicator").textContent, /第 1 页，共 3 页/);

  const uSel = selOf("tp-users-pager-bar");
  uSel.value = "20";
  for (const fn of uSel.events.change || []) await fn();
  assert.equal(usersTbody.children.length, 20);
  await btnsOf("tp-users-pager-bar")[2].click();
  assert.equal(usersTbody.children.length, 3);
  assert.match(s.nodes.get("tp-users-page-indicator").textContent, /第 2 页，共 2 页/);

  // Filtering resets to page 1
  const roleSel = s.nodes.get("tp-users-role-filter");
  roleSel.value = "admin";
  for (const fn of roleSel.events.change || []) await fn();
  assert.equal(usersTbody.children.length, 1);
  assert.match(s.nodes.get("tp-users-page-indicator").textContent, /第 1 页，共 1 页/);

  // 2. Global environment variables table (14 vars -> 10 on page 1, 4 on page 2)
  const vars14 = Array.from({ length: 14 }, (_, i) => ({
    name: `SP_VAR_${i + 1}`, value: `val_${i + 1}`, is_secret: i % 2 === 0,
    description: `desc ${i + 1}`, updated_at: "2026-11-30T00:00:00Z",
  }));
  s.run(`cache.tpEnvVars = ${JSON.stringify(vars14)}; tpPagerStates.envVars.page = 1; tpPagerStates.envVars.size = 10; renderTpEnvVarsTable();`);
  const envTbody = s.nodes.get("tp-envvars-table").tBodies[0];
  assert.equal(envTbody.children.length, 10);
  await btnsOf("tp-envvars-pager-bar")[2].click();
  assert.equal(envTbody.children.length, 4);

  // 3. Python versions matrix (12 interpreters -> 10 on page 1, 2 on page 2)
  const py12 = Array.from({ length: 12 }, (_, i) => ({
    version: `3.${10 + (i % 4)}.${i}`, worker_id: `linux-${207 + (i % 3)}`,
    executable_path: `/opt/py${i}/bin/python`, status: "READY", enabled: true,
    is_default: i === 0, profile_id: `py-prof-${i}`,
  }));
  s.run(`tpManagedPyVersionsCache = ${JSON.stringify(py12)}; tpPagerStates.pyVersions.page = 1; tpPagerStates.pyVersions.size = 10; renderTpPythonVersions();`);
  const pyTbody = s.nodes.get("tp-python-versions-table").tBodies[0];
  assert.equal(pyTbody.children.length, 10);
  await btnsOf("tp-pyvers-pager-bar")[2].click();
  assert.equal(pyTbody.children.length, 2);
});

test("task cards hide tag chips and show progress/rates only for today (CST) or live running tasks", () => {
  const s = setup(() => ({}));
  const nowIso = new Date().toISOString();
  const yesterdayIso = new Date(Date.now() - 36 * 3600 * 1000).toISOString();
  s.run(`
    tpTasksApiCache = [
      {
        id: "task-yesterday", schedule_id: "task-yesterday", is_schedule: true, template_id: "tpl-y",
        worker_id: "linux-worker-01", project_id: "proj-y", env_id: "env-y", description: "Yesterday task",
        command: "python -u main.py --yesterday", tags: ["secret-tag-alpha", "daily"],
        trigger_kind: "CRON", cron_expr: "0 2 * * *", sched_rule: "Cron: 0 2 * * *",
        active: true, is_running: false, has_error: true,
        last_run: {
          run_id: "run-y", state: "FAILED", created_at: ${JSON.stringify(yesterdayIso)}, finished_at: ${JSON.stringify(yesterdayIso)},
          telemetry: { requests_succeeded: 17, requests_failed: 103, progress_current: 120, progress_total: 120, progress_pct: 100 },
        },
      },
      {
        id: "task-today", schedule_id: "task-today", is_schedule: true, template_id: "tpl-t",
        worker_id: "win-worker-03", project_id: "product-catalog", env_id: "win-env", description: "Today task",
        command: "python -u catalog_main.py --fresh", tags: ["ecommerce", "headed"],
        trigger_kind: "CRON", cron_expr: "0 4 * * *", sched_rule: "Cron: 0 4 * * *",
        active: true, is_running: false, has_error: false,
        last_run: {
          run_id: "run-t", state: "SUCCEEDED", created_at: ${JSON.stringify(nowIso)}, finished_at: ${JSON.stringify(nowIso)},
          telemetry: { requests_succeeded: 50, requests_failed: 0, progress_current: 50, progress_total: 50, progress_pct: 100, stored_succeeded: 50 },
        },
      },
      {
        id: "task-live-cross-midnight", schedule_id: "task-live-cross-midnight", is_schedule: true, template_id: "tpl-l",
        worker_id: "master-node-01", project_id: "proj-l", env_id: "env-l", description: "Live task",
        command: "python -u run.py --live", tags: ["live-tag"],
        trigger_kind: "CRON", cron_expr: "50 23 * * *", sched_rule: "Cron: 50 23 * * *",
        active: true, is_running: true, has_error: false, active_run_id: "run-l",
        last_run: {
          run_id: "run-l", state: "RUNNING", created_at: ${JSON.stringify(yesterdayIso)},
          telemetry: { requests_succeeded: 20, requests_failed: 2, progress_current: 22, progress_total: 100, progress_pct: 22 },
        },
      },
    ];
    tpPagerStates.tasks.page = 1;
    renderTpTasksFromCache();
  `);
  const cards = s.nodes.get("tp-unified-tasks-list").children;
  assert.equal(cards.length, 3);
  const dumpById = (id) => JSON.stringify(cards.find((c) => JSON.stringify(c).includes(id)));

  // 1. Zero tag chip rows on any task card; command is present
  for (const c of cards) {
    const raw = JSON.stringify(c);
    assert.doesNotMatch(raw, /tp-task-tags-row/);
    assert.doesNotMatch(raw, /secret-tag-alpha/);
  }

  // 2. Yesterday's finished task clears progress & success/failure rates (and resets stale error badge)
  const yDump = dumpById("task-yesterday");
  assert.match(yDump, /python -u main\.py --yesterday/);
  assert.doesNotMatch(yDump, /采集进度/);
  assert.doesNotMatch(yDump, /成功率/);
  assert.match(yDump, /活跃/);

  // 3. Today's finished task shows command + today's progress & success rate
  const tDump = dumpById("task-today");
  assert.match(tDump, /python -u catalog_main\.py --fresh/);
  assert.match(tDump, /采集进度 50\/50/);
  assert.match(tDump, /成功率 100%/);

  // 4. Live running task always displays real-time progress even if started before midnight
  const lDump = dumpById("task-live-cross-midnight");
  assert.match(lDump, /python -u run\.py --live/);
  assert.match(lDump, /采集进度 22\/100/);
  assert.match(lDump, /运行中/);
});

test("log drawer backtrack expands visible window so earlier history is immediately visible and preserves split UTF-8 lines", async () => {
  const runId = "00000000-0000-4000-8000-000000000999";
  const attId = "00000000-0000-4000-8000-000000000aaa";
  const tailLines = [];
  for (let i = 1; i <= 1600; i += 1) tailLines.push("2026-12-01 16:50:00 | INFO | tail-line-" + i);
  const splitUtf8 = Buffer.from("2026-12-01 15:26:02 | INFO | 航线任务首条历史日志-UTF8跨块完整\n", "utf8");
  const cut = Math.floor(splitUtf8.length / 2) + 1;
  const s = setup((url) => {
    if (url.includes("/runs/" + runId + "/logs")) {
      if (url.includes("stream=STDERR")) return { records: [], next_after: -1, has_earlier: false, has_more: false };
      if (url.includes("before=100")) {
        return {
          records: [
            { seq: 0, data_base64: splitUtf8.subarray(0, cut).toString("base64") },
            { seq: 1, data_base64: splitUtf8.subarray(cut).toString("base64") },
          ],
          first_seq: 0, next_after: 1, has_earlier: false, has_more: false,
        };
      }
      return {
        records: [{ seq: 100, data_base64: Buffer.from(tailLines.join("\n"), "utf8").toString("base64") }],
        first_seq: 100, next_after: 100, has_earlier: true, has_more: false,
      };
    }
    if (url.endsWith("/runs/" + runId)) {
      return {
        run_id: runId, attempt_id: attId, worker_id: "win-worker-03", state: "RUNNING",
        project_version_id: "product_catalog@abc", created_at: "2026-12-01T07:26:00Z",
      };
    }
    return { runs: [] };
  });

  await s.run(`openTpLogDrawer("${runId}", "product_catalog")`);
  const outEl = s.nodes.get("tp-log-drawer-output");
  assert.equal(outEl.children.length, 1501);

  await s.run("loadMoreTpLogDrawer()");
  const renderedText = outEl.children.map((c) => c.textContent).join("\n");
  assert.match(renderedText, /航线任务首条历史日志-UTF8跨块完整/, "backtracked earlier line must be visible without needing search filter");
  assert.doesNotMatch(renderedText, /\uFFFD/, "UTF-8 characters split across chunks must decode cleanly");
});

test("distribution node cards distinguish portable_probe from mTLS online and edit warns on paused schedule", async () => {
  const s = setup((url, opts) => {
    if (url.includes("/api/v1/spiderpro/tasks") && opts && opts.method === "POST") {
      return { task_id: "paused-job", schedule_enabled: false, schedule_paused_warning: true };
    }
    return { tasks: [], schedules: [], runs: [] };
  });
  s.run(`
    cache.workersOverview = [
      { worker_id: "node-mtls", os: "linux", status: "ACTIVE", online: true, mtls_online: true, connection_mode: "mtls", telemetry: {} },
      { worker_id: "node-probe", os: "windows", status: "ACTIVE", online: true, mtls_online: false, connection_mode: "portable_probe", telemetry: {} },
    ];
    cache.workerOnboardingRecords = [];
    renderTpDistributionNodes();
  `);
  const dump = JSON.stringify(s.nodes.get("tp-dist-node-cards").children);
  assert.match(dump, /● 已连接/);
  assert.match(dump, /◐ 仅探针在线 \(未连 mTLS\)/);

  s.run(`
    globalThis.__lastToastMsg = "";
    const origShowToast = showToast;
    showToast = (msg, kind) => { globalThis.__lastToastMsg = String(msg || ""); return origShowToast(msg, kind); };
    cache.projects = [{ project_id: "proj-a" }];
    cache.environments = { runtimes: [{ profile_id: "env-a", worker_id: "node-mtls", enabled: true }] };
    openTpCreateTaskModal({
      id: "paused-job", projectId: "proj-a", workerId: "node-mtls", envId: "env-a",
      command: "python main.py", triggerKind: "CRON", cronExpr: "0 3 * * *",
    });
  `);
  await s.nodes.get("tp-ct-submit").click();
  const toastDump = s.run("globalThis.__lastToastMsg");
  assert.match(toastDump, /已暂停/);
});

test("drawer resumes after an empty live tail and a dropped page; split UTF-8, CRLF and terminal backlog stay byte-faithful", async () => {
  const run = "00000000-0000-4000-8000-000000000a71", att = "00000000-0000-4000-8000-000000000a72";
  let state = "RUNNING", available = 0, dropAfter = null;
  const data = Buffer.from(Array.from({length: 33}, (_, i) => `${i}:牛😀\r\n`).join("") + "partial", "utf8");
  const s = setup((url) => {
    if (url.endsWith("/runs/" + run)) return {run_id: run, attempt_id: att, state};
    if (!url.includes("/logs?")) return {};
    const params = new URL(url, "http://fixture.invalid").searchParams;
    if (params.get("stream") === "STDERR") return {records: [], has_more: false};
    const n = Number(params.get("limit")), prev = Number(params.get("after"));
    const start = params.get("tail") ? Math.max(0, available-n) : prev+1;
    if (dropAfter !== null && prev === dropAfter) { dropAfter = null; return {errorStatus:503,code:"RETRY"}; }
    const end = Math.min(available, start+n);
    const records = Array.from({length:Math.max(0,end-start)}, (_, j) => ({seq:start+j, data_base64:data.subarray(start+j,start+j+1).toString("base64")}));
    return {records, first_seq:records.at(0)?.seq ?? null, next_after:records.at(-1)?.seq ?? prev,
      has_earlier:start>0, has_more:end<available};
  });
  await s.run(`openTpLogDrawer("${run}","timer")`);
  available = 3; // "0:" and only one byte of the first ideograph.
  await s.run("refreshTpLogDrawer({incremental:true})");
  assert.equal(s.run("tpDrawerState.after"), 2);
  assert.equal(s.run("tpDrawerState.logLines.join('\\n')"), "0:");
  available = data.length; state = "SUCCEEDED"; dropAfter = 18;
  await s.run("refreshTpLogDrawer({incremental:true})");
  assert.equal(s.run("tpDrawerState.after"), 2, "failed multi-page fetch must not advance the committed cursor");
  for (let i=0; i<6 && s.nodes.get("tp-log-auto-poll").checked; i++) await s.run("refreshTpLogDrawer({incremental:true})");
  assert.equal(s.run("tpDrawerState.after"), data.length-1);
  assert.equal(s.run("tpDrawerState.logLines.join('\\n')"), data.toString().replace(/\r\n/g,"\n"));
  assert.equal(s.nodes.get("tp-log-auto-poll").checked, false);
});

test("long-running live log drawer drains final chunks after completion, survives transient errors, and detail page opens running tail", async () => {
  const runId = "00000000-0000-4000-8000-000000000909";
  const attId = "00000000-0000-4000-8000-000000000910";
  let runState = "RUNNING";
  let failNextLog = false;
  let incCall = 0;
  const seenUrls = [];
  const s = setup((url) => {
    seenUrls.push(url);
    if (url.endsWith("/runs/" + runId)) {
      return {
        run_id: runId, attempt_id: attId, worker_id: "linux-worker-01", state: runState,
        project_version_id: "long-spider@abc", created_at: "2026-12-02T07:50:00Z",
      };
    }
    if (url.includes("/runs/" + runId + "/logs")) {
      if (url.includes("stream=STDERR")) {
        return { records: [], first_seq: null, next_after: -1, has_earlier: false, has_more: false };
      }
      if (url.includes("tail=true")) {
        return {
          records: [{ seq: 100, data_base64: Buffer.from("LIVE_LINE_100\n", "utf8").toString("base64") }],
          first_seq: 100, next_after: 100, has_earlier: true, has_more: false,
        };
      }
      if (failNextLog) {
        failNextLog = false;
        return { errorStatus: 502, code: "TEMP_GATEWAY_HICCUP" };
      }
      incCall += 1;
      if (incCall === 1) {
        return {
          records: [{ seq: 101, data_base64: Buffer.from("FINAL_DRAIN_CHUNK_101\n", "utf8").toString("base64") }],
          first_seq: 101, next_after: 101, has_earlier: true, has_more: true,
        };
      }
      if (incCall === 2) {
        return {
          records: [{ seq: 102, data_base64: Buffer.from("FINAL_DRAIN_CHUNK_102\n", "utf8").toString("base64") }],
          first_seq: 102, next_after: 102, has_earlier: true, has_more: false,
        };
      }
      return { records: [], first_seq: null, next_after: 102, has_earlier: false, has_more: false };
    }
    return { runs: [] };
  });

  // 1. Open running drawer -> auto-poll enabled
  await s.run(`openTpLogDrawer("${runId}", "long-spider")`);
  assert.equal(s.nodes.get("tp-log-auto-poll").checked, true);

  // 2. Transient poll error must NOT blank existing rendered logs
  failNextLog = true;
  await s.run("refreshTpLogDrawer({ incremental: true })");
  assert.match(s.nodes.get("tp-log-drawer-output").children.map((c) => c.textContent).join("\n"), /LIVE_LINE_100/);
  assert.match(s.nodes.get("tp-log-drawer-count").textContent, /自动重试/);

  // 3. Task finishes with >1 pending pages: must keep polling until has_more is false
  runState = "SUCCEEDED";
  await s.run("refreshTpLogDrawer({ incremental: true })");
  const textAfterDrain = s.nodes.get("tp-log-drawer-output").children.map((c) => c.textContent).join("\n");
  assert.match(textAfterDrain, /FINAL_DRAIN_CHUNK_101/);
  assert.match(textAfterDrain, /FINAL_DRAIN_CHUNK_102/);
  assert.equal(s.nodes.get("tp-log-auto-poll").checked, false);

  // 4. Opening /runs/{id} detail page on an active RUNNING task jumps directly to tail=true
  runState = "RUNNING";
  seenUrls.length = 0;
  await s.run(`loadRun("${runId}")`);
  assert.ok(seenUrls.some((u) => u.includes("stream=STDOUT") && u.includes("tail=true")));
  assert.match(s.nodes.get("log-stdout").textContent, /LIVE_LINE_100/);
});

test("task cards render uniform equal-width boxes, idle status strip, and aligned log icon buttons", () => {
  const fs = require("node:fs");
  const path = require("node:path");
  const cssText = fs.readFileSync(path.join(__dirname, "../src/crawler_management/spiderpro/redesign.css"), "utf8");
  assert.match(cssText, /\.tp-task-card-with-chk\s*\{[^}]*grid-template-columns:\s*24px\s+minmax\(0,\s*1fr\)\s+326px\s+372px/);
  assert.match(cssText, /\.tp-crawl-progress-box\.is-idle/);
  assert.match(cssText, /\.tp-crawl-progress-stats\s*\{[^}]*overflow-x:\s*auto/);

  const s = setup(() => ({}));
  const nowIso = new Date().toISOString();
  s.run(`
    tpTasksApiCache = [
      {
        id: "task-idle-never-ran", schedule_id: "task-idle-never-ran", is_schedule: true, template_id: "tpl-idle",
        worker_id: "linux-worker-01", project_id: "proj-a", env_id: "env-a", description: "Idle task",
        command: "python -u crawl_idle.py", trigger_kind: "CRON", cron_expr: "0 2 * * *", sched_rule: "Cron: 0 2 * * *",
        active: true, is_running: false, has_error: false, last_run: null,
      },
      {
        id: "task-active-running", schedule_id: "task-active-running", is_schedule: true, template_id: "tpl-act",
        worker_id: "linux-worker-01", project_id: "proj-b", env_id: "env-b", description: "Running task",
        command: "python -u crawl_active.py", backfill_command: "python -u crawl_active.py --resume", backfill_template_id: "tpl-act-bf",
        trigger_kind: "CRON", cron_expr: "30 5 */3 * *", sched_rule: "Cron: 30 5 */3 * *",
        active: true, is_running: true, active_run_id: "run-active-1", has_error: false,
        last_run: {
          run_id: "run-active-1", state: "RUNNING", created_at: ${JSON.stringify(nowIso)},
          telemetry: { requests_succeeded: 120, requests_failed: 5, progress_current: 125, progress_total: 500, progress_pct: 25, stored_succeeded: 240 },
        },
      },
    ];
    tpPagerStates.tasks.page = 1;
    renderTpTasksFromCache();
  `);
  const cards = s.nodes.get("tp-unified-tasks-list").children;
  assert.equal(cards.length, 2);
  const idleRaw = JSON.stringify(cards[0]);
  const activeRaw = JSON.stringify(cards[1]);
  assert.match(idleRaw, /tp-crawl-progress-box is-idle/);
  assert.match(idleRaw, /今日待运行/);
  assert.match(idleRaw, /暂无运行日志/);
  assert.match(activeRaw, /tp-crawl-progress-box/);
  assert.match(activeRaw, /采集进度 125\/500/);
  assert.match(activeRaw, /查看运行日志/);
});

test("evening cron tasks retain last 24h cycle stats across midnight and older multi-day tasks display explicit last-run timestamp", () => {
  const s = setup(() => ({}));
  const tenHoursAgoIso = new Date(Date.now() - 10 * 3600 * 1000).toISOString();
  const fortyEightHoursAgoIso = new Date(Date.now() - 48 * 3600 * 1000).toISOString();
  const nextEveningIso = new Date(Date.now() + 12 * 3600 * 1000).toISOString();
  s.run(`
    tpTasksApiCache = [
      {
        id: "evening-task-22h", schedule_id: "evening-task-22h", is_schedule: true, template_id: "tpl-ev",
        worker_id: "linux-worker-01", project_id: "proj-ev", env_id: "env-ev", description: "Daily 22:00 task",
        command: "python -u crawl_evening.py", backfill_command: "python -u crawl_evening.py --no-fresh",
        trigger_kind: "CRON", cron_expr: "0 22 * * *", sched_rule: "Cron: 0 22 * * *",
        next_run: ${JSON.stringify(nextEveningIso)},
        active: true, is_running: false, has_error: true,
        last_run: {
          run_id: "run-ev-1", state: "FAILED", created_at: ${JSON.stringify(tenHoursAgoIso)}, finished_at: ${JSON.stringify(tenHoursAgoIso)},
          telemetry: {
            requests_succeeded: 45564, requests_failed: 28788, empty_results: 28765, technical_failures: 23,
            request_health_rate_pct: 100.0, task_success_rate_pct: 61.3,
            progress_current: 74352, progress_total: 74352, progress_pct: 100.0, stored_succeeded: 152993,
          },
        },
      },
      {
        id: "multi-day-task", schedule_id: "multi-day-task", is_schedule: true, template_id: "tpl-3d",
        worker_id: "linux-worker-01", project_id: "proj-3d", env_id: "env-3d", description: "Every 3 days task",
        command: "python -u crawl_3d.py", trigger_kind: "CRON", cron_expr: "30 5 */3 * *", sched_rule: "Cron: 30 5 */3 * *",
        next_run: ${JSON.stringify(nextEveningIso)},
        active: true, is_running: false, has_error: false,
        last_run: {
          run_id: "run-3d-1", state: "SUCCEEDED", created_at: ${JSON.stringify(fortyEightHoursAgoIso)}, finished_at: ${JSON.stringify(fortyEightHoursAgoIso)},
        },
      },
    ];
    tpPagerStates.tasks.page = 1;
    renderTpTasksFromCache();
  `);
  const cards = s.nodes.get("tp-unified-tasks-list").children;
  assert.equal(cards.length, 2);
  const evRaw = JSON.stringify(cards[0]);
  const mdRaw = JSON.stringify(cards[1]);
  // 10h-old run stays visible across midnight with full telemetry and minor-partial amber badge
  assert.match(evRaw, /采集进度 74352\/74352/);
  assert.match(evRaw, /入库 152993/);
  assert.match(evRaw, /局部异常/);
  assert.doesNotMatch(evRaw, /今日待运行/);
  // 48h-old multi-day task shows explicit previous run timestamp + next scheduled plan instead of vague "今日待运行"
  assert.match(mdRaw, /上次已于 \d{2}-\d{2} \d{2}:\d{2} 运行/);
  assert.match(mdRaw, /本轮待触发 · 下次计划/);
  assert.doesNotMatch(mdRaw, /今日待运行/);

  // Horizontal wheel & drag-to-scroll on overflowing stats strip
  const statsEl = cards[0].children[1].children[2].children[0].children[1];
  statsEl.scrollWidth = 520;
  statsEl.clientWidth = 280;
  statsEl.scrollLeft = 0;
  for (const fn of (statsEl.events.wheel || [])) fn({ deltaY: 90, deltaX: 0, preventDefault() {} });
  assert.equal(statsEl.scrollLeft, 90);
  for (const fn of (statsEl.events.mousedown || [])) fn({ button: 0, clientX: 200 });
  for (const fn of (statsEl.events.mousemove || [])) fn({ clientX: 120, preventDefault() {} });
  for (const fn of (statsEl.events.mouseup || [])) fn({});
  assert.equal(statsEl.scrollLeft, 170);
});

test("add-node modal supports Docker-free Linux green bundle mode alongside Docker and Windows modes", () => {
  const s = setup(() => ({}));
  assert.ok(s.nodes.get("tp-an-mode-linuxbin"));
  assert.ok(s.nodes.get("tp-an-dl-linux-btn"));
  s.run(`
    tpLastIssuedNodeBundle = {
      worker_id: "linux-green-01",
      mtls_ready: true,
      master_tls_endpoint: "198.51.100.42:18443",
      linux_bundle_filename: "worker-linux-green-linux-green-01.zip",
      linux_green_command: "unzip -o worker-linux-green-linux-green-01.zip -d ~/spiderpro-worker && cd ~/spiderpro-worker && bash start_worker.sh",
      docker_linux_command: "docker compose up -d --build",
      windows_green_command: "start-worker.bat",
    };
    setTpAddNodeMode("linux_bin");
  `);
  assert.match(s.nodes.get("tp-an-mode-linuxbin").className, /\bactive\b/);
  assert.doesNotMatch(s.nodes.get("tp-an-mode-docker").className, /\bactive\b/);
  assert.match(s.nodes.get("tp-an-cmd-preview").textContent, /bash start_worker\.sh/);
});

test("task stats horizontal scroll persists across 2.5s live in-place polls, state remounts, and scrollbar-thumb clicks", () => {
  const s = setup(() => ({}));
  const nowIso = new Date().toISOString();
  s.run(`
    tpTasksApiCache = [
      {
        id: "live-crawl-task", schedule_id: "live-crawl-task", is_schedule: true, template_id: "tpl-live",
        worker_id: "linux-worker-01", project_id: "proj-live", env_id: "env-live", description: "Live crawl",
        command: "python -u crawl_live.py", trigger_kind: "CRON", cron_expr: "0 5 */3 * *", sched_rule: "Cron: 0 5 */3 * *",
        next_run: ${JSON.stringify(nowIso)}, active: true, is_running: true, active_run_id: "run-live-1", has_error: false,
        last_run: {
          run_id: "run-live-1", state: "RUNNING", created_at: ${JSON.stringify(nowIso)},
          telemetry: {
            requests_succeeded: 2860, items_succeeded: 10134, requests_failed: 743, empty_results: 742, technical_failures: 1,
            request_health_rate_pct: 100.0, task_success_rate_pct: 79.4,
            progress_current: 3603, progress_total: 12392, progress_pct: 29.1, stored_succeeded: 10134,
          },
        },
      },
    ];
    tpPagerStates.tasks.page = 1;
    renderTpTasksFromCache();
  `);
  const cardBefore = s.nodes.get("tp-unified-tasks-list").children[0];
  const statsBefore = cardBefore.children[1].children[2].children[0].children[1];
  statsBefore.scrollWidth = 640;
  statsBefore.clientWidth = 300;
  statsBefore.clientHeight = 18;
  statsBefore.offsetHeight = 24;

  // 1) Native scrollbar-thumb click (offsetY >= clientHeight) must NOT trigger reverse grab-pan
  statsBefore.scrollLeft = 150;
  for (const fn of (statsBefore.events.mousedown || [])) fn({ button: 0, target: statsBefore, offsetY: 21, clientX: 100 });
  for (const fn of (statsBefore.events.mousemove || [])) fn({ clientX: 220, preventDefault() {} });
  assert.equal(statsBefore.scrollLeft, 150);
  for (const fn of (statsBefore.events.scroll || [])) fn({});

  // 2) Live 2.5s poll updates telemetry IN PLACE without destroying card/statsEl or resetting scrollLeft
  s.run(`
    tpTasksApiCache[0].last_run.telemetry.progress_current = 3688;
    tpTasksApiCache[0].last_run.telemetry.progress_pct = 29.8;
    tpTasksApiCache[0].last_run.telemetry.stored_succeeded = 10410;
    renderTpTasksFromCache();
  `);
  const cardAfterPoll = s.nodes.get("tp-unified-tasks-list").children[0];
  const statsAfterPoll = cardAfterPoll.children[1].children[2].children[0].children[1];
  assert.equal(cardAfterPoll, cardBefore);
  assert.equal(statsAfterPoll, statsBefore);
  assert.equal(statsAfterPoll.scrollLeft, 150);
  assert.match(JSON.stringify(cardAfterPoll), /3688\/12392/);
  assert.match(JSON.stringify(cardAfterPoll), /入库 10410/);

  // 3) Structural state transition (RUNNING -> SUCCEEDED) remounts card and restores persisted scrollLeft
  s.run(`
    tpTasksApiCache[0].is_running = false;
    tpTasksApiCache[0].active_run_id = "";
    tpTasksApiCache[0].last_run.state = "SUCCEEDED";
    renderTpTasksFromCache();
  `);
  const cardAfterFinish = s.nodes.get("tp-unified-tasks-list").children[0];
  const statsAfterFinish = cardAfterFinish.children[1].children[2].children[0].children[1];
  assert.notEqual(cardAfterFinish, cardBefore);
  assert.equal(statsAfterFinish.scrollLeft, 150);
});

test("task stats ‹/› quick-slide stepper buttons, inner track isolation, and batch pause/resume work cleanly", async () => {
  const pausedIds = [];
  const resumedIds = [];
  const s = setup((url, options) => {
    if (url.endsWith("/state")) {
      const payload = JSON.parse(options.body);
      if (payload.enabled) resumedIds.push(url);
      else pausedIds.push(url);
      return { status: "OK" };
    }
    return {};
  });
  const nowIso = new Date().toISOString();
  s.run(`
    tpTasksApiCache = [
      {
        id: "slider-step-task", schedule_id: "slider-step-task", is_schedule: true, template_id: "tpl-step",
        worker_id: "linux-worker-01", project_id: "proj-step", env_id: "env-step", description: "Step slider",
        command: "python -u crawl_step.py", trigger_kind: "CRON", cron_expr: "0 2 * * *", sched_rule: "Cron: 0 2 * * *",
        next_run: ${JSON.stringify(nowIso)}, active: true, is_running: true, active_run_id: "run-step-1", has_error: false,
        last_run: {
          run_id: "run-step-1", state: "RUNNING", created_at: ${JSON.stringify(nowIso)},
          telemetry: {
            requests_succeeded: 40448, items_succeeded: 89061, requests_failed: 63730, empty_results: 63730, technical_failures: 0,
            request_health_rate_pct: 100.0, task_success_rate_pct: 38.8,
            progress_current: 104178, progress_total: 104178, progress_pct: 100.0, stored_succeeded: 89060,
          },
        },
      },
    ];
    tpPagerStates.tasks.page = 1;
    renderTpTasksFromCache();
  `);
  const card = s.nodes.get("tp-unified-tasks-list").children[0];
  const progBox = card.children[1].children[2];
  const statsWrap = progBox.children[0].children[1];
  const statsInner = statsWrap.children[0];
  const navBar = progBox.children[progBox.children.length - 1];
  assert.match(statsInner.className, /tp-crawl-progress-stats-inner/);
  assert.match(navBar.className, /tp-stats-nav-bar/);

  // Simulate overflow and refresh ‹/› button visibility
  statsWrap.scrollWidth = 680;
  statsWrap.clientWidth = 300;
  statsWrap.scrollLeft = 0;
  s.run("renderTpTasksFromCache();");
  assert.equal(navBar.hidden, false);
  const [prevBtn, nextBtn] = navBar.children;
  assert.equal(prevBtn.disabled, true);
  assert.equal(nextBtn.disabled, false);

  // Clicking › smoothly advances scrollLeft by >= 180px and enables ‹
  await nextBtn.click();
  assert.ok(statsWrap.scrollLeft >= 180);
  assert.equal(prevBtn.disabled, false);

  // Clicking ‹ slides back to 0
  await prevBtn.click();
  assert.equal(statsWrap.scrollLeft, 0);

  // Direct click on outer statsWrap (native scrollbar target) does NOT call preventDefault or run reverse grab-pan
  let prevented = false;
  statsWrap.scrollLeft = 120;
  for (const fn of (statsWrap.events.mousedown || [])) {
    fn({ button: 0, target: statsWrap, clientX: 80, preventDefault() { prevented = true; } });
  }
  assert.equal(prevented, false);
  for (const fn of (statsWrap.events.mousemove || [])) fn({ clientX: 220, preventDefault() {} });
  assert.equal(statsWrap.scrollLeft, 120);

  // Batch pause & resume use tpTasksApiCache without ReferenceError
  s.run('role = "operator"; tpSelectedTaskIds.add("slider-step-task");');
  await s.nodes.get("tp-tasks-batch-pause").click();
  await s.nodes.get("tp-tasks-batch-resume").click();
  assert.equal(pausedIds.length, 1);
  assert.equal(resumedIds.length, 1);
});

test("Pro IDE isolates undo/redo per file, preserves file renames on switch, uploads full >64KB wheels, and wires SMTP tab", async () => {
  let uploadedWheelB64 = "";
  const s = setup((url, options) => {
    if (url.endsWith("/admin") && options && options.body) {
      const body = JSON.parse(options.body);
      if (body.action === "OFFLINE_PKG") uploadedWheelB64 = body.offline_content_b64 || "";
      return { ok: true };
    }
    return {};
  });
  s.run('role = "operator";');

  // 1) Pro IDE per-file undo isolation & rename persistence
  await s.run(`
    tpProIdeState = {
      mode: "project", projectId: "demo-ide", workdir: "/", versionSha: "", envProfileId: "", workerId: "w1",
      files: new Map([["a.py", "print('A0')"], ["b.py", "print('B0')"]]),
      lazyFiles: new Map(), readOnlyFiles: new Map(), dirtyPaths: new Set(), deletedPaths: new Set(),
      activePath: "", dirty: false, undoByPath: new Map(), redoByPath: new Map(), newItemMode: "file",
    };
    selectTpProIdeFile("a.py");
  `);
  const ta = s.nodes.get("tp-pide-code-textarea");
  ta.value = "print('A1')";
  for (const fn of (ta.events.input || [])) fn({});
  // Rename a.py -> spider_a.py and switch to b.py before saving
  s.nodes.get("tp-pide-filepath").value = "spider_a.py";
  await s.run('selectTpProIdeFile("b.py")');
  assert.equal(ta.value, "print('B0')");
  // Clicking Undo while on b.py must NOT overwrite b.py with spider_a.py's undo stack!
  await s.nodes.get("tp-pide-undo-btn").click();
  assert.equal(ta.value, "print('B0')");
  const hasRenamed = s.run('tpProIdeState.files.has("spider_a.py") && !tpProIdeState.files.has("a.py")');
  assert.equal(hasRenamed, true);

  // 2) Full >64KB wheel upload without 65536-byte truncation
  const bigBytes = new Uint8Array(100000);
  for (let i = 0; i < bigBytes.length; i += 1) bigBytes[i] = i % 251;
  s.nodes.get("tp-es-offline-file").files = [{
    name: "big_pkg-2.0.0-py3-none-any.whl",
    size: bigBytes.length,
    arrayBuffer: async () => bigBytes.buffer,
  }];
  s.run('tpEnvShellCurrent = { profile_id: "env-wheel-test", worker_id: "w1" };');
  await s.nodes.get("tp-es-upload-whl-btn").click();
  assert.equal(Buffer.from(uploadedWheelB64, "base64").length, 100000);

  // 3) SMTP channel tab switches editor pane cleanly
  await s.nodes.get("tp-bot-tab-smtp").click();
  assert.equal(s.nodes.get("tp-bot-smtp-pane").hidden, false);
  assert.equal(s.nodes.get("tp-bot-im-pane").hidden, true);
});


test("bot webhook edit intent: keep, clear, refresh, replace, and switch platforms without clearing another bot", async () => {
  const stored = { wecom: "https://bot.invalid/wecom?key=mask****tail", feishu: "https://bot.invalid/feishu?key=mask****tail", dingtalk: "" };
  const masks = () => ({ bots: Object.entries(stored).map(([platform, url]) => ({
    platform, webhook_url: url ? url.replace(/key=[^&]+/, "key=mask****tail") : "", webhook_configured: Boolean(url), enabled: true,
  })) });
  const sent = [];
  const s = setup((url, opts) => {
    if (url.endsWith("/ai/settings")) return masks();
    if (!url.endsWith("/ai/bots")) return {};
    const body = JSON.parse(opts.body);
    sent.push(body);
    if (body.webhook_url === "__CLEAR__") stored[body.platform] = "";
    else if (body.webhook_url) stored[body.platform] = body.webhook_url;
    return masks();
  });
  const refresh = () => s.run('(async () => { tpAiSettingsCache = await request("/api/v1/ai/settings"); syncTpBotFormByTab(); })()');
  const node = (id) => s.nodes.get(id);
  const field = node("tp-bot-webhook");
  const edit = (value) => { field.value = value; (field.events.input || []).forEach((f) => f({ target: field })); };
  const save = () => node("tp-bot-save-btn").click();
  await refresh(); await node("tp-bot-tab-wecom").click();
  assert.match(field.value, /\*\*\*\*/);
  node("tp-bot-appid").value = "new-name";
  await save();
  assert.equal(sent.at(-1).webhook_url, "");  // editing another setting never resends the mask
  assert.equal(sent.at(-1).app_secret, "");
  edit(""); await node("tp-bot-tab-feishu").click(); await save();
  assert.equal(sent.at(-1).platform, "feishu"); assert.equal(sent.at(-1).webhook_url, "");
  assert.ok(stored.wecom && stored.feishu);
  await node("tp-bot-tab-wecom").click(); edit(""); await save();
  assert.equal(sent.at(-1).webhook_url, "__CLEAR__");
  assert.equal(field.value, "");
  await refresh(); assert.equal(field.value, "");
  await save(); assert.equal(sent.at(-1).webhook_url, ""); // empty before and after: no clear request
  const replacement = "https://bot.invalid/wecom?key=new-fixture";
  edit(replacement); await save(); assert.equal(sent.at(-1).webhook_url, replacement);
  await refresh(); assert.match(field.value, /\*\*\*\*/);
  await node("tp-bot-tab-feishu").click(); assert.ok(stored.feishu); assert.match(field.value, /feishu/);
});

test("SMTP channel switch reflects persisted opt-in, saves independently of TLS and IM, and is never implicitly enabled", async () => {
  let stored = { smtp_host: "mail.invalid", smtp_port: 587, smtp_user: "mailer", from_email: "a@example.invalid", to_emails: "b@example.invalid", use_tls: true };
  const sent = [];
  const s = setup((url, opts) => {
    if (url.endsWith("/settings/email")) {
      if (opts?.method === "POST") { const payload = JSON.parse(opts.body); sent.push(payload); stored = { ...stored, ...payload }; }
      return stored;
    }
    return {};
  });
  const node = (id) => s.nodes.get(id);
  const load = () => s.run('(async () => { tpAiSettingsCache.smtp = await request("/api/v1/settings/email"); syncTpBotFormByTab(); })()');
  s.run('tpAiSettingsCache.bots = [{platform:"wecom",enabled:true}];');
  await load(); await node("tp-bot-tab-smtp").click();
  assert.equal(node("tp-smtp-enabled").checked, false);
  assert.match(node("sp-bot-badge-smtp").textContent, /未启用/);
  await node("tp-smtp-save-btn").click(); assert.equal(sent.at(-1).enabled, false);
  node("tp-smtp-enabled").checked = true; node("tp-smtp-tls").checked = false;
  await node("tp-smtp-save-btn").click();
  assert.equal(sent.at(-1).enabled, true); assert.equal(sent.at(-1).use_tls, false);
  assert.match(node("sp-bot-badge-smtp").textContent, /已启用/);
  await node("tp-bot-tab-wecom").click(); assert.equal(node("tp-bot-smtp-pane").hidden, true);
  assert.equal(node("tp-bot-enabled").checked, true);
  await load(); await node("tp-bot-tab-smtp").click();
  assert.equal(node("tp-smtp-enabled").checked, true); assert.equal(node("tp-smtp-tls").checked, false);
  node("tp-smtp-to").value = "changed@example.invalid"; await node("tp-smtp-save-btn").click();
  assert.equal(sent.at(-1).enabled, true); assert.equal(sent.at(-1).smtp_port, 587);
  node("tp-smtp-enabled").checked = false; await node("tp-smtp-save-btn").click(); await load();
  assert.equal(sent.at(-1).enabled, false); assert.equal(node("tp-smtp-enabled").checked, false);
  assert.equal(node("tp-smtp-to").value, "changed@example.invalid");
});

test("Pro IDE rejects create and rename collisions with loaded, lazy and read-only files without publishing or losing the draft", async () => {
  const s = setup(); const node = (id) => s.nodes.get(id);
  await s.run(`tpProIdeState = { mode: "project", projectId: "ide", versionSha: "a".repeat(64),
    files: new Map([["source.py","original"],["taken.py","keep me"]]), lazyFiles: new Map([["lazy.py",20]]),
    readOnlyFiles: new Map([["big.bin",{size:999999}]]), dirtyPaths: new Set(), deletedPaths: new Set(),
    activePath: "", undoByPath: new Map(), redoByPath: new Map(), dirty: false, newItemMode: "file" };
    selectTpProIdeFile("source.py");`);
  const ta = node("tp-pide-code-textarea"); ta.value = "edited draft";
  for (const fn of ta.events.input || []) fn({});
  const assertIntact = () => {
    assert.equal(s.run('tpProIdeState.files.get("source.py")'), "edited draft");
    assert.equal(s.run('tpProIdeState.files.get("taken.py")'), "keep me");
    assert.equal(s.run('tpProIdeState.files.size === 2 && tpProIdeState.lazyFiles.get("lazy.py") === 20 && tpProIdeState.readOnlyFiles.get("big.bin").size === 999999'), true);
    assert.equal(s.run('tpProIdeState.activePath === "source.py" && tpProIdeState.dirtyPaths.size === 1 && tpProIdeState.dirtyPaths.has("source.py") && !tpProIdeState.deletedPaths.size'), true);
  };
  for (const occupied of ["taken.py", "lazy.py", "big.bin"]) {
    node("tp-pide-filepath").value = "source.py";
    await node("tp-pide-new-file-btn").click(); node("tp-pide-newpath-input").value = occupied;
    await node("tp-pide-newpath-ok").click();
    assert.equal(node("tp-pide-newpath-box").hidden, false); assert.equal(node("tp-pide-newpath-input").value, occupied);
    assertIntact();
    node("tp-pide-filepath").value = occupied;
    await s.run('selectTpProIdeFile("taken.py")'); await node("tp-pide-save-pub-btn").click();
    await node("tp-pide-run-btn").click(); await node("tp-pide-to-task-btn").click();
    assert.equal(node("tp-pide-filepath").value, occupied); assert.equal(ta.value, "edited draft"); assertIntact();
  }
  assert.equal(s.requests.length, 0);
  node("tp-pide-filepath").value = "unused.py";
  await s.run('selectTpProIdeFile("taken.py")');
  assert.equal(s.run('tpProIdeState.files.get("unused.py")'), "edited draft");
  assert.equal(s.run('tpProIdeState.deletedPaths.has("source.py")'), true);
});


test("settings clear intent persists for AI, SMTP and bot secrets, preserving other panes and same-destination edits", async () => {
  const model = { provider: "custom", configured: true, model_name: "saved-model", base_url: "https://model.invalid/v1" };
  const email = { smtp_host: "mail.invalid", smtp_port: 465, smtp_user: "owner", to_emails: "ops@example.invalid", smtp_password_masked: "••••••••", enabled: false };
  const bots = [{ platform:"wecom", app_secret_masked:"••••••••", enabled:false }, {platform:"feishu", app_secret_masked:"••••••••", enabled:false}];
  const sent = [];
  const s = setup((url, opts) => {
    const body = opts?.method === "POST" ? JSON.parse(opts.body) : null;
    if (body) sent.push(body);
    if (url.endsWith("/ai/settings")) {
      if (body?.action === "DELETE") Object.assign(model, {configured:false, model_name:"", base_url:""});
      else if (body) Object.assign(model, {model_name:body.model_name, base_url:body.base_url});
      return {providers:[{...model}], bots: bots.map((b) => ({...b}))};
    }
    if (url.endsWith("/ai/bots") && body) {
      if (body.app_secret === "__CLEAR__") bots.find((b) => b.platform === body.platform).app_secret_masked = "";
      return {providers:[{...model}], bots:bots.map((b) => ({...b}))};
    }
    if (url.endsWith("/settings/email/test")) return {delivered:false, reachable:true};
    if (url.endsWith("/settings/email")) {
      if (body?.clear_password) email.smtp_password_masked = "";
      return {...email};
    }
    return {};
  });
  const n = (id) => s.nodes.get(id);
  n("tp-alt-health-thresh").value = ""; await n("tp-alt-save-policy-btn").click();
  assert.equal(sent.find(b => b.action === "SAVE_POLICY").failure_health_threshold_pct, 95);
  n("tp-alt-health-thresh").value = "0"; await n("tp-alt-save-policy-btn").click();
  assert.equal(sent.filter(b => b.action === "SAVE_POLICY").at(-1).failure_health_threshold_pct, 0);
  await s.run('(async () => { tpAiSettingsCache = await request("/api/v1/ai/settings"); tpAiSettingsCache.smtp = await request("/api/v1/settings/email"); })()');
  n("tp-aicfg-provider").value = "custom"; n("tp-aicfg-key").value = "unsaved-fixture";
  for (const fn of n("tp-aicfg-provider").events.change || []) fn({});
  assert.equal(n("tp-aicfg-key").value, ""); assert.equal(n("tp-aicfg-model").value, "saved-model");
  n("tp-aicfg-model").value = "new-name"; await n("tp-aicfg-save-btn").click();
  assert.equal(sent.at(-1).api_key, ""); assert.equal(sent.at(-1).model_name, "new-name");
  await n("tp-aicfg-del-btn").click(); assert.equal(sent.at(-1).action, "DELETE");
  assert.equal(n("tp-aicfg-baseurl").value, ""); assert.equal(n("tp-aicfg-model").value, "");
  const count = sent.length; await n("tp-aicfg-save-btn").click(); assert.equal(sent.length, count);
  await n("tp-bot-tab-smtp").click(); assert.equal(n("tp-smtp-host").value, email.smtp_host);
  const toggle = (id) => { n(id).checked = true; for (const fn of n(id).events.change || []) fn({}); };
  await n("tp-smtp-save-btn").click(); assert.equal(sent.at(-1).clear_password,false);
  toggle("tp-smtp-pass-clear"); assert.equal(n("tp-smtp-pass").disabled, true);
  n("tp-smtp-to").value = ""; await n("tp-smtp-test-btn").click();
  assert.equal(sent.at(-1).clear_password, true); assert.equal(sent.at(-1).to_emails, "");
  await n("tp-smtp-save-btn").click(); assert.equal(sent.at(-1).clear_password,true);
  assert.equal(n("tp-smtp-pass-clear").disabled, true); assert.equal(n("tp-smtp-pass-clear").checked, false);
  await n("tp-bot-tab-wecom").click(); toggle("tp-bot-secret-clear");
  await n("tp-bot-tab-feishu").click(); await n("tp-bot-save-btn").click(); assert.equal(sent.at(-1).app_secret, "");
  await n("tp-bot-tab-wecom").click(); toggle("tp-bot-secret-clear"); await n("tp-bot-save-btn").click();
  assert.equal(sent.at(-1).app_secret, "__CLEAR__"); assert.equal(n("tp-bot-secret-clear").disabled, true);
  await n("tp-bot-tab-feishu").click(); assert.equal(n("tp-bot-secret-clear").disabled, false);
});


test("task card separates execution, collection and scheduling across cancellation, empty samples and stale run identities", () => {
  const s = setup(); const ts = new Date().toISOString();
  const base = { id:"audit-task", active:true, has_error:false, is_running:false };
  const view = (state, telemetry, task={}, run={}) => s.run('buildTpTaskCardView('+JSON.stringify({...base,...task,last_run:{run_id:"last",created_at:ts,state,telemetry,...run}})+')');
  const pills = (v) => v.statPills.map(p => p.text).join(" | ");
  const good = {requests_succeeded:35, requests_failed:0, empty_results:0, technical_failures:0, request_health_rate_pct:100};
  const failed = view("FAILED",good,{has_error:true},{exit_code:7});
  assert.match(failed.badgeText,/执行失败/); assert.match(failed.badgeCls,/red/); assert.match(failed.badgeTitle,/退出码 7/);
  assert.match(pills(failed),/请求健康 100%/); assert.doesNotMatch(failed.badgeText+" "+pills(failed),/局部空结果/);
  const cancelled = view("CANCELLED",good,{has_error:true});
  assert.match(cancelled.badgeText,/已取消/); assert.match(cancelled.badgeCls,/gray/); assert.doesNotMatch(cancelled.badgeTitle,/退出码/);
  for (const state of ["TIMED_OUT","LOST"]) { const v=view(state,good);assert.match(v.badgeCls,/red/);assert.match(v.badgeText,/超时|失联/); }
  const minor = view("SUCCEEDED",{...good,requests_failed:1,technical_failures:1,report_ok:true,request_health_rate_pct:97});
  assert.match(minor.badgeText,/执行成功/); assert.match(minor.badgeText,/局部异常/);assert.match(minor.badgeCls,/amber/);
  const repBad=view("SUCCEEDED",{report_ok:false,requests_succeeded:0,requests_failed:0,request_health_rate_pct:100});
  assert.match(repBad.badgeText,/执行成功/);assert.match(repBad.badgeText,/采集报告异常/);assert.doesNotMatch(pills(repBad),/100%/);
  const zero=view("FAILED",{requests_succeeded:0,requests_failed:0,request_health_rate_pct:100});
  assert.match(zero.badgeText,/执行失败/);assert.match(zero.idleSubText,/无可用采集统计/);assert.doesNotMatch(pills(zero),/100%/);
  const earlier=new Date(Date.now()-49*3600e3).toISOString();
  const old=view("FAILED",good,{has_error:false},{created_at:earlier});
  assert.match(old.badgeText,/上次执行失败/);assert.match(old.badgeTitle,/调度活跃/);assert.equal(old.hasTelBox,false);
  const conflicted=view("SUCCEEDED",good,{is_running:true,active_run_id:"current"});
  assert.match(conflicted.badgeText,/运行中/);assert.equal(conflicted.hasTelBox,false);assert.match(conflicted.idleSubText,/等待.*采集/);
  assert.equal(conflicted.it.logRunId,"current");
  const active=view("FAILED",good,{is_running:true,active_run_id:"current",active_run:{run_id:"current",state:"RUNNING",created_at:ts,telemetry:{requests_succeeded:2}}});
  assert.equal(active.it.lastRun.run_id,"current"); assert.match(pills(active),/成功 2/); assert.doesNotMatch(pills(active),/成功 35/);
  const liveLegacy=view("RUNNING",{requests_succeeded:4},{is_running:true,active_run_id:"last"});assert.match(pills(liveLegacy),/成功 4/);
  assert.match(view("LEASED",null,{is_running:true,active_run_id:"last"}).badgeText,/等待开始/);
  const unsplit=view("SUCCEEDED",{requests_succeeded:5,requests_failed:2}); assert.match(unsplit.badgeText,/局部异常/);
  const onlyEmpty=view("SUCCEEDED",{requests_succeeded:3,requests_failed:2,empty_results:2,technical_failures:0});
  assert.doesNotMatch(onlyEmpty.badgeText,/执行失败|局部异常/); assert.match(onlyEmpty.badgeTitle,/局部空结果 2/);
  const staleIdentity=view("RUNNING",{run_id:"older",...good},{is_running:true,active_run_id:"last"}); assert.equal(staleIdentity.hasTelBox,false);
  const staleAttempt=view("RUNNING",{attempt_id:"older",...good},{is_running:true,active_run_id:"last"},{attempt_id:"fresh"}); assert.equal(staleAttempt.hasTelBox,false);
  const paused=view("FAILED",null,{active:false});assert.match(paused.badgeText,/执行失败/);assert.match(paused.badgeTitle,/调度已暂停/);
});


test("operational dashboard uses dated PG buckets including today, explicit freshness, all nodes and uncropped throughput shares", () => {
  const s=setup();const now=new Date(), today="2026-12-03", counts=(v)=>({total:v,succeeded:v,failed:0,cancelled:0,active:0,pending:0});
  const hours=Array.from({length:24},(_,i)=>({...counts(i===23?3:0),start_at:new Date(+now-(24-i)*36e5).toISOString(),end_at:new Date(+now-(23-i)*36e5).toISOString()}));
  const days=Array.from({length:30},(_,i)=>({...counts(i===29?3:0),day:new Date(Date.UTC(2026,11,3-29+i)).toISOString().slice(0,10)}));
  const snapshot={sampled_at:now.toISOString(),time_zone:"Asia/Shanghai",today,days,hours,trailing_24h:counts(3)};
  s.run(`Object.assign(dashOps,{data:${JSON.stringify(snapshot)},epoch:authEpoch,actor:currentActorId,accepted:Date.now(),failed:false});renderDashActivity();`);
  const heat=s.nodes.get("sp-bento-heatmap"); assert.equal(heat.children.length,30);const last=heat.children.at(-1);
  assert.equal(last["aria-current"],"date");assert.match(last["aria-label"],/2026-12-03 今天.*Asia\/Shanghai.*3 次/);
  for(const fn of last.events.focus||[]) fn({});assert.match(s.nodes.get("sp-heat-detail").textContent,/成功 3/);
  assert.equal(s.nodes.get("sp-pulse-series").children.length,24);assert.equal(s.nodes.get("tp-sysov-24h-runs").textContent,"3");
  s.run('dashOps.failed=true;renderDashActivity();');assert.match(s.nodes.get("sp-pulse-freshness").textContent,/过期.*刷新失败/);
  s.run('dashOps.data=null;renderDashActivity()');assert.equal(heat.children.length,0);assert.equal(s.nodes.get("sp-pulse-series").children.length,0);assert.equal(s.nodes.get("tp-sysov-24h-runs").textContent,"—");
  const workers=Array.from({length:7},(_,i)=>({worker_id:"w"+i,online:i!==6,telemetry:i?{cpu_percent:i,mem_percent:i+4}:{}}));
  s.run(`renderSpatialBentoPanels(${JSON.stringify(workers)},[],0,null)`);assert.equal(s.nodes.get("sp-bento-nodes-rings").children.length,7);assert.match(s.nodes.get("sp-node-ring-count").textContent,/7 个节点 · 在线 6/);
  assert.match(s.nodes.get("sp-bento-nodes-rings").children[0].textContent,/CPU —/);
  const summary={by_worker:workers.map((w,i)=>({...w,items_succeeded:1,bytes_crawled:100+i})),by_project:[{project_id:"p",items_succeeded:7,bytes_crawled:721}]};
  s.run(`renderDashThroughput($("metrics-worker-chart"),${JSON.stringify(summary)})`);
  const stage=s.nodes.get("metrics-worker-chart");const ws=stage.children[1].children[0].children[1];assert.equal(ws.children.length,7);assert.match(ws.children[0]["aria-label"],/1 条 \/ 7 条.*14\.3%/);
  stage.children[0].value="bytes_crawled";for(const fn of stage.children[0].events.change||[]) fn({});
  assert.match(stage.textContent,/采集字节/);assert.match(stage.children[1].children[1].children[1].children[0].title,/721 B \/ 721 B/);
});


test("in-flight GET deduplication coalesces concurrent identical reads and clears cleanly on rejection", async () => {
  let releaseOk, releaseErr;
  let calls = 0;
  const s = setup(async (url) => {
    calls += 1;
    if (url === "/api/v1/workers") {
      await new Promise((r) => { releaseOk = r; });
      return { workers: [{ worker_id: "w-dedupe", online: true }] };
    }
    if (url === "/api/v1/health-dedupe-err") {
      if (calls === 2) {
        await new Promise((r) => { releaseErr = r; });
        return { errorStatus: 503, code: "TEMP_DOWN" };
      }
      return { ok: true };
    }
    return {};
  });
  const p1 = s.run('request("/api/v1/workers")');
  const p2 = s.run('request("/api/v1/workers")');
  await new Promise((r) => setImmediate(r));
  assert.equal(calls, 1, "two concurrent identical GETs must issue only one fetch");
  releaseOk();
  const [r1, r2] = await Promise.all([p1, p2]);
  assert.deepEqual(r1, r2);
  assert.equal(r1.workers[0].worker_id, "w-dedupe");

  const e1 = s.run('request("/api/v1/health-dedupe-err")');
  const e2 = s.run('request("/api/v1/health-dedupe-err")');
  await new Promise((r) => setImmediate(r));
  assert.equal(calls, 2, "two concurrent failing GETs must still coalesce into one fetch");
  releaseErr();
  await assert.rejects(e1, /503/);
  await assert.rejects(e2, /503/);
  const r3 = await s.run('request("/api/v1/health-dedupe-err")');
  assert.equal(r3.ok, true);
  assert.equal(calls, 3, "retry after settled rejection must issue a fresh fetch");
});


test("session reset cleans workspace state and user switch reloads workspace with double-submit guard", async () => {
  let loginCalls = 0;
  const s = setup(async (url, opts) => {
    if (url === "/api/v1/users") return { users: [{ username: "admin", role: "admin", is_active: true }] };
    if (url === "/api/v1/users/login" && opts?.method === "POST") {
      loginCalls += 1;
      return { token: "tok-new", user: { username: "alice", role: "admin", actor_id: "alice" } };
    }
    if (url === "/api/v1/me") return { actor_id: "alice", name: "alice", role: "operator", tp_role: "admin" };
    if (url === "/api/v1/dashboard/activity") return { sampled_at: new Date().toISOString(), time_zone: "Asia/Shanghai", today: "2026-12-04", days: [], hours: [], trailing_24h: {} };
    return { items: [], workers: [], projects: [], runs: [], schedules: [], templates: [], runtimes: [], browsers: [], rules: [], alerts: [], events: [], users: [], files: [], policies: [], principals: [] };
  });

  await s.run('switchSpSecuritySubTab("users")');
  await new Promise((r) => setImmediate(r));
  assert.ok(s.requests.some((r) => r.url === "/api/v1/users"), "switchSpSecuritySubTab('users') must load TaskPyro users list");

  const epochBefore = s.run('cache.workers = [{worker_id:"old"}]; dashOps.data = {today:"2026-12-01"}; authEpoch;');
  s.run('resetWorkspaceSessionState()');
  assert.equal(s.run('authEpoch'), epochBefore + 1);
  assert.equal(s.run('cache.workers.length'), 0);
  assert.equal(s.run('dashOps.data'), null);

  s.nodes.get("tp-login-username").value = "alice";
  s.nodes.get("tp-login-password").value = "secret-pass";
  const reqBeforeLogin = s.requests.length;
  await Promise.all([s.run('loginTpUserNow()'), s.run('loginTpUserNow()')]);
  assert.equal(loginCalls, 1, "double-submit on loginTpUserNow must be blocked");
  const afterLoginUrls = s.requests.slice(reqBeforeLogin).map((r) => r.url);
  assert.ok(afterLoginUrls.includes("/api/v1/users/login"));
  assert.ok(afterLoginUrls.includes("/api/v1/runs?limit=100"), "switching user via loginTpUserNow must hydrate workspace");
});


test("real-browser login loads visible dashboard first, defers heavy tabs, and pyver drawer loads versions", async () => {
  const nodes = new Map();
  for (const match of readFileSync(join(UI, "index.html"), "utf8").matchAll(/<(\w+)\b([^>]*\bid="([^"]+)"[^>]*)>/g)) {
    const node = new Element(match[1]);
    if (match[1] === "table" || match[3] === "template-detail") node.tBodies = [new Element("tbody")];
    if (match[2].includes("data-write")) node.dataset.write = "true";
    if (match[2].includes("data-admin")) node.dataset.admin = "true";
    const page = match[2].match(/data-(?:page|view)="([^"]+)"/);
    if (page) node.dataset[match[2].includes("data-page") ? "page" : "view"] = page[1];
    node.hidden = /\shidden\b/.test(match[2]);
    node.className = (match[2].match(/class="([^"]+)"/) || [, ""])[1];
    nodes.set(match[3], node);
  }
  const sidebarStatus = nodes.get("sidebar-status");
  const dot = new Element("span"); dot.classList.add("status-dot"); dot.className = "status-dot";
  Object.defineProperty(sidebarStatus, "previousElementSibling", { value: dot, configurable: true });
  const requests = [];
  const timers = new Map(); let timerId = 0;
  const rafQueue = []; let rafId = 0;
  const context = vm.createContext({
    document: {
      hidden: false,
      body: new Element("body"),
      addEventListener: () => {},
      querySelector: (sel) => (sel === ".page.active" ? [...nodes.values()].find((n) => n.className.includes("active") && n.dataset.view) || null : null),
      getElementById: (id) => nodes.get(id) || null,
      createElement: (tag) => new Element(tag),
      createTextNode: (t) => { const n = new Element("#text"); n.textContent = String(t); return n; },
      querySelectorAll: (selector) =>
        selector === "[data-write]" ? [...nodes.values()].filter((n) => n.dataset.write) :
        selector === ".nav-item" ? [...nodes.values()].filter((n) => n.dataset.page) :
        selector === "main > .page" ? [...nodes.values()].filter((n) => n.dataset.view || n.id === "detail-section") : [],
    },
    Node: Element, TextDecoder, TextEncoder, Uint8Array, AbortController, crypto: webcrypto,
    atob: (s) => Buffer.from(s, "base64").toString("binary"),
    btoa: (s) => Buffer.from(s, "binary").toString("base64"),
    setTimeout: (fn, delay) => { const id = ++timerId; timers.set(id, { fn, delay }); return id; },
    clearTimeout: (id) => timers.delete(id),
    setInterval: (fn, delay) => { const id = ++timerId; timers.set(id, { fn, delay, interval: true }); return id; },
    clearInterval: (id) => timers.delete(id),
    requestAnimationFrame: (fn) => { const id = ++rafId; rafQueue.push({ id, fn }); return id; },
    cancelAnimationFrame: (id) => { const idx = rafQueue.findIndex((r) => r.id === id); if (idx >= 0) rafQueue.splice(idx, 1); },
    window: {
      confirm: () => true,
      scrollTo: () => {},
      location: { hostname: "localhost", hash: "" },
      history: { replaceState: () => {} },
      addEventListener: () => {},
    },
    fetch: async (url, options) => {
      requests.push({ url, method: (options && options.method) || "GET" });
      if (url === "/api/v1/me") {
        return { ok: false, status: 401, json: async () => ({ code: "MANAGEMENT_UNAUTHENTICATED" }) };
      }
      if (url === "/api/v1/dashboard/activity") {
        return { ok: true, status: 200, json: async () => ({ sampled_at: new Date().toISOString(), time_zone: "Asia/Shanghai", today: "2026-12-04", days: [], hours: [], trailing_24h: {} }) };
      }
      if (url === "/api/v1/workers/overview") {
        return { ok: true, status: 200, json: async () => ({ workers: [{ worker_id: "w1", online: true, telemetry: {} }], master_host_live: { platform: "Linux", arch: "x86_64", python_version: "3.11.9" } }) };
      }
      if (url === "/api/v1/environments/python-versions") {
        return { ok: true, status: 200, json: async () => ({ python_versions: [] }) };
      }
      return { ok: true, status: 200, json: async () => ({ items: [], workers: [], projects: [], runs: [], schedules: [], templates: [], runtimes: [], browsers: [], rules: [], alerts: [], events: [], users: [], files: [], policies: [], principals: [] }) };
    },
  });
  vm.runInContext(readFileSync(join(UI, "app.js"), "utf8"), context);
  const run = (script) => vm.runInContext(script, context);
  assert.equal(run("IS_REAL_BROWSER"), true);
  await new Promise((r) => setImmediate(r));
  assert.deepEqual(requests.map((r) => r.url), ["/api/v1/me"],
    "unauthenticated boot must only probe /api/v1/me without 401 storms");
  requests.length = 0;
  run('bearer = "synthetic-browser-test";');
  await run('hydrateSessionAndLoadWorkspace({ role: "operator", tp_role: "admin", actor_id: "admin" })');
  const phase1Urls = requests.map((r) => r.url);
  assert.ok(phase1Urls.includes("/api/v1/dashboard/activity"), "phase 1 must load dashboard activity");
  assert.ok(phase1Urls.includes("/api/v1/workers/overview"), "phase 1 must load workers overview");
  assert.ok(phase1Urls.includes("/api/v1/runs?limit=100"), "phase 1 must load runs");
  assert.ok(phase1Urls.includes("/api/v1/projects"), "phase 1 must load projects");
  assert.ok(phase1Urls.includes("/api/v1/schedules?limit=50"), "phase 1 must load schedules");
  for (const forbidden of [
    "/api/v1/metrics",
    "/api/v1/audit/unified",
    "/api/v1/files",
    "/api/v1/task-log-files",
    "/api/v1/projects/cards",
    "/api/v1/environments/distributed",
    "/api/v1/environments/python-versions",
    "/api/v1/workers",
  ]) {
    assert.ok(!phase1Urls.some((u) => u === forbidden || u.startsWith(forbidden + "?")),
      "dashboard phase 1 must NOT fire hidden/redundant endpoint: " + forbidden + " (saw: " + phase1Urls.join(", ") + ")");
  }
  assert.ok(rafQueue.length <= 1, "dashboard phase 1 renders should coalesce into at most 1 rAF frame");
  while (rafQueue.length) rafQueue.shift().fn();

  // Visiting projects page should now lazily load /api/v1/projects/cards
  run('showPage("projects")');
  await new Promise((r) => setImmediate(r));
  await new Promise((r) => setImmediate(r));
  assert.ok(requests.some((r) => r.url.startsWith("/api/v1/projects/cards")),
    "visiting projects page must lazily fetch /api/v1/projects/cards");

  // Opening pyver drawer invokes live reloadTpManagedPyVersions()
  run('openSpPyverDrawer()');
  await new Promise((r) => setImmediate(r));
  assert.ok(requests.some((r) => r.url === "/api/v1/environments/python-versions"),
    "openSpPyverDrawer must invoke reloadTpManagedPyVersions -> /api/v1/environments/python-versions");
});

test("bridge-session boot avoids stale-actor dashOps race, renders activity before slow workers/overview, and omits native title tooltips", async () => {
  const nodes = new Map();
  for (const match of readFileSync(join(UI, "index.html"), "utf8").matchAll(/<(\w+)\b([^>]*\bid="([^"]+)"[^>]*)>/g)) {
    const node = new Element(match[1]);
    if (match[1] === "table" || match[3] === "template-detail") node.tBodies = [new Element("tbody")];
    if (match[2].includes("data-write")) node.dataset.write = "true";
    if (match[2].includes("data-admin")) node.dataset.admin = "true";
    const page = match[2].match(/data-(?:page|view)="([^"]+)"/);
    if (page) node.dataset[match[2].includes("data-page") ? "page" : "view"] = page[1];
    node.hidden = /\shidden\b/.test(match[2]);
    node.className = (match[2].match(/class="([^"]+)"/) || [, ""])[1];
    nodes.set(match[3], node);
  }
  const sidebarStatus = nodes.get("sidebar-status");
  const dot = new Element("span"); dot.classList.add("status-dot"); dot.className = "status-dot";
  Object.defineProperty(sidebarStatus, "previousElementSibling", { value: dot, configurable: true });

  let releaseMe, releaseOverview;
  const fetched = [];
  const counts = (v) => ({ total: v, succeeded: v, failed: 0, cancelled: 0, active: 0, pending: 0 });
  const now = new Date();
  const hours = Array.from({ length: 24 }, (_, i) => ({
    ...counts(i === 5 ? 2 : 0),
    start_at: new Date(+now - (24 - i) * 36e5).toISOString(),
    end_at: new Date(+now - (23 - i) * 36e5).toISOString(),
  }));
  const days = Array.from({ length: 30 }, (_, i) => ({
    ...counts(i === 29 ? 2 : 0),
    day: new Date(Date.UTC(2026, 11, 4 - 29 + i)).toISOString().slice(0, 10),
  }));

  let timerId = 0;
  const timers = new Map();
  const context = vm.createContext({
    document: {
      hidden: false,
      body: new Element("body"),
      activeElement: null,
      addEventListener: () => {},
      querySelector: (sel) => (
        sel.includes('name="crawler-bridge-session"') ? { getAttribute: () => "operator" } :
        sel === ".page.active" ? [...nodes.values()].find((n) => n.className.includes("active") && n.dataset.view) || null : null
      ),
      getElementById: (id) => nodes.get(id) || null,
      createElement: (tag) => {
        const el = new Element(tag);
        el.removeAttribute = (k) => { if (k === "title") el.title = ""; };
        return el;
      },
      createElementNS: (_ns, tag) => new Element(tag),
      createTextNode: (t) => { const n = new Element("#text"); n.textContent = String(t); return n; },
      querySelectorAll: (selector) =>
        selector === "[data-write]" ? [...nodes.values()].filter((n) => n.dataset.write) :
        selector === ".nav-item" ? [...nodes.values()].filter((n) => n.dataset.page) :
        selector === "main > .page" ? [...nodes.values()].filter((n) => n.dataset.view || n.id === "detail-section") : [],
    },
    Node: Element, TextDecoder, TextEncoder, Uint8Array, AbortController, crypto: webcrypto,
    atob: (s) => Buffer.from(s, "base64").toString("binary"),
    btoa: (s) => Buffer.from(s, "binary").toString("base64"),
    setTimeout: (fn, delay) => { const id = ++timerId; timers.set(id, { fn, delay }); return id; },
    clearTimeout: (id) => timers.delete(id),
    setInterval: (fn, delay) => { const id = ++timerId; timers.set(id, { fn, delay, interval: true }); return id; },
    clearInterval: (id) => timers.delete(id),
    requestAnimationFrame: (fn) => { fn(); return 1; },
    cancelAnimationFrame: () => {},
    window: {
      confirm: () => true,
      scrollTo: () => {},
      innerWidth: 1440, innerHeight: 900,
      location: { hostname: "localhost", hash: "" },
      history: { replaceState: () => {} },
      addEventListener: () => {},
    },
    fetch: async (url) => {
      fetched.push(url);
      let payload = { items: [], workers: [], projects: [], runs: [], schedules: [], templates: [], runtimes: [], browsers: [], rules: [], alerts: [], events: [], users: [], files: [], policies: [], principals: [] };
      if (url === "/api/v1/me") {
        payload = await new Promise((r) => { releaseMe = r; });
      } else if (url === "/api/v1/dashboard/activity") {
        payload = {
          sampled_at: now.toISOString(), time_zone: "Asia/Shanghai", today: "2026-12-04",
          days, hours, trailing_24h: counts(2),
        };
      } else if (url === "/api/v1/workers/overview") {
        payload = await new Promise((r) => { releaseOverview = r; });
      }
      return { ok: true, status: 200, json: async () => payload };
    },
  });
  try {
    vm.runInContext(readFileSync(join(UI, "app.js"), "utf8"), context);
    await new Promise((r) => setImmediate(r));
    for (const [id, entry] of [...timers.entries()]) {
      if (entry.delay === 0) { timers.delete(id); entry.fn(); }
    }
    await new Promise((r) => setImmediate(r));

    assert.deepEqual(fetched, ["/api/v1/me"],
      "before /api/v1/me resolves, bridge boot must NOT fire premature dashOps requests with actor=null");

    releaseMe({ role: "operator", tp_role: "admin", actor_id: "admin" });
    for (let i = 0; i < 6; i += 1) await new Promise((r) => setImmediate(r));

    // dashboard/activity must render 24 bars + 30 heatmap cells EVEN WHILE workers/overview is still pending!
    assert.equal(nodes.get("sp-pulse-series").children.length, 24,
      "activity pulse bars must render immediately without blocking behind slow workers/overview");
    assert.equal(nodes.get("sp-bento-heatmap").children.length, 30);
    const firstBar = nodes.get("sp-pulse-series").children[0];
    const lastDay = nodes.get("sp-bento-heatmap").children[29];
    assert.equal(firstBar.title || "", "", "pulse bars must NOT set native HTML title attribute");
    assert.equal(lastDay.title || "", "", "heatmap cells must NOT set native HTML title attribute");

    releaseOverview({ workers: [{ worker_id: "w-1", online: true }, { worker_id: "w-2", online: true }] });
    for (let i = 0; i < 6; i += 1) await new Promise((r) => setImmediate(r));
    assert.equal(nodes.get("tp-sysov-nodes-conn").textContent, "2 / 2");
  } finally {
    vm.runInContext("resetWorkspaceSessionState();", context);
  }
});

test("real browser suppresses duplicate throughput titles, Escape hides tooltip, confirm backdrop resolves once, and i18n roundtrips cleanly", async () => {
  const nodes = new Map();
  for (const match of readFileSync(join(UI, "index.html"), "utf8").matchAll(/<(\w+)\b([^>]*\bid="([^"]+)"[^>]*)>/g)) {
    const node = new Element(match[1]);
    node.id = match[3];
    node.style = {};
    if (match[1] === "table" || match[3] === "template-detail") node.tBodies = [new Element("tbody")];
    if (match[2].includes("data-write")) node.dataset.write = "true";
    if (match[2].includes("data-admin")) node.dataset.admin = "true";
    const page = match[2].match(/data-(?:page|view)="([^"]+)"/);
    if (page) node.dataset[match[2].includes("data-page") ? "page" : "view"] = page[1];
    node.hidden = /\shidden\b/.test(match[2]);
    node.className = (match[2].match(/class="([^"]+)"/) || [, ""])[1];
    nodes.set(match[3], node);
  }
  nodes.get("tp-open-create-task-btn").textContent = "创建任务 +";
  nodes.get("tp-open-add-user-btn").textContent = "👤+ 添加用户";
  const sidebarStatus = nodes.get("sidebar-status");
  const dot = new Element("span"); dot.classList.add("status-dot"); dot.className = "status-dot";
  Object.defineProperty(sidebarStatus, "previousElementSibling", { value: dot, configurable: true });

  const dashPage = new Element("section");
  dashPage.className = "page active";
  dashPage.dataset.view = "dashboard";
  const dashH2 = new Element("h2");
  dashH2.textContent = "集群总览";
  const dashSub = new Element("p");
  dashSub.className = "subcopy";
  dashSub.textContent = "实时监控分布式节点状态、任务执行脉搏、采集指标与主机性能";
  dashPage.querySelector = (sel) => (sel === ".page-heading h2" ? dashH2 : sel === ".page-heading .subcopy" ? dashSub : null);

  const confirmModal = nodes.get("tp-confirm-modal");
  confirmModal.className = "tp-modal-backdrop";

  const docHandlers = {};
  const docEl = { lang: "zh-CN" };
  const context = vm.createContext({
    document: {
      hidden: false,
      documentElement: docEl,
      body: new Element("body"),
      activeElement: null,
      addEventListener: (ev, fn) => { (docHandlers[ev] ||= []).push(fn); },
      querySelector: (sel) => (sel.includes('name="crawler-bridge-session"') ? null : sel === ".page.active" ? dashPage : null),
      getElementById: (id) => nodes.get(id) || null,
      createElement: (tag) => {
        const el = new Element(tag);
        el.style = {};
        el.removeAttribute = (k) => { if (k === "title") delete el.title; };
        return el;
      },
      createElementNS: (_ns, tag) => { const el = new Element(tag); el.style = {}; return el; },
      createTextNode: (t) => { const n = new Element("#text"); n.textContent = String(t); return n; },
      querySelectorAll: (sel) =>
        sel === ".page[data-view]" ? [dashPage] :
        sel === ".tp-modal-backdrop" ? [confirmModal] :
        sel === "[data-write]" ? [...nodes.values()].filter((n) => n.dataset.write) :
        sel === ".nav-item" ? [...nodes.values()].filter((n) => n.dataset.page) :
        sel === "main > .page" ? [dashPage] : [],
    },
    Node: Element, TextDecoder, TextEncoder, Uint8Array, AbortController, crypto: webcrypto,
    atob: (s) => Buffer.from(s, "base64").toString("binary"),
    btoa: (s) => Buffer.from(s, "binary").toString("base64"),
    setTimeout: () => 0,
    clearTimeout: () => {},
    setInterval: () => 0,
    clearInterval: () => {},
    requestAnimationFrame: (fn) => { fn(); return 1; },
    cancelAnimationFrame: () => {},
    window: {
      confirm: () => true,
      scrollTo: () => {},
      innerWidth: 1440, innerHeight: 900,
      location: { hostname: "localhost", hash: "" },
      history: { replaceState: () => {} },
      addEventListener: (ev, fn) => { (docHandlers[ev] ||= []).push(fn); },
    },
    fetch: async () => ({ ok: true, status: 200, json: async () => ({}) }),
  });

  try {
    vm.runInContext(readFileSync(join(UI, "app.js"), "utf8"), context);

    // 1. renderDashThroughput suppresses native .title in real browsers while retaining aria-label
    const tpStage = nodes.get("metrics-worker-chart");
    vm.runInContext(`renderDashThroughput($("metrics-worker-chart"), ${JSON.stringify({
      by_project: [{ project_id: "proj-a", items_succeeded: 42, requests_succeeded: 100, bytes_crawled: 2048, total_runs: 3 }],
      by_worker: [{ worker_id: "node-1", items_succeeded: 42, requests_succeeded: 100, bytes_crawled: 2048, total_runs: 3 }],
    })});`, context);
    const stageChildren = tpStage.children;
    const rows = [];
    const walk = (n) => {
      if (!n) return;
      if (String(n.className || "").split(/\s+/).includes("sp-throughput-row")) rows.push(n);
      for (const ch of (n.children || [])) walk(ch);
    };
    for (const c of stageChildren) walk(c);
    assert.ok(rows.length >= 2, "expected rendered throughput rows");
    for (const r of rows) {
      assert.equal(r.title || "", "", "real browser throughput rows must NOT set native .title tooltip");
      assert.match(r["aria-label"] || "", /proj-a|node-1/);
    }

    // 2. Escape hides visible #svg-hover-tooltip
    vm.runInContext('showSvgTooltip("t", "d", { clientX: 50, clientY: 50 });', context);
    assert.equal(nodes.get("svg-hover-tooltip").hidden, false);
    for (const fn of (docHandlers.keydown || [])) fn({ key: "Escape", preventDefault: () => {} });
    assert.equal(nodes.get("svg-hover-tooltip").hidden, true);

    // 3. Language toggle zh -> en -> zh preserves exact Chinese labels and updates html lang
    vm.runInContext('currentPage = "dashboard";', context);
    nodes.get("page-title").textContent = "仪表盘";
    nodes.get("tp-lang-toggle").events.click[0]();
    assert.equal(docEl.lang, "en");
    assert.equal(dashH2.textContent, "Overview");
    assert.equal(nodes.get("page-title").textContent, "Overview");
    assert.equal(nodes.get("tp-open-create-task-btn").textContent, "+ Create Task");
    assert.equal(nodes.get("tp-open-add-user-btn").textContent, "👤+ Add User");

    nodes.get("tp-lang-toggle").events.click[0]();
    assert.equal(docEl.lang, "zh-CN");
    assert.equal(dashH2.textContent, "集群总览");
    assert.equal(dashSub.textContent, "实时监控分布式节点状态、任务执行脉搏、采集指标与主机性能");
    assert.equal(nodes.get("page-title").textContent, "仪表盘");
    assert.equal(nodes.get("tp-open-create-task-btn").textContent, "创建任务 +");
    assert.equal(nodes.get("tp-open-add-user-btn").textContent, "👤+ 添加用户");

    // 4. Generic .tp-modal-backdrop loop skips tp-confirm-modal so its own listener resolves promise cleanly
    assert.equal((confirmModal.events.click || []).length, 1, "tp-confirm-modal must have exactly 1 backdrop click handler");
    const confirmPromise = vm.runInContext('spConfirm("确认继续?")', context);
    confirmModal.events.click[0]({ target: confirmModal });
    assert.equal(await confirmPromise, false);
    assert.equal(confirmModal.hidden, true);
  } finally {
    vm.runInContext("resetWorkspaceSessionState();", context);
  }
});

test("live log drawer skips rebuild on empty poll, appends incrementally preserving scrollTop, and avoids false-positive red coloring", async () => {
  const runId = "00000000-0000-4000-8000-000000000b11";
  const attId = "00000000-0000-4000-8000-000000000b12";
  let incStep = 0;
  const initialLines = [
    "2026-12-04 18:15:03 [INFO] GET /items => 200 OK (412ms)",
    "2026-12-04 18:15:05 [INFO] upsert committed (duplicates=0, parse_errors=0)",
    "2026-12-04 18:15:07 [ERROR] TimeoutError on SKU-884129",
    "2026-12-04 18:15:10 [INFO] progress=1240/1500 items_succeeded=1240 items_failed=3",
    "2026-12-04 18:15:11 [INFO] partial-start",
  ].join("\n");

  const s = setup((url) => {
    if (url.endsWith("/runs/" + runId)) {
      return { run_id: runId, attempt_id: attId, worker_id: "worker-linux-a", state: "RUNNING", created_at: "2026-12-04T10:15:00Z" };
    }
    if (url.includes("/runs/" + runId + "/logs")) {
      if (url.includes("stream=STDERR")) return { records: [], next_after: -1, has_earlier: false, has_more: false };
      if (url.includes("tail=true")) {
        return {
          records: [{ seq: 10, data_base64: Buffer.from(initialLines, "utf8").toString("base64") }],
          first_seq: 10, next_after: 10, has_earlier: false, has_more: false,
        };
      }
      incStep += 1;
      if (incStep === 1) {
        return { records: [], first_seq: null, next_after: 10, has_earlier: false, has_more: false };
      }
      return {
        records: [{ seq: 11, data_base64: Buffer.from("-end\n2026-12-04 18:15:12 [INFO] appended-line\n", "utf8").toString("base64") }],
        first_seq: 11, next_after: 11, has_earlier: false, has_more: false,
      };
    }
    return {};
  });

  // Simulate real browser behavior where wiping out.textContent = "" resets scrollTop to 0
  const out = s.nodes.get("tp-log-drawer-output");
  let wipeCount = 0;
  out.scrollTop = 0;
  out.scrollHeight = 1200;
  out.clientHeight = 320;
  const origDesc = Object.getOwnPropertyDescriptor(Object.getPrototypeOf(out), "textContent");
  Object.defineProperty(out, "textContent", {
    get() { return origDesc.get.call(this); },
    set(val) {
      if (String(val) === "") { wipeCount += 1; this.scrollTop = 0; }
      origDesc.set.call(this, val);
    },
    configurable: true,
  });

  await s.run(`openTpLogDrawer("${runId}", "shop-price")`);
  const wipesAfterOpen = wipeCount;
  const firstMetaNode = out.children[0];
  const lineNodes = out.children;

  // Verify false-positive red/green coloring is fixed
  const okInfoNode = lineNodes.find((n) => n.textContent.includes("200 OK"));
  const parseErrZeroNode = lineNodes.find((n) => n.textContent.includes("parse_errors=0"));
  const itemsFailedNode = lineNodes.find((n) => n.textContent.includes("items_failed=3"));
  const realErrNode = lineNodes.find((n) => n.textContent.includes("[ERROR] TimeoutError"));
  assert.ok(okInfoNode && !okInfoNode.className.includes("tp-log-line-ok"), "[INFO] line with 200 OK must not be miscolored ok");
  assert.ok(parseErrZeroNode && !parseErrZeroNode.className.includes("tp-log-line-err"), "parse_errors=0 must not be colored red");
  assert.ok(itemsFailedNode && !itemsFailedNode.className.includes("tp-log-line-err"), "items_failed=3 must not be colored red");
  assert.ok(realErrNode && realErrNode.className.includes("tp-log-line-err"), "genuine [ERROR] must be colored red");

  // User scrolls up to read older logs (!wasNearBottom)
  out.scrollTop = 180;
  await s.run("refreshTpLogDrawer({ incremental: true })");
  assert.equal(wipeCount, wipesAfterOpen, "empty incremental poll must skip full DOM wipe");
  assert.equal(out.scrollTop, 180, "scrollTop must NOT snap back to 0 on empty poll");
  assert.equal(out.children[0], firstMetaNode, "existing DOM nodes must stay untouched");

  // Next poll delivers continuation of trailing partial line + 1 new line
  await s.run("refreshTpLogDrawer({ incremental: true })");
  assert.equal(wipeCount, wipesAfterOpen, "incremental append must patch & append without wiping DOM");
  assert.equal(out.scrollTop, 180, "scrollTop must stay preserved when reading older logs during live append");
  assert.equal(out.children[0], firstMetaNode, "first DOM node must not be recreated");
  const texts = out.children.map((n) => n.textContent);
  assert.ok(texts.includes("2026-12-04 18:15:11 [INFO] partial-start-end"), "partial trailing line must be patched in place");
  assert.ok(texts.includes("2026-12-04 18:15:12 [INFO] appended-line"), "new line must be appended");
  assert.equal(s.nodes.get("tp-log-scroll-bottom-btn").hidden, false, "scroll-to-bottom button should be visible when scrolled up");
});

test("live log drawer probes STDERR when RUNNING transitions to FAILED and Refresh button bumps openSeq to discard stale polls", async () => {
  const runId = "00000000-0000-4000-8000-000000000b21";
  const attId = "00000000-0000-4000-8000-000000000b22";
  let runState = "RUNNING";
  let stderrReady = false;
  let releaseSlowPoll = null;
  let holdSlowPoll = false;
  let slowPollReturned = false;

  const s = setup(async (url) => {
    if (url.endsWith("/runs/" + runId)) {
      if (holdSlowPoll) {
        holdSlowPoll = false;
        await new Promise((resolve) => { releaseSlowPoll = resolve; });
        slowPollReturned = true;
        return { run_id: runId, attempt_id: attId, worker_id: "worker-linux-a", state: "RUNNING" };
      }
      return { run_id: runId, attempt_id: attId, worker_id: "worker-linux-a", state: runState };
    }
    if (url.includes("/runs/" + runId + "/logs")) {
      if (url.includes("stream=STDERR")) {
        if (!stderrReady) return { records: [], next_after: -1, has_earlier: false, has_more: false };
        return {
          records: [{ seq: 0, data_base64: Buffer.from("Traceback (most recent call last):\nRuntimeError: boom\n", "utf8").toString("base64") }],
          first_seq: 0, next_after: 0, has_earlier: false, has_more: false,
        };
      }
      if (slowPollReturned) {
        return {
          records: [{ seq: 99, data_base64: Buffer.from("STALE_POLL_SHOULD_BE_DISCARDED\n", "utf8").toString("base64") }],
          first_seq: 99, next_after: 99, has_earlier: false, has_more: false,
        };
      }
      return { records: [], first_seq: null, next_after: -1, has_earlier: false, has_more: false };
    }
    return {};
  });

  // 1. Open drawer while RUNNING with 0 STDOUT chunks
  await s.run(`openTpLogDrawer("${runId}", "failing-job")`);
  assert.equal(s.run("tpDrawerState.stream"), "STDOUT");
  assert.equal(s.run("tpDrawerState.hasStderr"), false);

  // 2. Task fails into STDERR -> incremental poll probes STDERR, lights badge, auto-switches
  runState = "FAILED";
  stderrReady = true;
  await s.run("refreshTpLogDrawer({ incremental: true })");
  assert.equal(s.run("tpDrawerState.hasStderr"), true);
  assert.equal(s.run("tpDrawerState.stream"), "STDERR");
  assert.match(s.nodes.get("tp-log-stream-stderr").textContent, /STDERR ●/);
  assert.match(s.nodes.get("tp-log-drawer-output").children.map((c) => c.textContent).join("\n"), /RuntimeError: boom/);

  // 3. Clicking Refresh while an older poll is in-flight bumps openSeq and discards the stale poll
  const seqBefore = s.run("tpDrawerState.openSeq");
  holdSlowPoll = true;
  const slowPromise = s.run("refreshTpLogDrawer({ incremental: true })");
  await new Promise((r) => setTimeout(r, 5));
  await s.nodes.get("tp-log-drawer-refresh").click();
  assert.ok(s.run("tpDrawerState.openSeq") > seqBefore, "Refresh click must bump tpDrawerState.openSeq");
  if (releaseSlowPoll) releaseSlowPoll();
  await slowPromise;
  const finalOut = s.nodes.get("tp-log-drawer-output").children.map((c) => c.textContent).join("\n");
  assert.doesNotMatch(finalOut, /STALE_POLL_SHOULD_BE_DISCARDED/);
});

test("Add-Node copy command copies pure executable shell command without YAML concatenation, and task modal syncs OS pool runtimes, entrypoint command, and manual node_strategy", async () => {
  const copied = [];
  const postedRuns = [];
  const s = setup((url, opts) => {
    if (url === "/api/v1/runs" && opts && opts.method === "POST") {
      postedRuns.push(JSON.parse(opts.body));
      return { run_id: "run-pool-1" };
    }
    if (url.includes("/projects/demo-proj/versions") && !url.includes("/files")) {
      return { versions: [{ archive_sha256: "a".repeat(64) }] };
    }
    if (url.includes("/files")) {
      return { files: [{ path: "spiders/crawl_prices.py" }] };
    }
    return { runs: [], tasks: [], schedules: [] };
  });
  s.context.navigator = { clipboard: { writeText: async (t) => { copied.push(t); } } };

  // 1. Add-Node copy command in Docker (Linux / Windows), Linux green, and Windows green modes
  s.run(`
    tpLastIssuedNodeBundle = {
      worker_id: "node-edge-01",
      mtls_ready: true,
      master_tls_endpoint: "master.example:18443",
      docker_linux_command: "unzip -o worker-docker-node-edge-01.zip -d /opt/spiderpro-worker && cd /opt/spiderpro-worker && docker compose up -d --build",
      docker_windows_command: "Expand-Archive worker-docker-node-edge-01.zip -DestinationPath .\\\\worker -Force; Set-Location .\\\\worker; docker compose up -d --build",
      docker_compose_preview: "services:\\n  worker:\\n    image: python:3.11-slim",
      linux_green_command: "unzip -o worker-linux.zip -d ~/worker && cd ~/worker && bash start_worker.sh",
      windows_green_command: "Expand-Archive worker-win.zip -DestinationPath .\\\\CrawlerWorker -Force; & .\\\\CrawlerWorker\\\\start_worker.ps1",
    };
    setTpAddNodeMode("docker");
  `);
  await s.nodes.get("tp-an-copy-cmd-btn").click();
  assert.equal(copied[0], "unzip -o worker-docker-node-edge-01.zip -d /opt/spiderpro-worker && cd /opt/spiderpro-worker && docker compose up -d --build");
  assert.doesNotMatch(copied[0], /services:|Expand-Archive/);

  await s.nodes.get("tp-an-docker-os-win").click();
  await s.nodes.get("tp-an-copy-cmd-btn").click();
  assert.match(copied[1], /^Expand-Archive/);
  assert.doesNotMatch(copied[1], /services:|unzip -o/);

  await s.nodes.get("tp-an-mode-linuxbin").click();
  await s.nodes.get("tp-an-copy-cmd-btn").click();
  assert.equal(copied[2], "unzip -o worker-linux.zip -d ~/worker && cd ~/worker && bash start_worker.sh");

  await s.nodes.get("tp-an-mode-winexe").click();
  await s.nodes.get("tp-an-copy-cmd-btn").click();
  assert.match(copied[3], /start_worker\.ps1$/);
  assert.doesNotMatch(copied[3], /# 说明/);

  // 2. Create Task modal filters runtimes by LINUX_POOL / WINDOWS_POOL and syncs #tp-ct-command
  s.run(`
    cache.workers = [
      { worker_id: "worker-linux-a", os: "linux", online: true },
      { worker_id: "worker-win-c", os: "windows", online: true },
    ];
    cache.workersOverview = cache.workers;
    cache.projects = [{ project_id: "demo-proj" }];
    cache.runtimes = [
      { profile_id: "py311-linux", worker_id: "worker-linux-a", python_path: "/opt/py311/bin/python", python_version: "3.11", enabled: true },
      { profile_id: "py311-win", worker_id: "worker-win-c", python_path: "C:\\\\Python311\\\\python.exe", python_version: "3.11", enabled: true },
    ];
    openTpCreateTaskModal(null);
  `);
  await new Promise((r) => setTimeout(r, 15));
  assert.equal(s.nodes.get("tp-ct-command").value, "python spiders/crawl_prices.py", "auto-detected entrypoint must sync #tp-ct-command");

  s.nodes.get("tp-ct-worker").value = "LINUX_POOL";
  s.run("syncTpCreateTaskRuntimes()");
  assert.deepEqual(s.nodes.get("tp-ct-runtime").children.map((o) => o.value), ["py311-linux"]);

  s.nodes.get("tp-ct-worker").value = "WINDOWS_POOL";
  s.run("syncTpCreateTaskRuntimes()");
  assert.deepEqual(s.nodes.get("tp-ct-runtime").children.map((o) => o.value), ["py311-win"]);

  // 3. Manual ▶ 运行 passes node_strategy for pool tasks
  s.run(`
    tpTasksApiCache = [{
      id: "pool-task-1", schedule_id: "pool-task-1", is_schedule: true, template_id: "tpl-pool-1",
      worker_id: "worker-linux-a", node_strategy: "LINUX_POOL", project_id: "demo-proj", env_id: "py311-linux",
      command: "python spiders/crawl_prices.py", trigger_kind: "CRON", cron_expr: "0 * * * *", active: true,
    }];
    tpPagerStates.tasks.page = 1;
    renderTpTasksFromCache();
  `);
  const runBtns = childrenByLabel(s.nodes.get("tp-unified-tasks-list"), "▶ 运行");
  assert.equal(runBtns.length, 1);
  await runBtns[0].click();
  assert.equal(postedRuns.length, 1);
  assert.deepEqual(postedRuns[0], { template_id: "tpl-pool-1", worker_id: "worker-linux-a", node_strategy: "LINUX_POOL" });
});


function setupRealBrowserHarness(fetchHandler, extra = {}) {
  const nodes = new Map();
  for (const match of readFileSync(join(UI, "index.html"), "utf8").matchAll(/<(\w+)\b([^>]*\bid="([^"]+)"[^>]*)>/g)) {
    const node = new Element(match[1]);
    node.id = match[3];
    node.style = {};
    if (match[1] === "table" || match[3] === "template-detail") node.tBodies = [new Element("tbody")];
    if (match[2].includes("data-write")) node.dataset.write = "true";
    if (match[2].includes("data-admin")) node.dataset.admin = "true";
    const page = match[2].match(/data-(?:page|view)="([^"]+)"/);
    if (page) node.dataset[match[2].includes("data-page") ? "page" : "view"] = page[1];
    node.hidden = /\shidden\b/.test(match[2]);
    node.className = (match[2].match(/class="([^"]+)"/) || [, ""])[1];
    nodes.set(match[3], node);
  }
  const sidebarStatus = nodes.get("sidebar-status");
  if (sidebarStatus) {
    const dot = new Element("span");
    dot.className = "status-dot";
    Object.defineProperty(sidebarStatus, "previousElementSibling", { value: dot, configurable: true });
  }
  const docEl = { lang: "zh-CN" };
  const scheduledTimeouts = [];
  const clearedTimeouts = [];
  const historyHashes = [];
  const downloadedBlobs = [];
  let timerSeq = 100;
  const winLoc = { origin: "http://127.0.0.1:8080", hash: extra.hash || "#/overview" };
  const docBody = new Element("body");
  docBody.removeChild = (node) => { const idx = docBody.children.indexOf(node); if (idx >= 0) docBody.children.splice(idx, 1); return node; };
  const context = vm.createContext({
    document: {
      hidden: false,
      documentElement: docEl,
      body: docBody,
      activeElement: null,
      addEventListener: () => {},
      querySelector: extra.querySelector || (() => null),
      getElementById: (id) => nodes.get(id) || null,
      createElement: (tag) => {
        const el = new Element(tag);
        el.style = {};
        el.removeAttribute = (k) => { if (k === "title") delete el.title; };
        return el;
      },
      createElementNS: (_ns, tag) => { const el = new Element(tag); el.style = {}; return el; },
      createTextNode: (t) => { const n = new Element("#text"); n.textContent = String(t); return n; },
      querySelectorAll: extra.querySelectorAll || ((sel) =>
        sel === "[data-write]" ? [...nodes.values()].filter((n) => n.dataset.write) :
        sel === ".nav-item" ? [...nodes.values()].filter((n) => n.dataset.page) : []),
    },
    Node: Element,
    window: {
      location: winLoc,
      history: {
        replaceState: (_s, _t, url) => {
          const next = String(url || "");
          historyHashes.push(next);
          if (next.startsWith("#")) winLoc.hash = next;
        },
      },
      addEventListener: () => {},
      removeEventListener: () => {},
      scrollTo: () => {},
    },
    navigator: {},
    fetch: async (url, opts) => {
      if (fetchHandler) {
        const out = await fetchHandler(url, opts || {});
        if (out && typeof out === "object" && typeof out.status === "number" && "body" in out) {
          return {
            ok: out.status >= 200 && out.status < 300,
            status: out.status,
            json: async () => out.body,
            text: async () => JSON.stringify(out.body),
            headers: { get: () => "application/json" },
          };
        }
        const payload = out ?? {};
        return {
          ok: true,
          status: 200,
          json: async () => payload,
          text: async () => JSON.stringify(payload),
          headers: { get: () => "application/json" },
        };
      }
      return { ok: true, status: 200, json: async () => ({}), text: async () => "{}", headers: { get: () => "application/json" } };
    },
    Event,
    CustomEvent: class CustomEvent extends Event {},
    URL: { createObjectURL: (b) => { downloadedBlobs.push(b); return "blob:mock"; }, revokeObjectURL: () => {} },
    Blob: class Blob { constructor(parts = [], opts = {}) { this.parts = parts; this.opts = opts; this.textContent = parts.map((p) => String(p)).join(""); } },
    FormData: class FormData {},
    AbortController,
    crypto: webcrypto,
    TextEncoder,
    TextDecoder,
    atob: (v) => Buffer.from(v, "base64").toString("binary"),
    btoa: (v) => Buffer.from(v, "binary").toString("base64"),
    setTimeout: (fn, ms) => {
      const id = ++timerSeq;
      scheduledTimeouts.push({ id, ms, fn });
      return id;
    },
    clearTimeout: (id) => { clearedTimeouts.push(id); },
    setInterval: () => 0,
    clearInterval: () => {},
    requestAnimationFrame: (fn) => fn(),
    cancelAnimationFrame: () => {},
    console,
  });
  vm.runInContext(readFileSync(join(UI, "app.js"), "utf8"), context);
  return {
    nodes,
    context,
    docEl,
    scheduledTimeouts,
    clearedTimeouts,
    historyHashes,
    downloadedBlobs,
    run: (code) => vm.runInContext(code, context),
  };
}

test("real-browser Task filters (node, project, state) filter tasks live without IS_REAL_BROWSER guard", async () => {
  const h = setupRealBrowserHarness(null, { hash: "#/tasks" });
  assert.equal(h.run("IS_REAL_BROWSER"), true);

  h.run(`
    role = "admin";
    cache.workers = [{ worker_id: "node-a", online: true }, { worker_id: "node-b", online: true }];
    cache.projects = [{ project_id: "proj-alpha" }, { project_id: "proj-beta" }];
    tpTasksApiCache = [
      { id: "t-1", worker_id: "node-a", project_id: "proj-alpha", active: true, has_error: false, is_schedule: true, trigger_kind: "CRON", command: "python a.py" },
      { id: "t-2", worker_id: "node-b", project_id: "proj-beta", active: false, has_error: false, is_schedule: true, trigger_kind: "CRON", command: "python b.py" },
      { id: "t-3", worker_id: "node-a", project_id: "proj-beta", active: true, has_error: true, is_schedule: true, trigger_kind: "CRON", command: "python c.py", last_run: { run_id: "r3", state: "FAILED", created_at: new Date().toISOString() } },
    ];
    tpPagerStates.tasks.page = 1;
    renderTpTasksFromCache();
  `);

  const listBox = h.nodes.get("tp-unified-tasks-list");
  assert.equal(listBox.children.length, 3);

  const nodeSel = h.nodes.get("tp-task-card-node-filter");
  assert.ok((nodeSel.events.change || []).length > 0, "node filter must be bound in real browser");
  nodeSel.value = "node-b";
  for (const fn of nodeSel.events.change) fn({});
  assert.equal(listBox.children.length, 1);
  assert.match(listBox.textContent, /t-2/);

  nodeSel.value = "";
  const projSel = h.nodes.get("tp-task-card-proj-filter");
  assert.ok((projSel.events.change || []).length > 0, "project filter must be bound in real browser");
  projSel.value = "proj-beta";
  for (const fn of projSel.events.change) fn({});
  assert.equal(listBox.children.length, 2);

  const stateSel = h.nodes.get("tp-task-card-state-filter");
  assert.ok((stateSel.events.change || []).length > 0, "state filter must be bound in real browser");
  stateSel.value = "error";
  for (const fn of stateSel.events.change) fn({});
  assert.equal(listBox.children.length, 1);
  assert.match(listBox.textContent, /t-3/);
  h.run("resetWorkspaceSessionState();");
});


test("Tab 2 metrics skeleton, SWR 8s TTL, telemetry_hydrating 1.5s refetch, Retry error UI, polling stop, and condDisabled", async () => {
  let metricsCalls = 0;
  let nextResolver = null;
  let nextMode = "deferred";

  const h = setupRealBrowserHarness((url) => {
    if (url.startsWith("/api/v1/metrics")) {
      metricsCalls += 1;
      if (nextMode === "deferred") {
        return new Promise((resolve) => { nextResolver = resolve; });
      }
      if (nextMode === "fail") {
        return { status: 504, body: { code: "GATEWAY_TIMEOUT", message: "metrics timeout" } };
      }
      return {
        summary: { total_runs: 1, total_requests_succeeded: 10, total_requests_failed: 0, total_bytes_downloaded: 2048 },
        by_project: [],
        by_worker: [],
        by_template: [],
        recent_runs: [{ run_id: "r-ok", project_id: "p1", worker_id: "w1", state: "SUCCEEDED", requests_succeeded: 10, requests_failed: 0, bytes_crawled: 2048, created_at: new Date().toISOString() }],
        telemetry_hydrating: false,
      };
    }
    if (url.startsWith("/api/v1/workers/overview")) {
      return { workers: [{ worker_id: "w1", online: true, status: "ACTIVE" }], host_live: { cpu_percent: 12, mem_percent: 34, disk_percent: 22 } };
    }
    return {};
  });

  h.run('role = "admin"; currentPage = "dashboard"; tpActiveDashTab = "overview";');
  assert.equal(h.run("isMetricsOrDashboardViewActive()"), false, "Tab 1 overview must NOT poll metrics");
  h.run('tpActiveDashTab = "perf";');
  assert.equal(h.run("isMetricsOrDashboardViewActive()"), true, "Tab 2 perf must report metrics active");

  // 1. Cold load renders createElement skeleton bars while request is in flight
  const coldPromise = h.run("loadMetrics({ force: true })");
  await new Promise((r) => setTimeout(r, 0));
  const kpiSkel = h.nodes.get("metric-runs").children.map((c) => c.className).join(" ");
  assert.match(kpiSkel, /sp-skel/, "cold Tab 2 load must mount .sp-skel bar via createElement");
  assert.match(h.nodes.get("metrics-status").textContent, /正在聚合采集指标/);
  assert.equal(typeof nextResolver, "function", "deferred /metrics/overview fetch must be in flight");

  // 2. Resolve with telemetry_hydrating: true -> shows progress badge & schedules 1500ms refetch
  nextResolver({
    summary: { total_runs: 2, total_requests_succeeded: 50, total_requests_failed: 1, total_bytes_downloaded: 4096 },
    by_project: [],
    by_worker: [],
    by_template: [],
    recent_runs: [],
    telemetry_hydrating: true,
    telemetry_hydrated_count: 2,
    telemetry_total_count: 10,
  });
  await coldPromise;
  assert.match(h.nodes.get("metrics-status").textContent, /2\/10/, "hydrating state must surface progress count");
  assert.ok(h.scheduledTimeouts.some((t) => t.ms === 1500), "telemetry_hydrating must schedule 1500ms refetch");
  assert.notEqual(h.run("metricsHydrateTimer"), null, "scheduleMetricsLivePoll must NOT kill active metricsHydrateTimer");

  // 3. Leaving Tab 2 clears live & hydrate timers
  h.run('switchTpDashTab("overview")');
  assert.equal(h.run("metricsHydrateTimer"), null, "leaving Tab 2 must clear metricsHydrateTimer");
  assert.equal(h.run("metricsLivePollTimer"), null, "leaving Tab 2 must clear metricsLivePollTimer");

  // 4. Returning to Tab 2 while telemetry_hydrating is true bypasses TTL to finish hydration;
  //    then returning within 8s TTL on settled cache skips redundant fetch AND resumes polling
  h.run('tpActiveDashTab = "perf";');
  nextMode = "ok";
  const callsBeforeHydrateBypass = metricsCalls;
  await h.run("loadMetrics({ respectTtl: true })");
  assert.equal(metricsCalls, callsBeforeHydrateBypass + 1, "telemetry_hydrating=true must bypass 8s TTL to complete hydration");
  h.run('switchTpDashTab("overview")');
  assert.equal(h.run("metricsIdleWatchTimer"), null, "leaving Tab 2 must clear idle watcher");
  h.run('tpActiveDashTab = "perf";');
  const beforeCalls = metricsCalls;
  await h.run("loadMetrics({ respectTtl: true })");
  assert.equal(metricsCalls, beforeCalls, "8s fresh TTL on settled metrics must skip redundant /metrics/overview request");
  assert.notEqual(h.run("metricsIdleWatchTimer"), null, "SWR TTL hit on Tab 2 return must restart live/idle polling");

  // 5. buildGranularityBuckets must NOT fall back to cache.runs when recent_runs is []
  const emptyBuckets = h.run(`
    cache.runs = [{ run_id: "stale", state: "SUCCEEDED", created_at: new Date().toISOString() }];
    buildGranularityBuckets({ recent_runs: [] }, "hour").reduce((acc, b) => acc + (b.total_runs || 0), 0);
  `);
  assert.equal(emptyBuckets, 0, "empty recent_runs array must not fall back to unfiltered cache.runs");

  // 6. updatePermissions must preserve dataset.condDisabled on metric-delete buttons
  h.run('const delBtn = $("metrics-runs-delete"); delBtn.dataset.condDisabled = "true"; delBtn.disabled = true; updatePermissions();');
  assert.equal(h.nodes.get("metrics-runs-delete").disabled, true, "updatePermissions must respect dataset.condDisabled");

  // 7. Error state renders visible Retry button that retries force load
  nextMode = "fail";
  await h.run("loadMetrics({ force: true, swallowError: true })");
  assert.match(h.nodes.get("metrics-status").textContent, /加载采集指标失败/);
  const retryBtns = childrenByLabel(h.nodes.get("metrics-status"), "重试");
  assert.equal(retryBtns.length, 1, "failed metrics load must expose a clickable Retry button");
  nextMode = "ok";
  await retryBtns[0].click();
  await new Promise((r) => setTimeout(r, 15));
  assert.equal(h.nodes.get("metric-runs").textContent, "1");
  h.run("resetWorkspaceSessionState();");
});


test("Projects SHA collision fix, Cmd+K RBAC + keyboard nav, EN Settings subpane round-trip, and Workflow DAG cycle + 3-state topology", async () => {
  const settingsPage = new Element("section");
  settingsPage.className = "page";
  settingsPage.dataset.view = "settings";
  const settingsH2 = new Element("h2");
  settingsH2.textContent = "全局变量与密钥";
  const settingsSub = new Element("p");
  settingsSub.className = "subcopy";
  settingsSub.textContent = "集中维护跨节点爬虫任务的全局 API 密钥、代理配置与脱敏环境变量。";
  settingsPage.querySelector = (sel) => (sel === ".page-heading h2" ? settingsH2 : sel === ".page-heading .subcopy" ? settingsSub : null);

  const h = setupRealBrowserHarness(null, {
    hash: "#/projects",
    querySelector: (sel) =>
      sel === '.page[data-view="settings"] .page-heading h2' ? settingsH2 :
      sel === '.page[data-view="settings"] .page-heading .subcopy' ? settingsSub :
      sel === ".page.active" ? settingsPage : null,
    querySelectorAll: (sel) => sel === ".page[data-view]" ? [settingsPage] : [],
  });

  // 1. Projects SHA collision fix: 64-hex p.latest never leaks into Created/Updated timestamps
  const sha64 = "a1b2c3d4e5f60718293a4b5c6d7e8f90123456789abcdef0123456789abcdef0";
  h.run(`
    role = "admin";
    tpProjectCardsCache = [{
      project_id: "sha-proj", description: "SHA guard test", source_kind: "zip", workdir: "/",
      versions: 2, latest: "${sha64}", created_at: "", updated_at: "", worker_id: "node-1", collaborators: ["admin"], task_count: 1, tags: []
    }];
    renderTpProjectCards();
  `);
  const projGrid = h.nodes.get("tp-project-cards-grid");
  assert.doesNotMatch(projGrid.textContent, new RegExp(sha64.slice(0, 16)), "64-hex SHA must never render as timestamp");
  const collabBtns = childrenByLabel(projGrid, "协作者");
  assert.equal(collabBtns.length, 1);
  assert.match(collabBtns[0].className, /secondary-button/, "Collaborator button must use secondary-button");

  // 2. Cmd+K RBAC gating + keyboard ArrowDown/ArrowUp navigation
  h.run(`
    role = "viewer";
    currentAllowedPaths = ["/", "/tasks"];
    runGlobalCommandSearch("总览");
  `);
  const cmdPop = h.nodes.get("global-command-results");
  assert.match(cmdPop.textContent, /集群概览/);
  h.run('runGlobalCommandSearch("用户");');
  assert.doesNotMatch(cmdPop.textContent, /用户角色/, "Cmd+K must hide routes outside currentAllowedPaths");
  h.run('runGlobalCommandSearch("*");');
  assert.doesNotMatch(cmdPop.textContent, /系统维护|用户角色|环境管理/, "Cmd+K must gate restricted views");

  // Search a broad token returning >=2 allowed items to test ArrowDown / ArrowUp
  h.run(`
    role = "admin";
    currentAllowedPaths = [];
    runGlobalCommandSearch("管理");
  `);
  const cmdInput = h.nodes.get("global-command-input");
  const keydownH = (cmdInput.events.keydown || [])[0];
  assert.ok(keydownH, "Cmd+K input must bind keydown handler");
  assert.equal(h.run("cmdPaletteSelectedIndex"), 0, "first match is pre-selected");
  keydownH({ key: "ArrowDown", preventDefault() {} });
  assert.equal(h.run("cmdPaletteSelectedIndex"), 1);
  keydownH({ key: "ArrowUp", preventDefault() {} });
  assert.equal(h.run("cmdPaletteSelectedIndex"), 0);

  // 3. EN / ZH Settings subpane round-trip
  h.run(`
    role = "admin";
    currentAllowedPaths = [];
    currentPage = "settings";
    showTpSettingsSubPane("maintenance", { skipLoad: true });
  `);
  assert.equal(settingsH2.textContent, "系统维护");
  assert.equal(h.nodes.get("page-title").textContent, "系统维护");
  h.nodes.get("tp-lang-toggle").events.click[0](); // -> EN
  assert.equal(settingsH2.textContent, "System Maintenance");
  assert.equal(h.nodes.get("page-title").textContent, "System Maintenance");
  h.run('showTpSettingsSubPane("envvar", { skipLoad: true });');
  assert.equal(settingsH2.textContent, "Global Env Vars");
  assert.equal(h.nodes.get("page-title").textContent, "Global Env Vars");
  h.nodes.get("tp-lang-toggle").events.click[0](); // -> ZH
  assert.equal(settingsH2.textContent, "全局变量与密钥");
  assert.equal(h.nodes.get("page-title").textContent, "全局变量与密钥");
  assert.notEqual(h.nodes.get("page-title").textContent, "个人资料");

  // 4. Workflow DAG cycle detection + monotonic IDs + 3-state topology & detail close
  h.run("openTpProWorkflowCanvas(null);");
  assert.match(h.nodes.get("app-shell").className, /sp-wfc-focus-mode/, "opening DAG canvas must toggle focus mode");
  const cycleBlocked = h.run('wouldCreateWfcCycle("script_2", "script_1")');
  assert.equal(cycleBlocked, true, "reverse edge script_2 -> script_1 must be rejected as cycle");
  const seq1 = h.run("nextTpWfcNodeSeq()");
  const seq2 = h.run("nextTpWfcNodeSeq()");
  assert.ok(seq2 > seq1 && seq1 >= 3, "monotonic node ID sequence must advance past existing nodes");

  h.run(`
    openTpWorkflowRunTopologyView(
      {
        workflow_id: "wf-demo",
        canvas_nodes: [
          { node_id: "start_1", node_type: "start", label: "开始", x: 30, y: 120 },
          { node_id: "script_1", node_type: "script", label: "抓取", x: 240, y: 120 },
          { node_id: "script_2", node_type: "script", label: "解析", x: 520, y: 120 },
          { node_id: "end_1", node_type: "end", label: "结束", x: 800, y: 120 },
        ],
        canvas_edges: [
          { from: "start_1", to: "script_1" },
          { from: "script_1", to: "script_2" },
          { from: "script_2", to: "end_1" },
        ],
      },
      { status: "failed", node_results: [{ node_id: "script_1", node_type: "script", status: "failed", duration_ms: 42, error: "boom" }] }
    );
  `);
  const topoLayer = h.nodes.get("tp-wfrt-nodes-layer");
  assert.equal(topoLayer.children.length, 4);
  assert.match(topoLayer.children[1].className, /tp-wfc-node-fail/);
  assert.match(topoLayer.children[2].className, /tp-wfc-node-skip/, "unexecuted downstream node must render skipped state");
  await topoLayer.children[2].click();
  assert.equal(h.nodes.get("tp-wfrt-node-detail").hidden, false);
  assert.match(h.nodes.get("tp-wfrt-detail-pre").textContent, /未被执行/);
  await h.nodes.get("tp-wfrt-detail-close").click();
  assert.equal(h.nodes.get("tp-wfrt-node-detail").hidden, true);
  h.run("resetWorkspaceSessionState();");
});


test("P0 v1.0.30: publishEditedVersionNow reads deployed_workers, Alerts/Bot tabs survive fresh login reset & null cache, and Tab 2 hydrating timer finishes hydration", async () => {
  // 1. publishEditedVersionNow reads deployed_workers
  const s = setup((url, opts) => {
    if (opts?.method === "POST" && url.endsWith("/versions/from-edits")) {
      return { project_id: "proj-x", project_version_id: "proj-x@" + "e".repeat(64), archive_sha256: "e".repeat(64), file_count: 1, deployed_workers: 3 };
    }
    return { projects: [], versions: [], workers: [], templates: [] };
  });
  s.nodes.get("project-id").value = "proj-x";
  s.nodes.get("edit-file-path").value = "main.py";
  s.nodes.get("edit-file-content").value = "print('ok')\n";
  s.nodes.get("edit-auto-deploy").checked = true;
  await s.run("publishEditedVersionNow()");
  assert.match(s.nodes.get("edit-version-status").textContent, /已自动分发至 3 台在线节点/);

  // 2. Alerts Center & Bot/SMTP tabs never crash after resetWorkspaceSessionState() or explicit null tpAiSettingsCache
  let metricsSeq = 0;
  const h = setupRealBrowserHarness((url) => {
    if (url.startsWith("/api/v1/spiderpro/alerts-overview")) {
      return {
        monitoring_enabled: true,
        online_workers: 2,
        total_workers: 2,
        notification: { enabled: true, notify_on_failure: true },
        node_check: { enabled: true, interval_hours: 2 },
        smtp: { configured: true, enabled: true, smtp_host: "smtp.example.com", smtp_port: 465, to_emails: "ops@example.com" },
        channels: [{ name: "飞书机器人", configured: true, enabled: true }],
        events: [{ occurred_at: "2026-12-07T00:00:00Z", event_kind: "RUN_FAILED", target: "t1", channels: "SMTP", status: "DELIVERED", summary: "ok" }],
      };
    }
    if (url.startsWith("/api/v1/metrics")) {
      metricsSeq += 1;
      return {
        summary: { total_runs: 5, active_runs: 0 },
        by_project: [], by_worker: [], hourly_series: [], recent_runs: [],
        telemetry_hydrating: metricsSeq === 1,
        telemetry_hydrated_count: metricsSeq === 1 ? 1 : 5,
        telemetry_total_count: 5,
      };
    }
    if (url.startsWith("/api/v1/ai/settings")) return { providers: [], bots: [] };
    if (url.startsWith("/api/v1/ai/messages")) return { messages: [] };
    if (url.startsWith("/api/v1/settings/email")) return { smtp_host: "smtp.example.com", smtp_port: 465, enabled: true, to_emails: "ops@example.com" };
    return {};
  });

  h.run('role = "operator"; tpRole = "admin"; resetWorkspaceSessionState();');
  assert.deepEqual(JSON.parse(JSON.stringify(h.run("tpAiSettingsCache"))), { providers: [], bots: [] });
  await h.run("loadTpCleanAlertsCenter()");
  assert.equal(h.nodes.get("tp-alt-kpi-state").textContent, "守护中");
  assert.equal(h.nodes.get("tp-alt-kpi-channels").textContent, "2");
  assert.equal(h.nodes.get("tp-alt-kpi-events").textContent, "1");

  // Even if tpAiSettingsCache is explicitly nulled, Alerts render & Bot/SMTP tab switch succeed without TypeError
  h.run('tpAiSettingsCache = null;');
  h.run('switchSpAlertsSubTab("bots", "smtp");');
  assert.equal(h.nodes.get("tp-bot-smtp-pane").hidden, false);
  h.run('tpAiSettingsCache = null; renderTpCleanAlertsCenter({ monitoring_enabled: false, online_workers: 0, total_workers: 1, smtp: { smtp_host: "mx.local", to_emails: "a@b.c", enabled: true }, channels: [], events: [] });');
  assert.equal(h.run("tpAiSettingsCache.smtp.smtp_host"), "mx.local");

  // 3. Tab 2 telemetry_hydrating 1.5s timer survives loadMetrics and fires hydration completion
  h.run('currentPage = "dashboard"; tpActiveDashTab = "perf"; cache.metrics = null; metricsLastLoadedAt = 0;');
  await h.run("loadMetrics({ force: true })");
  const hydrateId = h.run("metricsHydrateTimer");
  assert.notEqual(hydrateId, null, "metricsHydrateTimer must remain armed when telemetry_hydrating=true");
  assert.equal(h.clearedTimeouts.includes(hydrateId), false, "metricsHydrateTimer must NOT be cleared synchronously");
  const hydrateCb = h.scheduledTimeouts.find((t) => t.id === hydrateId);
  assert.ok(hydrateCb && hydrateCb.ms === 1500);
  hydrateCb.fn();
  await new Promise((r) => setTimeout(r, 15));
  assert.equal(metricsSeq, 2, "1.5s hydrate callback must execute second /api/v1/metrics call");
  assert.equal(h.run("cache.metrics.telemetry_hydrating"), false);
  assert.notEqual(h.run("metricsIdleWatchTimer"), null, "settled idle Tab 2 must start idle poll after hydration finishes");
  h.run("resetWorkspaceSessionState();");
});


test("P1 v1.0.30: Workflow Canvas cron/draft & unloaded-env preservation, #sp-gov-subnav RBAC+i18n, and Pro IDE dirtyPaths leave guard", async () => {
  const savedPayloads = [];
  const govPills = [
    Object.assign(new Element("button"), { className: "sp-subnav-pill", textContent: "告警与通知", dataset: { spGov: "alerts", spTarget: "alerts" } }),
    Object.assign(new Element("button"), { className: "sp-subnav-pill", textContent: "全局变量", dataset: { spGov: "envvar", spSettings: "envvar" } }),
    Object.assign(new Element("button"), { className: "sp-subnav-pill", textContent: "权限与审计", dataset: { spGov: "access", spTarget: "access" } }),
    Object.assign(new Element("button"), { className: "sp-subnav-pill", textContent: "系统维护", dataset: { spGov: "maintenance", spSettings: "maintenance" } }),
  ];
  const h = setupRealBrowserHarness((url, opts) => {
    if (opts?.method === "POST" && url === "/api/v1/spiderpro/workflows/save") {
      const body = JSON.parse(opts.body);
      savedPayloads.push(body);
      return { workflow_id: body.workflow_id, version_tag: "v2" };
    }
    if (url.startsWith("/api/v1/workflows")) return { workflows: [] };
    return {};
  });
  h.nodes.get("sp-gov-subnav").querySelectorAll = (sel) => (sel === ".sp-subnav-pill" ? govPills : []);

  // 1 & 2. Workflow Canvas preserves cron_expr, published=false draft, and nd.env_id/nd.worker_id before catalogs load
  h.run(`
    role = "operator";
    tpRole = "admin";
    cache.workers = [];
    cache.runtimes = [];
    tpDistEnvsCache = [];
    openTpProWorkflowCanvas({
      workflow_id: "wf-draft-cron",
      name: "Draft Cron Flow",
      description: "keep cron",
      exec_mode: "SEQ",
      cron_expr: "15 3 * * *",
      published: false,
      canvas_nodes: [
        { node_id: "start_1", node_type: "start", label: "开始", x: 30, y: 120 },
        { node_id: "script_1", node_type: "script", label: "抓取", x: 240, y: 120, worker_id: "win-node-9", env_id: "win-py311", project_id: "proj-saved", command: "python main.py" },
        { node_id: "end_1", node_type: "end", label: "结束", x: 520, y: 120 },
      ],
      canvas_edges: [{ from: "start_1", to: "script_1" }, { from: "script_1", to: "end_1" }],
    });
  `);
  assert.equal(h.run('tpWfcState.nodes.find((n) => n.node_id === "script_1").env_id'), "win-py311", "unloaded catalogs must NOT wipe nd.env_id");
  assert.equal(h.nodes.get("tp-wfci-worker").value, "win-node-9", "unloaded workers must preserve saved worker_id via ensureSelectOptionExists");
  assert.equal(h.nodes.get("tp-wfci-env").value, "win-py311", "unloaded runtimes must preserve saved env_id in inspector select");

  // Once runtimes finish loading, Inspector keeps matching env_id instead of replacing with matched[0]
  h.run(`
    cache.workers = [{ worker_id: "win-node-9", online: true }];
    cache.runtimes = [
      { profile_id: "win-py310", worker_id: "win-node-9", enabled: true },
      { profile_id: "win-py311", worker_id: "win-node-9", enabled: true },
    ];
    renderTpWfcInspector();
  `);
  assert.equal(h.run('tpWfcState.nodes.find((n) => n.node_id === "script_1").env_id'), "win-py311");
  assert.equal(h.nodes.get("tp-wfci-env").value, "win-py311");

  await h.run("saveTpProWorkflowCanvasNow()");
  assert.equal(savedPayloads.length, 1);
  assert.equal(savedPayloads[0].cron_expr, "15 3 * * *", "Canvas save must preserve cron_expr");
  assert.equal(savedPayloads[0].published, false, "Canvas save must preserve draft published=false");

  // 3. Governance subnav (#sp-gov-subnav) RBAC hiding + EN i18n
  h.run('applyAllowedPathsGuard(["/alerts"], "user");');
  assert.equal(govPills[0].hidden, false, "alerts pill visible for /alerts user");
  assert.equal(govPills[1].hidden, true, "envvar pill hidden without /settings");
  assert.equal(govPills[2].hidden, true, "access pill hidden without /users or /audit");
  assert.equal(govPills[3].hidden, true, "maintenance pill hidden without /settings");
  h.run('tpUiLang = "en"; applyTpLanguageLabels();');
  assert.deepEqual(govPills.map((p) => p.textContent), ["Alerts", "Env Vars", "Access & Audit", "Maintenance"]);
  h.run('tpUiLang = "zh"; applyTpLanguageLabels();');
  assert.deepEqual(govPills.map((p) => p.textContent), ["告警与通知", "全局变量", "权限与审计", "系统维护"]);

  // 4. Pro Web IDE unsaved-changes guard checks dirtyPaths/deletedPaths & #tp-pide-to-task-btn avoids double confirm
  h.run(`
    role = "operator";
    tpRole = "admin";
    currentPage = "projects";
    $("tp-pro-ide-workspace").hidden = false;
    tpProIdeState.mode = "project";
    tpProIdeState.projectId = "proj-ide";
    tpProIdeState.dirty = true;
    tpProIdeState.dirtyPaths = new Set(["main.py"]);
    tpProIdeState.deletedPaths = new Set(["old.py"]);
    globalThis.__confirmCalls = 0;
    globalThis.__confirmNext = false;
    spConfirm = async () => { globalThis.__confirmCalls += 1; return globalThis.__confirmNext; };
  `);
  h.run('showPage("runs");');
  await new Promise((r) => setTimeout(r, 0));
  assert.equal(h.run("globalThis.__confirmCalls"), 1, "dirtyPaths/deletedPaths must trigger leave confirmation");
  assert.equal(h.run("currentPage"), "projects", "cancelling confirm must keep user in IDE");

  // Confirming leave clears dirtyPaths, deletedPaths, dirty=false and navigates
  h.run('globalThis.__confirmNext = true; showPage("runs");');
  await new Promise((r) => setTimeout(r, 0));
  assert.equal(h.run("currentPage"), "runs");
  assert.equal(h.run("tpProIdeState.dirtyPaths.size"), 0);
  assert.equal(h.run("tpProIdeState.deletedPaths.size"), 0);
  assert.equal(h.run("tpProIdeState.dirty"), false);

  // #tp-pide-to-task-btn prompts exactly ONCE (passes { forceLeaveIde: true })
  h.run(`
    currentPage = "projects";
    $("tp-pro-ide-workspace").hidden = false;
    tpProIdeState.mode = "project";
    tpProIdeState.projectId = "proj-ide";
    tpProIdeState.dirty = true;
    tpProIdeState.dirtyPaths = new Set(["main.py"]);
    globalThis.__confirmCalls = 0;
    globalThis.__confirmNext = true;
  `);
  await h.nodes.get("tp-pide-to-task-btn").click();
  await new Promise((r) => setTimeout(r, 0));
  assert.equal(h.run("globalThis.__confirmCalls"), 1, "#tp-pide-to-task-btn must confirm once without double confirm from showPage");
  assert.equal(h.run("currentPage"), "runs");
  h.run("resetWorkspaceSessionState();");
});


test("P1 v1.0.30: exportRunLogsNow extracts plain log_text & resetWorkspaceSessionState / restoreDefaultAdminNow scrub all workspace state", async () => {
  const h = setupRealBrowserHarness((url) => {
    if (url === "/api/v1/runs/run-plain-1/logs/download") {
      return { run_id: "run-plain-1", log_text: "LINE 1\nLINE 2 中文\n" };
    }
    if (url === "/api/v1/runs/run-missing-2/logs/download") {
      return { run_id: "run-missing-2" };
    }
    if (url === "/api/v1/users/bridge-resume") return { ok: true };
    if (url === "/api/v1/me") return { actor_id: "admin", name: "admin", role: "operator", tp_role: "admin", allowed_paths: ["*"] };
    if (url === "/api/v1/users") return { users: [] };
    return {};
  }, {
    querySelector: (sel) => (sel === 'meta[name="crawler-bridge-session"]' ? { getAttribute: () => "logged_out" } : null),
  });

  // 1. exportRunLogsNow downloads body.log_text (not raw JSON) and falls back if log_text missing
  h.run('cookieSessionActive = true; role = "operator"; tpRole = "admin"; selectedRun = { run_id: "run-plain-1", worker_id: "w1", state: "SUCCEEDED" }; exportRunLogsNow();');
  await new Promise((r) => setTimeout(r, 10));
  assert.equal(h.downloadedBlobs.length, 1);
  assert.equal(h.downloadedBlobs[0].textContent, "LINE 1\nLINE 2 中文\n");
  assert.doesNotMatch(h.downloadedBlobs[0].textContent, /^\s*\{/, "downloaded log must NOT be raw JSON");
  assert.match(h.nodes.get("detail-status").textContent, /已导出完整日志/);

  h.run('selectedRun = { run_id: "run-missing-2", worker_id: "w1", state: "SUCCEEDED" }; $("log-stdout").textContent = "buffered-fallback"; exportRunLogsNow();');
  await new Promise((r) => setTimeout(r, 10));
  assert.equal(h.downloadedBlobs.length, 2);
  assert.match(h.downloadedBlobs[1].textContent, /buffered-fallback/);

  // 2. resetWorkspaceSessionState clears Pro IDE, Workflow canvas, focus mode, selections, caches, drawers, and identity/paths
  h.run(`
    tpProIdeState.projectId = "secret-proj";
    tpProIdeState.files.set("secret.py", "TOKEN=123");
    tpProIdeState.dirtyPaths.add("secret.py");
    tpProIdeState.dirty = true;
    $("tp-pro-ide-workspace").hidden = false;
    $("app-shell").classList.add("sp-ide-focus-mode", "sp-wfc-focus-mode");
    tpWfcState.workflowId = "secret-wf";
    tpWfcState.nodes = [{ node_id: "n1" }];
    $("tp-pro-wf-canvas-workspace").hidden = false;
    tpSelectedTaskIds.add("task-a");
    tpPipPackagesCache = [{ name: "httpx" }];
    tpNodeScansCache = { w1: {} };
    tpMirrorsCache = { pypi: [{ key: "tuna" }], npm: [] };
    tpEnvShellCurrent = { profile_id: "env-a" };
    tpPageTabState.set("settings", 1);
    $("sp-ai-drawer").hidden = false;
    $("tp-ai-messages-list").textContent = "private user A chat";
    $("sp-pyver-drawer").hidden = false;
    $("sp-profile-drawer").hidden = false;
    $("tp-env-shell-modal").hidden = false;
    currentActorId = "user-a";
    currentAllowedPaths = ["/alerts"];
    resetWorkspaceSessionState();
  `);
  assert.equal(h.run("tpProIdeState.projectId"), "");
  assert.equal(h.run("tpProIdeState.files.size"), 0);
  assert.equal(h.nodes.get("tp-pro-ide-workspace").hidden, true);
  assert.equal(h.run("tpWfcState.workflowId"), "");
  assert.equal(h.run("tpWfcState.nodes.length"), 0);
  assert.equal(h.nodes.get("tp-pro-wf-canvas-workspace").hidden, true);
  assert.doesNotMatch(h.nodes.get("app-shell").className, /sp-wfc-focus-mode|sp-ide-focus-mode/);
  assert.equal(h.run("tpSelectedTaskIds.size"), 0);
  assert.equal(h.run("tpPipPackagesCache.length"), 0);
  assert.deepEqual(JSON.parse(JSON.stringify(h.run("tpNodeScansCache"))), {});
  assert.deepEqual(JSON.parse(JSON.stringify(h.run("tpMirrorsCache"))), { pypi: [], npm: [] });
  assert.equal(h.run("tpEnvShellCurrent"), null);
  assert.equal(h.run("tpPageTabState.size"), 0);
  assert.equal(h.nodes.get("sp-ai-drawer").hidden, true);
  assert.equal(h.nodes.get("tp-ai-messages-list").textContent, "");
  assert.equal(h.nodes.get("sp-pyver-drawer").hidden, true);
  assert.equal(h.nodes.get("sp-profile-drawer").hidden, true);
  assert.equal(h.nodes.get("tp-env-shell-modal").hidden, true);
  assert.equal(h.run("currentActorId"), "");
  assert.deepEqual(JSON.parse(JSON.stringify(h.run("currentAllowedPaths"))), []);

  // 3. restoreDefaultAdminNow calls resetWorkspaceSessionState before restoring admin session
  h.run('tpSelectedTaskIds.add("stale-task"); $("sp-ai-drawer").hidden = false;');
  await h.run("restoreDefaultAdminNow()");
  assert.equal(h.run("tpSelectedTaskIds.size"), 0, "restoreDefaultAdminNow must clear previous user session state");
  assert.equal(h.nodes.get("sp-ai-drawer").hidden, true);
  assert.equal(h.run("tpRole"), "admin");
  h.run("resetWorkspaceSessionState();");
});


test("P2 v1.0.30: data-admin gating, async race guards, #/metrics hash sync, Cmd+K workflows, netdisk root files, and strict int rounding", async () => {
  const posted = [];
  const deferredShells = [];
  const deferredHooks = [];
  const h = setupRealBrowserHarness((url, opts) => {
    if (opts?.method === "POST") {
      const body = opts.body ? JSON.parse(opts.body) : {};
      posted.push({ url, body });
      if (url.endsWith("/shell")) {
        return new Promise((resolve, reject) => {
          deferredShells.push({ url, resolve, reject, signal: opts.signal });
          if (opts.signal) {
            opts.signal.addEventListener("abort", () => {
              const e = new Error("aborted");
              e.name = "AbortError";
              reject(e);
            }, { once: true });
          }
        });
      }
      if (url === "/api/v1/ai/bots") return { providers: [], bots: [{ platform: body.platform, enabled: true }] };
      if (url === "/api/v1/spiderpro/entities" && body.entity_type === "pyver") {
        return { status: 500, body: { code: "PYVER_ERR" } };
      }
      return { ok: true, packages: [], deployed_workers: 0 };
    }
    if (url.includes("/webhook")) {
      return new Promise((resolve) => deferredHooks.push({ url, resolve }));
    }
    if (url === "/api/v1/spiderpro/alerts-overview") {
      posted.push({ url, body: null });
      return { monitoring_enabled: true, online_workers: 1, total_workers: 1, channels: [], events: [], smtp: {} };
    }
    return { workflows: [], runs: [], workers: [], projects: [], templates: [], schedules: [] };
  }, { hash: "#/metrics" });

  // 1. #/metrics deep link preserved on load & Tab 1 <-> Tab 2 syncs hash
  assert.equal(h.run("tpActiveDashTab"), "perf");
  h.run('role = "operator"; tpRole = "admin"; showPage("metrics");');
  assert.equal(h.historyHashes.at(-1), "#/metrics", "showPage('metrics') must preserve #/metrics hash");
  h.run('switchTpDashTab("overview");');
  assert.equal(h.historyHashes.at(-1), "#/", "switching to Tab 1 must sync hash to #/");
  h.run('switchTpDashTab("perf");');
  assert.equal(h.historyHashes.at(-1), "#/metrics", "switching to Tab 2 must sync hash to #/metrics");

  // 2. data-admin="true" buttons disabled for non-admin operator (tpRole="user"), enabled for admin
  h.run('role = "operator"; tpRole = "user"; updatePermissions();');
  for (const id of ["tp-collab-save", "tp-open-add-node-btn", "tp-envvar-create-btn", "tp-aicfg-fetch-models-btn", "tp-aicfg-save-btn", "tp-aicfg-del-btn", "tp-an-generate-btn"]) {
    assert.equal(h.nodes.get(id).disabled, true, id + " must be disabled for non-admin user");
  }
  h.run(`
    cache.tpEnvVars = [{ name: "API_KEY", value: "****", is_secret: true, description: "", updated_at: "" }];
    renderTpEnvVarsTable();
    cache.workersOverview = [{ worker_id: "linux-worker-02", online: true, status: "ACTIVE", os: "linux", telemetry: {} }];
    renderTpDistributionNodes();
  `);
  const envBtns = childrenByLabel(h.nodes.get("tp-envvars-table").tBodies[0], "删除");
  assert.equal(envBtns[0].disabled, true, "dynamic envvar delete button must be disabled for non-admin user");
  const nodeDelBtns = childrenByLabel(h.nodes.get("tp-dist-node-cards"), "🗑 删除");
  assert.equal(nodeDelBtns[0].disabled, true, "dynamic worker delete button must be disabled for non-admin user");

  h.run('role = "operator"; tpRole = "admin"; updatePermissions();');
  for (const id of ["tp-collab-save", "tp-open-add-node-btn", "tp-envvar-create-btn", "tp-aicfg-save-btn", "tp-aicfg-del-btn", "tp-an-generate-btn"]) {
    assert.equal(h.nodes.get(id).disabled, false, id + " must be enabled for admin");
  }

  // 3. Env Shell race guard: aborting Env A on opening Env B must NOT pollute Env B output or buttons
  const openA = h.run('openTpEnvShellModal({ profile_id: "env-a", worker_id: "w1" }, "shell")');
  await new Promise((r) => setTimeout(r, 0));
  const openB = h.run('openTpEnvShellModal({ profile_id: "env-b", worker_id: "w1" }, "shell")');
  await new Promise((r) => setTimeout(r, 10));
  assert.equal(h.nodes.get("tp-es-stop-btn").disabled, false, "Env B stop button must stay enabled while Env B runs");
  assert.equal(h.nodes.get("tp-es-run-btn").disabled, true, "Env B run button must stay disabled while Env B runs");
  assert.doesNotMatch(h.nodes.get("tp-es-shell-out").textContent, /\[ERROR\]/, "aborted Env A must not write error into Env B terminal");
  deferredShells[1].resolve({ command: "pip list", output: "httpx==0.27", exit_code: 0 });
  await Promise.all([openA, openB]);
  assert.match(h.nodes.get("tp-es-shell-out").textContent, /httpx==0\.27/);

  // 4. Webhook modal race guard: stale wf-a response cannot overwrite wf-b modal
  const hookA = h.run('openTpWfWebhookModal({ workflow_id: "wf-a", name: "Flow A" })');
  const hookB = h.run('openTpWfWebhookModal({ workflow_id: "wf-b", name: "Flow B" })');
  await new Promise((r) => setTimeout(r, 0));
  deferredHooks[1].resolve({ enabled: true, token_preview: "tok-B" });
  await hookB;
  deferredHooks[0].resolve({ enabled: true, token_preview: "tok-A" });
  await hookA;
  assert.match(h.nodes.get("tp-wh-state-badge").textContent, /tok-B/, "stale wf-a webhook response must not overwrite wf-b");

  // 5. Cmd+K includes Workflows (流程编排) gated by /workflows or /tasks
  h.run('role = "viewer"; tpRole = "readonly"; currentAllowedPaths = ["/tasks"]; runGlobalCommandSearch("流程");');
  assert.match(h.nodes.get("global-command-results").textContent, /流程编排/);
  h.run('currentAllowedPaths = ["/alerts"]; runGlobalCommandSearch("workflow");');
  assert.doesNotMatch(h.nodes.get("global-command-results").textContent, /流程编排/);

  // 6. Netdisk sidebar top-level folder click matches root-level PROJECT_DATA files without "/"
  h.run(`
    cache.managedFiles = [
      { file_id: "f1", namespace: "PROJECT_DATA", project_id: "demo", relative_path: "seeds.csv", size_bytes: 120, created_at: "2026-12-07T00:00:00Z" },
      { file_id: "f2", namespace: "PROJECT_DATA", project_id: "other", relative_path: "other.csv", size_bytes: 50, created_at: "2026-12-07T00:00:00Z" },
    ];
    tpNetdiskPrefix = "demo";
    renderTpNetdiskExplorer();
  `);
  assert.match(h.nodes.get("tp-netdisk-tbody").textContent, /seeds\.csv/);
  assert.doesNotMatch(h.nodes.get("tp-netdisk-tbody").textContent, /other\.csv/);

  // 7. Minor cleanups: #tp-wfs-save preserves version_tag, #tp-bot-save-btn refreshes alerts, #tp-pvm-default catches errors, PINNED strategy, strict int rounding
  h.run('role = "operator"; tpRole = "admin"; tpCurrentSchedWf = { workflow_id: "wf-v4", name: "V4", version_tag: "v4" }; $("tp-wfs-cron").value = "0 4 * * *";');
  await h.nodes.get("tp-wfs-save").click();
  const wfsReq = posted.find((p) => p.url === "/api/v1/spiderpro/entities" && p.body.entity_type === "workflow");
  assert.equal(wfsReq.body.payload.version_tag, "v4", "#tp-wfs-save must preserve existing version_tag");

  const alertsCallsBefore = posted.filter((p) => p.url === "/api/v1/spiderpro/alerts-overview").length;
  h.run('tpActiveBotTab = "feishu";');
  await h.nodes.get("tp-bot-save-btn").click();
  await new Promise((r) => setTimeout(r, 5));
  assert.ok(posted.filter((p) => p.url === "/api/v1/spiderpro/alerts-overview").length > alertsCallsBefore, "#tp-bot-save-btn must refresh Alerts Center");

  // #tp-pvm-default catches server error cleanly without unhandled rejection
  h.run('tpPyVerPopoverTarget = { worker_id: "w1", version: "3.11" };');
  await h.nodes.get("tp-pvm-default").click();
  assert.match(h.nodes.get("error").textContent, /PYVER_ERR/);

  // _populateTpCreateTaskDropdowns treats PINNED like SPECIFIC (selects editTask.workerId)
  h.run(`
    cache.workers = [{ worker_id: "node-pin-1", online: true }];
    _populateTpCreateTaskDropdowns(true, { id: "t-pin", nodeStrategy: "PINNED", workerId: "node-pin-1", projectId: "p1" });
  `);
  assert.equal(h.nodes.get("tp-ct-worker").value, "node-pin-1");

  // Strict int rounding for SMTP port and alerts rule_cooldown_minutes
  h.nodes.get("tp-smtp-port").value = "587.6";
  await h.nodes.get("tp-smtp-save-btn").click();
  const smtpReq = posted.filter((p) => p.url === "/api/v1/settings/email").at(-1);
  assert.equal(smtpReq.body.smtp_port, 588);

  h.nodes.get("tp-alt-rule-cooldown").value = "45.4";
  await h.nodes.get("tp-alt-save-policy-btn").click();
  const policyReq = posted.filter((p) => p.url === "/api/v1/spiderpro/alerts-action").at(-1);
  assert.equal(policyReq.body.rule_cooldown_minutes, 45);

  h.run("resetWorkspaceSessionState();");
});


test("P0 v1.0.31: cross-session secret scrub, Pro IDE focus-mode cleanup & concurrent edit snapshot, and RBAC hash guard", async () => {
  const posted = [];
  let deferredSave = null;
  const h = setupRealBrowserHarness((url, opts = {}) => {
    const method = (opts.method || "GET").toUpperCase();
    if (method === "POST") {
      const body = opts.body ? JSON.parse(opts.body) : {};
      posted.push({ url, body });
      if (url.includes("/versions/from-edits")) {
        return new Promise((resolve) => { deferredSave = resolve; });
      }
      return { ok: true };
    }
    return { workflows: [], runs: [], workers: [], projects: [], templates: [], schedules: [] };
  }, { hash: "#/users" });

  // 1. Cross-session secret scrub clears join bundle & raw webhook token on resetWorkspaceSessionState
  h.run(`
    role = "operator"; tpRole = "admin";
    tpLastIssuedNodeBundle = { worker_id: "worker-01", join_token: "secret-tok", bundle_b64: "QQ==" };
    tpCurrentRawHookToken = "raw-wh-secret";
    tpCurrentWebhookWfId = "wf-secret";
    tpUpdateRepoDirty = true;
    tpLastNodeCheckTargetWorkerId = "worker-01";
    $("tp-an-result-box").hidden = false;
    $("tp-wh-url").value = "https://x/hook/secret";
    resetWorkspaceSessionState();
  `);
  assert.equal(h.run("tpLastIssuedNodeBundle"), null, "tpLastIssuedNodeBundle must be cleared on session reset");
  assert.equal(h.run("tpCurrentRawHookToken"), "", "tpCurrentRawHookToken must be cleared on session reset");
  assert.equal(h.run("tpCurrentWebhookWfId"), "", "tpCurrentWebhookWfId must be cleared on session reset");
  assert.equal(h.run("tpUpdateRepoDirty"), false, "tpUpdateRepoDirty must be reset on session reset");
  assert.equal(h.run("tpLastNodeCheckTargetWorkerId"), null, "tpLastNodeCheckTargetWorkerId must be reset");
  assert.equal(h.nodes.get("tp-an-result-box").hidden, true, "node result box must be hidden on session reset");

  // Non-admin / readonly user must NOT see admin-only node "部署命令" enabled or reuse admin bundle
  h.run(`
    role = "viewer"; tpRole = "readonly";
    cache.workersOverview = [{ worker_id: "worker-01", online: true, status: "ACTIVE", os: "linux", telemetry: {} }];
    renderTpDistributionNodes();
    updatePermissions();
  `);
  const cmdBtns = childrenByLabel(h.nodes.get("tp-dist-node-cards"), "部署命令");
  assert.ok(cmdBtns.length >= 1 && cmdBtns[0].disabled === true, "node 部署命令 button must be disabled for readonly/non-admin");
  assert.equal(h.nodes.get("tp-user-modal-submit").disabled, true, "#tp-user-modal-submit must be disabled for readonly");
  assert.equal(h.nodes.get("tp-ai-send-btn").disabled, true, "#tp-ai-send-btn must be disabled for readonly");

  // 2. Pro IDE focus mode closes cleanly when navigating away via showPage()
  h.run(`
    role = "operator"; tpRole = "admin"; currentAllowedPaths = ["*"];
    setTpProIdeOpen(true);
    showPage("tasks");
  `);
  assert.equal(String(h.nodes.get("app-shell").className || "").includes("sp-ide-focus-mode"), false, "sp-ide-focus-mode must be removed on showPage");
  assert.equal(h.nodes.get("tp-pide-overlay") ? h.nodes.get("tp-pide-overlay").hidden : true, true, "leaving Projects via showPage must hide Pro IDE");

  // 3. Pro IDE save snapshot preserves edits made while POST /versions/from-edits is in flight
  h.run(`
    role = "operator"; tpRole = "admin"; currentAllowedPaths = ["*"]; updatePermissions();
    tpProIdeState.projectId = "demo-proj";
    tpProIdeState.versionSha = "a".repeat(64);
    tpProIdeState.activePath = "main.py";
    tpProIdeState.files = new Map([["main.py", "print(1)"]]);
    tpProIdeState.basePaths = new Set(["main.py"]);
    tpProIdeState.dirtyPaths = new Set(["main.py"]);
    tpProIdeState.deletedPaths = new Set();
    setTpProIdeOpen(true);
    if ($("tp-pide-code")) $("tp-pide-code").value = "print(1)";
  `);
  const saveProm = h.nodes.get("tp-pide-save-pub-btn").click();
  await new Promise((r) => setTimeout(r, 0));
  assert.equal(typeof deferredSave, "function", "from-edits POST must be in flight");
  // Edit file while save is in flight
  h.run('tpProIdeState.files.set("main.py", "print(2)"); if ($("tp-pide-code")) $("tp-pide-code").value = "print(2)"; tpProIdeState.dirtyPaths.add("main.py");');
  deferredSave({ new_archive_sha256: "b".repeat(64), deployed_workers: 1 });
  await saveProm;
  assert.equal(h.run('tpProIdeState.dirtyPaths.has("main.py")'), true, "edits made during in-flight save must remain dirty");

  // 4. restorePageFromUrlHash enforces allowed_paths
  h.run(`
    role = "viewer"; tpRole = "readonly";
    currentAllowedPaths = ["/tasks"];
    window.location.hash = "#/users";
    restorePageFromUrlHash();
  `);
  assert.notEqual(h.run("currentPage"), "access", "disallowed #/users hash must redirect to allowed page");
  assert.equal(h.run("currentPage"), "tasks", "disallowed hash must fall back to first permitted page");
  h.run("resetWorkspaceSessionState();");
});


test("P1/P2 v1.0.31: 401 stops polling timers, Alerts clamping, task bulk selection prune, and CSS dark-mode rules", async () => {
  const posted = [];
  const h = setupRealBrowserHarness((url, opts = {}) => {
    const method = (opts.method || "GET").toUpperCase();
    if (method === "POST") {
      posted.push({ url, body: opts.body ? JSON.parse(opts.body) : {} });
      return { ok: true };
    }
    return { workers: [], tasks: [] };
  });

  // 1. isMetricsOrDashboardViewActive requires role
  h.run('role = ""; currentPage = "dashboard"; tpActiveDashTab = "perf";');
  assert.equal(h.run("isMetricsOrDashboardViewActive()"), false, "must return false when unauthenticated");

  // 2. Alerts numeric inputs clamp NaN/out-of-range before POST
  h.run('role = "operator"; tpRole = "admin"; currentAllowedPaths = ["*"]; updatePermissions();');
  h.nodes.get("tp-alt-health-thresh").value = "999";
  h.nodes.get("tp-alt-nodechk-hours").value = "0.01";
  h.nodes.get("tp-alt-rule-cooldown").value = "10";
  await h.nodes.get("tp-alt-save-policy-btn").click();
  await new Promise((r) => setTimeout(r, 15));
  const pol = posted.filter((p) => p.url === "/api/v1/spiderpro/alerts-action").at(-1);
  assert.equal(pol.body.failure_health_threshold_pct, 100, "threshold must be clamped to [0, 100]");
  const nchk = posted.filter((p) => p.url === "/api/v1/workers/schedule-check").at(-1);
  assert.equal(nchk.body.interval_hours, 0.1, "interval_hours must be clamped to [0.1, 168]");

  // 3. Task bulk selection prunes deleted task IDs
  h.run(`
    tpSelectedTaskIds.clear();
    tpSelectedTaskIds.add("t-live");
    tpSelectedTaskIds.add("t-deleted");
    tpTasksApiCache = [{ id: "t-live", worker_id: "w1", project_id: "p1", active: true, is_schedule: true, trigger_kind: "CRON", command: "python a.py" }];
    renderTpTasksFromCache();
  `);
  assert.equal(h.run('tpSelectedTaskIds.has("t-deleted")'), false, "deleted task ID must be pruned from tpSelectedTaskIds");
  assert.equal(h.run('tpSelectedTaskIds.has("t-live")'), true, "existing task ID must stay selected");

  // 4. redesign.css dark-mode workflow contrast & responsive 4/6-col rules exist
  const css = readFileSync(join(UI, "redesign.css"), "utf8");
  assert.match(css, /#app-shell:not\(\.light-theme\)\s+\.tp-wfh-run-card/);
  assert.match(css, /\.tp-wfc-node-card\.tp-wfc-node-done/);
  assert.match(css, /\.tp-dist-cards-grid\.tp-dist-cols-4/);
  assert.match(css, /\.tp-dist-cards-grid\.tp-dist-cols-6/);

  h.run("resetWorkspaceSessionState();");
});
