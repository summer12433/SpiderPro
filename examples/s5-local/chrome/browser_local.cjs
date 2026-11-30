'use strict';

// Headful Chrome example for an explicitly controlled Windows profile.
// The script never loads an external page, downloads bytes, reads cookie
// databases, or performs an automatic login. CDP is bound to loopback.

const fs = require('node:fs/promises');
const path = require('node:path');
const {pathToFileURL, fileURLToPath} = require('node:url');
const {spawn} = require('node:child_process');

const EXPECTED_TITLE = 'S5 Local Chrome Example';
const EXPECTED_MARKER = 's5-local-chrome';

function fail(code) {
  process.stderr.write(`chrome-example:${code}\n`);
  process.exitCode = 1;
}

function option(name) {
  const index = process.argv.indexOf(name);
  if (index < 0) return undefined;
  const value = process.argv[index + 1];
  return value && !value.startsWith('--') ? value : undefined;
}

async function poll(fn, timeoutMs = 12000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const value = await fn();
      if (value) return value;
    } catch {
      // Chrome may still be creating its private DevToolsActivePort file.
    }
    await new Promise(resolve => setTimeout(resolve, 50));
  }
  throw new Error('TIMEOUT');
}

async function cdpCommand(url, method, params = {}) {
  return await new Promise((resolve, reject) => {
    if (typeof WebSocket !== 'function') {
      reject(new Error('WEBSOCKET_UNAVAILABLE'));
      return;
    }
    const socket = new WebSocket(url);
    const timer = setTimeout(() => {
      socket.close();
      reject(new Error('CDP_TIMEOUT'));
    }, 7000);
    socket.addEventListener('open', () => {
      socket.send(JSON.stringify({id: 1, method, params}));
    }, {once: true});
    socket.addEventListener('message', event => {
      let reply;
      try { reply = JSON.parse(event.data); } catch { return; }
      if (reply.id !== 1) return;
      clearTimeout(timer);
      socket.close();
      if (reply.error) reject(new Error('CDP_REJECTED'));
      else resolve(reply.result);
    });
    socket.addEventListener('error', () => {
      clearTimeout(timer);
      socket.close();
      reject(new Error('CDP_TRANSPORT'));
    }, {once: true});
  });
}

async function localTarget(browser, profile, requestedUrl) {
  if (!path.isAbsolute(browser) || !path.isAbsolute(profile)) {
    throw new Error('ABSOLUTE_PATH_REQUIRED');
  }
  const browserStat = await fs.lstat(browser);
  if (!browserStat.isFile() || browserStat.isSymbolicLink()) {
    throw new Error('BROWSER_NOT_REGULAR_FILE');
  }
  const profileStat = await fs.lstat(profile);
  if (!profileStat.isDirectory() || profileStat.isSymbolicLink()) {
    throw new Error('PROFILE_NOT_SAFE_DIRECTORY');
  }

  let targetUrl = requestedUrl;
  if (targetUrl === undefined) {
    targetUrl = pathToFileURL(path.join(__dirname, 'local.html')).href;
  }
  if (!targetUrl.startsWith('data:')) {
    if (!targetUrl.startsWith('file:')) throw new Error('LOCAL_URL_REQUIRED');
    const filePath = fileURLToPath(new URL(targetUrl));
    const fileStat = await fs.lstat(filePath);
    if (!fileStat.isFile() || fileStat.isSymbolicLink()) {
      throw new Error('LOCAL_PAGE_NOT_REGULAR_FILE');
    }
  }
  return targetUrl;
}

async function main() {
  if (process.platform !== 'win32') throw new Error('WINDOWS_ONLY');
  if (typeof WebSocket !== 'function') throw new Error('NODE_WEBSOCKET_REQUIRED');
  if (typeof fetch !== 'function') throw new Error('NODE_FETCH_REQUIRED');
  const browser = option('--browser');
  const profile = option('--profile');
  if (!browser || !profile) throw new Error('BROWSER_AND_PROFILE_REQUIRED');
  const targetUrl = await localTarget(browser, profile, option('--url'));

  const child = spawn(browser, [
    '--user-data-dir=' + profile,
    '--remote-debugging-address=127.0.0.1',
    '--remote-debugging-port=0',
    '--no-first-run',
    '--no-default-browser-check',
    '--disable-background-networking',
    '--disable-component-update',
    '--disable-sync',
    '--disable-extensions',
    '--disable-client-side-phishing-detection',
    '--disable-domain-reliability',
    '--disable-features=Translate,MediaRouter,OptimizationHints',
    '--no-pings',
    '--new-window',
    targetUrl,
  ], {stdio: 'ignore', windowsHide: false});

  let active;
  try {
    active = await poll(async () => {
      const raw = await fs.readFile(path.join(profile, 'DevToolsActivePort'), 'utf8');
      const parts = raw.trim().split(/\r?\n/);
      const port = Number(parts[0]);
      if (!Number.isInteger(port) || port < 1024 || port > 65535 ||
          !parts[1]?.startsWith('/devtools/browser/')) return false;
      return {
        port,
        browserWS: `ws://127.0.0.1:${port}${parts[1]}`,
      };
    });

    const endpoint = `http://127.0.0.1:${active.port}`;
    const target = await poll(async () => {
      const response = await fetch(endpoint + '/json/list');
      const targets = await response.json();
      return targets.find(item => item.type === 'page' && item.url === targetUrl);
    });
    if (!target.webSocketDebuggerUrl.startsWith(
      `ws://127.0.0.1:${active.port}/`)) {
      throw new Error('CDP_NON_LOOPBACK');
    }
    // /json/list can expose the navigation target before its document is
    // parsed. Wait for that same local page's DOM; never treat target creation
    // itself as proof that title/body/marker are available.
    const evaluated = await poll(async () => {
      const reply = await cdpCommand(target.webSocketDebuggerUrl,
        'Runtime.evaluate', {
          expression: `document.readyState !== 'loading' && document.body ? JSON.stringify({title: document.title || '', marker: document.body.dataset.example || ''}) : null`,
          returnByValue: true,
        });
      return typeof reply.result?.value === 'string' ? reply : false;
    });
    let dom;
    try { dom = JSON.parse(evaluated.result?.value || '{}'); } catch { throw new Error('DOM_RESULT_INVALID'); }
    if (dom.title !== EXPECTED_TITLE) throw new Error('DOM_TITLE_MISMATCH');
    if (dom.marker !== EXPECTED_MARKER) throw new Error('DOM_MARKER_MISMATCH');
    const windowInfo = await cdpCommand(active.browserWS,
      'Browser.getWindowForTarget', {targetId: target.id});
    if (!Number.isInteger(windowInfo.windowId) || !windowInfo.bounds ||
        windowInfo.bounds.width <= 0 || windowInfo.bounds.height <= 0) {
      throw new Error('NO_HEADFUL_WINDOW');
    }
    await cdpCommand(active.browserWS, 'Browser.close');
    await poll(() => child.exitCode !== null || child.signalCode !== null, 7000);
  } finally {
    if (child.exitCode === null && child.signalCode === null) {
      child.kill();
    }
  }

  process.stdout.write('chrome-example:stdout\n');
  process.stderr.write('chrome-example:stderr\n');
}

main().catch(error => {
  fail(error instanceof Error && /^[A-Z0-9_]+$/.test(error.message) ?
    error.message : 'CHROME_EXAMPLE_FAILED');
});
