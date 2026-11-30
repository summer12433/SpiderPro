# Local Smoke-Check Examples

This directory contains minimal, self-contained source examples for verifying immutable ZIP uploads and Worker execution without touching external websites:

- **Python (`python/python_stdout_stderr.py`)**: emits deterministic `STDOUT` and `STDERR` lines.
- **Node.js (`node/node_stdout_stderr.js`)**: emits deterministic `STDOUT` and `STDERR` lines.
- **Chrome (`chrome/browser_local.cjs` + `chrome/local.html`)**: launches an explicitly supplied local browser binary against a local static HTML file (never visits external URLs, never reads cookies, never performs automatic login).

## Building Deterministic Example ZIPs

```bash
python examples/s5-local/build_examples.py
```

The builder writes deterministic ZIP archives (`python-hello.zip`, `node-hello.zip`, `chrome-local.zip`) and a SHA-256 `manifest.json` into a fresh directory under `.cache/s5-local-examples/`.

## Upload & Execution Notes

- ZIP entries use forward-slash relative paths and stay well under the `32 MiB` upload limit (`project-cache` refuses symlinks, `..`, and case-colliding entries).
- For production crawler integration with real-time progress telemetry and `--no-fresh` backfill, see [docs/guide/10-telemetry-sdk.md](../../docs/guide/10-telemetry-sdk.md).
- For Windows headful browser session boundaries, see [docs/guide/07-python-browser.md](../../docs/guide/07-python-browser.md).
