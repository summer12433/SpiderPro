# Worker Service Templates & Install Plans

This directory provides native OS service templates and dry-run-by-default planning scripts for SpiderPro Go `worker-agent` (`worker/service`). It contains **no compiled binaries and no credentials**.

## Contents

- `linux/install-worker-service.sh`: Renders a hardened non-root systemd unit (`plan` mode by default; refuses `root`/`nobody` and path traversal).
- `templates/crawler-worker.service.template`: Reference systemd unit template (`NoNewPrivileges=true`, `KillSignal=SIGTERM`, explicit absolute paths).
- `windows/inspect-worker-host.ps1`: Read-only Windows host prerequisite check.
- `windows/install-worker-service.ps1`: Dry-run Windows service planning script (refuses `LocalSystem`).
- `windows/plan-interactive-runner.ps1`: Renders least-privilege interactive session task XML for headful Windows browser tasks (requires an existing logged-in desktop session; never auto-logins or triggers reboot/logoff).

## Documentation

For complete Linux, Windows, and Docker Worker onboarding steps, see [docs/guide/04-nodes.md](../../docs/guide/04-nodes.md).
