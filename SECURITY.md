# Security Policy

## Supported Versions

| Version | Supported |
| --- | --- |
| `v1.0.x` | :white_check_mark: Active security & bug fixes |

## Architectural Security Boundaries

SpiderPro is designed around explicit, fail-closed zero-trust boundaries:

1. **No Direct Database/Redis Exposure**: PostgreSQL 17 (`5432`) and dedicated Redis 7 (`6379`) run exclusively on an isolated internal network (`internal: true` in Docker Compose). Workers never connect directly to PostgreSQL or Redis.
2. **Least-Privilege Database Roles**: Runtime processes never connect as superusers. `management_api.py` and `gateway-daemon` explicitly assert non-superuser login accounts and assume `NOINHERIT` group roles (`crawler_management`, `crawler_gateway`, `crawler_relay`).
3. **Outbound-Only Worker mTLS**: Workers expose zero inbound ports and authenticate exclusively via mutual TLS (`:443` / `:18443`) verified against active, non-revoked SHA-256 certificate fingerprints in PostgreSQL.
4. **Hardened Web UI Gateway**: Native TLS 1.2/1.3 HTTPS with automatic same-port HTTP → HTTPS `308` redirect, HSTS, `HttpOnly; SameSite=Lax; Secure` cookies, mandatory login (`SPIDERPRO_REQUIRE_AUTH=1`), 5-attempt login rate limiting, and `PBKDF2-HMAC-SHA256` (120,000 iterations) salted password storage.
5. **Safe Archive Publication**: Uploaded project ZIPs are validated and extracted by the hash-pinned Go helper `project-cache` with zip-slip, symlink, case-collision, entry-count, size, and compression-ratio bomb protection.
6. **Headful Browser Guardrails**: Interactive Windows browser tasks require an existing logged-in desktop session, never auto-login or trigger reboot/logoff, and bind CDP strictly to loopback (`127.0.0.1`).

## Reporting a Vulnerability

Please **do not** disclose security vulnerabilities in public GitHub issues.

Instead, report vulnerabilities privately via **GitHub Security Advisories** ("Security" tab → "Report a vulnerability") with:
- A clear description of the affected component and impact
- Reproduction steps or proof-of-concept
- Any suggested mitigations

Please ensure reports never contain real production credentials, private keys, cookies, or live webhook tokens. Maintainers aim to acknowledge valid reports within 72 hours and coordinate fixes prior to public disclosure.
