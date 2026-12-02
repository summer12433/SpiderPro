"""Local/Edge-facing management service. No deployment, migrations or defaults.

Only explicit private config files are read. Serve on loopback; an operator-
configured HTTPS Edge is required for remote access. No port 8000 fallback.
"""
from pathlib import Path
import argparse
import os
import stat
import sys

CODE = Path(__file__).resolve().parent
sys.path.insert(0, str(CODE / "src"))
from crawler_contracts.schema import loads_json
from crawler_management.api import Credential, create_app
from crawler_management.service import ManagementError, ManagementService, TaskTemplate
from crawler_management.projects import ProjectStore, SHA256, checked_path
from crawler_storage.migrations import load_migrations


def read_private(path):
    p = checked_path(path)
    s = p.stat()
    if not stat.S_ISREG(s.st_mode) or s.st_size > 65536 or s.st_nlink != 1 or (os.name == "posix" and s.st_mode & 0o077):
        raise ValueError("MANAGEMENT_PRIVATE_FILE_INVALID")
    return p.read_text(encoding="utf-8")


def management_connection_factory(dsn):
    """Every connection validates the LOGIN, then assumes the restricted role."""
    import psycopg
    def connect():
        conn = psycopg.connect(dsn, autocommit=True, connect_timeout=3,
                               application_name="crawler-management", options="")
        try:
            login = conn.execute("SELECT r.rolsuper,r.rolcreatedb,r.rolcreaterole,r.rolbypassrls FROM pg_roles r WHERE r.rolname=session_user").fetchone()
            if login is None or any(login):
                raise ValueError("MANAGEMENT_DATABASE_ROLE_INVALID")
            conn.execute("SET ROLE crawler_management")
            return conn
        except BaseException:
            conn.close()
            raise
    return connect


def main(argv=None):
    import uvicorn
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--check-config", action="store_true",
                        help="validate files, project helper and selected listener without connecting or binding")
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--worker-artifacts", action="store_true",
                        help="serve only Worker artifact/receipt over explicitly configured mTLS")
    modes.add_argument("--management-https", action="store_true",
                        help="serve only management API over configured loopback HTTPS; no Worker identity")
    args = parser.parse_args(argv)
    try:
        config = loads_json(read_private(args.config))
        required = {"port", "dsn_file", "credentials_file", "templates_file"}
        if (not required <= set(config) or set(config) - required - {"projects", "installed_versions_file", "worker_artifacts", "management_https"}
                or type(config["port"]) is not int or not 1024 <= config["port"] <= 65535 or config["port"] in {8000,5432,6379}):
            raise ValueError("MANAGEMENT_CONFIG_INVALID")
        dsn = read_private(config["dsn_file"]).strip()
        # Parsing is deliberately offline. The restricted LOGIN/schema check
        # below still runs on actual startup, never during --check-config.
        from psycopg.conninfo import conninfo_to_dict
        if not dsn or not conninfo_to_dict(dsn):
            raise ValueError("MANAGEMENT_DSN_INVALID")
        credentials = tuple(Credential(**c) for c in loads_json(read_private(config["credentials_file"])))
        templates = tuple(TaskTemplate(**dict(t, worker_ids=tuple(t["worker_ids"]))) for t in loads_json(read_private(config["templates_file"])))
        connect = management_connection_factory(dsn)
        projects = ProjectStore(**config["projects"]) if "projects" in config else None
        installed = loads_json(read_private(config["installed_versions_file"])) if "installed_versions_file" in config else {}
        if (not isinstance(installed, dict) or any(not isinstance(v, dict) or
                any(not isinstance(digest, str) or not SHA256.fullmatch(digest) for digest in v.values())
                for v in installed.values())):
            raise ValueError("MANAGEMENT_INSTALLED_MAPPING_INVALID")
        service = ManagementService(connect, templates, projects=projects, installed_versions=installed)
        server = None
        if args.worker_artifacts:
            from crawler_management.mtls import worker_from_tls
            from crawler_management.worker_listener import build_worker_server
            options = config.get("worker_artifacts")
            if projects is None or not isinstance(options, dict) or options.get("port") == config["port"]:
                raise ValueError("MANAGEMENT_WORKER_TLS_CONFIG_INVALID")
            server = build_worker_server(create_app(service, credentials, worker_authenticator=worker_from_tls), options)
        elif args.management_https:
            from crawler_management.management_listener import build_management_server
            options = config.get("management_https")
            occupied = {config["port"]}
            if isinstance(config.get("worker_artifacts"), dict):
                occupied.add(config["worker_artifacts"].get("port"))
            if not isinstance(options, dict) or options.get("port") in occupied:
                raise ValueError("MANAGEMENT_HTTPS_CONFIG_INVALID")
            server = build_management_server(
                create_app(service, credentials, enable_background_patrol=not args.check_config),
                options,
            )
        else:
            app = create_app(service, credentials, enable_background_patrol=not args.check_config)
        if args.check_config:
            print("MANAGEMENT_CONFIG_OK")
            return 0
        # Refuse overprivileged production pool / migration mismatch at startup.
        # Even a successful offline check does not bypass this live DB guard.
        expected_schema_version = max(revision.version for revision in load_migrations())
        with connect() as conn:
            row = conn.execute("SELECT r.rolsuper,r.rolcreatedb,r.rolcreaterole,r.rolbypassrls,current_setting('server_version_num')::int,(SELECT max(version) FROM crawler_meta.schema_migrations) FROM pg_roles r WHERE r.rolname=current_user").fetchone()
            if row is None or any(row[:4]) or row[4] // 10000 != 17 or row[5] != expected_schema_version:
                raise ValueError("MANAGEMENT_DATABASE_ROLE_INVALID")
        if server is not None:
            server.run()
        else:
            uvicorn.run(app, host="127.0.0.1", port=config["port"],
                        access_log=False, proxy_headers=False, log_level="warning", limit_concurrency=128, timeout_keep_alive=5)
        return 0
    except Exception:
        print("MANAGEMENT_START_FAILED", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
