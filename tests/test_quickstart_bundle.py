"""Contract and --check-config verification for deploy/quickstart one-command Master bundle."""
from __future__ import annotations

import importlib.util
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import unittest

import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
QUICKSTART_DIR = REPO_ROOT / "deploy" / "quickstart"
ENTRYPOINT_PATH = QUICKSTART_DIR / "entrypoint.py"
COMPOSE_PATH = QUICKSTART_DIR / "docker-compose.yml"
DOCKERFILE_PATH = QUICKSTART_DIR / "Dockerfile"
INSTALL_SCRIPT_PATH = QUICKSTART_DIR / "install-master.sh"
README_PATH = QUICKSTART_DIR / "README.md"


def _load_entrypoint():
    spec = importlib.util.spec_from_file_location("spiderpro_quickstart_entrypoint", ENTRYPOINT_PATH)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _has_compatible_go() -> bool:
    go = shutil.which("go")
    if not go:
        return False
    res = subprocess.run([go, "version"], capture_output=True, text=True, timeout=10)
    if res.returncode != 0:
        return False
    m = re.search(r"go(\d+)\.(\d+)", res.stdout)
    return bool(m and (int(m.group(1)), int(m.group(2))) >= (1, 26))


class QuickstartBundleTests(unittest.TestCase):
    def test_docker_compose_isolation_and_ports(self):
        raw = COMPOSE_PATH.read_text(encoding="utf-8")
        doc = yaml.safe_load(raw)
        self.assertIsInstance(doc, dict)

        networks = doc["networks"]
        self.assertTrue(networks["spiderpro_internal"].get("internal"), "PG/Redis network must be internal: true")
        self.assertFalse(networks["spiderpro_public"].get("internal", False))

        services = doc["services"]
        pg = services["postgres"]
        redis = services["redis"]
        master = services["master"]

        self.assertNotIn("ports", pg, "PostgreSQL must never publish host ports")
        self.assertNotIn("ports", redis, "Redis must never publish host ports")
        self.assertEqual(pg["networks"], ["spiderpro_internal"])
        self.assertEqual(redis["networks"], ["spiderpro_internal"])
        self.assertIn("postgres:17", pg["image"])
        self.assertIn("redis:7", redis["image"])
        self.assertIn("healthcheck", pg)
        self.assertIn("healthcheck", redis)

        master_ports = [str(p) for p in master["ports"]]
        self.assertTrue(any(":18446" in p for p in master_ports))
        self.assertTrue(any(":18443" in p for p in master_ports))
        for forbidden in (":8000", ":5432", ":6379"):
            self.assertFalse(any(forbidden in p for p in master_ports), f"Forbidden port {forbidden} exposed")

        env = master["environment"]
        self.assertIn("1", str(env["SPIDERPRO_REQUIRE_AUTH"]))
        self.assertIn("admin123", str(env["SPIDERPRO_DEFAULT_ADMIN_PASSWORD"]))
        self.assertIn("Asia/Shanghai", str(env["TZ"]))
        self.assertIn("summer12433/SpiderPro", str(env["SPIDERPRO_GITHUB_REPO"]))
        self.assertIn("SPIDERPRO_GITHUB_TOKEN", env)
        self.assertEqual(set(master["networks"]), {"spiderpro_internal", "spiderpro_public"})

    def test_dockerfile_nonroot_and_static_go_binaries(self):
        text = DOCKERFILE_PATH.read_text(encoding="utf-8")
        for binary in ("gateway-daemon", "edge-router", "project-cache", "project-install"):
            self.assertIn(binary, text)
        self.assertIn("CGO_ENABLED=0", text)
        self.assertIn("USER spiderpro", text)
        self.assertIn("HEALTHCHECK", text)
        self.assertIn("/healthz", text)
        self.assertIn("entrypoint.py", text)

    def test_install_script_lf_and_no_hardcoded_internal_leaks(self):
        raw = INSTALL_SCRIPT_PATH.read_bytes()
        self.assertNotIn(b"\r", raw, "install-master.sh must use LF line endings")
        text = raw.decode("utf-8")
        self.assertTrue(text.startswith("#!/usr/bin/env bash\n"))
        self.assertIn("set -euo pipefail", text)
        self.assertIn("chmod 600 .env", text)
        self.assertIn("docker compose up -d --build", text)
        self.assertIn("/healthz", text)
        for pattern in (r"\b10\.178\.\d+\.\d+\b", r"\b10\.177\.\d+\.\d+\b", r"\bi-[a-z0-9]{8}\b"):
            self.assertIsNone(re.search(pattern, text), f"Unexpected internal literal matched {pattern}")
        self.assertTrue(README_PATH.is_file())

    def test_entrypoint_generates_valid_configs_passing_real_check_config(self):
        if not shutil.which("openssl"):
            self.skipTest("openssl binary not available on PATH")

        mod = _load_entrypoint()
        with tempfile.TemporaryDirectory(prefix="sp_quickstart_") as td:
            root = Path(td).resolve()
            pki_dir = root / "secrets" / "pki"
            pki = mod.ensure_pki(pki_dir, trust_domain="crawler.internal", public_host="192.0.2.10,spiderpro.example.test")

            for key in ("ca_key", "ca_crt", "manage_key", "manage_crt", "worker_key", "worker_crt", "public_key", "public_crt"):
                self.assertTrue(pki[key].is_file(), f"Missing generated PKI file: {key}")

            # Ensure idempotent re-run preserves existing CA bytes
            ca_before = pki["ca_crt"].read_bytes()
            mod.ensure_pki(pki_dir, trust_domain="crawler.internal", public_host="192.0.2.10")
            self.assertEqual(ca_before, pki["ca_crt"].read_bytes())

            use_go = _has_compatible_go()
            bin_dir = root / "bin"
            bin_dir.mkdir(parents=True, exist_ok=True)
            ext = ".exe" if os.name == "nt" else ""
            helper_bin = bin_dir / f"project-cache{ext}"

            if os.name == "nt":
                # On Windows, ProjectStore calls helper_binary directly as an executable.
                # Build real project-cache if Go is installed, otherwise create a tiny .cmd shim.
                if use_go:
                    res = subprocess.run(
                        # A temporary config-test executable must also work in a
                        # source archive or a checkout without readable VCS metadata.
                        ["go", "build", "-buildvcs=false", "-o", str(helper_bin), "./worker/cmd/project-cache"],
                        cwd=REPO_ROOT, capture_output=True, text=True, timeout=120,
                    )
                    self.assertEqual(res.returncode, 0, res.stderr)
                else:
                    helper_bin = bin_dir / "project-cache.cmd"
                    helper_bin.write_text('@echo {"root_verified": true}\r\n', encoding="utf-8")
            else:
                helper_bin.write_text('#!/usr/bin/env python3\nprint(\'{"root_verified": true}\')\n', encoding="utf-8")
                os.chmod(helper_bin, 0o755)

            role_passwords = {
                "crawler_management_login": "test_mgmt_pass_1234567890abcdef",
                "crawler_gateway_login": "test_gw_pass_1234567890abcdef",
                "crawler_relay_login": "test_relay_pass_1234567890abcdef",
            }
            configs = mod.build_service_configs(
                data_dir=root,
                pki=pki,
                helper_binary=helper_bin,
                pg_host="postgres",
                pg_port=5432,
                pg_db="crawler",
                role_passwords=role_passwords,
                redis_address="redis:6379",
                redis_password="test_redis_pass_1234567890abcdef",
                edge_listen_ip="192.0.2.10",
                trust_domain="crawler.internal",
            )

            # Verify JSON shapes
            mgmt_cfg = json.loads(configs["management_config"].read_text(encoding="utf-8"))
            gw_cfg = json.loads(configs["gateway_config"].read_text(encoding="utf-8"))
            edge_cfg = json.loads(configs["edge_config"].read_text(encoding="utf-8"))

            self.assertEqual(mgmt_cfg["management_https"]["host"], "127.0.0.1")
            self.assertEqual(mgmt_cfg["management_https"]["server_name"], "manage.crawler.internal")
            self.assertEqual(mgmt_cfg["worker_artifacts"]["trust_domain"], "crawler.internal")
            self.assertEqual(gw_cfg["redis_address"], "redis:6379")
            self.assertEqual(gw_cfg["listen_host"], "127.0.0.1")
            self.assertEqual(edge_cfg["listen_address"], "192.0.2.10:18443")
            self.assertEqual(edge_cfg["grpc_upstream"], "127.0.0.1:18441")
            self.assertEqual(edge_cfg["artifact_upstream"], "127.0.0.1:18444")
            self.assertEqual(edge_cfg["management_upstream"], "127.0.0.1:18445")

            # On POSIX (Linux/macOS), also run real management_api.py --check-config for both listeners.
            # On Windows, real project-cache --check-root enforces strict per-user NTFS ACLs that
            # default %TEMP% folders inherit from Administrators/SYSTEM, so use a .cmd shim if needed.
            mgmt_check_cfg = configs["management_config"]
            if os.name == "nt":
                shim = bin_dir / "project-cache-ok.cmd"
                shim.write_text('@echo {"root_verified": true}\r\n', encoding="utf-8")
                mgmt_cfg["projects"]["helper_binary"] = str(shim.resolve())
                mgmt_cfg["projects"]["helper_sha256"] = mod._file_sha256(shim)
                mgmt_check_cfg = root / "etc" / "management.wincheck.json"
                mgmt_check_cfg.write_text(json.dumps(mgmt_cfg, indent=2) + "\n", encoding="utf-8")

            env = dict(os.environ)
            env["PYTHONPATH"] = str(REPO_ROOT / "src")
            for mode_flag in ("--management-https", "--worker-artifacts"):
                res = subprocess.run(
                    [sys.executable, str(REPO_ROOT / "management_api.py"), "--config", str(mgmt_check_cfg), mode_flag, "--check-config"],
                    cwd=REPO_ROOT, env=env, capture_output=True, text=True, timeout=30,
                )
                self.assertEqual(res.returncode, 0, f"management_api {mode_flag} failed: {res.stdout} {res.stderr}")
                self.assertIn("MANAGEMENT_CONFIG_OK", res.stdout)

            # Run REAL Go --check-config against generated gateway.json and edge.json when Go 1.26+ is present
            if use_go:
                gw_res = subprocess.run(
                    ["go", "run", "./gateway/cmd/gateway-daemon", "--config", str(configs["gateway_config"]), "--check-config"],
                    cwd=REPO_ROOT, capture_output=True, text=True, timeout=120,
                )
                self.assertEqual(gw_res.returncode, 0, f"gateway-daemon --check-config failed: {gw_res.stdout} {gw_res.stderr}")
                self.assertIn("GATEWAY_DAEMON_CONFIG_OK", gw_res.stdout)

                edge_res = subprocess.run(
                    ["go", "run", "./gateway/cmd/edge-router", "--config", str(configs["edge_config"]), "--check-config"],
                    cwd=REPO_ROOT, capture_output=True, text=True, timeout=120,
                )
                self.assertEqual(edge_res.returncode, 0, f"edge-router --check-config failed: {edge_res.stdout} {edge_res.stderr}")
                self.assertIn("EDGE_CONFIG_OK", edge_res.stdout)

    def test_quickstart_local_worker_env_isolates_master_secrets_and_build_args(self):
        mod = _load_entrypoint()
        poisoned_env = {
            "PATH": "/usr/local/bin:/usr/bin:/bin",
            "HOME": "/home/spiderpro",
            "LANG": "C.UTF-8",
            "TZ": "Asia/Shanghai",
            "PIP_INDEX_URL": "https://pypi.example.internal/simple",
            "NPM_CONFIG_REGISTRY": "https://npm.example.internal",
            "POSTGRES_PASSWORD": "super-secret-pg-password",
            "REDIS_PASSWORD": "super-secret-redis-password",
            "SPIDERPRO_DEFAULT_ADMIN_PASSWORD": "super-secret-admin-pw",
            "SPIDERPRO_GITHUB_TOKEN": "ghp_super_secret_token_value",
            "SPIDERPRO_WORKER_CA_KEY": "/data/secrets/pki/ca.key",
        }
        lw_env = mod._build_local_worker_env(poisoned_env, Path("/data/local-worker"), Path("/app"))
        # Strict non-secret allowlist preserved
        self.assertEqual(lw_env["PATH"], "/usr/local/bin:/usr/bin:/bin")
        self.assertEqual(lw_env["INSTALL_DIR"], str(Path("/data/local-worker")))
        self.assertEqual(lw_env["MANAGED_ENVS_DIR"], str(Path("/data/local-worker/envs")))
        self.assertEqual(lw_env["PYTHONPATH"], str(Path("/app/sdk")))
        self.assertEqual(lw_env["PIP_INDEX_URL"], "https://pypi.example.internal/simple")
        self.assertEqual(lw_env["NPM_CONFIG_REGISTRY"], "https://npm.example.internal")
        # Master secrets must NEVER leak into local-worker env
        for forbidden in (
            "POSTGRES_PASSWORD",
            "REDIS_PASSWORD",
            "SPIDERPRO_DEFAULT_ADMIN_PASSWORD",
            "SPIDERPRO_GITHUB_TOKEN",
            "SPIDERPRO_WORKER_CA_KEY",
        ):
            self.assertNotIn(forbidden, lw_env)

        # Entrypoint sets SPIDERPRO_ENVS_DIR for management-https and Dockerfile/Compose wire intranet build args
        ep_txt = ENTRYPOINT_PATH.read_text(encoding="utf-8")
        self.assertIn("SPIDERPRO_ENVS_DIR", ep_txt)
        self.assertIn("_build_local_worker_env", ep_txt)
        df_txt = DOCKERFILE_PATH.read_text(encoding="utf-8")
        self.assertIn("ARG GOPROXY", df_txt)
        self.assertIn("ARG PIP_INDEX_URL", df_txt)
        compose_doc = yaml.safe_load(COMPOSE_PATH.read_text(encoding="utf-8"))
        build_args = compose_doc["services"]["master"]["build"]["args"]
        self.assertIn("GOPROXY", build_args)
        self.assertIn("PIP_INDEX_URL", build_args)
        install_txt = INSTALL_SCRIPT_PATH.read_text(encoding="utf-8")
        self.assertIn("command -v curl", install_txt)
        self.assertIn("HAS_HOST_CURL", install_txt)


if __name__ == "__main__":
    unittest.main()
