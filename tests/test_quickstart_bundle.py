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

    def test_windows_onboard_install_ps1_omits_cursid_for_localsystem_service(self):
        script = REPO_ROOT / "deploy" / "scripts" / "onboard_worker_node.py"
        spec = importlib.util.spec_from_file_location("spiderpro_onboard_worker_node", script)
        assert spec is not None and spec.loader is not None
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)

        ps1 = mod._render_windows_install_ps1("D:/CrawlerWorker")
        self.assertIn("'*S-1-5-18:(OI)(CI)F'", ps1)
        self.assertIn("'*S-1-5-32-544:(OI)(CI)F'", ps1)
        self.assertIn("'*S-1-5-18:F'", ps1)
        self.assertIn("'*S-1-5-32-544:F'", ps1)
        self.assertNotIn("CurSid", ps1, "LocalSystem service ACL must not grant admin personal SID")

    def test_quickstart_local_worker_refresh_and_nonfatal_supervisor(self):
        mod = _load_entrypoint()
        with tempfile.TemporaryDirectory(prefix="sp_lw_refresh_") as td:
            wdir = Path(td)
            (wdir / "etc").mkdir(parents=True, exist_ok=True)
            (wdir / "tls").mkdir(parents=True, exist_ok=True)
            (wdir / "sdk").mkdir(parents=True, exist_ok=True)

            cert_sha = "ab" * 32
            orig_env = (
                "WORKER_ID=master-local\n"
                "ONBOARDING_ID=11111111-1111-4111-8111-111111111111\n"
                "JOIN_TOKEN=tpjoin_secret_preserve_me\n"
                "MASTER_URL=https://127.0.0.1:18446\n"
            )
            orig_cfg = '{"worker_id": "master-local", "preserve": true}\n'
            orig_ca = "SYNTHETIC-TEST-CA-PRESERVE\n"
            orig_cert = "SYNTHETIC-TEST-CERT-PRESERVE\n"
            orig_key = "SYNTHETIC-TEST-KEY-PRESERVE\n"

            (wdir / ".env").write_text(orig_env, encoding="utf-8")
            (wdir / "etc" / "worker.json").write_text(orig_cfg, encoding="utf-8")
            (wdir / "tls" / "ca.pem").write_text(orig_ca, encoding="utf-8")
            (wdir / "tls" / "worker.pem").write_text(orig_cert, encoding="utf-8")
            (wdir / "tls" / "worker-key.pem").write_text(orig_key, encoding="utf-8")
            (wdir / "sp_discover.py").write_text("# stale sp_discover\n", encoding="utf-8")
            (wdir / "sdk" / "spiderpro_telemetry.py").write_text("# stale sdk\n", encoding="utf-8")
            (wdir / "worker_daemon.py").write_text(
                f"# stale daemon\nCERT_SHA256 = '{cert_sha}'\n", encoding="utf-8"
            )

            refreshed = mod._refresh_local_worker_runtime_files(
                wdir, app_root=REPO_ROOT, local_worker_id="master-local"
            )
            self.assertTrue(refreshed["sp_discover.py"])
            self.assertTrue(refreshed["sdk/spiderpro_telemetry.py"])
            self.assertTrue(refreshed["worker_daemon.py"])

            # Runtime scripts refreshed to latest Master bundle content
            self.assertNotIn("# stale sp_discover", (wdir / "sp_discover.py").read_text(encoding="utf-8"))
            self.assertEqual(
                (wdir / "sdk" / "spiderpro_telemetry.py").read_text(encoding="utf-8"),
                (REPO_ROOT / "sdk" / "spiderpro_telemetry.py").read_text(encoding="utf-8"),
            )
            new_daemon = (wdir / "worker_daemon.py").read_text(encoding="utf-8")
            self.assertNotIn("# stale daemon", new_daemon)
            self.assertIn(f"CERT_SHA256 = '{cert_sha}'", new_daemon)
            self.assertIn("master-local", new_daemon)

            # Secrets, certs, and config preserved untouched
            self.assertEqual((wdir / ".env").read_text(encoding="utf-8"), orig_env)
            self.assertEqual((wdir / "etc" / "worker.json").read_text(encoding="utf-8"), orig_cfg)
            self.assertEqual((wdir / "tls" / "ca.pem").read_text(encoding="utf-8"), orig_ca)
            self.assertEqual((wdir / "tls" / "worker.pem").read_text(encoding="utf-8"), orig_cert)
            self.assertEqual((wdir / "tls" / "worker-key.pem").read_text(encoding="utf-8"), orig_key)

        # Verify LocalWorkerSupervisor restarts crashed processes with backoff without raising
        now_box = [100.0]
        spawned: list[object] = []

        class _FakeProc:
            def __init__(self, cmd):
                self.cmd = cmd
                self.rc = None
                self.terminated = False

            def poll(self):
                return self.rc

            def terminate(self):
                self.terminated = True
                self.rc = -15

            def wait(self, timeout=None):
                return self.rc

            def kill(self):
                self.rc = -9

        def fake_popen(cmd, **_kwargs):
            p = _FakeProc(cmd)
            spawned.append(p)
            return p

        sup = mod.LocalWorkerSupervisor(
            backoff_initial_sec=2.0,
            backoff_max_sec=8.0,
            healthy_reset_sec=60.0,
            popen_fn=fake_popen,
            clock_fn=lambda: now_box[0],
        )
        sup.add("local-worker-agent", ["worker-agent"])
        sup.start_all()
        self.assertEqual(len(spawned), 1)

        # Simulate OOM exit (code 137) -> schedules restart in 2s
        spawned[0].rc = 137
        self.assertEqual(sup.poll_and_restart(), [])
        now_box[0] += 1.0
        self.assertEqual(sup.poll_and_restart(), [])
        now_box[0] += 1.5
        self.assertEqual(sup.poll_and_restart(), ["local-worker-agent"])
        self.assertEqual(len(spawned), 2)

        # Immediate second crash backs off to 4s
        spawned[1].rc = 1
        sup.poll_and_restart()
        now_box[0] += 3.0
        self.assertEqual(sup.poll_and_restart(), [])
        now_box[0] += 1.5
        self.assertEqual(sup.poll_and_restart(), ["local-worker-agent"])
        self.assertEqual(len(spawned), 3)

        sup.stop_all()
        self.assertTrue(spawned[2].terminated)

        # Entrypoint must supervise local-worker outside fatal core procs
        ep_txt = ENTRYPOINT_PATH.read_text(encoding="utf-8")
        self.assertIn("LocalWorkerSupervisor", ep_txt)
        self.assertNotIn('procs.append(("local-worker-agent"', ep_txt)
        self.assertNotIn('procs.append(("local-worker-daemon"', ep_txt)

    def test_upgrade_scripts_auth_tag_normalization_and_code_subdir_lf(self):
        master_sh = REPO_ROOT / "deploy" / "scripts" / "upgrade-master.sh"
        worker_sh = REPO_ROOT / "deploy" / "scripts" / "upgrade-worker.sh"
        for p in (master_sh, worker_sh):
            raw = p.read_bytes()
            self.assertNotIn(b"\r", raw, f"{p.name} must have strict LF line endings")

        m_txt = master_sh.read_text(encoding="utf-8")
        tags_line = next(l for l in m_txt.splitlines() if "/tags?per_page=1" in l)
        self.assertIn("AUTH_ARGS", tags_line)
        self.assertIn('version.lstrip("vV") != tag.lstrip("vV")', m_txt)
        # Verify the embedded preflight snippet accepts --version 1.0.30 against VERSION=v1.0.30
        checker = m_txt.split('"$SRC_ROOT" "$RESOLVED_TAG" <<\'PY\'\n', 1)[1].split("\nPY\n", 1)[0]
        with tempfile.TemporaryDirectory() as td:
            src = Path(td)
            (src / "VERSION").write_text("v1.0.30\n", encoding="utf-8")
            impl = src / "src" / "crawler_management" / "service.py"
            impl.parent.mkdir(parents=True)
            impl.write_text('class ManagementService:\n    MANAGEMENT_BUILD_VERSION = "v1.0.30"\n', encoding="utf-8")
            res = subprocess.run(
                [sys.executable, "-I", "-B", "-", str(src), "1.0.30"],
                input=checker, text=True, capture_output=True, timeout=15,
            )
            self.assertEqual(res.returncode, 0, res.stderr)
            self.assertEqual(res.stdout.strip(), "v1.0.30")

        w_txt = worker_sh.read_text(encoding="utf-8")
        for marker in ('"$ASSET_URL"', '"$SHA_URL"', '"$TAR_URL"', "codeload.github.com"):
            matched_lines = [l for l in w_txt.splitlines() if marker in l and "curl" in l]
            self.assertTrue(matched_lines, f"missing curl line for {marker}")
            for ln in matched_lines:
                self.assertIn("AUTH_ARGS", ln, f"AUTH_ARGS missing on line: {ln}")
        self.assertIn('$BUILD_SRC/code/go.mod', w_txt)

    def test_public_ui_proxy_redirect_host_validation_and_percent_encoded_get_api(self):
        import email.message
        import io
        import types
        from unittest import mock

        script = REPO_ROOT / "deploy" / "scripts" / "public_ui_proxy.py"
        spec = importlib.util.spec_from_file_location("spiderpro_public_ui_proxy_test", script)
        assert spec is not None and spec.loader is not None
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)

        allowed = {"spiderpro.example.com:18446", "192.0.2.10:18446"}
        ok_req = b"GET /spiderpro HTTP/1.1\r\nHost: spiderpro.example.com:18446\r\n\r\n"
        ok_resp = mod._build_https_redirect_response(ok_req, "192.0.2.10:18446", allowed).decode("ascii")
        self.assertIn("Location: https://spiderpro.example.com:18446/spiderpro\r\n", ok_resp)

        evil_req = b"GET /spiderpro HTTP/1.1\r\nHost: evil.attacker.test:18446\r\n\r\n"
        evil_resp = mod._build_https_redirect_response(evil_req, "192.0.2.10:18446", allowed).decode("ascii")
        self.assertIn("Location: https://192.0.2.10:18446/spiderpro\r\n", evil_resp)
        self.assertNotIn("evil.attacker.test", evil_resp)

        # allow_any_host=True still reflects syntactically valid Host headers
        any_resp = mod._build_https_redirect_response(
            evil_req, "192.0.2.10:18446", allowed, allow_any_host=True
        ).decode("ascii")
        self.assertIn("Location: https://evil.attacker.test:18446/spiderpro\r\n", any_resp)

        # GET /api/v1/ allowlist accepts valid %XX percent-encoded segments and rejects encoded traversal
        def run_get(path: str):
            sent_codes: list[int] = []

            class DummyResp:
                status = 200
                will_close = True
                msg = email.message.Message()

                def getheader(self, name, default=None):
                    return "application/json" if name.lower() == "content-type" else default

                def read(self, n=-1):
                    return b'{"ok":true}'

            class DummyUpstream:
                def __init__(self, *a, **kw):
                    pass

                def request(self, *a, **kw):
                    pass

                def getresponse(self):
                    return DummyResp()

                def close(self):
                    pass

            hdrs = email.message.Message()
            hdrs["Host"] = "127.0.0.1:18446"
            h = object.__new__(mod.Handler)
            h.command = "GET"
            h.path = path
            h.headers = hdrs
            h.client_address = ("127.0.0.1", 50000)
            h.rfile = io.BytesIO()
            h.wfile = io.BytesIO()
            h.server = types.SimpleNamespace(
                allowed_host_headers={"127.0.0.1:18446"},
                allow_any_host=False,
                upstream_context=None,
                require_auth=False,
                operator_token="",
                tls_context=None,
            )
            h.send_response = lambda code: sent_codes.append(code)
            h.send_header = lambda k, v: None
            h.end_headers = lambda: None
            h.log_message = lambda *a: None
            with mock.patch.object(mod, "Upstream", DummyUpstream):
                h.forward()
            return sent_codes

        self.assertEqual(run_get("/api/v1/projects/demo%20proj/files/%E6%B5%8B%E8%AF%95.py"), [200])
        self.assertEqual(run_get("/api/v1/projects/%2e%2e/secrets"), [400])
        self.assertEqual(run_get("/api/v1/projects/%ZZinvalid"), [404])


if __name__ == "__main__":
    unittest.main()
