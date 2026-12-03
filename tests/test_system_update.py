from __future__ import annotations

import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock
import urllib.error

CODE_ROOT = Path(__file__).resolve().parents[1]
SRC_ROOT = CODE_ROOT / "src"
if str(SRC_ROOT) not in sys.path:
    sys.path.insert(0, str(SRC_ROOT))

from crawler_management.service import ManagementError, ManagementService


class _MemoryUpdateService(ManagementService):
    """Minimal in-memory harness exercising real system update methods without PG."""

    def __init__(self, initial_entities: dict | None = None):
        self._entities = dict(initial_entities or {})
        self.recorded: list[dict] = []

    def _latest_entity_map(self, entity_type: str) -> dict:
        return dict(self._entities.get(entity_type, {}))

    def record_entity_lifecycle(self, actor: str, entity_type: str, entity_id: str, action: str, payload: dict, *, key: str):
        rec = {"action": action, "payload": dict(payload), "actor": actor, "key": key}
        self._entities.setdefault(entity_type, {})[entity_id] = rec
        self.recorded.append(rec)
        return rec


class _FakeHTTPResponse:
    def __init__(self, body: bytes, final_url: str = ""):
        self._buf = io.BytesIO(body)
        self._final_url = final_url

    def read(self, n: int = -1) -> bytes:
        return self._buf.read(n)

    def geturl(self) -> str:
        return self._final_url

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


SAMPLE_ATOM_XML = """<?xml version="1.0" encoding="UTF-8"?>
<feed xmlns="http://www.w3.org/2005/Atom">
  <id>tag:github.com,2008:https://github.com/summer12433/SpiderPro/releases</id>
  <entry>
    <title>SpiderPro v1.2.3</title>
    <updated>2026-11-30T03:38:12Z</updated>
    <link rel="alternate" type="text/html" href="https://github.com/summer12433/SpiderPro/releases/tag/v1.2.3"/>
    <content type="html">&lt;p&gt;Added zero-rate-limit updater &amp;amp; HTTPS healthz.&lt;/p&gt;</content>
  </entry>
</feed>
""".encode("utf-8")


class SystemUpdateTests(unittest.TestCase):
    def test_normalize_github_repo_variants(self):
        norm = ManagementService._normalize_github_repo
        self.assertEqual(norm("summer12433/SpiderPro"), "summer12433/SpiderPro")
        self.assertEqual(norm("https://github.com/summer12433/SpiderPro"), "summer12433/SpiderPro")
        self.assertEqual(norm("https://github.com/summer12433/SpiderPro/"), "summer12433/SpiderPro")
        self.assertEqual(norm("https://github.com/summer12433/SpiderPro.git"), "summer12433/SpiderPro")
        self.assertEqual(norm("https://github.com/summer12433/SpiderPro/releases/tag/v1.0.0"), "summer12433/SpiderPro")
        self.assertEqual(norm("http://www.github.com/summer12433/SpiderPro/tree/main?tab=readme#top"), "summer12433/SpiderPro")
        self.assertEqual(norm("git@github.com:summer12433/SpiderPro.git"), "summer12433/SpiderPro")
        self.assertEqual(norm("not-a-repo"), "")
        self.assertEqual(norm("https://evil.example.com/a/b"), "")
        self.assertEqual(norm("../etc/passwd"), "")

    def test_default_update_status_uses_official_repo_and_deploy_mode(self):
        svc = _MemoryUpdateService()
        with mock.patch.dict(os.environ, {"SPIDERPRO_DEPLOY_MODE": "systemd"}, clear=False):
            os.environ.pop("SPIDERPRO_GITHUB_REPO", None)
            st = svc.get_system_update_status()
            self.assertEqual(st["github_repo"], "summer12433/SpiderPro")
            self.assertEqual(st["deploy_mode"], "systemd")
            self.assertEqual(st["version_status"], "unchecked")
            self.assertFalse(st["upgrade_command"])
        with mock.patch.dict(os.environ, {"SPIDERPRO_DEPLOY_MODE": "docker"}, clear=False):
            svc.record_entity_lifecycle("admin", "notification_config", "system_update:config", "UPSERT",
                                        {"latest_version": "v99.0.0"}, key="fixture")
            st_docker = svc.get_system_update_status()
            self.assertEqual(st_docker["deploy_mode"], "docker")
            self.assertIn("docker compose up -d --build", st_docker["upgrade_command"])

    def test_hot_update_reports_loaded_management_build_separately_from_full_install(self):
        svc = _MemoryUpdateService()
        build = (CODE_ROOT / "VERSION").read_text(encoding="utf-8").strip()
        self.assertEqual(ManagementService.MANAGEMENT_BUILD_VERSION, build, "release VERSION and running management build disagree")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "host"
            app = root / "app"
            app.mkdir(parents=True)
            (app / "VERSION").write_text("v1.0.8\n", encoding="utf-8")
            (root / "VERSION").write_text("v0.1.2", encoding="utf-8")
            with mock.patch("crawler_management.service.__file__", str(app / "src/crawler_management/service.py")):
                with mock.patch("urllib.request.urlopen", side_effect=AssertionError("status must not contact GitHub")):
                    for tag, relation, available in (("v0.1.0", "ahead", False), (build, "up_to_date", False), ("v99.0.0", "update_available", True)):
                        svc.record_entity_lifecycle("admin", "notification_config", "system_update:config", "UPSERT",
                                                    {"latest_version": tag}, key="fixture")
                        st = svc.get_system_update_status()
                        self.assertEqual((st["current_version"], st["bundle_version"], st["latest_version"]), (build, "v1.0.8", tag))
                        self.assertEqual((st["version_status"], st["has_update"], bool(st["upgrade_command"])), (relation, available, available))
                (app / "VERSION").unlink()
                self.assertEqual(svc.get_system_update_status()["bundle_version"], "v0.1.2")
                (root / "VERSION").unlink()
                st = svc.get_system_update_status()
                self.assertIsNone(st["bundle_version"])
                self.assertEqual(st["current_version"], build)

    def test_empty_check_uses_configured_repo_and_does_not_invent_latest_version(self):
        svc = _MemoryUpdateService()
        svc.record_entity_lifecycle("admin", "notification_config", "system_update:config", "UPSERT",
                                    {"github_repo": "demo/mirror", "latest_version": "v99.0.0"}, key="fixture")
        def no_tags(req, timeout=12):
            self.assertIn("/repos/demo/mirror/", req.full_url)
            if req.full_url.endswith("releases/latest"):
                raise urllib.error.HTTPError(req.full_url, 404, "no releases", hdrs=None, fp=None)
            self.assertTrue(req.full_url.endswith("tags?per_page=1"))
            return _FakeHTTPResponse(b"[]")
        with mock.patch("urllib.request.urlopen", side_effect=no_tags):
            st = svc.check_github_system_update("admin", "", key="blank")
        self.assertEqual((st["github_repo"], st["version_status"]), ("demo/mirror", "no_releases"))
        self.assertIsNone(st["latest_version"])
        self.assertFalse(st["has_update"])
        self.assertFalse(st["upgrade_command"])
        # Legacy cache represented no tags by recording the then-current version.
        svc.record_entity_lifecycle("admin", "notification_config", "system_update:config", "UPSERT",
                                    {"source": "github_empty", "latest_version": "v99.0.0"}, key="fixture")
        self.assertIsNone(svc.get_system_update_status()["latest_version"])

    def test_check_update_falls_back_to_releases_atom_when_api_rate_limited(self):
        svc = _MemoryUpdateService()

        def fake_urlopen(req, timeout=12):
            url = req.full_url
            if "api.github.com" in url:
                raise urllib.error.HTTPError(url, 403, "rate limit exceeded", hdrs=None, fp=None)
            if url.endswith("/releases.atom"):
                return _FakeHTTPResponse(SAMPLE_ATOM_XML, final_url=url)
            raise AssertionError(f"unexpected url: {url}")

        with mock.patch("urllib.request.urlopen", side_effect=fake_urlopen):
            with mock.patch.dict(os.environ, {"SPIDERPRO_DEPLOY_MODE": "systemd"}, clear=False):
                st = svc.check_github_system_update(
                    "admin",
                    "https://github.com/summer12433/SpiderPro",
                    key="k-atom-fallback",
                )
        self.assertEqual(st["github_repo"], "summer12433/SpiderPro")
        self.assertEqual(st["latest_version"], "v1.2.3")
        self.assertEqual(st["source"], "github_atom")
        self.assertTrue(st["has_update"])
        self.assertEqual(st["release_url"], "https://github.com/summer12433/SpiderPro/releases/tag/v1.2.3")
        self.assertIn("zero-rate-limit updater", st["release_notes"])
        self.assertIn("--repo summer12433/SpiderPro --version v1.2.3", st["upgrade_command"])

    def test_check_update_falls_back_to_web_redirect_when_atom_fails(self):
        svc = _MemoryUpdateService()

        def fake_urlopen(req, timeout=12):
            url = req.full_url
            if "api.github.com" in url:
                raise urllib.error.HTTPError(url, 403, "rate limit exceeded", hdrs=None, fp=None)
            if url.endswith("/releases.atom"):
                raise OSError("atom temporarily unreachable")
            if url.endswith("/releases/latest"):
                return _FakeHTTPResponse(b"<html></html>", final_url="https://github.com/summer12433/SpiderPro/releases/tag/v1.0.0")
            raise AssertionError(f"unexpected url: {url}")

        with mock.patch("urllib.request.urlopen", side_effect=fake_urlopen):
            st = svc.check_github_system_update("admin", "summer12433/SpiderPro", key="k-redir-fallback")
        self.assertEqual(st["latest_version"], "v1.0.0")
        self.assertEqual(st["source"], "github_redirect")
        self.assertFalse(st["has_update"])

    def test_atom_parser_rejects_doctype_xxe_payload(self):
        malicious = '<?xml version="1.0"?><!DOCTYPE feed [<!ENTITY x "boom">]><feed></feed>'
        self.assertIsNone(ManagementService._parse_github_releases_atom(malicious, "summer12433/SpiderPro"))

    def test_invalid_repo_rejected_with_400(self):
        svc = _MemoryUpdateService()
        with self.assertRaises(ManagementError) as ctx:
            svc.check_github_system_update("admin", "https://not-github.example/foo/bar", key="k-bad")
        self.assertEqual(ctx.exception.code, "MANAGEMENT_UPDATE_REPO_NOT_CONFIGURED")
        self.assertEqual(ctx.exception.status, 400)

    def test_upgrade_preflight_rejects_mislabeled_metadata_and_accepts_legacy_bundle(self):
        script = (CODE_ROOT / "deploy/scripts/upgrade-master.sh").read_text(encoding="utf-8")
        # Exercise the actual preflight used by the systemd shell wrapper on every OS.
        checker = script.split("\"$SRC_ROOT\" \"$RESOLVED_TAG\" <<'PY'\n", 1)[1].split("\nPY\n", 1)[0]
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp)
            impl = src / "src/crawler_management/service.py"
            impl.parent.mkdir(parents=True)
            version = ManagementService.MANAGEMENT_BUILD_VERSION
            (src / "VERSION").write_text(version, encoding="utf-8")
            def check(tag):
                return subprocess.run([sys.executable, "-I", "-B", "-", str(src), tag], input=checker,
                                      text=True, capture_output=True, timeout=15)
            impl.write_text(f'class ManagementService:\n    MANAGEMENT_BUILD_VERSION = "{version}"\n', encoding="utf-8")
            self.assertEqual(check(version).stdout.strip(), version)
            self.assertIn("BUNDLE_VERSION_TAG_MISMATCH", check("v0.0.1").stderr)
            impl.write_text('class ManagementService:\n    MANAGEMENT_BUILD_VERSION = "v0.0.1"\n', encoding="utf-8")
            self.assertIn("MANAGEMENT_BUILD_VERSION_MISMATCH", check("latest").stderr)
            impl.write_text("class ManagementService: pass", encoding="utf-8")
            self.assertEqual(check(version).returncode, 0)
            (src / "VERSION").write_text("garbage", encoding="utf-8")
            self.assertIn("BUNDLE_VERSION_INVALID", check("latest").stderr)

    def test_upgrade_master_script_and_dockerfile_contract(self):
        script_path = CODE_ROOT / "deploy" / "scripts" / "upgrade-master.sh"
        raw = script_path.read_bytes()
        self.assertNotIn(b"\r\n", raw, "upgrade-master.sh must use pure LF line endings")
        text = raw.decode("utf-8")
        self.assertNotIn("http://127.0.0.1", text, "upgrade-master.sh must verify HTTPS /healthz, not plain HTTP 308")
        self.assertNotIn("--check-or-apply", text, "migrate_database.py only supports --plan")
        self.assertIn("https://127.0.0.1:${UI_PORT}/healthz", text)
        self.assertIn("migrate_database.py\" --plan", text)
        self.assertIn("releases/latest", text)
        self.assertIn("--dry-run", text)
        self.assertIn("src/crawler_contracts", text)
        self.assertIn("src/crawler_storage", text)
        self.assertIn("python-runtime-manifest.json", text)
        self.assertIn("preflight_pins_updated", text)
        self.assertIn("crawler-platform-infra-postgres-1", text)
        self.assertIn('item.get("file")', text)
        self.assertIn("--connect-timeout 10 --max-time 20", text)
        self.assertIn("--connect-timeout 15 --max-time 180", text)
        self.assertIn("atomic_install_file", text)
        self.assertIn('mv -f "$tmp" "$dst"', text)
        self.assertIn('main "$@"', text)
        self.assertNotIn('cp -a "$SRC_ROOT/deploy/scripts/upgrade-master.sh"', text)
        self.assertIn("upgrade-worker.sh", text)
        self.assertIn("--skip-worker", text)

        worker_script = CODE_ROOT / "deploy" / "scripts" / "upgrade-worker.sh"
        w_raw = worker_script.read_bytes()
        self.assertNotIn(b"\r\n", w_raw, "upgrade-worker.sh must use pure LF line endings")
        w_txt = w_raw.decode("utf-8")
        self.assertIn("atomic_install_file", w_txt)
        self.assertIn('main "$@"', w_txt)
        self.assertIn("--check-config", w_txt)
        self.assertIn("LINUX_SERVICE_PREFLIGHT_OK", w_txt)
        self.assertIn("worker-agent-linux-", w_txt)
        self.assertIn("children", w_txt)

        dockerfile = (CODE_ROOT / "deploy" / "quickstart" / "Dockerfile").read_text(encoding="utf-8")
        self.assertIn("VERSION /app/", dockerfile)
        version_text = (CODE_ROOT / "VERSION").read_text(encoding="utf-8").strip()
        self.assertRegex(version_text, r"^v\d+\.\d+\.\d+")


if __name__ == "__main__":
    unittest.main()
