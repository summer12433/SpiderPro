"""Bot/SMTP configuration round trips through FastAPI + the real service (memory SQL adapter, no network)."""
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
from pathlib import Path
from secrets import token_urlsafe
import sys
import unittest
from unittest.mock import Mock, patch
from uuid import uuid4

from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from crawler_management.api import Credential, create_app
from crawler_management.service import ManagementService


class NotificationStore:
    def __init__(self):
        self.bots = {}
        self.smtp = None

    @contextmanager
    def transaction(self):
        store = self

        class Cursor:
            def execute(self, sql, args=()):
                text = " ".join(sql.split())
                if "FROM crawler.platform_ai_configs" in text:
                    self.rows = []
                elif "FROM crawler.platform_bot_configs" in text:
                    self.rows = ([store.bots.get(args[0])] if args else list(store.bots.values()))
                elif text.startswith("INSERT INTO crawler.platform_bot_configs"):
                    _, platform, enabled, app_id, secret, url, model, *_ = args
                    store.bots[platform] = dict(platform=platform, enabled=enabled, app_id=app_id,
                                                app_secret=secret, webhook_url=url, model_provider=model)
                elif "FROM crawler.platform_smtp_configs" in text:
                    self.rows = [store.smtp] if store.smtp else []
                elif text.startswith("INSERT INTO crawler.platform_smtp_configs"):
                    _, enabled, host, port, user, password, sender, recipients, tls, *_ = args
                    store.smtp = dict(enabled=enabled, smtp_host=host, smtp_port=port, smtp_user=user,
                                      smtp_password=password, from_email=sender, to_emails=recipients,
                                      use_tls=tls, recorded_at=datetime.now(timezone.utc))
                else:
                    raise AssertionError("unexpected SQL in bot/SMTP configuration test")

            def fetchone(self):
                return self.rows[0] if self.rows else None

            def fetchall(self):
                return self.rows

        yield Cursor()


class BotAndSmtpConfigTests(unittest.TestCase):
    def setUp(self):
        self.store = NotificationStore()
        self.service = object.__new__(ManagementService)
        self.service.transaction = self.store.transaction
        self.service._latest_entity_map = lambda kind: {}
        self.service._get_alert_policy_config = lambda: {"enabled": True}
        self.service.get_node_schedule_check_config = lambda: {}
        self.service.list_workers = lambda: []
        self.service._deliver_smtp_email = Mock(return_value={"delivered": True})
        self.service._deliver_channel_http = Mock(return_value={"delivered": True})
        token = token_urlsafe(32)
        self.headers = {"Authorization": "Bearer " + token}
        self.client = TestClient(create_app(self.service, (Credential("tester", "operator", hashlib.sha256(token.encode()).hexdigest()),)))
        self.addCleanup(self.client.close)

    def post(self, route, body):
        return self.client.post(route, json=body, headers={**self.headers, "Idempotency-Key": uuid4().hex})

    def test_bot_keep_clear_replace_and_dispatch_only_when_configured_and_enabled(self):
        def save(platform, url=None, enabled=True):
            body = {"platform": platform, "enabled": enabled}
            if url is not None:
                body["webhook_url"] = url
            response = self.post("/api/v1/ai/bots", body)
            self.assertEqual(response.status_code, 200)
            return next(b for b in response.json()["bots"] if b["platform"] == platform)

        def refresh(platform):
            res = self.client.get("/api/v1/ai/settings", headers=self.headers)
            self.assertEqual(res.status_code, 200)
            return next(b for b in res.json()["bots"] if b["platform"] == platform)

        self.service._is_synthetic_alert_url = lambda _: False  # delivery itself remains mocked
        for platform in ("wecom", "feishu", "dingtalk"):
            with self.subTest(platform=platform):
                old = "https://bot.invalid/send?key=" + uuid4().hex
                new = "https://bot.invalid/send?key=" + uuid4().hex
                first = save(platform, old)
                self.assertTrue(first["webhook_configured"])
                self.assertNotEqual(first["webhook_url"], old)
                self.assertIn("****", first["webhook_url"])
                for keep in (None, "", first["webhook_url"]):
                    self.assertEqual(save(platform, keep)["webhook_url"], first["webhook_url"])
                    self.assertEqual(self.store.bots[platform]["webhook_url"], old)
                save(platform, new, enabled=False)
                self.assertEqual(self.store.bots[platform]["webhook_url"], new)
                self.assertEqual(self.service._dispatch_taskpyro_external_alerts("test", "test")["attempted"], 0)
                overview = self.service.get_taskpyro_alerts_overview()
                channel = next(c for c in overview["channels"] if c["id"] == platform)
                self.assertTrue(channel["configured"]); self.assertFalse(channel["enabled"])
                save(platform, enabled=True)
                self.assertEqual(self.service._dispatch_taskpyro_external_alerts("test", "test")["delivered"], 1)
                self.assertEqual(self.service._deliver_channel_http.call_args.args[1], new)
                self.service._deliver_channel_http.reset_mock()
                self.assertFalse(save(platform, "__CLEAR__")["webhook_configured"])
                self.assertEqual(refresh(platform)["webhook_url"], "")
                channel = next(c for c in self.service.get_taskpyro_alerts_overview()["channels"] if c["id"] == platform)
                self.assertFalse(channel["configured"]); self.assertFalse(channel["enabled"])
                self.assertEqual(self.service._dispatch_taskpyro_external_alerts("test", "test")["attempted"], 0)
                self.service._deliver_channel_http.assert_not_called()

    def test_smtp_old_password_bound_to_server_port_account_and_tls_for_test_and_save(self):
        route = "/api/v1/settings/email"
        original = dict(enabled=True, smtp_host="mail-a.invalid", smtp_port=587, smtp_user="mailer",
                        from_email="bot@example.invalid", to_emails="ops@example.invalid", use_tls=True)
        previous, fresh = uuid4().hex, uuid4().hex
        self.assertEqual(self.post(route, {**original, "smtp_password": previous}).status_code, 200)
        self.assertEqual(self.post(route + "/test", {}).status_code, 200)
        self.assertEqual(self.service._deliver_smtp_email.call_args.args[0]["smtp_password"], previous)
        self.service._deliver_smtp_email.reset_mock()
        for change in ({"smtp_host": "mail-b.invalid"}, {"smtp_port": 465}, {"smtp_user": "other"}, {"use_tls": False}):
            with self.subTest(change=change), patch("socket.create_connection", side_effect=AssertionError("must reject before dialing")):
                self.assertEqual(self.post(route + "/test", {**change, "smtp_password": "••••••••"}).status_code, 400)
                bad_save = self.post(route, {**original, **change, "smtp_password": ""})
                self.assertEqual(bad_save.status_code, 400)
                self.assertEqual(bad_save.json()["code"], "MANAGEMENT_SMTP_PASSWORD_REQUIRED")
                self.assertEqual(self.store.smtp["smtp_password"], previous)
                self.assertEqual(self.store.smtp["smtp_host"], original["smtp_host"])
                self.service._deliver_smtp_email.assert_not_called()
        self.assertEqual(self.post(route + "/test", {"smtp_host": "MAIL-A.INVALID", "to_emails": "team@example.invalid"}).status_code, 200)
        self.assertEqual(self.service._deliver_smtp_email.call_args.args[0]["smtp_password"], previous)
        self.assertEqual(self.post(route + "/test", {"smtp_host": "mail-b.invalid", "smtp_password": fresh}).status_code, 200)
        self.assertEqual(self.service._deliver_smtp_email.call_args.args[0]["smtp_password"], fresh)
        self.assertEqual(self.store.smtp["smtp_password"], previous)  # test never writes credentials
        replacement = self.post(route, {**original, "smtp_host": "mail-b.invalid", "smtp_password": fresh})
        self.assertEqual(replacement.status_code, 200)
        self.assertEqual(self.store.smtp["smtp_password"], fresh)
        self.assertNotIn(fresh, replacement.text)
        anon = self.post(route, {**original, "smtp_user": "", "smtp_password": ""})
        self.assertEqual(anon.status_code, 200)
        self.assertEqual(self.store.smtp["smtp_password"], "")
