"""Opt-in PG17 settings persistence: never reads a DSN or connects to a pre-existing database.

Set CRAWLER_NATIVE_PG_TOOLS to the prepared PG17 bin directory accepted by the project
native_pg_runtime harness. In an exported source tree set CRAWLER_NATIVE_PG_HARNESS
only if the audited harness is installed separately. Run unittest discovery for this file.
Each phase is a new management service, FastAPI application, TestClient and DB connection.
"""
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import secrets
import shutil
import sys
import unittest
from unittest.mock import Mock, patch
from uuid import uuid4

CODE = Path(__file__).resolve().parents[1]


class SettingsClearNativePgTests(unittest.TestCase):
    @unittest.skipUnless(os.environ.get("CRAWLER_NATIVE_PG_TOOLS"), "opt-in owned loopback PostgreSQL 17")
    def test_deletion_barrier_and_smtp_recipient_fresh_connections(self):
        from fastapi.testclient import TestClient
        tools = Path(os.environ.get("CRAWLER_NATIVE_PG_HARNESS") or CODE / "tools").resolve()
        self.assertTrue((tools / "native_pg_runtime.py").is_file(), "missing audited native_pg_runtime harness")
        sys.path[:0] = [str(CODE / "src"), str(tools)]
        from native_pg_runtime import NativeCluster, SESSION_ROOT
        from crawler_storage.migrations import apply_migrations, load_migrations
        from crawler_storage.psycopg_migrations import PsycopgMigrationAdapter
        from crawler_management.api import Credential, create_app
        from crawler_management.service import ManagementService, TaskTemplate
        cluster = NativeCluster(Path(os.environ["CRAWLER_NATIVE_PG_TOOLS"]), allow_local_server=True)
        template = TaskTemplate("fixture", "fixture@1", ("worker",), {
            "entrypoint": {"mode":"argv", "argv":["python", "main.py"], "workdir":"."}, "timeout_sec":15,
        })
        token = secrets.token_urlsafe(36)
        credentials = (Credential("settings_fixture", "operator", hashlib.sha256(token.encode()).hexdigest()),)
        headers = {"Authorization":"Bearer " + token}
        count = 0

        def db():
            conn = cluster.connect()
            conn.execute("SET ROLE crawler_management")
            return conn

        def fresh_request(method, path, payload=None):
            nonlocal count
            count += 1
            service = ManagementService(db, (template,))
            # No listening HTTP service / real SMTP / real AI calls. Any attempted external
            # dispatch fails this test even if application code catches the error internally.
            fake_smtp = Mock(return_value={"delivered": True})
            service._deliver_smtp_email = fake_smtp
            with patch("urllib.request.urlopen", side_effect=AssertionError("outbound AI forbidden")) as http, \
                 patch("socket.create_connection", side_effect=OSError("SMTP probe blocked in fixture")) as dial, \
                 closing(TestClient(create_app(service, credentials, enable_background_patrol=False))) as client:
                res = client.request(method, path, json=payload,
                                     headers={**headers, "Idempotency-Key":uuid4().hex})
                self.assertEqual(res.status_code, 200 if not path.endswith("/models") else 400)
                http.assert_not_called()
                fake_smtp.assert_not_called()
                if not path.endswith("/email/test"):
                    dial.assert_not_called()
                return res.json()

        def get_ai_configured():
            result = fresh_request("GET", "/api/v1/ai/settings")
            row = next(b for b in result["providers"] if b["provider"] == "deepseek")
            self.assertEqual(bool(row["api_key_masked"]), row["configured"])
            return row["configured"]

        report = None
        try:
            cluster.start()
            with cluster.connect() as conn:
                revisions = load_migrations()
                apply_migrations(PsycopgMigrationAdapter(conn), revisions)
                version = conn.execute("SHOW server_version").fetchone()[0]
            with db() as conn:
                self.assertEqual(conn.execute("SELECT current_user").fetchone()[0], "crawler_management")
            ai = {"provider":"deepseek", "base_url":"https://model.invalid/v1", "model_name":"fixture"}
            fresh_request("POST", "/api/v1/ai/settings", {**ai, "api_key":secrets.token_urlsafe(32)})
            self.assertTrue(get_ai_configured())
            fresh_request("POST", "/api/v1/ai/settings", {**ai, "action":"DELETE"})
            self.assertFalse(get_ai_configured())
            fresh_request("POST", "/api/v1/ai/settings", {**ai, "api_key":""})
            self.assertFalse(get_ai_configured())
            response = fresh_request("POST", "/api/v1/ai/models", {"provider":"deepseek"})
            self.assertEqual(response["code"], "MANAGEMENT_AI_MODEL_NOT_CONFIGURED")
            with db() as conn:
                ai_revisions = conn.execute("""SELECT action, api_key_secret <> '' FROM crawler.platform_ai_configs
                    WHERE provider='deepseek' ORDER BY recorded_at, revision_id""").fetchall()
                self.assertEqual(ai_revisions, [("UPSERT",True), ("DELETE",False), ("UPSERT",False)])

            smtp = dict(enabled=True, smtp_host="smtp.invalid", smtp_port=587, smtp_user="fixture",
                        from_email="from@example.invalid", to_emails="to@example.invalid", use_tls=True)
            route = "/api/v1/settings/email"
            fresh_request("POST", route, {**smtp, "smtp_password":secrets.token_urlsafe(32)})
            first = fresh_request("GET", route)
            self.assertTrue(first["smtp_password_masked"] and first["to_emails"])
            test = fresh_request("POST", route + "/test", {"to_emails":""})
            self.assertFalse(test["delivered"])
            self.assertTrue(fresh_request("GET", route)["to_emails"])   # testing is not saving
            fresh_request("POST", route, {**smtp, "to_emails":"", "clear_password":True})
            fresh_request("POST", route, {**smtp, "to_emails":"", "smtp_password":""})
            last = fresh_request("GET", route)
            self.assertTrue(last["enabled"]); self.assertFalse(last["smtp_password_masked"] or last["to_emails"])
            with db() as conn:
                smtp_revisions = conn.execute("""SELECT to_emails <> '', smtp_password <> '' FROM crawler.platform_smtp_configs
                    ORDER BY recorded_at, revision_id""").fetchall()
                self.assertEqual(smtp_revisions, [(True,True), (False,False), (False,False)])
            report = {"postgres":version,"migrations":len(revisions),"fresh_management_apps":count,
                      "role":"crawler_management","owned_loopback_identity_verified":all(cluster.identity_checks.values()),
                      "ai_rev_actions_key_present":ai_revisions,"smtp_revs_recipient_password_present":smtp_revisions,
                      "actual_external_messages":0,"production_contacted":False}
        finally:
            cluster.stop()
            if cluster.stopped and cluster.root:
                session = cluster.root.resolve()
                # Clean only this harness-created direct child after confirmed owned server stop.
                self.assertEqual(session.parent, SESSION_ROOT.resolve())
                self.assertTrue(session.name.startswith("pg17-"))
                shutil.rmtree(session)
                self.assertFalse(session.exists())
        if report:
            report.update(server_stopped=cluster.stopped, isolated_session_removed=not cluster.root.exists())
            print("SETTINGS_PG17 " + json.dumps(report, sort_keys=True), flush=True)
