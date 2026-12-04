"""Unit and API tests for TaskPyro-aligned User Management, PBKDF2 Auth, and Page RBAC."""
from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import sys
import unittest

from fastapi.testclient import TestClient

CODE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CODE / "src"))
from crawler_management.api import Credential, create_app
from crawler_management.service import ManagementService, TaskTemplate


class InMemoryTaskPyroUsersService(ManagementService):
    def __init__(self):
        tpl = TaskTemplate(
            template_id="tpl-1",
            project_version_id="proj-a@" + "a" * 64,
            worker_ids=("linux-worker-01",),
            task={"entrypoint": {"mode": "argv", "argv": ["/usr/bin/python3", "main.py"], "workdir": "."}, "timeout_sec": 60},
        )
        super().__init__(lambda: None, (tpl,))
        self.revisions: list[dict] = []
        self.sessions: list[dict] = []
        self.revoked_tokens: set[str] = set()
        self.env_revisions: list[dict] = []
        self.pkg_revisions: list[dict] = []
        self.npm_revisions: list[dict] = []
        self.mirror_revisions: list[dict] = []
        self.node_checks: list[dict] = []

    def _fetch_runtime(self, _cur, profile_id: str) -> dict:
        return {
            "profile_id": profile_id,
            "worker_id": "linux-worker-01",
            "os": "linux",
            "arch": "amd64",
            "python_version": "3.13",
            "python_path": "/root/miniconda3/bin/python3",
            "node_version": "20.11",
            "node_path": "/usr/bin/node",
            "enabled": True,
            "created_at": datetime.now(timezone.utc).isoformat(),
        }

    @contextmanager
    def transaction(self):
        yield self._Cursor(self)

    class _Cursor:
        def __init__(self, svc: "InMemoryTaskPyroUsersService"):
            self.svc = svc
            self._one = None
            self._all: list[dict] = []

        def execute(self, sql: str, params=()):
            s = " ".join(sql.split())
            self._one = None
            self._all = []
            now = datetime.now(timezone.utc)
            if "SELECT DISTINCT ON (username)" in s and "FROM crawler.platform_user_revisions" in s:
                latest_by_u: dict[str, dict] = {}
                for r in self.svc.revisions:
                    latest_by_u[r["username"]] = r
                self._all = [dict(v) for _, v in sorted(latest_by_u.items())]
            elif "FROM crawler.platform_user_revisions WHERE actor_id=%s AND idempotency_key_sha256=%s" in s:
                actor, kh = params
                found = next((r for r in self.svc.revisions if r["actor_id"] == actor and r["idempotency_key_sha256"] == kh), None)
                self._one = dict(found) if found else None
            elif "FROM crawler.platform_user_revisions WHERE username=%s ORDER BY recorded_at DESC" in s:
                uname = params[0]
                matches = [r for r in self.svc.revisions if r["username"] == uname]
                self._one = dict(matches[-1]) if matches else None
            elif s.startswith("INSERT INTO crawler.platform_user_revisions("):
                if "'UPSERT'" in s:
                    rev_id, uname, dname, trole, salt_hex, pwd_hash, paths_j, projs_j, envs_j, actor, kh, rh = params
                    row = {
                        "revision_id": str(rev_id),
                        "username": uname,
                        "display_name": dname,
                        "tp_role": trole,
                        "action": "UPSERT",
                        "password_salt_hex": salt_hex,
                        "password_pbkdf2_sha256": pwd_hash,
                        "allowed_paths": json.loads(paths_j),
                        "allowed_projects": json.loads(projs_j),
                        "allowed_environments": json.loads(envs_j),
                        "actor_id": actor,
                        "idempotency_key_sha256": kh,
                        "request_sha256": rh,
                        "recorded_at": now.isoformat(),
                    }
                    self.svc.revisions.append(row)
                    self._one = dict(row)
                else:
                    rev_id, uname, dname, trole, salt_hex, pwd_hash, actor, kh, rh = params
                    row = {
                        "revision_id": str(rev_id),
                        "username": uname,
                        "display_name": dname,
                        "tp_role": trole,
                        "action": "DELETE",
                        "password_salt_hex": salt_hex,
                        "password_pbkdf2_sha256": pwd_hash,
                        "allowed_paths": [],
                        "allowed_projects": [],
                        "allowed_environments": [],
                        "actor_id": actor,
                        "idempotency_key_sha256": kh,
                        "request_sha256": rh,
                        "recorded_at": now.isoformat(),
                    }
                    self.svc.revisions.append(row)
            elif s.startswith("INSERT INTO crawler.platform_user_sessions("):
                sid, uname, tsha, ttl = params
                self.svc.sessions.append({
                    "session_id": str(sid),
                    "username": uname,
                    "token_sha256": tsha,
                    "expires_at": now + timedelta(seconds=int(ttl)),
                })
            elif "FROM crawler.platform_session_revocations WHERE token_sha256=%s" in s:
                self._one = {"1": 1} if params[0] in self.svc.revoked_tokens else None
            elif s.startswith("INSERT INTO crawler.platform_session_revocations("):
                if "SELECT gen_random_uuid()" in s:
                    self.svc.revoked_tokens.update(row["token_sha256"] for row in self.svc.sessions
                                                   if row["username"] == params[1] and row["expires_at"] > now)
                else:
                    self.svc.revoked_tokens.add(params[1])
            elif "FROM crawler.platform_user_sessions s JOIN LATERAL" in s:
                tsha = params[0]
                found = next((x for x in self.svc.sessions if x["token_sha256"] == tsha and x["expires_at"] > now), None)
                self._one = {"username": found["username"]} if found else None
            elif "SELECT DISTINCT ON (var_name)" in s and "FROM crawler.platform_env_var_revisions" in s:
                latest_env: dict[str, dict] = {}
                for r in self.svc.env_revisions:
                    latest_env[r["var_name"]] = r
                self._all = [dict(v) for _, v in sorted(latest_env.items())]
            elif "FROM crawler.platform_env_var_revisions WHERE actor_id=%s AND idempotency_key_sha256=%s" in s:
                actor, kh = params
                found = next((r for r in self.svc.env_revisions if r["actor_id"] == actor and r["idempotency_key_sha256"] == kh), None)
                self._one = dict(found) if found else None
            elif "FROM crawler.platform_env_var_revisions WHERE var_name=%s ORDER BY recorded_at DESC" in s:
                vname = params[0]
                matches = [r for r in self.svc.env_revisions if r["var_name"] == vname]
                self._one = dict(matches[-1]) if matches else None
            elif s.startswith("INSERT INTO crawler.platform_env_var_revisions("):
                if "'UPSERT'" in s:
                    rid, vname, vval, is_sec, desc, actor, kh, rh = params
                    row = {
                        "revision_id": str(rid), "var_name": vname, "var_value": vval,
                        "is_secret": is_sec, "description": desc, "action": "UPSERT",
                        "actor_id": actor, "idempotency_key_sha256": kh, "request_sha256": rh,
                        "recorded_at": now.isoformat(),
                    }
                    self.svc.env_revisions.append(row)
                    self._one = dict(row)
                else:
                    rid, vname, actor, kh, rh = params
                    self.svc.env_revisions.append({
                        "revision_id": str(rid), "var_name": vname, "var_value": "",
                        "is_secret": False, "description": "", "action": "DELETE",
                        "actor_id": actor, "idempotency_key_sha256": kh, "request_sha256": rh,
                        "recorded_at": now.isoformat(),
                    })
            elif "SELECT DISTINCT ON (package_name)" in s and "FROM crawler.platform_npm_package_revisions" in s:
                pid = params[0]
                latest_n: dict[str, dict] = {}
                for r in self.svc.npm_revisions:
                    if r["profile_id"] == pid:
                        latest_n[r["package_name"]] = r
                self._all = [dict(v) for _, v in sorted(latest_n.items())]
            elif "FROM crawler.platform_npm_package_revisions WHERE actor_id=%s AND idempotency_key_sha256=%s" in s:
                actor, kh = params
                found = next((r for r in self.svc.npm_revisions if r["actor_id"] == actor and r["idempotency_key_sha256"] == kh), None)
                self._one = dict(found) if found else None
            elif s.startswith("INSERT INTO crawler.platform_npm_package_revisions("):
                if "'INSTALL'" in s:
                    rid, pid, pname, vspec, srun, actor, kh, rh = params
                    self.svc.npm_revisions.append({
                        "revision_id": str(rid), "profile_id": pid, "package_name": pname,
                        "version_spec": vspec, "action": "INSTALL", "sync_run_id": srun,
                        "actor_id": actor, "idempotency_key_sha256": kh, "request_sha256": rh,
                        "recorded_at": now.isoformat(),
                    })
                else:
                    rid, pid, pname, actor, kh, rh = params
                    self.svc.npm_revisions.append({
                        "revision_id": str(rid), "profile_id": pid, "package_name": pname,
                        "version_spec": "removed", "action": "UNINSTALL", "sync_run_id": None,
                        "actor_id": actor, "idempotency_key_sha256": kh, "request_sha256": rh,
                        "recorded_at": now.isoformat(),
                    })
            elif "SELECT DISTINCT ON (ecosystem, mirror_key)" in s and "FROM crawler.platform_mirror_revisions" in s:
                latest_m: dict[tuple[str, str], dict] = {}
                for r in self.svc.mirror_revisions:
                    latest_m[(r["ecosystem"], r["mirror_key"])] = r
                self._all = [dict(v) for _, v in sorted(latest_m.items())]
            elif "SELECT DISTINCT ON (mirror_key)" in s and "FROM crawler.platform_mirror_revisions WHERE ecosystem=%s" in s:
                eco = params[0]
                latest_e: dict[str, dict] = {}
                for r in self.svc.mirror_revisions:
                    if r["ecosystem"] == eco:
                        latest_e[r["mirror_key"]] = r
                self._all = [dict(v) for _, v in sorted(latest_e.items())]
            elif "FROM crawler.platform_mirror_revisions WHERE actor_id=%s AND idempotency_key_sha256=%s" in s:
                actor, kh = params
                found = next((r for r in self.svc.mirror_revisions if r["actor_id"] == actor and r["idempotency_key_sha256"] == kh), None)
                self._one = dict(found) if found else None
            elif s.startswith("INSERT INTO crawler.platform_mirror_revisions("):
                if "'UPSERT'" in s:
                    if "false,'UPSERT'" in s:
                        rid, eco, mk, murl, desc, actor, kh, rh = params
                        is_def = False
                    else:
                        rid, eco, mk, murl, desc, is_def, actor, kh, rh = params
                    self.svc.mirror_revisions.append({
                        "revision_id": str(rid), "ecosystem": eco, "mirror_key": mk, "mirror_url": murl,
                        "description": desc, "is_default": bool(is_def), "action": "UPSERT",
                        "actor_id": actor, "idempotency_key_sha256": kh, "request_sha256": rh,
                        "recorded_at": now.isoformat(),
                    })
                else:
                    rid, eco, mk, actor, kh, rh = params
                    self.svc.mirror_revisions.append({
                        "revision_id": str(rid), "ecosystem": eco, "mirror_key": mk, "mirror_url": "",
                        "description": "", "is_default": False, "action": "DELETE",
                        "actor_id": actor, "idempotency_key_sha256": kh, "request_sha256": rh,
                        "recorded_at": now.isoformat(),
                    })
            elif "FROM crawler.platform_node_check_configs ORDER BY recorded_at DESC" in s:
                self._one = dict(self.svc.node_checks[-1]) if self.svc.node_checks else None
            elif "FROM crawler.platform_node_check_configs WHERE actor_id=%s AND idempotency_key_sha256=%s" in s:
                actor, kh = params
                found = next((r for r in self.svc.node_checks if r["actor_id"] == actor and r["idempotency_key_sha256"] == kh), None)
                self._one = dict(found) if found else None
            elif s.startswith("INSERT INTO crawler.platform_node_check_configs("):
                cid, en, hrs, tw, actor, kh, rh = params
                self.svc.node_checks.append({
                    "config_id": str(cid), "enabled": en, "interval_hours": hrs, "target_worker_id": tw,
                    "actor_id": actor, "idempotency_key_sha256": kh, "request_sha256": rh,
                    "recorded_at": now.isoformat(),
                })
            elif "FROM crawler.runtime_provision_runs WHERE profile_id=%s" in s:
                self._all = []
            elif "SELECT DISTINCT ON (package_name)" in s and "FROM crawler.platform_runtime_package_revisions" in s:
                pid = params[0]
                latest_p: dict[str, dict] = {}
                for r in self.svc.pkg_revisions:
                    if r["profile_id"] == pid:
                        latest_p[r["package_name"]] = r
                self._all = [dict(v) for _, v in sorted(latest_p.items())]
            elif "FROM crawler.platform_runtime_package_revisions WHERE actor_id=%s AND idempotency_key_sha256=%s" in s:
                actor, kh = params
                found = next((r for r in self.svc.pkg_revisions if r["actor_id"] == actor and r["idempotency_key_sha256"] == kh), None)
                self._one = dict(found) if found else None
            elif s.startswith("INSERT INTO crawler.platform_runtime_package_revisions("):
                if "'INSTALL'" in s:
                    rid, pid, pname, vspec, srun, actor, kh, rh = params
                    self.svc.pkg_revisions.append({
                        "revision_id": str(rid), "profile_id": pid, "package_name": pname,
                        "version_spec": vspec, "action": "INSTALL", "sync_run_id": srun,
                        "actor_id": actor, "idempotency_key_sha256": kh, "request_sha256": rh,
                        "recorded_at": now.isoformat(),
                    })
                else:
                    rid, pid, pname, actor, kh, rh = params
                    self.svc.pkg_revisions.append({
                        "revision_id": str(rid), "profile_id": pid, "package_name": pname,
                        "version_spec": "removed", "action": "UNINSTALL", "sync_run_id": None,
                        "actor_id": actor, "idempotency_key_sha256": kh, "request_sha256": rh,
                        "recorded_at": now.isoformat(),
                    })

        def fetchone(self):
            return self._one

        def fetchall(self):
            return list(self._all)


class TaskPyroUsersAPITests(unittest.TestCase):
    def setUp(self):
        self.service = InMemoryTaskPyroUsersService()
        self.admin_token = "a" * 40
        cred = Credential("root-admin", "operator", hashlib.sha256(self.admin_token.encode()).hexdigest())
        self.client = TestClient(create_app(self.service, (cred,)), base_url="https://testserver")
        self.admin_headers = {"Authorization": f"Bearer {self.admin_token}"}

    def test_crud_pbkdf2_login_and_page_rbac_enforcement(self):
        # 1. Initially empty
        r0 = self.client.get("/api/v1/users", headers=self.admin_headers)
        self.assertEqual(r0.status_code, 200)
        self.assertEqual(r0.json()["users"], [])

        # 2. Create ordinary user restricted to ["/", "/tasks"] and readonly user
        c1 = self.client.post(
            "/api/v1/users",
            headers={**self.admin_headers, "Idempotency-Key": "u-create-1"},
            json={
                "username": "zhangsan",
                "name": "张三",
                "password": " synthetic-pass-123 ".strip(),
                "role": "user",
                "allowed_paths": ["/", "/tasks"],
                "allowed_projects": ["demo-spider-b"],
                "allowed_environments": ["linux-worker-01-miniconda-py313"],
            },
        )
        self.assertEqual(c1.status_code, 201)
        self.assertEqual(c1.json()["username"], "zhangsan")
        self.assertNotIn("password", json.dumps(c1.json()))

        c2 = self.client.post(
            "/api/v1/users",
            headers={**self.admin_headers, "Idempotency-Key": "u-create-2"},
            json={
                "username": "guest01",
                "name": "只读访客",
                "password": "guest-pass-456",
                "role": "readonly",
                "allowed_paths": ["/"],
            },
        )
        self.assertEqual(c2.status_code, 201)

        # 3. Wrong password rejected; right password issues session token
        bad_login = self.client.post("/api/v1/users/login", json={"username": "zhangsan", "password": "wrong-password"})
        self.assertEqual(bad_login.status_code, 401)

        ok_login = self.client.post("/api/v1/users/login", json={"username": "zhangsan", "password": "synthetic-pass-123"})
        self.assertEqual(ok_login.status_code, 200)
        self.assertIn("tp_session=", ok_login.headers.get("set-cookie", ""))
        user_tok = ok_login.json()["access_token"]
        user_headers = {"Authorization": f"Bearer {user_tok}"}
        # Cookie-only GET /api/v1/me works across browser F5 reload without Authorization header
        me_cookie = self.client.get("/api/v1/me")
        self.assertEqual(me_cookie.status_code, 200)
        self.assertEqual(me_cookie.json()["username"], "zhangsan")

        me = self.client.get("/api/v1/me", headers=user_headers)
        self.assertEqual(me.status_code, 200)
        self.assertEqual(me.json()["tp_role"], "user")
        self.assertEqual(me.json()["name"], "张三")
        self.assertEqual(me.json()["allowed_paths"], ["/", "/tasks"])

        # 4. Ordinary user cannot create users (admin_principal required) or mutate unauthorized /projects
        forbid_u = self.client.post(
            "/api/v1/users",
            headers={**user_headers, "Idempotency-Key": "u-forbid-1"},
            json={"username": "hacker", "name": "H", "password": "password123", "role": "admin"},
        )
        self.assertEqual(forbid_u.status_code, 403)

        forbid_proj = self.client.post(
            "/api/v1/deployments/renew-active",
            headers={**user_headers, "Idempotency-Key": "u-forbid-2"},
            json={},
        )
        self.assertEqual(forbid_proj.status_code, 403)

        # 5. Readonly user cannot execute any write endpoint
        ro_login = self.client.post("/api/v1/users/login", json={"username": "guest01", "password": "guest-pass-456"})
        ro_tok = ro_login.json()["access_token"]
        ro_forbid = self.client.post(
            "/api/v1/runs/reconcile-expired",
            headers={"Authorization": f"Bearer {ro_tok}", "Idempotency-Key": "ro-1"},
            json={},
        )
        self.assertEqual(ro_forbid.status_code, 403)

        # 6. Update user & delete guest01 -> guest01 session immediately revoked
        upd = self.client.post(
            "/api/v1/users/zhangsan/update",
            headers={**self.admin_headers, "Idempotency-Key": "u-upd-1"},
            json={"name": "张三(组长)", "role": "admin", "allowed_paths": ["/"]},
        )
        self.assertEqual(upd.status_code, 200)
        self.assertEqual(upd.json()["role"], "admin")
        self.assertIn("/users", upd.json()["allowed_paths"])

        dele = self.client.post(
            "/api/v1/users/guest01/delete",
            headers={**self.admin_headers, "Idempotency-Key": "u-del-1"},
            json={},
        )
        self.assertEqual(dele.status_code, 200)
        self.assertEqual(self.client.get("/api/v1/me", headers={"Authorization": f"Bearer {ro_tok}"}).status_code, 401)

        # 7. Self-service password change + logout token revocation
        chg = self.client.post(
            "/api/v1/users/me/password",
            headers={**user_headers, "Idempotency-Key": "pwd-chg-1"},
            json={"current_password": "synthetic-pass-123", "new_password": "new-strong-pass-789"},
        )
        self.assertEqual(chg.status_code, 200)
        self.assertEqual(self.client.get("/api/v1/me", headers=user_headers).status_code, 401)
        fresh = self.client.post("/api/v1/users/login", json={"username":"zhangsan","password":"new-strong-pass-789",
                                                               "cookie_only":True,"remember_me":True})
        self.assertEqual(fresh.status_code, 200)
        self.assertNotIn("access_token", fresh.json())
        lo = self.client.post("/api/v1/users/logout", json={})
        self.assertEqual(lo.status_code, 200)
        self.assertIn("tp_session=logged_out", lo.headers.get("set-cookie", ""))
        self.assertEqual(self.client.get("/api/v1/me", headers=user_headers).status_code, 401)
        self.assertEqual(self.client.get("/api/v1/me").status_code, 401)
        resumed = self.client.post("/api/v1/users/bridge-resume", json={})
        self.assertEqual(resumed.status_code, 200)

        # 8. Global env vars with automatic secret masking & forbidden-name rejection
        bad_env = self.client.post(
            "/api/v1/settings/env-vars",
            headers={**self.admin_headers, "Idempotency-Key": "ev-bad"},
            json={"name": "LD_PRELOAD", "value": "/tmp/x.so"},
        )
        self.assertEqual(bad_env.status_code, 400)

        sec_env = self.client.post(
            "/api/v1/settings/env-vars",
            headers={**self.admin_headers, "Idempotency-Key": "ev-1"},
            json={"name": "PROXY_API_SECRET", "value": "top-secret-val", "description": "代理密钥"},
        )
        self.assertEqual(sec_env.status_code, 201)
        self.assertTrue(sec_env.json()["is_secret"])
        self.assertEqual(sec_env.json()["value"], "••••••••")
        self.assertNotIn("top-secret-val", json.dumps(sec_env.json()))
        # Resolved template merges global env vars into Worker task["env"]
        resolved_tpl = self.service._resolve_template("tpl-1")
        self.assertEqual(resolved_tpl.task["env"]["PROXY_API_SECRET"], "top-secret-val")

        del_env = self.client.post(
            "/api/v1/settings/env-vars/PROXY_API_SECRET/delete",
            headers={**self.admin_headers, "Idempotency-Key": "ev-del-1"},
            json={},
        )
        self.assertEqual(del_env.status_code, 200)
        self.assertEqual(self.client.get("/api/v1/settings/env-vars", headers=self.admin_headers).json()["env_vars"], [])
        self.assertNotIn("env", self.service._resolve_template("tpl-1").task)

        # 9. Runtime pip package manager (install -> list -> uninstall)
        inst = self.client.post(
            "/api/v1/environments/runtimes/linux-worker-01-miniconda-py313/packages",
            headers={**self.admin_headers, "Idempotency-Key": "pip-inst-1"},
            json={"package_spec": "httpx==0.27.2\nDrissionPage==4.1.0"},
        )
        self.assertEqual(inst.status_code, 201)
        pkg_names = [p["name"] for p in inst.json()["packages"]]
        self.assertIn("httpx", pkg_names)
        self.assertIn("DrissionPage", pkg_names)

        uninst = self.client.post(
            "/api/v1/environments/runtimes/linux-worker-01-miniconda-py313/packages/httpx/delete",
            headers={**self.admin_headers, "Idempotency-Key": "pip-del-1"},
            json={},
        )
        self.assertEqual(uninst.status_code, 200)
        after_pkgs = self.client.get(
            "/api/v1/environments/runtimes/linux-worker-01-miniconda-py313/packages",
            headers=self.admin_headers,
        ).json()["packages"]
        self.assertNotIn("httpx", [p["name"] for p in after_pkgs])
        self.assertIn("DrissionPage", [p["name"] for p in after_pkgs])

        # 10. Node.js npm package manager (including scoped @babel/core@7.25.2) + PyPI/npm mirrors + Node Schedule Check
        npm_inst = self.client.post(
            "/api/v1/environments/runtimes/linux-worker-01-miniconda-py313/npm-packages",
            headers={**self.admin_headers, "Idempotency-Key": "npm-inst-1"},
            json={"package_spec": "axios@1.7.7\n@babel/core@7.25.2"},
        )
        self.assertEqual(npm_inst.status_code, 201)
        npm_names = [p["name"] for p in npm_inst.json()["packages"]]
        self.assertIn("axios", npm_names)
        self.assertIn("@babel/core", npm_names)

        npm_del = self.client.post(
            "/api/v1/environments/runtimes/linux-worker-01-miniconda-py313/npm-packages/delete",
            headers={**self.admin_headers, "Idempotency-Key": "npm-del-1"},
            json={"package_name": "@babel/core"},
        )
        self.assertEqual(npm_del.status_code, 200)
        after_npm = self.client.get(
            "/api/v1/environments/runtimes/linux-worker-01-miniconda-py313/npm-packages",
            headers=self.admin_headers,
        ).json()["packages"]
        self.assertNotIn("@babel/core", [p["name"] for p in after_npm])
        self.assertIn("axios", [p["name"] for p in after_npm])

        mir_save = self.client.post(
            "/api/v1/environments/mirrors",
            headers={**self.admin_headers, "Idempotency-Key": "mir-1"},
            json={"ecosystem": "pypi", "key": "aliyun", "url": "https://mirrors.aliyun.com/pypi/simple/", "is_default": True},
        )
        self.assertEqual(mir_save.status_code, 201)
        self.assertEqual(self.service._resolve_template("tpl-1").task["env"]["PIP_INDEX_URL"], "https://mirrors.aliyun.com/pypi/simple/")

        nc_save = self.client.post(
            "/api/v1/workers/schedule-check",
            headers={**self.admin_headers, "Idempotency-Key": "nc-1"},
            json={"enabled": True, "interval_hours": 2.5, "target_worker_id": "linux-worker-01"},
        )
        self.assertEqual(nc_save.status_code, 200)
        self.assertEqual(nc_save.json()["interval_hours"], 2.5)

    def test_p2_project_env_acl_user_enum_block_login_rate_limit_and_secure_cookie(self):
        """P2 security hardening: project/env ACL on mutators, user-list RBAC, 429 brute-force limit, HTTPS Secure cookie."""
        # Create a scoped operator user limited to proj-a & env-a, without /users
        c = self.client.post(
            "/api/v1/users",
            headers={**self.admin_headers, "Idempotency-Key": "p2-u-1"},
            json={
                "username": "scoped_op",
                "name": "受限研发",
                "password": "scoped-password-999",
                "role": "user",
                "allowed_paths": ["/", "/tasks", "/projects", "/environments"],
                "allowed_projects": ["proj-a"],
                "allowed_environments": ["env-a"],
            },
        )
        self.assertEqual(c.status_code, 201)

        # Login with X-Forwarded-Proto: https -> Set-Cookie includes Secure
        ok = self.client.post(
            "/api/v1/users/login",
            headers={"X-Forwarded-Proto": "https"},
            json={"username": "scoped_op", "password": "scoped-password-999"},
        )
        self.assertEqual(ok.status_code, 200)
        sc = ok.headers.get("set-cookie", "").lower()
        self.assertIn("httponly", sc)
        self.assertIn("secure", sc)
        op_hdrs = {"Authorization": f"Bearer {ok.json()['access_token']}"}

        # Non-admin without /users cannot enumerate /api/v1/users
        r_users = self.client.get("/api/v1/users", headers=op_hdrs)
        self.assertEqual(r_users.status_code, 403)

        # Project ACL blocks out-of-scope project_id on git-pull & task upsert
        r_git = self.client.post(
            "/api/v1/projects/proj-forbidden/git-pull",
            headers={**op_hdrs, "Idempotency-Key": "p2-git-1"},
            json={},
        )
        self.assertEqual(r_git.status_code, 403)

        r_task = self.client.post(
            "/api/v1/taskpyro/tasks",
            headers={**op_hdrs, "Idempotency-Key": "p2-tsk-1"},
            json={
                "name": "bad-proj-task", "worker_id": "linux-worker-01",
                "project_id": "proj-forbidden", "env_id": "env-a",
            },
        )
        self.assertEqual(r_task.status_code, 403)

        # Environment ACL blocks out-of-scope profile_id on /shell & task upsert
        r_sh = self.client.post(
            "/api/v1/environments/runtimes/env-forbidden/shell",
            headers={**op_hdrs, "Idempotency-Key": "p2-sh-1"},
            json={"command": "pip list"},
        )
        self.assertEqual(r_sh.status_code, 403)

        r_task_env = self.client.post(
            "/api/v1/taskpyro/tasks",
            headers={**op_hdrs, "Idempotency-Key": "p2-tsk-2"},
            json={
                "name": "bad-env-task", "worker_id": "linux-worker-01",
                "project_id": "proj-a", "env_id": "env-forbidden",
            },
        )
        self.assertEqual(r_task_env.status_code, 403)

        # Brute-force login rate limiter triggers 429 on 6th attempt after 5 failures
        for i in range(5):
            bad = self.client.post(
                "/api/v1/users/login",
                headers={"X-Forwarded-For": "10.0.0.99"},
                json={"username": "scoped_op", "password": f"wrong-pass-{i}"},
            )
            self.assertEqual(bad.status_code, 401)
        limited = self.client.post(
            "/api/v1/users/login",
            headers={"X-Forwarded-For": "10.0.0.99"},
            json={"username": "scoped_op", "password": "scoped-password-999"},
        )
        self.assertEqual(limited.status_code, 429)
        self.assertEqual(limited.json().get("code"), "MANAGEMENT_LOGIN_RATE_LIMITED")

    def test_default_admin_bootstrap_admin123_and_preserves_password_change(self):
        # Fresh deployment: first admin/admin123 login lazily seeds admin with admin123
        r_login = self.client.post(
            "/api/v1/users/login",
            headers={"X-Forwarded-For": "10.0.0.101"},
            json={"username": "admin", "password": "admin123"},
        )
        self.assertEqual(r_login.status_code, 200)
        tok = r_login.json()["access_token"]
        self.assertEqual(r_login.json()["user"]["username"], "admin")
        self.assertEqual(r_login.json()["user"]["role"], "admin")

        # Calling ensure_default_admin_user again is a strict no-op
        self.assertFalse(self.service.ensure_default_admin_user())

        # User changes admin password via self-service endpoint
        r_chg = self.client.post(
            "/api/v1/users/me/password",
            headers={"Authorization": f"Bearer {tok}", "Idempotency-Key": "chg-admin-1"},
            json={"current_password": "admin123", "new_password": "my-custom-pass-987"},
        )
        self.assertEqual(r_chg.status_code, 200)

        # Simulated restart / re-bootstrap MUST NOT reset admin password back to admin123
        self.assertFalse(self.service.ensure_default_admin_user())
        r_old = self.client.post(
            "/api/v1/users/login",
            headers={"X-Forwarded-For": "10.0.0.102"},
            json={"username": "admin", "password": "admin123"},
        )
        self.assertEqual(r_old.status_code, 401)
        r_new = self.client.post(
            "/api/v1/users/login",
            headers={"X-Forwarded-For": "10.0.0.102"},
            json={"username": "admin", "password": "my-custom-pass-987"},
        )
        self.assertEqual(r_new.status_code, 200)


if __name__ == "__main__":
    unittest.main()
