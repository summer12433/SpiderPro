"""Linux Master PG/Redis operations, gated and scoped to an owned root/project.

This is not a deployment claim. Real execution is Linux-only and explicit;
ordinary plans never access Docker, secrets or Master directories. Rollback is
stop-only: no down -v, prune, SQL downgrade or overwrite of existing data.
"""
from __future__ import annotations

from contextlib import contextmanager
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import time
import tempfile
import uuid
import secrets
import yaml

from crawler_contracts import ContractError
from crawler_contracts.infrastructure import plan_infrastructure, DIRECTORY_LAYOUT, IMAGE_REFERENCE
from crawler_contracts.offline_images import verify_assets
from crawler_contracts.oci_images import verify_oci_pack, digest_reference
from crawler_contracts.schema import loads_json
from crawler_contracts.secret_preflight import verify_secret_bundle
from crawler_storage.backup import create_backup, restore_backup
from crawler_storage.migrations import load_migrations, apply_migrations
from crawler_storage.psycopg_migrations import PsycopgMigrationAdapter


def fail(code):
    raise ContractError(code)


def owner_map(value):
    if not isinstance(value, dict) or set(value) != {"postgres", "redis", "storage"}:
        fail("OPS_OWNER_MAP_INVALID")
    for row in value.values():
        if (not isinstance(row, dict) or set(row) != {"uid", "gid"} or
                any(type(n) is not int or not 1 <= n <= 2147483647 for n in row.values())):
            fail("OPS_OWNER_MAP_INVALID")
    return value


def operation_plan(config_text, images, owners, topology=None):
    plan = plan_infrastructure(config_text, images, topology=topology)
    owner_map(owners)
    fingerprint = hashlib.sha256(json.dumps({"plan": plan, "owners": owners}, sort_keys=True).encode()).hexdigest()
    return plan, {"schema": "crawler.master-operations.v1", "scope": "plan-only", "fingerprint": fingerprint,
        "project": plan["compose"]["name"], "master_root": plan["layout"]["master_root"],
        "actions": ["prepare", "import-images", "storage-health", "preflight", "start", "migrate", "backup", "restore", "stop", "rollback"],
        "rollback_semantics": "stop-owned-containers-only-never-downgrade-or-delete-data",
        "restore_semantics": "new-database-and-new-localfs-tree-never-auto-resume",
        "required_field_checks": ["explicit-network-approval", "local-linux-root-ownership", "offline-digest-resolution",
                                  "runtime-uid-mapping", "real-secret-permissions", "target-storage-health"],
        "actions_executed": False, "deployment_ready": False}


def _directory(path):
    value = path.lstat()
    if not stat.S_ISDIR(value.st_mode) or getattr(value, "st_file_attributes", 0) & 0x400:
        fail("OPS_PATH_UNSAFE")
    return value


def _bounded_json(path):
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        fail("OPS_PATH_UNSAFE")
    with path.open("rb") as handle:
        data = handle.read(2 * 1024 * 1024 + 1)
    if len(data) > 2 * 1024 * 1024:
        fail("OPS_INPUT_TOO_LARGE")
    return loads_json(data)


class LinuxMaster:
    def __init__(self, plan, recipe, owners, bundle, *, execute=False, ipam_ack=""):
        if execute is not True:
            fail("OPS_EXPLICIT_EXECUTE_REQUIRED")
        if sys.platform != "linux":
            fail("OPS_LINUX_REQUIRED")
        if ipam_ack != plan["settings"]["ipam_approval_claim"]:
            fail("OPS_IPAM_ACK_REQUIRED")
        self.plan, self.recipe, self.owners = plan, recipe, owner_map(owners)
        self.root = Path(plan["layout"]["master_root"])
        self.bundle = Path(bundle).absolute()
        self.project = plan["compose"]["name"]
        for parent in reversed((self.root, *self.root.parents)):
            _directory(parent)
        root_info = self.root.stat()
        if root_info.st_uid != os.geteuid() or stat.S_IMODE(root_info.st_mode) & 0o7022:
            fail("OPS_ROOT_PERMISSIONS_INVALID")
        for parent in reversed((self.bundle, *self.bundle.parents)):
            _directory(parent)
        if self.bundle.is_relative_to(self.root / "data"):
            fail("OPS_BUNDLE_IN_DATA_ROOT")
        self.env = {k: v for k, v in os.environ.items() if not k.startswith(("DOCKER_", "COMPOSE_", "PG"))}
        self.env["DOCKER_HOST"] = "unix:///var/run/docker.sock"
        self.control = self.root / "control"
        self.marker = self.root / ".crawler-platform-owner.json"
        self.validate_bundle()

    def run(self, argv, *, stdin=None, stdout=None, timeout=120):
        result = subprocess.run(argv, env=self.env, stdin=stdin, stdout=stdout or subprocess.PIPE,
                                stderr=subprocess.PIPE, timeout=timeout, check=False)
        if result.returncode:
            fail("OPS_COMMAND_FAILED")  # Never echo Docker output/PG DETAIL/secrets.
        return result.stdout or b""

    def compose(self, *args):
        return ["docker", "compose", "--project-name", self.project, "--env-file", str(self.bundle / "compose.env"),
                "--file", str(self.bundle / "compose.infra.yaml"), *args]

    def validate_bundle(self):
        if (self.bundle / ".incomplete").exists():
            fail("OPS_BUNDLE_INCOMPLETE")
        manifest = _bounded_json(self.bundle / "bundle.json")
        expected = {"compose.infra.yaml", "settings.json", "storage-layout.json", "image-inputs.json", "config/redis.conf",
                    "health/redis-health.sh", "templates/redis.acl.template", "compose.env"}
        if manifest.get("schema") != "crawler.infrastructure-bundle.v1" or set(manifest.get("files_sha256", {})) != expected:
            fail("OPS_BUNDLE_INVALID")
        for key, digest in manifest["files_sha256"].items():
            path = self.bundle / key
            if path.is_symlink() or not path.is_file() or hashlib.sha256(path.read_bytes()).hexdigest() != digest:
                fail("OPS_BUNDLE_HASH_MISMATCH")
        if yaml.safe_load((self.bundle / "compose.infra.yaml").read_text(encoding="utf-8")) != self.plan["compose"]:
            fail("OPS_BUNDLE_PLAN_MISMATCH")
        # Bind trusted Redis/health scripts to this code revision, not just a
        # self-authored hash manifest supplied next to arbitrary commands.
        code = Path(__file__).resolve().parents[2]
        expected_resources = {"config/redis.conf": (code / "deploy/resources/redis.conf").read_bytes().replace(b"\r\n", b"\n"),
                              "health/redis-health.sh": (code / "deploy/resources/redis-health.sh").read_bytes().replace(b"\r\n", b"\n")}
        if "topology_plan" in self.plan:
            port = self.plan["settings"]["redis"]["port"]
            expected_resources["config/redis.conf"] = expected_resources["config/redis.conf"].replace(b"port 6379\n", f"port {port}\n".encode())
            expected_resources["health/redis-health.sh"] = expected_resources["health/redis-health.sh"].replace(b"-p 6379 ping", f"-p {port} ping".encode())
        for key, expected_content in expected_resources.items():
            if (self.bundle / key).read_bytes() != expected_content:
                fail("OPS_BUNDLE_PLAN_MISMATCH")

    def owned(self):
        marker = _bounded_json(self.marker)
        if marker != {"schema": "crawler.owned-master-root.v1", "project": self.project}:
            fail("OPS_ROOT_NOT_OWNED")
        info = _directory(self.control)
        if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700:
            fail("OPS_CONTROL_PERMISSIONS_INVALID")

    @contextmanager
    def lock(self):
        self.owned()
        import fcntl
        with (self.control / "operation.lock").open("a+b") as handle:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            try:
                yield
            finally:
                fcntl.flock(handle, fcntl.LOCK_UN)

    def prepare(self, *, claim_empty_root=False, validate_only=False):
        if not self.marker.exists():
            if validate_only:
                fail("OPS_ROOT_NOT_OWNED")
            if claim_empty_root is not True or any(self.root.iterdir()):
                fail("OPS_EMPTY_ROOT_CLAIM_REQUIRED")
            self.run(["docker", "info", "--format", "{{json .ServerVersion}}"])
            with self.marker.open("xb") as handle:
                handle.write(json.dumps({"schema": "crawler.owned-master-root.v1", "project": self.project}).encode())
        elif _bounded_json(self.marker) != {"schema": "crawler.owned-master-root.v1", "project": self.project}:
            fail("OPS_ROOT_NOT_OWNED")
        if not validate_only:
            self.run(["docker", "info", "--format", "{{json .ServerVersion}}"])
        directories = [("control", "0700"), ("recovery", "0700"), ("data", "0750"), *DIRECTORY_LAYOUT]
        for relative, mode in directories:
            role = relative if relative in ("postgres", "redis") else "storage" if relative.startswith("data") else None
            uid, gid = (self.owners[role]["uid"], self.owners[role]["gid"]) if role else (os.geteuid(), os.getegid())
            path = self.root / relative
            if not path.exists():
                if validate_only:
                    fail("OPS_DIRECTORY_MISSING")
                path.mkdir(mode=int(mode, 8))
                os.chown(path, uid, gid)  # new directory only, never fix existing ownership
                os.chmod(path, int(mode, 8))
            info = _directory(path)
            if (info.st_uid, info.st_gid, stat.S_IMODE(info.st_mode)) != (uid, gid, int(mode, 8)):
                fail("OPS_DIRECTORY_PERMISSIONS_MISMATCH")
        return {"prepared": True, "existing_permissions_modified": False}

    def image_check(self):
        for role in ("postgres", "redis"):
            reference = self.plan["compose"]["services"][role]["image"]
            template = '{"Id":{{json .Id}},"RepoDigests":{{json .RepoDigests}},"Os":{{json .Os}},"Arch":{{json .Architecture}}}'
            info = loads_json(self.run(["docker", "image", "inspect", "--format", template, reference]))
            repository = IMAGE_REFERENCE.fullmatch(reference)["repository"]
            repositories = {repository}
            # Docker normalizes official Hub names on inspect. Only these
            # equivalent spellings are accepted; never change the digest.
            if repository.startswith("docker.io/"):
                repositories.add(repository.removeprefix("docker.io/"))
                if repository.startswith("docker.io/library/"):
                    repositories.add(repository.removeprefix("docker.io/library/"))
            expected = {r + "@" + reference.split("@", 1)[1] for r in repositories}
            if (not expected.intersection(info.get("RepoDigests") or []) or
                    info.get("Os") != "linux" or info.get("Arch") != "amd64"):
                fail("OPS_OFFLINE_DIGEST_UNRESOLVED")

    def network_check(self):
        """Current local inventory, not an enterprise-wide IPAM assertion."""
        subnet = ipaddress.ip_network(self.plan["compose"]["networks"]["backend"]["ipam"]["config"][0]["subnet"])
        ids = self.run(["docker", "network", "ls", "--quiet"]).decode().split()
        if any(not re.fullmatch(r"[0-9a-f]{12,64}", n) for n in ids):
            fail("OPS_NETWORK_INVENTORY_INVALID")
        own_bridges = set()
        for nid in ids:
            template = '{"Id":{{json .Id}},"Name":{{json .Name}},"Labels":{{json .Labels}},"IPAM":{{json .IPAM.Config}}}'
            row = loads_json(self.run(["docker", "network", "inspect", "--format", template, nid]))
            labels = row.get("Labels") or {}
            own = (row.get("Name") == self.project + "_backend" and
                   labels.get("com.docker.compose.project") == self.project and
                   labels.get("com.docker.compose.network") == "backend")
            for item in row.get("IPAM") or []:
                other = ipaddress.ip_network(item["Subnet"])
                if other.version == 4 and subnet.overlaps(other):
                    if not own or other != subnet:
                        fail("OPS_NETWORK_CONFLICT")
                    own_bridges.add("br-" + row["Id"][:12])
            if row.get("Name") == self.project + "_backend" and not own:
                fail("OPS_FOREIGN_RESOURCE_REFUSED")
        routes = loads_json(self.run(["ip", "-j", "-4", "route", "show", "table", "all"]))
        if not isinstance(routes, list):
            fail("OPS_NETWORK_INVENTORY_INVALID")
        for row in routes:
            if row.get("dst", "default") == "default":
                continue
            route = ipaddress.ip_network(row["dst"], strict=False)
            if subnet.overlaps(route) and row.get("dev") not in own_bridges:
                fail("OPS_NETWORK_CONFLICT")
        return {"local_network_inventory_verified": True, "enterprise_ipam_verified": False}

    def import_images(self, request, base_dir):
        report, lock = verify_assets(request, base_dir=base_dir)
        for role in ("postgres", "redis"):
            for key in ("reference", "archive_name", "archive_sha256"):
                if lock["images"][role][key] != self.plan["image_inputs"]["images"][role][key]:
                    fail("OPS_VERIFIED_IMAGE_LOCK_MISMATCH")
        self.run(["docker", "info", "--format", "{{json .ServerVersion}}"])
        for role in ("postgres", "redis"):
            tag = lock["images"][role]["reference"].split("@", 1)[0]
            try:
                old = self.run(["docker", "image", "inspect", "--format", "{{json .Id}}", tag])
            except ContractError:
                old = None  # load will still fail if the local daemon denies access
            if old is not None and loads_json(old) != report["assets"][role]["image_config_id"]:
                fail("OPS_IMAGE_TAG_CONFLICT")
        for role in ("postgres", "redis"):
            asset_root = Path(request["assets"][role]["root"])
            if not asset_root.is_absolute():
                asset_root = Path(base_dir) / asset_root
            archive = asset_root / lock["images"][role]["archive_name"]
            self.run(["docker", "image", "load", "--input", str(archive)], timeout=600)
        self.image_check()  # Old docker-save may not restore RepoDigests. Fail, never retag a config ID.
        receipt = self.control / "images-verified.json"
        data = {"fingerprint": self.recipe["fingerprint"], "archive_bytes_verified": True,
                "digest_resolution_verified": True}
        with receipt.open("w", encoding="utf-8") as handle:
            json.dump(data, handle)
        return {"loaded": True, "digest_resolution_verified": True}

    def import_oci(self, pack):
        """Load digest-only names; never touch or replace existing tag aliases."""
        verified = verify_oci_pack(pack, self.plan["image_inputs"])
        self.run(["docker", "info", "--format", "{{json .ServerVersion}}"])
        before = {}
        for role in ("postgres", "redis"):
            reference = self.plan["image_inputs"]["images"][role]["reference"]
            tag = reference.split("@", 1)[0]
            try:
                before[tag] = self.run(["docker", "image", "inspect", "--format", "{{json .Id}}", tag])
            except ContractError:
                before[tag] = None
        for role in ("postgres", "redis"):
            # The verifier permits exactly repo@original-digest annotations,
            # so this import has no tag name to overwrite.
            self.run(["docker", "image", "load", "--platform", "linux/amd64", "--input", str(Path(pack) / (role + ".oci.tar"))], timeout=600)
        for tag, previous in before.items():
            try:
                after = self.run(["docker", "image", "inspect", "--format", "{{json .Id}}", tag])
            except ContractError:
                after = None
            if previous != after:
                fail("OPS_EXISTING_IMAGE_TAG_CHANGED")
        self.image_check()
        receipt = {"fingerprint": self.recipe["fingerprint"], "archive_bytes_verified": True, "digest_resolution_verified": True}
        (self.control / "images-verified.json").write_text(json.dumps(receipt), encoding="utf-8")
        return {"loaded": True, "digest_resolution_verified": True, "existing_tags_modified": False,
                "config_digests": {r: verified["assets"][r]["config_digest"] for r in ("postgres", "redis")}}

    def storage_health(self):
        self.owned()
        self.prepare(validate_only=True)
        identities = {}
        payload = bytes(range(256)) * 16
        for area in ("artifacts", "logs", "results", "spool", "tmp"):
            directory = self.root / "data" / area
            info = _directory(directory)
            probe = Path(tempfile.mkdtemp(prefix=".crawler-health-", dir=directory))
            pending, ready = probe / "pending", probe / "ready"
            with pending.open("xb") as handle:
                handle.write(payload)
                handle.flush()
                os.fsync(handle.fileno())
            pending.rename(ready)
            if ready.read_bytes() != payload:
                fail("OPS_STORAGE_READBACK_FAILED")
            ready.unlink()
            probe.rmdir()
            fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
            after = _directory(directory)
            if (info.st_dev, info.st_ino) != (after.st_dev, after.st_ino):
                fail("OPS_STORAGE_CHANGED")
            identities[area] = [after.st_dev, after.st_ino]
        value = {"fingerprint": self.recipe["fingerprint"], "directories": identities, "health_verified": True}
        (self.control / "storage-health.json").write_text(json.dumps(value), encoding="utf-8")
        return {"storage_health_verified": True, "crash_durability_verified": False}

    def initialize_test_secrets(self, *, explicit_test_scope=False):
        if explicit_test_scope is not True or not self.plan["settings"]["ipam_approval_claim"].startswith("USER-TEST-"):
            fail("OPS_TEST_SECRET_OPT_IN_REQUIRED")
        self.owned()
        self.prepare(validate_only=True)
        directory = self.root / "secrets"
        if any(directory.iterdir()):
            fail("OPS_EXISTING_SECRETS_REFUSED")
        marker = directory / ".incomplete"
        marker.write_bytes(b"Incomplete new test secrets. Do not start.\n")
        passwords = {name: secrets.token_urlsafe(48) for name in ("postgres_password", "redis_health_password", "redis_gateway_password")}
        code = Path(__file__).resolve().parents[2]
        acl = "\n".join(line for line in (code / "deploy/templates/redis.acl.template").read_text(encoding="utf-8").splitlines()
                           if not line.lstrip().startswith("#")) + "\n"
        acl = acl.replace("<GATEWAY_PASSWORD_SHA256>", hashlib.sha256(passwords["redis_gateway_password"].encode()).hexdigest())
        acl = acl.replace("<HEALTH_PASSWORD_SHA256>", hashlib.sha256(passwords["redis_health_password"].encode()).hexdigest())
        values = {k: (v + "\n").encode() for k, v in passwords.items()}
        values["redis_acl"] = acl.encode()
        for name, value in values.items():
            row = self.owners["redis"] if name in ("redis_acl", "redis_health_password") else {"uid": os.geteuid(), "gid": os.getegid()}
            with os.fdopen(os.open(directory / name, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as handle:
                os.fchown(handle.fileno(), row["uid"], row["gid"])
                handle.write(value)
                handle.flush()
                os.fsync(handle.fileno())
        verify_secret_bundle(directory)
        marker.unlink()
        return {"new_test_secrets_created": True, "secret_values_echoed": False, "existing_secrets_modified": False}

    def preflight(self):
        self.owned()
        if (self.root / "secrets/.incomplete").exists():
            fail("OPS_SECRET_BUNDLE_INCOMPLETE")
        if (self.root / "data/RECOVERY_REVIEW_REQUIRED").exists():
            fail("OPS_RECOVERY_REVIEW_REQUIRED")
        self.prepare(validate_only=True)
        self.network_check()
        verify_secret_bundle(self.root / "secrets")
        for name in ("postgres_password", "redis_acl", "redis_health_password"):
            row = self.owners["redis"] if name.startswith("redis") else {"uid": os.geteuid(), "gid": os.getegid()}
            info = (self.root / "secrets" / name).lstat()
            if (info.st_uid, info.st_gid, stat.S_IMODE(info.st_mode)) != (row["uid"], row["gid"], 0o600):
                fail("OPS_SECRET_PERMISSIONS_MISMATCH")
        self.image_check()
        if _bounded_json(self.control / "images-verified.json") != {
                "fingerprint": self.recipe["fingerprint"], "archive_bytes_verified": True, "digest_resolution_verified": True}:
            fail("OPS_VERIFIED_IMAGES_REQUIRED")
        storage = _bounded_json(self.control / "storage-health.json")
        current = {a: [(_directory(self.root / "data" / a)).st_dev, (_directory(self.root / "data" / a)).st_ino]
                   for a in ("artifacts", "logs", "results", "spool", "tmp")}
        if storage != {"fingerprint": self.recipe["fingerprint"], "directories": current, "health_verified": True}:
            fail("OPS_STORAGE_HEALTH_REQUIRED")
        return {"preflight": True, "ipam_approval_is_operator_attestation": True, "runtime_uid_verified": False}

    def container_ids(self):
        ids = self.run(["docker", "container", "ls", "--all", "--quiet", "--filter", "label=com.docker.compose.project=" + self.project]).decode().split()
        if any(not re.fullmatch(r"[0-9a-f]{12,64}", item) for item in ids):
            fail("OPS_CONTAINER_ID_INVALID")
        return ids

    def inspect(self, cid):
        template = '{"Id":{{json .Id}},"Labels":{{json .Config.Labels}},"State":{{json .State}},"Mounts":{{json .Mounts}},"Networks":{{json .NetworkSettings.Networks}}}'
        value = loads_json(self.run(["docker", "container", "inspect", "--format", template, cid]))
        labels = value.get("Labels") or {}
        role = labels.get("com.docker.compose.service")
        if (labels.get("com.docker.compose.project") != self.project or role not in ("postgres", "redis") or
                labels.get("com.docker.compose.project.working_dir") != str(self.bundle) or
                not any(m.get("Source") == str(self.root / role) for m in value.get("Mounts", []))):
            fail("OPS_FOREIGN_RESOURCE_REFUSED")
        return value

    def verify_runtime_addresses(self, value):
        """Check opted-in static addresses at START, not while stopping failures."""
        runtime = self.plan["settings"].get("runtime")
        if runtime is None:
            return
        role = value["Labels"]["com.docker.compose.service"]
        networks = value.get("Networks", {})
        if (len(networks) != 1 or next(iter(networks.values())).get("IPAddress") !=
                runtime["ipv4_addresses"][role]):
            fail("OPS_RUNTIME_ADDRESS_MISMATCH")

    def _state(self):
        value = _bounded_json(self.control / "session.json")
        if (not isinstance(value, dict) or value.get("schema") != "crawler.infra-session.v1" or
                value.get("fingerprint") != self.recipe["fingerprint"]):
            fail("OPS_RELEASE_MISMATCH")
        if (not isinstance(value.get("container_ids"), list) or not 1 <= len(value["container_ids"]) <= 2 or
                any(not isinstance(cid, str) or not re.fullmatch(r"[0-9a-f]{64}", cid) for cid in value["container_ids"])):
            fail("OPS_RESOURCE_STATE_MISMATCH")
        return value

    def _record(self, ids, phase):
        value = {"schema": "crawler.infra-session.v1", "fingerprint": self.recipe["fingerprint"], "phase": phase,
                 "container_ids": [self.inspect(cid)["Id"] for cid in ids]}
        temp = self.control / "session.pending"
        with temp.open("xb") as handle:
            handle.write(json.dumps(value).encode())
            handle.flush()
            os.fsync(handle.fileno())
        temp.replace(self.control / "session.json")

    def start(self):
        self.preflight()
        existing = self.container_ids()
        if existing:
            saved = self._state()
            if saved.get("phase") != "stopped" or sorted(self.inspect(c)["Id"] for c in existing) != sorted(saved["container_ids"]):
                fail("OPS_EXISTING_RESOURCE_REFUSED")
            try:
                self.run(["docker", "container", "start", *saved["container_ids"]])
            except Exception:
                self._stop_verified(saved["container_ids"])
                self._record(saved["container_ids"], "stopped-review-required")
                raise
        else:
            if (self.control / "session.json").exists():
                fail("OPS_RESOURCE_STATE_MISMATCH")
            try:
                self.run(self.compose("up", "--detach", "--pull", "never", "--no-build", "--no-recreate", "--wait", "--wait-timeout", "60", "postgres", "redis"))
            except Exception:
                partial = self.container_ids()
                if partial:
                    self._stop_verified(partial)
                    self._record(partial, "stopped-review-required")
                raise
        ids = self.container_ids()
        try:
            if not 1 <= len(ids) <= 2:
                fail("OPS_CONTAINER_SET_MISMATCH")
            self._record(ids, "started-review-pending")
            roles = set()
            for cid in ids:
                value = self.inspect(cid)
                role = value["Labels"]["com.docker.compose.service"]
                self.verify_runtime_addresses(value)
                roles.add(role)
                deadline = time.monotonic() + 60
                while value.get("State", {}).get("Health", {}).get("Status") != "healthy":
                    if (not value.get("State", {}).get("Running") or
                            value.get("State", {}).get("Health", {}).get("Status") == "unhealthy" or
                            time.monotonic() >= deadline):
                        fail("OPS_CONTAINER_NOT_HEALTHY")
                    time.sleep(0.5)
                    value = self.inspect(cid)
                status = self.run(["docker", "exec", value["Id"], "cat", "/proc/1/status"]).decode()
                uid = re.search(r"^Uid:\s+(\d+)", status, re.MULTILINE)
                gid = re.search(r"^Gid:\s+(\d+)", status, re.MULTILINE)
                if uid is None or gid is None or (int(uid[1]), int(gid[1])) != (self.owners[role]["uid"], self.owners[role]["gid"]):
                    fail("OPS_RUNTIME_UID_MISMATCH")
            if roles != {"postgres", "redis"}:
                fail("OPS_CONTAINER_SET_MISMATCH")
            self._record(ids, "started")
        except Exception:
            # Recording the receipt itself can fail. Still stop only the
            # positively inspected IDs, without needing a writable receipt.
            self._stop_verified(ids)
            try:
                self._record(ids, "stopped-review-required")
            except Exception:
                fail("OPS_STOPPED_RECEIPT_REPAIR_REQUIRED")
            raise
        return {"infrastructure_started": True, "runtime_uid_verified": True, "application_started": False}

    def reset_failed_start(self, *, acknowledge=False):
        if acknowledge is not True:
            fail("OPS_FAILED_START_ACK_REQUIRED")
        saved = self._state()
        if saved.get("phase") != "stopped-review-required":
            fail("OPS_FAILED_START_REVIEW_REQUIRED")
        ids = saved["container_ids"]
        full = []
        for cid in ids:
            value = self.inspect(cid)
            state = value.get("State") or {}
            if state.get("Running") or state.get("Status") not in ("exited", "dead"):
                fail("OPS_FAILED_START_CONTAINER_NOT_STOPPED")
            full.append(value["Id"])
        self.run(["docker", "container", "rm", *full])
        reviewed = self.control / "session.reviewed.json"
        (self.control / "session.json").replace(reviewed)
        return {"failed_containers_removed": True, "data_deleted": False, "review_receipt": str(reviewed.name)}

    def stop(self):
        saved = self._state()
        ids = saved.get("container_ids")
        if not isinstance(ids, list) or not ids:
            fail("OPS_RESOURCE_STATE_MISMATCH")
        self._stop_verified(ids)
        phase = "stopped" if saved.get("phase") in ("started", "stopped") else "stopped-review-required"
        self._record(ids, phase)
        return {"owned_infrastructure_stopped": True, "data_deleted": False, "schema_downgraded": False}

    def _stop_verified(self, ids):
        full_ids = []
        for cid in ids:
            full = self.inspect(cid)["Id"]
            if not re.fullmatch(r"[0-9a-f]{64}", full) or not full.startswith(cid):
                fail("OPS_RESOURCE_STATE_MISMATCH")
            full_ids.append(full)
        if full_ids:
            self.run(["docker", "container", "stop", "--time", "20", *full_ids])

    def connect(self, dbname="crawler_platform"):
        import psycopg
        saved = self._state()
        if saved.get("phase") != "started":
            fail("OPS_INFRASTRUCTURE_NOT_STARTED")
        pg = next((self.inspect(cid) for cid in saved["container_ids"] if self.inspect(cid)["Labels"]["com.docker.compose.service"] == "postgres"), None)
        networks = pg.get("Networks", {}) if pg else {}
        if len(networks) != 1:
            fail("OPS_DATABASE_ENDPOINT_INVALID")
        address = next(iter(networks.values())).get("IPAddress", "")
        subnet = self.plan["compose"]["networks"]["backend"]["ipam"]["config"][0]["subnet"]
        if ipaddress.ip_address(address) not in ipaddress.ip_network(subnet):
            fail("OPS_DATABASE_ENDPOINT_INVALID")
        password = (self.root / "secrets/postgres_password").read_bytes().removesuffix(b"\n").decode("utf-8")
        return psycopg.connect(host=address, hostaddr=address, port=self.plan["settings"]["postgres"]["port"], dbname=dbname, user="crawler_admin", password=password,
                               connect_timeout=5, sslmode="disable", gssencmode="disable", options="", autocommit=True)

    def migrate(self):
        self.preflight()
        with self.connect() as conn:
            if conn.execute("SHOW server_encoding").fetchone() != ("UTF8",):
                fail("OPS_DATABASE_ENCODING_INVALID")
            return apply_migrations(PsycopgMigrationAdapter(conn), load_migrations())

    def archive(self, *, dump_to=None, restore_from=None, database="crawler_platform"):
        if database != "crawler_platform" and not re.fullmatch(r"crawler_recovery_[0-9a-f]{32}", database):
            fail("OPS_DATABASE_NAME_INVALID")
        saved = self._state()
        pg = next(self.inspect(c) for c in saved["container_ids"] if self.inspect(c)["Labels"]["com.docker.compose.service"] == "postgres")
        common = f" --host=127.0.0.1 --port={self.plan['settings']['postgres']['port']} --username=crawler_admin --no-password --no-owner"
        script = 'export PGPASSWORD="$(cat /run/secrets/postgres_password)"; exec '
        if dump_to is not None:
            script += 'pg_dump' + common + ' --format=custom --schema=crawler --schema=crawler_meta --strict-names --dbname="$1"'
            with dump_to.open("xb") as handle:
                # Custom-format bytes must travel over docker exec stdout to
                # the host-owned new backup tree; a container cannot see the
                # host path and --file would silently target the wrong root.
                self.run(["docker", "exec", pg["Id"], "sh", "-ec", script, "archive", database], stdout=handle, timeout=300)
        else:
            script += 'pg_restore' + common + ' --single-transaction --exit-on-error --dbname="$1"'
            with restore_from.open("rb") as handle:
                self.run(["docker", "exec", "--interactive", pg["Id"], "sh", "-ec", script, "restore", database], stdin=handle, timeout=300)

    def backup(self, maintenance_reference):
        self.preflight()
        backup_directory = self.root / "backups" / str(uuid.uuid4())
        with self.connect() as conn, conn.transaction():
            conn.execute("LOCK TABLE crawler.runs,crawler.run_attempts,crawler.outbox_messages,crawler.dispatch_resolutions IN SHARE MODE")
            history = [dict(zip(("version", "name", "sha256"), row)) for row in conn.execute("SELECT version,name,sha256 FROM crawler_meta.schema_migrations ORDER BY version").fetchall()]
            result = create_backup(self.root / "data", backup_directory, history=history,
                                   maintenance_reference=maintenance_reference, dump_writer=lambda p: self.archive(dump_to=p))
        result["backup_directory"] = str(backup_directory)
        return result

    def restore(self, source, pin, trusted_source):
        self.preflight()
        source = Path(source).absolute()
        if not source.is_relative_to(self.root / "backups"):
            fail("OPS_RESTORE_SOURCE_OUTSIDE_BACKUPS")
        name = "crawler_recovery_" + uuid.uuid4().hex
        def fresh():
            from psycopg import sql
            with self.connect() as conn:
                if conn.execute("SELECT 1 FROM pg_database WHERE datname=%s", (name,)).fetchone():
                    fail("OPS_RESTORE_DATABASE_EXISTS")
                conn.execute(sql.SQL("CREATE DATABASE {} TEMPLATE template0 ENCODING 'UTF8'").format(sql.Identifier(name)))
        result = restore_backup(source, self.root / "recovery" / name, expected_manifest_sha256=pin, trusted_source=trusted_source,
                                assert_fresh_database=fresh, database_restorer=lambda p: self.archive(restore_from=p, database=name))
        return dict(result, recovery_database=name, active_database_changed=False)
