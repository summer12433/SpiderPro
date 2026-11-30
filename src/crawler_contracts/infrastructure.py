"""Offline infrastructure admission/rendering. Never invokes Docker or reads secrets."""

from __future__ import annotations

import copy
import hashlib
import ipaddress
import json
from pathlib import Path, PurePosixPath
import re
from typing import Any, TypedDict

from jsonschema import Draft202012Validator
from referencing import Registry
import yaml

from .project import _parse_yaml
from .schema import ContractError, SchemaCatalog, _offline_only, load_json
from .topology import plan_node_topology

CODE = Path(__file__).resolve().parents[2]
RESOURCES = CODE / "deploy/resources"
IMAGE_REFERENCE = re.compile(
    r"^(?P<repository>[a-z0-9]+(?:[._-][a-z0-9]+)*(?::[0-9]+)?(?:/[a-z0-9]+(?:[._-][a-z0-9]+)*)*)"
    r":(?P<tag>[A-Za-z0-9_][A-Za-z0-9_.-]{0,127})@sha256:[0-9a-f]{64}$")
PRIVATE_NETWORKS = tuple(ipaddress.ip_network(n) for n in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"))
LOCALFS_AREAS = (("artifacts", "0750"), ("logs", "0750"), ("projects", "0700"), ("results", "0750"),
                 ("spool", "0750"), ("tmp", "0700"))
DIRECTORY_LAYOUT = (("postgres", "0700"), ("redis", "0750"), ("secrets", "0700"), ("backups", "0700"),
                    *(("data/" + area, mode) for area, mode in LOCALFS_AREAS))


class InfrastructurePlan(TypedDict):
    compose: dict[str, Any]
    layout: dict[str, Any]
    settings: dict[str, Any]
    image_inputs: dict[str, Any]


def _validate(name: str, value: Any, code: str) -> None:
    schema = load_json(CODE / "schemas" / f"{name}.schema.json")
    Draft202012Validator.check_schema(schema)
    validator = Draft202012Validator(schema, registry=Registry(retrieve=_offline_only))
    SchemaCatalog.validate_with(validator, value, code=code)


def _subnet(value: Any, path: str, *, private: bool) -> ipaddress.IPv4Network:
    try:
        if not isinstance(value, str) or "/" not in value:
            raise ValueError
        network = ipaddress.ip_network(value, strict=True)
        if not isinstance(network, ipaddress.IPv4Network):
            raise ValueError
        if private and (not 16 <= network.prefixlen <= 28 or not any(network.subnet_of(n) for n in PRIVATE_NETWORKS)):
            raise ValueError
        return network
    except ValueError:
        raise ContractError("SUBNET_INVALID", path) from None


def _master_root(value: str, project: str) -> PurePosixPath:
    path = PurePosixPath(value)
    if (not re.fullmatch(r"/[A-Za-z0-9._/-]+", value) or "//" in value or
            any(part in (".", "..") for part in value.split("/")) or
            str(path) != value or path.name != project or len(path.parts) < 3):
        raise ContractError("MASTER_ROOT_INVALID", "/master_root")
    return path


def _images(lock: dict[str, Any]) -> dict[str, str]:
    _validate("images.lock", lock, "IMAGE_LOCK_INVALID")
    result = {}
    for name, major in (("postgres", 17), ("redis", 7)):
        image = lock["images"][name]
        if image["status"] != "locked" or any(image[key] is None for key in
                ("reference", "archive_name", "archive_sha256", "evidence_reference")):
            raise ContractError("IMAGE_LOCK_INCOMPLETE", "/images/" + name)
        matched = IMAGE_REFERENCE.fullmatch(image["reference"])
        if matched is None:
            raise ContractError("IMAGE_REFERENCE_INVALID", f"/images/{name}/reference")
        # Explicit major/minor pin is required; 'latest', bare major and PG18's
        # different data layout cannot accidentally reuse this PG17 template.
        if not re.fullmatch(fr"{major}\.\d+(?:\.\d+)?(?:-[A-Za-z0-9_.-]+)?", matched["tag"]):
            raise ContractError("IMAGE_VERSION_UNSUPPORTED", f"/images/{name}/reference")
        if any(part == ".." for part in image["evidence_reference"].split("/")):
            raise ContractError("IMAGE_LOCK_INVALID", f"/images/{name}/evidence_reference")
        result[name] = image["reference"]
    return result


def plan_infrastructure(text: str, lock: dict[str, Any], *, topology: dict[str, Any] | None = None) -> InfrastructurePlan:
    config = _parse_yaml(text)
    _validate("infrastructure", config, "DEPLOY_CONFIG_INVALID")
    project = config["project_name"]
    root = _master_root(config["master_root"], project)
    ipam = config["ipam"]
    if ipam["status"] != "approved" or not ipam["approval_reference"] or not ipam["subnet"]:
        raise ContractError("IPAM_NOT_APPROVED", "/ipam")
    subnet = _subnet(ipam["subnet"], "/ipam/subnet", private=True)
    for i, value in enumerate(ipam["known_subnets"]):
        if subnet.overlaps(_subnet(value, f"/ipam/known_subnets/{i}", private=False)):
            raise ContractError("SUBNET_OVERLAP", f"/ipam/known_subnets/{i}")
    images = _images(lock)
    runtime = config.get("runtime")
    if runtime is not None:
        addresses = []
        for role in ("postgres", "redis"):
            value = runtime["ipv4_addresses"][role]
            try:
                address = ipaddress.IPv4Address(value)
                if (str(address) != value or address not in subnet or
                        address in {subnet.network_address, subnet.broadcast_address,
                                    subnet.network_address + 1} or address in addresses):
                    raise ValueError
            except ValueError:
                raise ContractError("INFRA_RUNTIME_ADDRESS_INVALID", "/runtime/ipv4_addresses/" + role) from None
            addresses.append(address)
    topology_plan = None
    pg_port, redis_port = 5432, 6379
    if topology is not None:
        topology_plan = plan_node_topology(topology)
        if topology_plan["project_name"] != project or topology_plan["master_root"] != str(root):
            raise ContractError("TOPOLOGY_DEPLOYMENT_MISMATCH", "/topology")
        pg_port = topology["internal_ports"]["postgres"]
        redis_port = topology["internal_ports"]["redis"]

    def bind(relative: str, target: str) -> dict[str, Any]:
        return {"type": "bind", "source": str(root / relative), "target": target,
                "bind": {"create_host_path": False}}

    def service(image: str) -> dict[str, Any]:
        return {"image": image, "platform": lock["platform"], "pull_policy": "never",
                "restart": "no", "networks": ["backend"], "security_opt": ["no-new-privileges:true"],
                "cap_drop": ["NET_RAW"], "pids_limit": 256,
                "logging": {"driver": "json-file", "options": {"max-size": "10m", "max-file": "3"}}}

    pg = service(images["postgres"])
    pg.update(command=["postgres", "-p", str(pg_port)],
              environment={"POSTGRES_DB": "crawler_platform", "POSTGRES_USER": "crawler_admin",
                           "POSTGRES_PASSWORD_FILE": "/run/secrets/postgres_password",
                           "POSTGRES_HOST_AUTH_METHOD": "scram-sha-256",
                           "POSTGRES_INITDB_ARGS": "--auth-host=scram-sha-256"},
              volumes=[bind("postgres", "/var/lib/postgresql/data")], secrets=["postgres_password"],
              healthcheck={"test": ["CMD", "pg_isready", "-h", "127.0.0.1", "-p", str(pg_port), "-U", "crawler_admin", "-d", "crawler_platform"],
                           "interval": "10s", "timeout": "5s", "retries": 5, "start_period": "30s"})
    redis = service(images["redis"])
    redis.update(command=["redis-server", "/etc/crawler/redis.conf"], user="redis",
                 cap_drop=["ALL"], volumes=[bind("redis", "/data")],
                 secrets=["redis_acl", "redis_health_password"],
                 configs=[{"source": "redis_config", "target": "/etc/crawler/redis.conf"},
                          {"source": "redis_health", "target": "/usr/local/libexec/redis-health.sh"}],
                 healthcheck={"test": ["CMD", "sh", "/usr/local/libexec/redis-health.sh"],
                              "interval": "10s", "timeout": "5s", "retries": 5, "start_period": "10s"})
    # Opt-in only: old test/install inputs retain restart=no and dynamic IPs.
    # This changes only this project's two containers, never the Docker daemon.
    if runtime is not None:
        for role, spec in (("postgres", pg), ("redis", redis)):
            spec["restart"] = runtime["restart_policy"]
            spec["networks"] = {"backend": {"ipv4_address": runtime["ipv4_addresses"][role]}}
    compose = {
        "name": project, "services": {"postgres": pg, "redis": redis},
        "networks": {"backend": {"driver": "bridge", "internal": True,
                                  "ipam": {"config": [{"subnet": str(subnet)}]}}},
        "secrets": {name: {"file": str(root / "secrets" / name)} for name in
                    ("postgres_password", "redis_acl", "redis_health_password")},
        "configs": {"redis_config": {"file": "./config/redis.conf"},
                    "redis_health": {"file": "./health/redis-health.sh"}},
    }
    result = {
        "compose": compose,
        "layout": {"schema": "crawler.storage-layout.v1", "master_root": str(root),
                   "actions_executed": False,
                   "directories": [{"path": str(root / path), "mode": mode,
                                    "ownership": "operator-must-resolve-from-pinned-image"} for path, mode in DIRECTORY_LAYOUT]},
        "settings": {"schema": "crawler.infrastructure-settings.v1", "scope": "plan-only",
                     "deployment_ready": False, "ipam_approval_claim": ipam["approval_reference"],
                     "network_inventory_checked": "provided-known-subnets-only",
                     "image_validation": "reference-format-and-metadata-only",
                     "postgres": {"host": "postgres", "port": pg_port, "database": "crawler_platform",
                                  "bootstrap_user": "crawler_admin", "password_file": "/run/secrets/postgres_password"},
                     "redis": {"host": "redis", "port": redis_port, "application_user": "gateway", "key_prefix": "crawler:"},
                     "localfs": {"root": str(root / "data"), "health_verified": False},
                     "not_implemented": ["api", "gateway", "migration-application", "worker", "backups-and-restore"]},
        "image_inputs": copy.deepcopy(lock),
    }
    if topology_plan is not None:
        result["topology_plan"] = topology_plan
        result["settings"]["topology"] = topology_plan
    if runtime is not None:
        result["settings"]["runtime"] = copy.deepcopy(runtime)
    return result


def write_bundle(plan: InfrastructurePlan, output: Path) -> None:
    """Reserve a NEW artifact directory; never modify target Master paths.

    On failure leave .incomplete for inspection. No recursive cleanup or overwrite.
    This is artifact writing, not production data durability or provisioning.
    """
    if not output.parent.is_dir():
        raise ContractError("OUTPUT_PARENT_MISSING")
    try:
        output.mkdir()
    except FileExistsError:
        raise ContractError("OUTPUT_EXISTS") from None
    marker = output / ".incomplete"
    marker.write_bytes(b"plan bundle incomplete\n")
    redis_config = (RESOURCES / "redis.conf").read_bytes().replace(b"\r\n", b"\n")
    redis_health = (RESOURCES / "redis-health.sh").read_bytes().replace(b"\r\n", b"\n")
    if "topology_plan" in plan:
        redis_port = plan["settings"]["redis"]["port"]
        redis_config = redis_config.replace(b"port 6379\n", f"port {redis_port}\n".encode())
        redis_health = redis_health.replace(b"-p 6379 ping", f"-p {redis_port} ping".encode())
    files = {
        "compose.infra.yaml": yaml.safe_dump(plan["compose"], sort_keys=False).encode("utf-8"),
        "settings.json": (json.dumps(plan["settings"], indent=2) + "\n").encode(),
        "storage-layout.json": (json.dumps(plan["layout"], indent=2) + "\n").encode(),
        "image-inputs.json": (json.dumps(plan["image_inputs"], indent=2) + "\n").encode(),
        "config/redis.conf": redis_config,
        "health/redis-health.sh": redis_health,
        "templates/redis.acl.template": (CODE / "deploy/templates/redis.acl.template").read_bytes().replace(b"\r\n", b"\n"),
        "compose.env": b"# Intentionally empty. No credentials or ambient env dependencies.\n",
    }
    for relative, data in files.items():
        target = output / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        with target.open("xb") as handle:
            handle.write(data)
    manifest = {"schema": "crawler.infrastructure-bundle.v1", "scope": "plan-only", "deployment_ready": False,
                "files_sha256": {name: hashlib.sha256(data).hexdigest() for name, data in files.items()}}
    (output / "bundle.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    marker.unlink()
