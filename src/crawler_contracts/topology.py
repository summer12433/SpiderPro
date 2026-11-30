"""Portable Linux Master/Worker endpoint planning; no sockets or provisioning."""
from __future__ import annotations

import copy
import ipaddress
import re
from pathlib import Path, PurePosixPath

from jsonschema import Draft202012Validator
from referencing import Registry

from .schema import ContractError, SchemaCatalog, _offline_only, load_json, loads_json

CODE = Path(__file__).resolve().parents[2]
HOSTNAME_LABEL = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$", re.IGNORECASE)


def _fail(code: str, path: str = "") -> None:
    raise ContractError(code, path)


def _validate_schema(value: dict) -> None:
    schema = load_json(CODE / "schemas/node-topology.schema.json")
    validator = Draft202012Validator(schema, registry=Registry(retrieve=_offline_only))
    SchemaCatalog.validate_with(validator, value, code="TOPOLOGY_INVALID")


def _root(value: str, project: str) -> PurePosixPath:
    path = PurePosixPath(value)
    if (not re.fullmatch(r"/[A-Za-z0-9._/-]+", value) or "//" in value or
            any(part in (".", "..") for part in value.split("/")) or
            str(path) != value or path.name != project or len(path.parts) < 3):
        _fail("TOPOLOGY_MASTER_ROOT_INVALID", "/master_root")
    return path


def _host(value: str) -> str:
    if value != value.strip() or any(ch in value for ch in "/\\@?#"):
        _fail("TOPOLOGY_PUBLIC_HOST_INVALID", "/edge/public_host")
    try:
        return str(ipaddress.ip_address(value))
    except ValueError:
        host = value[:-1] if value.endswith(".") else value
        labels = host.split(".")
        if (not host or len(host) > 253 or not all(HOSTNAME_LABEL.fullmatch(label) for label in labels)):
            _fail("TOPOLOGY_PUBLIC_HOST_INVALID", "/edge/public_host")
        return host.lower()


def _bind(value: str) -> str:
    if value in ("0.0.0.0", "::"):
        return value
    try:
        return str(ipaddress.ip_address(value))
    except ValueError:
        _fail("TOPOLOGY_BIND_ADDRESS_INVALID", "/edge/bind_address")


def plan_node_topology(value: dict) -> dict:
    """Validate the deployment's endpoint choices and return a non-deploying plan."""
    if not isinstance(value, dict):
        _fail("TOPOLOGY_INVALID")
    _validate_schema(value)
    root = _root(value["master_root"], value["project_name"])
    bind = _bind(value["edge"]["bind_address"])
    public = _host(value["edge"]["public_host"])
    edge = value["edge"]
    if edge["mode"] == "direct" and edge["listen_port"] != edge["public_port"]:
        _fail("TOPOLOGY_DIRECT_PORT_MISMATCH", "/edge/public_port")
    occupied = set(value["known_host_ports"])
    # public_port is an advertised endpoint, not necessarily a local bind in
    # reverse-proxy mode. Only the port this process binds is checked here.
    if edge["listen_port"] in occupied:
        _fail("TOPOLOGY_HOST_PORT_CONFLICT", "/edge/listen_port")
    work = PurePosixPath(value["local_worker"]["work_directory"])
    if (work.is_absolute() or any(part in (".", "..") for part in work.parts) or
            work.parts[:2] != ("data", "workers")):
        _fail("TOPOLOGY_WORK_PATH_INVALID", "/local_worker/work_directory")
    execution_root = root / work
    endpoint_host = f"[{public}]" if ":" in public else public
    return {
        "schema": "crawler.node-topology-plan.v1",
        "scope": "plan-only",
        "project_name": value["project_name"],
        "master_root": str(root),
        "edge": {
            "mode": edge["mode"], "bind_address": bind, "listen_port": edge["listen_port"],
            "public_host": public, "public_port": edge["public_port"],
            "web_endpoint": f"https://{endpoint_host}:{edge['public_port']}",
            "agent_endpoint": f"grpcs://{endpoint_host}:{edge['public_port']}",
            "shared_listener": True, "https_grpc_multiplexing": "http2-alpn-and-route", "tls_required": True
        },
        "internal_services": {
            "postgres": {"port": value["internal_ports"]["postgres"], "host_published": False},
            "redis": {"port": value["internal_ports"]["redis"], "host_published": False}
        },
        "local_worker": {
            "enabled": value["local_worker"]["enabled"],
            "max_parallel": value["local_worker"]["max_parallel"],
            "execution_root": str(execution_root), "inbound_listener": False,
            "agent_connects_to_edge": True
        },
        "known_host_ports_checked": sorted(occupied),
        "live_host_port_scan_performed": False,
        "compose_host_bindings_rendered": False,
        "worker_runtime_implemented": False,
        "deployment_ready": False
    }


def loads_topology(text: str | bytes) -> dict:
    value = loads_json(text)
    plan_node_topology(value)
    return copy.deepcopy(value)
