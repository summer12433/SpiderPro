"""Secret-free Linux service staging. No systemd, sockets or credentials are read.

The receipt certifies only rendered files. It is neither a running-service
attestation nor a project_deployment_receipt in the PostgreSQL ledger.
"""
from __future__ import annotations

import hashlib
import ipaddress
import json
import os
from pathlib import Path, PurePosixPath
import re
import stat

from jsonschema import Draft202012Validator
from referencing import Registry

from .schema import ContractError, SchemaCatalog, _offline_only, load_json

CODE = Path(__file__).resolve().parents[2]
BINARIES = {"gateway": "gateway-daemon", "edge": "edge-router", "worker": "worker-agent"}
MUTABLE = {"state", "run", "data", "projects", "runs"}


def explicit_root_identity(service: dict, reference: str | None) -> bool:
    """Root is opt-in by a recorded user decision, not by SSH identity.

    This validates a declaration; it does not authenticate an approval record
    and never authorizes installation or service control.
    """
    uid, gid = service["uid"], service["gid"]
    user, group = service["user"], service["group"]
    if type(uid) is not int or type(gid) is not int:
        _reject("LINUX_SERVICE_INTEGER_REQUIRED")
    if not all(isinstance(v, str) and re.fullmatch(r"[a-z][a-z0-9_-]{0,31}", v) for v in (user, group)):
        _reject("LINUX_SERVICE_IDENTITY_INVALID")
    if reference is not None and not re.fullmatch(r"USER-[A-Za-z0-9][A-Za-z0-9._-]{2,122}", reference):
        _reject("LINUX_SERVICE_ROOT_REFERENCE_INVALID")
    if (uid, gid, user, group) == (0, 0, "root", "root"):
        if not reference:
            _reject("LINUX_SERVICE_ROOT_EXPLICIT_REFERENCE_REQUIRED")
        return True
    if (not 1000 <= uid <= 65533 or not 1 <= gid <= 65533
            or user in {"root", "nobody"} or group in {"root", "nobody"}):
        _reject("LINUX_SERVICE_IDENTITY_INVALID")
    return False


def _reject(code: str, path: str = ""):
    raise ContractError(code, path)


def _safe_path(value: str, *, relative=False) -> PurePosixPath:
    if (not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_./-]+", value)
            or "//" in value or any(part in {"", ".", ".."} for part in value.split("/") if part or relative)
            or value.endswith("/")):
        _reject("LINUX_SERVICE_PATH_INVALID")
    path = PurePosixPath(value)
    if path.is_absolute() == relative or str(path) != value:
        _reject("LINUX_SERVICE_PATH_INVALID")
    return path


def _endpoint(value: str, *, edge: bool) -> tuple[str, int]:
    if not isinstance(value, str):
        _reject("LINUX_SERVICE_ENDPOINT_INVALID")
    matched = re.fullmatch(r"(?:\[([0-9a-f:]+)\]|([0-9.]+)):([1-9][0-9]{0,4})", value)
    try:
        if matched is None:
            raise ValueError
        host = matched[1] or matched[2]
        address = ipaddress.ip_address(host)
        port = int(matched[3])
        canonical = f"[{address}]:{port}" if address.version == 6 else f"{address}:{port}"
        if (canonical != value or address.is_unspecified or address.is_multicast
                or getattr(address, "ipv4_mapped", None) is not None
                or not (1024 <= port <= 65535 or edge and port == 443)
                or port in {8000, 5432, 6379} or not edge and not address.is_loopback):
            raise ValueError
        return str(address), port
    except ValueError:
        _reject("LINUX_SERVICE_ENDPOINT_INVALID")


def plan_linux_services(value: dict) -> dict:
    schema = load_json(CODE / "schemas/linux-services.schema.json")
    validator = Draft202012Validator(schema, registry=Registry(retrieve=_offline_only))
    SchemaCatalog.validate_with(validator, value, code="LINUX_SERVICES_INVALID")
    root = _safe_path(value["install_root"])
    # /home is deliberately supported: ProtectHome=true would hide this root.
    if (len(root.parts) < 3 or root.parts[1] not in {"home", "opt", "srv"}
            or root.name != value["project_name"]):
        _reject("LINUX_SERVICE_INSTALL_ROOT_INVALID", "/install_root")
    roles, uids, users, endpoints = set(), set(), set(), set()
    result = []
    for index, service in enumerate(value["services"]):
        prefix = f"/services/{index}"
        role = service["role"]
        if any(type(service[key]) is not int for key in ("uid", "gid", "process_stop_seconds", "unit_stop_seconds")):
            _reject("LINUX_SERVICE_INTEGER_REQUIRED", prefix)
        if any(not re.fullmatch(r"[a-z][a-z0-9_-]{0,31}", service[key]) for key in ("user", "group")):
            _reject("LINUX_SERVICE_IDENTITY_INVALID", prefix)
        if role in roles:
            _reject("LINUX_SERVICE_DUPLICATE_ROLE", prefix)
        root_identity = explicit_root_identity(service, value.get("root_execution_reference"))
        if not root_identity and (service["uid"] in uids or service["user"] in users):
            _reject("LINUX_SERVICE_SHARED_IDENTITY", prefix)
        if not service["process_stop_seconds"] + 5 <= service["unit_stop_seconds"] <= service["process_stop_seconds"] + 30:
            _reject("LINUX_SERVICE_STOP_BUDGET_INVALID", prefix)
        mutable = []
        for relative in service["write_paths"]:
            path = _safe_path(relative, relative=True)
            if path.parts[0] not in MUTABLE:
                _reject("LINUX_SERVICE_WRITE_PATH_INVALID", prefix)
            mutable.append(str(root / path))
        if role in {"edge", "gateway"} and mutable:
            _reject("LINUX_SERVICE_BACKEND_WRITE_TREE_NOT_REQUIRED", prefix)
        if role == "worker" and not mutable:
            _reject("LINUX_SERVICE_WORKER_WRITE_TREE_REQUIRED", prefix)
        if role == "worker":
            if service["listen_address"] is not None:
                _reject("LINUX_SERVICE_WORKER_LISTENER_FORBIDDEN", prefix)
            endpoint, port = None, None
        else:
            endpoint = _endpoint(service["listen_address"], edge=role == "edge")
            if endpoint in endpoints:
                _reject("LINUX_SERVICE_LISTENER_COLLISION", prefix)
            endpoints.add(endpoint)
            port = endpoint[1]
        name = value["project_name"] + "-" + role
        binary = str(root / "bin" / BINARIES[role])
        config = str(root / "etc" / (BINARIES[role] + ".json"))
        result.append({**service, "unit_name": name + ".service", "binary": binary, "config": config,
                       "working_directory": str(root), "read_write_paths": sorted(mutable),
                       "preflight_script": str(root / "deploy/preflight" / (name + ".sh")),
                       "bind_service_capability": role == "edge" and port == 443})
        if root_identity:
            result[-1]["root_execution_reference"] = value["root_execution_reference"]
        roles.add(role)
        uids.add(service["uid"])
        users.add(service["user"])
    return {"schema": "crawler.linux-service-plan.v1", "scope": "plan-only",
            "project_name": value["project_name"], "install_root": str(root),
            "services": sorted(result, key=lambda row: row["role"]),
            "deployment_ready": False, "systemd_changed": False, "services_started": False,
            "live_ports_checked": False, "production_ca_verified": False,
            "sensitive_files_read": False, "project_deployment_receipt": False}


def _render_unit(service: dict) -> str:
    capability = "CAP_NET_BIND_SERVICE" if service["bind_service_capability"] else ""
    writable = service["read_write_paths"]
    fields = ["# Secret-free staged plan; not installed or started.", "[Unit]",
              f"Description=Crawler platform {service['role']}",
              "After=network-online.target", "Wants=network-online.target", "", "[Service]",
              "Type=simple", f"User={service['uid']}", f"Group={service['gid']}",
              f"WorkingDirectory={service['working_directory']}",
              "Environment=PATH=/usr/sbin:/usr/bin:/sbin:/bin",
              "UnsetEnvironment=PGHOST PGPORT PGUSER PGPASSWORD DATABASE_URL REDIS_URL REDIS_PASSWORD HTTP_PROXY HTTPS_PROXY ALL_PROXY NO_PROXY http_proxy https_proxy all_proxy no_proxy",
              f"ExecStartPre={service['preflight_script']}",
              f"ExecStart={service['binary']} --config {service['config']}",
              "KillMode=control-group", "KillSignal=SIGTERM", "TimeoutStartSec=60s",
              f"TimeoutStopSec={service['unit_stop_seconds']}s", "Restart=on-failure",
              "RestartPreventExitStatus=2", "SuccessExitStatus=0", "UMask=0077",
              "NoNewPrivileges=true", "PrivateTmp=true", "ProtectSystem=strict",
              "ProtectHome=read-only", f"ReadOnlyPaths={service['working_directory']}",
              f"CapabilityBoundingSet={capability}", f"AmbientCapabilities={capability}",
              "ProtectKernelTunables=true", "ProtectKernelModules=true", "ProtectControlGroups=true",
              "RestrictSUIDSGID=true", "LockPersonality=true"]
    if service.get("supplementary_groups"):
        fields.append("SupplementaryGroups=" + " ".join(
            str(group) for group in service["supplementary_groups"]))
    if writable:
        fields.append("ReadWritePaths=" + " ".join(writable))
    if service.get("root_execution_reference"):
        fields.insert(1, "# Explicit root execution decision: " + service["root_execution_reference"] + "; NOT install/start authorization.")
    fields += ["", "[Install]", "WantedBy=multi-user.target", ""]
    return "\n".join(fields)


def _render_preflight(service: dict) -> str:
    # All inserted values originate in strict schema/path/identity validation.
    # No shell eval, inherited env-based config, secret contents or networking.
    script = """#!/bin/sh
set -eu
PATH=/usr/sbin:/usr/bin:/sbin:/bin
export PATH
fail() { printf '%s\\n' "$1" >&2; exit 2; }
[ "$(id -u)" = __UID__ ] || fail LINUX_SERVICE_EFFECTIVE_UID_MISMATCH
[ "$(id -g)" = __GID__ ] || fail LINUX_SERVICE_EFFECTIVE_GID_MISMATCH
plain() {
 plain_current="$1"
 while [ "$plain_current" != / ]; do
  [ ! -L "$plain_current" ] || fail LINUX_SERVICE_LINK_REJECTED
  plain_current="${plain_current%/*}"
  [ -n "$plain_current" ] || plain_current=/
 done
}
checked_hash() {
 p="$1"; expected="$2"
 plain "$p"
 [ -f "$p" ] && [ ! -L "$p" ] || fail LINUX_SERVICE_FILE_MISSING
 actual="$(sha256sum -- "$p" 2>/dev/null)" || fail LINUX_SERVICE_HASH_UNAVAILABLE
 [ "${actual%% *}" = "$expected" ] || fail LINUX_SERVICE_FILE_DRIFT
}
binary=__BINARY__
config=__CONFIG__
checked_hash "$binary" __BINARY_HASH__
checked_hash "$config" __CONFIG_HASH__
[ "$(stat -c %u -- "$binary")" = 0 ] || fail LINUX_SERVICE_BINARY_OWNER_INVALID
[ "$(stat -c %h -- "$binary")" = 1 ] || fail LINUX_SERVICE_BINARY_LINK_INVALID
case "$(stat -c %a -- "$binary")" in 555|755) ;; *) fail LINUX_SERVICE_BINARY_MODE_INVALID ;; esac
[ "$(stat -c %u -- "$config")" = __UID__ ] || fail LINUX_SERVICE_CONFIG_OWNER_INVALID
[ "$(stat -c %a -- "$config")" = 600 ] || fail LINUX_SERVICE_CONFIG_MODE_INVALID
[ "$(stat -c %h -- "$config")" = 1 ] || fail LINUX_SERVICE_CONFIG_LINK_INVALID
[ -x "$binary" ] || fail LINUX_SERVICE_BINARY_NOT_EXECUTABLE
__WRITABLE__
"$binary" --config "$config" --check-config >/dev/null 2>&1 || fail LINUX_SERVICE_CONFIG_CHECK_FAILED
printf '%s\\n' LINUX_SERVICE_PREFLIGHT_OK
"""
    replacements = {"__UID__": str(service["uid"]), "__GID__": str(service["gid"]), "__BINARY__": service["binary"],
                    "__CONFIG__": service["config"], "__BINARY_HASH__": service["binary_sha256"],
                    "__CONFIG_HASH__": service["config_sha256"], "__WRITABLE__": "\n".join(
                        f"plain {path}\n[ -d {path} ] && [ -w {path} ] || fail LINUX_SERVICE_WRITE_TREE_UNAVAILABLE"
                        for path in service["read_write_paths"])}
    for key, value in replacements.items():
        script = script.replace(key, value)
    return script


def render_files(value: dict) -> tuple[dict, dict[str, bytes]]:
    plan = plan_linux_services(value)
    files = {"plan.json": (json.dumps(plan, sort_keys=True, indent=2) + "\n").encode()}
    for service in plan["services"]:
        name = service["unit_name"].removesuffix(".service")
        files["units/" + service["unit_name"]] = _render_unit(service).encode()
        files["preflight/" + name + ".sh"] = _render_preflight(service).encode()
    return plan, files


def _plain_local(path: Path):
    for current in (path, *path.parents):
        info = current.lstat()
        if (stat.S_ISLNK(info.st_mode)
                or getattr(info, "st_file_attributes", 0) & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)):
            _reject("LINUX_SERVICE_STAGE_LINK_REJECTED")


def stage_linux_services(value: dict, output: Path) -> dict:
    plan, files = render_files(value)  # Validate before creating anything.
    output = Path(output).absolute()
    if output.exists() or output.is_symlink():
        _reject("LINUX_SERVICE_STAGE_NOT_FRESH")
    _plain_local(output.parent)
    output.mkdir(mode=0o700)
    marker = output / ".incomplete"
    marker.write_bytes(b"service plan staging incomplete\n")
    inventory = {}
    for relative, payload in files.items():
        destination = output / relative
        destination.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        mode = 0o700 if relative.startswith("preflight/") else 0o600
        descriptor = os.open(destination, os.O_WRONLY | os.O_CREAT | os.O_EXCL, mode)
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        inventory[relative] = {"bytes": len(payload), "sha256": hashlib.sha256(payload).hexdigest(),
                               "mode": oct(mode)}
    receipt = {"schema": "crawler.linux-service-plan-receipt.v1", "status": "STAGED_NOT_INSTALLED",
               "scope": "service-plan-only", "project_name": plan["project_name"],
               "files": inventory, "deployment_ready": False, "systemd_changed": False,
               "services_started": False, "sensitive_files_read": False,
               "project_deployment_receipt": False, "posix_modes_enforced": os.name == "posix"}
    descriptor = os.open(output / "receipt.json", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as stream:
        stream.write(json.dumps(receipt, sort_keys=True, indent=2) + "\n")
        stream.flush()
        os.fsync(stream.fileno())
    marker.unlink()
    return receipt
