"""Render the two missing Python HTTPS services without installing anything."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re

from jsonschema import Draft202012Validator
from referencing import Registry

from .linux_services import CODE, _endpoint, _plain_local, _render_unit, _safe_path, explicit_root_identity
from .schema import ContractError, SchemaCatalog, _offline_only, load_json


def plan_python_https_services(value):
    validator = Draft202012Validator(load_json(CODE / "schemas/python-https-services.schema.json"),
                                       registry=Registry(retrieve=_offline_only))
    SchemaCatalog.validate_with(validator, value, code="PYTHON_HTTPS_SERVICES_INVALID")
    root = _safe_path(value["install_root"])
    if len(root.parts) < 3 or root.parts[1] not in {"home", "opt", "srv"} or root.name != value["project_name"]:
        raise ContractError("PYTHON_HTTPS_ROOT_INVALID")
    for key in ("python_sha256", "runtime_manifest_sha256"):
        if not re.fullmatch(r"[0-9a-f]{64}", value[key]):
            raise ContractError("PYTHON_HTTPS_HASH_INVALID")
    services, roles, identities, users, endpoints = [], set(), {}, {}, set()
    for row in value["services"]:
        if any(type(row[key]) is not int for key in ("uid", "gid", "unit_stop_seconds")):
            raise ContractError("PYTHON_HTTPS_INTEGER_REQUIRED")
        root_identity = explicit_root_identity(row, value.get("root_execution_reference"))
        if not re.fullmatch(r"[0-9a-f]{64}", row["config_sha256"]):
            raise ContractError("PYTHON_HTTPS_HASH_INVALID")
        endpoint = _endpoint(row["listen_address"], edge=False)
        identity = (row["user"], row["group"], row["gid"])
        if (row["role"] in roles or endpoint in endpoints
                or row["uid"] in identities and identities[row["uid"]] != identity
                or row["user"] in users and users[row["user"]] != row["uid"]):
            raise ContractError("PYTHON_HTTPS_DUPLICATE_ROLE_IDENTITY_OR_LISTENER")
        writable = []
        for relative in row["write_paths"]:
            path = _safe_path(relative, relative=True)
            if path.parts[0] != "data" or len(path.parts) < 2:
                raise ContractError("PYTHON_HTTPS_WRITE_PATH_INVALID")
            writable.append(str(root / path))
        external = []
        for value_path in row.get("external_write_paths", []):
            path = _safe_path(value_path)
            if (len(path.parts) < 4 or path.parts[1] not in {"home", "opt", "srv"}
                    or path == root or path.is_relative_to(root)):
                raise ContractError("PYTHON_HTTPS_EXTERNAL_WRITE_PATH_INVALID")
            external.append(path)
            writable.append(str(path))
        if row["role"] == "worker-artifacts":
            if writable or row.get("supplementary_groups") != [2000]:
                raise ContractError("PYTHON_HTTPS_ARTIFACT_WRITES_FORBIDDEN")
        if row["role"] == "management-https":
            relative_writes = set(row["write_paths"])
            external_projects = (
                len(external) == 1
                and external[0].parent.name == "data"
                and external[0].name == "projects"
            )
            legacy = relative_writes == {"data/projects", "data/upload-staging"} and not external
            externalized = relative_writes == {"data/upload-staging"} and external_projects
            if not (legacy or externalized):
                raise ContractError("PYTHON_HTTPS_MANAGEMENT_WRITE_PATHS_REQUIRED")
            groups = row.get("supplementary_groups", [])
            if groups != [2000]:
                raise ContractError("PYTHON_HTTPS_SUPPLEMENTARY_GROUP_REQUIRED")
        name = value["project_name"] + "-" + row["role"]
        services.append({**row, "unit_name": name + ".service", "working_directory": str(root),
                         "read_write_paths": sorted(writable),
                         "supplementary_groups": list(row["supplementary_groups"]),
                         "bind_service_capability": False,
                         "binary": str(root / "runtime/python/bin/python3"),
                         "application": str(root / "app/management_api.py"),
                         "config": str(root / "etc" / (row["role"] + ".json")),
                         "preflight_script": str(root / "deploy/preflight" / (name + ".sh")),
                         "runtime_checker": str(root / "deploy/preflight/check_python_https_runtime.py"),
                         "runtime_manifest": str(root / "etc/python-runtime-manifest.json")})
        if root_identity:
            services[-1]["root_execution_reference"] = value["root_execution_reference"]
        roles.add(row["role"]); identities[row["uid"]] = identity; users[row["user"]] = row["uid"]; endpoints.add(endpoint)
    if len(identities) != 1:
        # Existing ProjectStore/helper deliberately require the same effective
        # owner and private0700 roots; do not relax it for cross-account reads.
        raise ContractError("PYTHON_HTTPS_SHARED_STORAGE_IDENTITY_REQUIRED")
    return {"schema": "crawler.python-https-service-plan.v1", "project_name": value["project_name"],
            "install_root": str(root), "python_sha256": value["python_sha256"],
            "runtime_manifest_sha256": value["runtime_manifest_sha256"],
            "services": sorted(services, key=lambda row: row["role"]), "scope": "plan-only",
            "deployment_ready": False, "systemd_changed": False, "services_started": False,
            "sensitive_files_read": False, "project_deployment_receipt": False}


def render_python_https_files(value):
    plan = plan_python_https_services(value)
    checker = (CODE / "tools/check_python_https_runtime.py").read_bytes()
    checker_hash = hashlib.sha256(checker).hexdigest()
    files = {"plan.json": (json.dumps(plan, sort_keys=True, indent=2) + "\n").encode(),
             "preflight/check_python_https_runtime.py": checker}
    for row in plan["services"]:
        name = row["unit_name"].removesuffix(".service")
        command = f'{row["binary"]} -I -B {row["application"]} --config {row["config"]} --{row["role"]}'
        unit = _render_unit(row)
        unit = unit.replace(f'ExecStart={row["binary"]} --config {row["config"]}', "ExecStart=" + command)
        unit = unit.replace("TimeoutStartSec=60s", "TimeoutStartSec=300s")
        # -I and -B prevent ambient site/PYTHONPATH/bytecode writes. Runtime
        # itself must be a self-contained root-owned prefix, not a venv link.
        files["units/" + row["unit_name"]] = unit.encode()
        script = """#!/bin/sh
set -eu
PATH=/usr/sbin:/usr/bin:/sbin:/bin
export PATH
fail() { printf '%s\\n' "$1" >&2; exit 2; }
[ "$(id -u)" = __UID__ ] && [ "$(id -g)" = __GID__ ] || fail PYTHON_HTTPS_IDENTITY_MISMATCH
checked() {
 current="$1"
 while :; do
  [ ! -L "$current" ] || fail PYTHON_HTTPS_LINK_REJECTED
  if [ -d "$current" ]; then
   [ "$(stat -c %u -- "$current")" = 0 ] || fail PYTHON_HTTPS_PARENT_OWNER_INVALID
   case "$(stat -c %a -- "$current")" in 500|550|555|700|750|755) ;; *) fail PYTHON_HTTPS_PARENT_MODE_INVALID ;; esac
  fi
  [ "$current" != / ] || break
  current="${current%/*}"
  [ -n "$current" ] || current=/
 done
 [ -f "$1" ] && [ "$(stat -c %u -- "$1")" = 0 ] && [ "$(stat -c %h -- "$1")" = 1 ] || fail PYTHON_HTTPS_ROOT_FILE_INVALID
 mode="$(stat -c %a -- "$1")"
 if [ "$2" = python ]; then
  case "$mode" in 555|755) ;; *) fail PYTHON_HTTPS_ROOT_MODE_INVALID ;; esac
 else
  case "$mode" in 444|644|555|755) ;; *) fail PYTHON_HTTPS_ROOT_MODE_INVALID ;; esac
 fi
 actual="$(sha256sum -- "$1")" || fail PYTHON_HTTPS_HASH_FAILED
 [ "${actual%% *}" = "$3" ] || fail PYTHON_HTTPS_FILE_DRIFT
}
checked __PYTHON__ python __PYTHON_HASH__
checked __CHECKER__ file __CHECKER_HASH__
checked __MANIFEST__ file __MANIFEST_HASH__
__PYTHON__ -I -B __CHECKER__ --root __ROOT__ --role __ROLE__ --uid __UID__ --gid __GID__ --config-sha256 __CONFIG_HASH__ --listen __LISTEN____ROOT_OPTION__ >/dev/null 2>&1 || fail PYTHON_HTTPS_PREFLIGHT_FAILED
printf '%s\\n' PYTHON_HTTPS_PREFLIGHT_OK
"""
        replacements = {"__UID__": str(row["uid"]), "__GID__": str(row["gid"]), "__PYTHON__": row["binary"],
                        "__PYTHON_HASH__": plan["python_sha256"], "__CHECKER__": row["runtime_checker"],
                        "__CHECKER_HASH__": checker_hash, "__MANIFEST__": row["runtime_manifest"],
                        "__MANIFEST_HASH__": plan["runtime_manifest_sha256"], "__ROOT__": plan["install_root"],
                        "__ROLE__": row["role"], "__CONFIG_HASH__": row["config_sha256"], "__LISTEN__": row["listen_address"],
                        "__ROOT_OPTION__": " --allow-root" if row.get("root_execution_reference") else ""}
        for key, field in replacements.items():
            script = script.replace(key, field)
        files["preflight/" + name + ".sh"] = script.encode()
    return plan, files


def stage_python_https_services(value, output):
    plan, files = render_python_https_files(value)
    output = Path(output).absolute()
    if output.exists() or output.is_symlink():
        raise ContractError("PYTHON_HTTPS_STAGE_NOT_FRESH")
    _plain_local(output.parent)
    output.mkdir(mode=0o700)
    marker = output / ".incomplete"
    marker.write_bytes(b"python HTTPS plan incomplete\n")
    inventory = {}
    for name, payload in files.items():
        path = output / name
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        mode = 0o700 if name.endswith(".sh") else 0o600
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, mode)
        with os.fdopen(fd, "wb") as target:
            target.write(payload); target.flush(); os.fsync(target.fileno())
        inventory[name] = {"bytes": len(payload), "sha256": hashlib.sha256(payload).hexdigest(), "mode": oct(mode)}
    receipt = {"schema": "crawler.python-https-service-receipt.v1", "status": "STAGED_NOT_INSTALLED",
               "project_name": plan["project_name"], "files": inventory, "deployment_ready": False,
               "systemd_changed": False, "services_started": False, "sensitive_files_read": False,
               "project_deployment_receipt": False, "posix_modes_enforced": os.name == "posix"}
    with (output / "receipt.json").open("x", encoding="utf-8", newline="\n") as target:
        json.dump(receipt, target, indent=2, sort_keys=True); target.write("\n"); target.flush(); os.fsync(target.fileno())
    marker.unlink()
    return receipt
