"""Secret-free per-host input assessment, not an installer or attestation.

Only the explicitly supplied document and bundled schemas are read. No host
account, runtime config, certificate, binary, socket or service is inspected.
Operator reference IDs are declarations, never converted into verified facts.
"""
from __future__ import annotations

import copy
import ipaddress
from pathlib import Path
import re

from jsonschema import Draft202012Validator
from referencing import Registry

from .linux_services import plan_linux_services
from .schema import ContractError, SchemaCatalog, _offline_only, load_json

CODE = Path(__file__).resolve().parents[2]
HOSTS = {"master": "192.0.2.10", "worker": "192.0.2.11"}
ROLES = {"master": {"gateway", "edge"}, "worker": {"worker"}}


def _validate(schema, value, *, prefix=""):
    validator = Draft202012Validator(schema, registry=Registry(retrieve=_offline_only))
    SchemaCatalog.validate_with(validator, value, prefix=prefix, code="LINUX_DEPLOYMENT_INPUT_INVALID")


def _draft_service_schema():
    """Reuse the real service schema; null means an unfilled required field."""
    schema = copy.deepcopy(load_json(CODE / "schemas/linux-services.schema.json"))
    for name in ("project_name", "install_root"):
        schema["properties"][name] = {"anyOf": [schema["properties"][name], {"type": "null"}]}
    properties = schema["properties"]["services"]["items"]["properties"]
    for name, constraint in list(properties.items()):
        if name not in {"role", "listen_address"}:
            properties[name] = {"anyOf": [constraint, {"type": "null"}]}
    return schema


def deployment_input_template():
    """Candidate IP/role split only; no invented account/hash/certificate."""
    services = []
    for kind, address in HOSTS.items():
        rows = []
        for role in ("gateway", "edge") if kind == "master" else ("worker",):
            rows.append({"role": role, "user": None, "group": None, "uid": None, "gid": None,
                         "binary_sha256": None, "config_sha256": None, "write_paths": None,
                         "listen_address": None, "process_stop_seconds": None, "unit_stop_seconds": None})
        services.append({"kind": kind, "address": address, "operation_scope": None,
                         "identity_reference": None, "acl_reference": None, "configuration_reference": None,
                         "listener_reference": None, "leaf_certificate_sha256": None,
                         "service_config": {"schema": "crawler.linux-services.v1", "project_name": None,
                                            "install_root": None, "services": rows}})
    return {"schema": "crawler.linux-deployment-inputs.v1", "topology_confirmation_reference": None,
            "production_ca_sha256": None, "worker_tls_server_name": None, "worker_id": None,
            "hosts": services}


def _placeholder_hash(value):
    # Reject obvious fixture placeholders, but never claim other hashes match
    # actual target files: this function does not open those files.
    return len(set(value)) == 1


def _strict_tokens(value):
    # JSON Schema's '$' can match before a final newline in Python. These
    # value-free identifiers/digests must match their ENTIRE strings.
    references = [value["topology_confirmation_reference"]]
    hashes = [value["production_ca_sha256"]]
    for host in value["hosts"]:
        references += [host[key] for key in ("identity_reference", "acl_reference", "configuration_reference", "listener_reference")]
        hashes.append(host["leaf_certificate_sha256"])
    if any(token is not None and not re.fullmatch(r"[A-Za-z][A-Za-z0-9_.-]{0,63}", token) for token in references):
        raise ContractError("LINUX_DEPLOYMENT_REFERENCE_INVALID")
    if any(token is not None and not re.fullmatch(r"[0-9a-f]{64}", token) for token in hashes):
        raise ContractError("LINUX_DEPLOYMENT_HASH_INVALID")
    token = value["worker_id"]
    if token is not None and not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}", token):
        raise ContractError("LINUX_DEPLOYMENT_WORKER_ID_INVALID")


def assess_linux_deployment_inputs(value):
    _validate(load_json(CODE / "schemas/linux-deployment-inputs.schema.json"), value)
    _strict_tokens(value)
    blockers = []

    def missing(path, code="INPUT_REQUIRED"):
        blockers.append({"path": path, "code": code})

    for name in ("topology_confirmation_reference", "production_ca_sha256", "worker_tls_server_name", "worker_id"):
        if value[name] is None:
            missing("/" + name)
    if value["production_ca_sha256"] is not None and _placeholder_hash(value["production_ca_sha256"]):
        missing("/production_ca_sha256", "PLACEHOLDER_HASH")
    sni = value["worker_tls_server_name"]
    if sni is not None:
        labels = sni.split(".")
        try:
            ipaddress.ip_address(sni)
            ip_literal = True
        except ValueError:
            ip_literal = False
        if (ip_literal or len(labels) < 2 or any(not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", p) for p in labels)
                or sni == "localhost" or labels[-1] in {"invalid", "test", "example", "localhost"}
                or sni in {"example.com", "example.net", "example.org"}
                or any(sni.endswith("." + domain) for domain in ("example.com", "example.net", "example.org"))):
            missing("/worker_tls_server_name", "PRODUCTION_DNS_NAME_REQUIRED")

    kinds = [host["kind"] for host in value["hosts"]]
    if set(kinds) != set(HOSTS):
        raise ContractError("LINUX_DEPLOYMENT_HOST_SPLIT_INVALID", "/hosts")
    summaries = []
    plans = {}
    for index, host in enumerate(value["hosts"]):
        prefix = f"/hosts/{index}"
        kind = host["kind"]
        # This initial gate is explicitly for the current two authorized test
        # assets. A different deployment must be a deliberate contract change.
        if host["address"] != HOSTS[kind]:
            raise ContractError("LINUX_DEPLOYMENT_HOST_BINDING_INVALID", prefix + "/address")
        for name in ("operation_scope", "identity_reference", "acl_reference", "configuration_reference", "leaf_certificate_sha256"):
            if host[name] is None:
                missing(prefix + "/" + name)
        if kind == "master" and host["listener_reference"] is None:
            missing(prefix + "/listener_reference")
        if kind == "worker" and host["listener_reference"] is not None:
            raise ContractError("LINUX_DEPLOYMENT_WORKER_LISTENER_FORBIDDEN", prefix + "/listener_reference")
        if host["leaf_certificate_sha256"] is not None and _placeholder_hash(host["leaf_certificate_sha256"]):
            missing(prefix + "/leaf_certificate_sha256", "PLACEHOLDER_HASH")
        config = host["service_config"]
        _validate(_draft_service_schema(), config, prefix=prefix + "/service_config")
        rows = config["services"]
        roles = [row["role"] for row in rows]
        if set(roles) != ROLES[kind] or len(roles) != len(ROLES[kind]):
            raise ContractError("LINUX_DEPLOYMENT_ROLE_SPLIT_INVALID", prefix + "/service_config/services")
        config_missing = False
        for name in ("project_name", "install_root"):
            if config[name] is None:
                config_missing = True
                missing(prefix + "/service_config/" + name)
        if config["project_name"] is not None and any(part in {"example", "fixture"} for part in config["project_name"].split("-")):
            missing(prefix + "/service_config/project_name", "EXAMPLE_PROJECT_NAME")
        for row_index, row in enumerate(rows):
            row_prefix = prefix + f"/service_config/services/{row_index}"
            for key, field in row.items():
                if field is None and not (key == "listen_address" and row["role"] == "worker"):
                    config_missing = True
                    missing(row_prefix + "/" + key)
            for key in ("binary_sha256", "config_sha256"):
                if row[key] is not None and not re.fullmatch(r"[0-9a-f]{64}", row[key]):
                    raise ContractError("LINUX_DEPLOYMENT_HASH_INVALID")
                if row[key] is not None and _placeholder_hash(row[key]):
                    missing(row_prefix + "/" + key, "PLACEHOLDER_HASH")
            for key in ("uid", "gid", "process_stop_seconds", "unit_stop_seconds"):
                if row[key] is not None and type(row[key]) is not int:
                    raise ContractError("LINUX_SERVICE_INTEGER_REQUIRED", row_prefix + "/" + key)
            if row["role"] == "worker" and row["listen_address"] is not None:
                raise ContractError("LINUX_SERVICE_WORKER_LISTENER_FORBIDDEN", row_prefix + "/listen_address")
        if not config_missing:
            plan = plan_linux_services(config)  # Same production plan rules, no copied renderer.
            if kind == "master":
                edge = next(row for row in plan["services"] if row["role"] == "edge")
                if edge["listen_address"] != host["address"] + ":443":
                    missing(prefix + "/service_config/services", "MASTER_SPECIFIC_443_REQUIRED")
            plans[kind] = plan
        summaries.append({"kind": kind, "address": host["address"], "roles": sorted(roles),
                          "service_config_complete": not config_missing,
                          "declarations_verified": False})
    if "master" in plans and "worker" in plans:
        if plans["master"]["project_name"] != plans["worker"]["project_name"]:
            raise ContractError("LINUX_DEPLOYMENT_PROJECT_MISMATCH", "/hosts")
    blockers.sort(key=lambda row: (row["path"], row["code"]))
    complete = not blockers
    return {"schema": "crawler.linux-deployment-input-assessment.v1", "scope": "local-input-assessment-only",
            "status": "INPUTS_COMPLETE_UNVERIFIED" if complete else "INPUTS_INCOMPLETE",
            "input_complete": complete, "eligible_for_read_only_preflight": complete,
            "blockers": blockers, "hosts": summaries,
            "worker_connection": {"target_address": HOSTS["master"], "target_port": 443,
                                  "inbound_listener": False, "database_access_declared": False},
            "declarations_verified": False, "deployment_ready": False, "remote_contacted": False,
            "target_files_read": False, "production_ca_verified": False, "accounts_created": False,
            "systemd_changed": False, "services_started": False, "service_artifacts_staged": False,
            "management_api_in_scope": False, "project_deployment_receipt": False}
