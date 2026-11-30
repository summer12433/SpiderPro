"""Versioned YAML -> existing Project schema, with offline profile bindings."""

from __future__ import annotations

import copy
import hashlib
import json
import math
from collections.abc import Iterable, Mapping
from typing import Any, TypedDict

import yaml
from yaml.events import AliasEvent, CollectionEndEvent, CollectionStartEvent

from .schema import ContractError, SchemaCatalog, pointer


CONFIG_VERSION = "crawler.project-config.v1"
MAX_CONFIG_BYTES = 256 * 1024
MAX_DEPTH = 32
MAX_NODES = 10000
PROJECT_TYPES = ("scrapy", "python", "node", "browser", "custom")


class NormalizedProject(TypedDict):
    contract_version: str
    project_type: str | None
    config_sha256: str
    project: dict[str, Any]


class _StrictLoader(yaml.SafeLoader):
    def construct_mapping(self, node: Any, deep: bool = False) -> dict[str, Any]:
        result = {}
        for key_node, value_node in node.value:
            key = self.construct_object(key_node, deep=deep)
            if not isinstance(key, str):
                raise ContractError("YAML_KEY_NOT_STRING")
            if key in result:
                raise ContractError("YAML_DUPLICATE_KEY")
            result[key] = self.construct_object(value_node, deep=deep)
        return result


# Dates remain strings rather than becoming Python date objects. Do not mutate
# SafeLoader's shared resolver table (other callers may rely on its defaults).
_StrictLoader.yaml_implicit_resolvers = {
    key: [(tag, rx) for tag, rx in resolvers if tag != "tag:yaml.org,2002:timestamp"]
    for key, resolvers in yaml.SafeLoader.yaml_implicit_resolvers.items()
}


def _json_values(value: Any, parts: tuple[Any, ...] = ()) -> None:
    if isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str):
                raise ContractError("YAML_KEY_NOT_STRING", pointer(parts))
            _json_values(item, (*parts, key))
    elif isinstance(value, list):
        for i, item in enumerate(value):
            _json_values(item, (*parts, i))
    elif type(value) not in (str, int, float, bool, type(None)):
        raise ContractError("YAML_SCALAR_INVALID", pointer(parts))
    elif isinstance(value, str):
        try:
            value.encode("utf-8")
        except UnicodeError:
            raise ContractError("YAML_SCALAR_INVALID", pointer(parts)) from None
    elif isinstance(value, float) and not math.isfinite(value):
        raise ContractError("YAML_SCALAR_INVALID", pointer(parts))


def _parse_yaml(text: str) -> dict[str, Any]:
    try:
        if len(text.encode("utf-8")) > MAX_CONFIG_BYTES:
            raise ContractError("YAML_LIMIT_EXCEEDED")
        depth = 0
        for count, event in enumerate(yaml.parse(text, Loader=_StrictLoader), 1):
            if isinstance(event, AliasEvent) or getattr(event, "anchor", None) is not None:
                raise ContractError("YAML_ALIAS_FORBIDDEN")
            if isinstance(event, CollectionStartEvent):
                depth += 1
            elif isinstance(event, CollectionEndEvent):
                depth -= 1
            if count > MAX_NODES or depth > MAX_DEPTH:
                raise ContractError("YAML_LIMIT_EXCEEDED")
        value = yaml.load(text, Loader=_StrictLoader)
    except ContractError:
        raise
    except (yaml.YAMLError, UnicodeError, RecursionError, ValueError, TypeError,
            KeyError, AttributeError, OverflowError):
        # SafeLoader's explicit scalar constructors can raise native errors
        # (e.g. !!int not-a-number). Suppress their raw input-bearing traceback.
        raise ContractError("YAML_INVALID") from None
    if not isinstance(value, dict):
        raise ContractError("YAML_ROOT_NOT_OBJECT")
    _json_values(value)
    return value


def _sha256(value: Any) -> str:
    canonical = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                           allow_nan=False).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


class ProfileCatalog:
    """Snapshot of validated profiles, not proof of live Worker availability."""

    def __init__(self, runtimes: Iterable[Mapping[str, Any]],
                 browsers: Iterable[Mapping[str, Any]], *, schemas: SchemaCatalog | None = None):
        self.schemas = schemas if schemas is not None else SchemaCatalog()
        self._runtimes = self._index("runtime", "profile_id", runtimes)
        self._browsers = self._index("browser", "browser_id", browsers)
        for runtime_id, runtime in self._runtimes.items():
            for i, browser_id in enumerate(runtime.get("browser_profiles", [])):
                path = pointer(("runtimes", runtime_id, "browser_profiles", i))
                if browser_id not in self._browsers:
                    raise ContractError("BROWSER_NOT_FOUND", path)
                if runtime["os"] != self._browsers[browser_id]["platform"]:
                    raise ContractError("PROFILE_PLATFORM_MISMATCH", path)

    def _index(self, name: str, id_key: str,
               values: Iterable[Mapping[str, Any]]) -> dict[str, dict[str, Any]]:
        result = {}
        for i, value in enumerate(values):
            if not isinstance(value, Mapping):
                raise ContractError("PROFILE_INVALID", pointer((name + "s", i)), "type")
            value = copy.deepcopy(dict(value))
            self.schemas.validate(name, value, prefix=pointer((name + "s", i)),
                                  code="PROFILE_INVALID")
            profile_id = value[id_key]
            if profile_id in result:
                raise ContractError("PROFILE_DUPLICATE_ID", pointer((name + "s", i, id_key)))
            result[profile_id] = value
        return result

    def validate_task(self, task: Mapping[str, Any]) -> None:
        """Same selected-profile semantics for existing task JSON and projects."""
        self.schemas.validate("task", task)
        self._validate_bindings(task)

    def validate_project(self, project: Mapping[str, Any]) -> None:
        self.schemas.validate("project", project)
        self._validate_bindings(project)

    def _validate_bindings(self, value: Mapping[str, Any]) -> None:
        runtime_id = value.get("runtime_profile")
        browser_id = value.get("browser_profile")
        options = value.get("browser", {})
        selector = value.get("worker_selector", {})
        needs_browser = options.get("required") is True or options.get("mode") == "headful"
        if needs_browser and browser_id is None:
            raise ContractError("BROWSER_PROFILE_REQUIRED", "/browser_profile")
        if browser_id is not None and runtime_id is None:
            raise ContractError("RUNTIME_PROFILE_REQUIRED", "/runtime_profile")
        if runtime_id is None:
            return  # Unbound non-browser project; scheduler binding is a later step.
        runtime = self._runtimes.get(runtime_id)
        if runtime is None:
            raise ContractError("RUNTIME_NOT_FOUND", "/runtime_profile")
        for field in ("os", "arch"):
            if field in selector and selector[field] != runtime[field]:
                raise ContractError("WORKER_PLATFORM_MISMATCH", pointer(("worker_selector", field)))
        if browser_id is None:
            return
        browser = self._browsers.get(browser_id)
        if browser is None:
            raise ContractError("BROWSER_NOT_FOUND", "/browser_profile")
        if browser_id not in runtime.get("browser_profiles", []):
            raise ContractError("BROWSER_NOT_IN_RUNTIME", "/browser_profile")
        if "browser" in selector and selector["browser"] != browser["kind"]:
            raise ContractError("BROWSER_KIND_MISMATCH", "/worker_selector/browser")
        mode = options.get("mode")
        if mode is not None and (mode == "headful") != browser["headful"]:
            raise ContractError("BROWSER_MODE_MISMATCH", "/browser/mode")
        if browser["headful"]:
            if mode != "headful" or options.get("session") != "interactive":
                raise ContractError("INTERACTIVE_SESSION_REQUIRED", "/browser")
            if selector.get("interactive") is not True:
                raise ContractError("INTERACTIVE_WORKER_REQUIRED", "/worker_selector/interactive")
            if "interactive" not in runtime["labels"]:
                raise ContractError("INTERACTIVE_CAPABILITY_REQUIRED", "/runtime_profile")


def normalize_project_yaml(text: str, *, source: Mapping[str, Any],
                           profiles: ProfileCatalog) -> NormalizedProject:
    """Source is server-owned artifact metadata, never trusted from user YAML.

    This is pure validation, not upload, hashing artifact bytes, or DB insertion.
    The caller must supply metadata produced by its verified storage/build step.
    """
    config = _parse_yaml(text)
    if "source" in config:
        raise ContractError("CONFIG_SOURCE_FORBIDDEN", "/source")
    config.setdefault("schema", CONFIG_VERSION)
    if config["schema"] != CONFIG_VERSION:
        raise ContractError("CONFIG_VERSION_UNSUPPORTED", "/schema")
    schema = copy.deepcopy(profiles.schemas.validators["project"].schema)
    # Derive the user-input contract from the existing project contract. Keep
    # nested entrypoint/browser/session constraints and local $ref resolution.
    schema["required"].remove("source")
    del schema["properties"]["source"]
    schema["properties"]["schema"] = {"const": CONFIG_VERSION}
    schema["properties"]["type"] = {"enum": list(PROJECT_TYPES)}
    profiles.schemas.validate_with(profiles.schemas.validators["project"].evolve(schema=schema),
                                   config, code="CONFIG_INVALID")
    source_schema = profiles.schemas.validators["project"].evolve(
        schema=profiles.schemas.validators["project"].schema["properties"]["source"])
    if not isinstance(source, Mapping):
        raise ContractError("SOURCE_INVALID", "/source", "type")
    source = copy.deepcopy(dict(source))
    profiles.schemas.validate_with(source_schema, source, prefix="/source", code="SOURCE_INVALID")
    permitted = {"kind", "sha256", "artifact_id"} if source["kind"] == "zip" else {
        "kind", "sha256", "git_url", "ref"}
    if set(source) - permitted:
        raise ContractError("SOURCE_KIND_FIELDS_CONFLICT", "/source")
    source["sha256"] = source["sha256"].lower()
    project = {k: copy.deepcopy(v) for k, v in config.items() if k not in ("schema", "type")}
    project["source"] = source
    profiles.validate_project(project)
    return {"contract_version": CONFIG_VERSION, "project_type": config.get("type"),
            "config_sha256": _sha256(config), "project": project}
