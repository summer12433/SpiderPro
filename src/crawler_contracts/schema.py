"""Reuse the repository's five contracts without importing any probe code."""

from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator, FormatChecker
from referencing import Registry, Resource
from referencing.exceptions import NoSuchResource


SCHEMA_NAMES = ("task", "event", "runtime", "browser", "project")


def _resolve_schema_dir() -> Path:
    here = Path(__file__).resolve()
    for candidate_root in (here.parents[2], here.parents[3]):
        cand = candidate_root / "schemas"
        if (cand / "task.schema.json").is_file():
            return cand
    return here.parents[3] / "schemas"


SCHEMA_DIR = _resolve_schema_dir()


class ContractError(ValueError):
    """Stable, value-free diagnostics suitable for API responses and logs."""

    def __init__(self, code: str, path: str = "", keyword: str = "") -> None:
        self.code = code
        self.path = path
        self.keyword = keyword
        super().__init__(f"{code} {path or '/'}" + (f" [{keyword}]" if keyword else ""))


def pointer(parts: Any) -> str:
    return "".join("/" + str(p).replace("~", "~0").replace("/", "~1") for p in parts)


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ContractError("JSON_DUPLICATE_KEY")
        result[key] = value
    return result


def _nonfinite(_: str) -> Any:
    raise ContractError("JSON_NONFINITE")


def _finite_float(text: str) -> float:
    value = float(text)
    if not math.isfinite(value):
        raise ContractError("JSON_NONFINITE")
    return value


def loads_json(text: str | bytes) -> Any:
    try:
        return json.loads(text, object_pairs_hook=_unique_object, parse_constant=_nonfinite,
                          parse_float=_finite_float)
    except ContractError:
        raise
    except (ValueError, UnicodeError, RecursionError):
        raise ContractError("JSON_INVALID") from None


def load_json(path: Path) -> Any:
    return loads_json(path.read_text(encoding="utf-8"))


def _offline_only(uri: str) -> Resource:
    raise NoSuchResource(ref=uri)


class SchemaCatalog:
    def __init__(self, schema_dir: Path = SCHEMA_DIR) -> None:
        checker = FormatChecker()
        for fmt, bad in (("uuid", "not-uuid"), ("date-time", "2026-99-99T25:61:00Z"),
                         ("uri", "not a uri")):
            if checker.conforms(bad, fmt):
                raise ContractError("FORMAT_CHECKER_INACTIVE", keyword=fmt)
        schemas = {}
        for name in SCHEMA_NAMES:
            schema = load_json(schema_dir / f"{name}.schema.json")
            expected = f"https://crawler-platform.internal/schemas/{name}.schema.json"
            if (not isinstance(schema, dict) or schema.get("$id") != expected or
                    schema.get("$schema") != "https://json-schema.org/draft/2020-12/schema"):
                raise ContractError("SCHEMA_ID_OR_DRAFT_INVALID")
            Draft202012Validator.check_schema(schema)
            schemas[name] = schema
        registry = Registry(retrieve=_offline_only).with_resources(
            (s["$id"], Resource.from_contents(s)) for s in schemas.values()
        )
        self.validators = {
            name: Draft202012Validator(schema, registry=registry, format_checker=checker)
            for name, schema in schemas.items()
        }

    def validate(self, name: str, value: Any, *, prefix: str = "",
                 code: str = "SCHEMA_INVALID") -> None:
        self.validate_with(self.validators[name], value, prefix=prefix, code=code)

    @staticmethod
    def validate_with(validator: Draft202012Validator, value: Any, *, prefix: str = "",
                      code: str = "SCHEMA_INVALID") -> None:
        errors = sorted(validator.iter_errors(value),
                        key=lambda e: (pointer(e.absolute_path), str(e.validator)))
        if errors:
            error = errors[0]
            raise ContractError(code, prefix + pointer(error.absolute_path), str(error.validator))
