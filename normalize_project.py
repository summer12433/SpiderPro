"""Local-only CLI for the S1-A project normalization contract."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))
from crawler_contracts import ContractError, ProfileCatalog, normalize_project_yaml
from crawler_contracts.schema import load_json


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--runtimes", type=Path, required=True, help="JSON array of runtime profiles")
    parser.add_argument("--browsers", type=Path, required=True, help="JSON array of browser profiles")
    args = parser.parse_args()
    try:
        runtimes, browsers = load_json(args.runtimes), load_json(args.browsers)
        source = load_json(args.source)
        if not isinstance(runtimes, list) or not isinstance(browsers, list):
            raise ContractError("PROFILE_LIST_REQUIRED")
        if not isinstance(source, dict):
            raise ContractError("SOURCE_INVALID", "/source", "type")
        # Bounded read before decoding/parsing, including hostile large files.
        from crawler_contracts.project import MAX_CONFIG_BYTES
        with args.config.open("rb") as handle:
            raw = handle.read(MAX_CONFIG_BYTES + 1)
        if len(raw) > MAX_CONFIG_BYTES:
            raise ContractError("YAML_LIMIT_EXCEEDED")
        result = normalize_project_yaml(raw.decode("utf-8-sig"), source=source,
                                       profiles=ProfileCatalog(runtimes, browsers))
    except ContractError as exc:
        print(json.dumps({"code": exc.code, "path": exc.path, "keyword": exc.keyword}), file=sys.stderr)
        return 1
    except (OSError, UnicodeError):
        print('{"code":"INPUT_UNREADABLE"}', file=sys.stderr)
        return 2
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
