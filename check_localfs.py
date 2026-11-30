"""Plan LocalFS, or explicitly test a NEW code/.cache sandbox. Never provision Master."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

CODE = Path(__file__).resolve().parent
sys.path.insert(0, str(CODE / "src"))
from crawler_contracts.schema import ContractError, loads_json
from crawler_contracts.project import MAX_CONFIG_BYTES
from crawler_storage.localfs import LocalFSError, plan_localfs, prepare_localfs_sandbox


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--layout", required=True, type=Path, help="storage-layout.json from infrastructure bundle")
    parser.add_argument("--prepare-and-check", action="store_true", help="explicit opt-in; workspace sandboxes only")
    parser.add_argument("--sandbox-parent", help="existing directory below code/.cache/localfs-sandboxes")
    args = parser.parse_args()
    try:
        if args.prepare_and_check != (args.sandbox_parent is not None):
            raise ContractError("LOCALFS_EXPLICIT_SANDBOX_REQUIRED")
        with args.layout.open("rb") as handle:
            raw = handle.read(MAX_CONFIG_BYTES + 1)
        if len(raw) > MAX_CONFIG_BYTES:
            raise ContractError("INPUT_TOO_LARGE")
        layout = loads_json(raw)
        report = (prepare_localfs_sandbox(layout, parent=args.sandbox_parent)
                  if args.prepare_and_check else plan_localfs(layout))
    except ContractError as error:
        result = {"pass": False, "code": error.code, "path": error.path, "keyword": error.keyword,
                  "deployment_ready": False}
        if isinstance(error, LocalFSError) and error.attempt is not None:
            result["attempt"] = error.attempt
        print(json.dumps(result), file=sys.stderr)
        return 1
    except (OSError, UnicodeError, ValueError):
        print('{"pass":false,"code":"LOCALFS_INPUT_UNAVAILABLE","deployment_ready":false}', file=sys.stderr)
        return 2
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
