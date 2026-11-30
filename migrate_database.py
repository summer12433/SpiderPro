"""Offline Python migration plan only: no DSN, connection or apply command."""
from __future__ import annotations

import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))
from crawler_storage.migrations import MigrationError, load_migrations, migration_plan


def main() -> int:
    # Avoid argparse echoing a user-supplied DSN/unknown option value on errors.
    if sys.argv[1:] != ["--plan"]:
        print('{"code":"PLAN_ONLY_ARGUMENT_REQUIRED"}', file=sys.stderr)
        return 2
    try:
        result = migration_plan(load_migrations())
    except MigrationError as error:
        print(json.dumps({"code": error.code, "sqlstate": error.sqlstate}), file=sys.stderr)
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
