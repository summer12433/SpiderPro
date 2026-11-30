#!/bin/sh
# Local Linux entrypoint only. No SSH, service registration or implicit execution.
set -eu
SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
CODE_DIR=$(CDPATH= cd -- "$SCRIPT_DIR/../.." && pwd)
exec "${CRAWLER_PYTHON:-python3}" "$CODE_DIR/master_infra.py" "$@"
