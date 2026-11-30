#!/bin/sh
# Stop-only rollback of verified owned IDs; never drop data or downgrade schema.
set -eu
SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
exec sh "$SCRIPT_DIR/master-infra.sh" rollback "$@"
