#!/bin/sh
# Restores to an isolated new DB/tree only. Does not switch the active DB or resume.
set -eu
SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
exec sh "$SCRIPT_DIR/master-infra.sh" restore "$@"
