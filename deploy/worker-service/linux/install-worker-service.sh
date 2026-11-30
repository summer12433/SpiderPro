#!/usr/bin/env bash
# Render a Worker systemd unit and print the controlled commands that would
# install it. DEFAULT MODE IS PLAN: this script never runs systemctl, never
# creates, enables, starts, stops, or removes a service, and never writes
# outside --plan-dir inside the working directory.
#
# Usage:
#   install-worker-service.sh plan \
#     --root /opt/crawler-worker \
#     --binary /opt/crawler-worker/bin/worker-agent \
#     --config /opt/crawler-worker/etc/agent.json \
#     --user crawlerworker --group crawlerworker \
#     [--name crawler-worker] [--stop-timeout 40s] [--uid 45001] [--gid 45001]
#
#   install-worker-service.sh execute ... --i-own-this-host
#
# execute only prints the ordered commands it would run plus the rendered unit,
# and refuses to hide the operator actions it cannot verify. It still performs
# no system change: applying the plan stays an operator decision.

set -euo pipefail

MODE="${1:-plan}"
if [ "$#" -gt 0 ]; then shift; fi

ROOT=""
BINARY=""
CONFIG=""
USER_NAME=""
GROUP_NAME=""
UNIT_NAME="crawler-worker"
DESCRIPTION="Crawler monitoring platform Worker agent"
STOP_TIMEOUT="40s"
UID_PIN=""
GID_PIN=""
CONFIRM=""
PLAN_DIR="plan"

die() {
	echo "WORKER_SERVICE_PLAN_REJECTED: $*" >&2
	exit 2
}

absolute() {
	case "$1" in
	/*) return 0 ;;
	*) return 1 ;;
	esac
}

# Path ownership guard: the unit may only reference a tree the Worker owns, and
# it must never spell that tree with a traversal segment.
inside_root() {
	case "$1" in
	*/../* | */.. | *$'\n'* | *' '* | *$'\t'*) return 1 ;;
	esac
	prefix="${ROOT%/}/"
	[ "${1#"$prefix"}" != "$1" ]
}

# unsafe_path rejects control characters and any .. segment. A file literally
# named "a..b" stays legal because the check is per path component.
unsafe_path() {
	case "$1" in
	*/../* | */.. | *$'\n'* | *$'\t'* | *' '* | *';'* | *'|'* | *'&'* | *'`'* | *'$'* | *'"'* | *"'"* | *'<'* | *'>'*) return 0 ;;
	esac
	return 1
}

seconds_of() {
	case "$1" in
	*s) printf '%s' "${1%s}" ;;
	*) die "stop timeout must be an integer second count ending in s (got $1)" ;;
	esac
}

while [ "$#" -gt 0 ]; do
	case "$1" in
	--root) ROOT="${2:-}"; shift 2 ;;
	--binary) BINARY="${2:-}"; shift 2 ;;
	--config) CONFIG="${2:-}"; shift 2 ;;
	--user) USER_NAME="${2:-}"; shift 2 ;;
	--group) GROUP_NAME="${2:-}"; shift 2 ;;
	--name) UNIT_NAME="${2:-}"; shift 2 ;;
	--description) DESCRIPTION="${2:-}"; shift 2 ;;
	--stop-timeout) STOP_TIMEOUT="${2:-}"; shift 2 ;;
	--uid) UID_PIN="${2:-}"; shift 2 ;;
	--gid) GID_PIN="${2:-}"; shift 2 ;;
	--plan-dir) PLAN_DIR="${2:-}"; shift 2 ;;
	--i-own-this-host) CONFIRM="yes"; shift ;;
	*) die "unknown argument $1" ;;
	esac
done

case "$MODE" in
plan | execute) ;;
*) die "mode must be plan or execute (got $MODE)" ;;
esac

if [ "$MODE" = "execute" ] && [ "$CONFIRM" != "yes" ]; then
	die "execute requires --i-own-this-host: no system service may be touched without an explicit operator decision"
fi

[ -n "$ROOT" ] || die "--root is required"
[ -n "$BINARY" ] || die "--binary is required"
[ -n "$CONFIG" ] || die "--config is required"
[ -n "$USER_NAME" ] || die "--user is required"
[ -n "$GROUP_NAME" ] || die "--group is required"

absolute "$ROOT" || die "--root must be absolute"
absolute "$BINARY" || die "--binary must be absolute"
absolute "$CONFIG" || die "--config must be absolute"

if unsafe_path "$ROOT"; then die "--root is not a safe path"; fi
if unsafe_path "$BINARY"; then die "--binary is not a safe path"; fi
if unsafe_path "$CONFIG"; then die "--config is not a safe path"; fi

case "$ROOT" in
*/. | */..) die "--root must be a clean path" ;;
esac

inside_root "$BINARY" || die "--binary must live under --root"
inside_root "$CONFIG" || die "--config must live under --root"

[ "$USER_NAME" != "root" ] || die "--user must not be root"
[ "$GROUP_NAME" != "root" ] || die "--group must not be root"
[ "$USER_NAME" != "nobody" ] || die "--user must not be nobody"
case "$USER_NAME" in
*[!a-zA-Z0-9._-]*) die "--user has unsupported characters" ;;
esac
case "$GROUP_NAME" in
*[!a-zA-Z0-9._-]*) die "--group has unsupported characters" ;;
esac
case "$UNIT_NAME" in
*[!a-zA-Z0-9._-]*) die "--name has unsupported characters" ;;
"" | -*) die "--name is required" ;;
esac
case "$DESCRIPTION" in
*$'\n'* | *";"* | *"="*) die "--description has unsupported characters" ;;
esac

STOP_SECONDS="$(seconds_of "$STOP_TIMEOUT")"
case "$STOP_SECONDS" in
'' | *[!0-9]*) die "--stop-timeout is not a second count" ;;
esac
[ "$STOP_SECONDS" -ge 5 ] && [ "$STOP_SECONDS" -le 3600 ] || die "--stop-timeout must be between 5s and 3600s"

if [ -n "$UID_PIN" ]; then
	case "$UID_PIN" in
	*[!0-9]*) die "--uid must be numeric" ;;
	esac
	[ "$UID_PIN" -ge 1000 ] && [ "$UID_PIN" -le 65534 ] || die "--uid must be between 1000 and 65534"
fi
if [ -n "$GID_PIN" ]; then
	case "$GID_PIN" in
	*[!0-9]*) die "--gid must be numeric" ;;
	esac
	[ "$GID_PIN" -ge 1 ] && [ "$GID_PIN" -le 65534 ] || die "--gid must be between 1 and 65534"
fi

case "$PLAN_DIR" in
/* | *"/../"* | *".."*) die "--plan-dir must be a relative path inside the working directory" ;;
esac

SCRIPT_DIR="$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)"
TEMPLATE="$SCRIPT_DIR/../templates/crawler-worker.service.template"
[ -f "$TEMPLATE" ] || die "unit template missing at $TEMPLATE"

OUT_DIR="$PLAN_DIR/$UNIT_NAME.service.d"
mkdir -p "$OUT_DIR"
OUT_UNIT="$OUT_DIR/$UNIT_NAME.service"

sed -e "s|__DESCRIPTION__|$DESCRIPTION|g" \
	-e "s|__ROOT__|$ROOT|g" \
	-e "s|__BINARY__|$BINARY|g" \
	-e "s|__CONFIG__|$CONFIG|g" \
	-e "s|__TIMEOUT_START_SEC__|${STOP_SECONDS}s|g" \
	-e "s|__TIMEOUT_STOP_SEC__|${STOP_SECONDS}s|g" \
	-e "s|^User=.*|User=$USER_NAME|" \
	-e "s|^Group=.*|Group=$GROUP_NAME|" \
	-e '/^[[:space:]]*#/d' \
	-e '/^$/d' \
	"$TEMPLATE" >"$OUT_UNIT"

if [ -n "$UID_PIN" ]; then
	sed -e "s|^User=.*|User=$UID_PIN|" "$OUT_UNIT" >"$OUT_UNIT.tmp" && mv -f "$OUT_UNIT.tmp" "$OUT_UNIT"
fi
if [ -n "$GID_PIN" ]; then
	sed -e "s|^Group=.*|Group=$GID_PIN|" "$OUT_UNIT" >"$OUT_UNIT.tmp" && mv -f "$OUT_UNIT.tmp" "$OUT_UNIT"
fi

for leftover in '__DESCRIPTION__' '__ROOT__' '__BINARY__' '__CONFIG__' '__USER__' '__GROUP__' '__TIMEOUT_START_SEC__' '__TIMEOUT_STOP_SEC__'; do
	if grep -q "$leftover" "$OUT_UNIT"; then
		rm -f "$OUT_UNIT"
		die "unresolved placeholder $leftover in rendered unit"
	fi
done

PLAN_FILE="$PLAN_DIR/$UNIT_NAME.plan.txt"
{
	echo "# Worker service plan for $UNIT_NAME.service"
	echo "# mode=$MODE"
	echo "# This plan performs NO system change. Applying it is an operator decision."
	echo "# The Worker process itself never registers, modifies, or removes a service."
	echo
	echo "1. install the rendered unit as an owned file:"
	echo "   install -D -m 0644 $OUT_UNIT /etc/systemd/system/$UNIT_NAME.service"
	echo "2. reload only systemd's own unit view:"
	echo "   systemctl daemon-reload"
	echo "3. start or enable ONLY on explicit operator request:"
	echo "   systemctl start $UNIT_NAME.service"
	echo "   systemctl enable $UNIT_NAME.service"
	echo "4. verify the lifecycle contract:"
	echo "   systemctl show $UNIT_NAME.service -p ActiveState,SubState,MainPID,User,Group"
	echo "   systemctl stop $UNIT_NAME.service   # SIGTERM -> STOP_PENDING -> bounded wait -> STOPPED"
	echo
	echo "# rollback (operator action, never automatic):"
	echo "   systemctl disable --now $UNIT_NAME.service"
	echo "   rm -f /etc/systemd/system/$UNIT_NAME.service && systemctl daemon-reload"
} >"$PLAN_FILE"

cat "$PLAN_FILE"
echo
echo "# rendered unit: $OUT_UNIT"
if [ "$MODE" = "plan" ]; then
	echo "WORKER_SERVICE_PLAN_READY: actions_executed=false services_touched=none"
	exit 0
fi

echo "WORKER_SERVICE_EXECUTE_STAGED: actions_executed=false services_touched=none"
echo "# execute mode still performs no system change; the operator applies the numbered steps above."
