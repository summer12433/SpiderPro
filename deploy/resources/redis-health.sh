#!/bin/sh
# Never put a password into argv or print the authentication response.
set -eu
REDISCLI_AUTH="$(cat /run/secrets/redis_health_password 2>/dev/null)" || exit 1
[ -n "$REDISCLI_AUTH" ] || exit 1
export REDISCLI_AUTH
reply="$(redis-cli --user health --no-auth-warning -h 127.0.0.1 -p 6379 ping 2>/dev/null)" || exit 1
[ "$reply" = "PONG" ]
