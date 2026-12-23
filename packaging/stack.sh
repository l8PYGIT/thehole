#!/bin/sh
set -eu
umask 077
token=${DIDVAN_ZURVAN_TOKEN:?required}
case "$token" in
    *[!0-9a-fA-F]*) echo "Expected a hex core token" >&2; exit 1 ;;
esac
[ "${#token}" -eq 64 ] || { echo "Expected a 64-digit core token" >&2; exit 1; }
unset DIDVAN_ZURVAN_TOKEN
config=$(mktemp "${TMPDIR:-/tmp}/thehole.XXXXXXXX.toml")
cat > "$config" <<TOML
[api]
secret = "$token"
rest_listen = "0.0.0.0:9090"
require_ledger = true
[[outbounds]]
tag = "direct"
type = "direct"
[route]
final = "direct"
TOML
exec zurvan run -c "$config"
