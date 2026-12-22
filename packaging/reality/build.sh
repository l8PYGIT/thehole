#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
out=../../target/release
mkdir -p "$out"
export CGO_ENABLED=0
go mod verify
go build -trimpath -buildvcs=false -mod=readonly -o "$out/thehole-reality" .
go list -mod=readonly -deps -f '{{with .Module}}{{if not .Main}}{{.Path}} {{.Version}} {{.Dir}}{{end}}{{end}}' . |
  sort -u | while read -r name version dir; do
    printf '\n%s %s\n\n' "$name" "$version"
    cat "$dir"/LICENSE*
  done > "$out/REALITY-NOTICES"
test -s "$out/REALITY-NOTICES"
