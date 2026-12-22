#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
[[ "$(uname -sm)" == "Linux x86_64" ]]
version=$(awk -F'"' '/^version = /{print $2; exit}' Cargo.toml)
app=thehole
names=(thehole thehole-reality)
aliases=(zurvan thehole-reality)
bundle="$app-v$version-linux-x86_64"
out=${1:-dist}
mkdir -p "$out"
out=$(realpath "$out")
stage=$(mktemp -d)
trap 'rm -rf -- "$stage"' EXIT
mkdir "$stage/$bundle"
for i in "${!names[@]}"; do
    install -m755 "target/release/${aliases[i]}" "$stage/$bundle/${names[i]}"
done
cp target/release/REALITY-NOTICES LICENSE RELEASE.md install.sh "$stage/$bundle/"
git rev-parse HEAD > "$stage/$bundle/REVISION"
echo "$version" > "$stage/$bundle/VERSION"
timestamp=$(git log -1 --format=%ct)
(cd "$stage/$bundle" && sha256sum "${names[@]}" VERSION REVISION LICENSE RELEASE.md install.sh REALITY-NOTICES > SHA256SUMS)
tar --sort=name --mtime="@$timestamp" --owner=0 --group=0 --numeric-owner -C "$stage" -czf "$out/$bundle.tar.gz" "$bundle"
(cd "$out" && sha256sum "$bundle.tar.gz" > SHA256SUMS)
