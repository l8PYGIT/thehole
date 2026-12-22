#!/usr/bin/env bash
set -euo pipefail
umask 022
cd -- "$(dirname -- "$0")"
app=thehole
names=(thehole thehole-reality)
aliases=(zurvan)
[[ -f SHA256SUMS && -f VERSION ]] || { echo "Run install.sh from the extracted release archive" >&2; exit 1; }
sha256sum --strict -c SHA256SUMS
version=$(<VERSION)
[[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[a-z0-9.]+)?$ ]]
dir="${PREFIX:-$HOME/.local/opt}/$app"
mkdir -p -- "$dir"
stage=$(mktemp -d "$dir/.stage.XXXXXX")
trap 'rm -rf -- "$stage"' EXIT
mkdir "$stage/bin"
for i in "${!names[@]}"; do
    install -m755 "${names[i]}" "$stage/bin/${names[i]}"
    if [[ "$i" == 0 ]]; then ln -s "${names[i]}" "$stage/bin/${aliases[i]}"; fi
done
install -m644 VERSION REVISION RELEASE.md REALITY-NOTICES LICENSE "$stage/bin/"
if [[ -d "$dir/$version" ]]; then
    diff -qr "$stage/bin" "$dir/$version"
else
    mv -T "$stage/bin" "$dir/$version"
fi
ln -s "$version" "$stage/current"
mv -Tf "$stage/current" "$dir/current"
printf 'Installed %s in %s/current\n' "$version" "$dir"
