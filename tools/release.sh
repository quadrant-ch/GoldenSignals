#!/usr/bin/env bash
set -euo pipefail
[[ $(uname -sm) == "Linux x86_64" ]]
cd build
name=goldensignals-linux-amd64
stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
mkdir -p "$stage/$name"/{bin,lib,data,examples,notices}
dest=$stage/$name
cp gs-native "$dest/bin/gs"
cp ../examples/config.json "$dest/examples/"
cp ../LICENSE ../README.md ../deploy/Caddyfile ../docs/operations.md "$dest/"
cp "$GS_CA_BUNDLE" "$dest/ca.pem"
ldd gs-native | awk '$2 == "=>" && $3 ~ /^\// {print $3} $1 ~ /^\// && $2 != "=>" {print $1}' |
while read -r lib; do
    cp -L "$lib" "$dest/lib/"
    # The Ubuntu release builder ships each runtime package's notices.
    if [[ ${GS_USE_NIX:-1} == 0 ]] && command -v dpkg-query >/dev/null; then
        path=$(readlink -f "$lib")
        package=$(dpkg-query -S "$path" 2>/dev/null || dpkg-query -S "${path#/usr}" 2>/dev/null || dpkg-query -S "$lib")
        package=${package%%:*}
        cp -L "/usr/share/doc/$package/copyright" "$dest/notices/$package"
    fi
done
cat >"$dest/gs" <<'LAUNCH'
#!/bin/sh
set -eu
root=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
export SSL_CERT_FILE="${SSL_CERT_FILE:-$root/ca.pem}"
exec "$root/lib/ld-linux-x86-64.so.2" --inhibit-rpath '' --library-path "$root/lib" "$root/bin/gs" "$@"
LAUNCH
chmod 755 "$dest/gs"
"$dest/gs" check-config
tar --sort=name --mtime=@0 --numeric-owner --owner=0 --group=0 --mode='u+rwX,go+rX,go-w' -C "$stage" -cf - "$name" | gzip -n -4 >"$name.tar.gz"
sha256sum "$name.tar.gz" >"$name.tar.gz.sha256"
rm -rf dist
mv "$dest" dist
