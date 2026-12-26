#!/usr/bin/env bash
# Download komac, the program that reads the installers for winget and submits
# their manifests, and print where it is. The checksum matters: komac gets a
# token that can write to every public repository of its account.
#
# Usage: fetch-komac.sh DIR
#
# For a newer one take the version and the checksum from
# https://github.com/russellbanks/Komac/releases. It is built for Linux on x86_64.
set -euo pipefail

version=2.17.2
sha256=b03b020eec98acfb0b53e284a6e21815b884be33de6785b97e7a120f0e748966

fail() {
    echo "::error::$1" >&2
    exit 1
}

[[ $# -eq 1 ]] || fail "usage: fetch-komac.sh DIR"
[[ $(uname -sm) == "Linux x86_64" ]] || fail "this needs Linux on x86_64, not $(uname -sm)"

mkdir -p "$1"
archive=$1/komac.tar.gz
curl --proto '=https' --tlsv1.2 -fsSL --retry 3 -o "$archive" \
    "https://github.com/russellbanks/Komac/releases/download/v$version/komac-$version-x86_64-unknown-linux-gnu.tar.gz"
echo "$sha256  $archive" | sha256sum --check --quiet >&2 || fail "komac $version has another checksum"
tar -xzf "$archive" -C "$1" komac
echo "$1/komac"
