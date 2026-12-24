#!/usr/bin/env bash
# Write the THIRD-PARTY-LICENSES.txt of each program, which goes in every download:
# see RELEASING.md. Fails for a dependency whose licence isn't in about.toml.
#
# Usage: generate.sh [--check]
#
# With --check it writes nothing, and fails if a file is out of date. It needs jq,
# and cargo-about in the version of mise.toml: `mise run licences` has it.
set -euo pipefail

fail() {
    echo "::error::$1" >&2
    exit 1
}

check=
case "$*" in
    '') ;;
    --check) check=1 ;;
    *) fail "usage: generate.sh [--check]" ;;
esac

here=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# What is written twice. A system that only dist knew would leave out its packages.
targets() { awk '/^targets = \[/ { on = 1 } on; on && /\]/ { exit }' "$1" | grep -o '"[^"]*"' | sort; }
if [[ $(targets "$here/about.toml") != "$(targets "$here/../dist-workspace.toml")" ]]; then
    fail "the targets in licences/about.toml are not those in dist-workspace.toml"
fi
runtime=$(sed -n 's|^runtime_url=.*/download/\([^/]*\)/.*|\1|p' "$here/../.github/scripts/package-linux.sh")
if [[ -z $runtime ]] || ! grep -qF "version $runtime of" "$here/notes/s3glob-gui.txt"; then
    fail "licences/notes/s3glob-gui.txt is not about the AppImage runtime of package-linux.sh, '$runtime'"
fi

report() { # PROGRAM MANIFEST NOTES [CARGO-ABOUT'S OPTIONS]
    local program=$1 manifest=$2 notes=$3 file=$here/$1/THIRD-PARTY-LICENSES.txt
    local name directory own unread=
    shift 3
    if ! cargo-about generate --config "$here/about.toml" --manifest-path "$here/../$manifest" \
        --locked --fail --format json --output-file "$work/$program.json" "$@" 2> "$work/log"; then
        cat "$work/log" >&2
        fail "$program has a dependency whose licence is not approved, or not clear: see above and licences/about.toml"
    fi
    # A clarification whose checksum doesn't fit is left out with only a warning,
    # even with --fail.
    if grep WARN "$work/log" >&2; then
        fail "cargo-about left something out of $program: see above and licences/about.toml"
    fi

    # cargo-about falls back on a licence's standard text without a word, which
    # loses the copyright notice. Apache's and Mozilla's texts have none to lose.
    jq -r '.licenses[] | select(.source_path == null and (.id | IN("Apache-2.0", "MPL-2.0") | not))
        | .used_by[].crate | [.name, (.manifest_path | rtrimstr("/Cargo.toml"))] | @tsv' \
        "$work/$program.json" > "$work/standard"
    while IFS=$'\t' read -r name directory; do
        own=$(find "$directory" -maxdepth 1 -type f \( -iname 'licen[sc]e*' -o -iname 'copying*' \))
        [[ -z $own ]] || unread+=" $name"
    done < "$work/standard"
    [[ -z $unread ]] || fail "cargo-about can't read the licence files of$unread: clarify them in licences/about.toml"

    jq -r --arg program "$program" --rawfile notes "$notes" -f "$here/report.jq" \
        "$work/$program.json" > "$work/$program.txt"
    # The licence of what notes/s3glob-gui.txt names under it: long, so not up there.
    if [[ $program == s3glob-gui ]]; then
        { printf '\n%s\nLGPL-2.1\n\n' "$(printf '=%.0s' {1..80})"; cat "$here/notes/lgpl-2.1.txt"; } >> "$work/$program.txt"
    fi
    if [[ -z $check ]]; then
        mkdir -p "$(dirname "$file")"
        cp "$work/$program.txt" "$file"
    elif ! diff -u "$file" "$work/$program.txt"; then
        fail "$program/THIRD-PARTY-LICENSES.txt is out of date: run \`mise run licences\`"
    fi
}

cat "$here"/notes/{rust,musl}.txt > "$work/s3glob-notes.txt"
report s3glob Cargo.toml "$work/s3glob-notes.txt"
cat "$here"/notes/{rust,s3glob-gui}.txt > "$work/s3glob-gui-notes.txt"
# With the feature that only the AppImage's build turns on.
report s3glob-gui crates/s3glob-gui/Cargo.toml "$work/s3glob-gui-notes.txt" --features x11
