#!/usr/bin/env bash
# Commit the cask of a release to a checkout of the Homebrew tap, and push it.
# Changes nothing if the tap has that cask, or a newer one, already.
#
# Usage: publish-cask.sh VERSION IMAGE TAP
#   IMAGE  the release's s3glob-gui-macos.dmg
#   TAP    the checkout, which can push
set -euo pipefail

fail() {
    echo "::error::$1" >&2
    exit 1
}

[[ $# -eq 3 ]] || fail "usage: publish-cask.sh VERSION IMAGE TAP"
version=$1
image=$2
tap=$3

sha256=$(shasum -a 256 < "$image" | cut -d ' ' -f 1)
cask=$("$(dirname "$0")/homebrew-cask.sh" "$version" "$sha256")

file=$tap/Casks/s3glob-gui.rb
mkdir -p "$tap/Casks"
# An old release's job can be run again: Homebrew would "upgrade" to its version.
if [[ -f $file ]]; then
    there=$(sed -n 's/^  version "\(.*\)"$/\1/p' "$file")
    [[ -n $there ]] || fail "no version in the tap's cask"
    if [[ $(printf '%s\n' "$there" "$version" | sort -V | tail -n 1) != "$version" ]]; then
        echo "The tap has the cask of $there, which is newer than $version."
        exit 0
    fi
fi
printf '%s\n' "$cask" > "$file"
git -C "$tap" add Casks/s3glob-gui.rb
if git -C "$tap" diff --cached --quiet; then
    echo "The tap has the cask of $version already."
    exit 0
fi
git -C "$tap" commit --quiet -m "s3glob-gui $version"

# Releases of other projects push to the same tap, perhaps at this moment.
for try in 1 2 3 4 5; do
    if git -C "$tap" push --quiet; then
        echo "Published the cask of $version."
        exit 0
    fi
    sleep "$try"
    git -C "$tap" pull --quiet --rebase ||
        git -C "$tap" rebase --abort || true # the pull may not have begun one
done
fail "could not push the cask to the tap"
