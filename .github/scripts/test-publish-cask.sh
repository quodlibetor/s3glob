#!/usr/bin/env bash
# Test publish-cask.sh against taps in a temporary directory. Needs no network.
set -euo pipefail

publish=$(cd "$(dirname "$0")" && pwd)/publish-cask.sh
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export GIT_CONFIG_GLOBAL=$work/gitconfig GIT_CONFIG_NOSYSTEM=1
git config --global user.name test
git config --global user.email test@example.invalid
git config --global init.defaultBranch main

git init --quiet --bare "$work/tap.git"
git clone --quiet "$work/tap.git" "$work/other" 2> /dev/null
other_project_pushes() {
    git -C "$work/other" pull --quiet 2> /dev/null || true # empty at first
    echo "$1" > "$work/other/$1.rb"
    git -C "$work/other" add .
    git -C "$work/other" commit --quiet -m "$1"
    git -C "$work/other" push --quiet origin main
}
checkout() {
    rm -rf "$work/tap"
    git clone --quiet --depth 1 "file://$work/tap.git" "$work/tap"
}
# What the tap's commits say, the newest first.
expect() {
    local log
    log=$(git -C "$work/tap.git" log --format=%s main | paste -sd '|' -)
    [[ $log == "$2" ]] || { echo "FAILED: $1: expected '$2', got '$log'"; exit 1; }
    echo "ok: $1"
}
echo image > "$work/image"

other_project_pushes one
checkout
"$publish" 0.9.0 "$work/image" "$work/tap"
expect "a first cask is published" "s3glob-gui 0.9.0|one"

checkout
"$publish" 0.9.0 "$work/image" "$work/tap"
expect "a second run changes nothing" "s3glob-gui 0.9.0|one"

checkout
other_project_pushes two
"$publish" 0.10.0 "$work/image" "$work/tap"
expect "a push in between is kept" "s3glob-gui 0.10.0|two|s3glob-gui 0.9.0|one"

checkout
"$publish" 0.9.0 "$work/image" "$work/tap"
expect "an older release leaves the newer cask" "s3glob-gui 0.10.0|two|s3glob-gui 0.9.0|one"

checkout
if "$publish" 0.11.0 "$work/missing" "$work/tap" 2> /dev/null; then
    echo "FAILED: a missing image was published"
    exit 1
fi
expect "a missing image publishes nothing" "s3glob-gui 0.10.0|two|s3glob-gui 0.9.0|one"

checkout
git -C "$work/tap" remote set-url origin "file://$work/gone.git"
if "$publish" 0.11.0 "$work/image" "$work/tap" > "$work/said" 2>&1; then
    echo "FAILED: a push that can't work succeeded"
    exit 1
fi
grep -q 'could not push the cask' "$work/said" || { cat "$work/said"; exit 1; }
echo "ok: every try is made before it gives up"
