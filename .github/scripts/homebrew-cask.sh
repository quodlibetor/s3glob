#!/usr/bin/env bash
# Print the Homebrew cask that installs a release's Mac app.
#
# Usage: homebrew-cask.sh VERSION SHA256
#   VERSION  the release's, without the `v` of its tag
#   SHA256   the checksum of its s3glob-gui-macos.dmg
set -euo pipefail

fail() {
    echo "::error::$1" >&2
    exit 1
}

[[ $# -eq 2 ]] || fail "usage: homebrew-cask.sh VERSION SHA256"
[[ $1 =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || fail "not the version of a full release: '$1'"
[[ $2 =~ ^[0-9a-f]{64}$ ]] || fail "not a SHA-256 checksum: '$2'"

# `binary` puts the program on the PATH, where `s3glob gui` looks for it.
# `zap` names the search history, which the command line shares, and what macOS
# keeps for the app's bundle identifier (package-macos.sh).
cat << CASK
cask "s3glob-gui" do
  version "$1"
  sha256 "$2"
CASK
cat << 'CASK'

  url "https://github.com/quodlibetor/s3glob/releases/download/v#{version}/s3glob-gui-macos.dmg"
  name "s3glob"
  desc "Explore S3 buckets and download objects with glob patterns"
  homepage "https://github.com/quodlibetor/s3glob"

  depends_on macos: :monterey

  app "s3glob.app"
  binary "#{appdir}/s3glob.app/Contents/MacOS/s3glob-gui"

  zap trash: [
    "~/Library/Application Support/s3glob",
    "~/Library/Preferences/io.github.quodlibetor.s3glob.plist",
    "~/Library/Saved Application State/io.github.quodlibetor.s3glob.savedState",
  ]
end
CASK
