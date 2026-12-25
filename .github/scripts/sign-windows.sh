#!/usr/bin/env bash
# Make the `dist build` that follows, in this checkout, sign what it builds for
# Windows with Azure Artifact Signing. The release workflow runs it, logged in to
# Azure, while SIGN_RELEASES asks for it (RELEASING.md).
#
# The settings are not in dist-workspace.toml for good because dist would then
# always sign, and a release would fail whenever it couldn't.
#
# Usage: sign-windows.sh ENDPOINT ACCOUNT PROFILE
# With SIGN_DRY_RUN set it only changes dist-workspace.toml.
set -euo pipefail

config=dist-workspace.toml

fail() {
    echo "::error::$1"
    exit 1
}

[[ $# -eq 3 ]] || fail "usage: sign-windows.sh ENDPOINT ACCOUNT PROFILE"
[[ $1 =~ ^https://[A-Za-z0-9.-]+/?$ ]] || fail "AZURE_SIGNING_ENDPOINT is not an https address: '$1'"
[[ $2 =~ ^[A-Za-z0-9-]+$ ]] || fail "AZURE_SIGNING_ACCOUNT is not an account's name: '$2'"
[[ $3 =~ ^[A-Za-z0-9-]+$ ]] || fail "AZURE_SIGNING_PROFILE is not a certificate profile's name: '$3'"
[[ $(grep -c '^\[dist\]' "$config") -eq 1 ]] || fail "$config doesn't have one [dist] table"

# dist compares release.yml with what its settings would generate, and stops at a
# difference. The committed pair was compared when the release was planned.
[[ $(grep -c '^allow-dirty = \["msi"\]' "$config") -eq 1 ]] || fail "$config doesn't have the line allow-dirty = [\"msi\"]"
changed=$(sed 's/^allow-dirty = .*/allow-dirty = ["ci", "msi"]/' "$config")
cat > "$config" <<TOML
$changed

[dist.azure-windows-sign]
endpoint = "$1"
account-name = "$2"
certificate-profile-name = "$3"
TOML

if [[ -z "${SIGN_DRY_RUN:-}" ]]; then
    # shellcheck disable=SC2016 # PowerShell's variable, not ours
    pwsh -NoProfile -Command '$ErrorActionPreference = "Stop"; Install-Module -Name ArtifactSigning -Force -Repository PSGallery'
    # GitHub's proof of who we are lasts for minutes, which a build can outlast.
    # The token Azure gives for it lasts longer, so get that before the build.
    az account get-access-token --resource https://codesigning.azure.net --output none
fi
echo "Programs and installers for Windows will be signed with the profile $3."
