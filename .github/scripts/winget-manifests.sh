#!/usr/bin/env bash
# Write the winget manifests of a release's two installers for Windows, for the
# first version of each package. The release makes the later ones from what winget
# has then (winget.yml).
#
# Usage: winget-manifests.sh VERSION OUT [MSIS]
#   VERSION  the release's, without the `v` of its tag
#   OUT      a directory that doesn't exist: it gets one for each package
#   MSIS     a directory with the two installers, to try this without a release
set -euo pipefail

fail() {
    echo "::error::$1" >&2
    exit 1
}

[[ $# -eq 2 || $# -eq 3 ]] || fail "usage: winget-manifests.sh VERSION OUT [MSIS]"
version=$1
out=$2
msis=${3-}
[[ $version =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || fail "not the version of a full release: '$version'"
[[ ! -e $out ]] || fail "$out exists already"

repository=https://github.com/quodlibetor/s3glob
schema=1.28.0
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
komac=$("$(dirname "$0")/fetch-komac.sh" "$work/komac")

# The value of a key in what komac read from the installer.
read_msi() {
    local value
    value=$(sed -n "s/^[- ]*$1: //p" "$work/msi.yaml" | sort -u)
    [[ -n $value && $value != *$'\n'* ]] || fail "the installer has not one $1: '$value'"
    printf '%s\n' "$value"
}

# manifest PACKAGE TYPE FILE: the lines of stdin, between what every manifest has.
manifest() {
    {
        echo "# yaml-language-server: \$schema=https://aka.ms/winget-manifest.$2.$schema.schema.json"
        echo
        echo "PackageIdentifier: $1"
        echo "PackageVersion: $version"
        cat
        echo "ManifestType: $2"
        echo "ManifestVersion: $schema"
    } > "$3"
}

# package PROGRAM SHORT_DESCRIPTION DESCRIPTION
package() {
    local program=$1 id=quodlibetor.$1 file=$1-x86_64-pc-windows-msvc.msi
    local url=$repository/releases/download/v$version/$file
    local msi=$work/$file dir=$out/quodlibetor.$1
    if [[ -n $msis ]]; then
        msi=$msis/$file
    else
        curl --proto '=https' --tlsv1.2 -fsSL --retry 3 -o "$msi" "$url" || fail "can't download $url"
    fi
    "$komac" analyse "$msi" > "$work/msi.yaml"

    # winget finds an installed package by its name, publisher and codes, so they
    # are the installer's own. Read here, not in the text below, where a failure
    # wouldn't stop the script.
    local name publisher installed type scope product_code upgrade_code architecture sha256
    name=$(read_msi DisplayName)
    publisher=$(read_msi Publisher)
    installed=$(read_msi DisplayVersion)
    type=$(read_msi InstallerType)
    scope=$(read_msi Scope)
    product_code=$(read_msi ProductCode)
    upgrade_code=$(read_msi UpgradeCode)
    architecture=$(read_msi Architecture)
    sha256=$(read_msi InstallerSha256)
    [[ $installed == "$version" ]] || fail "$file installs $installed, not $version"

    mkdir -p "$dir"
    manifest "$id" version "$dir/$id.yaml" << YAML
DefaultLocale: en-US
YAML
    manifest "$id" installer "$dir/$id.installer.yaml" << YAML
InstallerType: $type
Scope: $scope
Commands:
- $program
ProductCode: $product_code
AppsAndFeaturesEntries:
- UpgradeCode: $upgrade_code
Installers:
- Architecture: $architecture
  InstallerUrl: $url
  InstallerSha256: $sha256
YAML
    manifest "$id" defaultLocale "$dir/$id.locale.en-US.yaml" << YAML
PackageLocale: en-US
Publisher: $publisher
PublisherUrl: https://github.com/quodlibetor
PublisherSupportUrl: $repository/issues
PackageName: $name
PackageUrl: $repository
License: MIT OR Apache-2.0
LicenseUrl: $repository#copying
ShortDescription: $2
Description: $3
Moniker: $program
Tags:
- aws
- glob
- s3
ReleaseNotesUrl: $repository/releases/tag/v$version
InstallationNotes: The installer adds $program to the PATH of the whole system. Terminals that are open already don't see it.
YAML
    echo "$dir"
}

package s3glob \
    "List and download S3 objects with glob patterns" \
    "The command line of s3glob, which lists and downloads the objects of an S3 bucket that match a glob pattern, and explores a bucket in the terminal. The desktop app is the package quodlibetor.s3glob-gui."
package s3glob-gui \
    "Explore S3 buckets and download objects with glob patterns" \
    "The desktop app of s3glob, which explores an S3 bucket in a window, and downloads the objects that match a glob pattern. The command line is the package quodlibetor.s3glob."
