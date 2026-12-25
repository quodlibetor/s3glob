#!/usr/bin/env bash
# Put a built s3glob-gui in an app and the app in a disk image. Runs on macOS.
#
# Usage: package-macos.sh PROGRAM VERSION IMAGE
#
# With SIGN=1 the image is signed, notarized and stapled, so that it opens with
# no warning. That needs these, all of them (RELEASING.md):
#   APPLE_CERTIFICATE           the .p12 file, in base64
#   APPLE_CERTIFICATE_PASSWORD  its password
#   APPLE_API_KEY               the text of the .p8 file
#   APPLE_API_KEY_ID, APPLE_API_ISSUER
# Without SIGN the app has only an ad-hoc signature, which Apple's processors
# need to run it at all: macOS warns, and the user has to allow it by hand.
set -euo pipefail

fail() {
    echo "::error::$1" >&2
    exit 1
}

[[ $# -eq 3 ]] || fail "usage: package-macos.sh PROGRAM VERSION IMAGE"
program=$1
version=$2
image=$3
sign=${SIGN:-}

if [[ -n $sign ]]; then
    for name in APPLE_CERTIFICATE APPLE_CERTIFICATE_PASSWORD APPLE_API_KEY APPLE_API_KEY_ID APPLE_API_ISSUER; do
        [[ -n "${!name:-}" ]] || fail "signing is on, but the secret $name is not set"
    done
fi

work=$(mktemp -d)
keychain=$work/signing.keychain-db
cleanup() {
    [[ ! -e $keychain ]] || security delete-keychain "$keychain" || true
    rm -rf "$work"
}
trap cleanup EXIT

app=$work/image/s3glob.app
mkdir -p "$app/Contents/MacOS" "$app/Contents/Resources"
cp "$program" "$app/Contents/MacOS/s3glob-gui"
repo=$(cd "$(dirname "$0")/../.." && pwd)
cp "$repo/crates/s3glob-gui/icon/s3glob.icns" "$app/Contents/Resources/s3glob.icns"
cp "$repo/licences/s3glob-gui/THIRD-PARTY-LICENSES.txt" "$app/Contents/Resources/THIRD-PARTY-LICENSES.txt"
chmod 755 "$app/Contents/MacOS/s3glob-gui"
# Apple wants numbers only here, so a prerelease's suffix goes. The oldest macOS
# is the one that package-macos.yml builds for.
numbers=${version%%[-+]*}
cat > "$app/Contents/Info.plist" <<PLIST
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>CFBundleDevelopmentRegion</key><string>en</string>
  <key>CFBundleExecutable</key><string>s3glob-gui</string>
  <key>CFBundleIconFile</key><string>s3glob</string>
  <key>CFBundleIdentifier</key><string>io.github.quodlibetor.s3glob</string>
  <key>CFBundleInfoDictionaryVersion</key><string>6.0</string>
  <key>CFBundleName</key><string>s3glob</string>
  <key>CFBundlePackageType</key><string>APPL</string>
  <key>CFBundleShortVersionString</key><string>$numbers</string>
  <key>CFBundleVersion</key><string>$numbers</string>
  <key>LSApplicationCategoryType</key><string>public.app-category.developer-tools</string>
  <key>LSMinimumSystemVersion</key><string>12.0</string>
  <key>NSHighResolutionCapable</key><true/>
</dict>
</plist>
PLIST

if [[ -n $sign ]]; then
    password=$(uuidgen)
    (
        umask 077
        printf '%s' "$APPLE_CERTIFICATE" | base64 --decode > "$work/certificate.p12" &&
            printf '%s\n' "$APPLE_API_KEY" > "$work/key.p8"
    ) || fail "APPLE_CERTIFICATE is not valid base64"
    security create-keychain -p "$password" "$keychain"
    security set-keychain-settings -lut 3600 "$keychain"
    security unlock-keychain -p "$password" "$keychain"
    security import "$work/certificate.p12" -k "$keychain" -f pkcs12 \
        -P "$APPLE_CERTIFICATE_PASSWORD" -T /usr/bin/codesign
    # Or codesign asks for the password in a window that nobody sees.
    security set-key-partition-list -S apple-tool:,apple:,codesign: -s -k "$password" "$keychain" > /dev/null
    # codesign looks for the chain up to Apple's root in the search list.
    # shellcheck disable=SC2046 # one word for each keychain
    security list-keychains -d user -s "$keychain" $(security list-keychains -d user | tr -d '"')
    identity=$(security find-identity -v -p codesigning "$keychain" |
        awk '/"Developer ID Application: / { print $2; exit }')
    [[ -n $identity ]] || fail "the certificate is not a valid \"Developer ID Application\" one"
    # Notarization needs the hardened runtime and Apple's time.
    codesign --force --timestamp --options runtime --keychain "$keychain" --sign "$identity" "$app"
else
    codesign --force --sign - "$app"
fi
codesign --verify --deep --strict --verbose=2 "$app"

ln -s /Applications "$work/image/Applications"
mkdir -p "$(dirname "$image")"
# On GitHub's machines it sometimes finds its own new volume busy.
for try in 1 2 3; do
    if hdiutil create -volname s3glob -srcfolder "$work/image" -ov -format UDZO "$image"; then
        break
    fi
    [[ $try -lt 3 ]] || fail "hdiutil could not make the image"
    sleep 5
done

if [[ -n $sign ]]; then
    codesign --force --timestamp --keychain "$keychain" --sign "$identity" "$image"
    notary=(--key "$work/key.p8" --key-id "$APPLE_API_KEY_ID" --issuer "$APPLE_API_ISSUER")
    answer=$work/answer.json
    # Not `submit --wait`: a wait that ends too early may not say which id to
    # ask for later. What each call says is shown even when it fails.
    xcrun notarytool submit "$image" "${notary[@]}" --output-format json > "$answer" || {
        cat "$answer"
        fail "Apple did not take the image: check APPLE_API_KEY, APPLE_API_KEY_ID and APPLE_API_ISSUER"
    }
    cat "$answer"
    id=$(plutil -extract id raw -o - "$answer")
    # The status in the answer decides: what the exit status means isn't documented.
    xcrun notarytool wait "$id" "${notary[@]}" --timeout 30m --output-format json > "$answer" || true
    cat "$answer"
    status=$(plutil -extract status raw -o - "$answer") || status='no answer in 30 minutes'
    if [[ $status != Accepted ]]; then
        xcrun notarytool log "$id" "${notary[@]}" || true
        fail "Apple's answer to the notarization $id: $status"
    fi
    xcrun stapler staple "$image"
    # What a user's Mac asks when the image is opened.
    spctl --assess --type open --context context:primary-signature --verbose=2 "$image"
fi
(cd "$(dirname "$image")" && shasum -a 256 "$(basename "$image")" > "$(basename "$image").sha256")
if [[ -n $sign ]]; then
    echo "Made $image, signed and notarized."
else
    echo "Made $image, not signed."
fi
