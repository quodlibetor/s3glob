#!/usr/bin/env bash
# Put a built s3glob-gui in an AppImage: one file that runs on any desktop that
# is new enough. Runs on Linux, on an x86_64 machine.
#
# Usage: package-linux.sh PROGRAM VERSION IMAGE
#
# PROGRAM is built with the feature `x11`, and linked to look in ../lib, beside
# where it is, as package-linux.yml does. Building it on an old system is what
# makes the image run on old ones.
#
# For another processor, add its two checksums below, its name in `loader`, and a
# job on a machine of its kind.
set -euo pipefail

# Both by version and checksum. The runtime is the start of the image: it mounts
# the rest, and needs only `fusermount3` or `fusermount` for that. Its version and
# licence are in licences/notes/s3glob-gui.txt too.
tool_url=https://github.com/AppImage/appimagetool/releases/download/1.9.1/appimagetool-x86_64.AppImage
tool_sha256=ed4ce84f0d9caff66f50bcca6ff6f35aae54ce8135408b3fa33abfc3cb384eb0
runtime_url=https://github.com/AppImage/type2-runtime/releases/download/20251108/runtime-x86_64
runtime_sha256=2fca8b443c92510f1483a883f60061ad09b46b978b2631c807cd873a47ec260d
loader=ld-linux-x86-64.so.2

# The oldest glibc that the image runs with, the build machine's: Ubuntu 22.04,
# Debian 12, Fedora 36.
glibc=2.35

# In the image, for a system that lacks one of them, as many lack libxkbcommon-x11.
# That one reads libxkbcommon's private data, so the two have to be of one version:
# the program gets all of these from the system or all from the image. The system's
# are better: an old libxkbcommon can't read all of a new system's file of dead keys.
bundled=(libxkbcommon.so.0 libxkbcommon-x11.so.0 libxcb-xkb.so.1)
# From the system, which has them wherever a window can open: glibc and gcc's
# runtime, which must be as new as the graphics driver wants, and libxcb, which
# the driver uses too.
# The program itself opens libwayland-client, and libvulkan or libEGL, when it
# runs. They belong to the system's compositor and driver, so no copy is right.
# Fonts need no library: the program reads the system's font files itself.
system=("$loader" libc.so.6 libm.so.6 libgcc_s.so.1 libxcb.so.1)

fail() {
    echo "::error::$1" >&2
    exit 1
}

[[ $# -eq 3 ]] || fail "usage: package-linux.sh PROGRAM VERSION IMAGE"
program=$1
version=$2
image=$3
[[ $(uname -m) == x86_64 ]] || fail "this makes an image for x86_64 only, and runs there"
repo=$(cd "$(dirname "$0")/../.." && pwd)

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

fetch() { # URL SHA256 FILE
    curl --proto '=https' --tlsv1.2 --retry 3 -fsSL -o "$3" "$1"
    echo "$2  $3" | sha256sum --check --quiet || fail "$1 is not the file it was"
}
fetch "$tool_url" "$tool_sha256" "$work/appimagetool"
fetch "$runtime_url" "$runtime_sha256" "$work/runtime"
chmod +x "$work/appimagetool"

app=$work/s3glob.AppDir
# Twice, which takes no more room: squashfs stores equal files once. The program
# looks in ../lib, which only the second one has. So nothing has to be put in
# LD_LIBRARY_PATH, which the programs that s3glob starts would inherit.
install -Dm755 "$program" "$app/usr/bin/s3glob-gui"
install -Dm755 "$program" "$app/fallback/bin/s3glob-gui"
cat > "$work/AppRun" <<'APPRUN'
#!/bin/sh
here=$(dirname "$(readlink -f "$0")")
program=$here/usr/bin/s3glob-gui
# It can't even say its version if a library is missing.
"$program" --version > /dev/null 2>&1 || program=$here/fallback/bin/s3glob-gui
exec "$program" "$@"
APPRUN
install -m755 "$work/AppRun" "$app/AppRun"
for library in "${bundled[@]}"; do
    from=$(awk -v name="$library" '$1 == name && /x86-64/ { print $NF; exit }' < <(ldconfig -p))
    [[ -n $from ]] || fail "$library is not on this machine"
    install -Dm644 "$from" "$app/fallback/lib/$library"
done

# The desktop's name for the app is its window's app id, `s3glob`.
icons=$repo/crates/s3glob-gui/icon
install -Dm644 "$icons/s3glob.svg" "$app/usr/share/icons/hicolor/scalable/apps/s3glob.svg"
install -Dm644 "$icons/s3glob.png" "$app/usr/share/icons/hicolor/256x256/apps/s3glob.png"
install -m644 "$icons/s3glob.png" "$app/s3glob.png"
ln -s s3glob.png "$app/.DirIcon"
cat > "$app/s3glob.desktop" <<DESKTOP
[Desktop Entry]
Type=Application
Name=s3glob
Comment=Explore S3 buckets with glob patterns
Exec=s3glob-gui
Icon=s3glob
Categories=Development;
Terminal=false
StartupWMClass=s3glob
X-AppImage-Version=$version
DESKTOP
install -Dm644 "$app/s3glob.desktop" "$app/usr/share/applications/s3glob.desktop"
install -Dm644 -t "$app/usr/share/licenses/s3glob" "$repo/LICENSE-APACHE" "$repo/LICENSE-MIT" \
    "$repo/licences/s3glob-gui/THIRD-PARTY-LICENSES.txt"
for package in libxkbcommon0 libxkbcommon-x11-0 libxcb-xkb1; do
    install -Dm644 "/usr/share/doc/$package/copyright" "$app/usr/share/licenses/$package/copyright"
done

# What a user's machine would otherwise be the first to find out.
objects=("$app/fallback/bin/s3glob-gui" "$app"/fallback/lib/*)
for object in "${objects[@]}"; do
    needed=$(readelf --dynamic --wide "$object" | sed -n 's/.*(NEEDED).*\[\(.*\)\]/\1/p')
    [[ -n $needed ]] || fail "$(basename "$object") names no library: was it read?"
    for library in $needed; do
        [[ " ${bundled[*]} ${system[*]} " == *" $library "* ]] ||
            fail "$(basename "$object") needs $library: say above whether it is bundled or the system's"
    done
done
# DT_RPATH, not DT_RUNPATH, which libxkbcommon-x11 would not find the others by.
# shellcheck disable=SC2016 # the loader's word, not ours
grep -q '(RPATH) .*\[\$ORIGIN/\.\./lib\]' < <(readelf --dynamic --wide "${objects[0]}") ||
    fail "the program was not linked to look in \$ORIGIN/../lib first"
newest=$(readelf --version-info --wide "${objects[@]}" | grep -oE 'GLIBC_[0-9.]+' | sed 's/GLIBC_//' | sort -Vu | tail -1)
[[ $(printf '%s\n' "$newest" "$glibc" | sort -V | tail -1) == "$glibc" ]] ||
    fail "the image would need glibc $newest, not $glibc: build it on an older system"

mkdir -p "$(dirname "$image")"
# Run without mounting it, which a build machine may not allow.
ARCH=x86_64 "$work/appimagetool" --appimage-extract-and-run \
    --no-appstream --runtime-file "$work/runtime" "$app" "$image"
said=$("$(realpath "$image")" --appimage-extract-and-run --version) || fail "the image doesn't start"
[[ $said == "s3glob-gui $version" ]] || fail "the image is '$said', not s3glob-gui $version"
(cd "$(dirname "$image")" && sha256sum "$(basename "$image")" > "$(basename "$image").sha256")
echo "Made $image, for glibc $glibc and newer (it uses $newest)."
