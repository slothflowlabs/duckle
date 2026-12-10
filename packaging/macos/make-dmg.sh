#!/usr/bin/env bash
# Wrap a Duckle desktop binary in Duckle.app, and the app in a .dmg.
#
#   packaging/macos/make-dmg.sh <binary> <version> <out.dmg>
#
# The app is the same single binary the release publishes, with an Info.plist
# and the icon around it, so it opens from Finder, Launchpad and the Dock
# rather than from Terminal, and needs no chmod.
#
# It is ad-hoc signed as a whole. Without a Developer ID it is still unsigned
# as far as Gatekeeper is concerned, so the first open goes through Open
# Anyway; but a downloaded bundle whose signature does not cover it is
# reported as "damaged", which has no Open Anyway at all.
set -euo pipefail

if [ "$#" -ne 3 ]; then
  echo "usage: $0 <binary> <version> <out.dmg>" >&2
  exit 2
fi
bin=$1 version=$2 out=$3
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

app="$work/dmg/Duckle.app"
mkdir -p "$app/Contents/MacOS" "$app/Contents/Resources"
cp "$bin" "$app/Contents/MacOS/duckle"
chmod 755 "$app/Contents/MacOS/duckle"
cp "$root/apps/desktop/icons/icon.icns" "$app/Contents/Resources/duckle.icns"
sed "s/@VERSION@/$version/g" "$here/Info.plist" > "$app/Contents/Info.plist"
plutil -lint "$app/Contents/Info.plist"

# codesign refuses a bundle carrying extended attributes.
xattr -cr "$app"
codesign --force --sign - "$app"
codesign --verify --deep --strict --verbose=2 "$app"

ln -s /Applications "$work/dmg/Applications"
hdiutil create -volname Duckle -srcfolder "$work/dmg" -ov -format UDZO "$out"
hdiutil verify "$out"
