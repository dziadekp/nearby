#!/bin/bash
# Builds the Mac download people can install by double-clicking: a Developer ID signed,
# notarized, stapled Nearby-<version>.dmg in dist/.
#
# Needs: Xcode, xcodegen, a "Developer ID Application" certificate in the keychain, and a
# notarytool profile saved once with:
#   xcrun notarytool store-credentials nearby-notary --apple-id <you> --team-id <team> --password <app-specific password>
# Run it from Terminal yourself the first time: the Mac asks to let codesign use the
# Developer ID key (choose Always Allow). Run from a background tool it fails with
# errSecInternalComponent.
# SIGN_KEYCHAIN=<path> signs with an identity kept in a separate, already unlocked keychain.
# Set TEAM to your team id. NOTARY_PROFILE defaults to nearby-notary. SKIP_NOTARIZE=1 stops
# after signing (the result then only opens on Macs that trust it by hand).
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TEAM="${TEAM:?Set TEAM to your Apple team id}"
PROFILE="${NOTARY_PROFILE:-nearby-notary}"
BUILD="$ROOT/build/mac-release"
rm -rf "$BUILD"; mkdir -p "$BUILD" "$ROOT/dist"

"$ROOT/scripts/build-mac-core.sh"
(cd "$ROOT/apps/mac" && xcodegen generate)
xcodebuild -project "$ROOT/apps/mac/Nearby.xcodeproj" -target Nearby -configuration Release \
  SYMROOT="$BUILD/sym" OBJROOT="$BUILD/obj" CONFIGURATION_BUILD_DIR="$BUILD/out" \
  DEVELOPMENT_TEAM="$TEAM" CODE_SIGN_STYLE=Manual CODE_SIGN_IDENTITY="Developer ID Application" \
  PROVISIONING_PROFILE_SPECIFIER="" ENABLE_HARDENED_RUNTIME=YES \
  OTHER_CODE_SIGN_FLAGS="--timestamp${SIGN_KEYCHAIN:+ --keychain $SIGN_KEYCHAIN}" CODE_SIGN_INJECT_BASE_ENTITLEMENTS=NO build

APP="$BUILD/out/Nearby.app"
codesign --verify --deep --strict "$APP"
VERSION="$(/usr/libexec/PlistBuddy -c 'Print :CFBundleShortVersionString' "$APP/Contents/Info.plist")"
DMG="$ROOT/dist/Nearby-$VERSION.dmg"

STAGE="$BUILD/dmg"; mkdir -p "$STAGE"
cp -R "$APP" "$STAGE/"
ln -s /Applications "$STAGE/Applications"
rm -f "$DMG"
hdiutil create -volname "Nearby" -srcfolder "$STAGE" -ov -format UDZO "$DMG" >/dev/null
codesign --sign "Developer ID Application" ${SIGN_KEYCHAIN:+--keychain "$SIGN_KEYCHAIN"} --timestamp "$DMG"

if [ "${SKIP_NOTARIZE:-0}" = "1" ]; then
  echo "Signed, NOT notarized: $DMG"; exit 0
fi
# Either an App Store Connect API key (NOTARY_KEY file, NOTARY_KEY_ID, NOTARY_ISSUER) or a saved profile.
if [ -n "${NOTARY_KEY:-}" ]; then
  xcrun notarytool submit "$DMG" --key "$NOTARY_KEY" --key-id "$NOTARY_KEY_ID" --issuer "$NOTARY_ISSUER" --wait
else
  xcrun notarytool submit "$DMG" --keychain-profile "$PROFILE" --wait
fi
xcrun stapler staple "$DMG"
/usr/sbin/spctl -a -t open --context context:primary-signature -vv "$DMG"
echo "Ready to share: $DMG"
