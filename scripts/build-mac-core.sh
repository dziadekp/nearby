#!/bin/bash
# Builds the Rust core for Apple silicon, generates the Swift bindings and packages an xcframework.
# Output: apps/mac/Generated/{nearby_ffi.swift, NearbyCore.xcframework}
set -euo pipefail
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-4}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export PATH="$HOME/.rustup/toolchains/stable-aarch64-apple-darwin/bin:$HOME/.cargo/bin:$PATH"
NEARBY_RUST_SYSROOT="$(rustc --print sysroot)"
export DYLD_FALLBACK_LIBRARY_PATH="$NEARBY_RUST_SYSROOT/lib${DYLD_FALLBACK_LIBRARY_PATH:+:$DYLD_FALLBACK_LIBRARY_PATH}"
cd "$ROOT"
OUT="$ROOT/apps/mac/Generated"
STAGE="$(mktemp -d)"
trap 'rm -rf "$STAGE"' EXIT

if [ "${1:-}" = "--debug" ]; then
  # Reuse host debug artifacts for local validation; release remains the default.
  PROFILE_ARGS=(--profile dev)
  LIB_DIR="${CARGO_TARGET_DIR:-$ROOT/target}/debug"
else
  PROFILE_ARGS=(--release --target aarch64-apple-darwin)
  LIB_DIR="${CARGO_TARGET_DIR:-$ROOT/target}/aarch64-apple-darwin/release"
fi
cargo build --manifest-path "$ROOT/Cargo.toml" -p nearby-ffi "${PROFILE_ARGS[@]}"

cargo run --manifest-path "$ROOT/Cargo.toml" -p nearby-ffi "${PROFILE_ARGS[@]}" --bin uniffi-bindgen -- \
  generate --library "$LIB_DIR/libnearby_ffi.dylib" --language swift --out-dir "$STAGE/bindings"

rm -rf "$OUT"; mkdir -p "$OUT" "$STAGE/headers"
cp "$STAGE/bindings/nearby_ffi.swift" "$OUT/"
cp "$STAGE/bindings/nearby_ffiFFI.h" "$STAGE/headers/"
cp "$STAGE/bindings/nearby_ffiFFI.modulemap" "$STAGE/headers/module.modulemap"
xcodebuild -create-xcframework -library "$LIB_DIR/libnearby_ffi.a" -headers "$STAGE/headers" \
  -output "$OUT/NearbyCore.xcframework"
echo "built $OUT"
