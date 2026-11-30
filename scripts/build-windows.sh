#!/bin/bash
# Builds the Windows installer (NSIS setup program, x86_64 MSVC) on a Mac with cargo-xwin.
#
# Needs: cargo-xwin 0.23.1 (cargo install cargo-xwin --version 0.23.1 --locked), the
# x86_64-pc-windows-msvc rust target, brew's llvm + lld, cargo-tauri and makensis.
# On Windows itself, run `cargo tauri build` in apps/windows/src-tauri instead.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TARGET=x86_64-pc-windows-msvc

export PATH="/opt/homebrew/opt/llvm/bin:/opt/homebrew/opt/lld/bin:$HOME/.rustup/toolchains/stable-aarch64-apple-darwin/bin:$PATH:$HOME/.cargo/bin"
# rust-objcopy lives below rustlib/ but its LLVM dylib lives in the toolchain's top-level lib.
# Supply the loader path for Mac cross-builds instead of silently dropping Windows resources.
if [ "$(uname -s)" = Darwin ]; then
  NEARBY_RUST_SYSROOT="$(rustc --print sysroot)"
  export DYLD_FALLBACK_LIBRARY_PATH="$NEARBY_RUST_SYSROOT/lib${DYLD_FALLBACK_LIBRARY_PATH:+:$DYLD_FALLBACK_LIBRARY_PATH}"
fi
[ "$(cargo xwin --version 2>/dev/null | awk '{print $NF}')" = "0.23.1" ] || { echo "cargo-xwin 0.23.1 not found" >&2; exit 1; }

missing=0
cargo tauri --version >/dev/null 2>&1 || { echo "cargo-tauri is missing. Install it with: cargo install tauri-cli --version \"^2\" --locked" >&2; missing=1; }
command -v makensis >/dev/null 2>&1 || { echo "makensis is missing. Install it with: brew install makensis" >&2; missing=1; }
[ "$missing" = 0 ] || exit 1
APP="$ROOT/apps/windows/src-tauri"
echo "Building the Windows installer (this takes a while)..."
(cd "$APP" && CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-4}" cargo tauri build --runner cargo-xwin --target $TARGET)
SETUP="$(ls -t "$APP"/target/$TARGET/release/bundle/nsis/*-setup.exe 2>/dev/null | head -1)"
[ -n "$SETUP" ] || { echo "The installer was not produced. Stopping." >&2; exit 1; }
echo "Installer: $SETUP"
