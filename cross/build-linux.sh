#!/bin/bash
# Cross-compile mkviq for Raspberry Pi Linux from macOS using zig's bundled libc.
# Prereqs: brew install zig ; rustup target add <target>
# usage: cross/build-linux.sh [aarch64-unknown-linux-gnu|armv7-unknown-linux-gnueabihf]
set -e
cd "$(dirname "$0")/.."
HERE="$PWD/cross"
TARGET=${1:-aarch64-unknown-linux-gnu}
shift || true
case "$TARGET" in
  aarch64-unknown-linux-gnu)   TRIPLE=aarch64-linux-gnu.2.28 ;;
  armv7-unknown-linux-gnueabihf) TRIPLE=arm-linux-gnueabihf.2.28 ;;
  *) echo "unsupported target: $TARGET" >&2; exit 1 ;;
esac
VAR=$(echo "$TARGET" | tr '-' '_')
UPPER=$(echo "$TARGET" | tr 'a-z-' 'A-Z_')
export ZIG_TARGET="$TRIPLE"
export "CC_$VAR=$HERE/zig-cc"
export "AR_$VAR=$HERE/zig-ar"
export "CARGO_TARGET_${UPPER}_LINKER=$HERE/zig-cc"
cargo build --release --target "$TARGET" "$@"
echo "built: target/$TARGET/release/mkviq"
