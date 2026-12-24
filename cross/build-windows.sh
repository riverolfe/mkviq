#!/bin/bash
# Cross-compile mkviq for Windows (x86_64, GNU ABI) from macOS with mingw-w64.
# Prereqs: brew install mingw-w64 ; rustup target add x86_64-pc-windows-gnu
# usage: cross/build-windows.sh
set -e
cd "$(dirname "$0")/.."
TARGET=x86_64-pc-windows-gnu
VAR=x86_64_pc_windows_gnu
UPPER=X86_64_PC_WINDOWS_GNU
PREFIX=x86_64-w64-mingw32
export "CC_$VAR=$PREFIX-gcc"
export "AR_$VAR=$PREFIX-ar"
export "CARGO_TARGET_${UPPER}_LINKER=$PREFIX-gcc"
cargo build --release --target "$TARGET" "$@"
echo "built: target/$TARGET/release/mkviq.exe"
