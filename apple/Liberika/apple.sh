#!/bin/bash
# Invoked by build.sh with an extracted, patched source tree.
set -euo pipefail
src=$1
target=$2
sdk=$3
mode=${4:-full}
case "$mode" in
    deps|full) ;;
    *) echo 'expected deps or full' >&2; exit 2 ;;
esac
out=$(dirname "$src")
tools="$out/tools"
if [[ ! -x "$tools/bin/meson" ]]; then
    python3 -m venv "$tools"
    "$tools/bin/pip" install --no-cache-dir meson==1.13.1
fi
export PATH="$tools/bin:$(dirname "$CC"):$PATH"
export SDKROOT="$(xcrun --sdk macosx --show-sdk-path)"
unset ERIKA_USE_SYSTEM_LIBS
export ERIKA_NATIVE_TARGET="$target"
cargo run --manifest-path "$src/Cargo.toml" --locked -p xtask -- \
    deps build --all --profile lgpl --jobs 2 --target "$target"

[[ "$mode" != deps ]] || exit 0
unset SDKROOT
sysroot=$(xcrun --sdk "$sdk" --show-sdk-path)
flags=()
case "$target" in
    aarch64-apple-ios-macabi)
        export IPHONEOS_DEPLOYMENT_TARGET=16.0
        triple=arm64-apple-ios16.0-macabi
        ;;
    aarch64-apple-ios|aarch64-apple-ios-sim)
        export IPHONEOS_DEPLOYMENT_TARGET=16.0
        triple=arm64-apple-ios16.0
        ;;
    aarch64-apple-tvos|aarch64-apple-tvos-sim)
        export TVOS_DEPLOYMENT_TARGET=16.0
        triple=arm64-apple-tvos16.0
        # Build the missing target std from rust-src into this private target dir.
        export RUSTC_BOOTSTRAP=1
        flags=(-Z build-std=std,panic_abort)
        ;;
esac
if [[ "$target" == *-sim ]]; then
    triple="$triple-simulator"
fi
export BINDGEN_EXTRA_CLANG_ARGS="-target $triple -isysroot $sysroot -isystem $sysroot/usr/include/c++/v1"
cargo build ${flags[@]+"${flags[@]}"} --manifest-path "$src/Cargo.toml" --locked \
    --target "$target" -p erika_capi --lib --no-default-features --features embedded-fallback-font,libass
lib="$CARGO_TARGET_DIR/$target/debug/liberika_capi.a"
dest="$out/apple/$target"
mkdir -p "$dest"
cp "$src/crates/erika_capi/include/erika.h" "$lib" "$dest/"
xcrun --sdk "$sdk" clang -target "$triple" -isysroot "$sysroot" -I"$dest" \
    -x c - -x none "$dest/liberika_capi.a" -o "$dest/link-check" \
    -lc++ -lobjc -liconv -lbz2 -framework Foundation -framework CoreFoundation \
    -framework CoreMedia -framework CoreVideo -framework VideoToolbox \
    -framework Metal -framework QuartzCore -framework CoreGraphics \
    -framework CoreText -framework AudioToolbox <<'C'
#include "erika.h"
int main(void) {
    erika_destroy(erika_create());
    return 0;
}
C
xcrun vtool -show-build "$dest/link-check"
