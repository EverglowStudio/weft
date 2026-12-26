#!/bin/bash
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
cd "$here/../../.."
just storage-check

revision=422de908b97eb47fb17789f3671fde4742c27c31
repo=${LIBERIKA_REPO:-"$HOME/Developer/refer/media/liberika"}
out="$PWD/.artifacts/erika"
src="$out/upstream"
target=${1:-host}
case "$target" in
    host) sdk=macosx ;;
    aarch64-apple-ios-macabi) sdk=macosx ;;
    aarch64-apple-tvos) sdk=appletvos ;;
    *) echo 'expected host, aarch64-apple-ios-macabi or aarch64-apple-tvos' >&2; exit 2 ;;
esac
mkdir -p "$src"
log=$(mktemp "$out/$target.XXXXXX")
echo "Build log: $log"
exec >"$log" 2>&1

# Re-extract tracked files before applying the patch. Keep Cargo outputs local.
git -C "$repo" archive "$revision" | tar -xf - -C "$src"
patch -d "$src" -p1 -F0 -f < "$here/liberika.patch"
cp "$here/controlled.rs" "$src/crates/erika/src/source/"
mkdir -p "$src/crates/erika/src/bin"
cp "$here/smoke.rs" "$src/crates/erika/src/bin/weft_smoke.rs"

export CARGO_BUILD_JOBS=2 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
export CARGO_INCREMENTAL=0 CARGO_TARGET_DIR="$src/target"
export CC="$(xcrun --find clang)" CXX="$(xcrun --find clang++)"
export LIBCLANG_PATH="$(dirname "$CC")/../lib"
sysroot=$(xcrun --sdk "$sdk" --show-sdk-path)
export BINDGEN_EXTRA_CLANG_ARGS="-isysroot $sysroot -isystem $sysroot/usr/include/c++/v1"
args=(--locked --manifest-path "$src/Cargo.toml" -p erika --no-default-features)
if [[ "$target" == host ]]; then
    export ERIKA_USE_SYSTEM_LIBS=1
    pkg-config --modversion libavcodec libavformat libavutil
    cargo build "${args[@]}" --bin weft_smoke
    "$CARGO_TARGET_DIR/debug/weft_smoke" "${2:-$PWD/.artifacts/media26/fixtures}"
else
    export ERIKA_USE_SYSTEM_LIBS=0 ERIKA_NATIVE_TARGET="$target"
    cargo build "${args[@]}" --lib --target "$target" --features embedded-fallback-font,libass
fi
