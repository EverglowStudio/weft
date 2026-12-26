#!/bin/bash
# native.py runs this in a fresh archive of the pinned upstream revision.
set -euo pipefail
target=$1
here=$(cd "$(dirname "$0")" && pwd)
patch -p1 -F0 -f < "$here/catalyst.patch"
cp "$here/catalyst-video.patch" xtask/src/

python3 -m venv tools
tools/bin/pip install --no-cache-dir --disable-pip-version-check meson==1.13.1
unset ERIKA_USE_SYSTEM_LIBS IPHONEOS_DEPLOYMENT_TARGET TVOS_DEPLOYMENT_TARGET MACOSX_DEPLOYMENT_TARGET
CC=$(xcrun --sdk macosx --find clang)
CXX=$(xcrun --sdk macosx --find clang++)
SDKROOT=$(xcrun --sdk macosx --show-sdk-path)
export CC CXX SDKROOT
export PATH="$PWD/tools/bin:$(dirname "$CC"):$PATH"
export ERIKA_NATIVE_TARGET="$target" CARGO_TARGET_DIR="$PWD/target"
export CARGO_BUILD_JOBS=1 CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0
cargo run --locked -p xtask -- deps build --all --profile lgpl --jobs 2 --target "$target"
