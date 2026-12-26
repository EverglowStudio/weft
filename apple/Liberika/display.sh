#!/bin/bash
# Run only on an interactive macOS desktop. Plays original fixture audio at the existing system volume.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
cd "$here/../../.."
just storage-check
root=$PWD
source "$here/host-env.sh"
work="$root/.artifacts/erika/session"
mkdir -p "$work"
cp "$here"/Cargo.toml "$here"/*.rs "$work/"
cd "$work"
export CARGO_TARGET_DIR="$work/target"
"$CC" -fobjc-arc -isysroot "$sysroot" -c "$here/window.m" -o "$work/window.o"
cargo rustc --offline --example display -- -C "link-arg=$work/window.o"
"$work/target/debug/examples/display" "$root/.artifacts/media26/fixtures"
