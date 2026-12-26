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
    host|session|prepare) sdk=macosx ;;
    aarch64-apple-ios) sdk=iphoneos ;;
    aarch64-apple-ios-sim) sdk=iphonesimulator ;;
    aarch64-apple-ios-macabi) sdk=macosx ;;
    aarch64-apple-tvos) sdk=appletvos ;;
    aarch64-apple-tvos-sim) sdk=appletvsimulator ;;
    *) echo 'expected prepare, host, session or an Apple target triple' >&2; exit 2 ;;
esac
mkdir -p "$src"
log=$(mktemp "$out/$target.XXXXXX")
echo "Build log: $log"
exec >"$log" 2>&1

# The pinned checkout and the consumer package each have a private target directory.
patches=("$here"/{liberika,catalyst,ts-seek,controlled-subtitles,surround,headroom}.patch)
stamp=$(cat "${patches[@]}" "$here"/{catalyst-video.patch,controlled.rs,smoke.rs} | shasum -a 256 | cut -d' ' -f1)
if [[ ! -f "$src/.prepared-$revision" || $(cat "$src/.prepared-$revision") != "$stamp" ]]; then
    git -C "$repo" archive "$revision" | tar -xf - -C "$src"
    for file in "${patches[@]}"; do
        patch -d "$src" -p1 -F0 -f < "$file"
    done
    cp "$here/catalyst-video.patch" "$src/xtask/src/"
    cp "$here/controlled.rs" "$src/crates/erika/src/source/"
    mkdir -p "$src/crates/erika/src/bin"
    cp "$here/smoke.rs" "$src/crates/erika/src/bin/weft_smoke.rs"
    echo "$stamp" > "$src/.prepared-$revision"
fi
[[ "$target" != prepare ]] || exit 0

source "$here/host-env.sh"
export CARGO_TARGET_DIR="$src/target"
fixtures=${2:-$PWD/.artifacts/media26/fixtures}
if [[ "$target" == session ]]; then
    # Keep the consumer's generated dependency resolution outside both source repos.
    mkdir -p "$out/session"
    cp "$here"/Cargo.toml "$here"/*.rs "$out/session/"
    export CARGO_TARGET_DIR="$out/session/target"
    cargo build --manifest-path "$out/session/Cargo.toml" --bin session-smoke
    "$CARGO_TARGET_DIR/debug/session-smoke" "$fixtures"
elif [[ "$target" == host ]]; then
    pkg-config --modversion libavcodec libavformat libavutil
    cargo build --locked --manifest-path "$src/Cargo.toml" -p erika --no-default-features --bin weft_smoke
    "$CARGO_TARGET_DIR/debug/weft_smoke" "$fixtures"
else
    "$here/apple.sh" "$src" "$target" "$sdk" "${2:-full}"
fi
