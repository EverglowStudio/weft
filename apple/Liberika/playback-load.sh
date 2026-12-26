#!/bin/bash
# Run on a macOS desktop with the two synthetic episodes. Only the player is muted.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
cd "$here/../../.."
just storage-check
root=$PWD
fixtures=${1:?supply an absolute fixture directory}
rounds=${2:-100}
[[ "$fixtures" = /* && -d "$fixtures" ]]
source "$here/host-env.sh"
work="$PWD/../output/playback-load"
mkdir -p "$work"
work=$(cd "$work" && pwd)
exec > >(tee "$work/run-$(date +%Y%m%d-%H%M%S).log") 2>&1
src="$work-upstream"
revision=422de908b97eb47fb17789f3671fde4742c27c31
repo=${LIBERIKA_REPO:-"$HOME/Developer/refer/media/liberika"}
patches=("$here"/{liberika,ts-seek,controlled-subtitles,surround}.patch)
stamp=$(shasum -a 256 "${patches[@]}" "$here/controlled.rs")
if [[ ! -f "$src/$revision" || $(cat "$src/$revision") != "$stamp" ]]; then
    mkdir -p "$src"
    git -C "$repo" archive "$revision" | tar -xf - -C "$src"
    for file in "${patches[@]}"; do
        patch -d "$src" -p1 -F0 -f < "$file"
    done
    cp "$here/controlled.rs" "$src/crates/erika/src/source/"
    echo "$stamp" > "$src/$revision"
fi

cd "$work"
export CARGO_TARGET_DIR="$work/target"
sed -e 's|\.\./\.\./\.\./\.artifacts/erika/upstream|../playback-load-upstream|' \
    -e "s|\.\./\.\./\.\./weft/|$root/weft/|g" "$here/Cargo.toml" > Cargo.toml
cat >> Cargo.toml <<'TOML'

[[example]]
name = "playback-load"
path = "playback-load.rs"
TOML
cp "$here"/*.rs .
"$CC" -fobjc-arc -isysroot "$sysroot" -c "$here/window.m" -o window.o
cargo rustc --offline --example playback-load -- -C "link-arg=$work/window.o"
[[ "$rounds" != build ]] || exit 0
exec "$work/target/debug/examples/playback-load" "$fixtures" "$rounds"
