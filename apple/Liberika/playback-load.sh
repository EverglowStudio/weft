#!/bin/bash
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
cd "$here/../../.."
just storage-check
source "$here/host-env.sh"
exec cargo run --locked --manifest-path weft/Cargo.toml -p weft-liberika --features desktop-probes --example playback-load -- "$@"
