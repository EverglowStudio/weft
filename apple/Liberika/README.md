# Apple media playback

The workspace crate `weft-liberika` connects a Rust MediaSession to the
[vendored player](../../vendor/liberika/WEFT.md). The host supplies an owned
Metal surface and display deadlines. Each open, seek and reopen attaches a new
generation-pinned source. Only trusted Rust code creates registrations.

## Build

From the parent workspace, install Xcode, CMake, Ninja, pkg-config and the
FFmpeg development packages for the macOS host. Use the checkout's Rust
toolchain with the standard libraries for all requested targets.

```sh
just storage-check
rustup target add aarch64-apple-ios aarch64-apple-ios-sim aarch64-apple-ios-macabi
rustup target add aarch64-apple-tvos aarch64-apple-tvos-sim
export WEFT_LIBERIKA_NATIVE_DIR="$PWD/.artifacts/apple-native"
python3 -B weft/apple/Liberika/native.py prepare --root "$WEFT_LIBERIKA_NATIVE_DIR" --target aarch64-apple-tvos
python3 -B weft/apple/Liberika/native.py verify --root "$WEFT_LIBERIKA_NATIVE_DIR" --target aarch64-apple-tvos
```

Repeat `--target` for additional slices. The product binding command runs
preparation and verification against the Weft source resolved by Cargo.
Each mobile or Catalyst build selects `<root>/<Cargo target>/lgpl`. A missing
or mismatched archive fails verification. Offline preparation accepts verified
local inputs only. The Rust host generator uses system FFmpeg. Device and
simulator slices link the pinned native libraries, including patched libass
and the fallback font. Native source, notices and version locks are recorded
in `native.py`, `catalyst.patch` and `catalyst-video.patch`.

## Lifetime

Run source probes and playback on a blocking thread with a live multi-threaded
Tokio runtime. The Apple bridge owns the player, its layer and its close
acknowledgement. A returned retained layer or display format transfers one
reference to the caller. Consume it once. The control lane can interrupt
blocked reads independently. Acknowledge close after reads, decoders, audio,
GPU resources and source leases have drained. Preserve the first error and
cleanup errors. No short-lived source URL crosses into a display object.

## Reproduce the desktop checks

Set `FIXTURES` to the absolute path of the two-episode catalog. Its 12-second
H.264 episodes `e1.mp4` and `e2.mp4` use 30 fps, one-second keyframes, audio
and matching SRT and XML tracks. Set `WEFT_AV_FIXTURES` to the separate
verified codec and channel fixture directory. The desktop probes require
an interactive macOS session. The SDK and libclang come from active Xcode.

```sh
just storage-check
export WEFT_AUDIO_FIXTURES="$FIXTURES"
export WEFT_AV_FIXTURES
export WEFT_SILENT_FIXTURE="$(mktemp -d)/silent.mp4"
ffmpeg -nostdin -n -i "$FIXTURES/e1.mp4" -i "$FIXTURES/e1.srt" \
  -map 0:v:0 -map 1:s:0 -c:v copy -c:s mov_text "$WEFT_SILENT_FIXTURE"
cargo test --locked --manifest-path weft/Cargo.toml -p weft-liberika --lib -- --include-ignored --test-threads=1
cargo run --locked --manifest-path weft/Cargo.toml -p weft-liberika --features desktop-probes --example session-smoke -- "$FIXTURES"
bash weft/apple/Liberika/display.sh "$FIXTURES"
bash weft/apple/Liberika/playback-load.sh "$FIXTURES" 100
```

The load test uses a muted 640×360 Metal layer. It checks the media clock
of the first successful presentation report for each generation and records
latency until the caller observes a report. This excludes screen scanout
and does not measure audible output or verify HDR on an external display.
