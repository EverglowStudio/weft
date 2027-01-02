# Apple media playback

The workspace crate `weft-liberika` connects a Rust MediaSession to the
[vendored player](../../vendor/liberika/WEFT.md). The host supplies an owned
Metal surface and display deadlines. Each open, seek and reopen attaches a new
generation-pinned source. Only trusted Rust code creates registrations.
The renderer keeps immutable container and codec metadata for the lifetime
of a single version-pinned session. Each seek still opens its own input,
reads through current authorization and selects tracks on the new runtime.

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

On iOS, tvOS and Mac Catalyst, even the initial transaction for an unmounted
Metal layer can trigger UIKit layout. Attach holds an erika `OwnedMetalLayer`
through presenter detach. The renderer creates and updates the layer in
synchronous main-thread transactions, running inline when already there. Await
attach without blocking the main run loop or holding a lock needed by UI
callbacks. Native macOS keeps this transaction on the calling thread so
headless playback works without a main run loop.

To verify on Catalyst, alternate a large image and muted video in the same
window at 62 ms intervals. Check first presentation, repeated replacement
and final close for layout exceptions or stalls. A headless macOS run cannot
exercise UIKit layout.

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
cargo run --locked --manifest-path weft/Cargo.toml -p weft-liberika --features desktop-probes --example session-smoke -- "$FIXTURES" --metal
bash weft/apple/Liberika/display.sh "$FIXTURES"
bash weft/apple/Liberika/playback-load.sh "$FIXTURES" 100
```

With `--metal`, the session probe also checks a muted render, audio consumption
and complete drain on both episodes. It links the Apple presenter without
requiring an AppKit window. Building the probe alone does not exercise a device.

The load test uses a muted 640×360 Metal layer. It checks the media clock
of the first successful presentation report for each generation and records
latency until the caller observes a report. This excludes screen scanout
and does not measure audible output or verify HDR on an external display.

The separate 4K60 probe needs a 3840×2160 HEVC movie with a constant 60 fps,
an audio track and a matching ASS file with the same stem. Use a time-coded
12-second clip for diagnostics or a 1,800-second movie for sustained playback.
Run the probe on its own to avoid competing for the same display and decoder.

```sh
just storage-check
source weft/apple/Liberika/host-env.sh
WEFT_UHD_MOVIE="$FIXTURES/uhd.mp4" WEFT_UHD_SECONDS=12 \
  cargo test --locked --manifest-path weft/Cargo.toml -p weft-liberika \
  --features desktop-probes --lib -- timed_uhd_playback --ignored --test-threads=1 --nocapture
```

To check an interruption inside one video packet, use the 12-second MP4
with a sample larger than 64 KiB after byte 2,000,000. The two tests revoke
a blocked read and inject a transport failure at the same AVIO boundary.
They require a cancelled read or the original failure, and compare 32 packets
after seeking against a separate read of the original file.

```sh
just storage-check
source weft/apple/Liberika/host-env.sh
WEFT_UHD_MOVIE="$FIXTURES/uhd.mp4" cargo test --locked --manifest-path weft/Cargo.toml \
  -p weft-liberika --features desktop-probes --test packet_boundary -- --ignored --test-threads=1
```

The timed playback run measures zero, 50 and 200 concurrent scrolling comments with subtitles.
Five staggered batches fill the viewport within one second. The short run also
reports admission for a simultaneous burst under normal collision avoidance.
Compare decoded frames, new pictures, repeat draws, device reads and the
visible layout separately. The probe cannot verify pixels on a physical TV.

Use the same command with a 1,800-second movie, `WEFT_UHD_SECONDS=1800`
and the filter `two_hour_playback` for a separate process memory gate. It
reopens the movie four times with ASS and 200 comments. Each pass must meet
the frame, audio and timing checks. The last ten minutes' median physical
footprint must be at most 110% of the median in minutes 21–30. The test
records its own process once per second. Run it alone in its test process.

Run the same short command with the test filter
`count_rebuffering_after_the_first_picture` to check stall detection. Use a
movie larger than decoder read-ahead. This blocks source reads after the first
picture and audio consumption, waits for a decoder buffering event, then
requires more pictures and audio in the same generation. The steady playback
gate uses the decoder's cumulative event count after the first picture.

The `uninterrupted_audio_during_display_gap` filter uses the short fixture.
It withholds display notifications for 360 ms after PCM consumption starts.
The device must continue without underflow or extra pictures, and a paused
seek must stay silent. The long tests log the first ten discontinuities,
the preceding queue depth and the largest observed display and render gaps.

On macOS, the first Play prepares CoreAudio before the video clock runs.
The device callback cannot consume queued PCM until the first picture and
the audio reserve are ready. The `priming_preserves_pcm_until_the_presenter_starts`
test checks the real device before and after Pause, verifies a deliberate
underflow is counted and closes a prepared output without starting it.
