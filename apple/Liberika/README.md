# Controlled liberika input

This standalone candidate builds [liberika](https://github.com/AimesSoft/liberika/tree/422de908b97eb47fb17789f3671fde4742c27c31)
(MPL-2.0) from a local Git archive. It keeps upstream's Cargo.lock and dependencies.
The patch connects the shared source resolver to a Rust reader, exposes the
per-open interruption token inside the source module and enables opt-in system
FFmpeg on macOS. It does not change the shipping player.

## Run the headless check

Run from the parent workspace with Xcode selected, Rust, pkg-config and FFmpeg
development libraries installed (tested with FFmpeg 9.0.2). Set LIBERIKA_REPO
if the local repository is outside ~/Developer/refer/media/liberika.
Supply the two synthetic 12-second H.264 movies e1.mp4 and e2.mp4 with PCM
pulses after decoding and matching e1.srt and e2.srt containing "Episode 1"
and "Episode 2" across the six-second mark.

```sh
weft/apple/Liberika/build.sh host .artifacts/media26/fixtures
```

The script runs the storage guard, prints a private log path, refreshes the
archive and builds under .artifacts/erika/upstream. Run one invocation at a
time. Host builds disable upstream default features, including patched libass.
The smoke binary loads only these small fixtures into Rust memory. It checks
probe cancellation, interrupted Presenter open, reopen, actual software frame
luma and timestamps, non-silent PCM, decoded SRT cues, interruption during
seek and engine teardown, Presenter close and release of both inputs. Playback
decodes without an output device. Presenter stays paused without a surface.
The check does not validate rendered subtitles, Metal presentation, hardware
decode, audio routing, product session accounting or device playback.

## Reader contract

Use `erika::source::controlled::Registration::new(handle, length, read)` on
the Rust owner side. Each `read(offset, length, stop)` returns a Send future
yielding `erika::source::Result<Vec<u8>>`. Pin one revision per registration.
Provide exactly the requested length or fail. Each request is at most 256 KiB.
Open-ended text sidecars are capped at 8 MiB. The reader must honor the Tokio
cancellation token and finish cleanup before returning. See session.rs for
how the Tokio cancellation signal reaches Weft’s distinct cancellation token
and `ReadTask::wait_drained`. A non-cooperative reader can stall shutdown.

Run `probe()`, opens and playback on blocking threads with a live multi-thread
Tokio runtime. Use `request()` for Presenter or VideoPlaybackEngine and
`uri()` for a registered sidecar. These process-local lookup keys are internal
identifiers, never authorization tokens. Only Rust may create the requests.
Do not accept arbitrary URIs from scripts or UI. Each reopen gets independent
seek interruption. Call `cancel()` from the control thread to revoke all
cursors and wake blocked reads. Close the presenter, drain workers and then
drop the registrations before releasing the backing source. The adapter
neither owns nor acknowledges the product MediaSession.

## Weft session integration

Run `weft/apple/Liberika/build.sh session` to build the separate Rust consumer
and decode the same two MP4 files through real LocalFileSource sessions.
The test also cancels a blocked read and checks for one source close and zero
remaining reservations. The consumer has its own resolution in
`.artifacts/erika/session` so no shipping lockfile changes.

For another Rust consumer, run `weft/apple/Liberika/build.sh prepare` once,
source `weft/apple/Liberika/host-env.sh` in the shell running Cargo and add
a path dependency on this directory named `weft-liberika`. Resolve weft-media
to the same local crate as the session owner, including a root Cargo patch
when the consumer otherwise uses a Git source. Use a multi-thread Tokio runtime.

```rust,ignore
let report = weft_liberika::decode_session(opened.session.clone(), 6_000_000).await?;
assert_eq!(report.seeked.pts_us, 6_000_000);
assert!(report.close.first_error.is_none());
```

`decode_session` owns one fresh session through terminal close. It observes
software video and PCM on a blocking worker, reports actual open and playback,
then reopens a generation-pinned reader for seek. The report includes frame
PTS in microseconds, dimensions, luma sums, PCM frame counts and close status.
Errors remain observable on the session. Dropping the waiter initiates close.
The worker acknowledges closure after dropping its decoders. No displayed-frame
event is inferred. To supply input to a separate backend owner instead, use
`register_session(session, generation)` from an entered Tokio runtime. Retire
the registration and reopen for each new generation.

## Apple cross-builds

Run these separately on an Apple Silicon Mac with Xcode, Rust, Python 3 with venv, pkg-config,
Ninja and CMake. The first run downloads Meson into a private venv and uses
upstream xtask to fetch and build FFmpeg, zlib, dav1d, patched libass,
FreeType, HarfBuzz and FriBidi. The Catalyst patch selects macosx with an
explicit macabi target and requests Metal-compatible CoreVideo buffers.
Install the official Rust standard libraries for the device and simulator
targets under the toolchain selected by the checkout. The tvOS builds require
`aarch64-apple-tvos` and `aarch64-apple-tvos-sim`, respectively.

```sh
rustup target add aarch64-apple-ios aarch64-apple-ios-sim aarch64-apple-ios-macabi
rustup target add aarch64-apple-tvos aarch64-apple-tvos-sim
weft/apple/Liberika/build.sh aarch64-apple-ios-macabi
weft/apple/Liberika/build.sh aarch64-apple-ios
weft/apple/Liberika/build.sh aarch64-apple-ios-sim
weft/apple/Liberika/build.sh aarch64-apple-tvos
weft/apple/Liberika/build.sh aarch64-apple-tvos-sim
```

Each command targets the upstream C API with libass and the embedded font.
Native archives live under `.artifacts/erika/upstream/third_party/dist/<target>/lgpl`.
The script copies the static C API and header to `.artifacts/erika/apple/<target>`,
links a small C executable and inspects its Mach-O platform. These are build
checks for liberika, independent of the Rust session smoke binary. They do
not create an XCFramework, install an app or verify device playback.

## Interactive display probe

After preparing the pinned source and the two local fixtures, run
`bash weft/apple/Liberika/display.sh` from an interactive macOS session.
It opens a small AppKit window with the fixture audio at the current system
volume. The probe drives the Rust presenter on a dedicated blocking thread,
sends 20 seek intents per episode, and checks the final generation, rendered
frames, audio device reads, danmaku and resource drain. The printed counters
measure the renderer and audio device. They do not establish display timing,
speaker output quality, HDR signal format, or hardware decoding.

`live::Player` owns a separate CAMetalLayer. Each call to `retained_layer`
transfers one additional +1 reference to the host. Consume it once with
`takeRetainedValue`. Send physical dimensions, scale and the delay to the
next display deadline through `draw`. Use the attached MediaSession for all
playback commands. Await close before removing the layer. The supplied
subtitle and comment tracks belong to this clip and are reapplied on seek.
