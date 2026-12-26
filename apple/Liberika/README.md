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
cancellation token and finish cleanup before returning, for example with
`ReadTask::wait_drained(&stop)`. A non-cooperative reader can stall shutdown.

Run `probe()`, opens and playback on blocking threads with a live multi-thread
Tokio runtime. Use `request()` for Presenter or VideoPlaybackEngine and
`uri()` for a registered sidecar. These process-local lookup keys are internal
identifiers, never authorization tokens. Only Rust may create the requests.
Do not accept arbitrary URIs from scripts or UI. Each reopen gets independent
seek interruption. Call `cancel()` from the control thread to revoke all
cursors and wake blocked reads. Close the presenter, drain workers and then
drop the registrations before releasing the backing source. The adapter
neither owns nor acknowledges the product MediaSession.

## Apple cross-builds

`build.sh aarch64-apple-ios-macabi` and `build.sh aarch64-apple-tvos` invoke
locked library builds with libass and the embedded font. They require a Rust
standard library for the target and matching upstream native archives in
`.artifacts/erika/upstream/third_party/dist/<target>/lgpl/` (FFmpeg, zlib,
dav1d, patched libass, FreeType, HarfBuzz and FriBidi). Supply the correct
target artifacts separately. The pinned upstream dependency builder has no
Catalyst target. These commands do not create an XCFramework or sign an app.
