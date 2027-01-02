# liberika source pin

This directory contains the player, FFmpeg bindings and plugin types from
[liberika 0.3.9](https://github.com/AimesSoft/liberika/tree/422de908b97eb47fb17789f3671fde4742c27c31),
revision `422de908b97eb47fb17789f3671fde4742c27c31`. The upstream source is
covered by [MPL 2.0](LICENSE). Keep the [third-party notices](packaging/THIRD_PARTY_NOTICES.md),
the embedded [font notice](crates/erika/assets/NOTICE.md) and its
[Apache 2.0 license](packaging/LICENSE.Apache-2.0) with redistributions.

The workspace includes the three runtime crates and their source assets.
Upstream applications, example programs, test recordings and tests that
embed the recording are omitted. Local changes include a controlled reader,
interruptible source registration, anonymous AVIO for controlled byte
streams to preserve explicit seek windows, controlled subtitle access, timestamp
correction for transport streams, bounded EOF draining to preserve seek
targets in reordered video, generation-scoped seek preview EOF reporting
to resume tail audio without a picture, foreground PCM replenishment during
display link gaps, CoreAudio device preparation before the playback clock
starts, bounded decoded PCM headroom, GPU submission draining on detach,
collision-free packing for simultaneous scrolling comments, display headroom
and surround layout selection. During seek preroll, the player polls commands
without an idle wait while it continues to discard frames before the target. Controlled AVIO
reads end at cache block boundaries, keeping a post-seek request within a
single block. Controlled playback caps reads at 64 KiB until it has received
384 KiB of contiguous input. The cap then rises to 128 KiB and reaches
256 KiB at 1 MiB of contiguous input. A change in source position resets
the count. Registration probes keep their 64 KiB buffer. Open-ended subtitle
reads still return the entire sidecar.

The Apple renderer owns one private synchronous transaction path for Metal
layer creation and updates. UIKit (including Catalyst and tvOS) runs the
entire transaction on the main thread, with inline reentry. Native macOS
runs it on the caller for headless playback. The host shares an opaque
`OwnedMetalLayer` through detach and exports an independent retain per UI
request. It cannot provide a layer pointer or queue callback to the factory.

Controlled MP4, QuickTime, Matroska, AVI and MPEG-TS posters use a single-threaded
software decoder and read at most 64 selected video packets after opening.
The anonymous input rejects secondary opens. MOV/MP4, Matroska and AVI seek
backward from 10% of the known duration, capped at 15 seconds. MOV/MP4 with
a nonzero timeline origin or less than one second of video start at the
beginning to preserve empty edits and short clips. MPEG-TS always starts
at the beginning to avoid playback's seek scan. Unknown durations never seek.

MOV posters, controlled playback and registration probes reuse the first
AVIO buffer to check at most 16 box headers for a front-loaded movie index.
Playback and probes require an initial ftyp and FFmpeg's own MOV detection.
Plain tracks allow FFmpeg to defer scanning later media boxes until their
samples are needed. Fragmented movies and unrecognized layouts retain normal
probing. Header reads use the same source and cancellation as the demuxer
and count toward the existing byte limit for posters. General demux, exact
export and separate subtitle inputs do not use this hint.

Within the single poster pass, the decoder samples the native luma plane until
peak luma reaches 40% or mean luma reaches 16% of the expanded range.
During a fade-in it retains one candidate, ranked by the larger fraction
of either threshold reached. Normal drain returns that candidate even for
all-black footage. Frames without a sampleable plane are accepted directly.
Only the selected picture is rendered, even without PTS. Quarter turns and
reflections from the track display matrix apply to the scaled RGBA picture.
Exact frame export and playback timing are unchanged. Both stream and frame
dimensions must be positive, at most 8192 per side and 16,777,216 pixels
in total. RGBA output is limited to 640 per side without upscaling.

For the ignored long-GOP poster regression, set `ERIKA_LONG_GOP_TS` to a
synthetic MPEG-TS file with 188-byte packets outside the checkout. Run the
erika library tests with `--include-ignored --exact export::tests::poster_decodes_first_picture_of_long_gop_transport_stream`.

```sh
ffmpeg -f lavfi -i 'testsrc2=size=320x180:rate=30:duration=160' \
  -c:v libx264 -preset ultrafast -threads 2 -g 300 -bf 0 \
  -x264-params 'open-gop=0:scenecut=0' -f mpegts "$ERIKA_LONG_GOP_TS"
```

XML identifiers use format terminology. The build scripts use
system FFmpeg for macOS and select verified target-specific libraries for
mobile, TV and Catalyst builds.

The bundled LGPL SoundTouch sources, Rust wrapper and FFI are the runtime
files from the crates.io archives below. Keep both LICENSE files and the
upstream C++ COPYING.TXT. The local path dependencies use a shared build
helper to locate the active Xcode SDK for libclang. The import omits
examples, tests and IDE files and normalizes trailing whitespace.

| Archive | SHA-256 |
| --- | --- |
| soundtouch 0.5.4 | `f6a9d07f6efdc0d9e76f0a14bea5f0cfd8b90f3ae2d3d63bd1710867864630e3` |
| soundtouch-ffi 0.4.1 | `8f6ff07be0b6d38d9244184d1b094dc08c52f5a1d1d23256089c3599faaeb57e` |

The native build tool is maintained in [apple/Liberika](../../apple/Liberika/README.md).
When updating the pin, review the upstream changes against this import,
reapply the local modifications in source control, update the native source
revision and hashes, and run the decoder, display and Apple binding checks.
