# Browser video platform adapter

This Web video backend candidate is source code, not browser validation evidence. It consumes
Mediabunny **1.58.1** and the owning Rust media session through `VideoIO`. It adds
no Rust API, FFI declarations, decoder worker, second playback state machine, or
generated artifact. Trove resolves this directory from its checked binding
receipt's actual Cargo platform source.

`VideoInput` uses the library's public `CustomSource` with a 1 MiB byte cache and
no speculative prefetch. Each Rust read is at most 1 MiB and is admitted by Rust;
the source callback is still split into at most 256 KiB blocks. The structural
header probe reads at most 1 MiB. Duration metadata is required. Missing
codecs/duration or an unsupported format fail explicitly. It uses only public
Input/track/packet APIs.

The public `CustomSource.getSize` gate first walks bounded container headers.
This is size admission, not another demuxer: version 1.58.1 allocates its requested
slice **before** invoking `read`, so a read-callback check alone is too late.
ISO boxes accept ordinary/extended/EOF sizes, skip `mdat`/padding payload, and
limit all metadata boxes together (including `moov`, `moof`, `mfra`) to 1 MiB.
The walk inspects at most 4,096 structures and shares the 1 MiB probe limit. It
never reads an oversized movie/index payload just to reject it.

Matroska/WebM admission covers EBML metadata and cluster sizes before the parser
can load them. Metadata totals at most 1 MiB; each cluster is at most 2 MiB. One
segment is supported; unknown-size clusters and multiple segments are refused.
The largest cluster determines an additional reservation before `getSize`
resolves. The public `ReadableStream` source form supplies a larger admitted
cluster through sequential reads of at most 1 MiB, with no speculative pull and
actual cancellation drain. The fixed synthetic media corpus MKV has 1,332,346/1,392,281-byte clusters:
metadata-only packet queries still retain these full clusters in 1.58.1.
This includes `getDurationFromMetadata()`, which reads first packets to determine
the segment's earliest timestamp. These already-admitted, separately charged
cluster reads are not counted again against the structural header-probe limit.
Track duration queries run serially and retain the same maximum-duration result;
they do not create simultaneous per-track cluster slices. Metadata/index size,
cluster size, cache/read limits and the shared compressed budget are unchanged.
Ogg admission checks page/lacing sizes and caps continued packet bytes at 1 MiB.
These checks do not add formats or make large indexes supported.

`MseVideo` owns one `MediaSource`, one `SourceBuffer`, and one stable object URL.
It serializes GOP preparation and append/remove operations. It does not modify
the URL on seek, track selection or transport renewal. A new Rust generation
drains old work, disposes the old parser, removes old buffered ranges, then reads
the selected GOP and audio track. Positive source timestamps are preserved by
Mediabunny's fragmented MP4 writer; payloads are not re-encoded. Browser MSE
support is checked for the actual codec string before opening a SourceBuffer.

Append and range removal are distinct native operations. Cancellation may abort
an append, but never calls `SourceBuffer.abort()` during removal. Both waits
settle only at actual `updateend` or `sourceclose`; native errors are retained
through that drain. A replacement rechecks its Rust generation after removal
before allocating another parser or appending. The inspect-only
`bufferOperation` reports `append`, `remove` or null.

The browser owns decoding, the audio clock, playback rate and presentation. A
remuxed buffer is not proof of a decoded frame. The Trove adapter requires native
seek completion and a real `requestVideoFrameCallback` PTS matching the source
packet (2 ms rounding tolerance); its tests compare against the separately
recorded synthetic media corpus ffprobe PTS. A frame already present on an unchanged native surface
can satisfy an identical seek without adding a new Presented report.

## Bounded allocations and disposal

| Allocation | Admission / lifetime |
| --- | --- |
| Parser input cache and byte slices | 3 MiB Rust compressed reservation, including the 1 MiB library cache; bounded structural admission precedes library slice allocation; held through Input disposal, admission and pending-read drain |
| Matroska cluster lookups | Additional `6 * largestClusterBytes` (cluster limit 2 MiB), admitted before parsing; covers the serialized key/next/audio/iterator lookups and pending cluster slice, alongside the cache and remux reservations; held until Input and streaming reads actually drain |
| Rust reads and FFI copies | Existing Rust read reservation plus `3 * length` during the FFI copy; retained library bytes are covered separately |
| Encoded GOP | At most 5 MiB total payload, 1 MiB per packet, 2,048 packets per track and 16 seconds per GOP; metadata preflight precedes packet payload allocation |
| Remux scratch | `4 * packetBytes + 512 KiB` covers encoded packets, BufferTarget power-of-two growth/old growth buffer/final copy and bounded MP4 metadata; held until returned fragment bytes are released |
| SourceBuffer input bytes | At most 12 MiB total appended bytes, separately reserved before append; held through real removal or media detachment |
| Working queue | One preparation/append at a time; demand is taken from the actual native clock, not an unbounded queue of time events |

All reservations share Rust's 32 MiB compressed cap and eight in-flight slots.
If combined input/scratch/resident copies cannot be admitted, the operation fails
with Busy. The constants are upper bounds, not a promise every input at each
individual maximum can coexist. Old GOPs are removed after the clock advances
half a second beyond their end. End-of-stream is signalled only after the final
fragment has completed its native append. Removing an old range reopens an ended
MediaSource; once removal really drains, a retained contiguous terminal range
restores EOS without another append. The same terminal range covers the native
clock at EOF, including the duration adjustment to the actual packet end, so the
last GOP is not repeatedly remuxed. Each EOS call rechecks the Rust generation,
close state and native buffer availability. EOS does not release any resident
lease. Track/seek replacement still removes all old buffered ranges.

The exact heap overhead of parser indexes, browser encoded/decoded queues,
decoder scratch, GPU allocations, native File reads and network internals is
unknown. No JS `VideoFrame` or custom decoder is allocated. Native decoder/GPU
resources are reported as unknown, never zero. These byte reservations are not a
browser heap or RSS guarantee. Inputs with huge indexes/GOPs may be refused; there
is no silent full-file materialization or unbounded fallback.

The host first stops playback, clears `src`, calls `load`, disconnects the element
and cancels frame/event callbacks. It then awaits parser, HTTP and MSE drain,
removes SourceBuffers, releases their leases and revokes URLs. Only afterward may
it report Closed to Rust. A cancelled wait does not refund a live SourceBuffer or
Rust read. A retained caller lease deliberately keeps Rust close pending.

## Formats and known limits

Input parsers cover MP4, QuickTime, WebM/Matroska and Ogg. A parser recognizing the
container does not establish codec support. Trove keeps native playback for
supported single-audio immutable Files; remote sources and multiple audio tracks
use this MSE adapter. No codec is claimed playable or hardware decoded without
actual browser evidence. Chrome results do not cover Safari.

Mediabunny 1.58.1 does **not** read embedded subtitle tracks. The synthetic media corpus tracks.mkv
matrix must mark its embedded SRT **Unsupported**, even if its separate audio and
video rows pass. It is not full tracks.mkv support. Media derivation/remote media integration must supply a selected
subtitle/derivative path before that complete sample can be accepted. Trove's
explicit immutable WebVTT sidecars use real browser TextTracks; there is no
product SRT parser, ASS renderer, subtitle extraction or auto-conversion here.

Longer-term media navigation, product track/channel pickers, service authorization,
NAS/provider integration, proxy generation, codec fallbacks, B-frame/high-bit-depth
stress and reliable process/GPU memory measurement belong to their later stages.

## EOF repair and central evidence

The central production CUA run against Weft `35adb540` and binding receipt
`85ed82bf7a07cb696bd88a471165f22d0ca57e00c05c6094cc33aa79566aa88f`
reached the real `tracks.mkv` final frame 95 / PTS 3.958 on Chrome and Safari
27.0 (22625.1.29.11.27), then remained Buffering for over a minute. Safari's
subsequent Close reached Closed / All clear. These are actual observations of
the previous candidate, not successful EOF evidence for this repair.

The cause is the missing EOS restoration after eviction. The earlier real
`workspace .artifacts/trove-m07/browser-remove-06/evict-seek.json` records
`remove-enter` at 3602.685 ms with
MediaSource `ended`, then `remove-return` at 3602.875 ms with `open`, while Rust
remained Playing in generation 1. That contract subsequently replaced the seek;
it proves the native reopen transition, not an uninterrupted MKV EOF result.
W3C's `SourceBuffer.remove()` algorithm explicitly performs this transition.
The old fill path then returned on a cached final range without restoring EOS.
Trove already forwards the native media element's `ended` event to Rust; this
repair does not manufacture that event or a Rust Ended report.

The new, independent Trove `apps/web/e2e/video-eof.spec.ts` covers the real File
MKV and fixed HTTP MP4. It records a bounded native timeline, verifies eviction
reopen followed by real removal completion, EOS and trusted `sourceended`/`ended`,
checks the final compositor PTS and Rust Ended, then seeks back and plays to EOF
again on the same session/element/URL. Exactly two GOP appends per pass exclude
terminal re-appending for these two fixed synthetic media corpus inputs. The observer's frame
callback is cancelled before the existing full resource-close checks. A JSON
attachment is saved in `finally`, including on failure. Original Web media bridge and Web video backend
contracts, timeouts and budgets are unchanged. The new contracts have not been
run in the worker; actual Chrome and Safari production rechecks remain central.

After publishing these Weft sources and updating Trove's formal fixed pin and
actual Cargo graph, run from the integrated Trove root using the existing central
target directory and installed Bun 1.4.0. Archive each browser run before the next:

```sh
python3 tools/web-bindings.py build --target-dir "${CARGO_TARGET_DIR:-$PWD/target}"
python3 tools/web-bindings.py --offline check
bun run web:typecheck
bun run --cwd apps/web build:contract
TROVE_MEDIA_CORPUS="${TROVE_MEDIA_CORPUS:?select the fixed m02-synthetic-v1 corpus}" bun run --cwd apps/web test:browser e2e/video-eof.spec.ts --max-failures=1
TROVE_MEDIA_CORPUS="${TROVE_MEDIA_CORPUS:?select the fixed m02-synthetic-v1 corpus}" bun run --cwd apps/web test:browser e2e/video-review.spec.ts --grep 'real native remove window' --max-failures=1
bun run --cwd apps/web build
```

Use that production build for the coordinator's actual Chrome/Safari CUA replay.
The TypeScript implementation must come from the new receipt's Cargo checkout;
an old receipt, a copied implementation or a development-tree alias is not the
new candidate. This repair changes no Rust/FFI interface or dependency version.

## Selected references

- [Mediabunny reading](https://mediabunny.dev/guide/reading-media-files): public
  Input, metadata, packet sinks and explicit embedded-subtitle limitation.
- [CustomSource](https://mediabunny.dev/api/CustomSource): callback reads/cache and
  disposal. Local reference revision `f953be9828cfe9e11d4eb51e11ba26121badfed0`.
- [Fragmented MP4](https://mediabunny.dev/guide/output-formats): bounded fragment
  writing and MSE use. No encoder is invoked by this adapter.
- [MSE range removal](https://w3c.github.io/media-source/#sourcebuffer-range-removal):
  actual removal completion; abort cannot interrupt range removal.
- [MSE remove](https://www.w3.org/TR/media-source-2/#dom-sourcebuffer-remove):
  step 6 reopens an ended MediaSource before range removal.
- [MSE end of stream](https://www.w3.org/TR/media-source-2/#end-of-stream-algorithm):
  native EOS state, duration adjustment and notification of complete media data.
- libmedia reference revision `152f629d3021fd8013efa464fcb7b55f9fbe7753`
  was inspected for its broader player/subtitle path, but its separate decode,
  worker and build pipeline is not included merely for a prospective format.

All build, browser, Safari, CUA and performance commands run centrally. See the
Trove `apps/web/src/video/README.md` for exact consumer commands and evidence.
