# Browser video platform adapter

This M07 candidate is source code, not browser validation evidence. It consumes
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
actual cancellation drain. The fixed M02 MKV has 1,332,346/1,392,281-byte clusters:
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
recorded M02 ffprobe PTS. A frame already present on an unchanged native surface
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
half a second beyond their end. End-of-stream is reported only after the final
fragment is appended. Track/seek replacement removes all old buffered ranges.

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

Mediabunny 1.58.1 does **not** read embedded subtitle tracks. The M02 tracks.mkv
matrix must mark its embedded SRT **Unsupported**, even if its separate audio and
video rows pass. It is not full tracks.mkv support. M10/M12 must supply a selected
subtitle/derivative path before that complete sample can be accepted. Trove's
explicit immutable WebVTT sidecars use real browser TextTracks; there is no
product SRT parser, ASS renderer, subtitle extraction or auto-conversion here.

Longer-term media navigation, product track/channel pickers, service authorization,
NAS/provider integration, proxy generation, codec fallbacks, B-frame/high-bit-depth
stress and reliable process/GPU memory measurement belong to their later stages.

## Selected references

- [Mediabunny reading](https://mediabunny.dev/guide/reading-media-files): public
  Input, metadata, packet sinks and explicit embedded-subtitle limitation.
- [CustomSource](https://mediabunny.dev/api/CustomSource): callback reads/cache and
  disposal. Local reference revision `f953be9828cfe9e11d4eb51e11ba26121badfed0`.
- [Fragmented MP4](https://mediabunny.dev/guide/output-formats): bounded fragment
  writing and MSE use. No encoder is invoked by this adapter.
- [MSE range removal](https://w3c.github.io/media-source/#sourcebuffer-range-removal):
  actual removal completion; abort cannot interrupt range removal.
- libmedia reference revision `152f629d3021fd8013efa464fcb7b55f9fbe7753`
  was inspected for its broader player/subtitle path, but its separate decode,
  worker and build pipeline is not included merely for a prospective format.

All build, browser, Safari, CUA and performance commands run centrally. See the
Trove `apps/web/src/video/README.md` for exact consumer commands and evidence.
