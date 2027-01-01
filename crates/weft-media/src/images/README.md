# Image session contract

`weft_media::images` is additive; media session's public API and fixed budgets are unchanged.
The source-only `MediaSession` is exclusively owned by `ImageSession`. Do not
attach the audio/video backend to it. No image operation invents `Playing` or a
paint event.

## Frozen integration surface

1. `is_image_source(&MediaSession).await` reads at most 24 source bytes to
   dispatch PNG/JPEG/GIF/TIFF/BMP and still WebP/AVIF before attaching any backend.
   `ImageSession::open(Arc<MediaSession>) -> MediaResult<Arc<ImageSession>>`.
   An archive page enters through its own `MediaSource`: immutable archive
   identity/version + entry ID, exact encoded size, bounded cancellable reads.
   A materialized page must retain its archive compressed lease; host copies
   are charged separately. Aggregate archive/page sessions are not a single
   global memory pool.
2. `probe().await -> ImageState` reads at most 256 KiB in 64 KiB ranges. `imagesize 0.14`
   identifies PNG/JPEG/GIF/TIFF/BMP and still WebP/AVIF dimensions; `tiff 0.11.3` (all codec features off)
   inspects actual TIFF tile/strip tags without decoding pixels. BMP accepts
   uncompressed Windows BI_RGB with 40/52/56/108/124-byte DIB headers and
   normalizes top-down heights before applying the same decode limits. Sparse Read/Seek
   requests are fulfilled through media session; the synthetic media corpus tiled TIFF's IFD is at byte
   201326600, so metadata may be near the end, not in a prefix. These are new
   manifest dependencies; the integration owner generates the lock file.
3. `reserve_input()` reserves `3 * encoded_size + 2 MiB` before host copies.
   Assemble through existing `MediaSession::read_at` in at most 1 MiB reads.
   Finish after input assembly, retain through decoder/input disposal. A browser
   still probe first takes `reserve_probe_surface()` for its full RGBA bitmap.
4. Real platform metadata goes to `configure(ImageMetadata)`; `set_view` accepts
   output pixels, zoom and normalized center. `set_animating` is intent only.
5. `next_pass()` selects Fit, Detail or no work in Rust. `begin_frame(pass)`
   returns `ImageWork`; its `request()` carries
   image/source generations, frame, oriented ROI and exact output dimensions.
   Decode a whole bounded image, crop into sRGB RGBA with alpha, then call
   `decoded(width, height, duration_us, retained_bytes)`. It releases the work
   slot, not resident bytes. Before drawing call `ensure_current()`. On the same
   host executor, synchronously draw and call `submitted(monotonic_us)`.
6. A submitted fit permits one `Detail` pass. `advance(monotonic_us)` chooses
   animation frames in Rust. Hosts own clocks and decoding only. At most two
   `ImageWork`s exist, including stale work. The current surface and one
   candidate form the frame window; no unbounded frame/time queue is retained.
7. Destroy actual pixels before dropping their work handle. `failed(error)` uses
   the captured generation; late errors cannot fail a newer view, while genuine
   errors during close/drain remain in the close result.
8. `begin_close()`, drain actual decoder work, clear surfaces/bitmaps/inputs and
   their leases, then `close().await`. State streams coalesce. Closing the waiter
   does not abandon media session cleanup.

## Supported scope and explicit limits

The current whole-image adapters admit at most 8 MiB encoded input and 4,194,304
stored pixels. This is a conservative supported product scope, not a claim that
ImageIO/browser internal allocations obey media session budgets. Metadata parser scratch,
decoder caches, GPU memory and process RSS require separate measurements. The
TIFF metadata parser keeps the library's default per-value 1 MiB IFD limit.

8192-square inputs are stopped before whole-image decoding. Real tiled TIFF is
reported as `Tiles` + `TileReaderRequired`; strip TIFF as `Strips` +
`WholeDecodeLimit`. A TIFF layout that cannot be established stays `Unknown`;
metadata beyond the total read allowance becomes `MetadataOutsideProbe`.
None of these says that a tile/ROI reader exists. Small-image detail crops a
bounded decoded thumbnail; it is explicitly not source ROI. `ImageDerivativeRequest`
binds the original identity, frame, region, max edge and version-1 oriented sRGB
RGBA PNG recipe. Media derivation owns producing and storing real derivatives.

The current derivative request is created before platform orientation metadata:
its region is either the full **stored** header rectangle or `None` when metadata
is unavailable. It requests frame zero, `max_edge=1024`, and `recipe_version=1`.
Both cases map to media derivation `Operation::Thumbnail { max_edge: 1024 }`, never to a
cropped tile merely because the reason is `TileReaderRequired`. In contrast,
`ImageDecodeRequest.region` uses oriented source coordinates before scaling.
Image session does not currently emit local derivative ROIs or assemble produced tiles.

Only a platform metadata report can establish orientation-adjusted dimensions
and animation count. Animated GIF is supported by the adapters; PNG/APNG, JPEG,
TIFF, BMP, WebP, and AVIF are single-image paths in this stage. Other formats, HDR/wide-gamut
fidelity, metadata beyond the bounded probe, actual tile decoding, automatic derived output,
and decoder-internal frame cache bounds are not implemented. At most 10,000 GIF
frames are admitted; delays below 11 ms or absent/invalid delays use 100 ms.
Clock stalls advance one frame, not a queued catch-up sequence. A `Submitted`
receipt proves only the host submitted a draw, never actual displayed pixels.

Media session's accepted P2 resident-prefetch admission and pre-capability track behavior
are unchanged. Image session does not promise a fix to either.

## Archive page source page source handshake

The agreed archive path is `archive.read_page(page_id, priority)?.wait().await?`
followed by `PageBuffer::into_source() -> ArchiveResult<Arc<ArchivePageSource>>`,
propagating that result with `?`,
`MediaSession::open(page_source)?`, and `ImageSession::open(media)?`.
`ArchivePageSource` implements the existing `MediaSource` contract, binds the
stable archive/version + entry identity and exact encoded size, and retains
the original archive compressed lease. No new page-specific pixel API is needed.
Archive navigation invalidates old page reads; the owning host must begin image
close before replacing its selected source, drain image/page sessions, release
any remaining PageBuffer/source references, and only then await archive close.
Dropping a displayed page's lease before its pixels/input have drained is invalid.

## Media derivation derivative consumption

Image session defines a typed request, not a canonical CAS derivation key. Media derivation binds the
verified original CAS BLAKE3/size, source version, normalized operation/recipe
and actual tool identity. A `Versioned` local file or archive page is not a CAS
object; it needs real CAS ingestion before this media derivation path can be used.

The consumer uses media derivation's original request and durable ingest Ready result containing the
actual output ItemFile hash/size, Item ID and job snapshot. It explicitly opens
the chosen output as a new source-only image session after the old image drains,
retaining `Representation::Preview { original }`. The existing
`PinnedFileSource::new` defaults to `Original`, so product integration must
preserve the derivative provenance instead of silently accepting that default.
No image session automatically changes sources or submits a job on receiving
`DerivativeRequired`. Product wiring and actual derived-output display remain
pending central integration.

## Reference decisions

The fixed workspace references informed this implementation: FlowVision
`ImageProcess.swift` uses ImageIO thumbnails with orientation transforms;
SDWebImage `SDImageIOAnimatedCoder.m` reads GIF delay metadata and normalizes
short delays; Nuke `TaskQueue.swift` retains slots until real work completes;
OpenSeadragon `tiledimage.js` distinguishes actual tile jobs and bounded loader
admission; libvips `tiffload.c` distinguishes real tiled and scanline inputs.
We reuse mature platform decoders and metadata parsers instead of adding a GIF
compositor or a virtual-tile decoder.

The [WebCodecs specification](https://www.w3.org/TR/webcodecs/#imagedecoder-interface)
does not guarantee codecs or successful decoder-side resizing. This is why a
requested thumbnail size alone never admits a giant source.
