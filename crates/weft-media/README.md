# Shared media session

Media session freezes the following Rust boundary for Trove's Apple FFI and Web/WASM hosts.
The API owns source identity, desired/observed state, generation invalidation,
bounded work and resource lifetime. It does not implement a decoder or claim
playback from synthetic backend events.

One `rust_state::Hub<Control>` owns the session's generation, backend
requests, task admission, resident budgets and close report. Cancellation
retires work immediately, while the resource owner acknowledges completion
and disposal separately. The driver owns cancellation tokens and the source.
Only the final release, after worker drain and backend acknowledgment, permits
the single source close. Waiting callers can disconnect and reattach.

- `MediaSession::open(Arc<dyn MediaSource>) -> MediaResult<Arc<MediaSession>>`
- `snapshot() -> MediaState`; `states() -> BoxStream<'static, MediaState>`
- `attach_backend() -> MediaResult<BoxStream<'static, BackendRequest>>`
- `command(MediaCommand) -> MediaResult<BackendRequest>`
- `report_backend(BackendReport) -> MediaResult<()>`
- `read_at(generation, offset, length, WorkPriority) -> MediaResult<ReadTask>`;
  `ReadTask::wait().await -> MediaResult<ReadBuffer>`; `ReadTask::cancel()`
- Native `read_for_download(generation, offset, length)` charges a prefetch
  slot and up to 4 MiB plus one source block. Versioned HTTP sources may
  coalesce that window into one conditional range. Random reads and the
  playback bridge retain their existing block limits.
- `reserve_resource(generation, ResourceKind, bytes, WorkPriority) -> MediaResult<ResourceLease>`;
  `ResourceLease::finish() -> MediaResult<()>`; drop only after actual disposal.
- `renew_source().await -> MediaResult<()>`; `close().await -> MediaResult<MediaCloseResult>`.

`open` pins one descriptor. `MediaCommand` is play/pause/seek/rate/track/close;
open is the constructor. Desired requests are coalescing full snapshots. The
backend must echo **both** request sequence and generation with actual observations.
Swift/JS hold decoder/surface objects and execute these requests, without a second
business state machine. They do not send per-frame pixels to Rust. Seek increments
generation and cancels old work; state reflects actual seek completion only after
`Seeked`. Playing is reported by the backend, never inferred from a play command.
Commands accept finite rates from 0.25 to 4.0; an observed backend rate may also
be zero while stopped. Times are unsigned microseconds. A missing audio track
selects the backend default; a missing subtitle track disables subtitles. After
capabilities arrive, explicit track IDs are checked against the backend's bounded
track list. Before that report, only bounded label syntax is checked: arbitrary
well-formed IDs are accepted without an availability guarantee (P2 backlog).
Track changes also invalidate generation so old audio/subtitle work cannot commit
into the new selection.

For a native caller that already owns a CAS reader:

```rust,ignore
let session = MediaSession::open(Arc::new(PinnedFileSource::new(reader)))?;
let generation = session.snapshot().generation;
let bytes = session.read_at(generation, 0, 256 * 1024, WorkPriority::Visible)?
    .wait().await?;
consume_bytes(bytes.bytes()?);
drop(bytes);
let report = session.close().await?;
// This caller projects a scalar error; the session retains the full report.
if let Some(error) = report.first_error {
    return Err(error);
}
```

Only one backend may attach. Attachment commits it to reporting `Closed` after
actual cleanup, including if opening fails. Close cancels all work, rejects late
reports/results, waits for outstanding buffers/resource leases and backend cleanup,
then closes the byte source and preserves the result. A stalled backend or retained
resource deliberately keeps close pending. Close without an attached backend needs
no backend acknowledgment. Dropping the session starts the same cleanup; explicit
close is required to observe completion or errors.

`Ok(report)` means the retained report was delivered, including any media or
cleanup failure. The outer `Err` is reserved for an observer that could not obtain
it. `MediaState.close_result` holds the same `MediaCloseResult`: `first_error`,
`cleanup_errors` (at most `MAX_MEDIA_CLEANUP_ERRORS = 16`, in collection order),
and `omitted_cleanup_errors` (a saturating `u32`). With no first error, cleanup
and omission must also be empty/zero. Overflow never stops cleanup; a nonzero
omission count means diagnostic details are incomplete, and `u32::MAX` is a lower
bound, not an exact total. Equal enum values from distinct boundaries are retained.
`MediaState.error` remains the live first-error projection.

`BackendEvent::Closed { result: MediaCloseResult }` carries only failures not
already delivered to Rust (for example through `Failed` or a Rust read/renewal).
The session validates the whole shape and bound before accepting the backend ACK.
Repeating an already accepted `Closed` while draining does not merge it again;
after terminal close, reports still return `MediaError::Closed`. Repeated or
concurrent close observers receive the same report without closing the source
again. Image and archive close APIs remain explicit scalar projections and inspect
`first_error`; their underlying media session retains the complete bounded report.

Keep an attached backend's session handle alive through its `Closed` report;
abandoning that handle without cleanup cannot establish that native surfaces were
released. Executor termination/panic-abort does not guarantee asynchronous cleanup.

Each read/renewal retains its admitted generation. While the session is active, a
late failure from a superseded operation is returned only to that operation and
cannot fail or alter the current generation. Once close has started, genuine I/O
or worker failures observed while draining are retained in the close result even
for an older generation. These checks share the state lock and run before releasing
the operation's reservation; expected cancellation/stale/closed outcomes remain
nonfatal. A late error already discarded before close starts is not replayed into
close. Source/backend cleanup failures are still retained independently.

Source adapters return exactly the requested bytes and a matching descriptor.
Native `PinnedFileSource::new(FileReader)` uses CAS's real verified reader on a
blocking worker. Unix `LocalFileSource::open(path)` uses descriptor/path metadata
checks before and after each read; its identity is a local version, never CAS Ready.
Browser adapters implement `MediaSource` with an immutable File snapshot or a
version-checked remote range channel. A path/name/lastModified tuple alone is not
a reliable content identity. The trait permits local WASM futures and objects.

### Native versioned ranges and synchronous decoders

Implement `RangeUpstream` for one authorized resource. Bind the channel to the
stable source ID and a reliable revision, keep credentials private and cap
each identity-encoded response before buffering. Supply the actual response
revision, Content-Range, Content-Length and bytes in `RangeResponse`. A missing
revision or weak validator cannot prove continuity. The adapter checks a
canonical single 206 range and exact length, including the pinned total.
A renewable channel may refresh once after 401/403, coalescing successful
refreshes for concurrent reads. The entire renewed descriptor must match.
Only explicit `renew_source` calls increment the session renewal counter.

Decoders may reuse validated blocks only when the source opts in via
`reuse_decoder_blocks`. Keep the original charged `ReadBuffer`, check
`bytes()` on every hit and release all retained blocks on invalidation
or close. This is enabled for native versioned ranges. Local files and
CAS readers keep their original per-access checks.

```rust,ignore
let source = VersionedRangeSource::new(descriptor, upstream)?;
let session = MediaSession::open(Arc::new(source))?;
let reader = BlockingMediaReader::new(session.clone());
// On the dedicated native decoder thread, using its opening request:
let count = reader.read_range(request.generation, offset, output)?;
```

The reader accepts caller-owned buffers, splits visible reads at 256 KiB
boundaries and returns a short count at EOF. Discard the whole buffer on error.
Use a dedicated thread outside Tokio. Calling in an entered Tokio context
returns InvalidInput. Seek, track changes and close interrupt outstanding waits.
`reader.cancel()` also interrupts all its clones permanently without closing
the session. Make a fresh reader for a separately interruptible decoder.
The session still charges work until actual upstream drain. Release decoder
resources and report backend closure before awaiting session closure.

### Native file cache cache source (remote media integration first slice)

`CacheSource::new(reader: weft_file_cache::CacheReader, representation: Representation)
-> MediaResult<CacheSource>` adopts one real `FileCache::open_local` or
`FileCache::open_remote` reader. It implements `MediaSource` and is exported only
on native targets. Construction performs no content read: the immutable manifest
provides the CAS identity and size, while the caller explicitly supplies Original,
Remux, Proxy or Preview and the original identity for derived content. Invalid
lineage is rejected. An Item replacement cannot retarget an already-open source.

Remux and Preview retain their explicit representation and validated original
identity even when an idempotent operation produces the same content identity.
Stream-copying an already normalized MP4 or re-thumbnailing a normalized PNG can
preserve its verified CAS hash and size. Callers keep the requested representation;
they do not relabel it Original or invent a new hash. Both identities, size and
channel are still validated. This descriptor rule does not prove that a derivation
completed: the product must verify its exact job and publication receipt. Proxy
continues to reject an output identity equal to its original identity.

```rust,ignore
// Open cache readers on a native blocking worker, using a published hash/size snapshot.
let source = CacheSource::new(reader, representation)?;
let session = MediaSession::open(Arc::new(source))?;
// Consume bounded MediaSession reads and release their buffers before closing.
let report = session.close().await?;
// This caller projects a scalar error; the session retains the full report.
if let Some(error) = report.first_error {
    return Err(error);
}
// Other consumers may still own readers. The host closes the shared cache last.
```

Each source call returns the exact requested range, including an unaligned range
crossing cache blocks, and admits at most 256 KiB. It advances by file cache's actual
returned slice length, copies into one bounded output, and drops each cache
`ReadBuffer` before requesting another block. Empty EOF reads are valid;
overflow, out-of-bounds and oversized calls are `InvalidInput`. MediaSession
continues to split its larger requests and own the retained media budget. File cache's
separate resident reservation covers its verified block and transport allowance;
the two logical budgets are not a combined process-memory limit. The source trait
has no priority parameter, so cache requests use the existing Foreground lane;
MediaSession still controls visible/prefetch admission and cancellation.

The adapter awaits file cache's actual work completion after cancellation. Dropping a
read future drops its file cache observer and requests cancellation; the cache scheduler
still owns and drains the I/O. Dropping the source requests reader shutdown.
`close` waits for that reader's work and buffers, releases its descriptor/pin, and
preserves the first real error on repeated calls, even if a close waiter is
dropped. It never closes the shared FileCache. File cache's typed capacity, integrity,
cancellation, closed, input and worker errors retain their media categories;
other transport/storage failures become `Io` without exposing credentials.

The descriptor uses `ReadChannel::Pinned`; `renew` remains the trait's default
`Unsupported`. File cache can internally refresh a same-content ticket after an actual
401/403, but has no explicit renewal API to expose. This slice adds no route,
catalog service, full-file copy, Web disk cache or platform playback claim.

`tests/cache_sources.rs` prepares real disk SQLite Item snapshots, imported CAS,
authenticated FileService/FileHttp over TCP, cross-block exact reads, fixed
versions, expired tickets, admission pressure, cancellation, observer loss and
owned close/drain contracts. Only actual HTTP body delivery and the real blocking
worker are gated; file RPCs and content are not mocked. These new remote media integration contracts
have not been built or run by the source-only worker. NAS/provider, FSKit, Trove
entry points and the three platform consumers remain separate remote media integration integration.

Requests are at most 1 MiB and are split into 256 KiB block-boundary reads. The
32 MiB compressed budget covers in-flight destinations, one source scratch block
per read, one additional assembly buffer (at most 256 KiB) for segmented
sources and retained result buffers. The 128 MiB decoded budget covers reserved
candidates and retained surfaces/tiles. Reservations count before allocation and
remain charged after cancellation until release. At most eight operations run;
adjacent prefetch gets at most two slots and half each byte budget, reserving work
slots and bytes for visible requests. The 512 retained-resource handles share one
unpartitioned limit: 512 finished prefetch leases can still block visible admission
until handles are actually released (P2 backlog). There is no unbounded waiting
queue; exhausted capacity returns `Busy`. Platform decoder scratch,
GPU allocations and FFI copies must be reported/accounted separately; these budgets
are not process RSS limits. MediaSession retains caller-owned read buffers and
does not evict them automatically. CacheSource separately consumes the host-owned
File cache block cache with its own admission, eviction and retention bounds.

Renewable descriptors bind a stable opaque channel ID and exact source version and
size. The adapter owns its credentials. Renewal cannot retarget a source or rewrite
a media element's `src`. A successful transport renewal is not evidence of seamless
playback; Apple video backend/Web video backend must validate the actual backend. Proxy requires an identity
distinct from its original; remux and preview may preserve that identity while
retaining their explicit role and lineage. Capability reports separate sample kind,
container, codecs/profile, platform/backend, output and hardware decode. All
platform decoder, color, track, presentation and seamless-renewal results remain
pending in media session.

| Target / path | Source implementation | Decoder / output evidence | Seamless renewal |
| --- | --- | --- | --- |
| Native CAS | Real pinned CAS reader; contract tests prepared | No decoder in media session | Not needed for local pin |
| Unix ordinary file | Open descriptor + dev/inode/size/mtime/ctime version checks | No decoder in media session | Not needed for local handle |
| Web/WASM | Byte adapter trait and realm-local compile contract; browser adapter belongs to Web media bridge/Web video backend | Pending real browser samples | Pending Web video backend stable-channel playback test |
| Catalyst / iOS / tvOS | Generation-pinned Rust session reads | [liberika](../../apple/Liberika/README.md) | Validate device output independently of decoder and presenter tests. |

The Unix version checks detect replacements and ordinary in-place edits; they are
not a cryptographic content identity or a snapshot against arbitrary concurrent
writers. Inputs requiring immutable content guarantees must use the verified CAS
or an immutable host snapshot. No format is marked playable solely by extension.

The scheduling/lifetime boundary follows the fixed Nuke `TaskQueue` and cost-based
cache, Mediabunny `CustomSource` byte/disposal contract, and KSPlayer's AVPlayer
seek/cancellation adapter. No decoder dependency is added for an unverified format.

## Validation (run centrally by the coordinating agent)

From the integrated Weft checkout, with initialized pinned submodules and the shared
target directory selected by the coordinator:

```sh
CARGO_INCREMENTAL=0 cargo test -p weft-media --test cache_sources --offline -j 2 -- --test-threads=1
CARGO_INCREMENTAL=0 cargo test -p weft-media --test native_sources --test contracts --locked -j 2
CARGO_INCREMENTAL=0 cargo clippy -p weft-media --all-targets --locked -j 2 --no-deps -- -D warnings
CARGO_INCREMENTAL=0 cargo check -p weft-media --tests --target wasm32-unknown-unknown --locked -j 2
cargo fmt --all -- --check
```

The first command lets the coordinator update only the new package dependency
edges in the existing lockfile, using already-resolved workspace dependencies.
Inspect that diff; no worker lockfile or root manifest change is included.
Once integrated, use `--locked` for subsequent native test runs.
`--test cache_sources` selects this new remote media integration slice; `--test native_sources` selects the
real file contracts; `--test contracts` selects lifecycle/control/budget contracts.
The WASM `--tests` check also compiles a source retaining `Rc<Cell<_>>` and a local
future, without executing a browser. The coordinator updates the workspace
architecture dependency allowlist for `weft-media -> weft-file-cache`. The native
test dependency on `weft-storage` is reported separately by the existing checker.

Native tests exercise real imported CAS bytes, pin release, local replacement,
multi-block reads, latest-seek rejection, cancellation/draining, budget pressure
and close errors. Backend-event contract tests are explicitly synthetic and are
not decoder/presentation measurements. WASM compilation is not browser execution.
This worker does not run builds, install dependencies, update the lockfile or commit;
the coordinator records actual command results before acceptance.
