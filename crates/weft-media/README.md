# Shared media session

M01 freezes the following Rust boundary for Trove's Apple FFI and Web/WASM hosts.
The API owns source identity, desired/observed state, generation invalidation,
bounded work and resource lifetime. It does not implement a decoder or claim
playback from synthetic backend events.

- `MediaSession::open(Arc<dyn MediaSource>) -> MediaResult<Arc<MediaSession>>`
- `snapshot() -> MediaState`; `states() -> BoxStream<'static, MediaState>`
- `attach_backend() -> MediaResult<BoxStream<'static, BackendRequest>>`
- `command(MediaCommand) -> MediaResult<BackendRequest>`
- `report_backend(BackendReport) -> MediaResult<()>`
- `read_at(generation, offset, length, WorkPriority) -> MediaResult<ReadTask>`;
  `ReadTask::wait().await -> MediaResult<ReadBuffer>`; `ReadTask::cancel()`
- `reserve_resource(generation, ResourceKind, bytes, WorkPriority) -> MediaResult<ResourceLease>`;
  `ResourceLease::finish() -> MediaResult<()>`; drop only after actual disposal.
- `renew_source().await -> MediaResult<()>`; `close().await -> MediaResult<()>`.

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

For a native caller that already owns a P08 reader:

```rust,ignore
let session = MediaSession::open(Arc::new(PinnedFileSource::new(reader)))?;
let generation = session.snapshot().generation;
let bytes = session.read_at(generation, 0, 256 * 1024, WorkPriority::Visible)?
    .wait().await?;
consume_bytes(bytes.bytes()?);
drop(bytes);
session.close().await?;
```

Only one backend may attach. Attachment commits it to reporting `Closed` after
actual cleanup, including if opening fails. Close cancels all work, rejects late
reports/results, waits for outstanding buffers/resource leases and backend cleanup,
then closes the byte source and preserves the result. A stalled backend or retained
resource deliberately keeps close pending. Close without an attached backend needs
no backend acknowledgment. Dropping the session starts the same cleanup; explicit
close is required to observe completion or errors.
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
Native `PinnedFileSource::new(FileReader)` uses P08's real verified reader on a
blocking worker. Unix `LocalFileSource::open(path)` uses descriptor/path metadata
checks before and after each read; its identity is a local version, never CAS Ready.
Browser adapters implement `MediaSource` with an immutable File snapshot or a
version-checked remote range channel. A path/name/lastModified tuple alone is not
a reliable content identity. The trait permits local WASM futures and objects.

Requests are at most 1 MiB and are split into 256 KiB block-boundary reads. The
32 MiB compressed budget covers in-flight destinations, one source scratch block
per read and retained result buffers. The 128 MiB decoded budget covers reserved
candidates and retained surfaces/tiles. Reservations count before allocation and
remain charged after cancellation until release. At most eight operations run;
adjacent prefetch gets at most two slots and half each byte budget, reserving work
slots and bytes for visible requests. The 512 retained-resource handles share one
unpartitioned limit: 512 finished prefetch leases can still block visible admission
until handles are actually released (P2 backlog). There is no unbounded waiting
queue; exhausted capacity returns `Busy`. Platform decoder scratch,
GPU allocations and FFI copies must be reported/accounted separately; these budgets
are not process RSS limits. This first implementation retains caller-owned read
buffers; a shared automatic eviction cache is not implemented.

Renewable descriptors bind a stable opaque channel ID and exact source version and
size. The adapter owns its credentials. Renewal cannot retarget a source or rewrite
a media element's `src`. A successful transport renewal is not evidence of seamless
playback; M06/M07 must validate the actual backend. Original, remux, proxy and preview
have distinct identities. Capability reports separate sample kind, container,
codecs/profile, platform/backend, output and hardware decode. All platform decoder,
color, track, presentation and seamless-renewal results remain pending in M01.

| Target / path | Source implementation | Decoder / output evidence | Seamless renewal |
| --- | --- | --- | --- |
| Native CAS | Real pinned P08 reader; contract tests prepared | No decoder in M01 | Not needed for local pin |
| Unix ordinary file | Open descriptor + dev/inode/size/mtime/ctime version checks | No decoder in M01 | Not needed for local handle |
| Web/WASM | Byte adapter trait and realm-local compile contract; browser adapter belongs to M05/M07 | Pending real browser samples | Pending M07 stable-channel playback test |
| Catalyst / iOS | Shared Rust native source/control; platform bridge belongs to M04/M06 | Pending real AVFoundation/selected backend samples | Pending M06 resource-loader playback test |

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
CARGO_INCREMENTAL=0 cargo test -p weft-media --offline -j 2
CARGO_INCREMENTAL=0 cargo check -p weft-media --tests --target wasm32-unknown-unknown --locked -j 2
cargo fmt --all -- --check
```

The first native test command lets Cargo add the new workspace package to the
existing lockfile without a blanket dependency re-resolution. Once integrated,
use `--locked` for subsequent native test runs. `--test native_sources` selects the
real file contracts; `--test contracts` selects lifecycle/control/budget contracts.
The WASM `--tests` check also compiles a source retaining `Rc<Cell<_>>` and a local
future, without executing a browser. The coordinator must add `weft-media` to the
workspace architecture member/dependency allowlists (`weft-media -> weft-core`).

Native tests exercise real imported CAS bytes, pin release, local replacement,
multi-block reads, latest-seek rejection, cancellation/draining, budget pressure
and close errors. Backend-event contract tests are explicitly synthetic and are
not decoder/presentation measurements. WASM compilation is not browser execution.
This worker does not run builds, install dependencies, update the lockfile or commit;
the coordinator records actual command results before acceptance.
