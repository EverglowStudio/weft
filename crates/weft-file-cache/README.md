# Native pinned random-read cache (file cache)

This native cache has passed 21 real storage/HTTP/lifecycle contracts and strict
package Clippy in the central checkout. Its separate measurement entry ran once
against the same test binary; that local sample is not a NAS throughput or
process-memory guarantee. The only review round had no selected findings.
WASM checking verifies target exclusion, not a browser disk-cache implementation.

Mount catalog/writeback consumers use the existing pinned file identities and cancellation token.
FSKit, NAS and product playback validation are separate integration stages. Exact
source, test, measurement and failure evidence is recorded in the workspace file cache
acceptance document.

## Public integration surface

`Manifest` and `CancellationToken` are re-exported from `weft_core`; no parallel
identity, network protocol, catalog reader trait, or cancellation type is added.
The token is exactly `weft_core::CancellationToken` (the existing UniFFI runtime
token). All APIs return `CacheResult<T>` with a typed `CacheError`.

```rust,ignore
FileCache::open(root: impl AsRef<Path>, limits: CacheLimits) -> CacheResult<FileCache>
cache.open_remote(expected: Manifest, peer: impl Into<ReadPeer>, ttl_seconds: u32) -> CacheResult<CacheReader>
cache.open_local(reader: FileReader) -> CacheResult<CacheReader>
cache.pin(expected: &Manifest) -> CacheResult<CachePin>
cache.coverage(expected: &Manifest) -> CacheResult<CacheCoverage>
cache.evict_unpinned(target_bytes: u64) -> CacheResult<u64>
cache.snapshot() -> CacheSnapshot
cache.begin_close()
cache.close().await -> CacheResult<()>

reader.manifest() -> &Manifest
reader.read_at(start: u64, end: u64, priority: Priority, cancel: CancellationToken)
    -> CacheResult<ReadTask>
reader.cancel_prefetch()
reader.begin_close()
reader.close().await -> CacheResult<()>
task.cancel()
task.cancellation_token() -> CancellationToken
task.wait().await -> CacheResult<ReadBuffer>
buffer.as_slice() -> &[u8] // also AsRef<[u8]>, len(), is_empty()
pin.manifest() -> &Manifest
```

An existing paired `Client` keeps its read behavior. To require a particular
HTTPS service, construct `ReadPeer::scoped(client, scope, expected_node_id)`
once and share that peer across the mount's readers. Construction validates the
inputs without contacting the peer. Opening a reader, accessing local CAS, or
reading a verified cache block needs no network. On the first cold block the same
client must Identify the expected app, workspace and node before requesting a
manifest, ticket or bytes. Concurrent misses share the attempt. Only success is
remembered for this peer's lifetime; a denial, outage or timeout fails the read
and leaves the mount usable for a later attempt. Closing the peer cancels that
same client; the cache owns no separate transport or background retry task.

Root open, reader open, pin, coverage and eviction are synchronous and belong on
a native blocking worker. They can acquire the disk-index mutex. `read_at` only
admits work; network and disk reads/writes run in the owned scheduler/workers.
Admission returns `Busy` immediately at a bound. `[start,end)` returns the first
complete verified 256 KiB chunk's intersecting slice, like CAS `FileReader`.
Advance by the actual returned length. Positive ranges never return zero bytes;
empty ranges, including EOF, are empty; reversed/out-of-bounds ranges fail.

Mount catalog/FSKit host integration pass the **opened ItemFile hash/size snapshot**, not a live Item lookup.
The catalog's canonical UUID, entry/occurrence identity and shared file FileId
stay with its independent open handle. Directory FileIds remain occurrence
specific. Replacement/unlink cannot retarget an existing reader.
Writeback can read a block, write that slice into its independently owned dirty work
file, drop the buffer, then continue. Local CAS may also use CAS directly.

`ReadBuffer` owns its resident budget and operation/pin until dropped. Do not
await reader close while retaining its buffers or an unconsumed successful
ReadTask result. Stop admission/cancel, drain/drop tasks and buffers, await reader
close (which releases the source descriptor and reader pin), then release the
catalog open handle. A separate cloneable `CachePin` protects rebuildable base
blocks independently; release it before awaiting cache close. A pin is not a
durable dirty/pending-publication record or NAS acknowledgement.

Dropping a task requests cancellation but the scheduler still owns actual I/O.
Dropping a close waiter does not abandon its shutdown. Repeated reader/cache
close retains the first real error; cancellation does not erase I/O/integrity
failures already produced during drain. Drop only requests cancellation; it does
not establish completed cleanup or durability.

## Actual source and storage contracts

Remote reads reuse `Client::connection()`, its authenticated default headers,
TLS trust and existing HTTP transport. `FileClient` supplies the bounded
WEFTFL02 `Manifest`/`ManifestPage` and `open_read` capability. The data plane uses
actual GET Range + If-Match, accepts only exact 206/ETag/Content-Range/length,
and verifies the complete returned chunk against its manifest-page BLAKE3 before
writing or returning any slice. No redirect or alternate origin is followed.
One 401/403 permits a coalesced same-hash ticket renewal and one retry. Every
renewal must preserve the pinned size/hash; another Item version is never read.
One 30-second deadline covers each miss's control/body operations. Client
lifetime cancellation interrupts remote operations. No ticket is persisted or
included in Debug output. Existing protocol/server trust binds root and chunk
table; WEFTFL02 is not a Merkle proof.

Opening a reader makes no content request and performs no whole-file scan.
Local reads retain and reuse the supplied real CAS FileReader, including its
existing CAS pin, and do not duplicate local CAS bytes into this cache.

Only a dedicated, exclusively owned cache directory is accepted. It contains
`format` (`WEFTRC01`), `cache.lock` (a lifetime OS lock), and `blocks/`.
Each `<hash>-<16-hex-index>.block` is a random block record: `WFCBLK01`, the
64-byte lowercase root, LE u64 size/index, 32-byte verified chunk digest, and
the exact chunk payload. The fixed header is 120 bytes. This deliberately stores
independent downloaded extents; it does not reuse contiguous `.part` progress.
No sparse-file length or high downloaded offset implies a completed prefix.

Writes reserve record bytes, write a `.pending` file, sync data, rename in the
exclusive root, and sync the directory before publishing the in-memory record.
Cancellation before publication leaves no advertised block. Failed cleanup
remains pessimistically charged. Recovery only discards this format's bounded
private pending files; it loads bounded record headers and rehashes payloads on
each actual read. Wrong/truncated/corrupt data fails explicitly. Unknown formats,
foreign names, CAS/dirty roots and symlink entries are refused, not migrated or
swept. This is a rebuildable cache, not a write-ahead log for user data.

`CacheCoverage` separates `cached_bytes`, `cached_blocks`, `contiguous_bytes`
and `all_blocks_cached`. It describes recorded extents, not a whole-root health
scan or a published CAS Ready state. Partial, failed or cancelled requests cannot
manufacture absent extents. This crate does not publish objects/Item availability,
perform formal-CAS GC, or expose a supposedly complete file path.

## Bounds, fairness and cancellation

- Defaults: 2 GiB record bytes, 8 MiB resident reservation, 8,192 records. Record
  count is configurable up to 65,536; metadata traversal remains bounded. Disk
  bytes include headers and staged reservation, not filesystem allocation
  granularity/directory overhead. OS ENOSPC remains a real retained I/O error.
- At most 128 readers, 256 independent retention claims, 64 requests including
  returned buffers (32 foreground, 16 prefetch, 16 background). Four jobs run at
  once; non-foreground jobs use at most two slots, prefetch at most one.
- Scheduling rotates Foreground/Foreground/Prefetch/Background with FIFO within
  each class. A long background fill must request successive bounded blocks; it
  cannot hold an entire-file queue slot. Non-foreground data may consume at most
  half the resident budget, preserving foreground admission under background
  pressure. Busy is explicit, never resolved by increasing limits dynamically.
- One block job per hash/index deduplicates concurrent reads. A foreground
  waiter promotes queued shared work. Cancellation of one observer leaves other
  owners live. After an already-cancelled running job, a new waiter starts only
  after that job has really drained, with a fresh cancellation scope.
- `cancel_prefetch` replaces only this reader's prefetch token; foreground and
  background reads are independent. In-flight blocking I/O is awaited, never
  treated as stopped when a cancellation bit changes. HTTP body ownership is
  dropped on cancellation; this does not claim acknowledgement of every remote
  server-side disk operation.
- Each block reserves `2*256 KiB + 16 KiB` for payload/copy/manifest allowance;
  the charge remains while any coalesced returned buffer is alive. Returned
  buffers do not expose a clonable uncharged Bytes escape. Caller copies, HTTP
  implementation buffers, filesystem/OS cache and process RSS are separate.
- Eviction is cache-record LRU and skips all reader/explicit pins. Capacity with
  only pinned victims is Busy. Dirty, pending-publish and formal CAS paths are
  outside this root and never candidates; no automatic GC of old data exists.
  A pin retains every cached block of its hash. Reading more new blocks of a
  still-open version than the configured disk/record capacity returns Busy;
  there is no uncharged bypass or eviction of that version's earlier blocks.
  Hosts must account for this bound when choosing their fixed cache allocation
  and retention lifetimes; large-file/NAS product behavior still needs FSKit host integration/file integration.

The existing CAS FileReader/WEFTFL02 contract supplies integrity and descriptor
identity. The mature [rclone VFS cache](https://rclone.org/commands/rclone_mount/#vfs-file-caching)
documents separate downloaded extents, memory/disk readahead, and open-file
retention; file cache uses those distinctions with fixed Weft chunk verification and
hard admission. It does not import rclone, invent a second route service, or
reuse rclone's potentially soft disk quota.

## Central verification handoff

Only the integration owner registers `crates/weft-file-cache` in workspace
members and resolves the lock. Dependencies reuse versions already in the e705
workspace; no root manifest/pin/lock was edited by the worker. Native only:
WASM sees an empty crate and no native dependency surface, not a browser disk
cache. FSKit platform experiment's released `experiments/fskit-gate` is a platform reference; file cache does
not change or claim that mounting/players/NAS consume this cache yet.

From the centrally integrated Weft checkout and existing assigned target:

```sh
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked -p weft-file-cache --test cache_contract -- --test-threads=1
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo clippy --locked -p weft-file-cache --all-targets --no-deps -- -D warnings
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo check --locked -p weft-file-cache --tests --target wasm32-unknown-unknown
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --locked -p weft-file-cache --test cache_contract random_read_measurements -- --ignored --exact --nocapture --test-threads=1
```

Behavior tests use the real FileStore/FileHttp/FileService on an actual loopback
TCP listener and a temporary cache directory. Fault injection changes actual
Range responses or gates real body delivery; it is not a replacement file RPC.
There are 21 prepared correctness tests and one ignored measurement entry.
They cover sparse coverage/reopen; complete-block validation and response faults;
real ticket expiry; same-block deduplication and observer isolation; foreground
progress under blocked background work; prefetch replacement; request/resident
bounds; dropped observers/close waiters; returned buffers and explicit pins;
queued blocking-worker drain; disk failures and corrupt hits; format refusal;
and local CAS/dirty separation. Their presence does not imply that they passed.
The optional measurement fixes a 32 MiB source and 64 distinct even 256 KiB
blocks in the order `((i*37+11)%64)*2`, reading 4 KiB at offset 31 in each block.
It emits raw phase durations and observed requests. Fixture construction and
CAS's import scans are outside timing; open, cold random,
warm, sparse reopen and close are separate. No force-dropping OS caches, derived
p95, or logical-budget-to-RSS equivalence. Central collection must attach actual
revision/dirty, tool versions and process measurements. Localhost HTTP success
does not prove NAS, FSKit, IINA, QuickTime, or file integration product closure.
