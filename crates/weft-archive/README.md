# Archive page sources (M09)

`weft-archive` owns comic indexing, natural reading order, bounded encoded-page
reads, cancellation and reading windows. It does not decode images, render
pixels, write extracted files, import to CAS, or modify production storage.
This implementation is prepared for the integration owner's build queue.
Rustfmt/static inspection is not compilation, runtime acceptance, or display
evidence. The worker did not build, run tests, generate media, install tools,
update `Cargo.lock`, commit, or push.

## Public integration surface

```rust,ignore
use std::sync::Arc;
use weft_archive::{ArchiveFormat, ArchiveSession};
use weft_media::{MediaSession, MediaSource, WorkPriority};

// `source` is an existing pinned M01 byte source, not an unaccounted Vec input.
let media = MediaSession::open(source as Arc<dyn MediaSource>)?;
let archive = ArchiveSession::open(media, ArchiveFormat::Zip)?.wait().await?;
let first_index_page = archive.index_page(None, 128)?;
let info = archive.page_info(0)?; // natural-order rank
let encoded = archive.read_page(info.id, WorkPriority::Visible)?.wait().await?;
let page_source = encoded.into_source()?;
let page_media = MediaSession::open(page_source)?;
// In the integrated M08 build, this call is synchronous:
let image = weft_media::images::ImageSession::open(page_media)?;
image.probe().await?;
// M08 then owns actual platform metadata/decode and its own image generation.
```

- `ArchiveSession::open` synchronously admits an index reservation and returns
  `ArchiveTask<Arc<ArchiveSession>>`; `wait().await` completes actual indexing.
  Dropping or cancelling a task requests cancellation. Cleanup remains owned
  by its worker, even after the waiting future disappears.
- The archive owns the supplied source-only M01 session's lifetime. Do not
  attach an audio/video backend or issue M01 `Seek`. Immediate admission errors
  leave that session with the caller; failed admitted initialization closes it.
- `info()`, `page_info(rank)` and `index_page(cursor, limit)` expose exact encoded
  sizes and availability, not image dimensions. Index cursors are archive-bound;
  page IDs use original entry ordinals, so duplicate names remain distinct.
  Natural ranks may change across versions; entry identity includes the version.
- `PageId.archive_key` is a domain-separated BLAKE3 of archive identity/version,
  size and representation, independent of access-channel renewal. The page
  `SourceIdentity::Versioned` binds this key and original entry ordinal. It is
  not a claim that page bytes were imported as a verified CAS object.
- `PageBuffer::bytes()` and page source reads validate the archive reading
  generation and the original M01 lease. `into_source()` retains that same lease
  until the source and every other page/cache handle actually release it.
  A cache hit creates a handle in the current reader generation.
- `set_layout`, `go_to`, `turn`, `set_strip_window`, `reader_state` and `states`
  keep navigation and prefetch selection in Rust. Modes are single page, double
  page and vertical strip. Right-to-left reverses the double-page display pair;
  `Turn::Forward/Backward` are logical directions, independent of UI gestures.
  There is no separate cover-page rule. At the end a double-page turn clamps to
  the last page and can overlap the preceding spread. Strip visibility is a
  host-measured range of at most eight pages. Prefetch lists at most two adjacent
  ranks; the caller explicitly submits bounded `AdjacentPrefetch` jobs.
- Every navigation/layout change invalidates page handles and cancels active
  jobs, without changing the original source generation or evicting valid encoded
  cache data. An already delivered old handle remains charged but rejects reads.
  The state stream coalesces intermediate states and terminates after `closed`.
- `clear_cache()` releases only cache references. `close().await` cancels jobs,
  drains source I/O/decoder workers, and waits for all retained page leases.
  **Close M08/page sessions and release page handles before awaiting archive
  close.** `Drop` initiates asynchronous cleanup; use explicit close to observe
  preserved source/foreign cleanup errors. Calls after close are rejected.

M08 `probe`, `reserve_input`, `configure`, `begin_frame` and rendering remain M08
responsibilities. Its copied input and platform resources require their own
leases. Archive and page/image `MediaSession` budgets are independent, not a
global memory pool. Successful archive CRC validation, a PNG signature, or a
page source session opening never establishes successful image decoding.
The frozen M08 handshake adds no page-specific API or dependency. When replacing
the selection, call image `begin_close`, drain real pixels/input and image/page
sessions, then release remaining `PageBuffer`/page sources before awaiting
archive close. Already copied bytes require M08's own generation/close fence.
M08's `is_image_source(&MediaSession).await` is only byte classification; archive
pages can enter `ImageSession::open` directly. Its current TIFF probe uses bounded
range reads and the reason `MetadataOutsideProbe`; M09 does not substitute a
prefix-only image probe or decode metadata.

## Formats and implementation choices

| Input/target | Implemented path | Explicit limits |
| --- | --- | --- |
| ZIP/CBZ, native and WASM | Exact `rc-zip = 5.4.1`, Store/Deflate; incremental central-directory FSM over M01 `read_at` | Encrypted entries, other compression methods, oversized pages, invalid sizes/CRC and unsupported structures fail with typed errors. No full-archive memory input. |
| RAR4, native Unix with feature | Host libarchive; indexed names, bounded page cache, reopen/replay on a miss | RAR4 **solid is unsupported** in the inspected library source; actual host behavior needs the pinned public fixture test. |
| RAR5 including solid, 7z, native Unix with feature | Host libarchive with read/seek/skip callbacks; no shell commands | Runtime codec/library availability remains to be verified on each host. All misses report `SequentialReplay`, including non-solid input. No random-entry or bounded dictionary-memory claim. |
| RAR/7z on WASM, Windows, or without the feature | `ArchiveError::Unsupported` before admission | No renamed ZIP, format substitution, hidden extraction process, or download. |

Default features are empty. `native-libarchive` links the system `archive`
library; it never builds or vendors C. The adapter registers only the requested
RAR/RAR5 or 7z reader and the identity filter, validates the library's actual
format identifier, and never invokes a pathname extraction API. Filenames are
display metadata. Absolute/traversal/backslash/drive-like paths, resource forks,
non-image extensions and non-regular entries are excluded from the page index.
Passwords, multivolume archives and external filters are not supported.
An encrypted directory may fail open; otherwise encryption is exposed on the
page or when the mature decoder first discovers it.
Native replay advances directories and other non-regular entries through
libarchive's `archive_read_data_skip`, retaining their original ordinals. RAR5
rejects nonzero data reads on directories. Ordinary files, including non-image
and empty files, still take the existing decode/discard path so solid history,
declared-byte limits and actual discarded-byte accounting remain intact.

Natural comparison uses ASCII numeric runs without integer conversion, so
arbitrarily long digits do not overflow. ASCII case folds for comparison;
remaining UTF-8 bytes have deterministic order. Equal numeric/case comparisons
tie-break on the exact name and original ordinal. Locale-aware collation and
Unicode normalization are intentionally absent.

The [rc-zip FSM](https://docs.rs/rc-zip/5.4.1/rc_zip/fsm/index.html)
keeps async input in M01 instead of forcing a synchronous full-source reader.
Its metadata vector grows from parsed headers rather than reserving from an
untrusted declared entry count. We bound supplied index bytes before parsing,
then enforce admitted entry/name limits before publishing. Its transient parsed
record count can exceed 4096 within the input-byte limit; 4096 is the published
index admission limit, not a pre-allocation guard inside the dependency.
Native ZIP FSM steps use `spawn_blocking`; WASM processes bounded input/output
steps and yields the local executor between them. Hosts should run this in their
media Worker: an executor yield is not a guaranteed browser rendering turn.
An independent `crc32fast` comparison checks the central CRC even when it is zero.
Synchronous parser calls suppress the dependency's input-bearing TRACE events
with a scoped no-op subscriber; the host's surrounding subscriber is unchanged.

Fixed workspace references informed these choices: YACReader's libarchive
reader reopens for backward sequential access; OpenComic separates page cache
and partial extraction; Aidoku's ZIPFoundation adapter deals with archive entry
names without treating a normalized pathname as identity. The optional ABI
adapter follows the fixed libarchive `archive.h`, `archive_entry.h` and
`archive_read_open.3` contracts. A stable boxed `UnsafeCell` holds callback state;
callbacks are synchronous on one admitted decoder thread. Read buffers stay
alive until the next read callback or library teardown. No callback survives
`archive_read_free`, no raw pointer enters the public API, and callback panics
are contained. Dedicated decoder threads avoid waiting on their own host's
bounded blocking-I/O pool. The library can still spend time inside one C call;
cancellation is cooperative at callbacks/read boundaries, never a force kill.

## Budgets and cost reporting

| Scope | Limit/accounting |
| --- | --- |
| Published index | 4096 archive entries including skipped entries; 1024 UTF-8 bytes/name; 256 KiB total name bytes; index query at most 128 pages |
| ZIP index input | 512 KiB cumulative supplied bytes, at most 1024 FSM steps; includes tail/central-directory reads and repeated/lookahead bytes |
| Index reservation | 8 MiB M01 compressed lease for parser metadata and transient copies; retained until the last index worker/reference drops |
| Encoded page | 8 MiB after archive decompression; ZIP compressed member also at most 8 MiB; size and checksum verified before publication |
| ZIP decoder work | 32 KiB input/output steps; at most 8192 steps; compressed member size plus 256 KiB header/lookahead read allowance |
| Page reservation | Encoded size (minimum one byte) plus 512 KiB conservative scratch; retained for the whole page lifetime, including cache and page source |
| Page cache | At most four pages and 16 MiB of encoded payload; externally held pages stay charged after eviction |
| Concurrency | At most two page jobs per archive, one speculative decoder at a time, no hidden queue; M01 may return `Busy` earlier |
| Native work | At most 64 MiB source callback bytes/operation and 256 MiB declared/actual sequential member bytes; callback blocks at most 256 KiB |
| M01 archive session | Existing 32 MiB compressed / 128 MiB decoded / eight active-work / 512-resource budgets are unchanged; this crate allocates no decoded pixels |

The page reservation includes ZIP output sentinel, FSM input and managed scratch;
it is deliberately not reduced after decode. This reduces usable resident page
capacity but keeps a single prefetch lease plus one I/O slot. Cache eviction cannot
refund externally held buffers. A successful task waiter does not cancel its
returned lease; cancellation/late work cannot release storage before real drain.

`ReadCost.source_bytes` and `ArchiveInfo.index_source_bytes` count logical bytes
supplied through M01, not physical disk/network I/O or a CAS verification block's
entire underlying read. Cache hits report zero source bytes. Native reads report
replayed entries and discarded decompressed bytes. The native index scan can
also decode/skip solid data; its declared-total limit covers the whole archive.
The public libarchive API used here provides no solid flag or decoder dictionary
cap, so all native accesses are conservatively sequential, and
`decoder_scratch_bytes` stays `None`/JSON `null`, never zero. C library metadata,
dictionaries, allocator overhead and thread stacks are **not** proved to fit the
Rust reservations or a process RSS cap. These budgets are not decompression CPU
deadlines. Unknown/large dictionaries require a future isolated backend or
measured host policy; they must not be reported as bounded decoder memory.

## Prepared validation and public inputs

Tests construct genuine Store/Deflate ZIPs through the mature `zip` dev
dependency. Synthetic `.png` payloads in contract tests deliberately establish
archive byte behavior only. Contracts cover a thousand naturally sorted entries,
bounded/paged indexes, payload skipping, CRC corruption, invalid format, duplicate
identities, changed versions, page/source lease ownership, admission, explicit
and drop cancellation, late I/O, layout invalidation, close and cleanup failures.
`wasm_contract` checks a realm-local `Rc` source and the page-source integration
at compile time; it is not a browser execution test.

The real-input tests require explicit environment paths and fail if fixtures are
missing or hashes change. They never download, regenerate, copy, or mutate the
corpus. The M02 CBZ is 34,860 bytes with SHA-256
`0fda8da4a0a75021bf2b42a602f0cf9248eb7d71a283c54d25b08b729d177cd5`.
All four member sizes/hashes are asserted, including the 60-byte intentionally
invalid PNG whose archive CRC is valid. Its EXIF page remains unchanged for M08.

Public native fixtures are read in place from
`refer/media/komga/komga/src/test/resources/archives`, Komga revision
`7f71808798923f91c2166c21d1f70ee31934cd40`. That checkout's `LICENSE` is MIT,
Copyright 2019 Gauthier Roebroeck. No media is vendored in this crate. The hashes
below were obtained by read-only hashing, without running an archive decoder.

| File | Bytes | SHA-256 |
| --- | ---: | --- |
| `rar4.rar` | 9480 | `3bfecf28ef64855897e18e4b34063ac901d340a1646f18debbe2f14c5673d160` |
| `rar5.rar` | 3176 | `93fd366be38f8d06aaf245b820150a01c450ae706f8cf714aa1c58d269c6aede` |
| `rar4-solid.rar` | 3384 | `fb933983c66f6a457714972183e4d3eb64d11fcf1311423eea59bc889b41495d` |
| `rar5-solid.rar` | 3360 | `86d2d9caa117704c4592e53b2b467462d01da480582790df9756abda5d74e468` |
| `7zip.7z` | 3234 | `2e3d18828cbcdda1891f8ca287d4ec93cddc0051d2bfb1f9dbe19d92582a6200` |
| `rar4-encrypted.rar` | 3300 | `4eb73ca9d8efec41de745ef881ed7f3e405589b693bd8dccfabb2623b19f4bb9` |
| `rar5-encrypted.rar` | 3406 | `8a1caf6f36033bdf484c0e14278a186cb4de6217c8ba13021e641c2e6dfe0311` |
| `7zip-encrypted.7z` | 3258 | `9cded163a2dab7103abc43976e2bde57f5ae92dcbcaa70bf9c2b9ad662daccb3` |
| `zip.zip` (wrong-format test) | 3260 | `957ca9fa55d2ba6b4d9b522974597d7ef091c202d1cf6f8e15ae62e760249dd2` |

RAR4 solid is an expected typed rejection. The other native fixtures must really
decode on the tested host; unsupported codec/runtime failures are test failures
to report, not skipped successes. Encryption tests accept failure at open or
entry read but require the `Encrypted` error. RAR/7z fixture generation tools
were missing in M02; these existing public fixtures avoid needing a writer.

### Native RAR5 directory/payload regression (M09-R1-P1-01)

The fixed upstream input is
`refer/media/libarchive/libarchive/test/test_read_format_rar5_win32.rar.uu`,
libarchive revision `5ddc1d9822a390424ce5bd42f35e58acc9e88df4`.
Its original raw ordinal 0 is the empty directory `testdir`, followed by seven
ordinary BIN files. The upstream
[test_read_format_rar5_extract_win32 contract](https://github.com/libarchive/libarchive/blob/5ddc1d9822a390424ce5bd42f35e58acc9e88df4/libarchive/test/test_read_format_rar5.c#L829)
checks these entries and payload CRCs. The distribution's COPYING grants
BSD-2-Clause terms; the test source has Grzegorz Antoniak's 2018 BSD-2-Clause
notice. The UU file has no separate notice. No fixture bytes are vendored here.

The central owner restored the unchanged UU and independently read every
ordinary payload with official RAR 7.23. Evidence is under
`.artifacts/media-fixtures/m09-rar5-upstream-win32-v1/` in `source.json` and
`rar-lt.txt`. The source UU is 4,140 bytes, SHA-256
`6c8f491affa3d2a38dc5ff212ca319ef2dfccbf01c481a3aad479ee30808664f`.
The resulting RAR is 2,968 bytes, SHA-256
`f33f17c7b3f1a623bba4f81b41565860ae9f1589dfaf7386e62a520543390c49`.
The actual listing reports non-solid RAR5; ordinary members use -m3 and a
128 KiB dictionary. That fixture metadata is not a native decoder RSS bound.

| Raw ordinal | Original entry | Bytes | CRC32 | SHA-256 |
| ---: | --- | ---: | --- | --- |
| 0 | `testdir` (directory) | 0 | `00000000` | No ordinary payload |
| 1 | `test.bin` | 1200 | `7CCA70CD` | `588870a2dade35c2650fbb7898c9a9c7f21fce7c281198604e8d0c9737f2c375` |
| 2 | `test1.bin` | 4096 | `7E13B2C6` | `7d89f86f9f69d744ffff3fc043e15bf89fc3ffc134ffcbb31d164a99bb8b67b0` |
| 3 | `test2.bin` | 4096 | `F166AFCB` | `f81e6fceeeab366306b23466bf6bb3aac2875e0906dc20a8652be0696ceb15a2` |
| 4 | `test3.bin` | 4096 | `9FB123D9` | `5e621f2b6ce8fed758c3df8221f994eda55d1e432c7cc4349c34a30ec2e1c43d` |
| 5 | `test4.bin` | 4096 | `10C43ED4` | `2627f40180217252956edb9a426e8d3e344adaf89019d3bccbe04f6c3416dcdd` |
| 6 | `test5.bin` | 4096 | `B9D155F2` | `b0622b648b174abd9c5f3965155bbcc82c642f997ab8949add0a8632bf94e636` |
| 7 | `test6.bin` | 4096 | `36A448FF` | `0b79ce23670b7c2e5a0d4b62f0de7b0c745522be9ed6a9ec70da6991c2f010f2` |

`tests/prepare_rar5_directories.py` restores that exact UU with Python's standard
`binascii.a2b_uu` and checks both frozen source and RAR hashes. It invokes only
official RAR `lt` and `p`, verifies the eight original ordinals/types and seven
exact sizes/CRCs/SHA-256 values, and publishes a manifest after all checks.
It never creates, appends, renames, reorders or recompresses archive members,
and needs no M02 input. The earlier four-M02-member writer recipe failed the
required ordering and has been replaced. Its failed artifacts remain untouched.

Preparation requires explicit `--rar` and `--libarchive-reference` paths. The
central tool is `.artifacts/product-tools/rar-7.23/rar/rar`, from the official
[macOS ARM RAR 7.23 package](https://www.rarlab.com/rar/rarmacos-arm-723.tar.gz):
670,401 bytes, SHA-256
`68b393c000758d477fde43c955ff7542f12f76f3f5e87cdda923152fc791bd4d`.
The recipe installs/downloads nothing, never searches PATH, and ignores RAR
configuration. Relative arguments resolve from the workspace found through
the script's ancestors. Existing output directories and overlap with the
reference are rejected. A failed run retains diagnostics without a success
manifest. All outputs, including a copy of upstream COPYING, stay in a new
workspace .artifacts directory.

The recipe admits eight sequential RAR calls, each with a 20-second deadline
and at most 64 KiB combined output. Child-created files are capped at 128 KiB
through RLIMIT_FSIZE; the fixture bundle including its manifest is limited to
512 KiB. Tool hashing uses 64 KiB reads and a 64 MiB executable limit. No
process RSS or hard decoder dictionary-memory bound is claimed.

The private unit module `tests/native/rar5_directories.rs` is included by a
test-only hook in `src/lib.rs`. It calls the production `native::read_page`
function using original BIN names/ordinals and the real M01 LocalFileSource.
It reserves M01 output/scratch before decoding and retains the lease until
the returned payload is released. No public BIN API or fabricated image index
is introduced; an all-BIN archive still has no public image pages.

The two prepared contracts cover:

- Every BIN in forward and reverse raw order, exact size/CRC/SHA-256,
  `entries_visited = ordinal + 1` including the directory, and exact discarded
  bytes from all earlier ordinary BINs. Native calls are cold sequential reads.
- Retained output keeping its M01 reservation and preventing source close.
  Cancellation while a source future holds actual file bytes must leave that
  input charged until real I/O drains; close waits, closes the actual file once,
  and returns the M01 budget to zero. Native cleanup errors must remain absent.

These are native directory/payload boundary contracts. The unchanged
`real_inputs.rs` Komga PNG, RAR5 solid, cache and ArchiveSession close contracts,
M02 CBZ/page-source tests, and generic lifecycle tests remain separate required
integration evidence. Successful BIN reads do not establish image decoding.
The revised recipe and Rust unit contracts still require central execution;
the completed official RAR certification is only input evidence. P2's request
for stronger original Komga page manifests remains backlog.

## Integration owner's exact queue

Run after integrating this crate into the main Weft checkout and combining
manifest changes with M08. Do not build directly in the source-only worktree:
its nested fork checkouts are intentionally empty. Reuse the parent's selected
`CARGO_TARGET_DIR` and queue; do not create a per-worktree target. Commands below
run at the workspace root and select only M09. The first command resolves new
dependencies while reusing the main Weft lock; the worker did not run it. Inspect
the resulting lock diff to retain unrelated frozen versions.
The parent also needs to add `weft-archive` to `tools/quality.py` and its root
test fixture, allowing only `weft-media` and `weft-core` as workspace dependency
edges. Those workspace files are outside this worker's write scope.

For the selected P1 correction, the already certified v1 upstream RAR can be
used directly. The unit tests pin its size/hash in source; no caller-supplied
hash or image renaming is needed. After integration and central lock preparation,
this command runs exactly the two tests in the private directory module:

```sh
WEFT_M09_RAR5_DIRECTORY="$PWD/.artifacts/media-fixtures/m09-rar5-upstream-win32-v1/test_read_format_rar5_win32.rar" CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --manifest-path weft/Cargo.toml -p weft-archive --locked --features native-libarchive --lib rar5_directories:: -- --ignored --test-threads=1

WEFT_KOMGA_ARCHIVES="$PWD/refer/media/komga/komga/src/test/resources/archives" CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --manifest-path weft/Cargo.toml -p weft-archive --locked --features native-libarchive --test real_inputs public_ -- --ignored --test-threads=1
```

To validate the revised reproducible recipe, the central queue can run it before
integration from the worker source path. Use a fresh output; preserve the
existing certified v1 and all failed probe artifacts:

```sh
python3 .worktrees/weft-m09/crates/weft-archive/tests/prepare_rar5_directories.py \
  --rar .artifacts/product-tools/rar-7.23/rar/rar \
  --libarchive-reference refer/media/libarchive \
  --output .artifacts/media-fixtures/m09-rar5-upstream-win32-v2
```

The full original M09 queue remains below; the parent selects still-needed
checks and reuses valid evidence rather than repeating unaffected work.

```sh
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo metadata --manifest-path weft/Cargo.toml --format-version 1 > /dev/null
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --manifest-path weft/Cargo.toml -p weft-archive --locked --lib --test contracts -- --test-threads=1
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --manifest-path weft/Cargo.toml -p weft-archive --features native-libarchive --locked --lib --test contracts -- --test-threads=1
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo check --manifest-path weft/Cargo.toml -p weft-archive --locked --target wasm32-unknown-unknown --lib --test wasm_contract
WEFT_M02_CORPUS="$PWD/.artifacts/media-fixtures/m02-synthetic-v1" CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --manifest-path weft/Cargo.toml -p weft-archive --locked --test real_inputs m02_real_cbz -- --ignored --test-threads=1
WEFT_KOMGA_ARCHIVES="$PWD/refer/media/komga/komga/src/test/resources/archives" CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo test --manifest-path weft/Cargo.toml -p weft-archive --features native-libarchive --locked --test real_inputs public_ -- --ignored --test-threads=1
CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 cargo build --manifest-path weft/Cargo.toml -p weft-archive --features native-libarchive --locked --example archive_probe
```

The two native feature configurations check genuinely different admission paths.
Fixture tests use their own small-input contracts; the worker has not observed
their results. Keep the test fixture source unchanged while collecting evidence.
For the machine-readable driver, run the already built artifact, with build time
outside the sample:

```sh
"${CARGO_TARGET_DIR:?use the parent's existing shared target}/debug/examples/archive_probe" zip "$PWD/.artifacts/media-fixtures/m02-synthetic-v1/comic/pages.cbz" 4
"${CARGO_TARGET_DIR:?use the parent's existing shared target}/debug/examples/archive_probe" rar "$PWD/refer/media/komga/komga/src/test/resources/archives/rar5-solid.rar" 4
"${CARGO_TARGET_DIR:?use the parent's existing shared target}/debug/examples/archive_probe" 7z "$PWD/refer/media/komga/komga/src/test/resources/archives/7zip.7z" 4
```

Capture stdout under the parent's `.artifacts/` evidence directory. Success JSON
includes library version, source hash, exact page bytes/hashes, replay/cache cost,
observed budget snapshots and zero post-close resources. Hashing scans the whole
fixture separately from open/read timing. Page metrics stop at encoded readiness;
probe/decode/presentation are explicitly `not_run`. On failures the driver emits
`status: failed` and exits nonzero. It admits at most 16 page reports, uses two
Tokio worker/blocking threads, and writes no media or database.

New runtime dependency `rc-zip 5.4.1` is absent from this machine's existing Cargo
source cache and needs the parent's resolution/download queue. `zip 8.6.0` is a
dev-only writer; `crc32fast`, `blake3` and the async/runtime dependencies use the
existing ecosystem. `libc` supplies target ABI types. This machine's macOS/iOS
SDK stubs expose the required libarchive symbols; runtime version, actual codecs,
link success, native contract results and WASM compilation remain unverified.
No new tool install or public sample download was performed or required by the
prepared paths. M08 separately reports new `imagesize 0.14` and `tiff 0.11.3`
(codec features disabled) for the parent's combined lock generation.
