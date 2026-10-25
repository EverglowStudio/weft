# weft-writeback

Native disk writeback for one fixed canonical file open, backed by node-local
SQLite. Central macOS validation passed all 14 writeback contracts, including
seven owned subprocess SIGKILL boundaries, five new CAS sealing contracts and
two existing disk contracts. Strict package Clippy and the affected core test
also passed. The sole review's selected initialization-durability repair is
included; the original failures and exact validation scope remain in the
historical writeback validation archive (not shipped in this repository).

These results validate the native module composition, not mounted FSKit writes,
Linux/NAS product execution, physical power loss or large-file performance.

## Boundaries and integration

- Supported hosts are native Unix (macOS/Linux) with SQLite. `create_schema`,
  validation and runtime open reject non-SQLite. There is no PostgreSQL catalog,
  mount schema or mount initialization. NAS/cloud nodes receive published
  versions through Item storage/organization synchronization business sync and the existing file pipeline.
- The host explicitly initializes this module in a new SQLite transaction with
  `create_schema(&tx)`, and initializes mount catalog with `CatalogStore::initialize`.
  Runtime open only validates the existing format. Missing/old layouts fail;
  there is no implicit DDL, compatibility layer or migration.
- `Writeback::open(Arc<Store>, FileStore, dirty_root, Limits).await` owns one
  private, marked dirty root and its native exclusive lock. Choose a directory
  separate from CAS, file cache cache, mountpoints and user files. Node identity and a
  format marker bind the root to the same platform Store. An unmarked nonempty
  directory or missing SQL ownership with existing payloads is rejected.
- mount catalog/file cache and this crate share the same Weft source. The upstream CAS owned-file
  seal method and its separate disk contracts are part of this implementation.

## Fixed opens, bounded writes and sealing

`open_write(OpenWrite, Source, CancellationToken)` returns `Task<WriteHandle>`.
`OpenWrite` binds the caller's never-reused session UUID, Item space, canonical
UUID and initial `ItemFile` (including `media_type`). `Source::local(FileReader)`
and `Source::cached(CacheReader)` consume a pinned immutable base reader.

Opening a writable session materializes the base **once** into a private disk
work file. Every source read is at most 256 KiB and advances by its actual
returned length. Cache buffers are copied and dropped before reader close,
including cancellation/error paths. The file cache reader pins all cached blocks for
its hash: a base exceeding its cache budget can return Busy during hydration;
there is no eviction of pinned bytes or unbudgeted passthrough. An interrupted
Initializing session retains its reservation and is restarted using the same
base. Already hydrated sessions use `resume(session_id)` after reopen without
contacting the base reader or NAS.

`WriteHandle` has:

- `write_at(operation_id, offset, Bytes, token)` with at most 256 KiB per call;
  admission copies only this bounded payload, not an arbitrarily large backing
  allocation retained by a small `Bytes` slice.
- `truncate(operation_id, size, token)` with POSIX grow/shrink/zero-hole behavior.
  Empty writes do not extend the file. Size/offset arithmetic and dirty budgets
  are checked before mutation.
- `read_at(start, length)` returning up to 256 KiB of the current work file;
  reads at or past EOF return an empty buffer.
- `close(operation_id, token)` freezing that session, sealing into CAS CAS,
  committing mount catalog/Item storage/writeback metadata and returning a `FileReceipt`.

All asynchronous admissions return `Task<T>`; call `wait().await` for the result
and use `progress()` for a watch receiver containing only the latest phase and
byte count. The queue holds at most 16 waiting operations, plus one executing
operation. The worker serializes disk ownership; admission locks are held only
around nonblocking `try_send`, never over I/O, SQL, callback work or `await`.
Long hydration/sealing occupies this worker; it is not a per-file parallel I/O
scheduler. The host must keep mount syscalls outside catalog/transaction locks.

Close is terminal for the shared session, including cloned handles. The host
must coordinate its native writable FD count before sealing. Namespace rename
or temp replacement never changes a handle's canonical UUID or work path.
Mount catalog changes graph edges; the new canonical has a different session. Existing
handles continue to read their own object even after replace/unlink. A new
write session uses a new UUID and the newly opened immutable version.

The CAS `seal_owned_file_cancellable(source, token, progress)` hook is called only
after `Dirty -> Sealing` is committed, while the exclusive root lock and serial
owned worker prevent later source mutation. The caller keeps the work file
through publication and remote acknowledgement. New content uses one sequential
copy/hash pass, bounded by CAS's 256 KiB scratch buffer. It does not reread the
source or new blob; writeback does not immediately call `ready_path` or import again.
Ordinary CAS import retains its two extra full verification reads. Existing or
raced-in same-hash objects still receive CAS's full no-clobber validation (which
can read an existing object during preflight and again on a raced/existing
destination); retries/deduplication therefore have additional read cost.

Progress is not a durability receipt. Tokens are checked before admission work
and at hydration/sealing block boundaries. After a small redo intent is durable,
that write/truncate drains to its persistence boundary even if its token or
observer is dropped. CAS success is recorded as PendingPublish before a later
cancellation is returned. The same close UUID resumes a Sealing/PendingPublish
session; a different UUID conflicts. Once the object name is published, existing
CAS durability cleanup completes regardless of a racing cancellation.

## Durable state and recovery

Each write/truncate uses an immutable bounded redo payload and a stable operation
UUID. File bytes are not stored as JSON or as a provider/job payload.

1. SQLite Immediate commits a Preparing record, the Applying session and its
   quota reservation. The work file is still unchanged.
2. The redo payload and dirty directory are fsynced; a second transaction records
   Ready. Truncate has no payload.
3. Positional write or `set_len` changes the work file, followed by `sync_all`.
4. One transaction records Applied, the new durable revision/size and the
   idempotency receipt. Only then is success returned. Dirty is itself the
   recoverable pending-seal fact; it is not CAS Ready or a NAS acknowledgement.

Before touching a work file, Ready is committed. Recovery can abort an incomplete
Preparing payload because no work-file mutation was allowed in that state. A
complete Preparing payload is synced and may be completed even if the old caller
never saw success. Ready requires valid redo bytes and replays idempotently; a
missing/corrupt Ready payload fails closed and preserves resources. Applied
receipts make a repeated old operation return its old result without overwriting
later edits. UUIDs must never be repurposed for a different request.

Runtime open owns recovery and scans SQL metadata with pages of at most 128.
An epoch updated while holding the root's native lock fences stale SQL writers.
Every changing transaction begins SQLite **Immediate before receipt or expected
reads**, matching Item storage's actual cross-connection database lock. Publication does:

`root fence -> mount catalog expected-file/receipt hook -> Item SetFile + Ready -> writeback Published/pending-sync -> COMMIT`

Any error rolls back the whole transaction. No filesystem work or mount syscall
occurs inside it. A CAS-success/SQL-failure window preserves the work file and
Sealing/PendingPublish record. A competing canonical version produces Conflict
and retains accepted local edits for the host to resolve; it never overwrites
the winning version. Unknown SQL commit outcomes return `Uncertain`, and mutation
stops until explicit recovery/reopen reconciles mount catalog's exact `file_receipt` with
Writeback state. If a process dies after CAS publication but before its SQL fact, retry
can repeat the one-pass seal of the retained work file and verify the existing
object. A lost worker reply is also not success.

`list`/`snapshot` expose recoverable sessions. `mutation_receipt` after recovery
returns the original Applied receipt, Cancelled for an aborted Preparing record,
RecoveryRequired for a pending boundary, or None if it was never admitted.
Recovery never initiates a remote transfer or invents an ACK.

### Initialization sync retries

Every root open syncs the root's parent, the validated owner file and the dirty
directory, including when those paths already exist. Ownership is accepted only
after all three barriers succeed. Complete owner JSON left by an earlier failed
sync keeps its identity; existence or parse success never substitutes for sync.

Recovery syncs both the file and directory for existing Initializing work before
allowing further admission. Missing work may still be retried because no write
was admitted, but recovery never marks a partial file Dirty. `open_write` must
rehydrate the same session from its pinned base and sync the resulting file and
directory before committing Dirty. Any sync failure keeps initialization
unsuccessful. Explicit recovery retains the original runtime close error.

The original review inputs and repair manifests are retained in the workspace
artifacts and writeback acceptance record. The verified composition uses mount catalog's strict
SQLite schema 2 and the file cache pinned cache; none of those historical manifests is
rewritten to imply validation of a later dependency revision.

## Retention, quota and shutdown

`Snapshot::published_receipt() -> Result<Option<FileReceipt>>` projects the
original receipt for `Published` and `Retiring` through the existing receipt
decoder. Other phases, including `PendingPublish`, return `None`; malformed
published fields retain the original typed error. This pure projection does
not query the current Item, perform SQL, acknowledge anything, or add an
original-transaction version vector to the persisted receipt. A coordinator
still verifies exact remote bytes before calling `acknowledge`, and must await
the separate `retire` operation subject to the original pin checks.

Limits bound logical work-file lengths, retained redo payloads, session count
and durable operation records per session. Sparse holes are conservatively
charged by logical length. During an unconfirmed shrink the old length remains
reserved. CAS staging/publication needs separate real disk space; the dirty
quota is not a free-space promise. I/O errors retain their original causes.

`checkpoint(session_id)` removes only redo payloads whose work-file fsync and
Applied SQL commit already succeeded. It fsyncs the removal before releasing
the quota, and retains operation receipts. Hosts should checkpoint between write
batches before exhausting the redo budget. Dirty work files, unacknowledged
versions and pins are never evicted to satisfy capacity.

`Published` means local mount catalog/Item storage/writeback commit, with a durable pending-sync fact.
The sync owner calls `acknowledge(session_id, exact_receipt)` only after a real
remote ACK. `retire(session_id)` additionally requires no live `WriteHandle` or
independent `DirtyPin`. It marks Retiring, deletes only that session's owned
work/redo names, fsyncs the directory, then releases SQL quota. A partial cleanup
remains retryable after recovery; it cannot report successful retirement early.
CAS/cache/user paths are never deleted. Explicit retirement ends the session's
idempotency window; never reuse its UUID.

`begin_close` stops admission. `Writeback::close().await` drains accepted I/O and
SQL work, releases the root lock and returns the retained first worker failure.
It is repeatable and safe to stop observing. It does not automatically seal every
open session or clear dirty data. Runtime close invalidates all of its handles;
already returned `Bytes` remain ordinary independent buffers. Dropping the last
runtime/handle stops admission and lets its worker drain, but only explicit close
observes the outcome. A recovered failure still remains visible at runtime close.

## Validation and remaining integration

The writeback library has 14 ordinary contracts and one ignored child entry invoked
only by its bounded parent test. They use real temporary disk files, SQLite,
CAS readers/CAS, mount catalog catalog operations and file cache local-reader ownership:

- Random writes across 64 KiB/256 KiB boundaries, shrink/grow/holes/empty write,
  shared canonical aliases, close receipts and local Ready/pending facts.
- Dropped write/close observers, repeated runtime/session close, bounded queue
  admission behind an independently held SQLite writer lock.
- Two independent Store connections competing with publication; genuine SQL
  failure after catalog, SetFile, Ready and writeback writes rolls back all of them
  while retaining the already sealed CAS object and dirty work.
- Dirty/redo quota, checkpoint, pins, actual ACK gating and retryable cleanup;
  cancellation, source reader/pin release and unmarked-root isolation.
- mount catalog temp replacement and unlink with old/new canonical handles preserved.
- Three additional initialization contracts cover root-parent, owner-file,
  owner-directory, work-file and work-directory sync failures before their
  respective syscall. They retry visible paths with the failure still armed,
  exercise explicit recovery and fresh Store/runtime reopen, preserve the
  same session and revision zero until hydration succeeds, then perform only
  truncate and reopen to verify its bytes and durable receipt. There is no redo
  write to conceal a missed initialization directory sync. The original eleven
  contracts, assertions, parallel execution and kill deadlines are unchanged.
- Seven separate child SIGKILL points: after intent, Ready, work-file fsync,
  Applied commit, CAS success, before publication commit, and after publication
  commit but before the observer gets its result. The parent waits for a marker,
  kills/reaps only its child, reopens and checks exact bytes/receipts.

ENOSPC, initialization sync failures and lost fsync/cleanup outcomes are explicit
test-only fault injection. Initialization controls belong to each owned disk;
they do not mutate process-global state or serialize otherwise parallel tests.
They are not evidence from a physically full filesystem, an actual failing
storage device or power loss. SQL failure is a real SQLite error deliberately
issued inside the same transaction. Kill tests cover worker-process boundaries,
not an FSKit extension kill, a lost extension/backend callback transport reply,
or uncertain catalog-rename directory fsync. Those remain mount publisher/FSKit host integration composition
conditions. There is no mounted production writeback, player, NAS/PG receiver,
large-file capacity/performance or power-loss acceptance yet.

The five new CAS contracts cover empty/multi-chunk copy and progress, cancellation
before publication with retry/reopen, immutable old readers and deduplication,
existing corrupt objects without repair, and source identity rechecks. Existing
CAS no-clobber/raced-target and interrupted-publication contracts remain relevant.
All five new and both existing disk contracts passed centrally; their results
do not imply mounted or remote publication acceptance.

Run these from the integrated checkout using one shared build queue. Do not run the ignored child alone
or use `--ignored` for the full suite; the parent supplies its owned fixture and
kill/reap deadline. Preserve normal parallel test execution.

```sh
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked --manifest-path Cargo.toml -p weft-core --test files_owned_seal
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked --manifest-path Cargo.toml -p weft-core --lib files::disk::tests
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked --manifest-path Cargo.toml -p weft-writeback --lib
```

Record the integrated source revision/dirty state and artifact identity with the
central logs. Central source hashes, commands, original failures and results are recorded in
the historical writeback validation archive. The single source review is complete;
no further review was started. To select only the
three added initialization sync regression contracts, use the same environment and manifest with
`-p weft-writeback --lib contracts::initialization::`. The full library command
above still includes all fourteen ordinary contracts and the parent-owned kill
scenarios; a focused filter does not replace that suite.
