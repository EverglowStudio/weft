# Native graph mount catalog (P13 / P16 candidate)

The released P13 baseline is `4f64a2c766934834712da1966f4a6692e6b2c165`.
Its 17 native contracts and strict Clippy passed centrally. This source-only P16
candidate adds callback-driven staging, projection replacement and reconciled
abandonment. It has not been built, tested or mounted by this worker; P13 results
are historical evidence, not validation of these new paths. All P16 changes share
the publisher's single review and central verification queue.

The crate projects existing P10 Folder/File Items and Entry edges into lazily
realized paths. It stores a node-local applied catalog, durable publication
intents and idempotent receipts on the existing platform Store connection. It
does not mount a filesystem, serialize document bodies, read media bytes, own a
storage actor, or run background work. P16 supplies the actual OS publisher.

## Initialization and database ownership

`CatalogStore::initialize(&Store).await` explicitly creates a fresh catalog
domain. `CatalogStore::open(&Store).await` strictly opens an existing domain.
Both reject non-SQLite backends. NAS/cloud PostgreSQL nodes receive published
business versions through P10/P11 and the file pipeline; they do not initialize
this local mount domain. The crate exports no API on `wasm32`.

Schema version 3 owns eight tables: `weft_mount_metadata`, `weft_mount`,
`weft_mount_entry`, `weft_mount_object`, `weft_mount_intent`,
`weft_mount_receipt`, `weft_mount_name_binding` and `weft_mount_stage`. Initialization uses SeaORM
schema generation and SeaQuery indexes. Existing tables are validated, never
repaired or migrated. Strict open
checks the version, required columns and exact definitions of all eighteen required
indexes. A missing, partial, old or differently indexed layout returns `Schema`.
Ordinary reads never create tables or indexes.
Versions 1 and 2 are explicitly rejected by this candidate. There
is no upgrade path that rewrites an existing catalog during open.

The two additional indexes on the existing P10 edge projection are explicitly
constructed with SeaQuery:

- `weft_mount_graph_name`: `(app_id, workspace_id, parent_id, alive, name, edge_id)`.
- `weft_mount_graph_id`: `(app_id, workspace_id, parent_id, alive, edge_id)`.

Queries select bounded metadata from real P10 Item/Entry projections. This crate
does not copy platform schema, CRDT checkpoints or the full graph. Public
`CatalogStore::new(&Store)` constructs a handle without DDL or validation; use it
only after explicit initialization/strict open of that same Store.

`CatalogStore::begin().await` uses the same SeaORM transaction mode as P10:

```rust,ignore
connection.begin_with_options(TransactionOptions {
    sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
    ..Default::default()
}).await
```

SQLite acquires the real cross-connection write reservation before any expected
value or receipt read. A process-local mutex or P10's SQLite `lock_space` SELECT
does not replace this requirement. Borrowed transaction hooks cannot inspect how
the caller began the transaction: the caller must use Immediate, the same Store
database, and roll back the entire transaction after any error. No PostgreSQL
guard or platform public locking API is added.

## Identity and directory operations

| Identity | Meaning and lifetime |
| --- | --- |
| Canonical Item UUID | Graph object identity; in-place file writes affect every alias of that canonical object. |
| Entry UUID | One authoritative graph edge. Unlink removes that edge, not the canonical object or another edge. |
| `OccurrenceId` | Durable mount-local realized path identity. A shared directory has a different occurrence under each realized parent. |
| `FileId` | Ordinary-file aliases of one canonical UUID share one mount-local inode identity. Directories and cycle links have their own FileId per occurrence. |
| `EntryStamp` | Occurrence ID plus applied revision, used for exact source/destination preconditions. |
| `content_revision` | Shared file content/attribute revision, separate from path rename/unlink revisions. |
| Directory `through` | Opaque Entry UUID + occurrence tie-break cursor bound to mount and parent; never an inode number. |
| `CatalogCursor` | Graph journal epoch/position acknowledged by applied or explicitly abandoned publications. |
| Open `ItemFile` | Immutable hash/size/media-type snapshot; subsequent replacement cannot retarget an existing reader or write session. |

The main methods are `create_mount`, `get`, `file`, `lookup`, `page`, `desired`
and `realized`. `MountConfig` selects an existing canonical Folder as root and an
explicit maximum number of realized entries. Root occurrence/FileId is 2;
`lookup("..")` at root returns root. Other directories return their actual
occurrence parent. No complete path string or transitive graph closure is stored.

An edge back to an ancestor canonical folder is a `CycleLink` with a relative
target (`.`, `..`, `../..`, and so on), and is never enumerated as a directory.
`desired` computes classification and targets from the current realized ancestor
chain. P16 reconciles affected realized occurrences after graph/path changes,
including cycle links below moved directories. Applied entries change through
explicit operations/receipts; lookup does not silently rewrite an old snapshot.

Names use NFC. Presentation names are at most 255 UTF-8 bytes. A literal `~` is
escaped as `~~`; colliding names and overlong graph names receive a stable Entry
UUID suffix starting with 8 hexadecimal characters, extended in steps of four
until unique. Truncation preserves UTF-8 and escape units. Names depend on the
authoritative sibling graph, not enumeration/materialization order. The suffix
namespace also permits lookup before enumeration. Empty, dot, dot-dot, slash and
NUL names are rejected for mutations.

`page` orders by immutable Entry UUID with an occurrence tie-break for simultaneous
old/new staging slots, independently of graph UI order. It merges
at most two SQL pages of `limit + 1` candidates, realizes only returned fresh
entries, and does not retain OS lookup references. A still-applied destination
shadows an unpublished replacement. Such candidates advance the cursor and can
produce a short page; callers continue while `has_more` is true. Cursors describe
live keyset traversal, not a frozen concurrent graph snapshot.

`rename(&Store, &RenameEntry)` and `unlink(&Store, &UnlinkEntry)` use actual P10
mutations, catalog changes and an operation receipt in one Immediate transaction.
Use the same Store passed to the catalog. Rename/move preserves the source edge,
occurrence and FileId. `replace: None` requires absence; overwriting requires the
exact destination stamp. An unvisited graph destination is not permission to
overwrite it. Nonempty directory replacement/unlink fails explicitly.

Temp-file replacement unlinks the destination edge and moves the source edge.
The replacement keeps the source canonical/FileId; other aliases of the old
canonical remain, and an old open reader retains its old bytes. Renaming between
two links to the same ordinary canonical file is a no-op. An edge shared through
multiple directory paths still has one graph identity: P16 reconciles its other
realized occurrences. The local callback updates the occurrence it operated on.

For an exact replacement of an NFC-conflicting name, the occupied check resolves
the selected displayed path and exact target stamp. A different suffixed sibling
is retained. If the surviving source edge would generate a different suffix,
the same transaction binds its selected display name in this mount's private
catalog. The binding includes the raw graph name and canonical parent; unrelated
graph renames/moves do not carry it into a different namespace. It is created
only for an already-realized source and selected target, with at most one row per
realized edge. Indexed lookup/desired queries honor it after reopen. No full-graph
rename or path expansion is performed. Absence still checks unvisited raw-name
occupants, and every successful local rename must keep the requested display path.

## P15 atomic file publication

The frozen consumer types are in `src/types.rs`; ItemFile is the existing P10
type, with `media_type` (not `mime_type`). String identities below are canonical
UUID strings.

```rust,ignore
FileCommit {
    space: ItemSpaceKey,
    operation_id: String,
    canonical_item_id: String,
    expected_file: ItemFile,
    new_file: ItemFile,
    dirty_session_id: String,
    durable_revision: u64, // nonzero
}
FileReceipt {
    operation_id: String,
    canonical_item_id: String,
    file: ItemFile,
    catalog_revision: u64,
}

catalog.commit_file_in_transaction(&DatabaseTransaction, &FileCommit).await
    -> CatalogResult<FileReceipt>
catalog.file_receipt(&FileCommit).await -> CatalogResult<Option<FileReceipt>>
```

P15 finishes all file/network I/O, data fsync and immutable CAS sealing before
beginning the transaction. The agreed order is:

1. Begin SQLite Immediate; acquire P15's durable root fence.
2. Call the P13 hook. It checks exact idempotent payload/receipt, rechecks the
   current graph `expected_file` and already-applied alias versions, updates the
   shared file objects/alias attributes, and records the catalog receipt.
3. P15 calls P10 `item_mutate_in_transaction` with the same command UUID for
   `SetFile`, then `item_record_file_fact_in_transaction` for `Ready`.
4. P15 writes its session/dirty/pending-publication facts and commits that same
   transaction. Any error rolls back all candidates and preserves dirty bytes.

P13 does not issue a duplicate SetFile or Ready mutation. The receipt binds the
whole request, including dirty-session identity and durable revision. Identical
retries return the same receipt; changed payloads, a deleted canonical, or a
changed expected file return `Conflict`. The hook updates all realized aliases
in mounts for that Item space, while old open snapshots remain immutable.

After an uncertain commit, stop the affected P15 admission and query
`file_receipt` with the exact original request after reopening. A returned receipt
can establish the transaction outcome only because P15's publication and session
facts were committed in that same transaction. It is not permission to discard
dirty state after an unrelated/partial transaction. P13 does not select a new
canonical by path for an old open FD.

## P16 publication and close boundaries

The current mounted publisher uses these shared APIs (actual DTOs are in
`src/types.rs`; there are no platform/network traits):

```rust,ignore
catalog.prepare_staged(&PublicationIntent).await -> CatalogResult<StagedPublication>
catalog.staging(mount, operation).await -> CatalogResult<Option<StagedPublication>>
catalog.publication_callback(mount, operation, &PublicationCallback).await
    -> CatalogResult<PublicationCallbackResult>
catalog.abandon_staged(&AbandonStaged).await -> CatalogResult<AbandonmentReceipt>
catalog.supersede(&original, &successor).await -> CatalogResult<PendingPublication>
catalog.realized_children(mount, parent, after, limit).await -> CatalogResult<Vec<Entry>>
catalog.observed_directories(mount, after, limit).await -> CatalogResult<Vec<Entry>>
catalog.occurrence(mount, parent, edge).await -> CatalogResult<Option<Entry>>
catalog.applied_lookup(mount, parent, name).await -> CatalogResult<Option<Entry>>
```

Preparation owns only an Immediate transaction and returns before any syscall.
P16 owns the mounted directory FDs, inode/device/type checks, syscall futures and
callback admission. At native handler admission it captures a ticket containing
session UUID, operation UUID, monotonic step and exact callback operands. It must
seal the old ticket and join issued syscalls plus admitted callbacks before
reversal or supersession. A delayed callback must not be classified using a newer
ticket. This crate verifies durable payload, phase and actual callback operands;
it cannot prove a kernel syscall or drain from SQL.

`TemporarySlot::{Single, New, Old}` is shared by both sides:
`temporary_name(operation, slot)` creates `.weft-publish-<UUID>`,
`.weft-publish-<UUID>-new`, or `.weft-publish-<UUID>-old`.
`temporary_operation(name)` returns the exact `(operation, slot)` only for a
canonical UUID and known suffix. The entire `.weft-publish-` prefix is reserved
for ordinary mutations. A legitimate graph name with that prefix displays as
`.weft-publish~-...`, using the same NFC, doubled-literal-tilde, UTF-8 limit and
stable collision suffix implementation as every other name. UUID probability is
not a namespace-collision policy.

### Single-slot changes

A new Put reserves a real occurrence/FileId before an exclusive create/mkdir or
symlink syscall. It is invisible in `Reserved`. The exact real `Create` callback
makes only the temporary name `Materialized`; final real `Rename` installs the
desired entry and records its receipt in one transaction. An existing visible Put
or Remove first renames its source into the single slot. Remove ends with actual
unlink/rmdir. A restored ordinary tombstone uses Create, not a rename of a missing
source, and keeps its original identity. The same-kind Put path cannot change a
physical type or symlink target.

When a Put replacement is a second regular-file alias with the same canonical
FileId, `rename(temp, final)` is a POSIX no-op. The terminal operation is instead
an actual unlink of the temporary link. Only its exact `Remove` operands settle
that Put; the destination inode remains. P15 content commits are never captured
by matching FileId: they continue through the unchanged FileCommit API. Reversal
restores namespace only and preserves a concurrent P15 content revision.

`RevertRename` and `RevertRemove` explicitly describe real reverse syscalls.
They never fabricate a publication receipt. Exact terminal duplicates return the
stored callback entry and receipt; different operands or late first callbacks
conflict. The older unstaged `prepare`/`apply` contract remains for its existing
consumer, but `apply` rejects staged and Reproject operations and respects other
active overlays. It cannot bypass the mounted callback protocol.

### Reproject and immutable old identities

`Reproject { expected, desired, replace }` is used only for Directory↔CycleLink
or a CycleLink whose target changed. It allocates a new occurrence and FileId.
The former `entry_id` remains immutable identity; private nullable
`bound_entry_id`, uniquely indexed by mount/parent/binding, selects the current
logical incarnation. Ordinary tombstones stay bound. A reservation starts
unbound; retired roots are excluded from `occurrence`, `realized` publisher
candidates and fresh graph discovery, while `get(old_id)`, leases and old FDs
continue to refer to their old types and children.

| Real operation / callback | Durable phase and visible result |
| --- | --- |
| Exclusive mkdir/symlink of new slot / Create | Materialized; callback entry is new temporary identity. |
| Rename old source to old slot | Parked; callback entry is the old temporary identity. |
| Rename new slot to exact final destination | Installed; old binding detaches and new binding installs in the same transaction; callback entry is the final new object. No receipt yet. |
| Postorder child operations, then actual unlink/rmdir of old slot | Applied; only now is the original receipt durable, identifying the new incarnation. |

A known replacement requires the exact target stamp and a physically compatible
empty destination. Unknown targets and directory/non-directory overwrite cannot
be acknowledged. The filesystem executor must preserve the matching physical
precondition; catalog acceptance alone is not a successful syscall.

Before install, a real reverse rename restores the old source, followed by a
real reverse removal of the new slot. Between those callbacks the phase is
Materialized with a private durable cleanup-only marker; forward steps conflict.
Only the second callback makes it Reverted. Installed is forward-only: errors
retain the pending stage and original cause, and neither reversal nor supersede
may dismiss it. No reversible whole-tree journal is implied. For an already
absent source with no realized present children, Create followed by the real
install Rename directly reaches Applied; no missing old object is parked or
falsely removed. Old IDs and capacity are never recycled.

### Lazy directories and postorder removal

Root is observed from creation. Only a successful actual `page` request marks
another directory observed, including an empty directory. Lookup, preparation,
publication, desired queries and publisher discovery do not mark observation.
All discovery pages are bounded to 1–128. `realized_children` returns only
already-realized present children, ordered by occurrence ID, without expanding
P10 or observing anything. It remains available for old identities.

A prepared parent Remove is a durable subtree barrier, including Reserved and
Reverted until an atomic successor supersedes it. Fresh lookup/page is blocked
inside that subtree, while applied children remain available. A descendant
Remove can retain a live P10 child edge only when an ancestor barrier's incoming
edge is currently invisible; preparation and terminal callback recheck that
proof, mount/root/epoch and versions. Reproject freezes both old and new staged
subtrees before install. After install its old root is the retirement proof:
postorder operations remove only physical realized children, never P10 business
edges. New projected children become lazy only after real installation. Open
readers, old directory identities and other aliases stay independent.

### Supersession and non-applied abandonment

Supersede requires the caller's actual old-work drain and namespace
reconciliation. For staged operations only Reserved/Reverted may be superseded;
the old overlay release and successor stage reservation are one Immediate
transaction, without a fresh-realization gap. Full original payload, same
subject/mount/epoch, a new operation UUID and monotonic cursor are checked. Late
callbacks for superseded operations conflict. Original queries retain their
payload and `receipt: None`.

A creation whose incoming edge disappeared has no actual object to remove.
`abandon_staged` is restricted to Put `expected: None`, stage `source: None`,
Reserved/Reverted, never installed. P16 first stops step admission, joins issued
syscalls and sealed callbacks, and obtains actual fd-relative no-follow
observations: temporary Missing, and final Missing or the exact original
replacement identity/kind. `AbandonStaged` contains the full original intent,
session UUID, last sealed step (zero is valid), and those two typed observations.
There is no external "finished" boolean or invented create/remove.

The transaction rechecks its own payload, stage, graph invisibility,
mount/root/epoch/cursor, absence of a visible temporary catalog row, and exact
final catalog expectation. It stores a distinct `AbandonmentReceipt`, phase
Abandoned, and releases pending/cursor blocking. The actual applied `receipt`
remains None. Exact retries return the same non-applied result; changed payload,
edge reappearance before settlement or late callback conflicts. A superseded
creation chain may settle only if every predecessor is the same never-installed,
no-live-source creation and satisfies the same eligibility checks. Its tagged
`PublicationSettlement::Abandoned` cannot be confused with `Applied`.

`publication` preserves terminal/history queries; `pending` excludes terminal
and superseded records. `advance_cursor` validates the prior position and waits
for every prepared operation through that position to be Applied or explicitly
Abandoned, including predecessor chains. P16 owns complete affected-occurrence
discovery and epoch reconciliation; there is no catalog background scheduler.

`ActiveEntries` is a bounded retain registry, separate from persistent catalog
rows. Enumeration has no implicit retain. Retain an `EntryLease` before handing
an object/reply to the OS; `open_file` turns a present file lease into an immutable
`OpenFile` snapshot. Refresh current catalog attributes for each new open; do not
treat an older retained Entry snapshot as the current file version.

An `OpenFile` is not a CAS pin. Open the real P08/P14 reader for its fixed ItemFile
hash/size. P14 owns the real pinned Manifest, returned buffers and reader drain;
the cancellation token remains `weft_core::CancellationToken`, also re-exported
by `weft_file_cache`. No catalog reader/network/dirty trait is introduced.

Stop admission, cancel and drain/drop actual tasks and buffers, await reader
close and release independent cache pins, then finish the catalog open lease.
P15 dirty and pending state stays in its own directory/database domain. Await
owned writeback/SQL work through the existing storage Owner before releasing its
lease or closing Store. `EntryLease::finish(result)` preserves the first actual
typed/database error; repeated `ActiveEntries::close()` waits for real leases and
returns that error. It never clears counts to manufacture a successful drain.
Dropping a lease is appropriate only after its associated work has completed.

Bounds are explicit: page size 1–128, ancestor depth 256, encoded intent/receipt
16 KiB, at most 1,024 pending slots per mount (single-slot changes cost one; Reproject costs two), caller-selected durable
realized-entry limit and active total-lease limit. Active entries reclaim when
their last lease drops. Durable IDs/tombstones are not evicted or reused; reaching
that limit returns `Capacity`. Graph size does not force every path to be realized.

## Prepared contracts and central commands

The 17 historical P13 contracts remain. Their sole direct assertion shape change
is wrapping an actual supersession receipt in `PublicationSettlement::Applied`;
the old payload/receipt identity, versions, conflicts and timeout are retained.
Sixteen new contract sources under `tests::staging` cover:

- Exact Create/Rename/Remove/reverse callbacks, hidden reservation, persistent
  phases, terminal replay, late callback rejection and cursor blocking.
- P15 shared-content revision during a staged rename, old real CAS reader, real
  reverse namespace restoration, atomic supersession and unchanged file DTOs.
- Actual local hard links and the same-inode terminal unlink, independent SQLite
  admission/replay, never-reused identity capacity and pending slots.
- Reserved prefix, tilde/NFC/collision names; only actual page marks observed;
  empty observed directories discover later edges without recursively observing
  publisher-created directories.
- Actual local postorder removal under a hidden ancestor, cross-connection lazy
  lookup/page, proof revalidation and Reverted barrier across reopen.
- Real late SQLite CHECK failure, rolled-back binding/stage/receipt and retained
  close cause; strict schema 2 and missing overlay/binding-index rejection.
- R→A→B→A actual local directory/symlink replacement in both directions, inode
  changes, immutable old directory/file FDs and leases, active old CAS reader,
  Installed retirement of still-live business edges, reopen and exact replay;
  changed symlink target, parked rollback and tombstone reincarnation.
- Real local missing paths, graph reappearance conflicts, Reserved/Reverted
  abandonment, strict duplicate identity, terminal callback rejection and tagged
  settlement of a never-visible predecessor chain.

These are real SQLite/P10 and local disk catalog contracts. They directly call
catalog callbacks after local disk operations; they do **not** prove a mounted
FSKit handler, native ticket admission, dropped-observer drain, cross-process
kernel cache behavior or complete P16 application acceptance. Those require the
publisher's central native/mounted suite. No worker build, test or mount has run.
The original large-directory bound remains 120 seconds, other contracts retain
the 15-second bound. No timeout/assertion weakening is used.

Original P13 `FREEZE.json` and `R1-DELTA.json` are preserved in the workspace
`.artifacts/p13-central/archive-01/candidate.tar.gz`; their bytes are untouched
and they are not copied into this new worktree. The P16 candidate has its own per-file `P16-FREEZE.json` delta manifest. Root
workspace membership, dependencies, lockfile and builds remain central-owned.
No dependencies or P15 FileCommit/FileReceipt/rename/unlink parameters changed.

Run the complete 33-contract scope once, then strict Clippy, in the central Weft
checkout after hash-guarded assembly:

```sh
env -u CARGO_BUILD_TARGET CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=$WORKSPACE/weft-demo/target cargo test --locked -p weft-mount-catalog --lib -- --test-threads=1
env -u CARGO_BUILD_TARGET CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=$WORKSPACE/weft-demo/target cargo clippy --locked -p weft-mount-catalog --all-targets -- -D warnings
```

Implementation references: actual P10 transaction/query types; released P04
`experiments/fskit-gate` at `0de0b195c712ef3d98604f06082efa8916ca155f`;
installed Xcode 27 SDK FSContext/FSVolume create, rename, remove and reclaim
contracts; and libfuse's official low-level lookup/forget/rmdir model. FSContext
has UID/GID, not an operation/PID field, which is why callback classification
uses exact reserved names and syscall-owned session tickets.
