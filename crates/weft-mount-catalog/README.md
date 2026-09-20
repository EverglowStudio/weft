# Native graph mount catalog (P13)

The native SQLite catalog supplies the P13 graph and publication contracts.
Central validation passed all 17 native contracts and strict Clippy, including
the three corrections selected from the sole P13 review. Frozen source manifests,
original failures, validation evidence and remaining integration boundaries are
recorded in the workspace P13 acceptance document. Actual filesystem publication
and mount behavior remain P16 work.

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

Schema version 2 owns seven tables: `weft_mount_metadata`, `weft_mount`,
`weft_mount_entry`, `weft_mount_object`, `weft_mount_intent`,
`weft_mount_receipt` and `weft_mount_name_binding`. Initialization uses SeaORM
schema generation and SeaQuery indexes. Existing tables are validated, never
repaired or migrated. Strict open
checks the version, required columns and exact definitions of all eleven required
indexes. A missing, partial, old or differently indexed layout returns `Schema`.
Ordinary reads never create tables or indexes.
Version 1 was an unpublished source candidate and is explicitly rejected. There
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
| Directory `through` | Opaque Entry UUID keyset cursor bound to mount and parent occurrence; never an inode number. |
| `CatalogCursor` | Graph journal epoch/position acknowledged by completed publication receipts. |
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

`page` orders by immutable Entry UUID, independently of graph UI order. It merges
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

`prepare(&PublicationIntent)` durably records a bounded desired change with exact
source and destination stamps, including destination absence. It does not advance
the applied row or journal cursor. Return from preparation and release the SQL
transaction before P16 issues a real syscall. The real OS callback then calls
`apply(mount_id, operation_id)` in a fresh transaction. A syscall return alone is
not a callback receipt.

`apply` rechecks catalog preconditions and writes the applied catalog plus its
receipt without echoing another P10 mutation. Repeating it returns the same
receipt. Explicit application publishes the desired ItemFile even when allocating
a new occurrence for an existing canonical; only ordinary lazy lookup/page may
reuse its older applied file object. FileId and previously opened snapshots remain
stable across that publication.

`publication` and bounded `pending` expose crash/reopen reconciliation. After a
concurrent write makes an admitted operation's catalog preconditions stale, P16
must drain its syscall/callback and reconcile the actual OS namespace to the
fresh replacement's exact preconditions. It can then call:

```rust,ignore
catalog.supersede(original: &PublicationIntent, replacement: &PublicationIntent).await
    -> CatalogResult<PendingPublication>
```

Both arguments are existing DTOs. The operation verifies the complete original
payload, mount/epoch, subject and monotonic graph position. The replacement uses
a new operation UUID; self-links, cycles, existing unrelated operations and
cross-scope replacements are rejected. Supersession and replacement preparation
are one Immediate transaction, so an admission/precondition failure leaves the
original intent intact. Retrying the same pair returns the existing successor.

The original payload remains queryable with `receipt: None` and
`superseded: Some(SupersededPublication { replacement_operation_id, settled_by })`.
`settled_by` stays `None` until a real terminal successor callback applies; it
then contains that successor's actual receipt, never an invented original
receipt. Late `apply` calls for a superseded operation always return `Conflict`
and cannot overwrite the reconciled successor. `pending` returns actionable
successors; original records remain available through `publication`. Every
unsettled ancestor still counts against the 1,024 admission bound and blocks the
cursor. Reaching that bound returns `Capacity` without dropping an intent or
increasing the budget. Settlement traverses at most that same bound, committing
the real successor receipt and ancestor resolutions atomically.

`advance_cursor` checks the prior cursor,
current graph head/epoch, and all prepared receipts through the next position.
P16 remains responsible for enumerating all affected occurrences before advancing
and for reconciling epoch changes. This crate does not implement that scheduler.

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
16 KiB, at most 1,024 pending publications per mount, caller-selected durable
realized-entry limit and active total-lease limit. Active entries reclaim when
their last lease drops. Durable IDs/tombstones are not evicted or reused; reaching
that limit returns `Capacity`. Graph size does not force every path to be realized.

## Prepared contracts and central commands

Seventeen contract sources use real on-disk SQLite/P10 and P08 FileStore fixtures.
The original fourteen contracts and their assertion/time bounds are retained:

| Module | Count | Scope |
| --- | ---: | --- |
| `tests` | 1 | Strict missing/partial/old schema and missing/wrong required index rejection, without repair. |
| `tests::directory` | 4 | Multi-parent identities/parents/cycle stop and unlink; NFC/suffix/long UTF-8 names including reverse fresh lookup; rename/move/unlink; 4,097 added edges spanning a P10 Entry shard boundary, 4,100 root entries over 128+ pages, bounded realization and active reclamation. |
| `tests::transactions` | 5 | Shared file attributes and fixed real old reader; temp replacement; real late SQLite CHECK failure and retained close cause; hook/SetFile/Ready/receipt rollback and reopen; independent Store connection blocked by Immediate, then stale expected-file conflict. |
| `tests::publication` | 4 | Durable intent/reopen/idempotent receipt without graph echo; hide/restore without resurrecting unlinked edges; competing destination after preparation; unpublished replacement shadowing. |
| `tests::revision` | 3 | R1: actual prepare/atomic writeback, stale callback, disk namespace reconciliation, successor/reopen/late callback/cursor settlement and old reader; R2: old-edge removal, same-canonical new edge V2 receipt/new reader with V1 old reader and stale-write conflict; R3: exact NFC temp replacement, preserved selected path/other edge/alias, actual disk old FD, CAS reader and reopened name binding. |

These are catalog contracts, not OS callback, million-item performance, P15 crash
recovery, or mounted-app acceptance. Those remain with central P15/P16/P18 work.
The large-directory test has a 120-second bound; other tests have a 15-second
bound. Baseline source hashes remain in `FREEZE.json`; the selected fixes and
three additional contracts are recorded separately in `R1-DELTA.json`.

The integration owner has registered the baseline crate in the central workspace
and lockfile. This delta changes no Cargo dependencies; copy the hash-guarded
source delta while leaving root membership and the lockfile under that ownership.
Dependencies reuse existing versions: SeaORM 2.0.2, weft-storage, serde/json,
thiserror, tokio, unicode-normalization and uuid. weft-core/P08 and tempfile are
test dependencies. No new platform/root API is required by P13. P15's separately
coordinated P08 single-pass sealing hook is not a P13 production dependency.

Run sequentially from `$WORKSPACE/weft`, using the
existing central target (never a worker target):

```sh
env -u CARGO_BUILD_TARGET CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=$WORKSPACE/weft-demo/target cargo test --locked -p weft-mount-catalog --lib tests::revision:: -- --test-threads=1
env -u CARGO_BUILD_TARGET CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=$WORKSPACE/weft-demo/target cargo test --locked -p weft-mount-catalog --lib -- --test-threads=1
env -u CARGO_BUILD_TARGET CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=$WORKSPACE/weft-demo/target cargo clippy --locked -p weft-mount-catalog --all-targets -- -D warnings
```

Implementation references are P10's actual `items/persistence.rs` and transaction
APIs, the released P04 `experiments/fskit-gate` prototype at
`0de0b195c712ef3d98604f06082efa8916ca155f`, and the
[libfuse low-level lookup/forget/readdir/rename contracts](https://libfuse.github.io/doxygen/structfuse__lowlevel__ops.html).
P04's mounted multi-entry/shared-inode and old-FD evidence guided the identities;
its JSON catalog is not used as this production catalog or as scale evidence.
