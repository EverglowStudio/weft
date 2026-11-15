# Native graph mount catalog

The generic metadata graph uses catalog schema 8. It projects File Items and
Metadata Items carrying `weft:directory`, through `weft:directory_entry` edges,
into lazily realized paths. Other relations and ordinary metadata nodes do not
participate in directory lookup, name conflicts or emptiness checks. It stores a node-local applied catalog, durable publication
intents and idempotent receipts on the existing platform Store connection. It
does not mount a filesystem, serialize document bodies, read media bytes, own a
storage actor, or run background work. Mount publisher supplies the actual OS publisher.

## Retained lazy directory source

`DirectorySource::Current` preserves authoritative directory edges.
`DirectorySource::Derived` carries a saved `DerivedBinding` and a stable product
directory key. The fixed, in-process `DerivedNamespace` trait supplies
`prepare`, `page` and exact `lookup`; the product must use the supplied real
`RetainedItemInput` for every query, count and hydration. The catalog does not
interpret product plans or depend on a product crate.

`begin_derived` acquires one durable Store owner in the same lifecycle-fenced
transaction that records the candidate. `complete_derived` stores a bounded
prepared plan and allocates only its root. Product reads run outside catalog
transactions and Owner closures, including on the single-connection SQLite
pool. Successful lookup/page then realizes only returned members in a short
transaction, after checking that the same input is still retained. Negative
lookups always consult that input. Desired-entry and native-attribute reads use
the immutable realized entry, not the current authoritative object.

Plans are at most 4 MiB, directory/entry keys 16 KiB, product cursors 64 KiB,
and pages 128 entries / 4 MiB. The catalog cursor adds exact mount, parent,
generation, activation, owner and plan identities. Empty progress pages must
advance their cursor. Reusing a cursor across published activations returns
`StaleDirectory`; an admitted enumeration lease can finish its original input.
Stable logical keys retain FileId across generations; fresh occurrences and
native incarnations keep simultaneous directory generations separate. Derived
files use readonly virtual inode identities, separate from authoritative
writable objects, and preserve the returned immutable ItemFile.
Derived records have their own bounded JSON envelopes (byte arrays require at
most four characters per byte); ordinary catalog receipts keep their 16 KiB cap.

There are at most 32 boundaries and 64 generation headers per mount. Each
boundary has its current input plus at most one candidate or retiring input.
All descendants share that owner; directories do not acquire extra retainers.
Source changes update only the current generation's dirty head. The publisher
settles Ready to Current and the previous Current to Retiring after native
verification. The host keeps Retiring while an enumeration lease or a directory
held by the attached native session still references its generation. Failed,
unissued preparations release precisely their owner. Issued or Installed
publication is recovered forward by the publisher, never guessed away.

Each prune step removes at most 128 realized directory keys and asks Store to
prune at most 128 unprotected history rows. Immutable entry tombstones and
stable identity mappings remain under the existing permanent realized-entry
budget for exact native readers; they retain no directory input. Old open file
readers retain their bytes independently. Reopen restores the exact saved
input and plan, with no latest-definition fallback or full-member pin scan.
These implementation and contract sources still require central compilation,
the real product adapter, mounted verification and scale measurements.

## Frozen generation publication boundary (source candidate)

`prepare_generation(FrozenGeneration)` accepts explicit immutable members, at
most 4,096 nodes per generation and eight prepared roots per mount, also charged
to the existing realized-entry budget. Parents precede children. Member UUIDs
must be distinct from mutable catalog/graph objects. The catalog owns these
local objects; they are not graph edges, live queries or historical DerivedPlan
results. Each root has a distinct occurrence and native FileId. Its reserved
`.weft-publish-generation-<uuid>` component is read-only and excluded from graph
reconciliation. Preparation is atomic SQL work, not OS publication.

`GenerationSwitch` names the exact prepared `GenerationRootRef`, stable boundary
UUID, operation UUID and expected previous boundary stamp. First publication
creates an empty staging directory and renames it to the absent public name.
A refresh reserves a fresh occurrence without creating a staging inode on the
mount, then exclusively renames the old public directory to the absent private
parking name. The exact callback has no overwritten item. It parks the old
inode and installs the reserved activation at the vacated public name in one
transaction. The publisher verifies both names, removes the parked directory
and verifies the result before settlement. An occupied parking name fails
without changing the public entry.

Every public activation is a native directory with its own occurrence and
inode. It selects its immutable input by generation ID and root occurrence.
Frozen inputs may be selected again: lookup and page lazily allocate a
`frozen_public_directory` or `frozen_public_file` occurrence in the existing
entry table under the exact public parent. A directory has a distinct FileId
and native incarnation per activation. An immutable file keeps its logical
FileId and has a separate native incarnation for each issued occurrence. The
keyset cursor advances by the backing member, but belongs to its issued parent
and activation. Parking detaches only links already realized under that
activation. Their permanent, budgeted tombstones preserve the parent chain;
retained old directories may finish their own membership, even after the same
input returns. OS reclaim releases the native retain, never reuses an ID or
authorizes a future read. Derived inputs can be published only once and keep
their existing lazy member rows and native identities.

Opening an existing mount normalizes its v8 generation-link rows and
unfinished stages; settled journals, backing members, retained inputs and
ordinary links are preserved. No member projections are built during open.
If an earlier refresh actually created a private temp, recovery first
removes it through its exact native callback and reserves a different
occurrence. The old temp stays unlinked; its identity and prior issue ticket
are recorded in that stage's JSON. A previously installed switch settles
forward. No schema version, table or wire kind changes.

`GenerationPublication` persists Prepared / Issued / Installed / Settled, the
exact session/step/callback, immutable previous identity, callback receipt and
observed timestamps. Installed is written by the real terminal callback;
settlement requires the owned publisher's syscall and reply drain. A reopened
publisher verifies an Installed operation forward. SQL state alone is not OS
evidence. A lease or a held native directory can continue its immutable
generation. An unheld retired directory returns `StaleDirectory`; choosing the
same generation again does not revive an old activation cookie.

These sources and catalog contracts have not been compiled or executed by the
worker. The actual FSKit gate is in `weft-file-host/tests/generation_mount.rs`.
This explicit frozen-input gate keeps its original bounds. Production retained
inputs use the separate lazy source above; passing the small gate does not
establish product integration or million-scale acceptance.

## Content-obsolete callback rejection

`CatalogError::ObsoleteRejected { reason: CallbackObsoleteReason }` is limited to
ordinary Single File Put forward callbacks: the Reserved first callback and the
Materialized terminal callback. The reason is either
`SameIncarnationContentChanged` or `DesiredFileChanged` (Clone, Copy, Debug,
PartialEq, Eq). Public methods, callback/staging DTOs and schema 5 are unchanged.

The callback first matches the frozen actual operands, including exact native
incarnations and paired over identity. Existing phase, scope, epoch, ancestry,
namespace and destination checks must all pass before rejection, and before the
first SQL write. Same-incarnation change requires the same complete Entry apart
from file/content revision and the accompanying writeback entry revision, with the
current canonical object agreeing on FileId, incarnation, full ItemFile and
content revision. The new content revision must advance past the saved entry
revision and equal the current entry revision. A revision-only change or a later
namespace revision remains Conflict. Desired-file change permits only the full
ItemFile (hash, size and media type) to differ; parent/name, edge, canonical, kind
and link target must still match. Same-incarnation change has fixed precedence
when both content facts changed. Non-content conflicts always take precedence.

Native attributes/xattrs were not part of the frozen Entry predicate and do not
change Entry.revision. Their existing semantics remain intact: concurrent attrs
and the global metadata revision are not obsolete reasons or new conflicts.
There is no added attribute history or stage metadata snapshot. Normal replay,
reverse callbacks, Remove plans, content-incarnation replacement and Reproject
retain their existing paths. A late callback cannot gain a rejection disposition.

The public callback returns a top-level rejection only after `sql::finish` has
successfully rolled back. The original intent, stage, namespace, receipts,
allocation budget and cursor stay unchanged. Database failures and
`Rollback { primary, rollback }`, even when primary is ObsoleteRejected, remain
fatal; callers must not unwrap them into control results. Catalog proves neither
native reply completion nor syscall outcome. Mount publisher/B must separately correlate the
exact ticket, complete every admitted reply, drain owned work and prove the
expected native rejection and unchanged namespace before real reversal/recovery.
In particular, graph05's observed ReplyLost cannot be retroactively classified
as a completed recoverable step.

`tests::staging::obsolete` prepares eight real Store/SQLite contracts for both
reasons, repeat/reopen, same-byte content revision, metadata semantics, exact
operand and mixed-conflict precedence, true local-disk reverse, terminal replay,
final SQL CHECK failure, retained close causes and cursor/receipt preservation.
Only the isolated rollback-failure test uses the explicitly authorized fixed
`tx.execute_unprepared("ROLLBACK")` control statement: SeaQuery lacks a transaction
control builder and SeaORM rollback consumes its handle. Ending that test
transaction behind the handle makes `sql::finish` issue a real second rollback
and preserves both its failure and the original typed cause. This is not domain
SQL, a production fault hook, or access to the mounted library. These contracts
are source-only and are not FSKit, reply-completion or mounted acceptance evidence.

## Lazy realization while an edge awaits a move

Before a fresh lookup/page candidate allocates an occurrence, the same Immediate
transaction checks the existing mount/edge index for a bound, present,
non-reserved occurrence whose actual parent's canonical ID differs from the
current graph edge's parent ID. An exact parent join returns at most one match;
it does not load all aliases or walk the graph. While that source exists, lookup
returns the existing `NotFound` and page omits the fresh candidate while advancing
its bounded enumeration cursor. No new identity, pending intent, receipt or
negative-cache record is written by this check.

The publisher's existing Source plan still sees the old occurrence and performs
the two actual renames. Its final callback preserves OccurrenceId, FileId and
native incarnation, changes the applied parent, and makes the target visible.
The old child's updated ancestor chain can then require the existing Reproject
flow; lazy access cannot create a competing parent and hide that requirement.
The check uses canonical parent equality, not path spelling or parent occurrence
inequality: multiple occurrences of the same canonical directory may realize
the same edge normally, and a new alias with a different edge is unaffected.
It recomputes current graph facts after reopen or a graph move back, with no
persistent barrier to clear. Schema, indexes, public APIs, budgets, writeback and native
content-incarnation behavior are unchanged.

`tests::staging::move_identity` adds real SQLite/Item storage, ordinary disk rename and
reopen contracts for the pre-prepare lookup/page window, stable moved directory
and held FDs, old cycle-link reprojection, bounded page progress, legal file and
directory aliases, and graph reversal before publication. These tests call
catalog callbacks after real local disk operations; they do not exercise FSKit
or prove the mounted graph03 contract. The original production predicates and
25-second bound remain unchanged. `P18-MOVE-IDENTITY-01.json` records the separate
delta against e573329; `P18-INCARNATION-01.json` and its patch remain unchanged.

## Native content replacement delta

`Entry.native_incarnation` and `PublicationReceipt.native_incarnation` identify
the exact physical native object while `FileId` stays stable across ordinary
file aliases. Initial files, directories, cycle links and root use their FileId
(root 2). Only a remote content publication allocates a new file incarnation;
ordinary writeback writes/seals keep the same incarnation. A content incarnation is a
durable allocated identity, not a hash, byte revision or every-write counter.

A same-parent/same-name `Put` whose present File source has different bytes
reserves a fresh temporary occurrence, with the same FileId and a new native
incarnation shared by aliases publishing that target from the same current
generation. `source` and `destination` both preserve the exact old applied alias;
`temporary` has a new occurrence, and `old_temporary` is None. The actual
`Create(Single)` callback materializes only the temp. The actual `Rename` over
the exact old `(FileId, incarnation)` installs the new bytes into the original
alias occurrence. Other realized aliases keep their old row until their own
Create/rename-over callbacks. FileId equality alone never selects the hardlink
unlink shortcut; that also requires equal incarnation. This branch does not use
Reproject or Installed.

Content combined with a name or parent change keeps the original Put intent and
uses the existing two-slot staging phases. Create reserves the new native
incarnation in the desired parent; Park preserves the exact old occurrence;
Install switches the canonical generation and binds the new occurrence; only
the actual old-slot Remove produces the final receipt. Before Install, reverse
restores the old namespace and discards the new temporary with exact native
history. After Install, recovery must finish retirement. An already-current
destination alias consumes the temporary with Remove because same-inode rename
does not unlink a hard link. Other aliases still need their own content cutover.

Both pending slots are charged atomically. A never-staged original Put can charge
its second slot only after validating its original payload, operands and capacity.
Unstaged `apply` cannot bypass this sequence. Same-path content keeps its original
one-slot behavior. These component contracts do not establish mounted callback
correlation or full FSKit host integration product acceptance.

Rename/RevertRename carry the source `native_incarnation` and
`over_native_incarnation`, paired strictly with `over_file_id`. Remove/RevertRemove
carry the source incarnation; Create derives the reserved new object from its
owned ticket. Terminal callbacks and receipts persist exact operands and return
the original result on an exact replay. A late first callback, different
incarnation, or unpaired over operand conflicts. Materialized recovery removes
only the actual new temp through RevertRemove; the original source remains.
No SQL transaction spans a syscall. The host drains accepted writes and owns
callback admission/reply completion; the catalog does not manufacture proof of
kernel execution or drain from a boolean.

```rust,ignore
catalog.attributes_native(mount, occurrence, native_incarnation).await
    -> CatalogResult<AttributeSnapshot>
catalog.validate_native(mount, occurrence, native_incarnation).await
    -> CatalogResult<AttributeSnapshot>
catalog.touch_file_native(mount, occurrence, native_incarnation, operation_id).await
    -> CatalogResult<AttributeSnapshot>
catalog.get_xattr_native(mount, occurrence, native_incarnation, name).await
    -> CatalogResult<Vec<u8>>
catalog.list_xattrs_native(mount, occurrence, native_incarnation).await
    -> CatalogResult<Vec<String>>
```

`attributes` keeps namespace-current semantics. `attributes_native` locates the
exact occurrence/incarnation row or an actual retired native identity; it never
falls back to another incarnation. Overwritten source identities and installed
temp identities return `present=false`, their original parent FileId and their
own generation's bytes/attributes. While a temp's incarnation remains canonical
current, that retained temp identity sees subsequent same-generation writeback sealed
bytes and metadata. It can be validated for writes without rebinding to the
final path. The next actual cutover freezes the previous generation's latest
file, content revision and metadata in the same transaction. Link count counts
only visible realized entries in that exact incarnation. AttributeSnapshot's SQL
revision remains the coherent transaction revision, including changes to old
aliases' live link count; it does not relabel historical bytes as newer content.
The callback materialized/final Entry equals the corresponding native snapshot
Entry at delivery, including content revision.

SetAttributes and SetXattr require `native_incarnation`. Their Immediate
transaction checks canonical current before reading a saved mutation receipt
or changing metadata. Touch has the same SQL fence and a fixed operation UUID,
never a retry-generated timestamp. Native xattr reads require current incarnation;
xattrs remain shared by current FileId with the existing quotas. A stale
incarnation returns `Conflict`; this delta does not add xattr history.

`EntryLease::open_file` still rejects a non-present namespace entry.
`open_retained_file` only removes that presence check, retaining kind/file
validation. Its caller must first match a real retained native registry identity
(session, occurrence, FileId, incarnation); it is not a namespace lookup shortcut.
The host's first temp native identity may remain retained after final installation.
Catalog creates no tokens: a different final Applied.entry identity has no second
retain token; only the actual mutation item is handed to the native bridge.

Every new temp consumes the existing realized-entry budget permanently; deleted
temp rows do not refund IDs or capacity. A content stage consumes one of the
existing 1024 pending slots. Each replacement retains at most two exact native
history rows, with bounded 16-KiB encodings, and at most one new generation per
allocated temp. Page/depth/xattr bounds and writeback FileCommit/Receipt/hook signatures
are unchanged. SQL failure rolls back cutover, history, namespace and receipt
together. The native object's issued syscall and typed errors remain host-owned.

The new source contracts use real SQLite/Store, CAS, ordinary disk FDs and reopen;
they are not FSKit handler or kernel-cache evidence. Production each-alias Create
plus rename-over, retained FSItem sharing, and the original graph02 old-FD/new-open
contract must still run centrally. The separate SDK probe used Create plus a
linked temporary alias and is not production acceptance.

## Initialization and database ownership

`CatalogStore::initialize(&Store).await` explicitly creates a fresh catalog
domain. `CatalogStore::open(&Store).await` strictly opens an existing domain.
Both reject non-SQLite backends. NAS/cloud PostgreSQL nodes receive published
business versions through Item storage/organization synchronization and the file pipeline; they do not initialize
this local mount domain. The crate exports no API on `wasm32`.

Schema version 8 owns eighteen tables: `weft_mount_metadata`, `weft_mount`,
`weft_mount_entry`, `weft_mount_object`, `weft_mount_intent`,
`weft_mount_receipt`, `weft_mount_name_binding`, `weft_mount_stage`,
`weft_mount_native`, `weft_mount_attributes`, `weft_mount_xattr`,
`weft_mount_incarnation`, `weft_mount_native_entry`, `weft_mount_generation`,
`weft_mount_generation_publication`, `weft_mount_derived`,
`weft_mount_derived_node` and `weft_mount_derived_identity`. Initialization uses SeaORM
schema generation and SeaQuery indexes. Existing tables are validated, never
repaired or migrated. Strict open
checks the version, required columns and exact definitions of all required
indexes. A missing, partial, old or differently indexed layout returns `Schema`.
Ordinary reads never create tables or indexes.
Previous schema versions are explicitly rejected. There
is no upgrade path that rewrites an existing catalog during open.

The two additional indexes on the existing Item storage edge projection are explicitly
constructed with SeaQuery:

- `weft_mount_graph_name`: `(app_id, workspace_id, parent_id, relation, alive, name, edge_id)`.
- `weft_mount_graph_id`: `(app_id, workspace_id, parent_id, relation, alive, edge_id)`.

Queries select bounded metadata from real Item storage Item/Entry projections. This crate
does not copy platform schema, CRDT checkpoints or the full graph. Public
`CatalogStore::new(&Store)` constructs a handle without DDL or validation; use it
only after explicit initialization/strict open of that same Store.

`attributes`, `attributes_native` and nonempty `attributes_native_page` use one
deferred SQLite read transaction per call. Identity, public parent mapping,
attributes, links, file version and catalog revision share that snapshot,
including exact retired native identities. With WAL, an independent uncommitted
writer does not block these reads: they see committed data, and a later call sees
the new version after commit. Reads keep the catalog schema/data checks and do
not initialize or repair rows. They do not acquire the file-lifecycle writer
fence; `validate_native`, mutations and composed lifecycle/writeback transactions
still use the original Immediate transaction and fence.

`get_xattr_native` and `list_xattrs_native` also use one deferred snapshot for
current-incarnation validation and the bounded xattr read. They preserve native
identity checks, missing-attribute errors and value/name limits. The validation
already checks mount configuration in that transaction; the xattr read does not
repeat it or acquire a writer fence. Xattr mutations keep their original
Immediate transaction.

`CatalogStore::begin().await` uses the same SeaORM transaction mode as Item storage:

```rust,ignore
connection.begin_with_options(TransactionOptions {
    sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
    ..Default::default()
}).await
```

SQLite acquires the real cross-connection write reservation before any expected
value or receipt read. A process-local mutex or Item storage's SQLite `lock_space` SELECT
does not replace this requirement. Borrowed transaction hooks cannot inspect how
the caller began the transaction: the caller must use Immediate, the same Store
database, and roll back the entire transaction after any error. No PostgreSQL
guard or platform public locking API is added.

## Ordinary native creation and metadata

The actual DTOs are in `src/native_types.rs`; implementation is in `src/native.rs`
and `src/native/`. The host submits these operations through its existing Owner.

```rust,ignore
catalog.configure_attributes(mount, uid, gid).await -> CatalogResult<()>
catalog.create(&store, &CreateEntry).await -> CatalogResult<MutationReceipt>
catalog.attributes(mount, occurrence).await -> CatalogResult<AttributeSnapshot>
catalog.set_attributes(&SetAttributes).await -> CatalogResult<AttributeSnapshot>
catalog.touch_file(mount, occurrence, operation_id).await -> CatalogResult<AttributeSnapshot>
catalog.get_xattr(mount, occurrence, name).await -> CatalogResult<Vec<u8>>
catalog.list_xattrs(mount, occurrence).await -> CatalogResult<Vec<String>>
catalog.set_xattr(&SetXattr).await -> CatalogResult<AttributeSnapshot>
```

`configure_attributes` explicitly persists the mount owner after `create_mount`.
The same UID/GID on reopen is idempotent; a different owner conflicts. Attribute
reads do not initialize ownership or create metadata rows. Existing projections
without an explicit metadata row use stable mount-initialization timestamps and
permission defaults (directory 0755, file 0644, cycle link 0777). Newly allocated
identities get creation timestamps. These are local mount facts, not remote
birth-time claims.

Ordinary create supports File and Directory. For File, the host first imports a
real empty file into the same instance's durable CAS CAS, outside SQL, then passes
its actual `ItemFile` with size zero. Directory requires `file: None`; CycleLink
creation is unsupported. Catalog cannot verify disk from a hash-only request:
the caller owns that durability precondition. Inside one Immediate transaction,
create checks the applied/staged and unseen graph destination, performs real Item storage
Create/Link, records the current hash's `LocalFileFact::Ready`, allocates stable
IDs and initial metadata, updates parent times and stores its operation receipt.
Any later SQL failure rolls everything back. After commit, the host wakes its
Owner using the established storage-write path. A lost reply is retried with the
exact original UUID and payload; an altered payload conflicts.

Names use the existing NFC/255-byte/reserved-prefix checks and exact selected-path
binding. This also preserves a user-created literal tilde without introducing a
second encoder. The `.weft-publish-` prefix remains unavailable to ordinary
create, and a displayed graph occupant cannot be hidden by an unvisited create.
The original realized-entry capacity and all staging/subtree barriers apply.

`AttributeSnapshot` contains the fixed Entry, its parent FileId, attributes and
the global SQL revision from one transaction. It includes retained tombstones;
it never changes an old occurrence to the object now occupying its path. A
native snapshot gate combines this SQL revision with writeback's dirty size/revision
and assigns the host sequence. Idempotent retries return the original snapshot
and its original revision, not old values with a newer sequence source.

Metadata is keyed by `(mount, FileId)`. Ordinary file aliases share mode, flags,
times and xattrs; directory/cycle occurrences have distinct FileIds. Unlink and
replacement retain old metadata and bytes for old handles. Link count describes
current realized, visible non-reserved links in this mount, not a full graph
enumeration. Metadata-only changes leave Entry/content identity untouched.

Set attributes accepts permission mode bits through 07777, flags, and signed
i64 Unix nanoseconds for access/modify/birth/added/backup times. Change time is
maintained by the transaction. UID/GID can only match the configured owner;
attempted ownership changes return `PermissionDenied`. Supported flags are
`UF_NODUMP | UF_HIDDEN` (`0x8001`); immutable, append-only and other unenforced
flags return `Unsupported`. The host exposes restricted ownership changes and
marks only actually consumed FSKit fields. Size/truncate and dirty-file ordering
remain in writeback; size, allocated size, change time and link count are not settable
catalog fields. Ordinary create/rename/unlink maintain inode change time and
parent modify/change time. The writeback hook is unchanged; after a successful byte
mutation the native host calls `touch_file_native` with that operation's stable UUID before
reporting success. It uses a separate receipt scope with a fixed mount/occurrence
and expected-incarnation payload: only its first transaction samples real wall-clock time for both mtime
and ctime. Retrying after a lost reply or reopen returns the original snapshot,
without generating a different timestamp payload or overwriting later metadata.
The touch is a separate metadata transaction, not a claim of atomic byte I/O
inside SQL; the host retains a failed touch and retries before claiming success.

Xattr names are exact, nonempty, NUL-free UTF-8 keys of at most 255 bytes, without
NFC normalization. All names, including FinderInfo, ResourceFork and metadata
names, store actual binary bytes. Empty values are present values. Upsert,
Create, Replace and Delete have distinct policies; Delete requires an empty
request value. Missing reads/replaces/deletes return `NoAttribute`; Create of an
existing key returns `AlreadyExists`. Per FileId, there are at most 128 names,
each value is at most 64 KiB, and names plus NULs plus values total at most
256 KiB. An oversized value returns `AttributeTooLarge`, an oversized name
`NameTooLong`, and exhausted count/aggregate budget `Capacity`. A complete sorted
name list fits 32 KiB including NULs. Replacement and deletion reclaim their
exact accounted bytes; aliases share the same budget. The existing 16 KiB
receipt encoding stays bounded: a BLAKE3 digest identifies request value bytes
while the actual value is stored once as a SQLite BLOB. No metadata is held in a
Swift business-state cache or synchronized as new Item storage metadata fields.

These per-inode quotas do not promise a fixed total database size: durable
operation receipts retain the existing append-only idempotency history. No APFS
feature parity, immutable/append flag enforcement, ownership transfer, automatic
atime tracking or schema migration is claimed.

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
chain. Mount publisher reconciles affected realized occurrences after graph/path changes,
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

`rename(&Store, &RenameEntry)` and `unlink(&Store, &UnlinkEntry)` use actual Item storage
mutations, catalog changes and an operation receipt in one Immediate transaction.
Use the same Store passed to the catalog. Rename/move preserves the source edge,
occurrence and FileId. `replace: None` requires absence; overwriting requires the
exact destination stamp. An unvisited graph destination is not permission to
overwrite it. Nonempty directory replacement/unlink fails explicitly.

Temp-file replacement unlinks the destination edge and moves the source edge.
The replacement keeps the source canonical/FileId; other aliases of the old
canonical remain, and an old open reader retains its old bytes. Renaming between
two links to the same ordinary canonical file is a no-op. An edge shared through
multiple directory paths still has one graph identity: mount publisher reconciles its other
realized occurrences. The local callback updates the occurrence it operated on.

For an exact replacement of an NFC-conflicting name, the occupied check resolves
the selected displayed path and exact target stamp. A different suffixed sibling
is retained. If the surviving source edge would generate a different suffix,
the same transaction binds its selected display name in this mount's private
catalog. The binding includes the raw graph name and canonical parent; unrelated
graph renames/moves do not carry it into a different namespace. It is created
for a selected replacement or ordinary create, with at most one row per
realized edge. Indexed lookup/desired queries honor it after reopen. No full-graph
rename or path expansion is performed. Absence still checks unvisited raw-name
occupants, and every successful local rename must keep the requested display path.

## Writeback atomic file publication

The frozen consumer types are in `src/types.rs`; ItemFile is the existing Item storage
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

Writeback finishes all file/network I/O, data fsync and immutable CAS sealing before
beginning the transaction. The agreed order is:

1. Begin SQLite Immediate; acquire writeback's durable root fence.
2. Call the mount catalog hook. It checks exact idempotent payload/receipt, rechecks the
   current graph `expected_file` and already-applied alias versions, updates the
   shared file objects/alias attributes, and records the catalog receipt.
3. Writeback calls Item storage `item_mutate_in_transaction` with the same command UUID for
   `SetFile`, then `item_record_file_fact_in_transaction` for `Ready`.
4. Writeback writes its session/dirty/pending-publication facts and commits that same
   transaction. Any error rolls back all candidates and preserves dirty bytes.

Mount catalog does not issue a duplicate SetFile or Ready mutation. The receipt binds the
whole request, including dirty-session identity and durable revision. Identical
retries return the same receipt; changed payloads, a deleted canonical, or a
changed expected file return `Conflict`. The hook updates all realized aliases
in mounts for that Item space, while old open snapshots remain immutable.

After an uncertain commit, stop the affected writeback admission and query
`file_receipt` with the exact original request after reopening. A returned receipt
can establish the transaction outcome only because writeback's publication and session
facts were committed in that same transaction. It is not permission to discard
dirty state after an unrelated/partial transaction. Mount catalog does not select a new
canonical by path for an old open FD.

## Mount publisher publication and close boundaries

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
Mount publisher owns the mounted directory FDs, inode/device/type checks, syscall futures and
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
that Put; the destination inode remains. Writeback content commits are never captured
by matching FileId: they continue through the unchanged FileCommit API. Reversal
restores namespace only and preserves a concurrent writeback content revision.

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
Item storage or observing anything. It remains available for old identities.

A prepared parent Remove is a durable subtree barrier, including Reserved and
Reverted until an atomic successor supersedes it. Fresh lookup/page is blocked
inside that subtree, while applied children remain available. A descendant
Remove can retain a live Item storage child edge only when an ancestor barrier's incoming
edge is currently invisible; preparation and terminal callback recheck that
proof, mount/root/epoch and versions. Reproject freezes both old and new staged
subtrees before install. After install its old root is the retirement proof:
postorder operations remove only physical realized children, never Item storage business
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
Reserved/Reverted, never installed. Mount publisher first stops step admission, joins issued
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
Abandoned, including predecessor chains. Mount publisher owns complete affected-occurrence
discovery and epoch reconciliation; there is no catalog background scheduler.

`ActiveEntries` is a bounded retain registry, separate from persistent catalog
rows. Enumeration has no implicit retain. Retain an `EntryLease` before handing
an object/reply to the OS; `open_file` turns a present file lease into an immutable
`OpenFile` snapshot. Refresh current catalog attributes for each new open; do not
treat an older retained Entry snapshot as the current file version.

An `OpenFile` is not a CAS pin. Open the real CAS/file cache reader for its fixed ItemFile
hash/size. File cache owns the real pinned Manifest, returned buffers and reader drain;
the cancellation token remains `weft_core::CancellationToken`, also re-exported
by `weft_file_cache`. No catalog reader/network/dirty trait is introduced.

Stop admission, cancel and drain/drop actual tasks and buffers, await reader
close and release independent cache pins, then finish the catalog open lease.
Writeback dirty and pending state stays in its own directory/database domain. Await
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

The 17 historical mount catalog contracts remain. Their sole direct assertion shape change
is wrapping an actual supersession receipt in `PublicationSettlement::Applied`;
the old payload/receipt identity, versions, conflicts and timeout are retained.
Sixteen original mount publisher contract sources under `tests::staging` cover:

- Exact Create/Rename/Remove/reverse callbacks, hidden reservation, persistent
  phases, terminal replay, late callback rejection and cursor blocking.
- writeback shared-content revision during a staged rename, old real CAS reader, real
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

Two selected mount publisher recovery contracts additionally cover unexpanded Materialized
directory reversal and retained realized children after reopen. These 35 seed
contracts remain in the FSKit host integration candidate. The schema-index rejection contract now
restores `schema::VERSION` after testing version 2, so its subsequent missing-index
assertions actually reach the current schema validation; its timeout and assertions are
unchanged. A new contract separately verifies strict rejection of version 3.

Fourteen FSKit host integration contracts under `tests::native` add:

- Real durable empty CAS, ordinary mkdir/Create+Link+Ready, lost-ACK replay and
  strict changed-payload conflict after closing and reopening the Store.
- A late receipt CHECK failure and realized-capacity failure: no leaked graph,
  Ready row, inode reservation, metadata, parent time or operation receipt.
- Unseen occupants, NFC and literal tilde binding, reserved-prefix collision,
  two independent SQLite connections creating the same command/path, and blocked
  ordinary create inside a Materialized publication directory after reopen.
- Explicit immutable mount ownership, supported fields/flags and typed errors,
  aliases sharing metadata, replacement retaining a tombstone/old CAS FD and
  fixed parent identity, last unlink retaining xattrs, and drained entry leases.
- Attribute SQL rollback, concurrent disjoint patches on two connections and
  original-revision replay ordering; a successful real writeback file commit followed
  by first-time touch, lost-ACK/reopen replay, later metadata preservation,
  independent operation scopes and touching a retained unlinked file.
- Exact binary/empty/Unicode xattrs, all four policies, 64 KiB value/255-byte
  name/128-key limits, exact aggregate accounting, alias budgets and reclamation;
  late-write rollback and large-value replay after reopen.
- Schema 4 rejecting version 3 and each missing native table/index without repair.

These are real SQLite/Item storage and local disk catalog contracts. They directly call
catalog callbacks after local disk operations; they do **not** prove a mounted
FSKit handler, native ticket admission, dropped-observer drain, cross-process
kernel cache behavior or Finder/TextEdit acceptance. Those require FSKit host integration's central
native/mounted suite. The 49 schema-4 contracts and then all 57 schema-5 contracts
passed centrally. The eight incarnation contracts are listed in the unchanged
`P18-INCARNATION-01.json`; its original source-only status is a historical record.
This worker has not built, tested or mounted the three new Move identity contracts.
The original large-directory bound remains 120 seconds, other contracts retain
the 15-second bound. No timeout/assertion weakening is used.

Original mount catalog `FREEZE.json` and `R1-DELTA.json` are preserved in the workspace
`.artifacts/p13-central/archive-01/candidate.tar.gz`; their bytes are untouched
and they are not copied into this new worktree. The old mount publisher `P16-FREEZE.json` and
`P16-R1-02-DELTA.json` are unchanged. This worktree's
`.artifacts/p18-catalog/seed.json` is the 30-file comparison baseline; FSKit host integration has its
own `P18-FREEZE.json`, with previous/new hashes relative to that seed rather than
claiming seeded mount publisher files as FSKit host integration work. Root workspace membership, lockfile and
builds remain central-owned. Only this crate adds the already-used `blake3`
dependency for bounded xattr receipts. Writeback FileCommit/FileReceipt/rename/unlink
parameters and the file-commit hook's source bytes are unchanged.

Run the complete 60-contract scope once (57 released + 3 Move identity), then
strict Clippy, in the central Weft checkout after hash-guarded assembly. This
Move identity delta changes no dependencies or root files:

```sh
env -u CARGO_BUILD_TARGET CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked --offline -p weft-mount-catalog --lib -- --test-threads=1
env -u CARGO_BUILD_TARGET CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo clippy --locked --offline -p weft-mount-catalog --all-targets -- -D warnings
```

Implementation references: actual Item storage transaction/query types; released FSKit platform experiment
`experiments/fskit-gate` at `0de0b195c712ef3d98604f06082efa8916ca155f`;
installed Xcode 27 SDK FSContext/FSVolume create, rename, remove and reclaim
contracts; and libfuse's official low-level lookup/forget/rmdir model. FSContext
has UID/GID, not an operation/PID field, which is why callback classification
uses exact reserved names and syscall-owned session tickets.
