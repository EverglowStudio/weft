# Native file host

`weft-file-host` owns the existing Store, Owner, native CAS/ManagedFiles,
plugin Host, durable ingest runtime and one host logging Logging owner. Its optional
mount service composes the existing catalog, file cache, writeback and native
publisher. It does not provision an OS filesystem mount or account policy.
The ordinary library host is available on native Unix, including iOS, and uses
a private local SQLite library. The `mount` module, its FileHost methods and
`Error::{Native, Publisher}` are available only on macOS and Linux, matching
the bridge and publisher crates. On other Unix targets, `wait_failure` still
observes reads, Owner workers and logging; `close` drains the same ordinary
services and preserves typed primary/cleanup errors. Network nodes can continue
to use the existing PostgreSQL Store API; this directory host does not provision
PostgreSQL.

## Public lifetime

`MountOptions.derived_namespace` explicitly selects the product's fixed
`Arc<dyn DerivedNamespace>` on this host's Store/Owner, or `None` for ordinary
mounts. `MountHost::prepare_derived(DerivedMount)` captures the current Item
epoch and change head. It compiles the product's pages into indexed inode
rows, verifies the input head and returns a sealed `GenerationRootRef`.
Publish it through `publish_generation`.
Products should call `publish_derived(operation_id, DerivedMount, expected)` to
own preparation, publication and failure cleanup in one host task. A dropped
observer cannot strand a Ready candidate between the two operations; close
waits for the accepted task. Only an exact Ready root with no durable publication
intent can be discarded. Known preparation conflicts then remain retryable;
existing intents and unknown outcomes retain their original recovery path, and
cleanup failures remain in the error chain. The separate prepare/publish API
still lets explicit low-level callers hold a Ready root across reopen.

An explicit new definition version may change its digest at the same boundary
and directory key. Current and candidate keep separate immutable plans until
the ordinary expected-stamp publication settles. Candidate-internal plan checks
and all ownership/page limits still apply.

During compilation every product query checks the bound input version. A live
reader retries on a moving head, up to four times. A pinned reader can publish
the exact captured SQLite projection while later additions commit. The latest
dirty head then prompts another refresh. Readers keep using the installed
generation throughout.

The existing change scheduler coalesces dirty heads, prepares a candidate and
publishes through the original native queue. A product can opt a view into
foreground refresh alongside one background compilation. Each foreground round
starts with the shortest lag. A view dirtied again during its refresh yields
to the other waiting views before its next turn. Each step rechecks the current
generation and pending publications. `refresh_derived() -> Result<bool>`
also drives one bounded maintenance step; true means more work. The
`derived_failure()` watch receiver reports failed preparation/refresh without
making an intact current boundary unreadable. A failed preparation is retried
on a new dirty head or an explicit refresh, not on every completed page.

Lookup, enumeration, attributes and read-only opens share the host's snapshot
barrier. Mutations and native publication callbacks take the write side.
A monotonic atomic sequence orders delivered observations. Product compilation
runs outside the barrier and product calls run outside catalog transactions.

After native settlement the outgoing generation remains readable while a
directory lease, held FSItem or open file handle refers to it. Its unvisited
descendants and file bytes keep their installed identities. Once all holds
drain the host releases the generation and prunes its rows in bounded batches.
Reopen recovers the persisted plan and sealed inode rows, discards abandoned
preparations, and leaves existing native intents to publisher recovery.
Current and ready generations survive normal close.

The frozen-generation source candidate exposes
`MountHost::prepare_generation(FrozenGeneration)` and
`MountHost::publish_generation(GenerationSwitch)`. Preparation verifies and pins
the explicit CAS bytes in the same FileStore before creating bounded immutable
catalog members. Mount startup rediscovers those pins; mount close releases them
after accepted work and handles drain. Callers must retain required source bytes
across host shutdown. Production derived generations preserve CAS references
through their indexed materialized file entries. Publication uses the existing owned native publisher
and returns its durable generation header only after the real syscall/replies
and exact namespace verification complete.

`tests/generation_mount.rs::actual_fskit_generation_800_801_800` is an ignored,
central-only macOS capability gate. It creates a fresh isolated library/mount,
freezes 800 flat and 801 grouped synthetic files, and follows the actual host,
Connect, generated bridge, FSKit callback and rename path. A 512-byte Darwin
directory syscall buffer exercises held directory cursors; concurrent complete
traversals, positive/negative name caches, old file bytes, native close and same
library reopen are checked. It writes bounded timing/identity observations to
`.artifacts/generation-mount/<run>/events.jsonl`, never the resource bearer token.
Business, cleanup and evidence outcomes remain separate. Failed unmount or
unknown mount identity keeps the exact listener/host alive for central recovery.
No forced unmount, deletion, per-entry fallback or fake callback can pass it.

Run only with a signed/enabled extension built from the **same** bridge source,
following [FSKit packaging](../../tools/fskit/README.md). The explicitly selected
isolated package is `WeftVQ3Gate.app`, `studio.everglow.weft.p04.gate` / `.fs`,
with type/scheme `weftvq3`. `WEFT_FSKIT_GATE_TYPE=weftvq3` is required before any
run/library creation; missing or other values fail. One validated type supplies
MountOptions, resource URL, mount command, exact mount-table ownership, statfs,
normal close and strict reopen. Preserve the daily extension and old experiment
package/container. The source worker has not compiled or run this gate. Passing it
would establish the small OS capability only, not DerivedPlan integration or
million-scale materialized views.

`FileHost::initialize(Config)` creates a **new** private root. Existing paths,
including empty directories, are rejected. `FileHost::open(Config)` requires
the current database and its `cas`, `staging`, and `logs` directories. Both
return `Arc<FileHost>`. Config contains `data_root`, explicit durable ingest ingest
configuration and a host logging log filter. No plugin is registered or job started
automatically. Partial initialization remains on disk for diagnosis; a later
open cannot reset or repair it.

`initialize_with_cas(config: Config, cas_root: PathBuf)` and
`open_with_cas(config: Config, cas_root: PathBuf)` return the same
`Result<Arc<FileHost>>` through the original owned launch and close path. They
select the supplied CAS instead of `data_root/cas`; the library still owns its
private database, logs and ingest staging. This mode neither creates nor
requires a library-local `cas` directory. Config and the standard entry points
are unchanged. Supply the external path on every open; FileHost does not persist
or infer this binding, and an invalid supplied path never falls back locally.

`FileHost::cas_root() -> &Path` returns the selected path passed to this host's
`FileStore::open`, for either entry point. It adds no normalization or root
validation; FileStore's existing canonicalization and the caller's binding
validation are unchanged. The borrowed path remains available during and after
close. Pass it to CAS consumers such as media derivation;
`root()` identifies the private library and may differ from the selected CAS.

The generation adapter must validate the selected external root and its normal,
nonsymlink CAS directories, and retain every required source gate in its owned
task until the host has actually closed. These methods do not validate a
generation, stop an old writer, or acquire those source gates. They are runtime
writer entry points, not read-only prepare/probe operations. The same FileStore
is attached once to Owner/ManagedFiles and shared with ingest, writeback and file
serving. Existing external directories and objects are not chmodded. Direct
temporary SQLite/CAS contract sources cover selection, unchanged standard
entry points, reopen, existing object preservation and startup cleanup; worker
verification is source-only and central execution remains pending.

The root is mode 0700 and exclusively locked until close has drained all
services. The database is `library.sqlite`, initially mode 0600. Database/CAS,
credentials, staging and logs are runtime state and must not be committed.
`bind_local(name)` returns a listener inside the private root; the caller owns
its server, authentication policy and join. With a mount attached, keep the
callback transport alive through mount detach, then drain the server before
closing the remaining host services. The same filename cannot be rebound during one host lifetime.
Stale socket files from an earlier lifetime can be replaced under the root lock.

Accessors return the **same** services used by ingest: `owner`, `platform`,
`files`, `ingest`, `plugins`, `logging`. Callers must not close these services
independently. `wait_failure()` exposes accepted read/CAS failures, Owner file/route worker and logging
termination to a daemon's shutdown select. Logging dispatch is host-owned;
the executable may install this single owner globally, or a library caller
can use its dispatch. The crate does not install a second global subscriber.

`close()` first drains any composed mount (including real native replies), then
drains accepted reads and ingest, closes provider
processes, closes Owner (including routes/file workers and its CAS), closes
the ingest SQL pool, then drains logging and releases the root lock. Every
step is attempted after a failure. Errors retain typed primary/cleanup
causes; repeated close observes the same final result. A polled close keeps
running if its observer is dropped. Drop starts that same join when a Tokio
runtime is available; shutting down the runtime or killing the process still
requires the existing durable recovery contracts, not a flush promise.

## Published writeback coordination

`FileHost::writeback_page(after: String, limit: u32)` forwards to the existing
mount's owned writeback runtime. Its `mount::WritebackPage` contains `mount_id`,
`source_node_id`, the configured `space`, `source_epoch`, `required_applied`,
`through`, `exhausted`, and the raw `entries: Vec<weft_writeback::Snapshot>`.
The limit is strictly 1 through 128. `through` is the last raw session UUID
(the input cursor for an empty page), and `exhausted` means raw length is less
than the limit. Filtering out dirty or acknowledged sessions must not change
cursor advancement. Start each sweep from an empty cursor: new UUIDs can sort
before the previous sweep's cursor.

The gate first reads the writeback page, then reads `Owner::item_state` for the same
database and configured space. `required_applied` is a conservative publication
fence taken after the page, not a vector stored by the original publication
transaction. It can include later operations. A receiver must cover every
writer counter; its local epoch/head/catalog revision are not comparable to
the source's local counters. The raw page also contains unpublished sessions;
only `Published` sessions with a projected receipt are candidates for remote ACK.

`acknowledge_writeback(session_id, FileReceipt)` calls the original exact writeback
acknowledgement. The caller must first establish the intended remote node's
metadata fence and complete, durable verification of that receipt's exact
hash/size. Current Item Ready, a successful RPC, a manifest, or partial cache
coverage cannot acknowledge an older receipt. `retire_writeback(session_id)`
is separate and retains the original ACK and zero-pin requirements; Busy is
retryable. These methods use the existing mount slot and `Inner::owned`, with
the existing snapshot ordering and close barrier. No mount yields Conflict,
close rejects admission, and dropped observers do not abandon admitted work.
No network request is made while these gates are held.

`with_lan_files(LanConfig, app_id, workspace_id) -> Result<LanConfig>` attaches
the same existing FileStore to a caller-owned authenticated listener with live
workspace-scoped authorization on both FileService RPCs and FileHttp tickets
(and `with_lan_files_authorized` accepts explicit authorizer hooks for roles
that also serve older immutable published writeback hashes). It creates neither
a second writer nor a ManagedFiles runtime. Configure once so FileService and
FileHttp share the registry, and stop/join the external listener before host
close. The helper does not supervise that listener or provide a NAS ACK service.

Direct source contracts cover raw pagination, exact old-version receipts,
same-database fences, ACK/pin/reopen behavior, bounded admission and observer
drop during close. This file integration continuation was prepared source-only; its tests,
the product coordinator, actual NAS and mounted writeback remain subject to
central verification.

## SQLite refresh and strict existing opens

Owner and ingest use separate SQLite pools for the **same Store identity**.
The durable ingest `open_with_completion` observer is frozen during construction. After
each owned start/withdraw task has finished its SQL and provider/disk cleanup,
it awaits `Owner::storage_write` with an empty closure. This uses the existing
change channel to wake Item consumers, including when an attempt publishes
some files and then fails. It is a refresh notification, not a publication
or execution acknowledgment. A callback failure does not rerun the provider
or undo a committed job. It is returned together with business/cleanup errors
and retained by ingest close. Completed-job replay also notifies, without
another provider attempt. Invalid requests rejected before an owned task is
admitted do not invoke the observer. Hosts must drain ingest before Owner.

Native `Store::open_existing` and `Owner::open_existing` reuse the existing
validation/actor paths, without bootstrap. SQLite disables SQLx
`create_if_missing` **after URL parsing**, even for `mode=rwc`; a missing file
stays missing. Missing tables and old schemas are rejected without repair.
Root 5 / Item SQL 6 / body 2 stay unchanged. PostgreSQL uses the same existing
schema validator as ordinary service open. The new existing-only API is
native; it makes no OPFS file-existence guarantee. General `Store::open` and
`Owner::open` remain the independent initialization-capable APIs.

## Real providers and reads

Register an explicitly chosen plugin SDK/host `Registration` with `register_local_import`.
Its plugin ID must be `weft.local-import`; executable and exact artifact are
checked by the existing plugin SDK/host handshake. `resolve_local_source` calls the real
Local-import provider provider and returns its Target and bounded root context. Supply this
context explicitly to each durable ingest start/resume. No path, account or route is
inferred after reopen.

Local-import provider sidecar bytes remain bounded provider observations. The caller can inspect
`Target.metadata`; this host does not promote untrusted sidecar title/author/
tag fields into Item properties or invent site identities. A selected directory
also imports its JSON files as ordinary files, retaining their original bytes.
A selected single file retains local-import provider's boundary: it grants no sibling-sidecar
access. Local-import provider's file-version checks and lack of a directory-wide snapshot remain.

`read_item(space, item_id, offset, length)` queries the current Item metadata
and matching local Ready fact, then opens the existing pinned CAS reader.
It checks each returned chunk's integrity. Length is at most 256 KiB, ranges
must stay within the file, and at most 16 requests are admitted with no extra
waiting queue. Each result includes its hash, offset, bytes and EOF. Each call
pins one immutable revision; a caller combining calls must compare hashes.
No download is started, no entire file is buffered, and a Ready row alone
does not bypass the CAS checks. An accepted read's CAS/worker failure stops
further read admission and remains in the failure signal and close result,
even when its observer has been dropped. Invalid ranges or absent Items are
ordinary request errors. Durable ingest/plugin SDK/host/CAS retain their own documented queue,
staging, stream and manifest bounds.

## Central verification

The 2026-09-20 central macOS run passed the strict-existing Store and Owner
contracts, 19 ingest process contracts and six real local-import host contracts.
The two ignored ingest subprocess entries were invoked by their parent tests.
A fresh isolated PostgreSQL database passed the strict-existing validator;
WASM checks for the affected shared crates and strict all-target Clippy also
passed. An offline Linux x86_64 container using the existing Rust 1.98.1
builder separately passed the same 19 ingest and six file-host contracts,
plus strict-existing Store and Owner tests. Product-host validation and the
production filesystem mount remain separate work. The container run does not
claim NAS deployment or native filesystem integration.

For reproduction, build local-import provider centrally from the same source/lock, then set
`WEFT_LOCAL_IMPORT_EXECUTABLE` to that native binary. The file-host test uses
the source-built `weft_local_import::ARTIFACT`; product tests additionally
require `WEFT_LOCAL_IMPORT_ARTIFACT` from that exact local-import provider build/manifest.
Missing fixtures fail explicitly. Tests never invoke Cargo or install tools.

Focused commands, in the integrated Weft root, with the parent's shared target:

```sh
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked -p weft-storage --test persistence native_open_existing_never_creates_or_repairs_sqlite
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked -p weft-core --lib service::tests::existing_owner_preserves_identity_and_refreshes_an_external_sqlite_commit
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked -p weft-ingest --test process_contract
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked -p weft-file-host --test local_import
```

The separate PostgreSQL validator contract must use a fresh, empty, isolated
database through `WEFT_TEST_DATABASE_URL` (never a product database):

```sh
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked -p weft-storage --features postgres --test persistence postgres_open_existing_only_validates_the_provisioned_schema -- --ignored --exact
```

The process contracts cover actual local-import bytes, nested directories,
sidecars, Ready/hash/UUID/scope checks, bounded reads, source changes after
publication, provider failure, terminal withdrawal and explicit restart.
An Owner barrier holds a real completed import's notification while a dropped
host-close observer is drained; Owner must remain open until notification
finishes. Durable ingest's actual SDK process fixture additionally covers active read
cancellation, partial publication, callback failure and retained close errors.
These contracts are not FSKit/Finder/TextEdit/IINA acceptance or a scale/p95
measurement. Production mount composition and acceptance are FSKit host integration work.

## FSKit host integration mount composition

The daemon creates its root Item using the existing Item storage API, then calls
`FileHost::initialize_mount(MountOptions)` once for a fresh domain, or
`open_mount(options)` for an existing domain. Both return `Arc<MountHost>`
implementing `weft_mount_bridge::MountService`. Options contain the existing
`MountConfig`, required `filesystem_type: weft_mount_bridge::FileSystemType`,
explicit file cache/writeback budgets, local uid/gid, volume name and an
optional existing authenticated core Client for remote fixed versions.
Parse the selected package type explicitly on both initialize and reopen;
the default production caller uses `FileSystemType::parse("weftfs".into())?`.
There is no implicit type or inference from a resource URL.
There is no mount CLI in this crate.

Initialization installs the catalog's schema 5 and writeback's schema explicitly.
Existing opens require both schemas and the private `mount-cache/format` and
`mount-dirty/owner.json` markers. Older schemas, missing directories and missing
markers fail without repair. Writeback opens against the same Store pool used by
ingest. FileHost retains a clone of the actual FileStore before `attach_files`;
Writeback and Owner therefore share CAS pins and disk ownership. There is no second
reader, dirty journal, publication planner or graph transaction implementation.

The containing daemon supplies an authorizer and listener. Register the same
mount instance with the existing Connect composition:

```rust,ignore
let mount = host.open_mount(options).await?;
let router = weft_mount_bridge::rpc::register(
    mount.clone(),
    authorizer, // Mandatory weft_mount_bridge::rpc::Authorizer.
    connectrpc::Router::new(),
);
let service = weft_core::rpc::configured_service(router);
// Own and join core::server::serve_tcp_service(listener, service, stop).
```

Production startup is ordered as follows:

1. Serve this registered service over an authenticated loopback connection.
   A's native bridge uses independent ordinary and completion connections.
2. The extension bootstraps with mount UUID and `ExtensionProcess { pid,
   start_identity, launch_nonce }`. The identity is Darwin libproc's exact
   `seconds:microseconds` start time and a process-static UUID. Repeated
   probe/load bootstrap for the same complete identity returns the same public
   session. Bootstrap does not attach or reconcile.
3. `MountInfo.root` is a query snapshot with no native token. The host keeps one
   separate session-root lease. Activation calls existing `GetRoot(mount_id)`
   through `root_item()`, obtains a fresh native token and delivers that FSItem.
   GetRoot requires successful bootstrap. `NativeReady(session)` signals only
   installed FSKit callbacks.
4. The external mount command must actually succeed and verify the OS mount
   table. The owning daemon then calls
   `MountHost::attach_mounted(path: PathBuf) -> Result<weft_mount_bridge::MountInfo>`.
   This uses the complete process identity already registered by Bootstrap and
   NativeReady, through the existing strict `AttachRequest` path. The host checks
   a canonical nonsymlink OS mount point whose type exactly matches MountOptions,
   and mount publisher verifies its root inode;
   only successful `Publisher::attach` installs the mount publisher session and wakes
   reconciliation. Attach returns the same public bootstrap session. The mount publisher
   session in a callback ticket is a separate UUID and is preserved exactly.
5. Keep the service available while mount publisher executes bounded reconcile rounds,
   yielding between rounds while `more && mounted`. Owner changes and directory
   enumeration wake the existing publisher. An unmounted host retains backlog.

Ordinary create prepares and durably imports a real empty CAS object outside
SQL, then calls catalog `create(&Store, &CreateEntry)` for its Item storage Create/Link,
Ready fact and metadata transaction. Rename/unlink and native attributes/xattrs
use the catalog APIs. Successful writeback write/truncate calls catalog `touch_file_native`
with the exact native incarnation and a stable operation UUID. Close reserves the writeback session UUID for sealing
and publication, then refreshes Owner without another metadata touch. A
write-capable open with no mutation preserves mtime/ctime; actual same-byte
writes still touch metadata, and close preserves later explicit time updates.
Touch receipts contain no retry clock. The host rereads current
attributes before assigning a new snapshot sequence, so an older idempotent
metadata receipt cannot relabel old values as new. Metadata and writeback bytes have
their documented separate transaction boundaries; metadata failure is returned
even if bytes already committed. Writeback completion/recovery always awaits a real
`Owner::storage_write` no-op notification, including failure cleanup.

Open takes a client UUID, fixed `ItemIdentity` and `native_incarnation`.
The session/occurrence/FileId/incarnation must match an existing native retain;
a latest occurrence is never a fallback for an unretained file. Each open owns an independent
Mount catalog OpenFile lease. Clean reads use file cache `open_local` or the explicitly configured
`open_remote` on a fixed manifest; they never call `FileHost::read_item` again.
Old clean handles keep their original size and sequence after a replacement.
Dirty handles share the existing writeback writer only within `(FileId, incarnation)`. Every writeback write
is durable before acknowledgment; flush joins ordered inspection without
prematurely sealing a still-open writer. Last-writer close seals and joins the
actual writeback publication. Repeated close keeps its error. A valid current-session
Close of an absent UUID succeeds, allowing cleanup after an uncertain failed
Open; an old session is Stale. Size updates on directories/links are ignored.

For an ordinary file Inspect with no active publication, the scheduler uses
Mount publisher's `reconcile_with_inspector` hook. It samples this same catalog and actual
Writeback writer before and after native stat. A dirty size requires the same Item
space, canonical object and initial file; the sample includes the writer's
session UUID and durable revision. Writes, truncates, size attributes, opens,
last-writer seal and explicit recovery share the existing snapshot gate. A
sample therefore joins an in-flight mutation rather than treating its old SQL
revision as stable. This gate is released before native stat or waiting for a native reply.
After close, sampling rereads the current catalog, including a seal which has
already reached Published. Changed samples restart bounded mount publisher discovery
without advancing the old cursor. Stable size, identity, kind and link-target
mismatches remain errors, and publication/staging checks remain strict.
Inspection errors keep their real typed source and the existing first-error
close behavior. No extra dirty state, reader or global wait-for-clean is added.

Under that same gate the inspector first reads the occurrence's applied row,
then calls `attributes_native` for that exact row's incarnation before sampling
its writer. This is the same content resolver used by native attributes. An
applied occurrence is sampled in its row's incarnation; a retained native
temporary may own that same generation's writer. A consumed temporary with no
applied row remains NotFound for this occurrence-only inspector, while exact
native queries can still read its history. Another incarnation's writer cannot
supply the sample's size or durable revision. The gate still ends before native stat.

There are at most 64 admitted ordinary operations, 128 active handles and 128
completed handle receipts. Closed handle receipts can be evicted; client UUIDs
must never be reused for another Open. Blocks are at most 256 KiB, directory
pages at most 128 entries, and catalog/file cache/writeback maintain their own storage limits.
Metadata reads consult an active writer only for its exact file and incarnation.
A lookup or page that discovers a writer releases the snapshot gate, acquires
CAS use and repeats the observation before delivering a retain or handle.
Immutable local reads use the FileReader's own CAS pin for their full lifetime.
Admission uses owned tasks: dropping a request or close observer never cancels
the accepted SQL/disk work or its refresh, and failures reach `wait_failure`.

If an ordinary directory page's first `BEGIN IMMEDIATE` returns SQLite
`SQLITE_BUSY` (query code 5), the host records the anonymous database diagnostic
and returns `Capacity` (EBUSY). The caller can submit the same lease and cursor
again. The host does not retry. A second observation under CAS use, lifecycle
work, commits, rollback and mutations retain their existing failure handling.

## Native content incarnations

Wire `Snapshot.native_incarnation` and `ItemRequest.native_incarnation` are
nonzero. Wire Entry and ItemIdentity keep their existing fields. The catalog
owns persistent file incarnations; directories and cycle links use their
physical FileId (root is 2). Writeback in-place writes, truncates and seals preserve
the incarnation even when the CAS hash or content revision changes. External
SetFile publication installs a new incarnation with the same public FileId.
All realized aliases of that content use that incarnation, and each alias is
updated only by its own real Create/rename-over callback.

`attributes_native` selects the exact occurrence and incarnation, including
retained tombstones. A native object first delivered for a publication temporary
keeps that original identity after installation at the final alias. While that
incarnation is current, its temporary identity sees the same writeback content and
metadata as its aliases; retirement freezes that incarnation's catalog content
and attributes. A real matching native retain permits `open_retained_file` on
that tombstone. The strict ordinary mount catalog `open_file` behavior is unchanged.
Old file cache readers keep their original manifest and snapshot size/sequence. A/C
share native objects and monotonic attribute high-water marks only within the
same `(FileId, incarnation)`; Swift still reports the stable external FileId.

Write admission uses catalog `validate_native`; metadata mutations and native
xattr access also validate incarnation inside their SQL transaction. This
checks canonical current content, including when another alias still exposes
the old generation. A retired native object cannot mutate the new generation.
Xattrs have no historical byte store: old-generation native get/list returns a
typed conflict. Writeback's existing expected-file transaction remains the final
publication fence. Metadata touch, owned close, first errors and Owner refresh
retain their existing responsibilities.

Rename/Remove callbacks echo the actual native incarnation; Rename's over-file
and over-incarnation options must be present together. `mutation.item` describes
the actual temporary/native identity, while Applied.entry may describe the
final namespace occurrence. Only mutation.item receives a token; an entry copy
shares it only if the complete identity matches. Neither parent nor over-item
allocates a token. A's synchronous native retirement disconnects dedup before
C releases its Items lock; asynchronous cleanup then closes only the original
native ID and exact tokens.

This delta covers remote content replacement at the same parent/name. A change
which combines content replacement with a move or rename remains an explicit
catalog Conflict with pending work; it must not advance the publisher cursor or
invent a receipt. That combined case is not implemented by this delta.

The new `mount::callbacks::tests::incarnation_tests` source covers real
SQLite/CAS/file cache/writeback old/new readers, per-alias replacement, temporary identities,
ordinary same-generation writes, exact reclaim, and two independently completed
reply IDs. The latter uses real catalog SQL and the production private reply
handler/registry/turn, not mount publisher's private Gate or a fabricated mounted syscall.
An additional callback test covers owned waiting after an observer is dropped.
These contracts are prepared source only. Central must run them together with
Mount publisher Gate/Task contracts and the unchanged production graph fixture. The SDK
same-fileID probe does not establish production multi-Create alias publication
or the complete mounted graph contract.

## Native leases and callback drain

GetRoot, Lookup and every `MutationResult.item` allocate a fresh `retain_id`.
The session records each exact token and counts references to its physical
(occurrence, FileId, incarnation) identity. Only the identity is needed to
authorize subsequent reads of that incarnation's catalog history. A lookup does
not open a file, retain a second copy of its catalog row, or consume a directory
callback slot. Native references last through successful FSKit reclaim or real
detach; they are not a cache that the host can evict. Counts for directories
also keep their original activation available for old handles. The independent
catalog lease budget is one root, 128 open file handles, and 64 concurrent
directory callbacks. Parents, over-item, page (including both dot entries), and
attribute snapshots have no token.
An Applied callback's optional entry shares the mutation-item token when they
name the same occurrence, FileId and incarnation. Mount publisher reproject retirement can return the new installed
entry while the actual callback removes the old temporary inode; that separate
publication entry has no native token. Mutation uses exact actual operands and
staging to retrieve the actual fixed object/tombstone. The entire Begin DTO,
including its token, is replayed without allocating again.

Reclaim carries `{ target: ItemRequest, retain_id }` and removes only that exact
session/occurrence/FileId/incarnation lease. A delayed old reclaim cannot delete a later
lookup's lease. Duplicate absent tokens in the current live session are harmless;
cross-session or mismatched live-token targets fail. Reclaim runs directly in
the resource registry, wakes retirement when the last physical directory reference
is released, remains available while ordinary admission is closed,
and uses the independent completion connection. It never waits for SQL or the
ordinary snapshot gate. A stores the original token on each native object and
owns a bounded queue for surplus tokens when Swift reuses an FSItem. C invokes
owned release draining outside its lock after ordinary native blocks, and A
joins it after publisher delivery before Complete. Delivery errors follow the
same cleanup path; no native block is replied twice.

To identify a native resource rejection, query the extension's unified log:
`/usr/bin/log show --last 10m --style compact --predicate 'subsystem == "studio.everglow.weft.fskit" AND category == "MountResource"'`.
Records contain only a source, errno and two counts. For
`bridge_retain_reserve`/`bridge_retain_track`, the counts are received but
unadopted tokens and outstanding reservations; OS-owned vnodes are excluded.
`bridge_directory_callbacks` and `swift_callbacks` report use and limit.
The host's JSON-lines target `weft::mount_resource` records only
`fields.source`, `code`, `a`, and `b`: e.g. `host_operations`,
`host_begin_directory`, `host_page_target`, `host_page_dots`,
`host_page_catalog`, `host_page_attributes`, or `host_page_convert`.
A full managed read queue reports `writeback_use_queue`; an exclusive CAS
release reports `writeback_use_cas_lock` for writeback or `reader_cas_lock`
when opening immutable local bytes.
A cookie error, including framework code 4506, is distinct from a missing
host lease or a busy resource. These are failure counts, not traversal counts.

Begin reserves a reply ID, full public session, mount publisher ticket and exact actual
callback before invoking mount publisher. Its owned tracker first takes a private callback
turn, then the snapshot gate, and enqueues mount publisher SQL. Every callback follows this
order. The turn mirrors mount publisher's existing serial callback lane: a later attempt
cannot hold the snapshot gate behind an earlier native reply. The production
reply handler constructs the full DTO and releases the snapshot gate before
publishing Applied or Failed
(including real SQL errors) to a watch slot, then waits for the independent
Complete oneshot. The owned tracker joins `Task::wait` before releasing its
callback turn; Begin does not wait for that task. Complete and Reclaim acquire
neither the turn nor the snapshot gate. Complete
validates the full original request and directly signals the registry, then
joins that owned result. The mount publisher Gate lease therefore lasts through actual
native completion, not merely SQL commit. Ordinary writes/attributes are never
classified by matching an active FileId.

`NativeReplyOutcome::Replied` confirms that a real positive **or negative**
native block returned and its captures/retains finished cleanup. It does not
mean SQL or namespace publication succeeded. C returns native success after
delivering an ordinary Failed DTO; real SDK construction, retirement or reclaim
failures still fail. A acknowledges an owned Failed delivery only when Begin,
native reply, retain drain and Complete all succeed, preserving every real
failure and any earlier session failure. This uses the existing wire shape.

Before exposing a Failed DTO, B binds only a top-level catalog
`ObsoleteRejected { reason }` to the slot's immutable full Begin. The catalog
emits this classification only after successful SQL rollback; its reasons are
`SameIncarnationContentChanged` and `DesiredFileChanged`. After the actual owned
Mount publisher Task returns, the same top-level reason plus that slot's Replied outcome
allows Complete to acknowledge delivery. The logical SQL rejection still
belongs to mount publisher. B never unwraps Rollback/Cleanup, infers success from equal wire
errors, or treats a generic Conflict as obsolete. CompleteFailed always retains
the real native failure. Existing first failures and admission stops are never
cleared by a later delivered rejection.

Mount publisher owns the separate whole-step decision: every accepted attempt must retain
the same rejection without an Applied attempt, real reply/drain failures must
remain fatal, the actual syscall must return EAGAIN, and the durable phase,
absence of a receipt and descriptor namespace must prove no installation.
Only then may it reverse and reconcile the obsolete intent. A Complete ACK is
not that proof or a publication receipt. Sticky retry/ABA/mixed-attempt handling
stays in mount publisher's existing Gate, not in this host's replay registry.

The registry bounds active replies at 64 and completed replay slots at 128,
with 64 Begin observers and an independent 64 Complete observers. Incomplete
slots are never evicted. A completed slot is evictable only after its mount publisher ticket
retires; a monotonic retired-step floor rejects an unknown old reply instead of
entering SQL again. Identical IDs/payloads replay the same DTO, while rebinding
any ticket/actual field fails. Observer drop, socket disconnect or a timeout
does not release a pending slot or count as drain.

Before requesting the OS unmount, the owning daemon awaits
`MountHost::prepare_unmount() -> Result<()>`. This stops and joins the scheduler,
then joins mount publisher's accepted syscalls and actual native replies before releasing its
root directory descriptor. Preparation is an owned, shared completion: dropping
its observer does not cancel the drain, and repeated calls return its retained
result. It serializes with an already accepted Attach and rejects later Attach.
It does not set global closing, seal the callback registry, mark the native
session detached, or close readers/writeback/Owner. Native synchronize, flush,
close, Reclaim, Begin and Complete remain available through normal preparation.
An earlier fatal failure and its admission stop are preserved, never cleared.

Keep Connect serving while the daemon performs the exact owned normal OS unmount
and verifies the mount table. The native unmount callback stops ordinary native
admission, drains its current handlers and calls `Detach(session)`. Detach joins
the shared publication preparation, actual replies, all session handles/readers
and leases, then writeback/cache. Only successful detach allows the bridge to
treat late SDK reclaim as local object cleanup. Await `MountHost::close`, drain
native work again, close transport and join its server, then close FileHost/Owner.
Preparation is only a publication barrier; an OS unmount failure still requires
real detach or proven process exit before full close can finish. Preserve a
preparation error while attempting the required OS cleanup. Full close combines
the retained preparation error with its existing typed primary/cleanup failures;
repeated detach/close returns the same result.

If the OS mounted successfully but attach fails, preserve that error, prepare
publication, and actually unmount while Connect remains available. Native detach
also drains a bootstrapped session that never attached. An unsuccessful mount command alone cannot release
the session: without native detach or verified process exit, close remains pending.
`MountHost::close` drains mount resources while Owner remains available; join the
mount listener next, then call the product/FileHost close to finish Owner cleanup.

Disconnect is a typed failure: it stops admission/publication and retains
resources. On macOS a registered `kqueue` EVFILT_PROC/NOTE_EXIT watcher binds the
PID to a verified start identity both before and after registration. Only its
actual exit event resolves missing replies with ReplyLost and permits joining
cleanup; it never synthesizes successful replies. Registration races or inability
to prove exit fail explicitly. Without proof, close deliberately remains pending.
Timeouts are used only by tests to observe noncompletion. Non-macOS builds can
exercise unmounted composition, but cannot bootstrap or attach FSKit.

## FSKit host integration source-only verification handoff

This worktree did not build, run tests, generate bindings, install, sign or mount.
The new contracts use actual SQLite/CAS, authenticated loopback Connect and macOS
process observations. Registry component contracts cover SQL error delivery,
observer loss, exact payload replay, independent Complete, native reply failure,
slot bounds and token-generation races; they do not emulate a mounted FSKit
callback. Real mounted publisher syscall/block ordering, kernel caches and
Finder/TextEdit/IINA acceptance remain central validation requirements.

Preparation contracts additionally hold an owned scheduler-tracker barrier,
drop a preparation observer, repeat the join, and use real SQLite/CAS native
control operations before and after preparation. A macOS descriptor-only
contract opens the local OS root through the actual mount publisher publisher with its
scheduler stopped, then observes that exact root descriptor disappear without
polling the dropped preparation observer. It runs no projection against that
directory and does not represent an FSKit mount or an observed EBUSY result.
A real failed publisher open checks retained preparation and full-close errors.

Inspection contracts use real SQLite/CAS/writeback writes and sealing, including a
held Immediate transaction which proves the second sample waits for an
uncommitted write. They check same-size revision changes, fresh catalog reads
after last-writer close, unrelated clean inspection, fixed old file cache reads and
typed SQL failures. Mount publisher's separate low-level contracts compare against actual
local filesystem stat results and check bounded cursor-preserving retries;
they do not emulate or establish an FSKit mount.

The additional exact-incarnation inspection contract covers an applied alias
whose writer is owned by a retained temporary, a later generation's dirty and
sealed writes, fixed old native attributes, and the NotFound boundary for a
consumed temporary without an applied row. Six `mount::callbacks::tests::rejection_tests` use real
catalog transactions with the private production reply handler, turn, registry
and completion classifier: both obsolete reasons, dropped observers, exact
replay, an independently completed second attempt, ordinary query/reclaim,
negative reply plus a real reclaim failure, generic SQL Conflict, equal wire
errors, and preserved nested/previous failures. Typed carrier checks do not
pretend to inject a database rollback failure. These are composition contracts;
Mount publisher's actual Gate/Task, sticky ABA/mixed attempts and mounted EAGAIN/namespace
proof require its own contracts and the unchanged central graph fixture.

Close timestamp contracts use real SQLite/CAS/writeback state to distinguish a
zero-operation session from same-byte writes and same-size truncates. They
check a shared writer whose last resource belongs to a read handle, fixed old
readers, repeated close, and explicit mtime after a mutation. Publication and
its catalog revision still complete while close preserves the existing time
attributes. These contracts do not establish TextEdit save acceptance.

Integrate D's schema-5 incarnation catalog and typed obsolete rejection, mount publisher's
inspection/rejection envelope, and A/C's negative-reply completion changes before
verifying this delta. The public wire shape is unchanged. The parent resolves
workspace membership/lock once; this worker
changed neither. Use its single
shared target, with no concurrent worktree builds:

```sh
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked --offline -p weft-file-host --lib mount::callbacks::tests::rejection_tests -- --test-threads=1
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked --offline -p weft-file-host --lib mount::callbacks::tests::incarnation_tests::inspection_samples_applied_incarnation_with_a_retained_temporary_writer -- --exact --test-threads=1
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked --offline -p weft-mount-publisher --lib -- --test-threads=1
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked --offline -p weft-file-host --lib mount:: -- --test-threads=1
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked --offline -p weft-file-host --test mount_contract -- --test-threads=1
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo clippy --locked --offline -p weft-file-host -p weft-mount-publisher --all-targets -- -D warnings
```

The existing local-import test additionally needs the exact central local-import provider fixture
described above. The production OS command and CUA procedure live in
`tools/fskit/README.md` in the integrated workspace. That workflow must call the
typed attach API after actual OS mount verification; this library provides no
standalone command that pretends those steps happened.
