# Native file host

`weft-file-host` owns the existing Store, Owner, native CAS/ManagedFiles,
plugin Host, durable ingest runtime and one P07 Logging owner. It adds no
schema, job scheduler, provider protocol, account policy or filesystem mount.
This composition supports native Unix (macOS/Linux) and a private local SQLite
library. Network nodes can continue to use the existing PostgreSQL Store API;
this directory host does not provision PostgreSQL.

## Public lifetime

`FileHost::initialize(Config)` creates a **new** private root. Existing paths,
including empty directories, are rejected. `FileHost::open(Config)` requires
the current database and its `cas`, `staging`, and `logs` directories. Both
return `Arc<FileHost>`. Config contains `data_root`, explicit P12 ingest
configuration and a P07 log filter. No plugin is registered or job started
automatically. Partial initialization remains on disk for diagnosis; a later
open cannot reset or repair it.

The root is mode 0700 and exclusively locked until close has drained all
services. The database is `library.sqlite`, initially mode 0600. Database/CAS,
credentials, staging and logs are runtime state and must not be committed.
`bind_local(name)` returns a listener inside the private root; the caller owns
its server, authentication policy and join, and must drain it before closing
this host. The same filename cannot be rebound during one host lifetime.
Stale socket files from an earlier lifetime can be replaced under the root lock.

Accessors return the **same** services used by ingest: `owner`, `platform`,
`files`, `ingest`, `plugins`, `logging`. Callers must not close these services
independently. `wait_failure()` exposes accepted read/CAS failures, Owner file/route worker and logging
termination to a daemon's shutdown select. Logging dispatch is host-owned;
the executable may install this single owner globally, or a library caller
can use its dispatch. The crate does not install a second global subscriber.

`close()` stops admission, drains accepted reads and ingest, closes provider
processes, closes Owner (including routes/file workers and its CAS), closes
the ingest SQL pool, then drains logging and releases the root lock. Every
step is attempted after a failure. Errors retain typed primary/cleanup
causes; repeated close observes the same final result. A polled close keeps
running if its observer is dropped. Drop starts that same join when a Tokio
runtime is available; shutting down the runtime or killing the process still
requires the existing durable recovery contracts, not a flush promise.

## SQLite refresh and strict existing opens

Owner and ingest use separate SQLite pools for the **same Store identity**.
The P12 `open_with_completion` observer is frozen during construction. After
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

Register an explicitly chosen P05 `Registration` with `register_local_import`.
Its plugin ID must be `weft.local-import`; executable and exact artifact are
checked by the existing P05 handshake. `resolve_local_source` calls the real
P09 provider and returns its Target and bounded root context. Supply this
context explicitly to each P12 start/resume. No path, account or route is
inferred after reopen.

P09 sidecar bytes remain bounded provider observations. The caller can inspect
`Target.metadata`; this host does not promote untrusted sidecar title/author/
tag fields into Item properties or invent site identities. A selected directory
also imports its JSON files as ordinary files, retaining their original bytes.
A selected single file retains P09's boundary: it grants no sibling-sidecar
access. P09's file-version checks and lack of a directory-wide snapshot remain.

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
ordinary request errors. P12/P05/CAS retain their own documented queue,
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

For reproduction, build P09 centrally from the same source/lock, then set
`WEFT_LOCAL_IMPORT_EXECUTABLE` to that native binary. The file-host test uses
the source-built `weft_local_import::ARTIFACT`; product tests additionally
require `WEFT_LOCAL_IMPORT_ARTIFACT` from that exact P09 build/manifest.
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
finishes. P12's actual SDK process fixture additionally covers active read
cancellation, partial publication, callback failure and retained close errors.
These contracts are not FSKit/Finder/TextEdit/IINA acceptance or a scale/p95
measurement. Native mounts remain P13–P16 work.
