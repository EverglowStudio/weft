# Weft

Shared Rust platform, developed through [Weft Workspace](https://github.com/EverglowStudio/weft-workspace).

This repository contains the shared runtime extracted from the running `weft-demo` architecture and its subsequent storage and synchronization improvements.

## Extracted components

| Path | Responsibility |
| --- | --- |
| `crates/weft-storage` | SeaORM persistence for native SQLite/PostgreSQL and browser OPFS SQLite, platform identity, graph Items and independent Loro bodies, SQL projections, receipts, jobs, pairings, and opaque relay delivery. |
| `crates/weft-core` | Typed clients, database ownership, direct calls, Connect dispatch and byte/HTTP transports, subscriptions, cancellation, peer synchronization, and bounded file transfer. |
| `crates/weft-ui` | Item document editing sessions and typed state streams, plus common connection phases and UI errors. |
| `crates/weft-plugin-sdk` | Independent plugin protocol, provider trait, bounded Connect/UDS transport and instance-bound call leases; no product storage. |
| `crates/weft-plugin-host` | Native plugin process supervision, bounded scheduling, attempt fencing and streamed delivery. |
| `plugins/protocol-fixture` | Separately built executable plugin workspace and real process/UDS contract tests; no business ingest. |
| `tools/weft-bindgen` | Native binding-generator CLI in an independent Cargo workspace, using the pinned UniFFI submodule. |
| `proto/weft/v1` | Item organization/body, file, job, and relay protocols used by Connect code generation. |
| `vendor/sqlite-wasm-vfs` | Existing OPFS VFS and its upstream provenance; excluded from workspace membership. |

Counter, Echo, replica operation logs, their Connect protocol and UI sessions belong to `weft-demo-storage`, `weft-demo-core`, and `weft-demo-ui` in the demo repository. Weft has no Counter API or compatibility re-export. Loro version-vector counters and generic resource/operation metrics remain platform concerns. File transfer bounds buffers and requests independently of file size.

The demo remains a consumer and owns its FFI facade, binding build orchestration, daemon/server entry points, platform hosts, and end-to-end scenarios. Complete Trove and Aster products, real agents, mobile background execution, and arbitrary-size file/directory synchronization are not implemented by this extraction.

## Standalone build

Install Rust 1.98.0 and `protoc`, then run from this repository root:

```sh
git submodule update --init --recursive
cargo build --workspace --locked
cargo test --workspace --locked
cargo check --workspace --features weft-core/postgres --locked
cargo check --workspace --target wasm32-unknown-unknown --locked
```

The toolchain file pins Rust 1.98.0 and includes the WASM target. Cargo defaults to two build jobs with incremental compilation disabled. Set `CARGO_TARGET_DIR` externally to reuse a build cache; no machine-specific target path is configured here. PostgreSQL integration tests additionally require an isolated database; compiling the PostgreSQL feature is not a live database test. WASM compilation is not browser or OPFS runtime validation.

Weft owns three gitlink-pinned fork submodules, excluded from its platform Cargo workspace:

| Submodule | Responsibility |
| --- | --- |
| `uniffi-rs/` | Runtime, macros, and binding generation |
| `connect-rust/` | Connect runtime and code generation |
| `loro/` | Document CRDT, batch import and native LoroGraph directed property multigraph with per-source outgoing edge order |

The selected Weft revision's gitlinks are the version locks; final E03 revisions are recorded with its validation evidence.

Standalone builds use relative path dependencies. Fixed Git consumers resolve the platform and nested fork packages from the same full Weft revision. Connect uses Tokio timers on native targets and gloo-timers directly on WASM, without depending on UniFFI; the original UniFFI URL root patch is no longer needed. Binding generation must use the resolved platform's fork, keeping runtime, macros, generator, and generated host on one source. The UniFFI generator uses resolved package sources, removes Cargo's revision query from repository URLs, and pins host dependencies to the full resolved commit. No demo checkout is required to build Weft.

The generator is a separate workspace so CLI features do not enter runtime builds. Build it with `cargo build --manifest-path tools/weft-bindgen/Cargo.toml --locked`. Its path dependency also makes the UniFFI facade and generator packages discoverable to Cargo Git consumers; Cargo does not automatically scan nested Git repositories.

## Storage composition

`weft_storage::Store::connection()` borrows the existing SeaORM connection. Application repositories use it without creating a second pool or database owner. `weft_core::service::Owner::storage` and `storage_write` run closures on the platform's serial database actor; `storage_write` publishes a local change wakeup after success. Dropping a queued call skips its closure. A started operation runs to completion, including transaction commit or rollback, and `Owner::close` waits for it before closing storage. Wakeups are not durable acknowledgments.

`weft_core::service::StorageFuture<'a, T>` is the public return type for storage closures: native targets use `futures::future::BoxFuture` (`Send`), while WASM uses `LocalBoxFuture` so browser SQLite work stays inside its owning database actor and realm. The submitted closure and its result still require `Send + 'static`; the future borrows the actor's `Store` for `'a`. A local WASM future does not permit moving the database connection between Workers.

The database identity lives in `weft_metadata`, independently of application tables. SQLite initialization rejects existing `weft_` tables without `weft_metadata`; ordinary PostgreSQL open validates the platform schema and requires explicit initialization. Old layouts are not migrated or supported. Application services can compose `rpc::router` with their own generated services and use `rpc::configured_service` and `port::Endpoint::with_service` for the shared transport.

## Persistent HTTP relay

`weft_storage::relay` provides opaque command delivery using the existing Store. `weft_core::relay` exposes the same typed `Owner` and `Client` methods over direct calls and generated `weft.relay.v1.RelayService` Connect HTTP/IPC: `relay_submit`, `relay_query`, `relay_pull`, `relay_acknowledge`, and `relay_withdraw`. The relay does not parse Codex or other application payloads, execute commands, or provide an arbitrary-URL forwarding endpoint. Hosts supply existing TLS/token authentication; app/workspace/node identifiers select data, not authentication credentials.

Create `RelayEnvelope::new(RelayTarget { app_id, workspace_id, node_id }, command_id, context, payload)`. Both byte fields are opaque. Its 32-byte BLAKE3 digest covers the ASCII domain tag `weft-relay-envelope-v1`, then app ID, workspace ID, command ID, target node ID, context, and payload in that order, each preceded by its byte length as a little-endian `u64`. Every identity field is 1–128 ASCII alphanumeric, hyphen, underscore, or dot bytes. Submit recomputes the digest. A command ID is unique within app/workspace and permanently bound to its target and digest. A matching retry returns the current durable receipt; changing the target, context, or payload conflicts. Query and ACK require that target and digest; Pull filters all three target fields.

Acceptance, receipt, counters, withdrawal, and ACK use real SeaORM transactions. The independent `weft_relay_metadata` guard row is updated before reading or mutating relay state: PostgreSQL uses a row lock with explicit Read Committed isolation, SQLite an immediate writer transaction. This serializes writers and bounded page assembly across independent pools and OS processes; Owner actor serialization is not the transaction guarantee. Relay schema is 1, and the platform layout is 3. Existing platform layouts are rejected before DDL, with no automatic migration or reset. Normal PG open only validates; initialize a fresh isolated database explicitly with `Store::migrate`/`Owner::migrate`.

`RelayReceipt.sequence` records first acceptance, including withdrawal received before its envelope. `revision` records the latest deliverable state using a database-wide monotonic counter. A withdrawal of an existing command gets a new revision even after its earlier revision was ACKed. Pull sorts by revision, and `RelayPage.through` is exactly the last included revision (the input cursor for an empty page). `has_more` also covers a page cut short by its byte budget, so the first excluded row is never skipped. Pages contain current states, not an immutable event journal. The revision cursor is a paging position, not an ACK; restart at zero to retry all outstanding deliveries.

Withdraw creates a permanent digest/target tombstone even when it arrives first, clears any retained context/payload, and stops future forwarding of those bytes. A late matching envelope returns that tombstone and cannot revive it. A page already returned before withdrawal can still be in flight. Only the application's execution owner arbitrates withdrawal versus dispatch; `withdrawn` is a relay fact, not proof that execution never started. Applications must merge newer relay states before scheduling commands. The relay makes no exactly-once external execution claim.

The receiver commits delivery locally before acknowledging `AcknowledgeRelay { command, revision }`. Only an ACK of the current revision consumes that delivery. An ACK of the original sequence after withdrawal returns the current receipt unchanged; unrelated or future revisions fail. Duplicate ACKs are harmless. ACK and withdrawal release retained business bytes, while command identity, digest, receipt, and tombstone remain permanently reserved. No TTL or automatic identity pruning can let an old command execute again. Query returns receipts, not retained payloads.

| Budget | Limit and behavior |
| --- | --- |
| Payload / context | 256 KiB / 16 KiB per envelope; empty byte fields are valid |
| Pull page | 1–64 entries, at most 1 MiB counted as payload + context + 1 KiB framing/identity allowance per entry |
| Connect messages | 2 MiB request/message limit for relay routes and responses, allowing protobuf and JSON base64 framing; decode element budget 4 MiB |
| Retained command identities | 100,000 per database, including ACKed commands and withdrawal-first tombstones; exhausted capacity rejects new IDs but permits retry/ACK/withdraw of existing IDs |
| Retained business bytes | 256 MiB per database; released by ACK/withdraw; excludes SQL/index/file overhead |

These are admission and buffering bounds, not measured throughput or physical database-size claims. Pull selects at most 65 small candidate rows before loading only the byte-bounded page. It never materializes the whole backlog. Durable receipts are not stored in a second database or process-local queue.

`RelayPuller::new(client, target)` uses the supplied platform client (`Client::peer` for configured HTTPS, or a local HTTP/IPC client) to initiate outbound requests. `next_page()` waits for a nonempty page, polling every 250 ms while idle with a five-second RPC timeout; calls are serialized and there is no background task or delivery queue. Failed calls surface to the host without advancing the cursor. It restarts at zero after each complete pass, so missing ACKs are redelivered. `acknowledge()` is explicit. `close()` cancels requests, idle sleeps, and queued readers without ACKing or withdrawing anything; reconnect starts at zero. Use `Client::independent()` when another service must retain its own lifetime on the same transport. HTTP close does not imply a remote execution/cleanup acknowledgement.

The relay contracts are in `crates/weft-storage/tests/relay.rs` and `crates/weft-core/tests/relay.rs`. They cover real SQLite persistence/reopen, generated Connect HTTP, byte and entry pagination, digest/target isolation, withdrawal-first tombstones, stale ACKs, byte reclamation without identity loss, and puller cancellation/reconnect. The storage race test launches separate OS processes with independent pools, synchronizes their start, and competes on matching/conflicting submits and withdrawal. Live PostgreSQL uses the same persistence/pagination/process and HTTP contracts, explicitly ignored unless selected with an isolated database:

```sh
cargo test -p weft-storage --test relay --locked
cargo test -p weft-core --test relay --locked
# Set WEFT_TEST_DATABASE_URL to a fresh isolated PostgreSQL database, then run sequentially:
cargo test -p weft-storage --features postgres --test relay postgres_relay_persistence_pagination_and_cross_process_contract --locked -- --ignored --exact
cargo test -p weft-core --features postgres --test relay postgres_http_durable_delivery_restart_withdrawal_and_target_contract --locked -- --ignored --exact
```

The ignored `relay_subprocess_worker` is invoked only by its parent contract, not as a standalone suite. Protocol generation or compilation alone is not evidence of PostgreSQL, HTTP, browser, or product execution acceptance.

## Items and files

`weft_core::items` exposes typed folder, document, message, and file Items. Each application/workspace owns an organization LoroDoc containing a LoroGraph; node operation IDs are stable Item IDs. Edges support multiple parents, cycles, and parallel relationships. Titles, properties and file descriptors belong to that organization document. Document and Message Items have immutable body references to independent LoroDocs. Documents contain LoroText; Messages contain a restricted Map/List/Text tree with null, boolean and integer leaves. Arbitrary properties merge per key and project to JSON; file descriptors reference immutable BLAKE3 CAS content. Item identity is independent of content hash. EAV definitions and query planning are not implemented.

Seven SQL tables store organization headers/checkpoints, organization updates/receipts, Item projections, edge projections, node-local file choices/facts, body states/checkpoints, and body updates/receipts. Indexed `item_children`/`item_parents` queries use bounded keyset pages and never load bodies. `item_get` returns metadata and `body_ref`; `item_snapshot` joins metadata with its organization version in one SQL read. `item_body_get` reads the independent body projection. Dirty graph records drive incremental organization projection. No transitive closure or materialized filesystem-path tables are maintained.

Loro update bytes remain authoritative. Transactions commit raw updates, projections and command receipts together. Local Document/Message creation atomically creates an Item and an initialized empty text/Map body; remote organization import only carries the reference. Body availability distinguishes `NotLoaded`, `AwaitingInitialization`, and `Ready`, including ready empty text and an empty Message Map. A Ready snapshot has exactly one projection: `text` or `structured`; unavailable bodies have neither. Organization and body updates can arrive in either order, without remote cross-document atomicity. Deleting an Item retains its body history and receipts; restoring the same Item reuses that body.

Each body has its own version, checkpoint and bounded cache entry. Renaming or reordering an Item does not invalidate a body draft's version. Checkpoints plus all uncheckpointed updates accelerate recovery; pending updates are retained even when their sequence precedes the checkpoint head. Failed transactions discard in-memory candidates. Existing corruption checks still scan historical bytes, and full checkpoints retain history, so cold mutation recovery is not constant time. Body history and text have explicit capacity limits, separate from file size. The platform layout is version 2, Item SQL layout is version 4, and body schema is version 2. Old layouts are rejected before initialization, without migration or deletion. The former independent Document domain, tables, catalog and protocol have been removed.

`MutateItemBody` and `Store::item_body_mutate` apply up to 256 typed operations to a Message body. `MapSet` replaces one field with real attached containers; `MapDelete`, `ListInsert`, `ListDelete`, `TextInsert` and `TextDelete` preserve other containers and export incremental Loro updates. Key/Index paths resolve sequentially within the command; list positions use element indexes and text positions use Unicode scalar indexes. Supply `expected_version` when editing a previously read position. `None` omits the precondition, while `Some([])` requires an empty frontier. A command ID binds its exact payload and optional version; retries return the original receipt and the current snapshot. Document `EditItemBody` remains the text editing API.

Body limits are independent of the organization protocol: 4 MiB total UTF-8 text, 8 MiB encoded typed Message projection, depth 16 (root depth zero), 65,536 visible values, 64 MiB raw history, 32 Mi operations, 4,096 durable batches and 256 peers per body. The exclusive cache retains at most eight bodies, 256 MiB encoded history and 64 Mi operations; these are accounting bounds, not resident-memory measurements. Commands are bounded by 8 MiB of encoded typed operations. Large edits split at actual Loro operation boundaries into raw batches of at most 2 MiB; pages remain at most 4 MiB/64 batches. All pieces, the final projection and the command receipt on the last piece commit together locally. Remote pages may expose intermediate content while catching up, and missing dependencies remain pending. Before committing a split command, a separate candidate replays the existing journal and imports each actual raw piece, checking every resulting frontier against the same schema and projection budgets as a remote import. A command whose final tree is valid but whose published intermediate state exceeds a budget is rejected atomically, without raw pieces, a command receipt or a retained candidate. For example, replacing a full body must delete the old text before inserting the replacement when inserting first would publish an oversized prefix. This check adds one bounded journal replay for split commands; no cross-piece transaction manifest or relaxed receiver budget is used. The same limits are checked during import, checkpoint recovery and rebuild.

Body Connect methods use 16 MiB protobuf and 48 MiB JSON limits before decoding/decompression, for both requests and response messages; other routes retain 6 MiB. The JSON allowance accounts for escaped document controls and the encoded typed-operation/projection string. MessagePort admits requests using the same method/codec limits and keeps response data frames at 16 KiB with the existing credit window. These are explicit protocol ceilings, not claims of measured throughput. S02 contract tests cover a nonrepeating 4 MiB multibyte body, recovery and replication, 1 MiB actual HTTP transfer, escaped JSON and MessagePort frames; execution results are recorded separately in workspace implementation evidence.

Item `Link` requires an `ItemOrderTarget` (`Start`, `End`, `Before`, or `After` an existing visible edge), and `ReorderEdge` moves an edge within its unchanged parent. These operations call the pinned LoroGraph's fractional-position and per-edge LWW implementation, including collision suffix writes. `ItemEdge.position` exposes its canonical uppercase hex position. Metadata, endpoints, identity and lifecycle remain independent; multiple parents have independent sequences. Raw synchronization carries concrete positions, not anchors to reevaluate remotely.

`item_children(Some(parent))` reads SQL ordered by position bytes then numeric EdgeId `(peer, counter)`. A 256-byte position-prefix index keeps PostgreSQL B-tree entries bounded while full positions up to 4096 bytes remain supported; equal-prefix groups use the complete position and a fixed-width numeric ID key. Roots and reverse parent listings retain identity enumeration, since roots have no parent edge and incoming edges belong to different ordering domains. Cursors store values and remain usable after the anchor row is deleted, but are live keysets, not snapshots across reorders: consumers restart after a change notification. The current Graph encoding is also a development format without old-Graph migration; non-Graph encodings are unchanged.

The direct/Connect `ItemService` shares Owner cancellation and database ownership. Persistent pairings synchronize organization updates and locally selected bodies through separate bounded loops. Body batches carry their source Item key and schema; raw import validates that context and durable acknowledgments before advancing cursors. A node can serve stored bodies without selecting them for its own active synchronization. Deselecting retains local data; closing an editing session retains the selection. Body selection and file selection are node-local and do not replicate. Metadata synchronization does not download body history or file bytes.

`weft_ui::documents::ItemDocumentSession::open` observes an existing document Item without changing its body selection and supports remote editing. `open_selected` explicitly selects the body on a local Owner before observing it; remote endpoints reject that operation. Title and body saves use separate expected versions, command queues and typed outcomes, including explicit retry after an unknown result. Trove and Aster expose explicit creation and fixed-namespace sessions over the same implementation; UI hosts retain drafts and lifecycle ownership.

Native hosts attach their CAS once with `Owner::attach_files`, select explicit source pairings with `item_select_file`, and observe `item_file_worker_failure` alongside listener shutdown. Owner close stops and drains managed file work before closing storage.

`item_open_read` obtains the existing short-lived authenticated HTTP GET/HEAD/Range capability without selecting or saving a blob. Native local reads use a verified `item_file_path`. The former 8 MiB file quota is removed: sizes and progress must fit SQL's signed 64-bit representation and the host filesystem. This representation bound is not a tested storage capacity. WASM supports Item metadata and remote reading; native CAS selection/import is explicitly unimplemented on WASM. Trove's `Library` owns bounded directory-import batches and partial/cancelled import reports.

Native CAS uses fixed 256 KiB chunks and at most 256 hashes per manifest page. `Manifest` is a fixed-size hash/size summary; the hash table stays on disk and `manifest_page` returns only the requested bounded page. Chunk indexes are `u64`. Downloads keep at most eight requests in flight, consume them in order and batch durable progress updates; cancellation drains work and preserves the verified prefix for revalidation after restart. Import, final download publication and explicit `ready_path` checks verify the complete root and persisted chunk hashes.

Publication syncs the verified candidates and uses `fs::hard_link` to atomically create final names without overwriting an existing target (no-clobber). Existing objects are fully verified and existing manifest tables are compared; corruption fails publication and preserves the existing bytes. The manifest is published and synced before the object name, and readers require both. New shard directory entries and the final publication directories are fsynced before success; manifest and object publication are separate operations, so an interruption may leave a manifest without a readable object.

`FileStore::open_reader` and async `ManagedFiles::open_reader` return a public `FileReader` with independent object/manifest descriptors and a scoped pin for one fixed hash and size, exposed through `manifest()`. Opening checks metadata without scanning the entire content. `read_at(start, end)` verifies the first complete chunk intersecting `[start, end)` and returns its slice, allocating at most 256 KiB; callers advance by the returned length for larger ranges. Empty ranges, including EOF, return empty bytes; invalid bounds fail. Reads are synchronous and belong on a native blocking worker. Dropping the reader releases its pin; closing `ManagedFiles` stops admission but leaves returned readers usable until dropped. `FileStore::pin_count` counts readers from that store and its clones, excluding independently opened stores or processes. No object GC runs in this store.

HTTP readers retain independent blob and manifest handles and verify each requested complete chunk before returning its Range slice. Opening a ticket, HEAD, or a conditional response no longer scans unrelated file content; corruption outside the requested range is discovered when that content is read or explicitly verified. A corrupt requested chunk fails the body without delivering its bytes. The owned CAS directory and publication checks establish the association between the file root and its hash table; the table is not a Merkle proof. The manifest format is v2, and older manifests are rejected without migration. Existing deployments are not upgraded by a source change.

The workspace `just perf-items --sizes 100 1000 10000 --samples 5 --warmup 1` builds the `item_scale` example and captures independent-process SQL query, edit, reopen, and real HTTP catchup measurements with CPU/RSS evidence. It is a baseline with no timing threshold. Full checkpoints retain history, so cold mutation recovery is not constant time. See the workspace [Item implementation record](https://github.com/EverglowStudio/weft-workspace/tree/main/docs/implementations/weft-platform/2026-09-19-items-graph-storage) for measured scope and limitations.

Organization and body imports return ordered durable/applied receipts. Conflicting IDs, invalid updates and capacity failures roll back the entire SQL transaction. Duplicate raw bytes under different batch IDs retain separate durable receipts; duplicate command IDs must match the original canonical command. Loro is pinned to the EverglowStudio fork's exact Git revision for the borrowed Updates-only batch importer and LoroGraph ordering.

`weft_core::diagnostics` exposes bounded operation counters and latency buckets; libraries emit events without installing a subscriber or starting an exporter. Counters describe attempts, not durable job state or remote acknowledgements. Hosts that call `Owner::start_job_workers` must observe `Owner::job_worker_failure()` and shut down their services before closing the Owner. Fatal workers stop their peers and preserve the error for `close`; they never exit the host process directly.

For optional local performance samples, run `cargo run --example quality_baseline --profile profiling --locked -- --samples 3 --warmup 1`. The default scenarios measure SQLite document visibility, job cancellation/close, and bounded HTTP file transfer/cancel/resume, with separate phases and real cleanup assertions. Explicit `--scenario document_scale`, `sync_catchup`, or `lifecycle` select scale/history/concurrency, offline peer catchup, or repeated open/edit/close measurements. See the [measurement contract](crates/weft-core/examples/quality_baseline/README.md). The workspace `just perf` runner builds separately, captures CPU/RSS and environment evidence, and compares explicit compatible reports. The optimized profile keeps symbols; its first build can be expensive. These checks are optional and set no timing threshold.

`cargo run --example document_storage_footprint --profile profiling --locked` measures a fixed 64 KiB document after three seed edits and twelve single-byte edits. It reports receipt payload accounting and actual closed SQLite file sizes, verifies reopening and history rebuild, and uses a temporary database. File sizes include all tables, indexes and free pages; receipt accounting excludes SQL overhead. This fixture reports storage sizes rather than latency.

E03 source and consumer validation, including the final repository revisions, is tracked in the workspace [E03 record](https://github.com/EverglowStudio/weft-workspace/blob/main/docs/implementations/weft-platform/2026-09-18-runtime-extraction/E03-implementation.md). Earlier PG, Node, and Web results do not validate the newly generated E03 artifacts.

Development conventions, architecture, plans, validation records, and cross-repository scripts are maintained in the workspace [documentation](https://github.com/EverglowStudio/weft-workspace/tree/main/docs) and [contribution instructions](https://github.com/EverglowStudio/weft-workspace/blob/main/AGENTS.md). Keep this repository focused on code and its English README.

Commit and push changes here before updating the workspace submodule pointer. The workspace pins exact commits; a branch name alone is not a version lock.
