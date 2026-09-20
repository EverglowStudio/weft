# Organization synchronization

Organization sync transports the storage-owned sharded manifest journal. It does not combine native Loro document version vectors. `ItemSpaceState.applied_version` contains one strictly contiguous applied operation prefix per logical writer in this space. Document and Message body versions retain their independent native document semantics.

The typed `Owner`/`Client` APIs are `item_page`, `item_manifest`, `item_fragment`, `item_receive_manifest`, `item_receive_fragment`, `item_pending`, `item_recover`, and `item_changes`. They use the generated ItemService over the existing authenticated Connect transport. Organization routes retain the 6 MiB request/message ceiling for both protobuf and JSON; no body-route allowance applies to them. Sharded organization schema 1 replaces the removed single-document raw import protocol.

`ItemSpaceState.item_count` counts alive canonical Items. `edge_count` counts alive Entry records, including entries temporarily hidden because their canonical parent or child is deleted. Children/Parents queries require the Entry and both canonical endpoints to be alive. Deleting a canonical directory changes that canonical record without scanning its Entries. Restoring an endpoint makes a still-alive Entry visible once both endpoints are alive; it does not revive an Entry independently removed by `Unlink`.

## Durable reception and application

An organization command that makes no native changes still has a durable, applied local command receipt with a stable batch UUID and command digest. Its `sequence` is zero: the command creates no manifest or fragments and advances no logical writer prefix, raw `head`, or `change_head`. Matching retries return the same receipt identity. Such receipts do not enter pending recovery or journal pages. A successful command's batch UUID therefore does not imply that `item_manifest` will return a manifest; command receipt wire conversion preserves sequence zero.

`ReceiveManifest` returns only after the manifest SQL transaction commits. Its operation receipt can still have `durable = false`: complete-operation durability requires the manifest and every verified fragment. `ReceiveFragment.durable` acknowledges that particular persisted block. Its optional operation receipt independently reports whether the entire operation is durable and whether all dependencies have applied. An applied operation atomically publishes all its changed SQL projections.

The manifest cursor advances only after a successful response with the expected space, destination database epoch, batch identity, and valid local receipt sequence. This cursor denotes a durably accepted **manifest prefix**, not complete delivery or application. Block progress and missing manifests/dependencies remain in the storage inbox. Lost ACKs replay the same immutable identities. Storage rejects conflicting metadata or bytes, verifies complete fragment hashes and native update metadata, and deduplicates retries.

`item_page` enumerates manifests by first acceptance sequence. Receiving an old operation's last block does not give that manifest a new sequence. A separate pending sweep therefore continues independently of the manifest head, and periodic reconciliation continues even if watch state does not change. Missing dependencies and logical prefixes remain pending until their manifests/fragments arrive and storage can apply them. Watch streams only wake reconciliation; they do not replace either durable journal.

## Cursors and local changes

`PageItems.epoch` binds a nonzero `after` to the database that issued it. Even an empty space has a persisted random epoch. Storage rejects a missing/mismatched epoch for a nonzero cursor. A pairing tracks exactly two in-memory source/destination bindings; replacing either database resets that direction to zero. Changing replica identity inside an unchanged epoch or receiving a discontinuous page is a protocol error.

Source cursor positions are intentionally not persisted. Reopening or reconnecting replays manifests from zero and deduplicates them in SQL. This costs O(manifest history) metadata replay after reconnect, but does not lose partial block progress or introduce a second persistent success ledger. Application data is not assembled in the core sync task.

`item_changes(PageItems)` exposes a separate local `change_head`. Each actually applied operation appends one `ItemAppliedChange { sequence, batch_id, doc_ids }`, including an old pending operation that becomes applicable later. The query reads the small persisted journal fields without decoding manifests. These bounded document identifiers invalidate product/mount caches; callers reread committed SQL DTOs. Persist the epoch together with the local change cursor. Raw journal sequence, applied change sequence, logical writer counter and body native versions are different domains. `item_state` performs one fair recovery pass; `item_page` reads the SQL manifest journal without initiating recovery.

## Work and memory bounds

Storage admits at most eight documents/64 MiB of assembly per operation, an 8 MiB fragment, a 1 MiB manifest, 512 explicit dependencies, and 64 document heads. Fragment blocks use aligned 256 KiB offsets and an exact final remainder. Storage owns their persistent assembly and recovery.

Storage pages contain at most 128 records. Manifest pages cap the sum of serialized manifest JSON at 4 MiB; pending pages cap the complete serialized page, including cursor and framing, at 4 MiB. Wire conversion counts actual protobuf and JSON serialization, including base64 and control-character escaping, without allocating another serialized page. If necessary it trims a page at the last included record and sets `has_more`, never skipping the first excluded record. A single message that cannot fit fails explicitly.

Each direction of a sync round processes one page of at most 16 manifests, one page of at most 16 pending operations, at most 64 fragment-read attempts (16 MiB of block payload), and at most 16 dependency-manifest lookups. Missing-manifest lookups are bounded by the 16 pending records. Blocks are requested and acknowledged serially; there is at most one block RPC in flight in that direction. The pending keyset advances past unavailable or partially transferred operations and wraps at the end. Exhausting the block budget stops at the last visited operation so a permanently unavailable operation cannot starve later records.

Each direction also requests one recovery pass of at most 128 attempts. Storage ingress may perform its own bounded recovery pass; it maintains a persistent fair recovery cursor and holds at most the operation's eight document candidates. These are work/accounting bounds, not measurements of process RSS or throughput. Ready rounds poll after two seconds; rounds with progress or unconsumed heads yield for ten milliseconds. Cancellation drops in-flight waits and leaves SQL recovery facts intact. An already started storage transaction can commit after its caller cancels.

Organization sync never enumerates body content, starts a task per body, or replaces the independent selected-body loop. `item_sync::sync_client` composes organization and body `cycle_client` on the same S04-verified Client. Both borrowed loops observe the route token, Owner shutdown, and that Client's shared cancellation token. A domain failure drops its sibling before returning. The sharded loop neither constructs nor closes a Client; RouteLease retirement owns connection close and reconnection. Only the fixed-pairing `cycle` wrapper constructs and closes its own Client. S03's selected-body scheduler remains unchanged.

## Verification entry points

The real HTTP tests in `tests/organization_sync.rs` cover out-of-order blocks before manifests, missing dependencies, partial cross-shard visibility, lost ACKs after real SQL commits, duplicate conflicts, persisted restart, concurrent logical writers, cancellation, epoch rejection, and multi-megabyte native fragments over protobuf/JSON. A forwarding TCP/HTTP fixture injects failures while the real authenticated service and SQL implementation execute every successful operation.

The PostgreSQL variant runs the same reordered/restart/application assertions against two explicitly provisioned isolated databases. Set `WEFT_TEST_SOURCE_DATABASE_URL` and `WEFT_TEST_DATABASE_URL`, then select the ignored PostgreSQL test explicitly with `--features postgres --ignored --exact`; normal test runs do not count that environment-dependent scenario as executed. No test starts containers or removes databases.

These files prepare verification; their presence does not claim the tests have run. Integration must combine P10 storage, P11 core/proto, S03 body sync and S04 verified Client/routing before the parent runs native, PostgreSQL and WASM checks.

Run the focused checks from the integrated Weft checkout, using the parent's existing target/cache and build queue:

```sh
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked -p weft-core --lib organization -- --test-threads=2
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked -p weft-core --test organization_sync --test items --test item_ordering --test item_files --test item_bodies --test item_body_properties -- --test-threads=2
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo check --locked -p weft-core --examples
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo check --locked -p weft-core --target wasm32-unknown-unknown
```

After integrating S04, run its three real TLS composition contracts against the sharded implementation. They check that identity verification gates both domains, route replacement retires both domains while the old endpoint stays reachable, and a wrong stable node cannot start synchronization:

```sh
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked -p weft-core --test peer_routes verified_tls_route_starts_real_organization_and_body_sync_after_identity -- --exact --test-threads=1
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked -p weft-core --test peer_routes route_generation_stops_old_sync_while_old_tls_peer_remains_available -- --exact --test-threads=1
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked -p weft-core --test peer_routes authenticated_but_wrong_node_cannot_start_either_sync_domain -- --exact --test-threads=1
```

The parent must retain S04's `peer/runtime.rs` caller and `item_body_sync::cycle_client` wrapper when integrating this branch, while keeping S03's body algorithm. `item_sync.rs` already preserves S04's `sync_client` and `cycle_client` signatures and exports the new sharded organization implementation. Shared `items.rs`, `items/wire.rs`, and `items.proto` need a field/method merge with S03 rather than replacing either domain's changes. P11 does not edit storage, routing, or the body scheduler.

With the two isolated PostgreSQL environment variables already configured:

```sh
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked -p weft-core --features postgres --test organization_sync postgres_reordered_fragments_dependencies_reopen_and_atomic_applied_journal -- --ignored --exact --test-threads=1
```

The workspace `just verify ci --repos weft` is the broader integration entry point and includes its native/WASM checks; do not repeat unchanged focused checks solely to obtain a second command label.
