# Item organization/body comparison fixture

Frozen protocol: `item-body-scale-v1`. Baseline source:
`eb8f8a35baf3d99c822d5b8deb8275bf4d0fb29a`. This is a new comparison; do not reuse
percentages from `item_scale`, `quality_baseline`, or prior document optimizations.
The baseline adapter uses Item APIs only, never the old DocumentService.

The fixture has been prepared as source without building or running it. Runtime
acceptance, representative capacity and actual timings require the coordinator's
centralized verification. A protocol reference revision in JSON is not evidence
of the executable's actual source.

## Modes and sampling

```text
item_body_scale --prepare DIR --case compact|wide|payload|history
item_body_scale --run DIR
item_body_scale --pg-run
```

Argument order is exact. Missing, extra, duplicate and unknown options fail.
`--help` writes Chinese help to stderr. There are no internal sample/warmup loops.
Each invocation prints one JSON report on success; a PG sample with counted write
failures also prints its failed report and exits nonzero. Other errors emit no
successful report. All paths below are fixture artifacts, not committed inputs.

Build separately from measurements with the `profiling` profile. To enable
`--pg-run`, build from the repository root with
`CARGO_INCREMENTAL=0 cargo build -j 2 --manifest-path tools/weft-bench/Cargo.toml --locked --profile profiling --bin item_body_scale --features postgres`.
Record the actual Weft revision, dirty diff, fork gitlinks/checkouts, toolchain,
profile, features and binary hash.

1. Prepare each case in an empty or absent directory in a separate process.
   Preparation creates `source.db` and `manifest.json`, closes storage, rejects a
   nonempty residual WAL, and reports closed file lengths and a streaming BLAKE3
   of the database. The manifest contains small ID/summary metadata, not bodies.
2. For one warmup and each of three formal samples, copy that revision's closed
   `source.db` and manifest to a **fresh** run directory. Use independent copies,
   not hard links. Verify the copy's hash against the manifest outside the measured
   process. Do not copy a live SQLite database. Never feed a baseline database to
   the candidate; each revision prepares its own data under the same protocol.
3. Launch a fresh `--run` process under an external process sampler, with no parallel
   formal samples or heavy builds. Preparation/copy/hash costs are not cold-run
   CPU/RSS. `run.claim` prevents accidental reuse of an already modified sample;
   a preexisting `target.db` is rejected. Failed artifacts are retained for review.
4. Retain raw per-process reports, including warmup separately. Compute comparisons
   externally from compatible cases and phases. Three samples do not establish
   reliable p95 or tail behavior. There is no timing threshold.

For PG, provision a new empty database per warmup/formal sample and set
`WEFT_TEST_DATABASE_URL`. No database provisioning tool is included here. The example
checks that the public schema has no tables, initializes it through `Store::migrate`,
and never drops data or manages containers. Neither the URL nor raw DB errors enter
the report. CPU/RSS of the PG process includes initialization and seed.

## Frozen inputs

| Case | Organization nodes | Bodies | Bytes/body | History edits/body |
| --- | ---: | ---: | ---: | ---: |
| compact | 100 | 16 | 4,096 | 32 |
| wide | 10,000 | 16 | 4,096 | 32 |
| payload | 10,000 | 32 | 65,536 | 32 |
| history | 10,000 | 32 | 65,536 | 128 |
| pg | 1,000 | 16 | 16,384 | 0 |

Node counts include one root, the document nodes and filler folders. Every other
node is a direct child, so there are exactly `nodes - 1` edges. There are no file
contents, auxiliary spaces, cycles or multiple parents in this fixture. Seed
organization batches contain at most 64 children (Create + Link each). Initial
body content is written separately after creating the organization in both
revisions. Baseline Create uses `body: None`, yielding an initially empty body;
the candidate removes that field. Each body then has one initialization call and
exactly the listed number of history calls, in body-major order.

The proposed 128 x 64 KiB row would require 8,388,608 initial text insert operations,
already exceeding the baseline's 4,194,304 per-space operation cap. The two large
rows were fixed at 32 bodies **before** any baseline run. The original 64 KiB
per-body limit is preserved. Do not silently shrink inputs after measuring.

Body byte `i` is `a + ((i*17 + body_index*7) % 26)`. Edit number `n`, starting at
zero, replaces byte `len - 1 - n` with `#`. All content is deterministic ASCII,
each edit changes a distinct position and preserves length. History and later
operations use the same cumulative ordinal. Command IDs use
`body-NNN-PHASE-ORDINAL`; product-generated IDs/peers remain random. Each call
submits the entire expected text without an optimistic version precondition.
Concurrent writers own different body IDs, so no same-body overwrite race is
introduced. Production API validation and durable/applied receipts remain active.

Exactly two bodies (indices 0 and 1) are active. Run generates expected strings on
demand and retains counts/IDs only. It never loads all body text for validation.
Directory verification streams 32-entry SQL pages; it checks titles, kinds, IDs,
endpoints, visibility, strict fractional-position/numeric-ID order, completeness
and a length-prefixed serialized-entry BLAKE3. Active contents are compared exactly.

## SQLite phases and boundaries

Preparation phases, excluded from formal run CPU/RSS:
`prepare_source_open`, `prepare_organization`, `prepare_bodies_history`,
`prepare_directory_verify`, `prepare_logical_footprint`, `prepare_source_close`,
`prepare_closed_fingerprint`, `final_close`.

The run phase order is frozen:

| Phases | Measured operation |
| --- | --- |
| `fixture_load` | Read bounded manifest, check adapter/protocol/size, claim fresh run directory; no full-file hashing |
| `source_open` | New Owner on copied closed SQLite database |
| `sql_get`, `sql_children_first` | One document SQL get, then first 32-child summary page |
| `cold_first_edit` | First edit of body 0 with a fresh Owner/candidate cache |
| `second_active_first_edit` | First edit of body 1; baseline may reuse the shared workspace candidate |
| `cold_active_verify` | Exact readback of two active bodies; ends the initial two-body observation window |
| `sql_children_all` | Complete bounded SQL traversal and comparison to the prepared directory digest |
| `hot_edits` | 16 rounds, sequential body 0 then body 1 in every round |
| `hot_revisit` | One additional body 0 edit |
| `visit_9_bodies` | One edit each, body indices 0 through 8, in order |
| `after_visiting_9_bodies` | One additional body 0 edit |
| `concurrent_hot_edits` | Two direct clients of one Owner, each 16 writes to its own active body; both futures awaited |
| `checkpoint_write_00` … `checkpoint_write_32` | 33 individual body 0 writes; SQL journal observations are between timers |
| `sql_reorder`, `sql_children_after_reorder` | Move the last child to Start, then query the new SQL first page |
| `source_close`, `source_reopen` | Close both direct clients/Owner, reopen a new Owner |
| `reopen_sql_get`, `reopen_first_edit`, `reopen_active_verify` | Persisted metadata query, first body 0 edit on new candidate cache, two-body readback |
| `target_open`, `http_ready` | Empty second SQLite database; bind two authenticated loopback servers and verify source/empty target over HTTP |
| `initial_logical_footprint` | Observe source SQL payload lengths, without loading body/checkpoint contents |
| `initial_organization_sync` | Source HTTP Page through target HTTP Import, source cursor starts at zero |
| `initial_active_body_ready` | Candidate active-body page/import when available, followed by real HTTP readback of active bodies; baseline only performs real readback because bodies already arrived |
| `initial_convergence_verify` | Causal versions, pending=0, directory equality/order, two active bodies exact |
| `offline_edits` | No import calls; 33 edits per active body on source and move the former penultimate child to Start |
| `offline_target_unchanged` | Verify old target directory and old active-body contents |
| `offline_organization_catchup` | Resume HTTP Page/Import from retained source organization cursor |
| `offline_active_body_ready` | Resume candidate body cursors if supported, then active HTTP readback |
| `final_convergence_verify` | Same convergence assertions, only directory and two active bodies |
| `final_logical_footprint` | Both stores' SQL payload sizes and current SQLite/WAL/SHM lengths |
| `sync_resources_close` | Close clients/Owners, stop and join both HTTP servers, assert resource counters/lifetimes |
| `final_reopen_verify` | Reopen each database, verify directory/two active bodies, close each |
| `final_close` | Drain all registered resources and check zero calls/watches/buffered bytes |

Single-edit text/request construction precedes its timer. Loops include their
request construction, ID/progress bookkeeping and durable receipt checks. HTTP
readiness, sync progress/receipt guards and active-ready text equality checks are
inside their phases. Independent full validation has explicit phases. The final
reopen phase includes opens, queries, comparisons and close, not CRDT rebuilding.
No phase includes forced OS-cache flushing.

The checkpoint probe reads the selected body's journal scope through the adapter
(baseline: entire organization) before and after each write. It asserts one new
raw batch, positive raw-byte growth and checkpoint advancement at the 32-batch
boundary. It records every checkpoint size and sums persisted checkpoint payload
sizes only on observed advances. SQL observation overhead is excluded from each
write timer but remains in whole-process CPU/RSS and elapsed time.

The native concurrent phase has **one serial Owner actor**, not parallel database
execution. Revisit phase names describe access order, not hit/miss counters.
Baseline has a two-workspace cache and all bodies share one workspace entry;
large bodies can exceed its charge budget, so a "hot" phase need not retain a
candidate. Candidate per-body LRU eviction must be established by its storage
tests and documented policy (nine distinct visits exceed an eight-body LRU), not
invented fixture counters. No production cache instrumentation is added.

## Synchronization and byte accounting

Both Page and Import use real authenticated loopback HTTP Connect. There is an
explicit fixture coordinator, no background pairing/retry/session reconnect. The
offline period means imports are paused; it is not a socket/network failure.
Only source page cursors advance replication. Destination sequences, peer IDs and
version-vector counters never substitute for them. Each raw page has at most four
batches and also follows the API's byte cap. Receipts must match every batch ID,
be fresh/durable/applied, and leave no pending batches before the cursor advances.

Baseline organization updates carry **all** bodies, including inactive bodies and
their history. `initial_organization_sync` reports all actual returned raw lengths.
`initial_active_body_ready` reports `embedded_in_organization`, zero independent
body pages/imports/raw bytes, and actual source/target body-read bytes. Its latency
is readiness/readback time, not a simulated independent-body transfer. Candidate
organization and body channels remain separate; import only the two active bodies,
never fetch inactive bodies to make final validation pass.

`raw_bytes` counts each returned Loro update once. `source_page_raw_bytes` and
`target_import_raw_bytes` count the same exact payloads on each leg; they exclude
HTTP headers, framing and wire encoding and are not TCP byte counts. SQL observations
use actual BLOB lengths, and ASCII text lengths. The baseline additionally sums
raw BLOB lengths of locally authored `body-002-*` and higher commands as
`embedded_non_active_body_update_bytes`. This is exact update payload overhead,
not an estimated split of compressed checkpoints; organization creation metadata
is not included in that subtotal. Final target imports have no local command IDs,
so this subtotal is zero there; use the source's pre-sync observation.

File sizes are `metadata.len()` for source/target SQLite, WAL and SHM at explicit
live/closed boundaries, including all tables/indexes/free space. They are not
allocated disk blocks. Cache charge is the baseline policy formula
`raw_bytes + projection_bytes + operations*64`, never RSS. There is no claim to
measure physical database reads or storage-device IO.

## PG representative scenario

PG phases are `pg_initialize_empty`, `pg_first_owner_open`,
`pg_seed_organization`, `pg_seed_bodies`, `pg_seed_directory_verify`,
`pg_second_owner_open`, `pg_warm_owners`, `pg_concurrent_hot_edits`,
`pg_final_verify`, `final_close`.

There is no seed history in this representative row. After seeding, each Owner
performs one warmup edit on its own body. Warming baseline Owner B advances the
shared organization row and can invalidate Owner A's candidate; this is reported,
not hidden by a claim that both baseline caches remain hot. Two client loops meet
at a barrier, then each performs 32 sequential edits. The measured concurrent phase
includes the barrier, loop/request construction and all durable replies. Report
both total phase time and per-writer elapsed time, 64 actual attempts, successes,
failed ordinals/count and exact final active contents observed from both Owners.
No retry hides failures. Any failed call or final-state mismatch produces a failed
report and nonzero exit, after resource cleanup. Setup failures remain errors.

This compares shared organization-row locking/cache invalidation with independent
body-row behavior. It does not assert actual lock independence or a lock-wait lower
bound. Artificially holding another body/organization lock is a separate storage
contract test and never contributes "throughput savings" to this report.

## Report clocks, resources and adaptation

`timing.phases_ms` contains raw per-phase wall times. `timing.phase_timestamps`
retains ordered start/end offsets from an `Instant` set at process `main` before
Tokio runtime creation, plus observed Unix microseconds. Phase start/end JSON
markers also go to stderr. Marker formatting/writes are outside operation timers;
total elapsed includes reporting/inspection gaps and is not the phase sum.

Main starts after OS spawn. The historical external sampler used its own launch
origin and 100 ms polling; never assume sampler elapsed zero equals fixture zero.
That sampler is not included in this repository. The runner must record
a launch/main anchor and its uncertainty. Short phases can have no RSS points,
and polling can miss peaks. Unix timestamps are alignment observations, not a
microsecond-precision or monotonic-wall-clock claim. The SQLite **cold** RSS window
ends at `cold_active_verify`; later nine-body visits, target imports and validation
can raise the whole-run maximum. PG process RSS includes seed. Neither is isolated
Loro memory, and neither cache charge nor a logical payload size is RSS.

All Item-version-dependent APIs and SQL observations are in `backend/`:

| Adapter entry | Candidate replacement responsibility |
| --- | --- |
| `ADAPTER_ID`, `capabilities` | Declare actual independent-body/cache capabilities and policy |
| `create` | Organization Create without body; preserve fixture IDs/relations |
| `prepare_edit`, `edit`, `body_get` | Use `ItemBodyKey { space, item_id }` and native body edit/get, keep deterministic full-text calls and durable assertions |
| `sql_get`, `children`, `reorder_first`, validation helpers | Preserve organization SQL semantics; item get should report its actual body bytes, zero when no body is returned |
| `journal` | Selected independent body journal head/checkpoint/raw-size observations for the 33-write probe; policy charge must remain explicitly labelled |
| `footprint` | Actual organization and body SQL payload sizes; do not retain the baseline's embedded-body label for split storage |
| `Cursor`, `sync_organization`, `sync_active` | Separate organization/body source cursors and Page/Import calls; body readiness imports only the active IDs, then performs the same real HTTP readback |
| `verify_versions` | Verify organization plus active-body causal convergence and pending=0 |
| `initialize_empty_pg` | Empty-database guard and current schema initialization |

Only replace `backend/` for the candidate. Keep `protocol.rs`, deterministic
workload, phase names/boundaries, assertions and resource lifecycle fixed. Do not
introduce production compatibility layers or compare different protocols under the
same ID. If integration exposes an unavoidable protocol defect, fix it before
sampling both revisions and document the correction; do not weaken assertions to
obtain a successful report.
