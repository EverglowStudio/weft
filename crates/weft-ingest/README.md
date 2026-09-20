# Durable native ingest

`weft-ingest` is a Unix-only coordinator above `weft-core`, `weft-storage` and
`weft-plugin-host`. Core does not depend on the host. The plugin SDK/protocol
remain independent of Item, SQL and Loro. A provider supplies real bytes through
the P05 protocol; only this coordinator can publish into the product store.

## API and ownership

Create `IngestRuntime::open(Arc<Store>, Arc<ManagedFiles>, staging_root, Config)`
inside a Tokio runtime. `Config` requires a database lease duration, a per-call
Connect deadline and a raw staging byte budget. The caller owns the shared Store,
CAS manager and plugin Host. Close ingest first, then Host/ManagedFiles, then the
database. Application consumers use existing Owner entry points to refresh local
SQLite watches and query committed facts after RunHandle completion; that wiring
belongs to the next consumer/end-to-end stage. The staging directory must belong
exclusively to this runtime/node and must not contain application uploads or other
dirty data. Its persistent lock file is retained; the lock is released after
`close` has joined all work.

`submit(SubmitJob)` durably records an immutable command. Its fields are `key`
(namespace + command ID), target node, plugin/artifact identity, Item space,
optional parent Item UUID, provider source ID, entry name and per-file byte limit.
Repeating the exact request returns its existing state; changing any field under
the same key conflicts. Admission registers an owned SQL task under the same gate
as closing; dropping the submit observer does not abort that accepted command.
`close` joins admitted submissions and retains their failures. At most 128 SQL
submissions can be outstanding, separately from execution admission. Submitting
only creates a pending job; it does not schedule provider work. There are no
simulated steps or duration fields.

`start(&JobKey, PluginHandle, Vec<u8> context)` explicitly starts or resumes one
job and returns a `RunHandle`. Registration/artifact and node must match the
stored request. Pass fresh credentials and the explicitly chosen route in
context on each attempt. The coordinator neither interprets nor persists context
or provider metadata and never logs them. Provider error text is not persisted:
the queryable diagnostic retains a bounded category and Connect code. Local
filesystem failures retain their error kind/OS code; typed return errors also
retain their source chain. No automatic route switch, credential refresh or
execution retry runs on open.

`RunHandle::wait` joins the attempt. Dropping the handle detaches the observer,
not the operation. `jobs()` exposes bounded durable `query`, `list` and target
queries through `JobStore::new(&Store)`. `cancel_and_wait` requests local
cancellation, commits withdrawal, joins provider and disk cleanup, then removes
that job's recorded import scratch files. It still joins the attempt if the SQL
withdrawal fails, and propagates that failure. Once withdrawal is durable and the
worker has joined, cleanup still runs when that worker returned a business error.
The cancellation result retains both business and cleanup errors; query the
durable state to observe a withdrawal that completed despite an error result.
Calling cancellation again after a finished failure retries cleanup while
retaining the earlier errors. Dropping the cancellation observer leaves its SQL
and cleanup task tracked by `close`. Cancelled identities cannot resume. Closing
pauses live claims; queued jobs remain pending. `close` retains
the first unsuccessful attempt/control result, including after an explicitly
resumed attempt later succeeds, and is safe to await again after an earlier close
future was dropped. Drop requests cancellation; it cannot promise synchronous
cleanup.

This is a native Rust API, without a new job RPC/FFI service or a background
scheduler. Applications own their refresh/notification integration. In particular,
an independent SQLite Store does not emit another Core Owner's local actor
wakeup. Query the committed job/Item results when a run completes; PostgreSQL
commit invalidations use the shared platform notification channel. The generic
Owner/Client storage and transport hooks remain available to consumers.

## Durable authority and publication

Claims use a monotonically increasing durable attempt, random private token,
target node and database-clock expiry. A restart cannot recreate an old claim by
restarting an in-memory counter. A running lease can only be taken over after
expiry. The P05 `Attempt` additionally cancels in-flight and buffered transport
work; it does not replace SQL authority.

All write paths conditionally UPDATE the job row, checking attempt, random token,
running state and lease. SQLite uses an Immediate outer transaction; PostgreSQL
uses ReadCommitted. Publication holds that row lock while acquiring the Item
space and Item/body locks. Its order is:

1. Guard the durable job claim in the caller-owned transaction.
2. Call P10 `Store::item_mutate_in_transaction` with the persisted command ID,
   `expected_version=None`, and the original complete mutations.
3. Use `created_items["item"]` from the original receipt, including on duplicate.
   Record Ready via `item_record_file_fact_in_transaction(..., true)` only for the
   verified hash/size. `None` aborts the entire transaction; selected/source stay
   under the existing Item rules.
4. Write the P12 result mapping/counters and recheck the same claim before commit.
   Send transaction-scoped invalidation and commit once. Any error rolls back the
   entire transaction; no uncommitted cache candidate is published.

Success is the actual receipt, result mapping and local fact, never an edge-count
change. A durable/applied Item receipt does not require a positive sequence or an
organization manifest; P10 no-op receipts may have sequence zero. Files commit
independently; a cancelled or failed directory job can have earlier successfully
published files. Its snapshot reports those real results.

Each source target is pinned by provider identity, version and size. A refreshed
resolution cannot mix a different revision. Source IDs are deduplicated within a
job; additional parents link to the same Item. Each parent/source pair has one
stable entry name. Directories are enumerated once, so repeated/cyclic discovery
does not recursively reimport the same directory. The Item layer decides graph
visibility. Opaque cursors advance atomically with the whole page's target and
placement records, never before its frontier is durable.

## Byte path, recovery and bounds

Read frames stream through the existing host/SDK validator into a one-frame disk
queue. A dedicated blocking writer hashes bytes, enforces the pinned size and
syncs the completed scratch file and parent directory. Progress checkpoints mean
received bytes; they are not Ready facts. Both the complete frame **and clean
Connect EOF** are required before preparing a publication intent. SDK ACK is
only backpressure credit, never a persistence acknowledgement.

The immutable intent contains a fixed Item command UUID, all mutations, expected
hash/size and their full digest. It is persisted before calling P08 CAS import.
CAS import rereads/verifies and publishes the actual bytes. On recovery, an
existing CAS object is fully reverified with `ready_path`; otherwise the prepared
scratch file is imported and checked against the original hash/size. No missing,
partial or corrupt bytes can produce Ready. A sealed CAS object without an Item
is an allowed unreferenced object, not a successful import.

Recovery is explicit:

| Interruption point | Explicit resumed attempt |
| --- | --- |
| Before the complete frame/EOF, file sync or intent commit | Remove the previous unprepared scratch file and restart that file from offset zero. Saved progress is diagnostic, not a claim of byte-range resume. |
| Intent committed, CAS absent | Recover the fixed intent and its synced scratch file; verify/import to CAS. Missing scratch fails visibly. |
| CAS sealed, SQL not committed | Reverify CAS, guard the new claim and publish the same Item command. |
| SQL committed, acknowledgement lost | Read the durable mapping; replaying the fixed command returns the original UUIDs and repeats the guarded post-writes without counting the file twice. |
| Old response buffered after cancellation/takeover | The SQL guard rejects its old token/attempt even if all bytes and CAS checks succeeded. |

The runtime admits at most 8 active jobs and 128 waiters. P05 independently keeps
its 8 host slots, 2 slots per plugin, 128 queued calls and cumulative eight-frame
credit. Raw data frames are at most 256 KiB. Discovery and durable query pages
contain at most 128 entries and bounded control records (1 MiB). Each Item
publication is a small existing command, not a whole directory transaction.
Persistent retention is explicitly bounded at 4,096 job identities and 1,000,000
targets plus 1,000,000 additional placements per job; exhaustion reports Capacity.
There is no automatic receipt or CAS garbage collector.

Leases are 100–60,000 ms and renewed every third of that duration by a separate,
joined task. A heartbeat waiting for the job lock never prevents the publishing
future from making progress. Call deadlines include queueing, provider execution
and consumer backpressure, and may be configured for long videos; no 60-second
total job limit remains. Raw staging reservations include retained scratch files
after reopen. Existing scratch is catalogued with a bounded file count (8,192).
Published/withdrawn import scratch can be reclaimed after exclusive ownership is
established; CAS objects and upload/dirty data are never collected here. P08 CAS
copies require additional real disk space and surface filesystem failures.

Cancellation keeps polling provider cleanup, the blocking writer, CAS import and
any started SQL operation until completion. A failed Cancel RPC/process reap is
not reported as successful cleanup. If SQL itself is unavailable, the typed run
and close errors remain available even when the failure record cannot be stored;
reopening still requires an explicit expired-claim recovery.

## Integration and verification commands

P12 integrates root SQL layout **5**, ingest layout **1**, and rejects old root
layouts before DDL. P06 reserves root 4. P10 provides **Item SQL6 / body2** while
its root remains SQL3; Item/body versions are separate from the root version.
Integration consumes P10's frozen UUID/required Link-name types and both external
transaction methods while retaining root 5. There is no migration or reset. This
source worktree does not copy or edit P10 Item/body internals.
When merging the shared storage persistence test, keep P10's current Item/body
table assertions and P12's removal of the old jobs cases and demo-table exclusions.

The implementation delegate has not built or executed tests. After integrating
P10 and updating the lock in the coordinator's checkout, run centrally with the
existing shared target and at most two build jobs:

```sh
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked -p weft-storage --test jobs -- --test-threads=1
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked -p weft-storage --test persistence -- --test-threads=1
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked -p weft-ingest --lib -- --test-threads=1
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked -p weft-ingest --test process_contract -- --test-threads=1
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo clippy --locked -p weft-ingest -p weft-storage -p weft-core --all-targets -- -D warnings
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo check --locked -p weft-ingest -p weft-storage -p weft-core --target wasm32-unknown-unknown
```

The new ingest/storage source contains 26 regular cases, three explicitly
selected PostgreSQL cases, and two ignored subprocess entry points. These counts
describe prepared source, not execution results; the existing platform
persistence cases are additional.

`process_contract` launches its own already-built test artifact as a real P05 SDK
provider over UDS. No independently installed fixture or test-internal Cargo
build is needed. The ignored `plugin_child` and `ingest_worker_child` entry points
are subprocess programs, not standalone ignored acceptance cases. The abrupt
stop contract kills its own ingest process, stops that process's recorded fixture
PID, reopens SQLite/CAS, waits for the database lease to expire, then explicitly
resumes the persisted directory frontier.

Use an isolated fresh PostgreSQL database for the following exact tests; do not
run the subprocess-only ignored entry points with an unfiltered `--ignored`:

```sh
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked -p weft-storage --features postgres --test jobs postgres_expired_and_withdrawn_claims_cannot_write_frontier_or_results -- --exact --ignored
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked -p weft-storage --features postgres --test jobs postgres_claim_lock_serializes_withdrawal_through_outer_rollback -- --exact --ignored
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked -p weft-ingest --features postgres --lib publication_contracts::postgres_buffered_old_attempt_is_rejected_inside_publication_transaction -- --exact --ignored
```

Each PG case requires `WEFT_TEST_DATABASE_URL`; compiling the feature is not live
PG evidence. The process fixture uses synthetic, verifiable provider bytes and
real disk/SQL/Item publication, not a real cloud account. P05's existing P2 boundary
still applies: an SDK-rejected bad echo delivered as an ordinary RPC error is not
claimed here to prove process quarantine. Ingest rejects the failed operation.

The former sleep JobStore/runtime/RPC/proto and their original contracts moved
to weft-demo (`weft.demo.jobs.v1.JobService` and `weft_demo_job`/quota), not behind a
production compatibility switch. The unchanged `job_cancel_close` measurement is
now `weft-demo-core --example demo_job_baseline`; the workspace keeps its scenario
and mutation targets under demo ownership. Generic `Changes::from_connection`
and public fixed `diagnostics::{Observation, Operation, Outcome}` allow both real
ingest and the demo fixture to retain their platform notifications and metrics.
