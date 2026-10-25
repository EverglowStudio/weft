# Bounded file I/O observations

This slice observes the original byte path at Weft
`60a283f9076f3d879c4a4059d9e9c8f2edfb8835`. Copy/hash algorithms, SQL, manifest
encoding, ownership, budgets, deadlines and publication order are unchanged.
No build, formatter, test, type check, benchmark, database or provider was run in
the source worktree. All executable verification belongs to the central queue.

## API and measured boundaries

`diagnostics::file_io` supplies fixed `TaskKind`, `Phase`, `WaitReason` and
`Counter` categories. Task/Context observe an owner; they are never business or
cancellation owners. Context's async/sync scopes explicitly carry numeric
correlation and the host's current tracing dispatch across owned spawn/queue/
blocking boundaries. No subscriber or timer is installed. ManagedFiles
Import/ReadyPath commands retain the context through the actual blocking join.

`RunHandle::observation_run_id()` selects a snapshot entry. Task, run, operation
and parent IDs are internal numbers. Attempt is zero until a real claim succeeds,
then equals that claim's attempt. Retry counts one for a run whose actual attempt
exceeds one, not attempt-1 reconstructed historical runs. A direct retry reuses
the task ID while the previous admission entry remains; reaping/reopening or a
different process may assign another ID. There is no persistent JobKey mapping.
Control/close operations without a claim and replay of Completed jobs have
attempt zero. Completed replay does not execute the provider again.

Live snapshots retain concurrent phases, monotonic start/last-progress times,
finite wait reasons, byte counters and completed inclusive phase durations.
Queue starts at accepted admission before spawn, and ends when the actual ingest
slot is acquired. Claim and Execute are separate. An external start-to-RunHandle
timer also includes start's query/admission. Download includes its Resolve/SQL
and concurrent disk writer; Execute includes children. **Never sum nested or
parallel phase times to infer wall time.** Provider wait does not distinguish
SDK scheduling from remote/network internals; Database describes the entire
real call, not an inferred database lock reason.

RPC cancel, disk writer finish, heartbeat join, completion notification and close
retain the original waits and full typed Results. Final observation follows owned
completion including notification errors. Drop reports Interrupted with
`drained=false`; it cannot attest to successful cancellation. Primary/cleanup
errors are returned unchanged, without formatting or scrubbing them. Phase Failed
means an Err returned, including cancellation or an expected ReadyPath NotFound
probe; it does not imply a failed durable job. Existing error types that already
discard a cause cannot have that cause reconstructed by this observation layer.

| Resource | Limit and degradation |
| --- | --- |
| Active tasks | 64 process-wide; another business run continues without detailed trace and increments `omitted_tasks` |
| Active phases per task | 16; extra scopes keep counters/phase totals but increment `omitted_active_phases` |
| Completed summaries | FIFO of 64; evictions increment `evicted_completions` |
| Phase DEBUG events | First 256 per run; later events increment `omitted_phase_events` while all aggregate totals continue |
| Completion INFO events | One task summary plus at most 25 phase totals, including when DEBUG detail was omitted |
| Live export | At most 256 events per call; omitted phase rows count in `omitted_export_phases` |
| Counter memory | 15 saturating u64 counters per task, fixed phase summaries, no retained samples or input/error objects |
| Event shape | At most 28 fixed numeric/enum fields, below host logging's 32-field/8-KiB record limits; its 1,024-record queue and loss reporting still apply |

No diagnostic capacity failure reserves/rejects a business slot, changes its
budget/Err, or skips a join. Registry ownership is bounded by these live/history
sets; arbitrary copies of Context or snapshots retained by a caller remain that
caller's responsibility. No JobKey, source identity, path, hash, opaque context,
credential, body, error Display/Debug or arbitrary text enters the observations.

ReceivedBytes counts data exposed to Ingest by the existing validated Read stream,
before a possible later ingest rejection. ReadBytes/WriteBytes count successful
host content read/write return values, including partial IO before an error.
Manifest IO is separate. These are logical application bytes, not physical disk
traffic or the provider process's separate IO. Whole/chunk bytes count actual
content fed to BLAKE3; passes count started sequential scans and `*Completed`
counts completed hash work. Empty scans have zero bytes but count a pass. Chunk
passes count a scan's set of 256-KiB hashes, not the number of chunks. CopyPasses
counts started copies. DedupHits counts verified reuse at ReadyPath or a
no-clobber object-name collision; it is neither unique objects nor a commit.
Metadata/request identity hashes are outside these content counters.

The original ordinary new-file contract asserts four whole passes, three chunk
passes, three host reads and two host writes per input byte. The provider's
separate source read arrives as ReceivedBytes. This is **not measured evidence
and not seven reads**. Existing-object ingestion still stages/hashes the download
then verifies ReadyPath: two whole passes, one chunk pass, one host read and one
host write. Partial/error/cancel cases can stop before pass completion.

## Actual host consumption and unwired scope

Existing `diagnostics::emit_snapshot()` now emits bounded `file_io.active`,
`file_io.active_phase` and `file_io.capacity` events alongside the original five
operation meters. INFO completion includes all fixed phase totals and counters.
Completion and capped phase events explicitly contain numeric
correlation: host logging EventLayer never inherits span fields. The captured host dispatch
is propagated even if that host does not install a global subscriber.

Demo daemon/server already call emit_snapshot. Current Trove does not. The
coordinator must add its thin consumer before claiming product live query/export.
The existing control point is
`trove/crates/trove-management/src/runtime/controls.rs::log_status`, before reading
logging counts:

```rust
tracing::dispatcher::with_default(&self.logging.dispatch(), || {
    weft_core::diagnostics::emit_snapshot();
});
```

The existing LogStatus request can then export in-flight state through its actual
logger/filter/loss accounting. Its protocol response still only contains log
status, not task state. A periodic exporter, if desired, must be owned and
stopped/joined by that host before Logging.close. This library starts no background
task. Completion records alone cannot expose a permanently stalled task. This
worker does not edit Trove/FileHost or any other worker's source.

Unwired: writeback owned-writeback roots, remote Transfer/OpenReader roots,
provider-internal IO, live PG SQLSTATE, product UI/FFI task snapshots and remote
replication ACK. Context/Phase/Counter are the minimal shared connection points
for those owners. Ordinary local ingest has **remote ACK not_applicable**:
RemoteAcks remains zero and RemoteAck has no started phase. Local SQL, CAS,
SDK flow-control credit and completion notifications never increment it. Only a
future real remote ACK consumer may do so. This slice is not whole-product
end-to-end observability acceptance.

## Coordinator commands

Use the existing shared target and pinned forks, at most two jobs and incremental
off. Format candidate files centrally before the final measurement source freeze;
no formatter was executed by the worker. Focused validation after integration:

```sh
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked -p weft-core --lib diagnostics::file_io::tests -- --test-threads=1
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked -p weft-core --lib files::disk::tests -- --test-threads=1
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked -p weft-core --test files --test files_manifest --test files_layout --test managed_files --test files_owned_seal -- --test-threads=1
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked -p weft-ingest --lib --test process_contract -- --test-threads=1
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked -p weft-ingest --test process_contract file_io::full_diagnostic_table_does_not_reject_or_change_real_ingest -- --exact --ignored --test-threads=1
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo clippy --locked -p weft-core -p weft-ingest --all-targets -- -D warnings
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo check --locked -p weft-core --target wasm32-unknown-unknown
```

`weft-ingest/tests/file_io_baseline.rs::local_import_new_object_baseline` is an
explicitly ignored central driver. It uses real local-import provider/plugin SDK/host UDS, SQLite/durable ingest,
ManagedFiles, a fresh CAS and full post-run Ready/content verification. It
requires `WEFT_P21_MIB` (32, 256 or 1024), `WEFT_LOCAL_IMPORT_EXECUTABLE`, and its
matching `WEFT_LOCAL_IMPORT_ARTIFACT`. It never builds a plugin or downloads data.
Build local-import provider and this driver separately using the existing locked workspaces:

```sh
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo build --locked --manifest-path plugins/local-import/Cargo.toml --bin weft-local-import --message-format=json
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked -p weft-ingest --test file_io_baseline --no-run --message-format=json
```

Select the exact executables from Cargo compiler-artifact records and local-import provider's
WEFT_LOCAL_IMPORT_ARTIFACT from its build-script-executed `env` records. Export
the two matching provider values and set FILE_IO_TEST_EXECUTABLE to the selected test
artifact. Execute serially, one size/sample at a time, without a compiling Cargo
invocation in the measurement:

```sh
WEFT_P21_MIB=32 "$FILE_IO_TEST_EXECUTABLE" --exact local_import_new_object_baseline --ignored --nocapture --test-threads=1
WEFT_P21_MIB=256 "$FILE_IO_TEST_EXECUTABLE" --exact local_import_new_object_baseline --ignored --nocapture --test-threads=1
WEFT_P21_MIB=1024 "$FILE_IO_TEST_EXECUTABLE" --exact local_import_new_object_baseline --ignored --nocapture --test-threads=1
```

Each process writes a deterministic input into an isolated generated /tmp path:
one MiB with byte `index % 251`, repeated. Input sync, provider inspection and job
submission precede timing. Input is naturally warm from setup; no cold-device
claim is made. P21_BASELINE begins immediately before runtime.start and ends at
owned RunHandle completion. P21_COUNTER reports actual totals; P21_PHASE times
are inclusive. P21_CLOSE covers later actual owner shutdown. Full Ready/content
verification, setup and close are outside the ingest timer. Externally measured
process CPU/RSS includes those activities and does not automatically include the
provider child. Record executable hashes, actual source/dirty/pins, compiler,
cache/environment, sample order and resource scope centrally.

The earlier nine `tools/file_perf.py` HTTP-transfer samples cannot serve as this
baseline. Freeze and measure this original implementation before beginning the
separate CAS-owned optimization. No FFmpeg path is involved.
