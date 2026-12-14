# Weft host logging

Native host-owned `tracing` output with one persistent JSON-lines destination, runtime target filters, bounded admission and formatting, and an observable writer lifecycle. The crate reuses `tracing`, `tracing-subscriber` registry/reload/target filters, `serde_json`, and Tokio's owned blocking-task join. It does not install itself when a library is loaded.

The demo's logging crate remains unchanged. Its time-based `tracing-appender` rotation and timeout-based guard drop do not provide this module's byte rotation and explicit drain contract. This module uses a standard bounded channel and a single file worker for those requirements. There is no console layer, automatic `log` bridge, environment-variable configuration, OTLP exporter, or business/audit protocol. The crate and its dependencies are gated out on `wasm32`.

## Host ownership

Call `Logging::open(private_log_directory, filter)` from an active native Tokio runtime. Startup performs directory creation, five bounded metadata/tail checks, a nonblocking file lock, and file/directory sync on the calling thread; perform startup outside latency-sensitive request handlers. The host supplies an access-controlled, trusted directory. The library does not scan unrelated files or choose a second output directory.

Install the returned dispatch once with `install_global()`, or use `dispatch()` with `tracing::dispatcher::with_default` / `tracing::instrument::WithSubscriber`. Async tasks need the dispatch on their future; a thread-local default guard must not span an `.await`. A global subscriber is process-wide and cannot be replaced after close.

```rust,no_run
use std::error::Error;
use weft_host_logging::{ErrorId, Logging};

# async fn host() -> Result<(), Box<dyn Error>> {
let logging = Logging::open(".artifacts/private-host-logs", "info")?;
logging.install_global()?;

// At the final disposition of a failed operation, after retries are finished:
if let Err(error) = std::fs::File::open("input.bin") {
    let error_id = ErrorId::new();
    tracing::error!(
        target: "trove::import",
        error_id = %error_id,
        operation_id = "operation-17",
        path = "input.bin",
        error = &error as &(dyn Error + 'static),
        "import failed"
    );
    // Return a typed failure and error_id to the API/CLI. Its human-facing
    // message references the ID without printing a second full error chain.
}

logging.set_filter("info,sqlx=debug,trove::import=trace")?;
// Stop and join application producers before closing their logging owner.
let counts = logging.close().await?;
// Expose counts through host state; they are not durable business receipts.
# let _ = counts;
# Ok(())
# }
```

`close()` stops admission on its first poll, drains the accepted queue, syncs the active file and (on Unix) its directory, releases the file/lock, and joins the writer. Concurrent close calls share one stored result. Cancelling or dropping a close future retains the join and result in the owner; a later close resumes waiting. A close future never polled has no effect. There is no deadline that silently changes drain into success; blocked OS I/O can keep close pending. A host may stop waiting with a timeout while retaining the owner and reporting that shutdown is incomplete.

`observer()` returns a cloneable owner-backed observer. `status()` exposes `Running`, `Closing`, `Closed(Counts)`, or `Failed(Failure)`; `wait_stopped()` observes the final result without controlling the worker. Dropping an observer or its wait future does not stop logging. If the `Logging` owner is dropped while an observer remains, admission closes and the observer retains the worker until drain completes. Terminal status is published after the sink and its lock have been released. `close()` additionally joins the task.

Keep the owner and runtime alive until explicit close succeeds or reports failure. Dropping all owner/observer handles only closes admission and drops the task set: an already-running blocking task can finish, but a task still waiting to start may be aborted. Drop, runtime shutdown, panic, strong process termination, and power loss do not promise complete persistence. Dispatch clones do not own the writer lifecycle. A failed writer stops admission, signals observers, and preserves the original `OutputError` through repeated close calls; the library neither exits the process nor recursively logs its own failure.

## Fixed resource and loss contract

| Resource | Bound / behavior |
| --- | --- |
| Waiting queue | 1,024 complete records, plus one record being written; no shutdown control slot is needed |
| Complete encoded record | 8 KiB, including metadata, JSON escaping, and the final newline |
| Field construction | 2,048 UTF-8 bytes per string/debug/display value or error-cause message; 2,048 input bytes per byte slice |
| Event shape | At most 32 declared fields; field names at most 128 bytes; target at most 256 bytes |
| Error chain | At most 16 causes, within the same field/record budgets |
| Filter configuration | At most 4,096 UTF-8 bytes and 64 directives, each target at most 256 bytes |
| Persistent log files | `host.jsonl`, at most 20 MiB; four histories `host.1.jsonl` through `host.4.jsonl`, each at most 20 MiB |
| Ownership | One worker and one exclusive `host.lock` file lock per selected directory |

Formatting writes into fixed-capacity buffers, stopping on overflow before a queued record is constructed. JSON escaping is measured while serializing into the bounded record buffer, not after allocating an unbounded JSON value. The limits bound logger-owned storage per producer invocation; application argument evaluation and allocations inside a custom `Debug`/`Display` implementation remain the caller's responsibility. Pass borrowed values instead of constructing large `format!`/JSON strings. Error-chain traversal stops at its depth bound, including cycles.

Records over a bound are rejected whole; no truncated or partial JSON event is admitted. Producers never wait for file I/O or queue space. A full/disconnected queue or contended admission lock rejects the event. Normal operation summaries and state transitions should emit events; block/read/write success should use the existing fixed operation counters. Error storms remain lossy with visible counts.

`counts()` provides saturating `u64` snapshots:

- `dropped`: admission failures (including events after close), prohibited fields, formatting failures, and queued/unwritten records discarded after an output failure.
- `oversized`: whole events rejected by field, metadata, cause-depth, or escaped-record bounds. These are counted here rather than also in `dropped`.
- `io_errors`: runtime append/rotation/sync failures; a failed attempt to roll back a partial append adds another I/O error. Startup errors are returned directly by `open` before an owner exists.

Counts describe attempts and known losses. They do not acknowledge an event, a database transaction, remote delivery, or durable business success. A successful close can have nonzero loss counts. Terminal and close results contain snapshots; subsequent calls from late producers can still increase `counts().dropped`. Stop producers first when a final snapshot is needed. Output failure does not mean earlier unsynced writes are durable.

## Files and failure boundaries

Rotation happens before the next whole record would exceed 20 MiB. An exactly full file remains active until another record arrives. The worker syncs the old active file, removes the oldest history, renames whole files from oldest to newest, creates the next active file, and syncs the directory on Unix. A normal close also syncs the active file and Unix directory. Non-Unix targets perform file sync but currently have no directory-sync guarantee.

Opening an existing directory checks only the five known log files: each must be a regular file, at most 20 MiB, and empty or newline-terminated. Known log/lock symlinks and directories are rejected. Existing complete lines are not scanned or reparsed. An oversized file or partial trailing record fails startup without repair or truncation. Reopening after a successful close appends to the same active file. Hosts must not run external log rotation or modify these files while the owner is active.

An append failure attempts to truncate back to the previous complete boundary. The first OS error, operation, and real path remain in `OutputError`; any rollback error is also available there. Failure stops the worker and makes close fail. A failed rollback, abrupt termination during a write, or a crash between rotation renames can leave an incomplete file or partially advanced history set. Rotation is not a multi-file transaction, and this module does not promise power-loss recovery or silently repair logs. The file lock coordinates cooperating hosts; the trusted directory is not a sandbox against hostile concurrent path replacement.

## Fields, causes, and runtime filters

Each record contains `level`, `target`, `fields` and the following top-level metadata. Producer fields stay nested, including a task's own `fields.run_id` and `fields.sequence`.

- `run_id` is an anonymous UUIDv7 generated once per open. Both `Logging::run_id()` and `Observer::run_id()` return it. UUID time ordering across processes depends on their wall clocks.
- `timestamp_ms` is Unix time in milliseconds. `monotonic_us` measures elapsed microseconds since this writer started. Admission samples both clocks. `sequence` starts at 1, increases once per accepted frame and continues across rotation. Use it to order tied timestamps within one run.
- `dropped`, `oversized` and `io_errors` are run-wide snapshots at admission. Check the owner for losses after the last admission or write failures. `overwritten_files` counts histories actually removed by this run, including the rotation triggered by this frame. A filtered sequence gap alone cannot identify a lost event or attribute a loss to a job.
- `redacted_fields` counts omitted values in this frame. Shared observations use [target-specific fields and finite labels](src/record/observation.rs). The `weft.ingest` stage producer retains a canonical non-nil command UUID as `fields.job_id` and hashes other job keys to a lowercase 64-hex digest. Its `fields.run_id`, `fields.stage_id` and `fields.sequence` identify the ingestion run, stage and producer order.
- `weft::mount_read` correlates open, block, reply, cancellation, drain and release with process-local counters. It omits job IDs, file digests and native handle identities. The `weft.mount` and `weft.cache` targets also restrict fields and labels.

Other targets retain the private host field contract. Strings retain their Unicode content and JSON escaping. Native byte fields become JSON arrays. Keep sensitive values out of these events at the producer.

Pass an error as `&(dyn std::error::Error + 'static)` to preserve its `source()` chain. `%error` and `?error` deliberately request a formatted string and cannot supply a structured source chain. Each typed cause records its full bounded display message and `errno` when the cause is `io::Error` or `Arc<io::Error>` (the existing plugin SDK/host representation). `ErrorId::new()` supplies a UUID for the host to reuse in the event and API/CLI response; creating an ID does not emit an event or mark anything successful. The logger does not deduplicate errors or infer retry/final-disposition boundaries.

Do not emit plugin SDK/host opaque context, credentials, authorization headers, database URLs, or whole protocol request/response objects. As a source-boundary guard, an event declaring any of the following case-insensitive field names is rejected before value formatting and counted in `dropped`: `context`, `opaque_context`, `provider_context`, `credentials`, `password`, `authorization`, `cookie`, `set_cookie`, `token`, `access_token`, `refresh_token`, `secret`, `private_key`, `database_url`, `request`, `response`. This is an explicit event rejection, not field scrubbing. It is not a secret detector: the emitter must keep those values out of messages, error display text, differently named fields, and credential-bearing URLs as well. The logger does not serialize spans or attach their fields to events. Put permitted correlation fields directly on final-disposition events; do not format an entire plugin SDK/host `Call` to obtain them.

`set_filter` accepts `trace`, `debug`, `info`, `warn`, `error`, `off` (or their tracing level numbers 5–0), and comma-separated `target=level` directives. An empty string means global INFO. A target-only configuration has no global default and disables unmatched targets; add a global directive such as `info` to retain them. Targets follow `tracing-subscriber::Targets` prefix matching, with the longest matching prefix taking precedence. Surrounding whitespace on each directive is accepted; span/field predicates, regular expressions, and environment lookup are not supported. Invalid updates leave the current filter intact. Reload rebuilds callsite interest, so raising a level can enable a previously disabled DB/network callsite. Closed or failed owners reject filter changes.

## Minimal integration with existing errors

Plugin SDK/host already retains I/O/RPC/cleanup sources. The contract fixture wraps a real missing-file OS error in its public `Error::Io` / `Error::Cleanup` variants and sends that existing error through the public dispatch. No plugin SDK/host API change or protocol context logging is needed.

`StoreError::Database`, `ItemError::Database`, and `JobError::Database` retain a `weft_storage::DatabaseError`. Its `Display`, `Debug`, and `source()` boundary expose only a finite category and a validated, backend-labelled driver code. The original `DbErr` remains available through explicit `private_cause()` access for in-process inspection; never pass that raw cause to tracing or attach it to a public error. Cloning retains the same cause, while serialized Item errors carry only the diagnostic and deserialize without a local cause. Storage does not depend on this host crate or emit a second error at every conversion.

SeaORM 2.0.2's `RuntimeErr::SqlxError` does not expose the inner driver through `source()`. The storage wrapper extracts codes from the known SQLite/PostgreSQL driver types at construction, without parsing error messages. Use `category().as_str()`, `code().backend().as_str()`, and `code().value()` for controlled diagnostic fields. SQLite codes are extended numeric result codes; only PostgreSQL codes are SQLSTATEs. Native Core mappings retain the safe local source using Connect's existing `with_source`, whose source is not serialized over RPC. At final host disposition, assign one error ID and emit the safe chain with the approved operation fields.

The SQLite fixture sends real duplicate-primary-key failures through all three storage wrappers and the public logging dispatch. It checks the actual code, bounded cause messages, correlation, and omission of SQL identifiers and the database path. It is not evidence of a live PostgreSQL SQLSTATE or a complete product/plugin failure. Host assembly must retain one logging owner, expose filter/loss/failure state through its existing typed control surface, and stop producers before close; this module adds no parallel business logging API.

## Contract sources and centralized verification

`src/tests/files.rs` uses real files and the production 20 MiB / four-history limits, including exact/crossed record boundaries, retention, reopen, invalid tails/sizes, and Unix symlink rejection. `src/tests/lifecycle.rs` gates the real file sink to pin a blocked worker, fill all 1,024 queue slots, generate 10,000 excess errors, cancel close/observer waits, retain ownership, and exercise real rotation and directory-sync failures. Gates control scheduling; they do not fabricate successful storage. Rotation fixtures write roughly 140 MiB in total, with roughly 100 MiB retained at the largest point; they are not performance benchmarks.

`tests/contracts.rs` and its case modules exercise public dispatch/filter/close APIs, root-cause/correlation fidelity, actual SQLite constraints, construction and JSON-escaping limits, prohibited fields, and bounded cyclic cause traversal. An API/CLI/UI assembled from those contracts has not been run here.

After integrating the candidate and updating the root lockfile centrally, run from the Weft repository using the coordinator's existing `CARGO_TARGET_DIR` and gitlink-pinned forks:

```sh
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo test --locked -p weft-host-logging --lib --test contracts -- --test-threads=1
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo clippy --locked -p weft-host-logging --all-targets -- -D warnings
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 cargo check --locked -p weft-host-logging --target wasm32-unknown-unknown
```

The WASM command checks dependency gating only. Do not copy targets or install dependencies into a source-only worktree. Central verification on 2026-09-20 passed all 9 unit and 9 public contract tests, strict all-target Clippy, and the WASM dependency-gating check. Runtime filter reload now rebuilds callsite interest within its owning dispatch. That checkpoint predates the storage cause integration described above; current changes require their own centralized verification.
