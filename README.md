# Weft

Shared Rust platform, developed through [Weft Workspace](https://github.com/EverglowStudio/weft-workspace).

This repository contains the shared runtime extracted from the running `weft-demo` architecture and its subsequent storage and synchronization improvements.

## Extracted components

| Path | Responsibility |
| --- | --- |
| `crates/weft-storage` | SeaORM persistence for native SQLite/PostgreSQL and browser OPFS SQLite, receipts, synchronization facts, Loro documents, jobs, and pairings. |
| `crates/weft-core` | Typed clients, database ownership, direct calls, Connect dispatch and byte/HTTP transports, subscriptions, cancellation, peer synchronization, and bounded file transfer. |
| `crates/weft-ui` | Shared Rust sessions and typed state streams, connection recovery, requests, documents, and replica state. |
| `proto/weft/v1` | Existing Counter, file, document, and job protocols used by Connect code generation. |
| `vendor/sqlite-wasm-vfs` | Existing OPFS VFS and its upstream provenance; excluded from workspace membership. |

Counter remains the current running contract, including its coupling to ownership, transports, and UI state. This extraction does not redesign that domain or establish a finished general-purpose SDK. Files retain the current 8 MiB limit.

The demo remains a consumer and owns its FFI facade, binding generation, daemon/server entry points, platform hosts, and end-to-end scenarios. Complete Trove and Aster products, real agents, mobile background execution, and arbitrary-size file/directory synchronization are not implemented by this extraction.

## Standalone build

Install Rust 1.98.0 and `protoc`, then run from this repository root:

```sh
cargo build --workspace --locked
cargo test --workspace --locked
cargo check --workspace --features weft-core/postgres --locked
cargo check --workspace --target wasm32-unknown-unknown --locked
```

The toolchain file pins Rust 1.98.0 and includes the WASM target. Cargo defaults to two build jobs with incremental compilation disabled. Set `CARGO_TARGET_DIR` externally to reuse a build cache; no machine-specific target path is configured here. PostgreSQL integration tests additionally require an isolated database; compiling the PostgreSQL feature is not a live database test. WASM compilation is not browser or OPFS runtime validation.

UniFFI Core is pinned to `da4202d47a2f9124b8e2909879e2994a04ed3b2e` in [EverglowStudio/uniffi-rs](https://github.com/EverglowStudio/uniffi-rs), and both Connect runtime and build-time generation are pinned to `290175e3458fad86ffc11b4966a04bd24d7093bf` in [EverglowStudio/connect-rust](https://github.com/EverglowStudio/connect-rust). These are Cargo Git dependencies; standalone builds do not need a demo checkout or nested dependency submodules. Consumers that generate bindings must keep the UniFFI runtime, macros, generator, and host on the same pinned source.

## Development

Document persistence keeps Loro update bytes as the authoritative history. A transaction restores that history once, retains validated metadata for projection and acknowledgments, and commits new updates, the projection, and command receipts together. Local edits reuse their candidate document. Receipts store a domain-separated BLAKE3 digest of the complete canonical command instead of repeated document text. The internal document layout is version 2; older database layouts are rejected without migration. The document content schema remains version 1.

`DocumentService.ImportMany` accepts 1–64 updates totaling at most 48 KiB and returns ordered per-batch durable/applied acknowledgments with one final snapshot. Conflicting IDs, invalid updates, and capacity failures roll back the entire SQL transaction. Peer synchronization uses this operation and advances its source cursor only after validating every acknowledgment. Single-update import remains available through the same storage implementation. Loro is pinned to the EverglowStudio fork's exact Git revision for the borrowed Updates-only batch importer; ordinary snapshot and binary wire encodings are unchanged.

`weft_core::diagnostics` exposes bounded operation counters and latency buckets; libraries emit events without installing a subscriber or starting an exporter. Counters describe attempts, not durable job state or remote acknowledgements. Hosts that call `Owner::start_job_workers` must observe `Owner::job_worker_failure()` and shut down their services before closing the Owner. Fatal workers stop their peers and preserve the error for `close`; they never exit the host process directly.

For optional local performance samples, run `cargo run --example quality_baseline --profile profiling --locked -- --samples 3 --warmup 1`. The default scenarios measure SQLite document visibility, job cancellation/close, and bounded HTTP file transfer/cancel/resume, with separate phases and real cleanup assertions. Explicit `--scenario document_scale`, `sync_catchup`, or `lifecycle` select scale/history/concurrency, offline peer catchup, or repeated open/edit/close measurements. See the [measurement contract](crates/weft-core/examples/quality_baseline/README.md). The workspace `just perf` runner builds separately, captures CPU/RSS and environment evidence, and compares explicit compatible reports. The optimized profile keeps symbols; its first build can be expensive. These checks are optional and set no timing threshold.

`cargo run --example document_storage_footprint --profile profiling --locked` measures a fixed 64 KiB document after three seed edits and twelve single-byte edits. It reports receipt payload accounting and actual closed SQLite file sizes, verifies reopening and history rebuild, and uses a temporary database. File sizes include all tables, indexes and free pages; receipt accounting excludes SQL overhead. This fixture reports storage sizes rather than latency.

Development conventions, architecture, plans, validation records, and cross-repository scripts are maintained in the workspace [documentation](https://github.com/EverglowStudio/weft-workspace/tree/main/docs) and [contribution instructions](https://github.com/EverglowStudio/weft-workspace/blob/main/AGENTS.md). Keep this repository focused on code and its English README.

Commit and push changes here before updating the workspace submodule pointer. The workspace pins exact commits; a branch name alone is not a version lock.
