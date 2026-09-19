# Core performance samples

Run the already-built `quality_baseline` binary separately for each scenario:

```sh
quality_baseline --scenario sqlite_edit_persist_visible --samples 3 --warmup 1
quality_baseline --scenario job_cancel_close --samples 3 --warmup 1
quality_baseline --scenario file_8mib_transfer_cancel_resume --samples 3 --warmup 1
quality_baseline --scenario document_scale --samples 3 --warmup 1
quality_baseline --scenario sync_catchup --samples 3 --warmup 1
quality_baseline --scenario lifecycle --samples 3 --warmup 1
```

Omitting `--scenario` runs the first three scenarios only. `--samples` accepts
1–100 (default 3); `--warmup` accepts 0–10 (default 1). Unknown, repeated, missing,
and out-of-range arguments fail. `--help` writes help to stderr. The obsolete
positional sample count is not supported. The workspace coordinator builds this
example with the existing `profiling` profile; do not build in parallel worktrees.

Successful stdout is exactly one schema 2 JSON object with `suite: core`,
`samples`, `warmup`, `measurement`, `resource_scope`, and `scenarios`. Each scenario
contains its real `workload`, `samples_ms`, `phases_ms`, and `resources`.
`phases_ms` maps stable phase names to one finite nonnegative millisecond value
per measured sample. All totals are finite and positive. Optional `metrics` uses
the same array contract with units in names. No average or percentile replaces
raw samples. Warmups execute all assertions against fresh fixtures and contribute
no entries to any output array. Fixed phase/metric keys are checked even across
warmups. Failures produce no successful report.

Each phase is a successive wall-clock interval, including its corresponding
assertions. Totals additionally include small timer and reporting bookkeeping
costs; phase sums need not exactly equal total time. Temporary-directory removal
after the sample is outside its total. Process-level CPU, maximum RSS and periodic
RSS are collected separately by the workspace runner, which also captures setup,
warmups and report generation. No timing threshold is applied here.

## Existing scenarios

Named phases retain their persistence/resource/cancel/resume checks. Fixture
creation and initial readiness are excluded. The SQLite scenario now explicitly
creates a document Item and initialized empty body before timing; `edit_durable`
contains a title write and an independent body write. This changes the old
DocumentService measurement boundary, so its historical percentages are not
directly comparable. Workload metadata records the new contract.

| Scenario | Ordered phases |
| --- | --- |
| `sqlite_edit_persist_visible` | `edit_durable`, `watch_visible`, `independent_sqlite_query`, `client_owner_close`, `reopen_verify_close` |
| `job_cancel_close` | `cancel_ack`, `cancelled_observed`, `client_watch_close`, `owner_server_close` |
| `file_8mib_transfer_cancel_resume` | `full_download_ready`, `full_content_verify`, `partial_durable_prefix`, `cancel_join_verify`, `resume_suffix_verify`, `completed_reopen_verify`, `owner_server_close` |

The SQLite scenario uses two Owners of the same file. The body watch shares the
writer's Owner; the second Owner queries committed metadata and body visibility.
The job fixture has one worker and a 60-step job with 1,000 ms steps; timing starts
once the job is running. Cancellation must occur before all steps finish.

Every file manifest, manifest page, and chunk crosses real authenticated loopback
HTTP Connect. The fixed 8 MiB fixture is independent of the product size limit.
Its transfer first completes and verifies bytes, then cancels a separate transfer
after the second fetched chunk is held before delivery. Exactly one 256 KiB chunk
must remain durable. The gate waits for that durable notification before cancelling,
even when later chunks are already in flight. Resuming from a reopened FileStore
must fetch only the missing suffix. A further completed reopen checks the writer
lock and must fetch no additional chunks. The gate does not simulate network latency.
All transfer tasks and the HTTP fixture must finish; request counters must be zero.
`full_first_chunk_roundtrip_ms` measures the first requested chunk's complete Connect response,
not the HTTP headers or first network byte. `full_download_mib_per_second` divides
8 MiB by the first download-to-Ready interval, including manifest pages, validation and
durable storage, but excluding the benchmark's subsequent full-content comparison
and the separate cancel/resume operation. It is application throughput, not raw
network bandwidth.

## Document scale

One sample contains all three fixed matrix rows, in order:

| Phase prefix | Body bytes | History edits per body | Concurrent bodies/clients | Seed edits per body |
| --- | ---: | ---: | ---: | ---: |
| `case_01` | 1,024 | 128 | 1 | 1 |
| `case_02` | 16,384 | 32 | 2 | 1 |
| `case_03` | 65,536 | 12 | 4 | 3 |

Every body also has one empty initialization batch from explicit Item creation.
Each row has a fresh SQLite file and one Owner. Independent client/body
futures are polled concurrently. This measures the existing Owner's serialization
and queue behavior, not independent database writers or same-document conflicts.
Each history edit replaces a distinct trailing ASCII byte, keeping body length
constant. This intentionally synthetic input measures bounded incremental edits,
not arbitrary pasted text or full-document rewrites. Seed growth is capped at
24 KiB per batch as in the existing RPC tests. Smaller documents carry longer
histories because full-text command receipts have an existing 1 MiB limit per
document. The 64 KiB row therefore stays within the real accepted workload.

That receipt rationale describes the original baseline. Digest receipts now permit
longer histories within the same byte limit; body sizes, seed chunks, history and
concurrency remain unchanged. Item creation and independent initialization change
the storage and API boundary; the new workload contract prevents treating this as
an unchanged DocumentService benchmark. The dedicated `item_body_scale` fixture
provides the separately archived comparison for the body split.

Each prefix has these ordered suffixes: `_open`, `_seed`, `_watch_initial`,
`_history_edits`, `_watch_visible`, `_close`, `_reopen_query`, `_journal_rebuild`,
`_reopen_close`. Database open, seeding and cleanup are included. Every document
checks durable/applied ACKs, expected byte size and journal head, final watch,
exact persisted snapshot after reopen, and journal rebuild equivalence. Every
client/watch/Owner closes and checks zero resource counters for both opens.

## Sync catchup

Two Owners use distinct temporary SQLite files. One peer session uses
`Client::item_pair` over authenticated loopback HTTP Connect. Each side explicitly
creates two document Items and seeds their bodies with 4 KiB. The organization
loop discovers their IDs; the local fixture selects those known bodies, and real
pairing loops transfer their initialization and text. Initial convergence precedes
disabling the pairing and awaiting remote idle. Each side then edits its own two
bodies 64 times, producing 256 offline edits total. The opposite side must still
show the original snapshot before reconnect. Each body has 66 journal entries
(initialization, seed and 64 edits), exercising the 64-entry paging API. The
fixture does not directly import raw updates or use a mock sync transport.

Ordered phases: `seed_both_sides`, `initial_pair_converge`, `disconnect_peer`,
`offline_backlog`, `reconnect_request`, `catchup_visible_ready`,
`peer_owner_server_close`, `reopen_both_verify_close`.

`reconnect_request` measures configuring the new enabled session;
`catchup_visible_ready` ends only after both Owners show the expected text,
title, version and head with no pending batches, and the peer reports `Ready`
without an error. Their sum describes request-to-catchup wall time. The session's
actual `durable_batches` is reported in resources and `metrics.catchup_durable_batches`;
it includes organization and body acknowledgments and can exceed 256 because
reconciliation can acknowledge already-known journal entries. It is not
substituted for projection/persistence assertions.

The pairing is disabled again, both Owners and the HTTP server are closed, then
both files are reopened and checked for the converged documents. Setup before
seeding is excluded. This is a controlled peer disconnect, not a simulated
transport outage, concurrent editing of the same document, or a NAS/cloud test.

## Lifecycle checkpoints

One sample repeats 30 open/edit/watch/close cycles against the same SQLite file.
The first open explicitly creates one document Item with an initialized empty
body at head 1; each subsequent open must match the preceding snapshot.
Every edit writes a 16 KiB body with one more trailing byte changed, uses a fresh
command ID, and advances the journal by exactly one. Every watch must end on
client close, and public counters/lifetimes must be zero/closed before the next
cycle. A final reopen verifies cycle 30's last edit.

Every `cycle_NN` has `_open_verify`, `_edit_durable`, `_watch_visible`,
`_close_drop`. Cycles 01, 10 and 30 additionally have `_rss_sample`; the final phase
is `final_reopen_verify_close`. These are observation checkpoints, not explicit
SQLite WAL checkpoint operations.

At each checkpoint, all clients, streams and Owner handles have left their scope.
`ps -o rss= -p <current PID>` reads process RSS in KiB on macOS/Linux; command failure,
invalid output or unsupported platforms fail the sample rather than fabricating a
value. Command startup/read cost is in `_rss_sample` and the total. Results appear
in `resources.checkpoints` with actual close counters and in
`metrics.checkpoint_01_rss_kib`, `checkpoint_10_rss_kib`, and
`checkpoint_30_rss_kib`. This is instantaneous process residency including allocator,
runtime and benchmark bookkeeping; it is neither peak RSS nor proof of a leak.
Warmup checkpoints are executed but excluded from reported values. No stderr
sampling protocol or new dependency is needed.
