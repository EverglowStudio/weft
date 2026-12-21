# Durable native ingest

`weft-ingest` is a Unix-only coordinator above `weft-core`, `weft-storage` and
`weft-plugin-host`. Core does not depend on the host. The plugin SDK/protocol
remain independent of Item, SQL and Loro. A provider supplies real bytes through
the plugin SDK/host protocol; only this coordinator can publish into the product store.

## API and ownership

Create `IngestRuntime::open(Arc<Store>, Arc<ManagedFiles>, staging_root, Config)`
inside a Tokio runtime. `Config` requires a database lease duration, a provider
call timeout and a raw staging byte budget. The caller owns the shared Store,
CAS manager and plugin Host. Close ingest first, then Host/ManagedFiles, then the
database. Application consumers use existing Owner entry points to refresh local
SQLite watches and query committed facts after RunHandle completion; that wiring
belongs to the next consumer/end-to-end stage. The staging directory must belong
exclusively to this runtime/node and must not contain application uploads or other
dirty data. Its persistent lock file is retained; the lock is released after
`close` has joined all work.

`submit(SubmitJob)` durably records an immutable command. Its fields are `key`
(namespace + command ID), a stable opaque `publication_scope`, target node, plugin/artifact identity, Item space,
optional parent Item UUID, provider source ID, optional `expected_root` and `incremental`, entry name and per-file byte limit.
A prior inspection uses `Some(SourceTarget)` to bind canonical identity, kind,
version and size into the command digest. The root description must match before accepting
a target. Display name is not a version invariant. File roots require a nonempty
version. A provider can leave the size unknown until EOF. An existing command
cannot change its expected root.
Generic resolution can explicitly use None.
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
context on each attempt. Context and `Target.metadata` stay private to the execution.
The durable `SourceTarget` contains the provider's opaque `public_metadata`.
Provider error text is not persisted:
the queryable diagnostic retains a bounded category and Connect code. Local
filesystem failures retain their error kind/OS code; typed return errors also
retain their source chain. No automatic route switch, credential refresh or
execution retry runs on open.

For context bound to an invocation, use `start_with_context(&JobKey, PluginHandle,
ContextPreparation)`. `ContextPreparation` is an `Arc<dyn Fn(weft_plugin_host::Attempt,
weft_plugin_sdk::CancellationToken) -> BoxFuture<'static, Result<Vec<u8>,
weft_core::ConnectError>> + Send + Sync>`. The token is the SDK's tokio-util token,
not the Core/UniFFI token. The callback receives the actual durable claim attempt,
after heartbeat starts and before describing the root. It holds no admission or SQL
lock across its await. Its result is bounded by `MAX_CONTROL_BYTES`.

Preparation shares the same owned attempt as static context. Cancel/close signals
its token and keeps polling/joining it; the callback must join its own IO before
returning. A successful callback after cancellation cannot start discovery. A
`ContextPreparation(Arc<ConnectError>)` error preserves the typed source and any
later cleanup error; only a fixed category and Connect code are persisted.
Canceled uses the normal pause/interruption path. Completed jobs do not call the
preparer again. If preparation acquires a RoutePermit, the caller must retain it
until the original RunHandle/owned completion finishes. Returning context bytes
does not transfer or release route ownership.

`RunHandle::wait` joins the attempt. Dropping the handle detaches the observer,
not the operation. `jobs()` exposes bounded durable `query`, `list` and target
queries through `JobStore::new(&Store)`. `cancel_and_wait` commits withdrawal
before signalling the local worker, joins provider and disk cleanup, then removes
that job's recorded import scratch files. If completion commits first, it drains
any stale local attempt and preserves the completed receipt. If SQL withdrawal
fails, it requests a local pause, joins the worker, keeps recoverable scratch
and reports the failure. Once withdrawal is durable and the worker has joined,
cleanup still runs when that worker returned a business error.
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
restarting an in-memory counter. Online takeover requires expiry. Explicit offline owner recovery has separate
admission and host exclusion requirements below. The plugin SDK/host `Attempt` additionally cancels in-flight and buffered transport
work; it does not replace SQL authority.

The stable ledger is keyed by namespace + opaque publication scope + provider
canonical source key. Scope permanently binds the provider, target node and Item
space. It contains no product, account or site rules. New jobs and provider
attempts reuse the same Item; changing source version updates its file. Placement
identity is independent: each scope/parent/object tuple has one Entry. User moves,
unlinks, renames and edits to an existing Entry conflict. Missing, deleted or
type-changed Items produce a conflict.

Across jobs, a directory's provider display name can change independently of
its version. Each existing placement keeps its original Entry ID and name
after the full baseline check. The Item title also stays unchanged. A new
parent uses the name supplied for that placement.

Existing File placements require a matching name with one exception. A
provider may refine a lowercase `.bin` suffix to a single ASCII alphanumeric
extension other than `bin` (case-insensitive). The NFC-normalized stem
must match exactly, contain a non-whitespace character and have no trailing
dot. Both primary and additional placements require the target's effective
`Existing` pin, unchanged ledger revision and baseline,
the same nonempty source version and the exact ItemFile (including media
type). Publication keeps the original Entry ID, name, Item and revision.
The target records the provider's proposed name and an `Unchanged` receipt.
A competing `Absent` pin does not qualify. Conflicting names for the same
placement within one job still fail discovery.

Before reading a file, the ingest worker pins the current object
revision and its published Item baseline (or Absent). No space version
is held across IO. Preparing verified bytes binds source, pin, placement and full
ItemFile into `PublishIntent { file, digest }`. Final authority lives in
`weft_ingest::jobs::publish_job_target` and `publish_job_placement`, on the same Store.

1. Guard/lock the job claim, then lock the scope/object/placement ledger.
2. Lock the Item space and read the current borrowed SQL projection. Compare it
   to the last published baseline; compare the ledger revision to the saved pin.
3. Form the final command UUID and mutations with that locked space's **current**
   applied_version. Mutate without a callback, nested transaction or external IO.
4. Commit Item, exact Ready fact, baseline, stable mapping, historical target
   receipt and final command plan together. Preserve primary and rollback errors.

For a File, the baseline protects the full Item summary (including title and
ItemFile), body reference and values of all property keys already in the
baseline. Changing or removing a protected value conflicts. Applications can
add other File properties and edit them between source revisions. Publication
updates the file in place and preserves those values exactly. Each new revision
keeps the original set of protected keys. Additional placements use the same
File check. Metadata Items and existing Entries retain full projection checks.

Unrelated changes in the same Item space are allowed. There is no per-Item
history or fully reverted ABA promise. Two jobs that pinned Absent can reuse
the first revision when its identity, version, ItemFile and protected projection
match. Files require a nonempty version. Pure reuse creates no empty mutation or fabricated Item receipt and does
not increment object revision. A different parent can add its own Entry. A later
ledger revision cannot satisfy an older download, even if bytes change back.

Target proofs are historical: read `TargetSnapshot.publication`, source and intent
under the original JobKey. `publication_object` reports the current ledger and
must not replace a historical proof. Lost SQL acknowledgement reads the original
result before constructing any new command or looking at a newer space version.
Sealed files are published in batches of up to one storage page (128 targets). Each file retains its own object, reference and publication receipt. One batch updates the Item space counters once. Cancelling a directory import preserves earlier
publications. For each directory, the producer persists each bounded Discover frame and its continuation cursor in one transaction. It enqueues the newly inserted
targets in provider order. Additional parents point to the same Item. A restart
first replays unfinished files in key order and then resumes directory cursors.
The download queue holds 256 targets. A full queue makes the producer wait
before requesting another page. Each job prepares at most
`Config.provider_capacity.per_provider()` targets concurrently. Its checkpoint
queue uses the same bound.
Each file operation acquires its own lease. Directory listings use a separate
bounded slot so a full download queue can drain.

### Incremental directory imports

`SubmitJob.incremental` selects full enumeration (`None`), the first incremental
run (`Some(Initial)`), a saved checkpoint, or a backfill in `(after, through]`.
Bounds are opaque to Weft and apply only to the root directory listing. Each
page commits its targets, placements, cursor, confirmed skips and any provider
checkpoints for individual files together. The terminal page can also persist a
candidate checkpoint. Product code promotes that candidate after completion and
durable projection. For a partially successful flat listing it can use
`TargetSnapshot.checkpoint_before` to find a proven prefix.

For a published file with the same stable identity and immutable version, ingest
checks the local Ready fact and opens the CAS manifest. A version supplied by
discovery allows ingest to skip the file's Describe and Read calls. A match
reuses the bytes and runs normal publication, including any new
parent edge and the original Item identity. Transfer counters track actual reads.

For authorized cross-publication transfers, supply `TargetExclusion.reuse`
to resumable jobs. The host must bind the key and candidate set to the same
permission, member, rendition and immutable version. The runtime serializes
local contenders through commit, always acquiring the publication slot first.
After a local miss it checks up to 128 host-proposed references
within the namespace, app, workspace, provider and target node. Ambiguous
hashes or sizes disable sharing. A hit requires a Ready fact and open CAS
manifest, with the host decision and source checked again at intent creation.
Only bytes are shared. Publication, placement, owner and version pin stay
local to each destination. The intent binds the external reference in its digest.

A provider retaining resources across calls opts in by returning the Describe
lease ID in `Target.release_lease_id`. For an opt-in file root, ingest passes the
first description directly to Read. If ingest skips Read after Describe (for
example, Ready reuse or exclusion), it awaits Release with that exact target
and context. A failed Release fails the attempt before completion. Neither
retries nor resumed jobs replay a previous description's lease.

Page durable File receipts with `JobStore::pending_projections` while the job
runs or after it reaches a terminal state. Apply each target's
public metadata and historical publication receipt idempotently, then call
`mark_projected`. Incremental jobs retain details until every file is acknowledged.
New File receipts preserve `first_published_at_ms` across reuse and revision
updates. `replaced_at_ms` records a committed byte replacement. Both timestamps
are UTC milliseconds owned by the publishing transaction.
A transient file failure normally permits one retry. If an incremental
transfer added a complete block and the retry's Describe fails transiently,
the same claim can try one final Describe. Backfill can also continue when
the retry itself advances into a new complete block before a transient
provider failure. Both paths share a limit of three attempts per file.
The recorded high water only filters candidates. Before a final Read, the
immutable source and the local block log must verify a prefix beyond the
high water from before the interrupted transfer.
A wait requested by the provider does not grant another retry.
When a file exhausts its retries, `TargetSnapshot.failure` records the error
for the current claim. Other files can still publish. A mixed result ends the
job in `Failed`. A new claim can retry the missing files.
Each directory page records confirmed skips by unit and reason in the cursor
transaction. A failed claim keeps committed pages and their counts. The
completion receipt retains the candidate checkpoint and skip counts after
compaction. Counts without attribution remain unknown. The job result contains
the running aggregate until completion writes the receipt. A compaction request with pending projections returns to its
caller. The completion observer runs when compaction proceeds.

### Verified remote file delivery

An authenticated transport carries `JobClaim::lease_proof()` and a stable
`FileDelivery.command_id` per job file. `JobStore::bind_lease` reconstructs a
current claim from durable state for renewal and discovery. Once the receiver
holds shared CAS use and has verified the complete file, call `publish_delivered_file`
directly with the proof and delivery. First publication validates the lease,
source, placement and file, and stores the Item and delivery receipts together.
Matching command replays return that receipt after lease expiry or compaction.
A changed delivery conflicts. Complete the job after all files and placements settle.

## Byte path, recovery and bounds

A transfer checkpoint updates byte counters and renews the job's database lease
in one transaction. An independent heartbeat renews the lease during stalled
provider calls and other gaps between checkpoints.

Each file transfer issues one Read from the verified offset for the entire
remaining length. Unknown lengths stream to EOF. An empty file or a fully
recovered file still requires a Read with length zero and clean EOF. A
checkpoint never starts a new Read.

Read frames stream through the existing host/SDK validator into a one-frame disk
queue. A dedicated blocking worker uses Core's exclusive `OwnedFileWriter` to
compute the whole hash and fixed 256 KiB chunk table as bytes are written. It
enforces the pinned size, stops writing and syncs the scratch file, directory
and manifest before returning an opaque candidate. For an unknown size, the
writer reserves staging space as frames arrive, hashes the stream and syncs its
scratch file at EOF. The regular CAS import verifies that candidate.
Each job collects writer checkpoints and flushes every two seconds or when it
needs more of its 64 MiB credit. A job reaching its limit brings other jobs'
pending checkpoints into the same transaction. A rejected claim rolls
back only its own write. A locked job is settled independently after the batch,
and each job releases its own outstanding byte credit after its commit.
Progress and heartbeat writes do not invalidate shared storage snapshots.
Preparing a publication intent requires both the complete frame and clean
Connect EOF. SDK ACK grants backpressure credit.

The immutable content intent contains the full ItemFile and a digest of the
source/ledger pin/placement/content. It is persisted before calling CAS sealing.
The final Item command is formed later, inside the final SQL transaction.
For a live owned candidate, sealing publishes its private CAS inode with
the existing manifest-first, no-clobber and directory-fsync protocol, without a
second copy or content scan. The original UUID scratch name is a same-device hard
link and is retained until
SQL publication/withdrawal cleanup, preserving recovery and reservation accounting.
Private work names are deterministically bound to that recovery path. The existing
stage cleanup removes both private names after writer/seal join, before removing
the raw name or releasing its reservation. This also handles abrupt-process
leftovers; cleanup IO failures retain the original raw reservation for retry.
An independently configured staging device receives a concurrently written raw
recovery mirror; both actual writes are counted, with no repeated hash pass.
An indexed local Ready fact allows reuse after opening the physical manifest
and checking the blob length. Recovery fully verifies an existing object with
`ready_path` when Ready evidence is unavailable. If the object is absent,
the prepared scratch file is imported and checked against its pinned hash and size.
A sealed CAS object may remain unreferenced until SQL publication.

The recovery name has a small node-local block log bound to its UUID, target
key and immutable version. Each complete 256 KiB block contributes one 32-byte
digest from the live writer. Data and the log are synced in groups. A recovery
scan compares every retained block against the log, including any complete
blocks beyond the last SQL flush. Short, corrupt or unlogged tails are
discarded. A source mismatch or DataLoss during Read invalidates the block
receipts from that Read after the writer drains. Earlier verified blocks remain
available. Missing scratch or a missing log starts the provider at zero.
The claim transaction reconciles the verified offset with the previous high
water. Only bytes actually requested again below that high water count as
retried. Recovery appends to the existing exclusive raw reservation. The
stopped raw file follows the ordinary verified CAS import path at EOF.

Recovery is explicit:

| Interruption point | Explicit resumed attempt |
| --- | --- |
| Before the complete frame/EOF or intent commit | Resolve the same immutable target and rehash its retained full 256 KiB blocks. Start the next Read at the first missing, short or mismatched block. A changed version fails before Read. |
| Intent committed, CAS absent | Recover the fixed intent and its synced scratch file; verify/import to CAS. Missing scratch fails visibly. |
| CAS sealed, SQL not committed | Use matching local Ready evidence or verify the complete physical object. Publish against the original ledger pin in one guarded transaction. |
| SQL committed, acknowledgement lost | Read the exact historical result and return its original UUIDs/receipt without another mutation or count. |
| Old response buffered after cancellation/takeover | The SQL guard rejects its old token/attempt even if all bytes and CAS checks succeeded. |

The runtime acquires artifact, provider and worker permits in that order. Pass one
`ProviderCapacity` to ingest, the plugin host and `weft_route::attach_routes`.
Downloads admit 12 running jobs by default, up to four per provider, and
128 waiters. All versions share the provider limit. Each artifact's
`max_concurrent_jobs` also applies across all its executors. Directory
listings have their own call slots and waiting queue so file reads can proceed
while listings await the next page. A Direct route counts against the global
and provider limits. A proxy lease also counts against a per-node limit equal
to `per_provider`. Each proxy lease owns a separate engine process. Trusted
media workers retain two independent processing slots and 32 waiters.
Read credit is eight frames per stream, with at most 256 KiB per data frame.

`IngestRuntime::open_with_hooks` accepts an optional `DownloadAdmission`
callback. A download acquires all job permits, runs the synchronous host check
on the blocking pool, then claims its job. During the check it holds no SQL
transaction or lease. A low-space check returns a ResourceExhausted Connect
error through `RunHandle::wait()` as `Error::DownloadAdmission`. The job keeps
its prior state and attempt, and a caller can submit another start when space
is available. Processing and completed replays bypass the check.

Discovery and durable query pages
contain at most 128 entries and bounded control records (1 MiB). Each Item
publication is a small existing command, not a whole directory transaction.
Full/Compacting retention defaults to 4,096 jobs. A trusted host may select a
validated `JobBudget` of 1–8,192 before admission, shared by cloned JobStore handles.
The target bounds remain 1,000,000 targets plus 1,000,000 additional placements
per job; exhaustion reports Capacity. Completed
commands can explicitly compact details. Compacting still consumes its slot;
Compacted releases it once, while retaining the original command digest and
bounded completion receipt. Stable object/placement ledgers outlive job details.
There is no automatic receipt or CAS garbage collector.

Leases are 100–60,000 ms and renewed every third of that duration by a separate,
joined task. A heartbeat waiting for the job lock never prevents the publishing
future from making progress. For a Read, `Config.call_timeout` covers queueing
through the first data frame and each interval between validated bytes, including
consumer backpressure. Progress reports alone cannot extend it.
Raw staging reservations include retained scratch files after reopen.
Existing scratch is catalogued with a bounded file count (16,384).
Published/withdrawn import scratch can be reclaimed after exclusive ownership is
established; CAS objects and upload/dirty data are never collected here. Cross-device
recovery mirrors and recovery imports require additional real disk space and
surface filesystem failures.

Cancellation keeps polling provider cleanup, the blocking writer, CAS import and
any started SQL operation until completion. A failed Cancel RPC/process reap is
not reported as successful cleanup. If SQL itself is unavailable, the typed run
and close errors remain available even when the failure record cannot be stored;
reopening still requires an explicit expired-claim recovery.

## Explicit maintenance and compaction

`JobStore::{submit,query,cancel,list}` and runtime submit/cancel return `JobRecord`:
Full contains the JobSnapshot; Compacting/Compacted contain only the original
CompletedJobReceipt. Match explicitly. `into_full` rejects compacted details;
start never recreates them. Save required per-target proofs before compaction.

`IngestRuntime::compact_completed` is an owned control task. It joins the prior
attempt including its completion observer, removes only recorded scratch in
bounded pages, then calls SQL-only `JobStore::compact_completed`. Dropping a wait
does not drop accepted cleanup, and close joins it. Calling from a completion
observer is rejected to avoid self-join. SQL deletion is at most 128 rows per
transaction; final quota release takes quota then job. Retrying Compacting after
reopen continues deletion. No Item, CAS, stable mapping or writeback receipt is
retired here.

Offline recovery is separate from normal open/check. A host that holds its real
writer/source/host exclusion first calls `Store::check_offline`, then passes the
returned `node_id` to `weft_ingest::offline::check(connection, Some(&node_id))`.
It can then verify Ready CAS in borrowed pages, open
`Store::open_existing`, and explicitly page `recover_offline_job_claims` (1..=128).
Only this node's format-valid Running claims are admissible. Recovery sets Paused,
clears claim/worker/lease, increments revision once and preserves every other
request/progress/result field. It does not infer owner death from time or start a
provider/Owner. Await Store.close, then run the ordinary complete offline Check.
The precheck does not prove exclusion or validate unreferenced CAS. Ordinary
`weft_ingest::offline::check(connection, None)` rejects every active claim and performs no recovery.

Jobs layout 7 stores each target's greatest committed byte offset and aggregates
the discovery and transfer counters on the job row. Startup validates this
layout. Compaction retains the counters alongside the completion receipt.

File I/O observation first froze bounded observations and sampled the original business path.
The subsequent owned-stream source candidate preserves that observation API and
changes only the live new-object byte path described above. Same-device source
contracts expect one whole/chunk pass, zero copy/read passes and one content write;
dedup, external sources and recovery retain their actual validation work.
See the [file observation contract](../weft-core/src/diagnostics/file_io/README.md)
for numeric correlation, live snapshots and host export, bounds/degradation,
counter definitions, deliberately unwired scope and the real local-import provider/UDS baseline
driver. This optimization has not been built or measured by this worker; central
before/after reports identify the actual source and binary for each sample.

`RunHandle::pause_and_wait` signals only that exact owned attempt and waits for
its existing completion, including provider/disk/SQL and completion observers.
Claimed work follows the normal Paused path, queued work may remain Pending, and
Completed publication is not reversed. A dropped pause observer never drops the
work. A later start can resume the same durable key, while an old handle cannot
stop the new attempt. `IngestRuntime::cancel_and_wait` remains the separate
permanent job cancellation operation. Real cleanup failures remain errors.

## Current run progress

`IngestRuntime::progress(&JobKey)` synchronously returns a `ProgressSnapshot`;
`watch_progress(&JobKey)` and `RunHandle::progress()` return a read-only
`ProgressStream`. `latest()` reads the current value; `message().await` returns
an initial snapshot, coalesces updates to the latest watch value, and ends
after the terminal owned outcome. Readers never hold admission or cancellation
rights. Each reader is attached to that admitted run; a replacement start or
control operation requires a fresh runtime lookup. There is no historical
cache or subscription to future runs. After reap or reopen, use
`jobs().query_with_transfer` to read the job and counters at one revision.
The SQL projection can restore counters before an explicitly resumed attempt
obtains an admission permit.

The projection lives on the original Active/RunHandle within the configured
admission limits. It identifies the real JobKey, Store node,
optional durable claim attempt and current stored target key. The initial root description has no target key. No context, provider metadata, URL, private claim
token or completed-target history is retained. Provider snapshots keep the
complete invocation and observation availability; a fresh bounded Host sink is
attached for each provider operation and polled in the original pipeline
future. No second start, claim, owner or monitor task is created.

`bytes_done_total` sums each file's greatest received offset once.
`bytes_retried` records bytes read again while recovering an earlier attempt.
`targets_done` counts published files, `targets_known` counts discovered files,
and `targets_final` becomes true after all directories finish enumeration.
`total_kind` identifies an exact, estimated or unknown byte total. A calculable
percentage is capped at 99 until success and reaches 100 upon completion.
`received_bytes/received_total` describe the current target's staging writer.
They are separate from SourceDownload and are never added to it. A provider
processing stage remains selected through its invocation while writer receipts
continue updating separately, avoiding a stage change on every chunk. Actual
writer finish, CAS verification/seal, publication and scratch cleanup awaits
supply status-only stages when there is no measurable denominator. Provider
stage instances are bounded per invocation; local durable ingest stages use the live
projection sequence and have no plugin invocation authority.

`durable_state` and `ProgressOutcome` are separate facts. A job can have committed
Completed while its completion observer is still Draining or has Failed.
Succeeded applies only after the original durable ingest completion observer joins; outer
RoutePermit or media-worker close must still succeed before a product can
announce success. Cancel/pause/close keep the original drain and both typed
failure branches. Controlled UDS/process/storage source contracts cover root
identity, both Read reporting paths, reader loss, reopen, commit-before-drain,
and completion/dual errors.
