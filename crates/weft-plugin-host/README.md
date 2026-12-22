# Weft plugin host

The native Unix host uses the plugin SDK and process/transport support
independently of platform storage and concrete providers. It supervises one
process per plugin ID and artifact pair in each executor and one outside
the executor pool.

`Host::with_capacity(ProviderCapacity::new(global, per_provider)?)`
sets the file-operation and directory-listing limits. Each
pool independently admits up to `global` calls across the host, up to
`per_provider` calls across all versions and executors of one plugin ID and
128 waiters across the host. The host sets `WEFT_PLUGIN_SLOTS` on the owned executable,
overriding registration environment entries. For development sockets,
set that value when starting the server. `Host::new()` defaults to 12 global
and four per provider in each pool. The host has 64 process slots.

External calls return `Error::Capacity` immediately when their queue is full.
Ingest uses `describe_when_ready`, `discover_stream_when_ready`,
`read_when_ready` and `release_when_ready` for work already bounded by its
job and target limits.
These calls wait for the same queue permit on the caller's future, within
the call deadline. Cancellation or host shutdown interrupts the wait.

To scope a provider call to a public account UUID, call
`attempt.bind_account_ref(selector.as_deref())?` before reading its invocation
or using it with a plugin. Ingest hosts can bind the same `Attempt` inside
`ContextPreparation`. Its clones, child targets and superseding attempts
inherit the binding. An unbound attempt uses anonymous scope on first use.
A superseding attempt snapshots the binding before waking retired work.

An optional `attempt.bind_data_policy(policy)?` binds one host-owned
`Arc<dyn DataCallPolicy>` across clones, children and superseding attempts.
Bind before starting data calls. The host checks `admit` before queueing
and after Open and Observe, immediately before Describe, Discover or Read.
A local refusal skips the data RPC and still drains any opened lease.
The host calls `failed` once for an RPC or remote deadline error returned by
the data stream itself, before cleanup and slot release. Local validation,
policy refusal, Open, Observe, ACK, cancellation, Release and Action errors
never feed this hook. Both hooks must return synchronously without blocking.

```rust,ignore
let host = Host::new();
let plugin = host.register(Registration::executable(
    "local-import", "pinned-build-id", "/absolute/path/to/plugin",
)).await?;
let attempt = Attempt::new("job-request-id", 1)?;
let target = plugin.describe(&attempt, DiscoverRequest {
    target: "/path/to/input".into(),
    context: provider_context,
    ..Default::default()
}, Duration::from_secs(30)).await?;
let mut stream = plugin.read(&attempt, ReadRequest {
    target: Some(target).into(),
    ..Default::default()
}, Duration::from_secs(300))?;
while let Some(frame) = stream.message().await? {
    // Consume/stage validated bytes; durable ingest owns the durable ingest transaction.
}
host.close().await?;
```

`describe` and `action` await their result and remote cleanup. `read` enqueues
synchronously and returns a `ReadStream`; admission and operation failures
are observed through `message`. Request invocation fields are filled by the
host. File calls share a FIFO that skips plugins at their capacity limit.
Read starts its timeout at enqueue, covering queueing, Open, Observe binding
and first data. Each validated nonempty data frame renews that budget for the
worker and consumer, including backpressure, ACK and clean EOF. Progress and
ACKs cannot extend it. A caller imposing an overall deadline can cancel the
attempt or drop the stream. There is one local queued frame per active read
and eight unacknowledged wire frames per read. Listings admit one unacknowledged
discovery batch per stream. This is a logical buffer
budget, not a bound on total child/HTTP/runtime RSS.

When a described file will not be read and its `release_lease_id` is nonzero,
call `release_when_ready` on the same handle and attempt. Pass the unchanged
target and original context in `ReleaseRequest`. The marker identifies that
Describe call. Release uses its own Open, progress observer, unary invocation
echo and cleanup under the same rules as Action. No Release is sent for
unmarked targets or directory listings. A zero-length Read remains a Read.

`PluginHandle::action(&self, attempt: &Attempt, request: ActionRequest,
timeout: Duration) -> Result<ActionResponse, Error>` invokes an explicitly
advertised `action` capability; otherwise it returns Unimplemented. The host
fills the complete invocation after Open and validates the response echo and
1 MiB control envelope before delivery. The action name is 1..128 UTF-8 bytes;
providers enforce their own action whitelist, version and smaller payload
limits (32 KiB input/result for the Trove management site actions).

Action reuses the existing owned call worker, queue/slot limits, cancellation,
finish acknowledgement and timeout handling. There is one Open and one Action
RPC, with no automatic retry, lease reopening or replay. Even if a connection
becomes ready again, a failed Action is not sent again. After a durable start
fence, Trove management treats every outer error as Unknown and retains the fence: an SDK
error or successful resource cleanup cannot establish whether external HTTP
was sent or a side effect occurred. Reconciliation belongs to the caller.

Drop a call/stream to cancel it; `ReadStream::cancel_and_wait` also joins its
worker's remote lease cleanup. A failed or timed-out Cancel RPC after a
successful operation returns `Error::Cleanup(cleanup)`. If the operation also
failed, `Error::CallCleanup { cause, cleanup }` preserves both typed errors;
`cleanup` is the control RPC error without another `Cleanup` wrapper. This
includes a cancelled operation or control RPC: only cancellation with successful
cleanup can become `Ok(())` from `cancel_and_wait`. The standard error source
chain follows `cause`; consumers must read `cleanup` explicitly to report both.
An operation error with successful cleanup keeps its original error and the
existing protocol isolation rules.

The host folds both results before retaining a fatal service failure or
releasing its call slots. Cleanup-bearing errors stop admission and remain
visible at close. Before returning them, `cancel_and_wait` and unary calls wait
for supervisor cleanup, including shutdown/kill, child reaping and socket
removal for owned executables. This wait runs outside the tracked call worker
so the supervisor can join that worker before reaping. Canceling and retrying
`cancel_and_wait` retains both causes and the obligation to wait.
`Attempt::cancel` cancels all calls under that attempt.
`attempt.supersede(next)` returns the newer attempt and
immediately fences the old lineage. Poll a read through `Ok(None)`; the complete frame
alone does not establish transport success. `ensure_current` can check a
retained attempt before forwarding staged work; durable ingest must still enforce its
durable attempt inside the publication transaction.

`PluginHandle::wait_exit` reports unexpected exits without killing the host.
`close` stops admission, joins calls and reaps the owned child; its result is
sticky and it can be awaited again if the caller cancels a previous close.
`ExitReport.forced` distinguishes a graceful exit from the grace-period kill.
The service retains its first fatal call result, including both branches of a
`CallCleanup`. When the child exits nonzero, a Shutdown reply (including a
remote cleanup error) preserves that call result. An exit without a reply takes
precedence over transport failures from the broken connection. Protocol
violations in the primary cause retain precedence over an unexpected exit.
Process failures remain visible at close. `Host::close` stops all plugins
before waiting and retains the first failure while still draining the rest.
Drop initiates asynchronous cleanup; explicit close is required to wait for
it before the Tokio runtime exits. As with other local async code, panic,
host SIGKILL and runtime destruction cannot guarantee a completed close.

`host.register(registration).await` rejects an already registered plugin ID,
including registrations held by executors.
For a rolling upgrade, use `host.register_version(registration).await` to
start another artifact under that ID. Each successful handshake returns a
handle pinned to that process. Failed or cancelled starts leave other artifacts
running. Retrying a cancelled start of the same artifact waits for reaping.

`host.register_executor(executor, registration).await` lets distinct executors
serve the same artifact concurrently. The executor is an opaque local ID
(1–256 bytes). Every handshake still checks the registered plugin ID and
artifact. `register_version` and `remove_version` address only registrations
outside the executor pool. Every process counts against the host limit,
including pending handshakes and processes being reaped.

`host.process_capacity()` reports occupied slots as the sum of `starting`,
`resident` and `exiting`. The `executor_replicas` count is a subset. Add
`reserved` to get the total committed against `limit`. A reaped failure
remains available to `remove` and `close` without occupying a slot.

On an `Arc<Host>`, `host.reserve_processes(count)?` reserves all requested
slots atomically, including a valid request for zero. Use the returned
reservation's `register_version` and `register_executor` methods to start
processes. An admitted start consumes one reservation slot before handshake.
Cancelled or failed starts return that slot to the host only after cleanup.
Dropping the reservation releases any unused slots. Direct registrations
share the same limit and cannot use another caller's reservation.

The caller selects which handle to lend to new work and tracks durable pins.
While preventing new borrows, check `handle.is_exclusively_held()` before
retiring a version. It accounts for handle clones, queued and running calls,
unconsumed streams and pending worker cleanup. It cannot detect durable pins or
owners sharing the same handle through an outer pointer.

For an idle version, `host.unload_version(id, artifact).await` and
`host.unload_executor(executor, id, artifact).await` request graceful
shutdown without authorizing a kill. The wait is bounded by the registration's
`shutdown_timeout`. On `Error::Timeout` or cancellation the supervisor
continues waiting, and the slot remains in `exiting` through process and socket
cleanup. The original handle's `wait_exit()` observes the final result.
Explicit removal or close can still enforce the normal shutdown deadline.

`host.remove_version(id, artifact).await` stops and reaps the ordinary process.
`host.remove_executor(executor, id, artifact).await` targets only the named
executor's process for that artifact. `host.remove(id).await` requires a single
registered process across all versions and executors. Each removal stops
active calls, so a graceful upgrade requires checking for borrowers first.
Removal reaps a failed instance and returns its failure. Once removal starts,
dropping its future leaves the old handle closed. A conflicting registration
waits for reaping before reusing the slot. `host.close().await` drains every
executor and ordinary registration.

Buffered discovery frames and action responses recheck the current attempt and process
instance at delivery, so resuming an old call after replacement rejects its
previously buffered success. No retries or restarts are automatic. A
protocol/output violation detected at the host wire boundary terminates only
the offending plugin. The SDK attaches the Connect error detail
`weft.plugin.v1.RequestCapacity` to a provider's `resource_exhausted` result
or an exhausted SDK Open pool. It also marks provider content failures with
`weft.plugin.v1.RequestDataLoss`. These two details alone affect only
the requesting call. A separate `weft.plugin.v1.ProviderFailure` means the
provider retained this invocation's failure for shutdown. The host closes that
instance and preserves the original RPC as the terminal result. This does
not reclassify a provider error as a transport protocol violation.
Unmarked `data_loss` and `resource_exhausted` errors, including decoding
failures, terminate the plugin. SDK-reported `aborted` errors,
including a rejected provider invocation echo, currently remain call errors;
they do not establish process isolation for that branch.
Cancellation uses a bounded control RPC and escalates to terminating an
owned unresponsive plugin. Child programs must not launch unmanaged child
trees; this host owns and reaps the registered direct child, not a general OS
sandbox or arbitrary descendants.

Executable environment variables are explicitly supplied by
`Executable.env`; the parent environment is not inherited. Standard input,
stdout and stderr are disconnected from the binary RPC transport and sent to
the null device. This prevents pipe deadlocks and unbounded output retention;
structured provider log forwarding is not implemented here. Neither
credentials/context nor byte payloads are logged by this crate. The private
temporary directory owns the socket and is removed only after process close.

`Endpoint::DevelopmentSocket(path)` performs the same handshake and protocol
checks but leaves the external process alive at close. See the SDK
[protocol lifecycle](../weft-plugin-sdk/README.md) for Open/ACK/Cancel and
instance-bound lease details.

## Read-only progress views

Create `(sink, receiver) = ProgressSink::channel()` and pass
`attempt.with_progress(sink)` to the existing operation. This clones the exact
current/cancel lineage; it does not create another attempt. `receiver.latest()`
returns one `ProgressUpdate`; `changed().await` coalesces updates. Drop/slow
consumption cannot cancel work or block slot release. Share the sink within a
single attempt lineage; it is not a multi-job event bus.

Every worker performs Open, Observe binding, then its business RPC. Action,
Release and describe-only calls keep their absolute enqueue deadline. Read
and listing streams use host timers without a fixed wire deadline. The worker polls
Observe directly without extra admission. Both Observe and Read progress validate
full invocation identity and stage invariants, then allocate one aggregate
sequence. A late, coalesced stage cannot overwrite a newer Read stage.
Supersede fences publishing under the original current lock.

After business completion or interruption, the worker sends the original
Cancel before draining Observe. A `finished` terminal plus clean EOF proves
the remote Active.finished barrier; it says nothing about the business result.
An absent terminal or lost/stuck transport becomes
`ProgressAvailability::Unavailable(Error)` with no stale percentage and no
business replay. A bounded control deadline closes a stuck Read or listing observer.
Invalid identity, payload, sequence or terminal framing remains typed Protocol.
If an observation violation arrives after a separate business failure,
`CallObservation { cause, observation }` retains both; any Cancel failure still
wraps the complete primary disposition in the original `CallCleanup`.

`ProgressUpdate.finished` denotes only the drained invocation. Products must
still await the original operation and their route/storage/media owners. No
progress value, terminal marker or reader EOF is a durable receipt.
