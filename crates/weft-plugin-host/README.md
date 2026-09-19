# Weft plugin host

The native Unix host depends on the plugin SDK and process/transport support,
not platform storage or a concrete provider. It supervises one registered
process per plugin ID. `Host::new()` sets the P01 execution bounds: eight
global slots, two per plugin and 128 waiting calls. There are at most 64
registered plugin instances; remove closed instances before replacing them.

```rust,ignore
let host = Host::new();
let plugin = host.register(Registration::executable(
    "local-import", "pinned-build-id", "/absolute/path/to/plugin",
)).await?;
let attempt = Attempt::new("job-request-id", 1)?;
let response = plugin.resolve(&attempt, ResolveRequest {
    target: "/path/to/input".into(),
    context: provider_context,
    ..Default::default()
}, Duration::from_secs(30)).await?;
let mut stream = plugin.read(&attempt, ReadRequest {
    target: response.target,
    ..Default::default()
}, Duration::from_secs(300))?;
while let Some(frame) = stream.message().await? {
    // Consume/stage validated bytes; P12 owns the durable ingest transaction.
}
host.close().await?;
```

`discover`/`resolve` await their result and remote cleanup. `read` enqueues
synchronously and returns a `ReadStream`; admission and operation failures
are observed through `message`. Request invocation fields are filled by the
host. A deadline starts at enqueue and includes queueing, Open, work and
consumer backpressure. There is one local queued frame per active read and
eight unacknowledged wire frames per SDK stream. This is a logical buffer
budget, not a bound on total child/HTTP/runtime RSS.

Drop a call/stream to cancel it; `ReadStream::cancel_and_wait` also joins its
worker's remote lease cleanup. A failed or timed-out Cancel RPC returns
`Error::Cleanup(cause)`, including a canceled control RPC reply; it cannot be
mistaken for successful call cancellation. Before returning this failure,
`cancel_and_wait` and unary calls wait for supervisor cleanup, including
shutdown/kill, child reaping and socket removal for owned executables. This
wait runs outside the tracked call worker so the supervisor can join that
worker before reaping. Canceling and retrying `cancel_and_wait` retains both
the failure and the obligation to wait. `Attempt::cancel` cancels all calls
under that attempt. `attempt.supersede(next)` returns the newer attempt and
immediately fences the old lineage. Poll a read through `Ok(None)`; the complete frame
alone does not establish transport success. `ensure_current` can check a
retained attempt before forwarding staged work; P12 must still enforce its
durable attempt inside the publication transaction.

`PluginHandle::wait_exit` reports unexpected exits without killing the host.
`close` stops admission, joins calls and reaps the owned child; its result is
sticky and it can be awaited again if the caller cancels a previous close.
`ExitReport.forced` distinguishes a graceful exit from the grace-period kill.
Process failures remain visible at close. `Host::close` stops all plugins
before waiting and retains the first failure while still draining the rest.
Drop initiates asynchronous cleanup; explicit close is required to wait for
it before the Tokio runtime exits. As with other local async code, panic,
host SIGKILL and runtime destruction cannot guarantee a completed close.

Use `host.remove(id).await` to wait for/release the old process before
registering a replacement. Removal still removes an already failed instance
after reaping it, while returning its failure. The old handle stays closed.
Buffered discover/resolve responses recheck the current attempt and process
instance at delivery, so resuming an old call after replacement rejects its
previously buffered success. No retries or restarts are automatic. A
protocol/output violation detected at the host wire boundary terminates only
the offending plugin. `data_loss` and `resource_exhausted` replies also
terminate that plugin, including Connect's local decoding limit failures;
other provider errors affect only their call. SDK-reported `aborted` errors,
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
