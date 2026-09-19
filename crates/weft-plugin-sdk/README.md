# Weft plugin SDK

`weft-plugin-sdk` contains the independent `weft.plugin.v1` protocol and Unix
Connect transport. It has no dependency on `weft-core`, `weft-storage`, SQL,
Loro, Item types, product namespaces, CAS publication or ingest. The host is a
separate crate, `weft-plugin-host`. Providers can live in separate Cargo
workspaces and executable artifacts; see `plugins/protocol-fixture`.

## Provider API

Implement `Plugin`, using owned generated protocol messages:

```rust,ignore
fn manifest(&self) -> Manifest;
async fn discover(&self, call: Call, request: DiscoverRequest)
    -> Result<DiscoverResponse, ConnectError>;
async fn resolve(&self, call: Call, request: ResolveRequest)
    -> Result<ResolveResponse, ConnectError>;
async fn read(&self, call: Call, request: ReadRequest)
    -> Result<PluginStream, ConnectError>;
```

`PluginStream` is `connectrpc::ServiceStream<ReadFrame>`, a boxed `Send` stream
of `Result<ReadFrame, ConnectError>`. It should produce bytes lazily. Do not
block Tokio threads or launch detached work. Any provider-owned work must stop
when `call.cancelled` fires or the operation/stream is dropped. The SDK also
selects cancellation around provider futures and every stream poll.

Set `Manifest.protocol_version` to `PROTOCOL_VERSION`, a stable `plugin_id`, an
immutable artifact/build identifier, and the implemented capabilities from
`discover`, `resolve`, `read`. Unsupported methods can return
`ConnectError::unimplemented`. `Server::new` fills `Manifest.instance_id` with
a random UUID; providers should leave that field at its default.

Start with a caller-owned Unix listener:

```rust,ignore
let path = std::env::var_os("WEFT_PLUGIN_SOCKET").ok_or("socket missing")?;
let listener = tokio::net::UnixListener::bind(path)?;
Server::new(provider)?.serve(listener, CancellationToken::new()).await?;
```

The executable host sets `WEFT_PLUGIN_SOCKET` and
`WEFT_PLUGIN_PROTOCOL_VERSION`. The fixture and providers are real separate
processes, not linked into the host. The SDK Unix server and host are native
Unix APIs; protocol messages remain available on other targets. This does not
claim a WASM or Windows process runtime.

## Messages and failures

Always copy `call.invocation` into responses and every frame, unchanged. It
contains `request_id`, `attempt`, `lease_id` and `instance_id`. Providers do
not allocate leases, implement ACKs, or maintain a second scheduling system.

Discovery accepts an opaque cursor and `page_size` from 1 through 128. Return
at most that many targets; an empty `next_cursor` means exhaustion. Nonempty
cursors must advance. Resolve returns one provider-local stable target ID.
`display_name` is presentation data. A readable target must carry a pinned
`version`; if an upstream file changes, reject the read instead of silently
returning bytes from another version. `size` is optional. Directory targets
cannot be read as byte streams. `metadata` is bounded opaque provider data.

`context` is opaque, bounded per-call input. Providers may decode JSON for
credentials and an explicit proxy/direct route. Neither SDK nor host logs or
interprets it, inherits an implicit network route, or receives a product
database snapshot. Provider/route policy belongs to the provider and route
service. Neither control fields nor complete media should be logged here.

Read `offset` is absolute; optional `length` selects an exact range. A known
size or requested length must be satisfied exactly. Every frame has sequence
1, 2, 3, ... and the current absolute byte offset. Exactly one payload is set:

* Nonempty `data`, at most 256 KiB, advances the offset by its byte length.
* `progress`, with completed/optional total/phase, does not advance the offset.
* `complete = true`, with no data or progress, is the final application frame.

Return a clean Connect end-of-stream after the completion frame. Empty files
and zero-length reads still return a completion frame. A completion frame
without a clean Connect terminator, a clean terminator without completion,
short/excessive ranges, changed invocation, or bad sequence are failures.
Progress and completion participate in the same credit window as bytes.

Control messages and encoded frames are limited to 1 MiB, with a separate
256 KiB data bound. Both endpoints validate output. Use canonical
`ConnectError` codes for typed failures (for example unauthenticated,
permission denied, not found, failed precondition, canceled, unavailable).
Returned provider failures remain visible to the caller. A successful read is
only successful transport: it is not a durable ingest, CAS or SQL receipt.

## Exact transport lifecycle

The SDK server and `weft-plugin-host` implement the following RPC sequence;
provider implementations do not need to call these control RPCs themselves.

1. `Handshake(Hello { protocol_version: 1 }) -> Manifest`. The host requires
   the exact protocol, registered plugin ID and artifact. The SDK's random
   `instance_id` changes for each new server instance. The identity comparison
   is a registration contract, not cryptographic executable attestation.
2. `Open(Invocation)` before each discover, resolve or read. The host supplies
   its active request/attempt, the handshake's instance ID and `lease_id = 0`.
   The SDK returns a fresh nonzero process-local lease. Every business RPC
   must present this active lease and may execute it only once. There are at
   most two active leases per plugin. Opening a newer attempt revokes an
   in-flight older attempt for the same request; a duplicate/older in-flight
   attempt is rejected.
3. For reads, `Acknowledge(AcknowledgeRequest)` is a **separate unary Connect
   RPC**, carrying the complete invocation and the last consumed sequence.
   It is cumulative, can repeat the current value, cannot decrease or exceed
   the emitted sequence, and frees that many frame credits. The host sends
   it before its next `ReadStream::message` call, acknowledging the previous
   frame only after the caller had an opportunity to consume it. The SDK
   will poll at most eight unacknowledged frames from the provider. HTTP/2
   buffering cannot bypass this application window. A late ACK for an
   already retired lease is a harmless no-op; it cannot revive the lease or
   grant credit to another invocation.
4. `Cancel(Invocation)` is idempotent and retires that exact lease, canceling
   and waiting for its SDK-owned provider future/stream to drop before the
   execution slot is reused. The host sends it after completion and on errors, deadline,
   cancellation or a dropped call. If the Open reply was lost, lease zero
   revokes this request/attempt in the exact current instance. It cannot
   cancel a newer attempt. Dropping the SDK service future/stream also
   retires its lease. A retired lease cannot execute again; no growing
   tombstone catalog is required.
5. Owned process close stops new admission, cancels and waits for all host
   calls, sends `Shutdown`, waits for the process, then kills and reaps it if
   the grace period expires. The socket directory is removed afterward.
   An explicitly registered development socket is externally owned: host
   close retires its calls and drops its connection without Shutdown/kill.

After restart, a lease number can repeat but its instance UUID cannot be
mistaken for the old process's identity. SDK Open, business, ACK and Cancel
all check the instance ID. Host replacement requires closing/removing the old
handle first; its old calls and buffered results are invalidated before a new
handle is registered. There is no automatic restart/replay or protocol
downgrade. Explicit retry creates a newer host `Attempt` from the same lineage.

The supported lifecycle has one controlling host per plugin instance. The
host's `Attempt::supersede` immediately fences queued, in-flight and buffered
old results. SDK leases fence the individual transport calls. P12 remains
responsible for durable lease/attempt validation in the transaction that
publishes an ingest, including retries across host restarts. Do not create an
older `Attempt` from plugin output or interpret SDK admission as commit
authority.
