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
async fn discover_stream(&self, call: Call, request: DiscoverRequest)
    -> Result<DiscoveryStream, ConnectError>;
// Optional; defaults to Unimplemented. Requires the explicit action capability.
async fn action(&self, call: Call, request: ActionRequest)
    -> Result<ActionResponse, ConnectError>;
async fn read(&self, call: Call, request: ReadRequest)
    -> Result<PluginStream, ConnectError>;
// Optional for providers that retain resources after Describe.
async fn release(&self, call: Call, request: ReleaseRequest)
    -> Result<(), ConnectError>;
// Optional when the provider owns no additional asynchronous resources.
async fn finish_call(&self, call: Call) -> Result<(), ConnectError>;
```

`PluginStream` is `connectrpc::ServiceStream<ReadFrame>`, a boxed `Send` stream
of `Result<ReadFrame, ConnectError>`. It should produce bytes lazily. Do not
block Tokio threads or launch detached work. Any provider-owned work must stop
when `call.cancelled` fires or the operation/stream is dropped. The SDK also
selects cancellation around provider futures and every stream poll.

The exact hook signature is
`fn finish_call(&self, call: Call) -> impl Future<Output = Result<(), ConnectError>> + Send`.
It defaults to `Ok(())` for providers with no additional asynchronous cleanup.
For each lease that begins a business method, the SDK drops the provider
future and any returned stream, then calls this hook **exactly once** in an
SDK-owned task. This includes success, business error, cancellation, observer
loss, an unpolled returned stream, and server close. A begun but unpolled
provider future also gets the hook; an Open reservation that never begins a
business method does not. `Call.progress` shares the same invocation and finalizer;
only the original business call owns cancellation.

Use the full `(instance_id, request_id, attempt, lease_id)` to identify owned
resources. Register child/worker ownership before yielding, let cancellation
or Drop request stop, and retain join handles for `finish_call`. The hook must
wait for child kill/wait, pipe/file worker joins and per-call scratch cleanup;
it must not cancel its own cleanup when `call.cancelled` is set. Normal
cancellation and a business error are not themselves cleanup failures.
Independently owned, bounded immutable output caches may outlive a call.
Dropping an RPC waiting for the hook does not drop the SDK-owned cleanup.

Set `Manifest.protocol_version` to `PROTOCOL_VERSION`, a stable `plugin_id`, an
immutable artifact/build identifier, and the implemented capabilities from
`discover`, `read`, `action`. Unsupported methods can return
`ConnectError::unimplemented`. `Server::new` fills `Manifest.instance_id` with
a random UUID; providers should leave that field at its default.

The handshake requires protocol version 4 on both peers. Use `connect(socket)`
for a protocol-only Unix client. Each discovery batch carries the canonical
entry, an ordered page of children, a continuation cursor and a sequence.
A describe-only request or single file produces one final entry with empty
children. The next request can resume from the last committed cursor.
Providers may lower the host's per-provider ingest job limit through
`Manifest.max_concurrent_jobs`.

Each directory page can report `confirmed_skips`. Providers with evidence set
`skip_counts` to positive, unique (unit, reason) counts that sum to that total.
Count each omitted record or attachment once, without IDs or source text.
Use unknown for unproven decisions. A total without groups has unknown unit
and reason. Describe and single-file results cannot report skips.

Providers that implement bounded incremental listings set
`Manifest.incremental_discovery`. An empty `IncrementalDiscovery` starts a
first run. Subsequent runs take a public opaque checkpoint or an explicit
`(after, through]` range. The listing cursor resumes pages within that same
run. The terminal page can propose a
checkpoint for the whole listing. On a flat incremental root, each page can
also supply `DiscoveryFrame.checkpoints` for its files. Each
`TargetCheckpoint` binds a file ID and provider-defined position to the opaque
checkpoint immediately before that position. Files with the same position
share a checkpoint. This lets the consumer commit a verified prefix even when
the provider enumerates files in reverse order.
Place provider-filtered public projection fields in `Target.public_metadata`.
Keep execution-only fields in `Target.metadata`.

Only a `describe_only` file entry that retains resources for a later Read may
set `Target.release_lease_id` to `call.invocation.lease_id`. Leave it zero on
all other entries and listing children. When the caller decides to skip Read,
it can send that unchanged file and context in a unary `ReleaseRequest`. This
uses a new file lease under the same attempt and account. The provider checks
the original Describe lease, caller scope and target before freeing the
retained resource. The SDK echoes the new invocation on success. The default
hook returns `Unimplemented`. There is no separate manifest capability.
Normal Read and per-call `finish_call` behavior are unchanged.

Use `target_permission_denied` when a provider has confirmed that the current
account cannot read a particular target. An unclassified authorization failure
uses the ordinary Connect error and remains eligible for credential recovery.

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
at most that many children per frame. Each non-final cursor must advance.
The final frame has an empty cursor and is followed by clean EOF. The entry carries its provider-local stable target ID.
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
* `progress`, with typed stage/unit/counters, does not advance the offset.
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

## Explicit actions

`Action` is a unary RPC with opaque input and output. Its wire fields are
`ActionRequest { Invocation invocation = 1; string action = 2;
bytes payload = 3; bytes context = 4; }` and
`ActionResponse { Invocation invocation = 1; bytes payload = 2; }`.
The provider implements
`fn action(&self, call: Call, request: ActionRequest) -> impl Future<Output = Result<ActionResponse, ConnectError>> + Send`.
Echo all four fields of `call.invocation`; the SDK checks the returned identity.

The action name is 1 through `MAX_ACTION_NAME_BYTES` (128) UTF-8 bytes. The
complete encoded request and response each fit the existing
`MAX_CONTROL_BYTES` (1 MiB), including identity and context. Payload and context
are neither parsed nor logged by SDK/host. Providers own the whitelist,
versioned action names and any smaller input/result limits. In particular,
provider-specific action contracts may impose smaller payload and result limits
(such as 32 KiB); that policy belongs to the provider rather than the SDK.

`Manifest.capabilities` must explicitly contain `action`. Missing capability
or the default trait method returns `Unimplemented`. The protocol package
is `weft.plugin.v1` and its required handshake version is 4.
Consumers rebuild against the same pinned SDK/proto. Action names carry their
provider contract version.

Each action uses one ordinary Open lease, one Action RPC and the existing
Cancel/finish path. The action provider future drops before the exact Call's
owned `finish_call`; slots and cleanup errors follow the same rules as other
operations. Dropped observers, timeout, supersede and close do not detach
accepted cleanup. Host control deadlines and forced kill/reap remain unchanged.

Action has no idempotency annotation, automatic retry, lease reopening or
process restart/replay. A transport, deadline or cleanup error cannot prove
that an external request was never sent. A successful cleanup also does not
undo an external side effect. After a durable start fence, Trove management classifies
outer errors as Unknown and retains that fence for reconciliation; it must
not resend on the strength of a newer SDK attempt. The SDK provides no
durable action deduplication or exactly-once receipt.

## Exact transport lifecycle

The SDK server and `weft-plugin-host` implement the following RPC sequence;
provider implementations do not need to call these control RPCs themselves.

1. `Handshake(Hello { protocol_version: 4 }) -> Manifest`. The host requires
   the exact protocol, registered plugin ID and artifact. The SDK's random
   `instance_id` changes for each new server instance. The identity comparison
   is a registration contract, not cryptographic executable attestation.
2. `Open(Invocation)` before each discovery, action, read or release. The host supplies
   its active request/attempt, the handshake's instance ID and `lease_id = 0`.
   The optional `Invocation.account_ref` carries the host-selected public
   account UUID. The SDK validates its lowercase hyphenated nonnil form and
   binds it to the lease. Providers read `Call::account_ref() -> Option<&str>`;
   an absent reference identifies anonymous work.
   The SDK returns a fresh nonzero process-local lease. Every business RPC
   must present this active lease and may execute it only once. There are at
   most `WEFT_PLUGIN_SLOTS` active leases in each of two separate process-wide
   pools. One serves file descriptions, reads, releases and actions. The other serves
   directory listings. The host sets this value on spawn. An independently
   started development server defaults to four slots per pool and accepts
   1 through 128. Opening a newer attempt revokes an
   in-flight older attempt for the same request and waits for its finish hook;
   a duplicate/older in-flight attempt is rejected without cancelling a newer
   call. If the same request is already finishing, that refusal waits for its
   cleanup too. A finalizing lease still occupies its slot.
3. `ObserveProgress(Invocation)` attaches once to that same Active lease,
   without another Open, started bit, slot or task owner. Its first frame echoes
   the exact invocation with sequence zero, no payload and `finished = false`.
   The host waits for this binding before sending the original business RPC.
   Counter frames have increasing, possibly coalesced sequences. The terminal
   frame has `finished = true`, a higher sequence and no payload; clean EOF must
   follow. This terminal proves Active.finished, never business success.
4. For reads and discovery, `Acknowledge(AcknowledgeRequest)` is a **separate unary Connect
   RPC**, carrying the complete invocation and the last consumed sequence.
   It is cumulative, can repeat the current value, cannot decrease or exceed
   the emitted sequence, and frees that many frame credits. The host sends
   it before requesting the next frame, acknowledging the previous
   frame only after the caller had an opportunity to consume it. The SDK
   allows one outstanding discovery batch or eight unacknowledged read frames. HTTP/2
   buffering cannot bypass this application window. A late ACK for an
   already retired lease is a harmless no-op; it cannot revive the lease or
   grant credit to another invocation.

   Providers can override `Plugin::read_with_credit` to receive a read-only
   `ReadCredit` for the current lease. The default calls `Plugin::read`.
   `consumed()` starts at zero and reports the highest frame sequence
   acknowledged by the host. `wait_after(sequence)` returns a strictly higher
   cumulative ACK, even if it arrived before the wait began. Canceling the
   call interrupts the wait with `Canceled`. The SDK still limits each Read
   to eight unacknowledged frames.
5. `Cancel(Invocation)` is idempotent and retires that exact lease, canceling
   and waiting for its provider future/stream to drop **and its finish hook to
   succeed** before acknowledging cleanup. The host sends it after completion and on errors, deadline,
   cancellation or a dropped call. If the Open reply was lost, lease zero
   revokes this request/attempt in the exact current instance. It cannot
   cancel a newer attempt. Dropping the SDK service future/stream also
   starts the same owned cleanup. Concurrent/repeated Cancel waits for that
   cleanup. An ordinary business response or a completion frame alone is not
   a cleanup acknowledgement. A retired lease cannot execute again; no growing
   tombstone catalog is required.
6. Owned process close stops new admission, cancels and waits for all host
   calls, sends `Shutdown`, waits for the process, then kills and reaps it if
   the grace period expires. The socket directory is removed afterward.
   An explicitly registered development socket is externally owned: host
   close retires its calls and drops its connection without Shutdown/kill.

The SDK retains the **first cleanup failure for the server's lifetime** before
removing the failed lease. It rejects new Open/business calls and returns that
same typed error to subsequent Cancel, including a late Cancel with no active
entry. Hook panics during construction or polling become `Internal`, without
exposing the panic payload. A provider business error does not poison cleanup.
There is no per-ID completed-result history; successful retired leases need no
retained entry. This service-wide failure policy also applies to other calls'
later cleanup acknowledgements.

`Shutdown` stops admission and waits for accepted cleanup. `serve` keeps the
existing two-second connection grace/abort bound, then joins all accepted
call cleanup before returning. A cleanup failure is retained as a
`ConnectError` source inside its returned `io::Error`. The SDK adds no cleanup
timeout and does not turn a transport abort into success. Keep the Tokio
runtime alive while draining. The host's existing control timeout and forced
process kill/reap remain independent; forced process exit or runtime teardown
cannot prove that a provider's tools and scratch finished SDK cleanup.

After restart, a lease number can repeat but its instance UUID cannot be
mistaken for the old process's identity. SDK Open, business, ACK and Cancel
all check the instance ID. Host replacement requires closing/removing the old
handle first; its old calls and buffered results are invalidated before a new
handle is registered. There is no automatic restart/replay or protocol
downgrade. Explicit retry creates a newer host `Attempt` from the same lineage.

The supported lifecycle has one controlling host per plugin instance. The
host's `Attempt::supersede` immediately fences queued, in-flight and buffered
old results. SDK leases fence the individual transport calls. Durable ingest remains
responsible for durable lease/attempt validation in the transaction that
publishes an ingest, including retries across host restarts. Do not create an
older `Attempt` from plugin output or interpret SDK admission as commit
authority.

## Cleanup contracts

`tests/call_drain.rs` runs a real SDK plugin over UDS with a direct shell/cat
child, stdin/stdout/stderr pipes and per-call temporary files. It checks actual
wait/reap, pipe EOF and scratch removal before a successful Cancel; it also
covers repeated Cancel/Open, dropped observers, sticky unlink errors and hook
panics, business errors, and close beyond the transport grace period. A direct
service contract checks a returned stream dropped without polling, including
Drop outside the Tokio thread; `src/runtime_contract.rs` covers begin without
polling the provider future. These are SDK lifecycle contracts, not FFmpeg,
remote host, process-tree or product acceptance.

The source-only call-drain handoff has not run these contracts. Its dev-dependency
and lockfile changes are supplied separately in the handoff `wiring.patch`.
After applying that patch in the integration checkout, the queued checks are:

```sh
CARGO_INCREMENTAL=0 cargo test -p weft-plugin-sdk --locked -j 2
CARGO_INCREMENTAL=0 cargo clippy -p weft-plugin-sdk --all-targets --locked -j 2 -- -D warnings
```

Use the integration owner's existing shared target and pinned fork checkouts.
Existing host/process contracts remain a separate integration check; this
source-only handoff does not rebuild their independent fixture workspace.

## Same-call progress

Clone `call.progress` into existing owned work. `begin(ProgressPhase,
ProgressUnit, Option<u64>, ProgressTotalKind)` atomically reports a new Running
stage and returns its `stage_instance`. `report(Progress)` validates and replaces
one latest value synchronously, without IO, callbacks or observer backpressure.
`latest()` returns that bounded value. `ProgressReporter::new(Invocation)` exists
for direct contracts; production providers use the reporter created by Open.
The server rejects reporting after the original finish barrier.

Each invocation has at most 256 monotonically increasing stage instances.
Changing phase, unit or denominator requires a new stage; counters within a
stage cannot regress. Unknown totals require `None`; Exact and Estimated totals
require a value. Neither can be exceeded: withdraw an exceeded estimate using a
new Unknown stage. Units are None, Bytes, Items and MediaMicroseconds. None is
status-only with zero completed and no total. Finished/Reused describe only
that stage, and never promise a successful child exit, publication or outer close.
The phase enum covers queue, discovery, resolution, probe, source download,
remux, transcode, transfer, verify, seal, publish and cleanup.

The one Observe reader receives at most four frames per second after binding,
with a 4 KiB encoded-frame limit and one coalescing latest value per lease.
The terminal frame follows the same rate bound. It can outlive slot retirement
but cannot extend the host's original absolute deadline. Dropping this reader
has no cancellation side effect. Cancel/finish_call runs before the host drains
Observe; waiting for Observe EOF first would wait on its own cleanup trigger.

`ReadFrame.progress` uses the same payload and validator; it preserves the
continuous Read sequence, absolute offset, data bound and eight-frame credit.
A stage chooses either the reporter or Read frames, never both. Read progress
is limited to four reports per second; excessive provider output is rejected,
not buffered. Prefer the reporter for frequent counters so intermediate values
can coalesce without occupying the byte credit window.

`tests/progress_limits.rs`, the progress cases in `tests/call_drain.rs`, and the
separate protocol fixture cover typed limits, pre-response observations, real
UDS/child cleanup, stale reports and malformed wire. These source changes still
require centralized generation, compilation and execution; source inspection
is not a runtime result.
