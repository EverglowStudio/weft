# Account-private Item transport

The existing `weft.items.v1.ItemService` owns `PrivatePage`, `PrivateReceive`, and
`PrivateAck`. Their declarations are in `proto/weft/v1/items.proto`; the original
`rpc::Handler` implements them in `src/items.rs`. These calls do not write Item
organization records, document bodies, or CAS objects.

## Host composition

`src/rpc.rs` declares the explicit policy variant:

```rust,ignore
Handler::AccountPrivateOwner {
    owner: Arc<weft_core::service::Owner>,
    allow_proxy: bool,
    authorizer: weft_core::account_private::Authorizer,
}
```

`src/account_private.rs` defines `Authorizer` as
`Arc<dyn Fn(&connectrpc::RequestContext) -> Result<(), ConnectError> + Send + Sync>`.
The host supplies its already-loaded transport gate. Every private request also
needs a durable account capability; a successful Library bearer check does not
grant account access. `Handler::Owner` and `Handler::Client` deny private calls.
Private methods always reject remote/proxy routing headers, regardless of
`allow_proxy`. On UDS the host may explicitly authorize the local transport, but
that still does not bypass the durable grant or expose local grant administration.

The router gives only these three methods the bounded private message allowance.
There is no additional service, listener, task, database pool, or Owner.

## Client and Pair configuration

`src/account_private/client.rs` declares:

```rust,ignore
Client::account_private(PrivatePairBinding) -> Result<PrivateClient, ConnectError>
PrivateClient::page(Option<PrivateCursor>, usize) -> Result<PrivatePage, ConnectError>
PrivateClient::receive(PrivatePage) -> Result<PrivateReceiveReceipt, ConnectError>
PrivateClient::acknowledge(Vec<PrivateAck>) -> Result<Vec<AckOutcome>, ConnectError>
```

All methods are async. `account_private` calls the original PeerService Identify
using `binding.pair_space` before constructing a private request. It checks the
actual node against `expected_remote_node`, using the existing route attempt
timeout. A generic Item-only UDS endpoint without PeerService is not a remote
Identify endpoint. Trusted local clients can use the generated Item methods with
the host's UDS gate and an explicit durable grant.

The private capability is a sensitive header on a copied Connect configuration.
The original Client, its transport, bearer, and cancellation lifetime are reused;
the original default headers never acquire this capability.

`PrivatePairBinding` is re-exported from `weft_storage::account_private`; its
authoritative declaration is in that crate's `src/account_private/types.rs`.
`binding_id` is a stable local UUID. `pair_space` and `pairing_id` name an existing,
enabled Library Pair; the private account `scope` is separate. Storage verifies
the original Pair inside `private_pair_put_in`, so management callers do not need
a separate pretransaction Core validation API. The expected remote node and
immutable account binding must match the accepted grant's audience and scope.

`src/account_private/transaction.rs` adds trusted local async Owner methods:

```rust,ignore
Owner::private_issue_grant(PrivateGrantRequest) -> Result<IssuedPrivateGrant, ConnectError>
Owner::private_pair_put(PrivatePairBinding) -> Result<u64, ConnectError>
Owner::private_revoke_grant(String) -> Result<(), ConnectError>
Owner::private_progress(PrivateKey) -> Result<Vec<PrivateProgress>, ConnectError>
```

They are not Item RPCs. Applications that must atomically update account metadata
use storage's free transaction functions on the same platform connection. Acquire
the file lifecycle fence before management metadata and private scope locks. After
a changed transaction commits, call the async
`Owner::notify_storage_changed(&self) -> Result<(), ConnectError>` in
`src/service.rs`. A Weak Owner reference is sufficient; notification uses the
existing actor and is not a durable acknowledgement.

## Replication and close contracts

`src/account_private/sync.rs` adds one bounded private transfer per existing
organization round. Fixed Pairs verify Identify; RouteSession supplies its actual
verified lease node and selected LAN/cloud pairing ID. A NAS binding is not used
on a cloud lease. Checkpoints, pending current states, grant revisions, and denied
status stay in storage. No private payload queue or historical push cursor is
created.

Each incoming operation authenticates the grant in its short fenced transaction.
Each outgoing operation rechecks the current binding in storage. Pull commits
before remote ACK; push records ACK only after a matching committed receipt.
Pending current states may replay before the pull checkpoint, including pages
with `has_more` and `through == head`. Database epoch changes invalidate obsolete
progress. Bootstrap cannot publish credentials until its complete initial pull.
Denied scopes remain stopped across reconnect and Owner reopen; explicit local
binding revision is required to resume them. Other scopes and ordinary Library
work continue on the same Pair.

Actor work already started retains the existing commit/rollback and close
semantics. Network waits use the original Client/Pair cancellation lifetime.

## Integration verification surface

The new `tests/account_private.rs` contains real authenticated HTTP/Connect and
SQLite Pair contract sources for default denial, scope/resource binding, audience
rejection, committed receipt loss, replay after Owner reopen, persistent denial
and explicit renewal, another scope and Library continuing, close during a held
receipt, and Deleted bootstrap followed by explicit Restore. It shares the bounded
HTTP fault fixture in `tests/support/organization_http.rs`. These sources are not
a record of a successful compile or execution.

The integrating host should select the relevant existing consumers:

| Consumer | Integration concern |
| --- | --- |
| `weft-core` organization/body sync, `peer_routes`, native LAN and close contracts | Original Pair and RouteSession behavior; generated ItemService; no private header on ordinary calls. |
| `weft-file-host` and Trove NAS/Host transport | Explicit private policy on the original router; share the existing transport Authorizer. |
| `trove-management` and its host assembly | Atomic same-database configuration, trusted local administration, Weak Owner notification after commit. |
| `weft-ui`, file/cache/media/ingest/archive/writeback and mount crates | Shared Core API/dependency compilation; private sync does not require policy changes in these consumers. |
| Trove Core/FFI, Aster host/runtime/UI/FFI, demo Core/daemon/server/FFI | Existing `Handler::Owner`/`Client` composition stays default-deny; select native or Web/OPFS consumers according to the affected host. |

PostgreSQL, Web/OPFS, NAS, and device results require their own relevant
integration evidence; native contract sources do not establish those results.
