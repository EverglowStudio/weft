# Account-private replication

The optional `weft.account_private.v1.AccountPrivateService` provides `PrivatePage`,
`PrivateReceive` and `PrivateAck` on the existing host transport. The declarations
are in `proto/weft/v1/account_private.proto`. Each method has a 6 MiB message limit.

## Host composition

Provision the [private schema](TRANSACTIONS.md) during host initialization.
Register the service with the host's transport authorizer and attach its bounded
sync participant to the Owner once.

```rust,ignore
PrivateSyncExtension::attach(&owner)?;
let router = PrivateService::register(owner, authorizer, router);
```

Every private call requires both transport authorization and a durable account
grant. The service rejects remote/proxy routing headers. Hosts use their existing
listener, database pool and Owner. A core-only router has no private methods.

## Client and Pair configuration

`src/service/client.rs` declares:

```rust,ignore
PrivateClient::connect(&Client, PrivatePairBinding) -> Result<PrivateClient, ConnectError>
PrivateClient::page(Option<PrivateCursor>, usize) -> Result<PrivatePage, ConnectError>
PrivateClient::receive(PrivatePage) -> Result<PrivateReceiveReceipt, ConnectError>
PrivateClient::acknowledge(Vec<PrivateAck>) -> Result<Vec<AckOutcome>, ConnectError>
```

All methods are async. `connect` calls the original PeerService Identify
using `binding.pair_space` before constructing a private request. It checks the
actual node against `expected_remote_node`, using the existing route attempt
timeout. A generic Item-only UDS endpoint without PeerService is not a remote
Identify endpoint. Trusted local clients can use the generated account-private methods with
the host's UDS gate and an explicit durable grant.

The private capability is a sensitive header on a copied Connect configuration.
The original Client, its transport, bearer, and cancellation lifetime are reused;
the original default headers never acquire this capability.

`PrivatePairBinding` is re-exported from `weft_account_private`; its
authoritative declaration is in this crate’s `src/storage/types.rs`.
`binding_id` is a stable local UUID. `pair_space` and `pairing_id` name either
an existing, enabled Library Pair (`private_pair_put_in` / `private_pair_put`)
or a host-verified fixed route peer intentionally absent from `weft_pairing`
(`private_pair_put_trusted_route_in` / `private_pair_put_trusted_route` with
`TrustedFixedRoute`). The private account `scope` is separate. Storage verifies
the original Pair inside `private_pair_put_in`, and verifies the host-supplied
`TrustedFixedRoute` inside `private_pair_put_trusted_route_in`, preserving the
immutable route trust mode per `binding_id`. The expected remote node and
immutable account binding must match the accepted grant's audience and scope.

`src/service/transaction.rs` provides trusted local asynchronous functions:

```rust,ignore
private_issue_grant(&Owner, PrivateGrantRequest) -> Result<IssuedPrivateGrant, ConnectError>
private_pair_put(&Owner, PrivatePairBinding) -> Result<u64, ConnectError>
private_pair_put_trusted_route(&Owner, PrivatePairBinding, TrustedFixedRoute) -> Result<u64, ConnectError>
private_revoke_grant(&Owner, String) -> Result<(), ConnectError>
private_progress(&Owner, PrivateKey) -> Result<Vec<PrivateProgress>, ConnectError>
```

They are not Item RPCs. Applications that must atomically update account metadata
use storage's free transaction functions on the same platform connection. Acquire
the file lifecycle fence before management metadata and private scope locks. After
a changed transaction commits, call the async
`Owner::notify_storage_changed(&self) -> Result<(), ConnectError>` in
`src/service.rs`. A Weak Owner reference is sufficient; notification uses the
existing actor and is not a durable acknowledgement.

## Replication and close contracts

For a receiver authorized to pull a specific account, the local admin uses
`private_pull_accept_in` in the account's Bootstrap transaction. The host uses
`private_pull_once` on its authenticated source Client. See the
[receiver transaction and entry receipt contract](TRANSACTIONS.md#receiver-initiated-account-pulls).

`src/service/sync.rs` adds one bounded private transfer per existing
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

`tests/replication.rs` contains real authenticated HTTP/Connect and
SQLite Pair contract sources for default denial, scope/resource binding, audience
rejection, committed receipt loss, replay after Owner reopen, persistent denial
and explicit renewal, another scope and Library continuing, close during a held
receipt, and Deleted bootstrap followed by explicit Restore. It shares the bounded
HTTP fault fixture from `weft-core/tests/support/organization_http.rs`. These sources are not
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
