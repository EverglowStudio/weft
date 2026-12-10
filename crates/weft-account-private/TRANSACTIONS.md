# Account-private transaction API

Actual public types are in `src/storage/types.rs`, re-exported from
`weft_account_private`. All IDs and epochs use canonical UUID strings;
node identities, provider IDs and remote IDs remain strings. Resource names are
exact names, initially `credentials`. `trove` / `accounts` is a valid ItemSpaceKey.
Payload is canonical object JSON, at most 64 KiB, with sorted object keys and
preserved array order. Secret-bearing types never implement Debug.

The public transaction functions take
`&sea_orm::DatabaseTransaction` as `tx`, and return `PrivateResult<T>`. The caller
must take `lock_file_lifecycle(tx)` immediately after BEGIN, before Management
metadata locks. Methods neither commit nor wake subscribers. After a successful
COMMIT, call the existing owner wake mechanism when `changed` is true. A returned
receipt must not be transmitted before COMMIT.

Free `private_read_in`, `private_metadata_in`, and
`validate_schema` take `&impl ConnectionTrait`, so an already offline
connection can validate product references without opening another transaction.
Active product writes still use the fenced outer transaction. Offline readers
must retain their existing offline exclusion. Metadata contains key, immutable
binding, revision, phase and publication, and does not select payload columns.
Schema validation selects zero rows.

```rust,ignore
private_ensure_scope_in(tx, scope: &AccountPrivateScope,
    binding: &AccountBinding, initialization: ScopeInitialization) -> Result<()>;
private_read_in(tx, key: &PrivateKey) -> Result<LocalPrivateView>;
private_metadata_in(tx, key: &PrivateKey) -> Result<PrivateMetadata>;
private_write_in(tx, write: &PrivateWrite) -> Result<PrivateWriteReceipt>;
private_merge_in(tx, state: &PrivateState) -> Result<PrivateWriteReceipt>;
private_issue_grant_in(tx, request: &PrivateGrantRequest) -> Result<IssuedPrivateGrant>;
private_authenticate_in(tx, authorization: &PrivateAuthorization) -> Result<PrivatePrincipal>;
private_revoke_grant_in(tx, grant_id: &str) -> Result<()>;
private_page_in(tx, principal: &PrivatePrincipal,
    after: Option<&PrivateCursor>, limit: usize) -> Result<PrivatePage>;
private_receive_in(tx, principal: &PrivatePrincipal,
    page: &PrivatePage) -> Result<PrivateReceiveReceipt>;
private_ack_in(tx, principal: &PrivatePrincipal,
    acknowledgements: &[PrivateAck]) -> Result<Vec<AckOutcome>>;
private_pair_put_in(tx, binding: &PrivatePairBinding) -> Result<u64>;
private_pair_put_trusted_route_in(tx, binding: &PrivatePairBinding,
    trusted_route: &TrustedFixedRoute) -> Result<u64>;
private_pair_list_in(tx, after: Option<&str>, limit: usize) -> Result<Vec<PrivatePairBinding>>;
private_pull_in(tx, binding: &PrivatePairBinding,
    page: &PrivatePage) -> Result<PrivateReceiveReceipt>;
private_push_page_in(tx, binding: &PrivatePairBinding,
    after: Option<&PrivateCursor>, limit: usize) -> Result<PrivatePage>;
private_push_ack_in(tx, binding: &PrivatePairBinding,
    receipt: &PrivateReceiveReceipt) -> Result<Vec<AckOutcome>>;
private_pair_checkpoint_in(tx, binding: &PrivatePairBinding) -> Result<Option<PrivateCursor>>;
private_pair_denied_in(tx, binding: &PrivatePairBinding) -> Result<()>;
private_progress_in(tx, key: &PrivateKey) -> Result<Vec<PrivateProgress>>;
```

Read `types.rs` for exact fields, serde tags, and capacities. A bootstrap
scope rejects local writes until a persisted complete initial pull. Re-ensuring
an existing bootstrap scope with `Original` cannot bypass initialization.
`PrivatePrincipal` has private fields, no public constructor and no Deserialize;
RPC scope carries no claimed node identity. Authentication derives peer and scope
from the stored grant and checks its audience against this Store's identity.
Authorized operations recheck the current grant revision. Pair operations recheck
the persisted binding revision and use the pinned actual remote node.

`PrivatePairBinding.pair_space` and `pairing_id` address either an enabled
Library Pair in `weft_pairing` (admitted via `private_pair_put_in`) or a
host-verified fixed route absent from `weft_pairing` (admitted via
`private_pair_put_trusted_route_in` with a non-deserializable
`TrustedFixedRoute`), independently of the private account scope. The binding's
route trust mode is immutable per `binding_id`. Fixed-route bindings only run
on verified `RouteSession::open_fixed_with_item_sync` sessions whose
`(pair_space, pairing_id)` is reserved on the `Owner` (never on stored-pairing
`ItemPeerSession` or `RouteSession::open_with_item_sync` sessions). `binding_id` is a stable local
UUID used as the enumeration cursor; a new binding has revision zero. Put returns
the persisted revision. List returns both enabled and disabled bindings in UUID
order. Permission denial is persisted; checkpoint, pull, push and push-ACK reject
it until a trusted local put revises the binding. Revocation disables the entire
scope/peer membership, including its inbound grants and outbound bindings.

Push pages contain only current states not confirmed by that peer. Start each
bounded round with no push cursor; successful persisted ACKs expose the next
pending row. Pull pages include every current row after the supplied position
**and** every older current row still unacknowledged by that peer. This replays an
ACK lost after the receiver committed its checkpoint. `has_more` can therefore
be true while `through == head`. ACK matches epoch, current position and digest;
an older confirmation returns Superseded. A receive receipt carries the receiving
scope's `receiver_epoch`; a changed peer epoch clears obsolete local confirmations
and checkpoints. Only a complete configured pull releases Bootstrapping.

Limits are 64 KiB canonical payload, 128 causal writers, 16 candidates/resources/
page entries, 2 MiB serialized full state, 4 MiB serialized page, 64 members/
grants per scope, 64 local pair bindings and 8192 command receipts per scope.
The serialized state bound may be reached before the candidate count when
payloads are large; Capacity never discards candidates. Receipts retain no copy
of the payload. Each value also records its last locally allocated writer/counter;
an imported, unallocated counter in the current writer stream causes a fresh
writer to be selected outside the observed vector and persisted with the write.
The host validates the current private tables and columns when opening an existing database.

Contract source is `tests/account_private.rs` with its existing-Store fixture in
`tests/account_private_support/mod.rs`. It covers SQLite atomic rollback/reopen,
canonical no-op and command replay, CAS, binding rejection, causal merge laws,
same-content multi-values, explicit resolve/restore, concurrent delete barriers,
bootstrap and checkpoint persistence, lost/stale ACK, pending-only push, durable
denial/revision recovery, grant revocation, capacity rollback and writer reuse.
The shared independent-pool fence/CAS/publication/revocation contract has both
SQLite and explicitly ignored PostgreSQL entries. The PG entry requires a fresh
isolated `WEFT_TEST_DATABASE_URL`; it does not silently skip a missing fixture.
Central targeted entry is `cargo test -p weft-account-private --test account_private`;
the PG contract additionally needs `--features postgres` and the named ignored
test.

## Receiver-initiated account pulls

```rust,ignore
private_pull_accept_in(tx, &PrivatePullBinding, &PrivatePullGrant, expected_revision)
    -> PrivateResult<u64>
private_pull_revoke_in(tx, binding_id, expected_revision) -> PrivateResult<u64>
private_pull_binding_in(tx, binding_id, expected_revision) -> PrivateResult<PrivatePullBinding>
private_pull_applied_in(tx, binding_id, expected_revision) -> PrivateResult<Vec<PrivateAck>>
private_pull_once(&Owner, &Client, binding_id, expected_revision)
    -> Result<PrivatePullResult, ConnectError>
```

The receiver administrator provisions an empty Bootstrap account and accepts its
binding in one fenced transaction. The binding names both Owner identities, the
source Identify space, the logical account and its exact resources. The admin
must obtain the issuer's actual grant request and corresponding receipt together.
The receipt carries the issuer audience. Its original request identifies the
grantee and resource scope. The issuer authenticates each Page and ACK with its
existing durable grant.

The first admission creates `weft_private_pull_binding` inside that transaction.
Regular startup validates the original private tables and checks the pull table
when present. Ordinary Library Pair restore and bidirectional private binding
enumeration read their respective original tables. Each pull is requested by ID
and revision on the host's preconfigured authenticated Client. The source's
Identify response must match the receiver's durable registration.

A new binding uses expected revision zero. Repeating the same admission at its
original revision returns the committed revision. Renewal uses the current
revision and preserves the bound identities and resources. Local revocation
erases the stored token, advances the revision and retains previously applied
state and entry receipts.

A single call fetches one page, checks the current binding and starting checkpoint,
and commits its entries, checkpoint and bootstrap transition together. Only a
complete initial pull releases Bootstrap. The source confirms entries after the
receiver commits. An interrupted call can be repeated using the durable binding.
Owner and Client close cancel remote waits. A transaction already running on the
Owner actor settles according to its ordinary commit and rollback contract.

`PrivatePullResult.applied` and `private_pull_applied_in` report the last committed
entry per admitted resource, including on an empty poll. Match each entry's
epoch, position and digest to that receiving peer's durable ACK on the issuer.
The separate `through` cursor can include later positions of unrelated resources.
A source epoch reset retires the preceding epoch's applied receipts.
