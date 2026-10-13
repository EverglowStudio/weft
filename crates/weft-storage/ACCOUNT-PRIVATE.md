# Account-private transaction API

Actual public types are in `src/account_private/types.rs`, re-exported from
`weft_storage::account_private`. All IDs and epochs use canonical UUID strings;
node identities, provider IDs and remote IDs remain strings. Resource names are
exact names, initially `credentials`. `trove` / `accounts` is a valid ItemSpaceKey.
Payload is canonical object JSON, at most 64 KiB, with sorted object keys and
preserved array order. Secret-bearing types never implement Debug.

All methods below are implemented methods on the existing `Store`, take
`&sea_orm::DatabaseTransaction` as `tx`, and return `PrivateResult<T>`. The caller
must take `lock_file_lifecycle(tx)` immediately after BEGIN, before Management
metadata locks. Methods neither commit nor wake subscribers. After a successful
COMMIT, call the existing owner wake mechanism when `changed` is true. A returned
receipt must not be transmitted before COMMIT.

The same names are also public free functions in `account_private`, with no
`self` argument. They share the implementation; no extra owner, handle or pool
is required. Free `private_read_in`, `private_metadata_in`, and
`private_check_schema_in` take `&impl ConnectionTrait`, so an already offline
connection can validate product references without opening another transaction.
Active product writes still use the fenced outer transaction. Offline readers
must retain their existing offline exclusion. Metadata contains key, immutable
binding, revision, phase and publication, and does not select payload columns.
Schema validation selects zero rows.

```rust,ignore
private_ensure_scope_in(&self, tx, scope: &AccountPrivateScope,
    binding: &AccountBinding, initialization: ScopeInitialization) -> Result<()>;
private_read_in(&self, tx, key: &PrivateKey) -> Result<LocalPrivateView>;
private_metadata_in(&self, tx, key: &PrivateKey) -> Result<PrivateMetadata>;
private_write_in(&self, tx, write: &PrivateWrite) -> Result<PrivateWriteReceipt>;
private_merge_in(&self, tx, state: &PrivateState) -> Result<PrivateWriteReceipt>;
private_issue_grant_in(&self, tx, request: &PrivateGrantRequest) -> Result<IssuedPrivateGrant>;
private_authenticate_in(&self, tx, authorization: &PrivateAuthorization) -> Result<PrivatePrincipal>;
private_revoke_grant_in(&self, tx, grant_id: &str) -> Result<()>;
private_page_in(&self, tx, principal: &PrivatePrincipal,
    after: Option<&PrivateCursor>, limit: usize) -> Result<PrivatePage>;
private_receive_in(&self, tx, principal: &PrivatePrincipal,
    page: &PrivatePage) -> Result<PrivateReceiveReceipt>;
private_ack_in(&self, tx, principal: &PrivatePrincipal,
    acknowledgements: &[PrivateAck]) -> Result<Vec<AckOutcome>>;
private_pair_put_in(&self, tx, binding: &PrivatePairBinding) -> Result<u64>;
private_pair_list_in(&self, tx, after: Option<&str>, limit: usize) -> Result<Vec<PrivatePairBinding>>;
private_pull_in(&self, tx, binding: &PrivatePairBinding,
    page: &PrivatePage) -> Result<PrivateReceiveReceipt>;
private_push_page_in(&self, tx, binding: &PrivatePairBinding,
    after: Option<&PrivateCursor>, limit: usize) -> Result<PrivatePage>;
private_push_ack_in(&self, tx, binding: &PrivatePairBinding,
    receipt: &PrivateReceiveReceipt) -> Result<Vec<AckOutcome>>;
private_pair_checkpoint_in(&self, tx, binding: &PrivatePairBinding) -> Result<Option<PrivateCursor>>;
private_pair_denied_in(&self, tx, binding: &PrivatePairBinding) -> Result<()>;
private_progress_in(&self, tx, key: &PrivateKey) -> Result<Vec<PrivateProgress>>;
```

Read `types.rs` for exact fields, serde tags, and capacities. A bootstrap
scope rejects local writes until a persisted complete initial pull. Re-ensuring
an existing bootstrap scope with `Original` cannot bypass initialization.
`PrivatePrincipal` has private fields, no public constructor and no Deserialize;
RPC scope carries no claimed node identity. Authentication derives peer and scope
from the stored grant and checks its audience against this Store's identity.
Authorized operations recheck the current grant revision. Pair operations recheck
the persisted binding revision and use the pinned actual remote node.

`PrivatePairBinding.pair_space` and `pairing_id` address the original Library
Pair, independently of the private account scope. `binding_id` is a stable local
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
Store schema is version 7, with no compatibility migration.
The direct `subtle = 2` dependency reuses the existing locked 2.6.1 package; the
workspace lockfile must be updated by the integration owner outside this scope.

This source has only been parsed/formatted with installed rustfmt. Cargo,
database, transport and product validation are performed centrally, not asserted
by this API document.

Contract source is `tests/account_private.rs` with its existing-Store fixture in
`tests/account_private_support/mod.rs`. It covers SQLite atomic rollback/reopen,
canonical no-op and command replay, CAS, binding rejection, causal merge laws,
same-content multi-values, explicit resolve/restore, concurrent delete barriers,
bootstrap and checkpoint persistence, lost/stale ACK, pending-only push, durable
denial/revision recovery, grant revocation, capacity rollback and writer reuse.
The shared independent-pool fence/CAS/publication/revocation contract has both
SQLite and explicitly ignored PostgreSQL entries. The PG entry requires a fresh
isolated `WEFT_TEST_DATABASE_URL`; it does not silently skip a missing fixture.
Central targeted entry is `cargo test -p weft-storage --test account_private`;
the PG contract additionally needs `--features postgres` and the named ignored
test. These are integration suggestions, not commands run by this worker.
