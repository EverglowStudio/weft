# Organization shards experiment (P03)

This independent Cargo workspace implements the selected P03 prototype. It does
not modify the production Item API/schema, body documents, root Cargo workspace,
or any fork. The parent ran the native cache and SQLite contracts, real PostgreSQL contracts,
and one release sample at 10k/100k/1m Items. The million run audited 1,000,000
canonical Items and 1,042,143 associations against their actual Loro state.
This is a storage prototype, not production Item, Connect, OPFS, FSKit or UI
acceptance. SQLite TEXT length in the logical projection metric counts characters;
use the separately measured database file size for actual stored bytes. One sample
does not establish tail latency, and the synthetic monolithic baseline uses
different inputs, so it is not an equivalent speedup comparison.

## Representation and contracts

- A public Item or Entry has a persistent UUID. SQL maps fixture input keys to
  those UUIDs in the same transaction as its raw Loro creation, projection and
  operation receipt. A command retry returns the original UUIDs; reusing its
  operation UUID with another digest is an error.
- Item shards contain actual canonical LoroGraph nodes. Entry shards contain two
  actual nodes per association (`EntryAnchor`, `ItemRef(child UUID)`) and an actual
  edge between them. Each shard holds at most **4096 logical records including
  tombstones**. An Entry shard can therefore contain 8192 native nodes and 4096
  native edges. These counts are reported separately and audited against raw.
- Allocation belongs to the replica that created the shard. Other replicas edit
  existing records but allocate new records in their own shards, preventing
  offline allocation from overfilling a shared shard. The creator never reuses
  tombstone capacity. A durable replica UUID plus shard UUID determines the
  writer peer; each replica/shard pair has its own writer. Database writers are
  serialized by a transactional update of the metadata row on both backends.
- Movement and reordering change one scalar JSON `placement={parent_id,position}`
  LWW register. They preserve the UUID, shard, native edge, and immutable native
  endpoints. Concurrent placement merges cannot combine a parent from one edit
  with another edit's position. A child reference is immutable.
- Native remove-wins node/edge deletion and explicit observed restoration are
  retained. SQL visibility joins the Entry with its canonical parent and child;
  all three must be alive. Restoring an Item does not restore a deleted Entry.
  Deleting a wide folder updates its entity shard rather than every child shard.
- Global adjacency is SQL; native traversal of an Entry shard is only a local
  reference graph, **not the organization graph**. Cycles, self links, parallel
  entries and multiple parents are ordinary records. No path or transitive
  closure table is materialized. Names are NFC-normalized, invalid components
  are rejected, and duplicate names are retained with distinct Entry UUIDs.
  This experiment exposes raw names/UUIDs; mounted-path name presentation belongs
  to the later product integration.
- Positions use the pinned fork's `loro_fractional_index` and SQL byte ordering,
  with Entry UUID as a deterministic tie breaker. Batch appends distribute keys
  evenly rather than extending a key for every member of the half-million-wide
  root. A same-value insertion gap explicitly rewrites at most 128 local tied
  entries, using ordinary full placement registers. An operation may touch at
  most eight shards; bigger repairs return a budget error. Position keys are
  capped at 256 bytes, making the composite PostgreSQL B-tree index bounded.
  Cursors are live keysets, not snapshots across concurrent moves.

## Atomicity, raw transport and recovery

`Store::apply` prepares isolated candidate documents. Raw Updates, full-history
snapshots, projection rows, input mappings, operation digest, fragment manifest,
dependencies, and applied receipt commit in one SQL transaction. Failure drops
all candidate documents; only committed documents enter the cache. The hook API
exists to observe a transaction before COMMIT and inject a rollback/strong stop.

`receive_manifest`, `receive_fragment`, and `receive` accept transport-independent
wire records. Fragments may arrive before a manifest. A successful fragment call
means that fragment is durable; the **operation** receipt becomes `durable=true`
only when its manifest and every listed fragment are present. Dependencies can
still be missing. `applied=true` requires all declared dependencies to be applied,
every fragment to pass hash/size checks, and Loro to report no pending causal
updates. All touched raw snapshots/projections and the applied receipt change
atomically. Readers never see a subset of a multi-shard operation.

`Store::open` runs the same bounded-page pending recovery as `recover`. A clean
reopen does not decode any document. Pending operations can require decoding their
touched shards. Missing data stays durable for a later delivery. No shallow
snapshot, history pruning, transport ACK assumption, or history GC is used.
Wire fragments accept Updates only and validate the Loro checksum before durable
insertion. A structurally valid but semantically invalid assembled operation is
reported as an error and retained for inspection; this prototype has no rejected
inbox administration or adversarial import sandbox.

## Budgets and accounting

| Resource | Limit |
| --- | --- |
| Committed native document cache | 8 documents, 64 MiB encoded snapshot weight |
| Candidate set per operation | 8 documents, 64 MiB encoded snapshots |
| One raw update or full shard snapshot | 8 MiB |
| Assembly per operation | 8 fragments, 64 MiB total raw bytes |
| Canonical command / manifest | 4 MiB / 1 MiB |
| Manifest dependencies / document heads | 512 / 64 |
| SQL query page / tie repair | 128 / 128 records |
| Fractional position / title / property JSON | 256 / 1024 / 8192 bytes |

These are admission and encoded-weight bounds, **not a total RSS bound**. Native
CRDT state, retained history, fork/copy costs, projection vectors (at most one
4096-record shard at a time), serialization/decode scratch, SQL driver buffers,
and the allocator require additional memory. Snapshots retain full history, so
an old frequently edited shard can hit the 8 MiB limit despite its fixed record
count. It returns an error; this experiment does not silently truncate history,
rebalance records or raise the limits. The separate process runner measures the
actual CPU/RSS cost of this policy. Raw staging/history storage on disk grows
with accepted operations and has no automatic retention policy.

`footprint` reports actual snapshot and raw update bytes plus logical SQL column
payload bytes. `reference_payload_bytes` is the uncompressed UUID payload of the
two reference-node identities (Entry UUID plus child UUID); compression prevents
claiming an independent additive on-disk reference cost. Snapshot bytes already
include reference nodes, their maps and native edges. Closed SQLite file bytes
include tables, indexes, free pages and database overhead. PG tests prove behavior;
the current size/performance driver measures SQLite only.

## API and layout

- `Store::{open,open_options,close,apply,apply_with_hook}`: local operations and
  lifecycle; `Command` supports creation, movement, native delete/restore.
- `Store::{item,entry_record,resolve_items,children,parents}`: bounded SQL reads.
- `Store::{receipt,export_operation,receive_manifest,receive_fragment,receive,recover}`:
  idempotence, raw wire assembly and causal recovery.
- `Store::{cache_stats,footprint,audit}`: resource accounting and complete real
  raw-versus-projection comparison, including tombstones and retained raw hashes.
- `src/{crdt,cache,mutation,projection,queries,store,sync,metrics}.rs` separate the
  corresponding implementation concerns; `entities.rs`, `schema.rs`, `types.rs`
  and `wire.rs` hold the concrete experiment schema and contracts.
- `src/main.rs`: streaming P02 ingest, cold-process probes, audit and strong-stop
  child. `src/lazy_baseline.rs`: finite native single-Graph comparator.
- `tests/contracts.rs`: the same behavior suite for SQLite and PostgreSQL, plus
  actual parent-issued SIGKILL tests on both backends before/after COMMIT.
- `run.py`: standard-library orchestration; invokes an existing binary and records
  machine-readable evidence without building or installing anything.

Batch Entry creation requires `End` order; single Entry creation accepts every
order target. Public UUIDs are generated during a transaction, not from the
fixture ordinal. CAS content groups remain unimported and no file is marked Ready.
No production body reference or Item schema4 integration is implied.

## Centralized verification commands

Run these only while holding the parent agent's build/measurement queue. The
current worktree uses relative paths to the actual pinned main-checkout Loro
fork because its nested submodule is empty. Check that checkout against the
worktree's `HEAD:loro` gitlink. On integration under `weft/experiments`, change the
two dependency paths to `../../loro/crates/loro` and
`../../loro/crates/fractional_index`; do not change the fork revision. No root
Cargo file or production crate needs editing.

```sh
cd $WORKSPACE/.worktrees/weft-p03/experiments/organization-shards
export CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR=$WORKSPACE/weft-demo/target

# Cargo.lock was resolved offline in this independent workspace.
cargo metadata --locked --offline --no-deps --format-version 1
cargo test --locked --lib --test contracts -- --test-threads=1

# Provision two EMPTY isolated PostgreSQL databases in the parent's test service.
# Set URLs through the environment; do not write credentials into reports or Git.
test -n "$P03_TEST_POSTGRES_URL"
test -n "$P03_TEST_POSTGRES_REPLICA_URL"
cargo test --locked --test contracts postgres_contracts -- --ignored --exact --test-threads=1

cargo build --locked --release --bin organization-shards

# End all other builds and formal samples before measuring.
python3 run.py \
  --binary "$CARGO_TARGET_DIR/release/organization-shards" \
  --fixtures $WORKSPACE/.artifacts/product-fixtures/library-million-rooted \
  --output $WORKSPACE/.artifacts/p03-organization-shards \
  --sizes 10000 100000 1000000 --samples 1 --lazy-sizes 10000 100000
```

The PostgreSQL test is explicitly ignored in the default command; the second
command is necessary for actual PG evidence and fails if its URLs are missing.
It does not provision a database or touch a production service. Both backends run
real two-connection visibility, rollback, digest conflict, UUID reuse, missing
fragment/manifest/dependency, reopen, cross-shard application, pagination, native
delete/restore, concurrent placement and equal-position repair assertions. The
process tests kill an owned child at a file checkpoint; they are not a close
or an in-process exception simulation. PG child credentials stay in its environment.

The runner refuses to reuse its output directory. Each seed/probe/audit mode is
a separate process. NDJSON is streamed, both complete file hashes and the fixed
P02 manifest hash are verified, and the million run requires exactly 1,000,000
canonical Items and 1,042,143 real associations. The prefix runs include only
edges whose endpoints exist. Audit decodes every shard and compares every real
record to SQL; it is deliberately outside ingest/first-page timings. Separate
processes do not imply an OS-cold page cache. One sample cannot estimate reliable
tail latency; increase `--samples` under the same fixed conditions if needed.

## Native lazy snapshot boundary

The comparator creates a real single Graph star and exports/reopens its native
snapshot. It measures file read, import and first Graph access separately. In the
pinned fork, `GraphState::decode_snapshot_fast`/`decode_value` call
`decode_records`, which uses `postcard::take_from_bytes` for all graph records and
then `rebuild` for indexes. Lazy document/container materialization is not indexed
random access inside an encoded Graph. The experiment times the boundary without
claiming that native lazy snapshots are missing or changing fork behavior.

The comparator has a different topology and fewer properties than P02, and no
SQL projection. Its timings are **not** an equivalent workload speedup ratio.
It establishes the materialization boundary and real resource cost at explicitly
chosen finite sizes. The sharded implementation is a candidate for P10/P11, not a
production integration, Connect/OPFS/PG performance result, or product UI claim.
