//! Opt-in, bounded diagnostics for the Item apply path.
//!
//! Enable DEBUG events on [`TARGET`] in the host subscriber. Each
//! `event = "items.apply.phase"` has only `phase` (one of [`PHASES`]) and
//! `elapsed_ns` (`u64`, saturating wall-clock nanoseconds). One event counts one
//! attempted invocation, including early errors or a future dropped mid-call;
//! it does not establish success, COMMIT, or remote acknowledgement. No owner,
//! command, database, SQL text, or property value is recorded. A disabled event
//! does not read the clock or capture a dispatch. Hosts aggregate fixed counters
//! and own subscriber installation, output and shutdown.
//!
//! The timers are inclusive and may overlap. Do not sum them as exclusive shares:
//! async waiting is included, and parent timers also include child event dispatch
//! and host collection overhead. These events do not provide CPU timings.
//!
//! | Phase | Boundary and included children |
//! | --- | --- |
//! | `apply` | `Store::item_mutate`, including transaction begin and finish |
//! | `apply_in_transaction` | Caller-owned transaction entry; excludes its outer COMMIT/ROLLBACK |
//! | `endpoint_read` | One mutation endpoint lookup or projection endpoint existence query |
//! | `owner_projection` | One dirty Item/Edge, including owner SQL, endpoint checks and per-owner index maintenance; excludes the projection's final index flush |
//! | `owner_read` | One canonical Item/Edge read, also used for mutation targets or dirty-node mapping |
//! | `owner_write` | One canonical Item/Edge upsert |
//! | `index_maintenance` | One owner's index preparation, DELETE and enqueue; includes full-buffer INSERTs triggered here, possibly containing earlier owners; excludes the final flush |
//! | `index_delete` | One type/property owner DELETE |
//! | `index_type_insert` | One bounded, possibly multi-owner type INSERT statement, including final flushes outside owner timers |
//! | `index_property_insert` | One bounded, possibly multi-owner property INSERT statement, including final flushes outside owner timers |
//! | `shard_append_trial` | One attempted prefix, including fork, write, commit, trial snapshot and admission |
//! | `shard_trial_snapshot_encode` | The trial snapshot export inside `shard_append_trial` |
//! | `shard_snapshot_encode` | Final `Candidate::snapshot` export and size check |
//! | `shard_snapshot_persist` | One shard upsert; excludes snapshot encoding, hashing and outer COMMIT |
//! | `schema_reconcile` | Local apply's schema reconciliation after projection |
//! | `transaction_begin` | Local apply's transaction begin and lifecycle fence |
//! | `transaction_commit` | `finish_items` COMMIT; excludes cache publication |
//! | `transaction_rollback` | `finish_items` ROLLBACK |
//!
//! Index INSERTs are batched within one shard projection. Their SQL timers cover
//! every flush, but `owner_projection` and `index_maintenance` exclude final
//! flushes after the owner loop. These two parent totals no longer have the same
//! boundary as eager per-owner INSERTs; do not compare their shares as if they did.
//!
//! Projection, index, snapshot and transaction-finish helpers are also used by
//! recovery/import/rebuild. Collect only the intended host operation, and keep
//! its scope in the report; helper counts are not necessarily local apply counts.
//! An Owner actor must run under the collecting dispatch (for example a host
//! global subscriber installed before opening it); a caller future's local
//! subscriber does not automatically propagate across an actor queue. Direct
//! Store calls can use `tracing::instrument::WithSubscriber` on their future.
//! Never hold a thread-local subscriber guard across an await.

/// The fixed DEBUG event target consumed by host aggregation layers.
pub const TARGET: &str = "weft.items.apply_timing";

/// The complete, fixed set of phase labels. Counts are invocations, not rows.
pub const PHASES: [&str; 18] = [
    "apply",
    "apply_in_transaction",
    "endpoint_read",
    "owner_projection",
    "owner_read",
    "owner_write",
    "index_maintenance",
    "index_delete",
    "index_type_insert",
    "index_property_insert",
    "shard_append_trial",
    "shard_trial_snapshot_encode",
    "shard_snapshot_encode",
    "shard_snapshot_persist",
    "schema_reconcile",
    "transaction_begin",
    "transaction_commit",
    "transaction_rollback",
];

pub(super) enum Phase {
    Apply,
    ApplyInTransaction,
    EndpointRead,
    OwnerProjection,
    OwnerRead,
    OwnerWrite,
    IndexMaintenance,
    IndexDelete,
    IndexTypeInsert,
    IndexPropertyInsert,
    ShardAppendTrial,
    ShardTrialSnapshotEncode,
    ShardSnapshotEncode,
    ShardSnapshotPersist,
    SchemaReconcile,
    TransactionBegin,
    TransactionCommit,
    TransactionRollback,
}

pub(super) struct Timer(Option<Active>);

struct Active {
    phase: &'static str,
    dispatch: tracing::Dispatch,
    started: web_time::Instant,
}

impl Timer {
    pub(super) fn start(phase: Phase) -> Self {
        if !tracing::event_enabled!(target: TARGET, tracing::Level::DEBUG, event, phase, elapsed_ns)
        {
            return Self(None);
        }
        Self(Some(Active {
            phase: PHASES[phase as usize],
            dispatch: tracing::dispatcher::get_default(Clone::clone),
            started: web_time::Instant::now(),
        }))
    }
}

impl Drop for Timer {
    fn drop(&mut self) {
        let Some(active) = &self.0 else {
            return;
        };
        let elapsed_ns = u64::try_from(active.started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        // Keep the start dispatch even if an instrumented future is dropped
        // outside its polling context. Dynamic host filters still apply.
        tracing::dispatcher::with_default(&active.dispatch, || {
            tracing::debug!(target: TARGET, event = "items.apply.phase", phase = active.phase, elapsed_ns);
        });
    }
}

macro_rules! timed {
    ($phase:ident, $operation:expr) => {{
        let _timer =
            $crate::items::apply_timing::Timer::start($crate::items::apply_timing::Phase::$phase);
        $operation
    }};
}

pub(super) use timed;
