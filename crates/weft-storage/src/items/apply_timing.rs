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
//! | `projection` | Transactional projection of all changed owners, including index flushes |
//! | `order_append` | Batched visible-tail lookup and in-memory append positions |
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
//! | `shard_append_trial` | One attempted prefix, including the write callback and Loro commit |
//! | `shard_append_write` | Write callback for one attempted append prefix |
//! | `shard_append_commit` | Loro `try_commit` for one attempted append prefix, including budget rejection |
//! | `projection_items` / `projection_edges` | One batched projection for the corresponding owner kind, including indexes |
//! | `projection_properties_json` | Serialize and bound the canonical properties for a projected owner |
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
pub const PHASES: [&str; 25] = [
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
    "projection",
    "order_append",
    "shard_append_write",
    "shard_append_commit",
    "projection_items",
    "projection_edges",
    "projection_properties_json",
];

#[derive(Clone, Copy)]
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
    #[allow(dead_code)]
    ShardTrialSnapshotEncode,
    ShardSnapshotEncode,
    ShardSnapshotPersist,
    SchemaReconcile,
    TransactionBegin,
    TransactionCommit,
    TransactionRollback,
    Projection,
    OrderAppend,
    ShardAppendWrite,
    ShardAppendCommit,
    ProjectionItems,
    ProjectionEdges,
    ProjectionPropertiesJson,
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

/// Fixed coarse rebuild boundaries; a successful call emits 30 begin/end events.
/// `admission` includes validation, transaction/lifecycle/space locks and the
/// retained-reader fence. Clear phases include their actual SQL await. Replay
/// covers every shard of one kind; registry includes its final value/issue pass.
/// Save includes state conversion and notification. Commit/rollback cover the
/// actual transaction await, before cache publication, just like the apply timers.
pub const REBUILD_PHASES: [&str; 16] = [
    "admission",
    "clear_edges",
    "clear_items",
    "clear_presence",
    "clear_references",
    "clear_times",
    "clear_types",
    "clear_properties",
    "clear_definitions",
    "clear_issues",
    "replay_items",
    "replay_entries",
    "registry",
    "save",
    "commit",
    "rollback",
];

/// Fixed detail totals, emitted once per invocation on return or drop, never per
/// owner/import. Checkpoint load includes SQL/hash/snapshot import; raw read and
/// assembly includes page SQL, manifest parsing, chunk SQL and validation. Import
/// measures only raw Loro import. Project includes final index flush. Registry
/// page includes decoding; values includes batch setup and full-buffer flushes,
/// while registry_flush measures the final flush. These are inclusive wall times,
/// not CPU/exclusive shares; they overlap coarse and existing apply timers.
pub const REBUILD_DETAILS: [&str; 15] = [
    "items_shard_page",
    "items_checkpoint_load",
    "items_raw_read_assemble",
    "items_loro_import",
    "items_project",
    "entries_shard_page",
    "entries_checkpoint_load",
    "entries_raw_read_assemble",
    "entries_loro_import",
    "entries_project",
    "registry_load",
    "registry_owner_page",
    "registry_values_project",
    "registry_flush",
    "registry_issues",
];

#[derive(Clone, Copy)]
pub(super) enum RebuildPhase {
    Admission,
    ClearEdges,
    ClearItems,
    ClearPresence,
    ClearReferences,
    ClearTimes,
    ClearTypes,
    ClearProperties,
    ClearDefinitions,
    ClearIssues,
    ReplayItems,
    ReplayEntries,
    Registry,
    Save,
    Commit,
    Rollback,
}

#[derive(Clone, Copy)]
pub(super) enum RebuildDetail {
    ItemsShardPage,
    ItemsCheckpointLoad,
    ItemsRawReadAssemble,
    ItemsLoroImport,
    ItemsProject,
    EntriesShardPage,
    EntriesCheckpointLoad,
    EntriesRawReadAssemble,
    EntriesLoroImport,
    EntriesProject,
    RegistryLoad,
    RegistryOwnerPage,
    RegistryValuesProject,
    RegistryFlush,
    RegistryIssues,
}

#[derive(Clone, Copy)]
enum Outcome {
    Success,
    Error,
    Dropped,
}

impl Outcome {
    fn name(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Error => "error",
            Self::Dropped => "dropped",
        }
    }
}

/// Same captured-dispatch/drop behavior as Timer, with explicit completion.
/// The event has exactly event/phase/boundary/outcome/elapsed_ns. A successful
/// phase is not a commit receipt; earlier successes can still be rolled back.
pub(super) struct RebuildTimer {
    active: Option<Active>,
    outcome: Outcome,
}

impl RebuildTimer {
    pub(super) fn start(phase: RebuildPhase) -> Self {
        Self::start_if(true, phase)
    }

    pub(super) fn start_if(enabled: bool, phase: RebuildPhase) -> Self {
        let active = if enabled
            && tracing::event_enabled!(target: TARGET, tracing::Level::DEBUG,
            event, phase, boundary, outcome, elapsed_ns)
        {
            let active = Active {
                phase: REBUILD_PHASES[phase as usize],
                dispatch: tracing::dispatcher::get_default(Clone::clone),
                started: web_time::Instant::now(),
            };
            tracing::debug!(target: TARGET, event = "items.rebuild.phase", phase = active.phase,
                boundary = "begin", outcome = "pending", elapsed_ns = 0_u64);
            Some(active)
        } else {
            None
        };
        Self {
            active,
            outcome: Outcome::Dropped,
        }
    }

    pub(super) fn check<T, E>(&mut self, result: Result<T, E>) -> Result<T, E> {
        if result.is_err() {
            self.outcome = Outcome::Error;
        }
        result
    }

    pub(super) fn finish<T, E>(mut self, result: Result<T, E>) -> Result<T, E> {
        self.outcome = if result.is_ok() {
            Outcome::Success
        } else {
            Outcome::Error
        };
        result
    }
}

impl Drop for RebuildTimer {
    fn drop(&mut self) {
        let Some(active) = &self.active else {
            return;
        };
        let elapsed_ns = u64::try_from(active.started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        tracing::dispatcher::with_default(&active.dispatch, || {
            tracing::debug!(target: TARGET, event = "items.rebuild.phase", phase = active.phase,
                boundary = "end", outcome = self.outcome.name(), elapsed_ns);
        });
    }
}

#[derive(Clone, Copy, Default)]
struct DetailTotal {
    success: u64,
    error: u64,
    dropped: u64,
    total_ns: u64,
    max_ns: u64,
    saturated: bool,
}

pub(super) struct RebuildDetails(Option<(tracing::Dispatch, [DetailTotal; REBUILD_DETAILS.len()])>);

impl RebuildDetails {
    pub(super) fn new() -> Self {
        // No dispatch capture, allocation or clock access when disabled.
        if !tracing::event_enabled!(target: TARGET, tracing::Level::DEBUG,
            event, phase, success, error, dropped, total_ns, max_ns, saturated)
        {
            return Self(None);
        }
        Self(Some((
            tracing::dispatcher::get_default(Clone::clone),
            [DetailTotal::default(); REBUILD_DETAILS.len()],
        )))
    }

    pub(super) fn start(&mut self, phase: RebuildDetail) -> DetailTimer<'_> {
        DetailTimer {
            active: self
                .0
                .as_mut()
                .map(|(_, totals)| (&mut totals[phase as usize], web_time::Instant::now())),
            outcome: Outcome::Dropped,
        }
    }
}

impl Drop for RebuildDetails {
    fn drop(&mut self) {
        let Some((dispatch, totals)) = &self.0 else {
            return;
        };
        tracing::dispatcher::with_default(dispatch, || {
            for (phase, total) in REBUILD_DETAILS.iter().zip(totals) {
                tracing::debug!(target: TARGET, event = "items.rebuild.detail", phase = *phase,
                    success = total.success, error = total.error, dropped = total.dropped,
                    total_ns = total.total_ns, max_ns = total.max_ns, saturated = total.saturated);
            }
        });
    }
}

pub(super) struct DetailTimer<'a> {
    active: Option<(&'a mut DetailTotal, web_time::Instant)>,
    outcome: Outcome,
}

impl DetailTimer<'_> {
    pub(super) fn check<T, E>(&mut self, result: Result<T, E>) -> Result<T, E> {
        if result.is_err() {
            self.outcome = Outcome::Error;
        }
        result
    }

    pub(super) fn finish<T, E>(mut self, result: Result<T, E>) -> Result<T, E> {
        self.outcome = if result.is_ok() {
            Outcome::Success
        } else {
            Outcome::Error
        };
        result
    }
}

impl Drop for DetailTimer<'_> {
    fn drop(&mut self) {
        let Some((total, started)) = &mut self.active else {
            return;
        };
        let elapsed_ns = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        let count = match self.outcome {
            Outcome::Success => &mut total.success,
            Outcome::Error => &mut total.error,
            Outcome::Dropped => &mut total.dropped,
        };
        *count = count.saturating_add(1);
        let count_saturated = *count == u64::MAX;
        total.total_ns = total.total_ns.saturating_add(elapsed_ns);
        total.max_ns = total.max_ns.max(elapsed_ns);
        total.saturated |= count_saturated || total.total_ns == u64::MAX;
    }
}

#[cfg(test)]
mod rebuild_contract_tests {
    use super::*;
    use std::sync::{Arc, Mutex};
    use tracing::{
        Event, Metadata, Subscriber,
        field::{Field, Visit},
        span,
    };

    #[derive(Default)]
    struct Counts {
        // begin, success, error, dropped for each fixed coarse phase.
        markers: [[u64; 4]; REBUILD_PHASES.len()],
        details: u64,
        detail_dropped: u64,
    }

    #[derive(Clone, Default)]
    struct Capture {
        enabled: bool,
        counts: Arc<Mutex<Counts>>,
    }

    #[derive(Default)]
    struct Labels {
        phase: Option<usize>,
        outcome: Option<usize>,
        boundary: Option<bool>,
        detail: bool,
        dropped: u64,
    }
    impl Visit for Labels {
        fn record_str(&mut self, field: &Field, value: &str) {
            match field.name() {
                "phase" => self.phase = REBUILD_PHASES.iter().position(|p| *p == value),
                "outcome" => {
                    self.outcome = ["pending", "success", "error", "dropped"]
                        .iter()
                        .position(|o| *o == value)
                }
                "boundary" => {
                    self.boundary = match value {
                        "begin" => Some(true),
                        "end" => Some(false),
                        _ => None,
                    }
                }
                "event" => self.detail = value == "items.rebuild.detail",
                _ => {}
            }
        }
        fn record_u64(&mut self, field: &Field, value: u64) {
            if field.name() == "dropped" {
                self.dropped = value;
            }
        }
        fn record_debug(&mut self, _: &Field, _: &dyn std::fmt::Debug) {}
    }
    impl Subscriber for Capture {
        fn enabled(&self, m: &Metadata<'_>) -> bool {
            self.enabled && m.target() == TARGET
        }
        fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
            span::Id::from_u64(1)
        }
        fn record(&self, _: &span::Id, _: &span::Record<'_>) {}
        fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}
        fn enter(&self, _: &span::Id) {}
        fn exit(&self, _: &span::Id) {}
        fn event(&self, event: &Event<'_>) {
            let mut labels = Labels::default();
            event.record(&mut labels);
            let mut counts = self.counts.lock().unwrap();
            if labels.detail {
                counts.details += 1;
                counts.detail_dropped += labels.dropped;
            }
            if let (Some(phase), Some(outcome)) = (labels.phase, labels.outcome) {
                assert_eq!(labels.boundary, Some(outcome == 0));
                counts.markers[phase][outcome] += 1;
            }
        }
    }

    #[test]
    fn fixed_rebuild_boundaries_distinguish_success_error_and_drop() {
        let capture = Capture {
            enabled: true,
            ..Capture::default()
        };
        let phases = [
            RebuildPhase::Admission,
            RebuildPhase::ClearEdges,
            RebuildPhase::ClearItems,
            RebuildPhase::ClearPresence,
            RebuildPhase::ClearReferences,
            RebuildPhase::ClearTimes,
            RebuildPhase::ClearTypes,
            RebuildPhase::ClearProperties,
            RebuildPhase::ClearDefinitions,
            RebuildPhase::ClearIssues,
            RebuildPhase::ReplayItems,
            RebuildPhase::ReplayEntries,
            RebuildPhase::Registry,
            RebuildPhase::Save,
            RebuildPhase::Commit,
            RebuildPhase::Rollback,
        ];
        tracing::subscriber::with_default(capture.clone(), || {
            for phase in phases {
                RebuildTimer::start(phase).finish(Ok::<_, ()>(())).unwrap();
            }
            assert!(
                RebuildTimer::start(RebuildPhase::Admission)
                    .finish(Err::<(), _>(()))
                    .is_err()
            );
            let mut timer = RebuildTimer::start(RebuildPhase::ClearItems);
            assert!(timer.check(Err::<(), _>(())).is_err());
            drop(timer);
        });
        let dropped = tracing::subscriber::with_default(capture.clone(), || {
            RebuildTimer::start(RebuildPhase::ClearEdges)
        });
        drop(dropped); // Completion still uses the dispatch captured at begin.
        let counts = capture.counts.lock().unwrap();
        for (i, events) in counts.markers.iter().enumerate() {
            assert_eq!(
                *events,
                match i {
                    0 | 2 => [2, 1, 1, 0],
                    1 => [2, 1, 0, 1],
                    _ => [1, 1, 0, 0],
                }
            );
        }
    }

    #[test]
    fn details_aggregate_without_emitting_per_import() {
        let capture = Capture {
            enabled: true,
            ..Capture::default()
        };
        let mut details = tracing::subscriber::with_default(capture.clone(), RebuildDetails::new);
        for _ in 0..1000 {
            details
                .start(RebuildDetail::ItemsLoroImport)
                .finish(Ok::<_, ()>(()))
                .unwrap();
        }
        assert!(
            details
                .start(RebuildDetail::ItemsLoroImport)
                .finish(Err::<(), _>(()))
                .is_err()
        );
        drop(details.start(RebuildDetail::ItemsLoroImport));
        let total = details.0.as_ref().unwrap().1[RebuildDetail::ItemsLoroImport as usize];
        assert_eq!((total.success, total.error, total.dropped), (1000, 1, 1));
        assert!(total.total_ns >= total.max_ns);
        assert_eq!(capture.counts.lock().unwrap().details, 0);
        drop(details);
        assert_eq!(
            capture.counts.lock().unwrap().details,
            REBUILD_DETAILS.len() as u64
        );
    }

    #[test]
    fn dropping_a_pending_future_records_drop_outside_poll_dispatch() {
        use std::{
            future::{Future, pending},
            task::{Context, Waker},
        };
        let capture = Capture {
            enabled: true,
            ..Capture::default()
        };
        let mut future = Box::pin(async {
            let mut details = RebuildDetails::new();
            let _phase = RebuildTimer::start(RebuildPhase::ReplayItems);
            let _detail = details.start(RebuildDetail::ItemsLoroImport);
            pending::<()>().await;
        });
        tracing::subscriber::with_default(capture.clone(), || {
            assert!(
                future
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
        });
        drop(future);
        let counts = capture.counts.lock().unwrap();
        assert_eq!(
            counts.markers[RebuildPhase::ReplayItems as usize],
            [1, 0, 0, 1]
        );
        assert_eq!(counts.details, REBUILD_DETAILS.len() as u64);
        assert_eq!(counts.detail_dropped, 1);
    }

    #[test]
    fn disabled_rebuild_has_no_active_clock_or_dispatch_state() {
        tracing::subscriber::with_default(Capture::default(), || {
            assert!(Timer::start(Phase::Apply).0.is_none());
            assert!(
                RebuildTimer::start(RebuildPhase::Admission)
                    .active
                    .is_none()
            );
            let mut details = RebuildDetails::new();
            assert!(details.0.is_none());
            assert!(
                details
                    .start(RebuildDetail::ItemsLoroImport)
                    .active
                    .is_none()
            );
        });
        tracing::subscriber::with_default(
            Capture {
                enabled: true,
                ..Capture::default()
            },
            || {
                assert!(
                    RebuildTimer::start_if(false, RebuildPhase::Commit)
                        .active
                        .is_none()
                );
            },
        );
    }
}
