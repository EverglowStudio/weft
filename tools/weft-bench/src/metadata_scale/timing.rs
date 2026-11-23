//! Fixed-size host aggregation of Item apply attempts; no event samples are retained.

use serde_json::{Value, json};
use std::{
    fmt,
    io::{self, Write},
    sync::{Arc, Mutex},
};
use tracing::{
    Event, Level, Metadata, Subscriber,
    field::{Field, Visit},
};
use tracing_subscriber::{
    Layer, Registry,
    layer::{Context, SubscriberExt},
};
use weft_storage::items::apply_timing::{PHASES, REBUILD_DETAILS, REBUILD_PHASES, TARGET};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Summary {
    count: u64,
    total_ns: u64,
    max_ns: u64,
    saturated: bool,
}

#[derive(Clone, Default)]
pub(super) struct Collector {
    phases: Arc<Mutex<[Summary; PHASES.len()]>>,
    rebuild: Arc<Mutex<RebuildTotals>>,
}

impl Collector {
    pub(super) fn subscriber(&self) -> impl Subscriber + Send + Sync + 'static {
        Registry::default().with(self.clone())
    }

    pub(super) fn endpoint_reads(&self) -> u64 {
        let index = PHASES
            .iter()
            .position(|phase| *phase == "endpoint_read")
            .unwrap();
        self.snapshot()[index].count
    }

    fn snapshot(&self) -> [Summary; PHASES.len()] {
        *self.phases.lock().unwrap_or_else(|e| e.into_inner())
    }
}

fn matches_metadata(metadata: &Metadata<'_>) -> bool {
    metadata.is_event() && metadata.target() == TARGET && *metadata.level() == Level::DEBUG
}

impl Layer<Registry> for Collector {
    fn enabled(&self, metadata: &Metadata<'_>, _: Context<'_, Registry>) -> bool {
        // Also admit event_enabled! probes before the library starts its timer.
        matches_metadata(metadata)
    }

    fn on_event(&self, event: &Event<'_>, _: Context<'_, Registry>) {
        if !matches_metadata(event.metadata()) {
            return;
        }
        let fields = event.metadata().fields();
        if exact_fields(
            event.metadata(),
            &["event", "phase", "boundary", "outcome", "elapsed_ns"],
        ) {
            let mut fields = ProgressFields::default();
            event.record(&mut fields);
            if let Some(marker) = fields.marker() {
                let mut rebuild = self.rebuild.lock().unwrap_or_else(|e| e.into_inner());
                rebuild.record_marker(marker, &mut io::stderr().lock());
            }
            return;
        }
        if exact_fields(
            event.metadata(),
            &[
                "event",
                "phase",
                "success",
                "error",
                "dropped",
                "total_ns",
                "max_ns",
                "saturated",
            ],
        ) {
            let mut fields = DetailFields::default();
            event.record(&mut fields);
            if let Some((phase, summary)) = fields.summary() {
                self.rebuild
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .details[phase]
                    .add(summary);
            }
            return;
        }
        if fields.len() != 3
            || ["event", "phase", "elapsed_ns"]
                .iter()
                .any(|name| fields.field(name).is_none())
        {
            return;
        }
        let mut fields = Fields::default();
        event.record(&mut fields);
        let (Some(phase), Some(elapsed_ns)) = (fields.phase, fields.elapsed_ns) else {
            return;
        };
        if !fields.event || fields.invalid {
            return;
        }
        let mut phases = self.phases.lock().unwrap_or_else(|e| e.into_inner());
        let summary = &mut phases[phase];
        summary.count = summary.count.saturating_add(1);
        summary.total_ns = summary.total_ns.saturating_add(elapsed_ns);
        summary.max_ns = summary.max_ns.max(elapsed_ns);
        summary.saturated |= summary.count == u64::MAX || summary.total_ns == u64::MAX;
    }
}

#[derive(Default)]
struct Fields {
    event: bool,
    phase: Option<usize>,
    elapsed_ns: Option<u64>,
    invalid: bool,
}

impl Visit for Fields {
    fn record_str(&mut self, field: &Field, value: &str) {
        match field.name() {
            "event" if value == "items.apply.phase" => self.event = true,
            "phase" => self.phase = PHASES.iter().position(|phase| *phase == value),
            _ => self.invalid = true,
        }
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        if field.name() == "elapsed_ns" {
            self.elapsed_ns = Some(value);
        } else {
            self.invalid = true;
        }
    }

    fn record_debug(&mut self, _: &Field, _: &dyn fmt::Debug) {
        // Reject other value types without formatting or retaining their contents.
        self.invalid = true;
    }
}

pub(super) fn report(collector: Option<&Collector>) -> Value {
    let totals = collector.map(Collector::snapshot).unwrap_or_default();
    let phases: [Value; PHASES.len()] = std::array::from_fn(|index| {
        let summary = totals[index];
        json!({
            "phase": PHASES[index], "count": summary.count,
            "total_ns": summary.total_ns, "max_ns": summary.max_ns,
            "saturated": summary.saturated,
        })
    });
    json!({
        "enabled": collector.is_some(),
        "phases": phases,
        "rebuild": rebuild_report(collector),
        "scope": "Entire selected metadata_scale run: Store open, operation and close, including warmup, audit rebuild and audit target calls when requested. Direct Store futures use a local subscriber; no actor or global subscriber.",
        "measurement": "Counts are attempted invocations/statements, not affected rows or success/commit/remote acknowledgements. Wall-clock nanoseconds run until timer drop, include async waits, and may include failed or cancelled calls. Shared helpers may also run during recovery/import/rebuild; their counts are not necessarily local apply counts. Fixed phase totals only; no event samples. Counts and nanoseconds saturate at u64::MAX, flagged by saturated.",
        "overlap": "Inclusive, non-exclusive timers: apply includes lower phases; apply_in_transaction excludes the caller's outer transaction completion. owner_projection includes owner_read, owner_write, endpoint_read and per-owner index_maintenance. index_maintenance includes preparation, index_delete and full-buffer INSERTs triggered by that owner, which may contain earlier owners. Final index flushes run outside both owner timers; index_type_insert and index_property_insert cover every bounded statement. Owner parent totals therefore differ in scope from eager per-owner INSERT timing. shard_append_trial includes shard_append_write and shard_append_commit. Parent time includes child event dispatch and collector overhead. Do not sum phases as exclusive shares.",
    })
}

// This host writes only fixed markers; fine-grained events are never printed.
const MAX_PROGRESS_EVENTS: u64 = 40;
const MAX_PROGRESS_LINE_BYTES: usize = 256;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct RebuildSummary {
    started: u64,
    success: u64,
    error: u64,
    dropped: u64,
    total_ns: u64,
    max_ns: u64,
    saturated: bool,
}

impl RebuildSummary {
    fn add(&mut self, other: Self) {
        self.started = self.started.saturating_add(other.started);
        self.success = self.success.saturating_add(other.success);
        self.error = self.error.saturating_add(other.error);
        self.dropped = self.dropped.saturating_add(other.dropped);
        self.total_ns = self.total_ns.saturating_add(other.total_ns);
        self.max_ns = self.max_ns.max(other.max_ns);
        self.saturated |= other.saturated
            || [
                self.started,
                self.success,
                self.error,
                self.dropped,
                self.total_ns,
            ]
            .contains(&u64::MAX);
    }
}

#[derive(Clone, Copy, Default)]
struct RebuildTotals {
    phases: [RebuildSummary; REBUILD_PHASES.len()],
    details: [RebuildSummary; REBUILD_DETAILS.len()],
    attempted: u64,
    suppressed: u64,
    write_errors: u64,
}

impl RebuildTotals {
    fn record_marker(&mut self, marker: Marker, writer: &mut impl Write) {
        let mut delta = RebuildSummary::default();
        match (marker.boundary, marker.outcome) {
            ("begin", "pending") => delta.started = 1,
            ("end", "success") => delta.success = 1,
            ("end", "error") => delta.error = 1,
            ("end", "dropped") => delta.dropped = 1,
            _ => return,
        }
        delta.total_ns = marker.elapsed_ns;
        delta.max_ns = marker.elapsed_ns;
        self.phases[marker.phase].add(delta);
        if self.attempted == MAX_PROGRESS_EVENTS {
            self.suppressed = self.suppressed.saturating_add(1);
            return;
        }
        self.attempted += 1;
        if marker.write(writer).is_err() {
            self.write_errors = self.write_errors.saturating_add(1);
        }
    }
}

struct Marker {
    phase: usize,
    boundary: &'static str,
    outcome: &'static str,
    elapsed_ns: u64,
}

impl Marker {
    fn write(&self, writer: &mut impl Write) -> io::Result<()> {
        // All strings are from fixed allowlists, numeric fields are u64, and
        // the complete line is at most MAX_PROGRESS_LINE_BYTES (contract tested).
        // No general formatter, arbitrary event data, queue, allocation or retry.
        writeln!(
            writer,
            "{{\"event\":\"items.rebuild.phase\",\"phase\":\"{}\",\"boundary\":\"{}\",\"outcome\":\"{}\",\"elapsed_ns\":{}}}",
            REBUILD_PHASES[self.phase], self.boundary, self.outcome, self.elapsed_ns
        )
    }
}

fn exact_fields(metadata: &Metadata<'_>, names: &[&str]) -> bool {
    let fields = metadata.fields();
    fields.len() == names.len() && names.iter().all(|name| fields.field(name).is_some())
}

#[derive(Default)]
struct ProgressFields {
    event: bool,
    phase: Option<usize>,
    boundary: Option<&'static str>,
    outcome: Option<&'static str>,
    elapsed_ns: Option<u64>,
    invalid: bool,
}

impl ProgressFields {
    fn marker(self) -> Option<Marker> {
        if !self.event || self.invalid {
            return None;
        }
        let marker = Marker {
            phase: self.phase?,
            boundary: self.boundary?,
            outcome: self.outcome?,
            elapsed_ns: self.elapsed_ns?,
        };
        match (marker.boundary, marker.outcome, marker.elapsed_ns) {
            ("begin", "pending", 0) | ("end", "success" | "error" | "dropped", _) => Some(marker),
            _ => None,
        }
    }
}

impl Visit for ProgressFields {
    fn record_str(&mut self, field: &Field, value: &str) {
        match (field.name(), value) {
            ("event", "items.rebuild.phase") => self.event = true,
            ("phase", value) => {
                self.phase = REBUILD_PHASES.iter().position(|phase| *phase == value)
            }
            ("boundary", "begin") => self.boundary = Some("begin"),
            ("boundary", "end") => self.boundary = Some("end"),
            ("outcome", "pending") => self.outcome = Some("pending"),
            ("outcome", "success") => self.outcome = Some("success"),
            ("outcome", "error") => self.outcome = Some("error"),
            ("outcome", "dropped") => self.outcome = Some("dropped"),
            _ => self.invalid = true,
        }
    }
    fn record_u64(&mut self, field: &Field, value: u64) {
        if field.name() == "elapsed_ns" {
            self.elapsed_ns = Some(value);
        } else {
            self.invalid = true;
        }
    }
    fn record_debug(&mut self, _: &Field, _: &dyn fmt::Debug) {
        self.invalid = true;
    }
}

#[derive(Default)]
struct DetailFields {
    event: bool,
    phase: Option<usize>,
    success: Option<u64>,
    error: Option<u64>,
    dropped: Option<u64>,
    total_ns: Option<u64>,
    max_ns: Option<u64>,
    saturated: Option<bool>,
    invalid: bool,
}

impl DetailFields {
    fn summary(self) -> Option<(usize, RebuildSummary)> {
        if !self.event || self.invalid {
            return None;
        }
        let summary = RebuildSummary {
            started: 0,
            success: self.success?,
            error: self.error?,
            dropped: self.dropped?,
            total_ns: self.total_ns?,
            max_ns: self.max_ns?,
            saturated: self.saturated?,
        };
        if summary.max_ns > summary.total_ns {
            return None;
        }
        Some((self.phase?, summary))
    }
}

impl Visit for DetailFields {
    fn record_str(&mut self, field: &Field, value: &str) {
        match (field.name(), value) {
            ("event", "items.rebuild.detail") => self.event = true,
            ("phase", value) => {
                self.phase = REBUILD_DETAILS.iter().position(|phase| *phase == value)
            }
            _ => self.invalid = true,
        }
    }
    fn record_u64(&mut self, field: &Field, value: u64) {
        match field.name() {
            "success" => self.success = Some(value),
            "error" => self.error = Some(value),
            "dropped" => self.dropped = Some(value),
            "total_ns" => self.total_ns = Some(value),
            "max_ns" => self.max_ns = Some(value),
            _ => self.invalid = true,
        }
    }
    fn record_bool(&mut self, field: &Field, value: bool) {
        if field.name() == "saturated" {
            self.saturated = Some(value);
        } else {
            self.invalid = true;
        }
    }
    fn record_debug(&mut self, _: &Field, _: &dyn fmt::Debug) {
        self.invalid = true;
    }
}

fn rebuild_report(collector: Option<&Collector>) -> Value {
    let totals = collector
        .map(|c| *c.rebuild.lock().unwrap_or_else(|e| e.into_inner()))
        .unwrap_or_default();
    let phases: [Value; REBUILD_PHASES.len()] = std::array::from_fn(|i| {
        let s = totals.phases[i];
        json!({"phase": REBUILD_PHASES[i], "started": s.started, "success": s.success,
            "error": s.error, "dropped": s.dropped, "total_ns": s.total_ns,
            "max_ns": s.max_ns, "saturated": s.saturated})
    });
    let details: [Value; REBUILD_DETAILS.len()] = std::array::from_fn(|i| {
        let s = totals.details[i];
        json!({"phase": REBUILD_DETAILS[i], "success": s.success, "error": s.error,
            "dropped": s.dropped, "total_ns": s.total_ns, "max_ns": s.max_ns,
            "saturated": s.saturated})
    });
    json!({"phases": phases, "details": details,
        "progress": {"limit": MAX_PROGRESS_EVENTS, "attempted": totals.attempted,
            "suppressed": totals.suppressed, "write_errors": totals.write_errors,
            "line_max_bytes": MAX_PROGRESS_LINE_BYTES},
        "measurement": "Rebuild calls in this command only. Fixed coarse begin/end markers to stderr; at most 40 attempted lines, no samples retained. Fixed detail arrays are accumulated in each rebuild, emitted on return/drop, and never printed per owner/import. Success/error/dropped count the measured call's result, not durable rows or transaction success. Commit/rollback measure the actual await independently of the original business error. All nanoseconds are inclusive wall time including awaits and collection overhead, not CPU or exclusive shares; coarse, detail and existing apply timers overlap. No final report or balanced end markers are promised after kill/panic. Counters saturate at u64::MAX. Missing unfinished detail summaries are not zero-cost evidence."})
}

#[cfg(test)]
mod tests {
    use super::*;
    use tracing::instrument::WithSubscriber;
    use weft_storage::{Store, items::*};

    fn phase(totals: &[Summary; PHASES.len()], name: &str) -> Summary {
        totals[PHASES.iter().position(|phase| *phase == name).unwrap()]
    }

    fn create(temp: &str) -> ItemMutation {
        ItemMutation::Create {
            temp_id: temp.into(),
            kind: ItemContentKind::Metadata,
            types: vec!["timing:node".into()],
            title: temp.into(),
            properties: [("score".into(), json!(1))].into(),
            file: None,
        }
    }

    fn link(temp_id: &str, parent: ItemRef, child: ItemRef) -> ItemMutation {
        ItemMutation::Link {
            temp_id: temp_id.into(),
            parent,
            child,
            relation: "timing:relation".into(),
            types: vec!["timing:assertion".into()],
            name: String::new(),
            properties: [("score".into(), json!(2))].into(),
            order: ItemOrderTarget::End,
        }
    }

    #[tokio::test]
    async fn real_store_create_replay_and_rollback_count_attempts() {
        let collector = Collector::default();
        async {
            let store = Store::open("sqlite::memory:").await.unwrap();
            let key = ItemSpaceKey {
                app_id: "apply-timing".into(),
                workspace_id: "collector-contract".into(),
            };
            let definition = ItemMutation::Create {
                temp_id: "schema-score".into(),
                kind: ItemContentKind::Metadata,
                types: vec![PROPERTY_SCHEMA_TYPE.into()],
                title: "Score schema".into(),
                properties: [(
                    SCHEMA_DEFINITION_PROPERTY.into(),
                    serde_json::to_value(ItemPropertyDefinition {
                        name: "score".into(),
                        value_index: true,
                        value_type: ItemSchemaValueType::Unsigned,
                        cardinality: ItemSchemaCardinality::One,
                        ref_types: vec![],
                    })
                    .unwrap(),
                )]
                .into(),
                file: None,
            };
            let mutations = [
                definition,
                create("parent"),
                create("child"),
                create("other-child"),
                link(
                    "edge",
                    ItemRef::Temp("parent".into()),
                    ItemRef::Temp("child".into()),
                ),
            ];
            let created = store
                .item_mutate(&key, "create", None, &mutations)
                .await
                .unwrap();
            assert!(
                created.receipt.durable && created.receipt.applied && !created.receipt.duplicate
            );
            assert_eq!(created.state.item_count, 4);
            assert_eq!(created.state.edge_count, 1);
            let first = collector.snapshot();
            for name in [
                "apply",
                "owner_projection",
                "owner_write",
                "index_maintenance",
                "index_type_insert",
                "index_property_insert",
                "shard_append_trial",
                "schema_reconcile",
                "transaction_begin",
                "transaction_commit",
            ] {
                let summary = phase(&first, name);
                assert!(summary.count > 0, "missing {name}");
                assert!(summary.total_ns >= summary.max_ns, "invalid {name} totals");
            }
            assert_eq!(phase(&first, "apply").count, 1);
            assert_eq!(phase(&first, "endpoint_read").count, 0);
            assert_eq!(phase(&first, "apply_in_transaction").count, 0);
            assert_eq!(phase(&first, "transaction_rollback").count, 0);

            tokio::task::yield_now().await;
            let replay = store
                .item_mutate(&key, "create", None, &mutations)
                .await
                .unwrap();
            assert!(replay.receipt.duplicate);
            assert_eq!(replay.state, created.state);
            assert_eq!(replay.created_items, created.created_items);
            let repeated = collector.snapshot();
            for name in PHASES {
                let before = phase(&first, name);
                let after = phase(&repeated, name);
                if matches!(name, "apply" | "transaction_begin" | "transaction_commit") {
                    assert_eq!(after.count, before.count + 1, "missing replay {name}");
                } else {
                    assert_eq!(after, before, "replay repeated {name}");
                }
            }

            let existing = |temp: &str| ItemRef::Id(created.created_items[temp].clone());
            let linked = store
                .item_mutate(
                    &key,
                    "link-existing",
                    None,
                    &[
                        link("edge-2", existing("parent"), existing("other-child")),
                        link("edge-3", existing("child"), existing("other-child")),
                        ItemMutation::SetTitle {
                            item: existing("parent"),
                            title: "Updated parent".into(),
                        },
                    ],
                )
                .await
                .unwrap();
            assert!(linked.receipt.durable && linked.receipt.applied && !linked.receipt.duplicate);
            assert_eq!(linked.state.edge_count, 3);
            let after_link = collector.snapshot();
            assert_eq!(phase(&after_link, "endpoint_read").count, 1);
            assert!(phase(&after_link, "owner_read").count > phase(&repeated, "owner_read").count);

            // The first Link flushes the new owner before the unresolved Link fails.
            // That projection attempt remains observable even though SQL rolls back.
            assert_eq!(
                store
                    .item_mutate(
                        &key,
                        "failure",
                        None,
                        &[
                            create("rolled-back"),
                            link(
                                "edge",
                                existing("parent"),
                                ItemRef::Temp("rolled-back".into()),
                            ),
                            link(
                                "invalid-edge",
                                ItemRef::Temp("rolled-back".into()),
                                ItemRef::Temp("missing".into()),
                            ),
                        ]
                    )
                    .await,
                Err(ItemError::InvalidMutation),
            );
            let failed = collector.snapshot();
            assert_eq!(phase(&failed, "apply").count, 4);
            assert_eq!(phase(&failed, "transaction_rollback").count, 1);
            assert_eq!(
                phase(&failed, "transaction_commit"),
                phase(&after_link, "transaction_commit")
            );
            assert!(
                phase(&failed, "owner_projection").count
                    > phase(&after_link, "owner_projection").count
            );
            assert!(
                phase(&failed, "index_maintenance").count
                    > phase(&after_link, "index_maintenance").count
            );
            assert_eq!(
                phase(&failed, "shard_snapshot_persist"),
                phase(&after_link, "shard_snapshot_persist")
            );
            assert_eq!(store.item_state(&key).await.unwrap(), linked.state);
            assert!(store.item_checkpoint(&key).await.unwrap() > 0);
            let checkpointed = collector.snapshot();
            assert!(phase(&checkpointed, "shard_snapshot_encode").count > 0);
            assert!(phase(&checkpointed, "shard_snapshot_persist").count > 0);
            store.close().await.unwrap();
        }
        .with_subscriber(collector.subscriber())
        .await;

        let report = report(Some(&collector));
        assert_eq!(report["enabled"], true);
        assert_eq!(report["phases"].as_array().unwrap().len(), PHASES.len());
    }

    #[test]
    fn rejects_out_of_contract_events_and_bounds_totals() {
        let collector = Collector::default();
        tracing::subscriber::with_default(collector.subscriber(), || {
            tracing::debug!(target: TARGET, event = "items.apply.phase", phase = "unbounded-label", elapsed_ns = 1_u64);
            tracing::debug!(target: TARGET, event = "other-event", phase = "apply", elapsed_ns = 1_u64);
            tracing::debug!(target: TARGET, event = "items.apply.phase", phase = "apply", elapsed_ns = 1_i64);
            tracing::debug!(target: TARGET, event = "items.apply.phase", phase = "apply", elapsed_ns = 1_u64, payload = "must not be retained");
            tracing::debug!(target: "other-target", event = "items.apply.phase", phase = "apply", elapsed_ns = 1_u64);
            tracing::info!(target: TARGET, event = "items.apply.phase", phase = "apply", elapsed_ns = 1_u64);
            assert_eq!(collector.snapshot(), [Summary::default(); PHASES.len()]);
            for elapsed_ns in [u64::MAX, 1] {
                tracing::debug!(target: TARGET, event = "items.apply.phase", phase = "apply", elapsed_ns);
            }
        });
        assert_eq!(
            phase(&collector.snapshot(), "apply"),
            Summary {
                count: 2,
                total_ns: u64::MAX,
                max_ns: u64::MAX,
                saturated: true
            },
        );
        let disabled = report(None);
        assert_eq!(disabled["enabled"], false);
        assert!(
            disabled["phases"]
                .as_array()
                .unwrap()
                .iter()
                .all(|phase| phase["count"] == 0)
        );
    }

    #[test]
    fn rebuild_collector_rejects_unknown_fields_labels_types_and_states() {
        let collector = Collector::default();
        tracing::subscriber::with_default(collector.subscriber(), || {
            tracing::debug!(target: TARGET, event = "items.rebuild.phase", phase = "unknown", boundary = "begin", outcome = "pending", elapsed_ns = 0_u64);
            tracing::debug!(target: TARGET, event = "items.rebuild.phase", phase = "admission", boundary = "begin", outcome = "success", elapsed_ns = 0_u64);
            tracing::debug!(target: TARGET, event = "items.rebuild.phase", phase = "admission", boundary = "begin", outcome = "pending", elapsed_ns = 1_u64);
            tracing::debug!(target: TARGET, event = "items.rebuild.phase", phase = "admission", boundary = "end", outcome = "pending", elapsed_ns = 0_u64);
            tracing::debug!(target: TARGET, event = "items.rebuild.phase", phase = "admission", boundary = "end", outcome = "error", elapsed_ns = 1_i64);
            tracing::debug!(target: TARGET, event = "items.rebuild.phase", phase = "admission", boundary = "begin", outcome = "pending", elapsed_ns = 0_u64, payload = "do not retain");
            tracing::debug!(target: TARGET, event = "items.rebuild.detail", phase = "unknown", success = 1_u64, error = 0_u64, dropped = 0_u64, total_ns = 1_u64, max_ns = 1_u64, saturated = false);
            tracing::debug!(target: TARGET, event = "items.rebuild.detail", phase = "items_loro_import", success = 1_u64, error = 0_u64, dropped = 0_u64, total_ns = 1_u64, max_ns = 1_u64, saturated = false, payload = "do not retain");
            tracing::debug!(target: TARGET, event = "items.rebuild.detail", phase = "items_loro_import", success = 1_u64, error = 0_u64, dropped = 0_u64, total_ns = 1_u64, max_ns = 2_u64, saturated = false);
        });
        let totals = collector.rebuild.lock().unwrap();
        assert_eq!(
            totals.phases,
            [RebuildSummary::default(); REBUILD_PHASES.len()]
        );
        assert_eq!(
            totals.details,
            [RebuildSummary::default(); REBUILD_DETAILS.len()]
        );
        assert_eq!(totals.attempted, 0);
    }

    #[test]
    fn rebuild_markers_reach_fixed_host_totals() {
        let collector = Collector::default();
        tracing::subscriber::with_default(collector.subscriber(), || {
            for outcome in ["success", "error", "dropped"] {
                tracing::debug!(target: TARGET, event = "items.rebuild.phase", phase = "admission", boundary = "begin", outcome = "pending", elapsed_ns = 0_u64);
                tracing::debug!(target: TARGET, event = "items.rebuild.phase", phase = "admission", boundary = "end", outcome, elapsed_ns = 7_u64);
            }
        });
        let totals = collector.rebuild.lock().unwrap();
        assert_eq!(
            totals.phases[0],
            RebuildSummary {
                started: 3,
                success: 1,
                error: 1,
                dropped: 1,
                total_ns: 21,
                max_ns: 7,
                saturated: false
            }
        );
        assert_eq!((totals.attempted, totals.suppressed), (6, 0));
    }

    #[test]
    fn rebuild_output_is_fixed_bounded_and_inclusive() {
        let mut totals = RebuildTotals::default();
        let mut output = Vec::new();
        for _ in 0..3 {
            for phase in 0..REBUILD_PHASES.len() {
                totals.record_marker(
                    Marker {
                        phase,
                        boundary: "begin",
                        outcome: "pending",
                        elapsed_ns: 0,
                    },
                    &mut output,
                );
                totals.record_marker(
                    Marker {
                        phase,
                        boundary: "end",
                        outcome: "success",
                        elapsed_ns: u64::MAX,
                    },
                    &mut output,
                );
            }
        }
        assert_eq!(totals.attempted, MAX_PROGRESS_EVENTS);
        assert_eq!(
            totals.suppressed,
            3 * 2 * REBUILD_PHASES.len() as u64 - MAX_PROGRESS_EVENTS
        );
        assert_eq!(totals.write_errors, 0);
        assert!(output.len() <= MAX_PROGRESS_EVENTS as usize * MAX_PROGRESS_LINE_BYTES);
        assert_eq!(
            output.iter().filter(|b| **b == b'\n').count(),
            MAX_PROGRESS_EVENTS as usize
        );
        for line in output.split_inclusive(|b| *b == b'\n') {
            assert!(line.len() <= MAX_PROGRESS_LINE_BYTES);
            let parsed: Value = serde_json::from_slice(line).unwrap();
            assert_eq!(parsed.as_object().unwrap().len(), 5);
        }
        for phase in 0..REBUILD_PHASES.len() {
            for outcome in ["success", "error", "dropped"] {
                let mut bytes = Vec::new();
                Marker {
                    phase,
                    boundary: "end",
                    outcome,
                    elapsed_ns: u64::MAX,
                }
                .write(&mut bytes)
                .unwrap();
                assert!(bytes.len() <= MAX_PROGRESS_LINE_BYTES);
            }
            assert_eq!(totals.phases[phase].started, 3);
            assert_eq!(totals.phases[phase].success, 3);
            assert_eq!(totals.phases[phase].total_ns, u64::MAX);
            assert!(totals.phases[phase].saturated);
        }
        let collector = Collector::default();
        *collector.rebuild.lock().unwrap() = totals;
        tracing::subscriber::with_default(collector.subscriber(), || {
            for _ in 0..2 {
                tracing::debug!(target: TARGET, event = "items.rebuild.detail", phase = "items_loro_import", success = u64::MAX, error = 1_u64, dropped = 2_u64, total_ns = u64::MAX, max_ns = u64::MAX, saturated = true);
            }
        });
        let result = report(Some(&collector));
        assert_eq!(result["phases"].as_array().unwrap().len(), PHASES.len());
        assert_eq!(
            result["rebuild"]["phases"].as_array().unwrap().len(),
            REBUILD_PHASES.len()
        );
        assert_eq!(
            result["rebuild"]["details"].as_array().unwrap().len(),
            REBUILD_DETAILS.len()
        );
        let detail = &result["rebuild"]["details"][3];
        assert_eq!(detail["success"], u64::MAX);
        assert_eq!(detail["error"], 2);
        assert_eq!(detail["dropped"], 4);
        assert_eq!(detail["saturated"], true);
        assert!(serde_json::to_vec(&result).unwrap().len() < 32_768);
        let disabled = report(None);
        assert_eq!(disabled["enabled"], false);
        assert_eq!(disabled["rebuild"]["progress"]["attempted"], 0);
        assert!(
            disabled["rebuild"]["phases"]
                .as_array()
                .unwrap()
                .iter()
                .all(|p| p["started"] == 0)
        );
    }

    #[test]
    fn rebuild_stderr_failure_is_counted_without_retry() {
        struct Fails(usize);
        impl Write for Fails {
            fn write(&mut self, _: &[u8]) -> io::Result<usize> {
                self.0 += 1;
                Err(io::ErrorKind::BrokenPipe.into())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        let mut totals = RebuildTotals::default();
        let mut writer = Fails(0);
        totals.record_marker(
            Marker {
                phase: 0,
                boundary: "end",
                outcome: "error",
                elapsed_ns: 1,
            },
            &mut writer,
        );
        assert_eq!((totals.attempted, totals.write_errors, writer.0), (1, 1, 1));
        assert_eq!(totals.phases[0].error, 1);
    }
}
