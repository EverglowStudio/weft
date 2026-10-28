//! Fixed-size host aggregation of Item apply attempts; no event samples are retained.

use serde_json::{Value, json};
use std::{
    fmt,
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
use weft_storage::items::apply_timing::{PHASES, TARGET};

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
}

impl Collector {
    pub(super) fn subscriber(&self) -> impl Subscriber + Send + Sync + 'static {
        Registry::default().with(self.clone())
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
        let fields = event.metadata().fields();
        if !matches_metadata(event.metadata())
            || fields.len() != 3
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
        "scope": "Entire selected metadata_scale run: Store open, operation and close, including warmup, audit rebuild and audit target calls when requested. Direct Store futures use a local subscriber; no actor or global subscriber.",
        "measurement": "Counts are attempted invocations/statements, not affected rows or success/commit/remote acknowledgements. Wall-clock nanoseconds run until timer drop, include async waits, and may include failed or cancelled calls. Shared helpers may also run during recovery/import/rebuild; their counts are not necessarily local apply counts. Fixed phase totals only; no event samples. Counts and nanoseconds saturate at u64::MAX, flagged by saturated.",
        "overlap": "Inclusive, non-exclusive timers: apply includes lower phases; apply_in_transaction excludes the caller's outer transaction completion. owner_projection includes owner_read, owner_write, endpoint_read and per-owner index_maintenance. index_maintenance includes preparation, index_delete and full-buffer INSERTs triggered by that owner, which may contain earlier owners. Final index flushes run outside both owner timers; index_type_insert and index_property_insert cover every bounded statement. Owner parent totals therefore differ in scope from eager per-owner INSERT timing. shard_append_trial includes shard_trial_snapshot_encode. Parent time includes child event dispatch and collector overhead. Do not sum phases as exclusive shares.",
    })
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

    fn link(parent: &str, child: &str) -> ItemMutation {
        ItemMutation::Link {
            temp_id: "edge".into(),
            parent: ItemRef::Temp(parent.into()),
            child: ItemRef::Temp(child.into()),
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
                link("parent", "child"),
            ];
            let created = store
                .item_mutate(&key, "create", None, &mutations)
                .await
                .unwrap();
            assert!(
                created.receipt.durable && created.receipt.applied && !created.receipt.duplicate
            );
            assert_eq!(created.state.item_count, 3);
            assert_eq!(created.state.edge_count, 1);
            let first = collector.snapshot();
            for name in [
                "apply",
                "endpoint_read",
                "owner_projection",
                "owner_read",
                "owner_write",
                "index_maintenance",
                "index_type_insert",
                "index_property_insert",
                "shard_append_trial",
                "shard_trial_snapshot_encode",
                "shard_snapshot_encode",
                "shard_snapshot_persist",
                "schema_reconcile",
                "transaction_begin",
                "transaction_commit",
            ] {
                let summary = phase(&first, name);
                assert!(summary.count > 0, "missing {name}");
                assert!(summary.total_ns >= summary.max_ns, "invalid {name} totals");
            }
            assert_eq!(phase(&first, "apply").count, 1);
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

            // The first mutation projects an owner, then the unresolved Link fails.
            // Those projection attempts remain observable even though SQL rolls back.
            assert_eq!(
                store
                    .item_mutate(
                        &key,
                        "failure",
                        None,
                        &[create("rolled-back"), link("rolled-back", "missing")]
                    )
                    .await,
                Err(ItemError::InvalidMutation),
            );
            let failed = collector.snapshot();
            assert_eq!(phase(&failed, "apply").count, 3);
            assert_eq!(phase(&failed, "transaction_rollback").count, 1);
            assert_eq!(
                phase(&failed, "transaction_commit"),
                phase(&repeated, "transaction_commit")
            );
            assert!(
                phase(&failed, "owner_projection").count
                    > phase(&repeated, "owner_projection").count
            );
            assert!(
                phase(&failed, "index_maintenance").count
                    > phase(&repeated, "index_maintenance").count
            );
            assert_eq!(
                phase(&failed, "shard_snapshot_persist"),
                phase(&repeated, "shard_snapshot_persist")
            );
            assert_eq!(store.item_state(&key).await.unwrap(), created.state);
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
}
