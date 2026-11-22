use super::{Result, fixture::*, millis, require};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{fs::File, io::ErrorKind, time::Instant};
use weft_storage::{Store, items::*};

const COMMANDS: [&str; 2] = [
    "metadata-query-v3-local-edit",
    "metadata-query-v3-incremental-edit",
];
const MARKERS: [&str; 2] = ["local_index", "sync_index"];
const PREFIXES: [&str; 2] = ["local:", "sync:"];
const WITNESS_FILES: [&str; 2] = ["indexed-edit-local.json", "indexed-edit-sync.json"];
const NOTES: [&str; 5] = [
    "seed",
    "local:seed",
    "sync:seed",
    "sync:local:seed",
    "local:sync:seed",
];

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct EditWitness {
    format: u32,
    input_fingerprint: String,
    item_id: String,
    command: String,
    receipt: Option<ItemBatchReceipt>,
}

impl EditWitness {
    fn validate(&self, fingerprint: &str, id: &str, phase: usize) -> Result<()> {
        require(
            self.format == 1
                && self.input_fingerprint == fingerprint
                && self.item_id == id
                && self.command == COMMANDS[phase],
            "indexed edit witness belongs to another input, item or command",
        )?;
        if let Some(receipt) = &self.receipt {
            require(
                receipt.applied
                    && receipt.durable
                    && receipt.sequence > 0
                    && !receipt.batch_id.is_empty(),
                "indexed edit witness has no durable applied receipt",
            )?;
        }
        Ok(())
    }
}

fn load_witnesses(fixture: &Fixture, id: &str) -> Result<[Option<EditWitness>; 2]> {
    let mut witnesses = [None, None];
    for (phase, name) in WITNESS_FILES.iter().enumerate() {
        let file = match File::open(fixture.root().join(name)) {
            Ok(file) => file,
            Err(error) if error.kind() == ErrorKind::NotFound => continue,
            Err(error) => return Err(error.into()),
        };
        let witness: EditWitness = serde_json::from_reader(file)?;
        witness.validate(&fixture.manifest.input_fingerprint, id, phase)?;
        witnesses[phase] = Some(witness);
    }
    Ok(witnesses)
}

fn save_witness(fixture: &Fixture, phase: usize, witness: &EditWitness) -> Result<()> {
    let path = fixture.root().join(WITNESS_FILES[phase]);
    let temporary = path.with_extension("next.json");
    let file = File::create(&temporary)?;
    serde_json::to_writer(&file, witness)?;
    file.sync_all()?;
    std::fs::rename(temporary, path)?;
    File::open(fixture.root())?.sync_all()?;
    Ok(())
}

fn receipt_sequences(witnesses: &[Option<EditWitness>; 2]) -> Result<[Option<u64>; 2]> {
    let mut sequences = [None, None];
    for (phase, witness) in witnesses.iter().enumerate() {
        if let Some(witness) = witness {
            let receipt = witness.receipt.as_ref().ok_or(
                "indexed edit witness is pending; replay its original edit phase before verification",
            )?;
            sequences[phase] = Some(receipt.sequence);
        }
    }
    Ok(sequences)
}

// These are original source command positions, including on duplicate replay.
// Target journal positions and canonical property reads never define expectations.
fn expected_note(sequences: [Option<u64>; 2]) -> Result<&'static str> {
    match sequences {
        [None, None] => Ok(NOTES[0]),
        [Some(_), None] => Ok(NOTES[1]),
        [None, Some(_)] => Ok(NOTES[2]),
        [Some(local), Some(sync)] if local < sync => Ok(NOTES[3]),
        [Some(local), Some(sync)] if sync < local => Ok(NOTES[4]),
        _ => Err("indexed edit command sequences collide".into()),
    }
}

fn exact_membership(ids: &[&str], has_more: bool, id: &str, present: bool) -> Result<()> {
    require(
        !has_more && if present { ids == [id] } else { ids.is_empty() },
        "indexed edit query returned an unexpected membership",
    )
}

async fn query_value(
    store: &Store,
    id: &str,
    key: &str,
    value: ItemScalar,
    present: bool,
) -> Result<()> {
    let query = ItemQuery {
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::And {
            predicates: vec![ItemPredicate::Filter {
                filter: ItemFilter {
                    types: vec![WORK.into()],
                    properties: vec![
                        ItemPropertyFilter {
                            path: vec!["ordinal".into()],
                            operator: ItemPropertyOperator::Eq,
                            value: ItemScalar::Unsigned(WORK_START),
                        },
                        ItemPropertyFilter {
                            path: vec!["nested".into(), key.into()],
                            operator: ItemPropertyOperator::Eq,
                            value,
                        },
                    ],
                },
            }],
        },
        order: vec![],
    };
    let page = store.item_query(&space(), &query, "", 2).await?;
    let ids: Vec<_> = page
        .entries
        .iter()
        .map(|row| row.item.id.as_str())
        .collect();
    exact_membership(&ids, page.has_more, id, present)
        .map_err(|error| format!("nested.{key}: {error}").into())
}

async fn verify_witnesses(
    store: &Store,
    id: &str,
    witnesses: &[Option<EditWitness>; 2],
) -> Result<Value> {
    // Resolve expectations before reading Store, including rejecting an interrupted
    // command whose durable intent has not yet been replaced by its receipt.
    let sequences = receipt_sequences(witnesses)?;
    let note = expected_note(sequences)?;
    let item = store
        .item_get(&space(), id)
        .await?
        .ok_or("indexed edit item missing")?;
    let nested = item
        .properties
        .get("nested")
        .ok_or("indexed edit nested properties missing")?;
    let mut markers = Vec::new();
    for (phase, key) in MARKERS.iter().enumerate() {
        let applied = sequences[phase].is_some();
        let new_value = if phase == 0 { 1 } else { 2 };
        let expected = if applied { new_value } else { 0 };
        require(
            nested.get(*key) == Some(&json!(expected)),
            "indexed edit marker differs from its witness; replay the original edit phase if its witness was not saved",
        )?;
        query_value(store, id, key, ItemScalar::Integer(0), !applied).await?;
        query_value(store, id, key, ItemScalar::Integer(new_value), applied).await?;
        markers.push(json!({"path": ["nested", key], "applied": applied,
            "old_value": 0, "new_value": new_value,
            "old_value_ids": if applied { vec![] } else { vec![id] },
            "new_value_ids": if applied { vec![id] } else { vec![] }}));
    }
    require(
        nested.get("note").and_then(Value::as_str) == Some(note),
        "indexed edit text differs from deterministic command order",
    )?;
    for value in NOTES {
        query_value(
            store,
            id,
            "note",
            ItemScalar::String(value.into()),
            value == note,
        )
        .await?;
    }
    Ok(json!({"item_id": id, "markers": markers,
        "note": {"expected": note, "exact_ids": [id], "checked_values": NOTES},
        "expectation_source": "fixed seed and edit literals plus original durable command receipts; source fixture witnesses are shared with replicas"}))
}

/// Growth accepts only settled original edits; it never implicitly retries them.
pub(super) fn settled_receipts(fixture: &mut Fixture) -> Result<Vec<ItemBatchReceipt>> {
    let id = fixture.id(WORK_START)?;
    for name in WITNESS_FILES {
        require(
            !fixture
                .root()
                .join(name)
                .with_extension("next.json")
                .try_exists()?,
            "indexed edit replacement is unsettled; growth cannot recover it",
        )?;
    }
    let witnesses = load_witnesses(fixture, &id)?;
    receipt_sequences(&witnesses)?;
    if let Some(origin) = &fixture.transfer_origin {
        for (index, witness) in witnesses.iter().enumerate() {
            if let Some(witness) = witness {
                let receipt = witness
                    .receipt
                    .as_ref()
                    .ok_or("pending transfer legacy receipt")?;
                require(
                    (index == 0 || witnesses[0].is_some())
                        && !receipt.duplicate
                        && receipt.sequence == origin.start().head + index as u64 + 1,
                    "transfer requires local then incremental receipts immediately after seed",
                )?;
            }
        }
    }
    let mut receipts: Vec<_> = witnesses
        .into_iter()
        .flatten()
        .filter_map(|w| w.receipt)
        .collect();
    receipts.sort_by_key(|r| r.sequence);
    require(
        receipts.windows(2).all(|r| r[0].sequence != r[1].sequence),
        "indexed edit sequences collide",
    )?;
    Ok(receipts)
}

pub(super) async fn verify_indexed_edits(store: &Store, fixture: &mut Fixture) -> Result<Value> {
    let id = fixture.id(WORK_START)?;
    let witnesses = load_witnesses(fixture, &id)?;
    verify_witnesses(store, &id, &witnesses).await
}

pub(super) async fn recover_pending_edits(store: &Store, fixture: &mut Fixture) -> Result<Value> {
    let id = fixture.id(WORK_START)?;
    let witnesses = load_witnesses(fixture, &id)?;
    let pending: Vec<_> = witnesses
        .iter()
        .enumerate()
        .filter(|(_, witness)| witness.as_ref().is_some_and(|w| w.receipt.is_none()))
        .map(|(phase, _)| phase)
        .collect();
    // local_edit never permits a second intent while the other is pending.
    require(
        pending.len() <= 1,
        "multiple indexed edit intents cannot be replayed",
    )?;
    let mut recovered = Vec::new();
    for phase in pending {
        recovered.push(local_edit(store, fixture, phase == 1).await?);
    }
    Ok(json!({"replayed": recovered}))
}

pub(super) async fn local_edit(store: &Store, fixture: &mut Fixture, sync: bool) -> Result<Value> {
    let id = fixture.id(WORK_START)?;
    let phase = usize::from(sync);
    let mut witnesses = load_witnesses(fixture, &id)?;
    let continuation = super::successor::is_continuation(fixture);
    if continuation {
        require(
            witnesses
                .iter()
                .all(|w| w.as_ref().is_some_and(|w| w.receipt.is_some())),
            "continuation requires both original successful legacy witnesses",
        )?;
    }
    let original = witnesses[phase].clone();
    let state_before = store.item_state(&space()).await?;
    require(
        witnesses[1 - phase]
            .as_ref()
            .is_none_or(|witness| witness.receipt.is_some()),
        "the other indexed edit is pending; replay that edit phase first",
    )?;
    let before = store
        .item_get(&space(), &id)
        .await?
        .ok_or("sample item missing")?;
    let counter = if sync { 2 } else { 1 };
    // Independent markers keep probe/audit reruns valid in either phase order.
    let counter_key = if sync { "sync_counter" } else { "counter" };
    let command = COMMANDS[phase];
    let prefix = PREFIXES[phase];
    let path = vec![ItemPropertyPathSegment::Key("nested".into())];
    let mut labels = path.clone();
    labels.push(ItemPropertyPathSegment::Key("labels".into()));
    let mut note = path.clone();
    note.push(ItemPropertyPathSegment::Key("note".into()));
    let mutations = vec![ItemMutation::EditProperties {
        item: ItemRef::Id(id.clone()),
        mutations: vec![
            ItemPropertyMutation::MapSet {
                path: path.clone(),
                key: counter_key.into(),
                value: ItemPropertyValue::Json(json!(counter)),
            },
            ItemPropertyMutation::MapSet {
                path,
                key: MARKERS[phase].into(),
                value: ItemPropertyValue::Json(json!(counter)),
            },
            ItemPropertyMutation::ListInsert {
                path: labels,
                index: 0,
                values: vec![ItemPropertyValue::Json(json!(prefix))],
            },
            ItemPropertyMutation::TextInsert {
                path: note,
                index: 0,
                text: prefix.into(),
            },
        ],
    }];
    if witnesses[phase].is_none() {
        require(
            before
                .properties
                .get("nested")
                .and_then(|nested| nested.get(MARKERS[phase]))
                == Some(&json!(0)),
            "first indexed edit did not start from its known seed value",
        )?;
        query_value(store, &id, MARKERS[phase], ItemScalar::Integer(0), true).await?;
        query_value(
            store,
            &id,
            MARKERS[phase],
            ItemScalar::Unsigned(counter),
            false,
        )
        .await?;
        let intent = EditWitness {
            format: 1,
            input_fingerprint: fixture.manifest.input_fingerprint.clone(),
            item_id: id.clone(),
            command: command.into(),
            receipt: None,
        };
        save_witness(fixture, phase, &intent)?;
        witnesses[phase] = Some(intent);
    }
    let started = Instant::now();
    let result = store
        .item_mutate(&space(), command, None, &mutations)
        .await?;
    let elapsed = millis(started);
    let expected_after = if result.receipt.duplicate {
        state_before.clone()
    } else {
        super::grow::advanced(&state_before, 0, 1)?
    };
    require(
        result.receipt.applied
            && result.receipt.durable
            && result.created_items.is_empty()
            && result.created_edges.is_empty()
            && result.state == expected_after
            && store.item_state(&space()).await? == expected_after
            && (result.receipt.duplicate || result.receipt.sequence == expected_after.head),
        "local property update did not apply",
    )?;
    let after = store
        .item_get(&space(), &id)
        .await?
        .ok_or("updated item missing")?;
    require(
        after.summary == before.summary,
        "property edit changed item identity or types",
    )?;
    for key in [
        "ordinal",
        "rating",
        "published",
        "tag_ordinals",
        "author_ordinal",
        "featured",
    ] {
        require(
            after.properties.get(key) == before.properties.get(key),
            "local edit changed unrelated fields",
        )?;
    }
    let nested = after
        .properties
        .get("nested")
        .ok_or("nested properties missing")?;
    require(
        nested
            .get(counter_key)
            .and_then(Value::as_u64)
            .is_some_and(|n| n == counter),
        "nested scalar update missing",
    )?;
    require(
        nested
            .get("labels")
            .and_then(Value::as_array)
            .is_some_and(|labels| labels.contains(&json!(prefix))),
        "nested list update missing",
    )?;
    require(
        nested
            .get("note")
            .and_then(Value::as_str)
            .is_some_and(|text| text.contains(prefix)),
        "LoroText update missing",
    )?;
    let mut receipt = result.receipt.clone();
    receipt.duplicate = false;
    let witness = EditWitness {
        format: 1,
        input_fingerprint: fixture.manifest.input_fingerprint.clone(),
        item_id: id.clone(),
        command: command.into(),
        receipt: Some(receipt),
    };
    witness.validate(&fixture.manifest.input_fingerprint, &id, phase)?;
    if let Some(previous) = witnesses[phase].as_ref().filter(|w| w.receipt.is_some()) {
        require(
            result.receipt.duplicate && previous.receipt == witness.receipt,
            "indexed edit replay changed its original command receipt",
        )?;
    }
    witnesses[phase] = Some(witness.clone());
    let indexed = verify_witnesses(store, &id, &witnesses).await?;
    // A crash before this save leaves a pending intent. Reads reject it even if
    // the mutation did not apply; replay retrieves the original durable receipt.
    if continuation {
        require(
            result.receipt.duplicate
                && serde_json::to_value(&original)? == serde_json::to_value(Some(&witness))?,
            "continuation cannot replace or recreate a legacy witness",
        )?;
    } else {
        save_witness(fixture, phase, &witness)?;
    }
    Ok(
        json!({"duration_ms": elapsed, "duplicate": result.receipt.duplicate, "durable": true,
            "receipt": result.receipt, "state_before": state_before, "state_after": expected_after,
            "state_transition_verified": true,
            "map_list_text_verified": true, "indexed_edits": indexed,
            "witness": WITNESS_FILES[phase]}),
    )
}

/// Pending intents permit only their one exact successor, never a live baseline.
pub(super) async fn admit_transfer(
    store: &Store,
    fixture: &mut Fixture,
    phase: &str,
) -> Result<()> {
    let id = fixture.id(WORK_START)?;
    let witnesses = load_witnesses(fixture, &id)?;
    let mut expected = fixture
        .transfer_origin
        .as_ref()
        .ok_or("missing transfer origin")?
        .start()
        .clone();
    let mut pending = None;
    for (index, witness) in witnesses.iter().enumerate() {
        if let Some(witness) = witness {
            require(
                index == 0 || witnesses[0].as_ref().is_some_and(|w| w.receipt.is_some()),
                "transfer incremental edit must follow the real base probe edit",
            )?;
            if let Some(receipt) = &witness.receipt {
                require(
                    pending.is_none() && receipt.sequence == expected.head + 1,
                    "transfer legacy receipt is not the next fixed command",
                )?;
                expected = super::grow::advanced(&expected, 0, 1)?;
            } else {
                require(pending.is_none(), "multiple pending legacy edits")?;
                pending = Some(index);
            }
        }
        let next = fixture
            .root()
            .join(WITNESS_FILES[index])
            .with_extension("next.json");
        require(
            !next.try_exists()? || (pending == Some(index) && matches!(phase, "probe" | "audit")),
            "unsettled legacy replacement requires its original edit phase",
        )?;
    }
    require(
        phase != "audit" || witnesses[0].is_some(),
        "base probe must precede transfer audit",
    )?;
    let actual = store.item_state(&space()).await?;
    if let Some(index) = pending {
        require(
            phase == "audit" || (phase == "probe" && index == 0),
            "pending legacy edit requires its original write phase",
        )?;
        require(
            actual == expected || actual == super::grow::advanced(&expected, 0, 1)?,
            "pending legacy edit does not explain current replica state",
        )
    } else {
        require(
            actual == expected,
            "replica differs from seed plus exact legacy receipts",
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn note_expectation_uses_original_receipt_order_in_either_phase_order() {
        assert_eq!(expected_note([None, None]).unwrap(), "seed");
        assert_eq!(expected_note([Some(7), None]).unwrap(), "local:seed");
        assert_eq!(expected_note([None, Some(7)]).unwrap(), "sync:seed");
        assert_eq!(
            expected_note([Some(7), Some(9)]).unwrap(),
            "sync:local:seed"
        );
        assert_eq!(
            expected_note([Some(9), Some(7)]).unwrap(),
            "local:sync:seed"
        );
        assert!(expected_note([Some(7), Some(7)]).is_err());
    }

    #[test]
    fn unchanged_row_count_cannot_hide_a_stale_value() {
        let id = "edited-item";
        let stale_old = [id];
        let stale_new = [];
        let correct_old = [];
        let correct_new = [id];
        assert_eq!(
            stale_old.len() + stale_new.len(),
            correct_old.len() + correct_new.len()
        );
        assert!(exact_membership(&stale_old, false, id, false).is_err());
        assert!(exact_membership(&stale_new, false, id, true).is_err());
        assert!(exact_membership(&correct_old, false, id, false).is_ok());
        assert!(exact_membership(&correct_new, false, id, true).is_ok());
        assert!(exact_membership(&["other-item"], false, id, true).is_err());
        assert!(exact_membership(&[id, id], false, id, true).is_err());
        assert!(exact_membership(&[id], true, id, true).is_err());
    }

    #[test]
    fn witness_requires_matching_input_identity_command_and_durable_receipt() {
        let mut witness = EditWitness {
            format: 1,
            input_fingerprint: "input".into(),
            item_id: "item".into(),
            command: COMMANDS[0].into(),
            receipt: Some(ItemBatchReceipt {
                durable: true,
                applied: true,
                duplicate: false,
                batch_id: "batch".into(),
                sequence: 7,
            }),
        };
        assert!(witness.validate("input", "item", 0).is_ok());
        assert!(witness.validate("other-input", "item", 0).is_err());
        assert!(witness.validate("input", "other-item", 0).is_err());
        assert!(witness.validate("input", "item", 1).is_err());
        witness.receipt.as_mut().unwrap().durable = false;
        assert!(witness.validate("input", "item", 0).is_err());
        witness.receipt.as_mut().unwrap().durable = true;
        witness.receipt.as_mut().unwrap().sequence = 0;
        assert!(witness.validate("input", "item", 0).is_err());
    }

    #[test]
    fn pending_intent_is_never_treated_as_seed_or_completed_edit() {
        let pending = EditWitness {
            format: 1,
            input_fingerprint: "input".into(),
            item_id: "item".into(),
            command: COMMANDS[0].into(),
            receipt: None,
        };
        assert!(pending.validate("input", "item", 0).is_ok());
        assert!(receipt_sequences(&[Some(pending.clone()), None]).is_err());
        assert!(receipt_sequences(&[None, Some(pending)]).is_err());
        assert_eq!(receipt_sequences(&[None, None]).unwrap(), [None, None]);
    }

    #[tokio::test]
    async fn audit_replays_sync_intent_before_validation_and_rebuild() -> Result<()> {
        use super::super::{Options, audit, database_url, probe};
        // Reconstruct the exact durable states at the two interruption windows.
        // This tests close/reopen recovery, not process-kill durability.
        for already_applied in [false, true] {
            let directory = tempfile::tempdir()?;
            let mut options = Options {
                phase: "seed".into(),
                root: directory.path().join("source"),
                count: 1000,
                seed: "metadata-graph-v2".into(),
                batch: 512,
                samples: 1,
                warmup: 0,
                page_size: 128,
                rebuild: true,
                from_genesis: false,
                sync_target: Some(directory.path().join("replica")),
                apply_timing: false,
                full_traversal: false,
                case: None,
                target_edges: None,
                max_batches: None,
                resume_from: None,
                seed_report: None,
                build_report: None,
                transfer_report: None,
                transfer_report_sha256: None,
                baseline_report: None,
            };
            let mut fixture = Fixture::open(&options)?;
            let store = Store::open(&database_url(&options.root)).await?;
            let prepared: Result<Option<ItemBatchReceipt>> = async {
                fixture.seed(&store).await?;
                let id = fixture.id(WORK_START)?;
                let original = if already_applied {
                    local_edit(&store, &mut fixture, true).await?;
                    load_witnesses(&fixture, &id)?[1]
                        .as_ref()
                        .and_then(|w| w.receipt.clone())
                } else {
                    None
                };
                save_witness(
                    &fixture,
                    1,
                    &EditWitness {
                        format: 1,
                        input_fingerprint: fixture.manifest.input_fingerprint.clone(),
                        item_id: id,
                        command: COMMANDS[1].into(),
                        receipt: None,
                    },
                )?;
                Ok(original)
            }
            .await;
            let closed = store.close().await;
            fixture.close()?;
            closed?;
            let original = prepared?;

            options.phase = "audit".into();
            let mut fixture = Fixture::open(&options)?;
            let store = Store::open_existing(&database_url(&options.root)).await?;
            let checked: Result<()> = async {
                let before_read = fixture.state(&store).await?;
                let error = probe::reopen(&store, &mut fixture, options.page_size)
                    .await
                    .expect_err("read-only reopen must reject the pending intent");
                assert!(error.to_string().contains("pending"));
                assert_eq!(fixture.state(&store).await?, before_read);

                let result = audit::run(&store, &mut fixture, &options).await?;
                let recovered = &result["pending_edit_recovery"]["replayed"];
                assert_eq!(recovered.as_array().map(Vec::len), Some(1));
                assert_eq!(recovered[0]["duplicate"], already_applied);
                let id = fixture.id(WORK_START)?;
                let witness = load_witnesses(&fixture, &id)?[1].take().unwrap();
                if let Some(original) = original {
                    assert_eq!(witness.receipt, Some(original));
                }
                let before_retry = fixture.state(&store).await?;
                let retry = local_edit(&store, &mut fixture, true).await?;
                assert_eq!(retry["duplicate"], true);
                assert_eq!(fixture.state(&store).await?, before_retry);
                probe::reopen(&store, &mut fixture, options.page_size).await?;
                Ok(())
            }
            .await;
            let closed = store.close().await;
            fixture.close()?;
            closed?;
            checked?;
        }
        Ok(())
    }
}
