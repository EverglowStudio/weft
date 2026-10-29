use super::support::*;
use serde_json::json;
use weft_storage::{Store, items::*};

pub async fn schema_fanout(store: &Store) {
    let fixture = graph(store, "schema-fanout").await;
    let key = &fixture.key;
    let enabled = store.item_retain_current(key, "enabled").await.unwrap();
    let enabled_point = ItemReadPoint::Retained(enabled.clone());
    let matching = matching("work", "category", ItemScalar::String("alpha".into()));
    let groups = groups(scope(query("work")), "category", 128);
    let date_members = date_members(dates(query("work")), 128);
    // Only definitions change: none of their already-existing users are edited.
    apply(
        store,
        key,
        "disable-indexes",
        &[
            set(
                fixture.id("index-category"),
                SCHEMA_DEFINITION_PROPERTY,
                json!(definition("category", false)),
            ),
            set(
                fixture.id("index-when_day"),
                SCHEMA_DEFINITION_PROPERTY,
                json!(definition("when_day", false)),
            ),
        ],
    )
    .await;
    let disabled = store.item_retain_current(key, "disabled").await.unwrap();
    let disabled_point = ItemReadPoint::Retained(disabled.clone());
    assert_eq!(
        list_titles(
            &store
                .item_query_at(key, &enabled_point, &matching, "", 128)
                .await
                .unwrap()
        ),
        ["a"]
    );
    assert_eq!(
        store
            .item_selection_groups_at(key, &enabled_point, &groups)
            .await
            .unwrap()
            .entries,
        [scalar("alpha"), scalar("beta"), scalar("charlie")]
    );
    assert_eq!(
        store
            .item_date_members_at(key, &enabled_point, &date_members)
            .await
            .unwrap()
            .entries
            .len(),
        3
    );
    assert_eq!(
        store.item_query(key, &matching, "", 128).await,
        Err(ItemError::PropertyNotIndexed {
            property: "category".into()
        })
    );
    assert_eq!(
        store.item_selection_groups(key, &groups).await,
        Err(ItemError::PropertyNotIndexed {
            property: "category".into()
        })
    );
    assert_eq!(
        store.item_date_members(key, &date_members).await,
        Err(ItemError::PropertyNotIndexed {
            property: "when_day".into()
        })
    );

    apply(
        store,
        key,
        "enable-indexes",
        &[
            set(
                fixture.id("index-category"),
                SCHEMA_DEFINITION_PROPERTY,
                json!(definition("category", true)),
            ),
            set(
                fixture.id("index-when_day"),
                SCHEMA_DEFINITION_PROPERTY,
                json!(definition("when_day", true)),
            ),
        ],
    )
    .await;
    assert_eq!(
        list_titles(&store.item_query(key, &matching, "", 128).await.unwrap()),
        ["a"]
    );
    // A newer definition cannot retroactively admit a query on the disabled input.
    assert_eq!(
        store
            .item_query_at(key, &disabled_point, &matching, "", 128)
            .await,
        Err(ItemError::PropertyNotIndexed {
            property: "category".into()
        })
    );
    assert_eq!(
        store
            .item_selection_groups_at(key, &disabled_point, &groups)
            .await,
        Err(ItemError::PropertyNotIndexed {
            property: "category".into()
        })
    );
    assert_eq!(
        store
            .item_date_members_at(key, &disabled_point, &date_members)
            .await,
        Err(ItemError::PropertyNotIndexed {
            property: "when_day".into()
        })
    );
    assert_eq!(
        list_titles(
            &store
                .item_query_at(key, &enabled_point, &matching, "", 128)
                .await
                .unwrap()
        ),
        ["a"]
    );
    assert!(
        !store
            .item_query_explain_at(key, &enabled_point, &matching, "", 1)
            .await
            .unwrap()
            .is_empty()
    );
    let raw = ItemPropertyReadRequest {
        owners: vec![ItemPropertyOwner::Item {
            id: fixture.id("a").into(),
        }],
        paths: vec![vec!["category".into()]],
        expected: disabled.version.clone(),
    };
    assert_eq!(
        store
            .item_properties_at(key, &disabled_point, &raw)
            .await
            .unwrap()
            .entries[0]
            .values[0]
            .value,
        Some(json!("alpha"))
    );
    store.item_release_retained(&enabled).await.unwrap();
    store.item_release_retained(&disabled).await.unwrap();
    assert!(prune_all(store, key, 128).await > 0);
    reference_units(store).await;
}

async fn reference_units(store: &Store) {
    let key = space("reference-units");
    let seed = apply(
        store,
        &key,
        "seed",
        &[
            index("when_day", true),
            create(
                "ref-definition",
                &[PROPERTY_SCHEMA_TYPE],
                json!({"definition": ItemPropertyDefinition {
                    name: "unit".into(), value_index: true, value_type: ItemSchemaValueType::Ref,
                    cardinality: ItemSchemaCardinality::One, ref_types: vec!["work".into()],
                }}),
            ),
            create("old-unit", &["work"], json!({"when_day": 0})),
            create("new-unit", &["work"], json!({"when_day": 731})),
        ],
    )
    .await;
    let old_unit = &seed.created_items["old-unit"];
    let new_unit = &seed.created_items["new-unit"];
    let asset = apply(
        store,
        &key,
        "asset",
        &[create(
            "asset",
            &["asset"],
            json!({"unit": old_unit, "marker": {}}),
        )],
    )
    .await;
    let input = store.item_retain_current(&key, "reader").await.unwrap();
    let point = ItemReadPoint::Retained(input.clone());
    apply(
        store,
        &key,
        "retarget",
        &[
            set(&asset.created_items["asset"], "unit", json!(new_unit)),
            ItemMutation::SetProperty {
                item: ItemRef::Id(asset.created_items["asset"].clone()),
                key: "marker".into(),
                value: None,
            },
            set(old_unit, "when_day", json!(1461)),
        ],
    )
    .await;
    let mut selection = dates(query("asset"));
    selection.unit = DateUnitSelector::Ref {
        path: vec!["unit".into()],
        target_predicate: query("work").predicate,
    };
    let request = date_members(selection.clone(), 128);
    let old = store
        .item_date_members_at(&key, &point, &request)
        .await
        .unwrap();
    assert_eq!(old.entries.len(), 1);
    assert_eq!(old.entries[0].item.id, *old_unit);
    assert_eq!(
        store
            .item_date_members(&key, &request)
            .await
            .unwrap()
            .entries[0]
            .item
            .id,
        *new_unit
    );
    assert_eq!(
        store
            .item_date_groups_at(&key, &point, &date_groups(selection, 128))
            .await
            .unwrap()
            .entries,
        [DateGroupKey::Year { year: 1970 }]
    );
    let present = ItemQuery {
        predicate: ItemPredicate::And {
            predicates: vec![
                query("asset").predicate,
                ItemPredicate::PropertyState {
                    property: "marker".into(),
                    state: ItemPropertyState::Present,
                },
            ],
        },
        ..query("asset")
    };
    assert_eq!(
        store
            .item_query_at(&key, &point, &present, "", 128)
            .await
            .unwrap()
            .entries
            .len(),
        1
    );
    assert!(
        store
            .item_query(&key, &present, "", 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    store.item_release_retained(&input).await.unwrap();
    assert!(prune_all(store, &key, 128).await > 0);
}

pub async fn repeated_flush(store: &Store) {
    let key = space("repeated-flush");
    let seed = apply(
        store,
        &key,
        "seed",
        &[
            index("score", true),
            create("old", &["work"], json!({"score": 0})),
        ],
    )
    .await;
    let id = &seed.created_items["old"];
    let input = store.item_retain_current(&key, "before").await.unwrap();
    let point = ItemReadPoint::Retained(input.clone());
    let changes = [
        title(id, "intermediate"),
        set(id, "score", json!(1)),
        ItemMutation::Delete {
            item: ItemRef::Id(id.clone()),
        },
        ItemMutation::Restore {
            item: ItemRef::Id(id.clone()),
        },
        title(id, "final"),
        set(id, "score", json!(2)),
        create("fresh", &["work"], json!({"score": 3})),
        ItemMutation::SetTitle {
            item: ItemRef::Temp("fresh".into()),
            title: "fresh-final".into(),
        },
    ];
    let committed = apply(store, &key, "many-flushes", &changes).await;
    assert_eq!(committed.state.change_head, seed.state.change_head + 1);
    let current = store.item_get(&key, id).await.unwrap().unwrap();
    assert_eq!(current.summary.title, "final");
    assert!(current.summary.alive);
    assert_eq!(current.properties["score"], json!(2));
    let old = store.item_get_at(&key, &point, id).await.unwrap().unwrap();
    assert_eq!(old.summary.title, "old");
    assert!(old.summary.alive);
    assert_eq!(old.properties["score"], json!(0));
    assert!(
        store
            .item_get_at(&key, &point, &committed.created_items["fresh"])
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store
            .item_get(&key, &committed.created_items["fresh"])
            .await
            .unwrap()
            .unwrap()
            .summary
            .title,
        "fresh-final"
    );
    assert_eq!(
        list_titles(
            &store
                .item_query_at(
                    &key,
                    &point,
                    &matching("work", "score", ItemScalar::Integer(0)),
                    "",
                    128
                )
                .await
                .unwrap()
        ),
        ["old"]
    );
    assert!(
        store
            .item_query_at(
                &key,
                &point,
                &matching("work", "score", ItemScalar::Integer(1)),
                "",
                128
            )
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    let after = store.item_retain_current(&key, "after").await.unwrap();
    let after_point = ItemReadPoint::Retained(after.clone());
    let retry = apply(store, &key, "many-flushes", &changes).await;
    assert!(retry.receipt.duplicate);
    assert_eq!(retry.state, committed.state);
    assert_eq!(retry.created_items, committed.created_items);

    let rejected = store
        .item_mutate(
            &key,
            "must-rollback",
            None,
            &[
                title(id, "must-not-leak"),
                set(id, "score", json!(99)),
                create("ghost", &["work"], json!({})),
                ItemMutation::SetFile {
                    item: ItemRef::Id(id.clone()),
                    file: ItemFile {
                        hash: "a".repeat(64),
                        size: 1,
                        media_type: "application/octet-stream".into(),
                    },
                },
            ],
        )
        .await;
    assert_eq!(rejected, Err(ItemError::InvalidMutation));
    assert_eq!(store.item_state(&key).await.unwrap(), committed.state);
    assert_eq!(
        store.item_get(&key, id).await.unwrap(),
        Some(current.clone())
    );
    assert_eq!(
        store.item_get_at(&key, &after_point, id).await.unwrap(),
        Some(current)
    );
    assert_eq!(
        store.item_get_at(&key, &point, id).await.unwrap(),
        Some(old)
    );
    assert_eq!(
        list_titles(
            &store
                .item_query(&key, &query("work"), "", 128)
                .await
                .unwrap()
        ),
        ["final", "fresh-final"]
    );
    store.item_release_retained(&input).await.unwrap();
    store.item_release_retained(&after).await.unwrap();
    assert!(prune_all(store, &key, 128).await > 0);
}

pub async fn borrowed_transactions(store: &Store) {
    let key = space("borrowed");
    let seed = apply(store, &key, "seed", &[create("old", &["work"], json!({}))]).await;
    let id = &seed.created_items["old"];
    let changes = [title(id, "committed"), create("new", &["work"], json!({}))];
    let tx = fenced(store).await;
    let abandoned = Store::item_retain_current_in_transaction(&tx, &key, "rolled-back-owner")
        .await
        .unwrap();
    let reader = Store::item_retain_existing_in_transaction(&tx, &abandoned, "rolled-back-reader")
        .await
        .unwrap();
    let pending = store
        .item_mutate_in_transaction(&tx, &key, "write", None, &changes)
        .await
        .unwrap();
    assert_eq!(
        Store::item_state_in_transaction(&tx, &key).await.unwrap(),
        pending.state
    );
    Store::item_release_retained_in_transaction(&tx, &reader)
        .await
        .unwrap();
    assert_eq!(
        Store::item_prune_retained_in_transaction(&tx, &key, 1)
            .await
            .unwrap()
            .removed_rows,
        0
    );
    tx.rollback().await.unwrap();
    assert_eq!(store.item_state(&key).await.unwrap(), seed.state);
    assert!(
        store
            .item_get(&key, &pending.created_items["new"])
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store
            .item_get_at(&key, &ItemReadPoint::Retained(abandoned), id)
            .await,
        Err(ItemError::StaleVersion)
    );
    assert_eq!(prune_all(store, &key, 128).await, 0);

    let tx = fenced(store).await;
    let input = Store::item_retain_current_in_transaction(&tx, &key, "published")
        .await
        .unwrap();
    let committed = store
        .item_mutate_in_transaction(&tx, &key, "write", None, &changes)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let point = ItemReadPoint::Retained(input.clone());
    assert_eq!(input.version, ItemReadVersion::from(&seed.state));
    assert_eq!(
        store
            .item_get_at(&key, &point, id)
            .await
            .unwrap()
            .unwrap()
            .summary
            .title,
        "old"
    );
    assert_eq!(
        store
            .item_get(&key, id)
            .await
            .unwrap()
            .unwrap()
            .summary
            .title,
        "committed"
    );
    assert!(
        apply(store, &key, "write", &changes)
            .await
            .receipt
            .duplicate
    );
    assert_eq!(store.item_state(&key).await.unwrap(), committed.state);

    // Both release and actual pruning are part of the caller's rollback boundary.
    let tx = fenced(store).await;
    Store::item_release_retained_in_transaction(&tx, &input)
        .await
        .unwrap();
    let pruned = Store::item_prune_retained_in_transaction(&tx, &key, 1)
        .await
        .unwrap();
    assert_eq!(pruned.removed_rows, 1);
    tx.rollback().await.unwrap();
    assert_eq!(
        store
            .item_get_at(&key, &point, id)
            .await
            .unwrap()
            .unwrap()
            .summary
            .title,
        "old"
    );
    let tx = fenced(store).await;
    let reader = Store::item_retain_existing_in_transaction(&tx, &input, "committed-reader")
        .await
        .unwrap();
    Store::item_release_retained_in_transaction(&tx, &input)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(
        store.item_get_at(&key, &point, id).await,
        Err(ItemError::StaleVersion)
    );
    assert_eq!(
        store
            .item_get_at(&key, &ItemReadPoint::Retained(reader.clone()), id)
            .await
            .unwrap()
            .unwrap()
            .summary
            .title,
        "old"
    );
    store.item_release_retained(&reader).await.unwrap();
    assert!(prune_all(store, &key, 128).await > 0);
}
