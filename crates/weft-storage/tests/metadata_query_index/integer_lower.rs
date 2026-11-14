//! Integer lower-bound membership on the shared real SQLite/PostgreSQL Store contract.
use super::*;

const SEED: u64 = 26_819_649;

fn bound(operator: ItemPropertyOperator, value: i64) -> ItemPropertyFilter {
    ItemPropertyFilter {
        path: vec!["rating100".into()],
        operator,
        value: ItemScalar::Integer(value),
    }
}

fn matching(properties: Vec<ItemPropertyFilter>) -> ItemQuery {
    let mut filters = vec![eq(&["media_kind"], ItemScalar::String("video".into()))];
    filters.extend(properties);
    ItemQuery {
        scope: ItemQueryScope::All,
        predicate: ItemFilter {
            types: vec!["Work".into()],
            properties: filters,
        }
        .into(),
        order: vec![ItemQueryOrder::Shuffle { seed: SEED }],
    }
}

fn shuffled(mut ids: Vec<String>) -> Vec<String> {
    ids.sort_by_cached_key(|id| {
        (
            Md5::digest(format!("weft-item-shuffle-v1:{SEED:016x}:{id}")),
            id.clone(),
        )
    });
    ids
}

async fn check_result(
    store: &Store,
    key: &ItemSpaceKey,
    query: &ItemQuery,
    expected: Vec<String>,
    limit: u32,
) {
    let expected = shuffled(expected);
    let scope = ItemSelectionScope {
        selection: ItemSelection::Query {
            query: query.clone(),
        },
        groups: vec![],
        unit_predicate: ItemPredicate::default(),
        generation: "integer-lower".into(),
    };
    for mode in [
        DateCountMode::Exact,
        DateCountMode::Threshold { threshold: 2 },
        DateCountMode::Threshold {
            threshold: expected.len() as u32,
        },
    ] {
        let count = expected.len() as u64;
        let want = match mode {
            DateCountMode::Exact => DateCount {
                value: count,
                exact: true,
            },
            DateCountMode::Threshold { threshold } => DateCount {
                value: count.min(u64::from(threshold) + 1),
                exact: count <= u64::from(threshold),
            },
        };
        assert_eq!(
            store
                .item_selection_count_at(
                    key,
                    &ItemReadPoint::Current,
                    &ItemSelectionCountRequest {
                        scope: scope.clone(),
                        mode,
                    },
                )
                .await
                .unwrap(),
            want,
            "{query:?} {mode:?}"
        );
    }
    // All public entry points must produce every unique owner in the same
    // independently computed Shuffle order, including an empty terminal page.
    for selection in [0, 1, 2] {
        let mut after = String::new();
        let mut offset = 0;
        for page_index in 0..=expected.len().div_ceil(limit as usize) {
            let (actual, through, has_more) = if selection == 2 {
                let result = store
                    .item_query_page(
                        key,
                        &ItemQueryPageRequest {
                            query: query.clone(),
                            after: after.clone(),
                            limit,
                            paths: vec![],
                        },
                    )
                    .await
                    .unwrap();
                assert_eq!(result.total, expected.len() as u64);
                (
                    result
                        .page
                        .entries
                        .into_iter()
                        .map(|entry| entry.item.id)
                        .collect::<Vec<_>>(),
                    result.page.through,
                    result.page.has_more,
                )
            } else if selection == 1 {
                let page = store
                    .item_selection_members_at(
                        key,
                        &ItemReadPoint::Current,
                        &ItemSelectionMemberRequest {
                            scope: scope.clone(),
                            order: query.order.clone(),
                            after: after.clone(),
                            limit,
                        },
                    )
                    .await
                    .unwrap();
                (
                    page.entries
                        .into_iter()
                        .map(|item| item.id)
                        .collect::<Vec<_>>(),
                    page.through,
                    page.has_more,
                )
            } else {
                let page = store.item_query(key, query, &after, limit).await.unwrap();
                assert!(page.entries.iter().all(|entry| entry.edge.is_none()));
                (
                    page.entries
                        .into_iter()
                        .map(|entry| entry.item.id)
                        .collect::<Vec<_>>(),
                    page.through,
                    page.has_more,
                )
            };
            let end = (offset + limit as usize).min(expected.len());
            assert_eq!(
                actual,
                expected[offset..end],
                "selection={selection}: {query:?}"
            );
            assert_eq!(has_more, end < expected.len());
            if actual.is_empty() {
                if page_index > 0 {
                    assert_eq!(through, after);
                }
            } else {
                assert_ne!(through, after);
            }
            after = through;
            offset = end;
        }
        assert_eq!(offset, expected.len());
    }
}

async fn work_contract(store: &Store) {
    use ItemPropertyOperator::{Gt, Gte, Lte};

    let key = space("integer-lower-work");
    let mut mutations = vec![
        definition("media_kind", true),
        definition("rating100", true),
    ];
    for (name, rating) in [
        ("below", json!(59)),
        ("boundary", json!(60)),
        ("above", json!(61)),
        ("split", json!([10, 100])),
        ("many", json!([[60, 61], 60, 100])),
        ("float", json!(60.5)),
        ("null", Value::Null),
    ] {
        mutations.push(create(
            name,
            name,
            &["Work"],
            json!({"media_kind":"video", "rating100":rating}),
        ));
    }
    mutations.extend([
        create(
            "gallery",
            "gallery",
            &["Work"],
            json!({"media_kind":"gallery", "rating100":100}),
        ),
        create(
            "other",
            "other",
            &["Other"],
            json!({"media_kind":"video", "rating100":100}),
        ),
        create(
            "missing",
            "missing",
            &["Work"],
            json!({"media_kind":"video"}),
        ),
        create(
            "dead",
            "dead",
            &["Work"],
            json!({"media_kind":"video", "rating100":100}),
        ),
        link(
            "edge",
            "missing",
            "other",
            "contains",
            json!({"media_kind":"video", "rating100":100}),
        ),
        ItemMutation::Delete {
            item: ItemRef::Temp("dead".into()),
        },
    ]);
    let made = store
        .item_mutate(&key, "seed", None, &mutations)
        .await
        .unwrap();
    for (properties, names) in [
        (
            vec![bound(Gte, 60)],
            vec!["boundary", "above", "split", "many"],
        ),
        (vec![bound(Gt, 60)], vec!["above", "split", "many"]),
        // Independent EXISTS witnesses keep [10, 100] even though no value
        // satisfies both bounds; repeated qualifying values never duplicate it.
        (vec![bound(Gte, 60), bound(Lte, 20)], vec!["split"]),
        (vec![bound(Gt, 100)], vec![]),
    ] {
        check_result(
            store,
            &key,
            &matching(properties),
            names
                .iter()
                .map(|name| made.created_items[*name].clone())
                .collect(),
            1,
        )
        .await;
    }
}

async fn raw_cardinality_contract(store: &Store) {
    use ItemPropertyOperator::{Gte, Lte};

    let key = space("integer-lower-raw-cardinality");
    // 130 owners, each with 32 distinct values: 4160 raw Property rows. These
    // cases cross the raw-row budget while staying far below 4096 owners.
    const OWNERS: usize = 130;
    const VALUES: usize = 32;
    const RAW: usize = OWNERS * VALUES;
    let mut mutations = vec![
        definition("media_kind", true),
        definition("rating100", true),
    ];
    for index in 0..OWNERS {
        let name = format!("work-{index}");
        let values: Vec<_> = (0..VALUES)
            .map(|offset| 60 + index * VALUES + offset)
            .collect();
        mutations.push(create(
            &name,
            &name,
            &["Work"],
            json!({"media_kind":"video", "rating100":values}),
        ));
    }
    let made = store
        .item_mutate(&key, "seed", None, &mutations)
        .await
        .unwrap();
    let ids = |start: usize| -> Vec<String> {
        (start..OWNERS)
            .map(|index| made.created_items[&format!("work-{index}")].clone())
            .collect()
    };
    for raw_rows in [4095, 4096, 4097, RAW] {
        let first_value = RAW - raw_rows;
        // At 4095/4096 rows there are 128 owners; at 4097 there are 129.
        // The complete 4160-row query requires a full 128-owner page and a
        // continuation. A truncated raw candidate cannot return all 130.
        check_result(
            store,
            &key,
            &matching(vec![bound(Gte, (60 + first_value) as i64)]),
            ids(first_value / VALUES),
            128,
        )
        .await;
    }
    // Exercise the complete Type and Time fallback paths with the same raw
    // overflow, in addition to the production query's Eq fallback above.
    let mut typed = matching(vec![bound(Gte, 60)]);
    query_filter(&mut typed).properties.remove(0);
    check_result(store, &key, &typed, ids(0), 128).await;
    query_filter(&mut typed).properties.push(bound(Lte, 60));
    check_result(
        store,
        &key,
        &typed,
        vec![made.created_items["work-0"].clone()],
        1,
    )
    .await;
}

async fn contract(url: &str) {
    let store = Store::open(url).await.unwrap();
    work_contract(&store).await;
    raw_cardinality_contract(&store).await;
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_integer_lower_work_and_raw_cardinality() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("integer-lower.sqlite").display()
    );
    contract(&url).await;
}

#[tokio::test]
async fn sqlite_selected_rating_range_uses_owner_keys_at_both_read_points() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = space("selected-rating-range");
    let item = |name, ty, media: &str, rating: Value| {
        create(
            name,
            name,
            &[ty],
            json!({"media_kind": media, "rating100": rating}),
        )
    };
    let made = store
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                definition("media_kind", true),
                definition("rating100", true),
                item("boundary", "Work", "video", json!(60)),
                item("split", "Work", "video", json!([10, 60, 100])),
                item("gallery", "Work", "gallery", json!(100)),
                item("other", "Other", "video", json!(100)),
            ],
        )
        .await
        .unwrap();
    let retained = store
        .item_retain_current(&key, "before-rating")
        .await
        .unwrap();
    let ids = &made.created_items;
    store
        .item_mutate(
            &key,
            "lower-rating",
            None,
            &[ItemMutation::SetProperty {
                item: ItemRef::Id(ids["split"].clone()),
                key: "rating100".into(),
                value: Some(json!(59)),
            }],
        )
        .await
        .unwrap();

    let query = matching(vec![bound(ItemPropertyOperator::Gte, 60)]);
    for (point, expected) in [
        (ItemReadPoint::Current, vec![ids["boundary"].clone()]),
        (
            ItemReadPoint::Retained(retained.clone()),
            vec![ids["boundary"].clone(), ids["split"].clone()],
        ),
    ] {
        let page = store
            .item_query_at(&key, &point, &query, "", 2)
            .await
            .unwrap();
        assert!(!page.has_more);
        assert_eq!(
            page.entries
                .into_iter()
                .map(|entry| entry.item.id)
                .collect::<Vec<_>>(),
            shuffled(expected),
        );
        let plan = store
            .item_query_explain_at(&key, &point, &query, "", 2)
            .await
            .unwrap();
        let current = matches!(point, ItemReadPoint::Current);
        if current {
            assert!(plan.iter().any(|row| row.starts_with("SEARCH range_property ")
                && row.contains("weft_item_property_value_prefix (space_id=? AND path_id=? AND value_kind=? AND value_key>?)")),
                "global lower bound: {plan:#?}");
        }
        // Both equality and range use fp. A good equality seek cannot excuse
        // a scan or a value-only seek for the range in either native table.
        let probes: Vec<_> = plan
            .iter()
            .filter(|row| row.split_ascii_whitespace().nth(1) == Some("fp"))
            .collect();
        assert!(
            probes.iter().all(|row| row.starts_with("SEARCH fp ")
                && row.contains("space_id=?")
                && row.contains("owner_key=?")),
            "correlated witnesses must seek the owner: {plan:#?}"
        );
        let history = probes
            .iter()
            .filter(|row| row.contains("weft_item_property_history_"))
            .count();
        assert_eq!(
            probes.len() - history,
            2,
            "missing current equality or range witness: {plan:#?}"
        );
        assert_eq!(
            history,
            if current { 0 } else { 2 },
            "missing retained equality or range witness: {plan:#?}"
        );
    }
    store.item_release_retained(&retained).await.unwrap();
    store.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_integer_lower_work_and_raw_cardinality() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    Store::migrate(&url).await.unwrap();
    contract(&url).await;
}
