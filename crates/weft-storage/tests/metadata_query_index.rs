//! The query/index contract runs unchanged on SQLite and an isolated real PostgreSQL store.
#![cfg(not(target_arch = "wasm32"))]

mod item_query_support;
#[allow(
    dead_code,
    reason = "This target uses only the physical-key fixture helpers."
)]
mod item_support;
#[path = "item_support/shuffle.rs"]
mod shuffle;
use item_query_support::*;
#[path = "metadata_query_index/bounded_reach.rs"]
mod bounded_reach;
#[path = "metadata_query_index/composition.rs"]
mod composition;
#[path = "metadata_query_index/integer_lower.rs"]
mod integer_lower;
#[path = "metadata_query_index/integer_upper.rs"]
mod integer_upper;
#[path = "metadata_query_index/time_keys.rs"]
mod time_keys;

use serde_json::{Value, json};
use std::collections::BTreeSet;
use weft_storage::{Store, items::*};

fn space(name: &str) -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "metadata-query-index".into(),
        workspace_id: format!("{name}-{}", uuid::Uuid::now_v7()),
    }
}

fn query(scope: ItemQueryScope) -> ItemQuery {
    ItemQuery {
        scope,
        predicate: ItemPredicate::And {
            predicates: vec![ItemPredicate::Filter {
                filter: ItemFilter::default(),
            }],
        },
        order: vec![],
    }
}

fn create(name: &str, title: &str, types: &[&str], properties: Value) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.into(),
        kind: ItemContentKind::Metadata,
        types: types.iter().map(|value| (*value).into()).collect(),
        title: title.into(),
        properties: serde_json::from_value(properties).unwrap(),
        file: None,
    }
}

fn definition(name: &str, value_index: bool) -> ItemMutation {
    create(
        &format!("schema-{name}"),
        name,
        &[PROPERTY_SCHEMA_TYPE],
        json!({"definition": {
            "name": name, "value_index": value_index, "value_type": "any", "cardinality": "one", "ref_types": []
        }}),
    )
}

fn link(name: &str, parent: &str, child: &str, relation: &str, properties: Value) -> ItemMutation {
    ItemMutation::Link {
        temp_id: name.into(),
        parent: ItemRef::Temp(parent.into()),
        child: ItemRef::Temp(child.into()),
        relation: relation.into(),
        types: vec!["proof".into()],
        name: name.into(),
        properties: serde_json::from_value(properties).unwrap(),
        order: ItemOrderTarget::End,
    }
}

fn eq(path: &[&str], value: ItemScalar) -> ItemPropertyFilter {
    ItemPropertyFilter {
        path: path.iter().map(|value| (*value).into()).collect(),
        operator: ItemPropertyOperator::Eq,
        value,
    }
}

fn clause(
    relation: &str,
    direction: ItemRelationDirection,
    targets: Vec<String>,
    mode: ItemRelationMatch,
) -> ItemRelationFilter {
    ItemRelationFilter {
        relation: relation.into(),
        direction,
        targets,
        mode,
        edge_predicate: ItemEdgePredicate::default(),
    }
}

async fn pages(
    store: &Store,
    key: &ItemSpaceKey,
    query: &ItemQuery,
    sizes: &[u32],
) -> Vec<ItemEntry> {
    let mut result = vec![];
    let mut after = String::new();
    for index in 0..1024 {
        let limit = sizes[index % sizes.len()];
        let page = store.item_query(key, query, &after, limit).await.unwrap();
        assert!(page.entries.len() <= limit as usize);
        assert!(page.through.len() <= 4096);
        if !page.entries.is_empty() {
            assert_ne!(after, page.through);
        }
        result.extend(page.entries);
        if !page.has_more {
            let tail = store
                .item_query(key, query, &page.through, 128)
                .await
                .unwrap();
            assert!(tail.entries.is_empty());
            assert!(!tail.has_more);
            assert_eq!(tail.through, page.through);
            return result;
        }
        after = page.through;
    }
    panic!("bounded fixture failed to finish pagination");
}

async fn nodes(store: &Store, key: &ItemSpaceKey, query: &ItemQuery, sizes: &[u32]) -> Vec<String> {
    let rows = pages(store, key, query, sizes).await;
    assert!(rows.iter().all(|entry| entry.edge.is_none()));
    let ids: Vec<_> = rows.into_iter().map(|entry| entry.item.id).collect();
    assert_eq!(
        ids.iter().collect::<BTreeSet<_>>().len(),
        ids.len(),
        "duplicate Item"
    );
    ids
}

async fn assert_set(store: &Store, key: &ItemSpaceKey, query: &ItemQuery, expected: Vec<String>) {
    let actual = nodes(store, key, query, &[1, 2, 3]).await;
    let mut expected = expected;
    expected.sort();
    assert_eq!(actual, expected);
}

fn reachable(root: &str, depth: ItemQueryDepth, include_self: bool) -> ItemQuery {
    query(ItemQueryScope::Reachable {
        root: root.into(),
        relation: "contains".into(),
        direction: ItemRelationDirection::Outgoing,
        depth,
        include_self,
    })
}

async fn reachable_contract(store: &Store) {
    let key = space("reachable");
    let mut mutations: Vec<_> = ["root", "a", "b", "c", "dead", "hidden", "other"]
        .into_iter()
        .map(|name| create(name, name, &["node"], json!({})))
        .collect();
    for (name, parent, child) in [
        ("ra", "root", "a"),
        ("rb", "root", "b"),
        ("ac", "a", "c"),
        ("bc", "b", "c"),
        ("ac2", "a", "c"),
        ("ca", "c", "a"),
        ("cr", "c", "root"),
        ("rr", "root", "root"),
        ("rd", "root", "dead"),
        ("dh", "dead", "hidden"),
    ] {
        mutations.push(link(name, parent, child, "contains", json!({})));
    }
    mutations.push(link(
        "other-relation",
        "root",
        "other",
        "unrelated",
        json!({}),
    ));
    mutations.push(ItemMutation::Delete {
        item: ItemRef::Temp("dead".into()),
    });
    let made = store
        .item_mutate(&key, "seed", None, &mutations)
        .await
        .unwrap();
    let ids = &made.created_items;
    for (depth, include_self, names) in [
        (ItemQueryDepth::UpTo { hops: 0 }, false, vec![]),
        (ItemQueryDepth::UpTo { hops: 0 }, true, vec!["root"]),
        (ItemQueryDepth::UpTo { hops: 1 }, false, vec!["a", "b"]),
        (ItemQueryDepth::UpTo { hops: 2 }, false, vec!["a", "b", "c"]),
        (
            ItemQueryDepth::UpTo { hops: 64 },
            true,
            vec!["root", "a", "b", "c"],
        ),
        (ItemQueryDepth::All, false, vec!["a", "b", "c"]),
        (ItemQueryDepth::All, true, vec!["root", "a", "b", "c"]),
    ] {
        assert_set(
            store,
            &key,
            &reachable(&ids["root"], depth, include_self),
            names.iter().map(|name| ids[*name].clone()).collect(),
        )
        .await;
    }
    let incoming = query(ItemQueryScope::Reachable {
        root: ids["root"].clone(),
        relation: "contains".into(),
        direction: ItemRelationDirection::Incoming,
        depth: ItemQueryDepth::UpTo { hops: 1 },
        include_self: false,
    });
    assert_set(store, &key, &incoming, vec![ids["c"].clone()]).await;
    let missing = reachable(&uuid::Uuid::now_v7().to_string(), ItemQueryDepth::All, true);
    assert_set(store, &key, &missing, vec![]).await;
    assert_set(
        store,
        &key,
        &reachable(&ids["dead"], ItemQueryDepth::All, true),
        vec![],
    )
    .await;
    assert_eq!(
        store
            .item_query(
                &key,
                &reachable(&ids["root"], ItemQueryDepth::UpTo { hops: 65 }, true),
                "",
                1
            )
            .await,
        Err(ItemError::InvalidPage)
    );
    let scope = reachable(&ids["root"], ItemQueryDepth::All, false);
    assert!(
        !store
            .item_query_explain(&key, &scope, "", 2)
            .await
            .unwrap()
            .is_empty()
    );
    store
        .item_mutate(
            &key,
            "hide-a",
            None,
            &[ItemMutation::Delete {
                item: ItemRef::Id(ids["a"].clone()),
            }],
        )
        .await
        .unwrap();
    assert_set(
        store,
        &key,
        &scope,
        vec![ids["b"].clone(), ids["c"].clone()],
    )
    .await;
    store
        .item_mutate(
            &key,
            "unlink-b",
            None,
            &[ItemMutation::Unlink {
                edge_id: made.created_edges["rb"].clone(),
            }],
        )
        .await
        .unwrap();
    assert_set(store, &key, &scope, vec![]).await;
    store
        .item_mutate(
            &key,
            "hide-root",
            None,
            &[ItemMutation::Delete {
                item: ItemRef::Id(ids["root"].clone()),
            }],
        )
        .await
        .unwrap();
    assert_set(
        store,
        &key,
        &reachable(&ids["root"], ItemQueryDepth::All, true),
        vec![],
    )
    .await;

    let key = space("deep");
    let mut mutations = vec![definition("score", true)];
    for index in 0..=70 {
        mutations.push(create(
            &format!("n{index}"),
            &format!("n{index}"),
            if index == 70 { &["leaf"] } else { &["branch"] },
            json!({"score": index}),
        ));
        if index > 0 {
            mutations.push(link(
                &format!("e{index}"),
                &format!("n{}", index - 1),
                &format!("n{index}"),
                "contains",
                json!({}),
            ));
        }
    }
    mutations.push(link("cycle", "n70", "n0", "contains", json!({})));
    mutations.push(link("duplicate-path", "n69", "n70", "contains", json!({})));
    let made = store
        .item_mutate(&key, "seed", None, &mutations)
        .await
        .unwrap();
    let mut scope = reachable(&made.created_items["n0"], ItemQueryDepth::All, false);
    assert_set(
        store,
        &key,
        &scope,
        (1..=70)
            .map(|index| made.created_items[&format!("n{index}")].clone())
            .collect(),
    )
    .await;
    for order in [
        ItemQueryOrder::Title {
            direction: ItemSortDirection::Desc,
        },
        ItemQueryOrder::Time {
            path: vec!["score".into()],
            direction: ItemSortDirection::Desc,
        },
        ItemQueryOrder::Shuffle { seed: u64::MAX },
    ] {
        let mut expected: Vec<_> = (1..=70).collect();
        expected.sort_by(|a, b| {
            let a_id = &made.created_items[&format!("n{a}")];
            let b_id = &made.created_items[&format!("n{b}")];
            let primary = match &order {
                ItemQueryOrder::Title { .. } => format!("n{b}").cmp(&format!("n{a}")),
                ItemQueryOrder::Time { .. } => b.cmp(a),
                ItemQueryOrder::Shuffle { seed } => {
                    let digest = |id: &str| shuffle::key(*seed, id);
                    digest(a_id).cmp(&digest(b_id))
                }
            };
            primary.then_with(|| a_id.cmp(b_id))
        });
        let mut ordered = scope.clone();
        ordered.order = vec![order];
        assert_eq!(
            nodes(store, &key, &ordered, &[1, 7, 128]).await,
            expected
                .iter()
                .map(|index| made.created_items[&format!("n{index}")].clone())
                .collect::<Vec<_>>()
        );
    }
    query_filter(&mut scope).types = vec!["leaf".into()];
    query_filter(&mut scope).properties = vec![eq(&["score"], ItemScalar::Integer(70))];
    assert_set(store, &key, &scope, vec![made.created_items["n70"].clone()]).await;
    if let ItemQueryScope::Reachable { depth, .. } = &mut scope.scope {
        *depth = ItemQueryDepth::UpTo { hops: 64 };
    }
    assert_set(store, &key, &scope, vec![]).await;
}

async fn relation_contract(store: &Store) {
    use ItemRelationDirection::{Incoming, Outgoing};
    use ItemRelationMatch::{All, Any, None as NoTargets};
    let key = space("relations");
    let mut mutations = vec![
        definition("rating", true),
        definition("role", true),
        definition("confirmed", true),
    ];
    let works = ["good", "split", "one", "banned", "none"];
    for name in works {
        mutations.push(create(
            name,
            name,
            &["work"],
            json!({"rating": [1, 1, 2, 1]}),
        ));
    }
    for name in ["a1", "a2", "t1", "t2", "ban", "deleted"] {
        mutations.push(create(name, name, &["target"], json!({})));
    }
    for (name, author, work, role, confirmed) in [
        ("ag", "a1", "good", "main", true),
        ("ag2", "a2", "good", "main", true),
        ("as1", "a1", "split", "main", false),
        ("as2", "a1", "split", "backup", true),
        ("ao", "a1", "one", "main", true),
        ("ab", "a1", "banned", "main", true),
    ] {
        mutations.push(link(
            name,
            author,
            work,
            "authored",
            json!({"role": role, "confirmed": confirmed}),
        ));
    }
    for (name, work, tag) in [
        ("g1", "good", "t1"),
        ("g1again", "good", "t1"),
        ("g2", "good", "t2"),
        ("gd", "good", "deleted"),
        ("s1", "split", "t1"),
        ("s2", "split", "t2"),
        ("o1", "one", "t1"),
        ("o1again", "one", "t1"),
        ("b1", "banned", "t1"),
        ("b2", "banned", "t2"),
        ("bb", "banned", "ban"),
    ] {
        mutations.push(link(name, work, tag, "tagged", json!({})));
    }
    mutations.push(ItemMutation::Delete {
        item: ItemRef::Temp("deleted".into()),
    });
    let made = store
        .item_mutate(&key, "seed", None, &mutations)
        .await
        .unwrap();
    let ids = &made.created_items;
    let mut base = query(ItemQueryScope::All);
    query_filter(&mut base).types = vec!["work".into()];
    query_filter(&mut base).properties = vec![eq(&["rating"], ItemScalar::Integer(1))];
    let all: Vec<_> = works.iter().map(|name| ids[*name].clone()).collect();
    assert_set(store, &key, &base, all.clone()).await;
    let mut combined = base.clone();
    let mut author = clause("authored", Incoming, vec![ids["a1"].clone()], Any);
    relation_edge_filter(&mut author).types = vec!["proof".into()];
    relation_edge_filter(&mut author).properties = vec![
        eq(&["role"], ItemScalar::String("main".into())),
        eq(&["confirmed"], ItemScalar::Bool(true)),
    ];
    query_set_relations(
        &mut combined,
        vec![
            author,
            clause(
                "tagged",
                Outgoing,
                vec![ids["t2"].clone(), ids["t1"].clone(), ids["t1"].clone()],
                All,
            ),
            clause("tagged", Outgoing, vec![ids["ban"].clone()], NoTargets),
        ],
    );
    assert_set(store, &key, &combined, vec![ids["good"].clone()]).await;
    for mode in [Any, All, NoTargets] {
        let mut q = base.clone();
        query_set_relations(&mut q, vec![clause("tagged", Outgoing, vec![], mode)]);
        assert_set(
            store,
            &key,
            &q,
            if mode == Any { vec![] } else { all.clone() },
        )
        .await;
        for target in [ids["deleted"].clone(), uuid::Uuid::now_v7().to_string()] {
            query_relation(&mut q, 0).targets = vec![target];
            assert_set(
                store,
                &key,
                &q,
                if mode == NoTargets {
                    all.clone()
                } else {
                    vec![]
                },
            )
            .await;
        }
    }
    let mut all_authors = base.clone();
    query_set_relations(
        &mut all_authors,
        vec![clause(
            "authored",
            Incoming,
            vec![ids["a1"].clone(), ids["a2"].clone()],
            All,
        )],
    );
    assert_set(store, &key, &all_authors, vec![ids["good"].clone()]).await;
    let mut children = query(ItemQueryScope::Children {
        parent: ids["a1"].clone(),
        relation: "authored".into(),
    });
    let occurrences = pages(store, &key, &children, &[1, 2]).await;
    assert_eq!(occurrences.len(), 5);
    assert!(occurrences.iter().all(|entry| entry.edge.is_some()));
    assert_eq!(
        occurrences
            .iter()
            .filter(|entry| entry.item.id == ids["split"])
            .count(),
        2
    );
    children.order = vec![ItemQueryOrder::Title {
        direction: ItemSortDirection::Asc,
    }];
    assert_eq!(
        store.item_query(&key, &children, "", 1).await,
        Err(ItemError::InvalidPage)
    );
    let mut parents = query(ItemQueryScope::Parents {
        child: ids["good"].clone(),
        relation: "authored".into(),
    });
    assert_eq!(pages(store, &key, &parents, &[1]).await.len(), 2);
    parents.order = vec![ItemQueryOrder::Shuffle { seed: 0 }];
    assert_eq!(
        store.item_query(&key, &parents, "", 1).await,
        Err(ItemError::InvalidPage)
    );
    query_edge_filter(&mut base).types.push("proof".into());
    assert_eq!(
        store.item_query(&key, &base, "", 1).await,
        Err(ItemError::InvalidPage)
    );
}

async fn ordering_contract(store: &Store) {
    let key = space("ordering");
    let mut mutations = vec![definition("when", true), definition("rating", true)];
    let titles = [
        "".into(),
        "A".into(),
        "a".into(),
        "é".into(),
        "e\u{301}".into(),
        "中文".into(),
        "😀".into(),
        "x".repeat(1023) + "a",
        "x".repeat(1023) + "b",
    ];
    let times = [
        (None, None),
        (Some(Value::Null), None),
        (Some(json!("123")), None),
        (Some(json!(1.5)), None),
        (Some(json!(u64::MAX)), None),
        (Some(json!(i64::MIN)), Some(i64::MIN)),
        (Some(json!(-1)), Some(-1)),
        (Some(json!(0)), Some(0)),
        (
            Some(json!(9_007_199_254_740_993_i64)),
            Some(9_007_199_254_740_993_i64),
        ),
        (
            Some(json!(9_007_199_254_740_994_i64)),
            Some(9_007_199_254_740_994_i64),
        ),
        (Some(json!(i64::MAX)), Some(i64::MAX)),
        (
            Some(json!([7, -3, -3, null, "wrong", u64::MAX, 1.5])),
            Some(-3),
        ),
        (Some(json!([null, "wrong", u64::MAX])), None),
    ];
    for index in 0..180 {
        let mut values = json!({"rating": [1, 1, 1]});
        if let Some(value) = &times[index % times.len()].0 {
            values["when"] = json!({"at": value});
        }
        mutations.push(create(
            &format!("n{index}"),
            &titles[index % titles.len()],
            &["sort", "common"],
            values,
        ));
    }
    // An excluded row sorts before most candidates, proving filtering precedes LIMIT.
    mutations.push(create(
        "excluded",
        "",
        &["common"],
        json!({"when": {"at": i64::MIN}, "rating": 1}),
    ));
    let made = store
        .item_mutate(&key, "seed", None, &mutations)
        .await
        .unwrap();
    let source: Vec<_> = (0..180)
        .map(|index| {
            (
                made.created_items[&format!("n{index}")].clone(),
                titles[index % titles.len()].clone(),
                times[index % times.len()].1,
            )
        })
        .collect();
    let mut base = query(ItemQueryScope::All);
    query_filter(&mut base).types = vec!["sort".into(), "common".into()];
    query_filter(&mut base).properties = vec![eq(&["rating"], ItemScalar::Integer(1))];
    let mut orders = vec![None];
    for direction in [ItemSortDirection::Asc, ItemSortDirection::Desc] {
        orders.push(Some(ItemQueryOrder::Title { direction }));
        orders.push(Some(ItemQueryOrder::Time {
            path: vec!["when".into(), "at".into()],
            direction,
        }));
    }
    orders.extend([0, 1, u64::MAX, 100_000_001].map(|seed| Some(ItemQueryOrder::Shuffle { seed })));
    for order in orders {
        let mut expected = source.clone();
        expected.sort_by(|a, b| {
            let direction = |value: std::cmp::Ordering, direction| {
                if direction == ItemSortDirection::Asc {
                    value
                } else {
                    value.reverse()
                }
            };
            let primary = match &order {
                None => std::cmp::Ordering::Equal,
                Some(ItemQueryOrder::Title { direction: sort }) => {
                    direction(a.1.as_bytes().cmp(b.1.as_bytes()), *sort)
                }
                Some(ItemQueryOrder::Time {
                    direction: sort, ..
                }) => match (a.2, b.2) {
                    (None, None) => std::cmp::Ordering::Equal,
                    (None, Some(_)) => std::cmp::Ordering::Greater,
                    (Some(_), None) => std::cmp::Ordering::Less,
                    (Some(a), Some(b)) => direction(a.cmp(&b), *sort),
                },
                Some(ItemQueryOrder::Shuffle { seed }) => {
                    // Independent from the SQL function, query builder and stored projections.
                    let digest = |id: &str| shuffle::key(*seed, id);
                    digest(&a.0).cmp(&digest(&b.0))
                }
            };
            primary.then_with(|| a.0.cmp(&b.0))
        });
        let expected: Vec<_> = expected.into_iter().map(|row| row.0).collect();
        let mut q = base.clone();
        q.order = order.into_iter().collect();
        assert_eq!(
            nodes(store, &key, &q, &[1, 2, 128]).await,
            expected,
            "{:?}",
            q.order
        );
        assert_eq!(
            nodes(store, &key, &q, &[128]).await,
            expected,
            "{:?}",
            q.order
        );
        assert!(
            !store
                .item_query_explain(&key, &q, "", 1)
                .await
                .unwrap()
                .is_empty()
        );
        let first = store.item_query(&key, &q, "", 1).await.unwrap();
        assert!(
            !store
                .item_query_explain(&key, &q, &first.through, 2)
                .await
                .unwrap()
                .is_empty()
        );
    }
    // A full title, not a bounded prefix, must be stored in the cursor. Escaped
    // UTF-8 titles still leave the wire cursor within its existing byte budget.
    let long = "\u{1}".repeat(MAX_ITEM_TITLE_BYTES);
    store
        .item_mutate(
            &key,
            "long-title",
            None,
            &[ItemMutation::SetTitle {
                item: ItemRef::Id(source[0].0.clone()),
                title: long,
            }],
        )
        .await
        .unwrap();
    base.order = vec![ItemQueryOrder::Title {
        direction: ItemSortDirection::Asc,
    }];
    let page = store.item_query(&key, &base, "", 128).await.unwrap();
    assert!(page.through.len() <= 4096);
    assert_eq!(
        nodes(store, &key, &base, &[1, 128]).await.len(),
        source.len()
    );
    assert_eq!(
        store
            .item_snapshot(&key, &source[0].0)
            .await
            .unwrap()
            .item
            .summary
            .title
            .len(),
        MAX_ITEM_TITLE_BYTES
    );
}

async fn cursor_and_admission_contract(store: &Store) {
    use ItemRelationDirection::{Incoming, Outgoing};
    use ItemRelationMatch::{Any, None as NoTargets};
    let key = space("cursor");
    let made = store
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                definition("rating", true),
                definition("role", true),
                definition("when", true),
                create(
                    "a",
                    "same",
                    &["node", "other"],
                    json!({"rating": [1, 1], "when": 2}),
                ),
                create(
                    "b",
                    "same",
                    &["node", "other"],
                    json!({"rating": 1, "when": 2}),
                ),
                create(
                    "c",
                    "same",
                    &["node", "other"],
                    json!({"rating": 1, "when": 2}),
                ),
            ],
        )
        .await
        .unwrap();
    let mut q = query(ItemQueryScope::All);
    query_filter(&mut q).types = vec!["node".into(), "other".into(), "node".into()];
    query_filter(&mut q).properties = vec![
        eq(&["rating"], ItemScalar::Unsigned(1)),
        eq(&["rating"], ItemScalar::Integer(1)),
    ];
    let target1 = uuid::Uuid::now_v7().to_string();
    let target2 = uuid::Uuid::now_v7().to_string();
    let mut evidence = clause(
        "tagged",
        Outgoing,
        vec![target2.clone(), target1.clone(), target1.clone()],
        NoTargets,
    );
    relation_edge_filter(&mut evidence).properties =
        vec![eq(&["role"], ItemScalar::String("main".into()))];
    query_set_relations(
        &mut q,
        vec![
            evidence.clone(),
            clause("another", Incoming, vec![], NoTargets),
            evidence,
        ],
    );
    let first = store.item_query(&key, &q, "", 1).await.unwrap();
    let mut normalized = q.clone();
    query_filter(&mut normalized).types = vec!["other".into(), "node".into()];
    query_filter(&mut normalized).properties = vec![eq(&["rating"], ItemScalar::Integer(1))];
    query_pop_relation(&mut normalized);
    query_relation(&mut normalized, 0).targets = vec![target1, target2];
    query_reverse_relations(&mut normalized);
    let remaining = store
        .item_query(&key, &normalized, &first.through, 128)
        .await
        .unwrap();
    assert_eq!(remaining.entries.len(), 2);
    assert!(!remaining.has_more);
    let other_space = space("different");
    assert_eq!(
        store.item_query(&other_space, &q, &first.through, 1).await,
        Err(ItemError::InvalidPage)
    );
    let mut changed = vec![];
    let mut value = q.clone();
    query_filter(&mut value).types = vec!["node".into()];
    changed.push(value);
    let mut value = q.clone();
    query_filter(&mut value).properties[0].value = ItemScalar::Integer(2);
    changed.push(value);
    let mut value = q.clone();
    query_relation(&mut value, 0).mode = Any;
    changed.push(value);
    let mut value = q.clone();
    query_relation(&mut value, 0).direction = Incoming;
    changed.push(value);
    let mut value = q.clone();
    query_relation(&mut value, 0).relation = "other".into();
    changed.push(value);
    let mut value = q.clone();
    query_relation(&mut value, 0)
        .targets
        .push(uuid::Uuid::now_v7().to_string());
    changed.push(value);
    let mut value = q.clone();
    relation_edge_filter(query_relation(&mut value, 0)).properties[0].value =
        ItemScalar::String("backup".into());
    changed.push(value);
    let mut value = q.clone();
    value.order = vec![ItemQueryOrder::Title {
        direction: ItemSortDirection::Asc,
    }];
    changed.push(value);
    let mut value = q.clone();
    value.scope = ItemQueryScope::Roots {
        relation: "tagged".into(),
    };
    changed.push(value);
    for value in changed {
        assert_eq!(
            store.item_query(&key, &value, &first.through, 1).await,
            Err(ItemError::InvalidPage)
        );
    }
    for after in [
        "{}".into(),
        "x".repeat(4097),
        json!({"fingerprint": "old", "id": made.created_items["a"], "position": null}).to_string(),
    ] {
        assert_eq!(
            store.item_query(&key, &q, &after, 1).await,
            Err(ItemError::InvalidPage)
        );
    }
    let mut bad_cursor: Value = serde_json::from_str(&first.through).unwrap();
    bad_cursor["version"] = json!(1);
    assert_eq!(
        store.item_query(&key, &q, &bad_cursor.to_string(), 1).await,
        Err(ItemError::InvalidPage)
    );
    let mut shuffled = q.clone();
    shuffled.order = vec![ItemQueryOrder::Shuffle { seed: u64::MAX }];
    let anchor = store.item_query(&key, &shuffled, "", 1).await.unwrap();
    shuffled.order = vec![ItemQueryOrder::Shuffle { seed: u64::MAX - 1 }];
    assert_eq!(
        store.item_query(&key, &shuffled, &anchor.through, 1).await,
        Err(ItemError::InvalidPage)
    );
    for order in [
        ItemQueryOrder::Title {
            direction: ItemSortDirection::Asc,
        },
        ItemQueryOrder::Time {
            path: vec!["when".into()],
            direction: ItemSortDirection::Asc,
        },
    ] {
        let mut ordered = q.clone();
        ordered.order = vec![order];
        let anchor = store.item_query(&key, &ordered, "", 1).await.unwrap();
        let mut invalid: Value = serde_json::from_str(&anchor.through).unwrap();
        invalid["keys"][0]["bytes"] = json!("ff");
        assert_eq!(
            store
                .item_query(&key, &ordered, &invalid.to_string(), 1)
                .await,
            Err(ItemError::InvalidPage)
        );
        match &mut ordered.order[0] {
            ItemQueryOrder::Title { direction } | ItemQueryOrder::Time { direction, .. } => {
                *direction = ItemSortDirection::Desc
            }
            _ => unreachable!(),
        }
        assert_eq!(
            store.item_query(&key, &ordered, &anchor.through, 1).await,
            Err(ItemError::InvalidPage)
        );
        if let ItemQueryOrder::Time { path, direction } = &mut ordered.order[0] {
            *direction = ItemSortDirection::Asc;
            path.push("different".into());
            assert_eq!(
                store.item_query(&key, &ordered, &anchor.through, 1).await,
                Err(ItemError::InvalidPage)
            );
        }
    }
    let root = &made.created_items["a"];
    let reach = reachable(root, ItemQueryDepth::All, true);
    let anchor = store.item_query(&key, &reach, "", 1).await.unwrap();
    for scope in [
        ItemQueryScope::Reachable {
            root: root.clone(),
            relation: "contains".into(),
            direction: Incoming,
            depth: ItemQueryDepth::All,
            include_self: true,
        },
        ItemQueryScope::Reachable {
            root: root.clone(),
            relation: "contains".into(),
            direction: Outgoing,
            depth: ItemQueryDepth::UpTo { hops: 0 },
            include_self: true,
        },
        ItemQueryScope::Reachable {
            root: root.clone(),
            relation: "contains".into(),
            direction: Outgoing,
            depth: ItemQueryDepth::All,
            include_self: false,
        },
        ItemQueryScope::Reachable {
            root: made.created_items["b"].clone(),
            relation: "contains".into(),
            direction: Outgoing,
            depth: ItemQueryDepth::All,
            include_self: true,
        },
    ] {
        assert_eq!(
            store
                .item_query(&key, &query(scope), &anchor.through, 1)
                .await,
            Err(ItemError::InvalidPage)
        );
    }

    for limit in [0, 129] {
        assert_eq!(
            store.item_query(&key, &q, "", limit).await,
            Err(ItemError::InvalidPage)
        );
    }
    let mut invalid = vec![];
    let mut value = q.clone();
    query_set_relations(&mut value, vec![query_relation(&mut q, 0).clone(); 17]);
    invalid.push(value);
    let mut value = query(ItemQueryScope::All);
    query_set_relations(
        &mut value,
        vec![clause(
            "tagged",
            Outgoing,
            vec![root.clone(); 129],
            NoTargets,
        )],
    );
    invalid.push(value);
    let mut value = q.clone();
    query_filter(&mut value).properties = vec![eq(&["rating"], ItemScalar::Integer(1)); 65];
    invalid.push(value);
    let mut value = q.clone();
    query_filter(&mut value).types = vec!["node".into(); 129];
    invalid.push(value);
    let mut value = q.clone();
    query_relation(&mut value, 0).targets = vec!["not-a-uuid".into()];
    invalid.push(value);
    let mut value = q.clone();
    query_relation(&mut value, 0).relation = "e\u{301}".into();
    invalid.push(value);
    let mut value = q.clone();
    query_filter(&mut value).properties[0].path = vec![];
    invalid.push(value);
    let mut value = q.clone();
    query_filter(&mut value).properties[0].path = vec!["x".into(); 33];
    invalid.push(value);
    let mut value = q.clone();
    query_filter(&mut value).properties[0].value = ItemScalar::Float(f64::NAN);
    invalid.push(value);
    let mut value = q.clone();
    query_filter(&mut value).properties[0].value = ItemScalar::String("x".repeat(4 * 1024 * 1024));
    invalid.push(value);
    for value in invalid {
        assert_eq!(
            store.item_query(&key, &value, "", 1).await,
            Err(ItemError::InvalidPage)
        );
    }
    // Repetitions count before deduplication, but exactly 128 raw targets are admitted.
    let mut boundary = query(ItemQueryScope::All);
    query_filter(&mut boundary).types = vec!["node".into()];
    query_set_relations(
        &mut boundary,
        vec![clause(
            "tagged",
            Outgoing,
            vec![root.clone(); 128],
            NoTargets,
        )],
    );
    assert_eq!(nodes(store, &key, &boundary, &[128]).await.len(), 3);
    query_set_relations(
        &mut boundary,
        (0..16)
            .map(|index| {
                clause(
                    &format!("relation-{index}"),
                    Outgoing,
                    vec![root.clone(); 8],
                    NoTargets,
                )
            })
            .collect(),
    );
    assert_eq!(nodes(store, &key, &boundary, &[128]).await.len(), 3);
    query_relation(&mut boundary, 0).targets.push(root.clone());
    assert_eq!(
        store.item_query(&key, &boundary, "", 1).await,
        Err(ItemError::InvalidPage)
    );
    boundary = query(ItemQueryScope::All);
    query_filter(&mut boundary).properties = vec![eq(&["rating"], ItemScalar::Integer(1)); 64];
    let mut evidence = clause("tagged", Outgoing, vec![root.clone()], NoTargets);
    relation_edge_filter(&mut evidence).properties =
        vec![eq(&["rating"], ItemScalar::Integer(1)); 64];
    query_set_relations(&mut boundary, vec![evidence]);
    assert_eq!(nodes(store, &key, &boundary, &[128]).await.len(), 3);
    relation_edge_filter(query_relation(&mut boundary, 0))
        .types
        .push("proof".into());
    assert_eq!(
        store.item_query(&key, &boundary, "", 1).await,
        Err(ItemError::InvalidPage)
    );
    // Compact keys keep these 128 predicates and targets within the SQL budget.
    // Adding 15 distinct bounded scopes still fits the semantic relation count,
    // but must exceed the final binding budget without truncating any predicate.
    let mut bindings = query(ItemQueryScope::All);
    query_filter(&mut bindings).properties = (0..64)
        .map(|value| eq(&["rating"], ItemScalar::Integer(value)))
        .collect();
    let mut evidence = clause(
        "tagged",
        Outgoing,
        (0..128).map(|_| uuid::Uuid::now_v7().to_string()).collect(),
        ItemRelationMatch::All,
    );
    relation_edge_filter(&mut evidence).properties = (64..128)
        .map(|value| eq(&["rating"], ItemScalar::Integer(value)))
        .collect();
    query_set_relations(&mut bindings, vec![evidence]);
    assert!(bindings.normalized().is_ok());
    assert!(
        store
            .item_query(&key, &bindings, "", 1)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    // Long, distinct text values bind both their search prefix and complete
    // suffix. This exercises the SQL limit independently of scalar AST limits.
    query_filter(&mut bindings).properties = (0..64)
        .map(|n| {
            eq(
                &["rating"],
                ItemScalar::String(format!("{}-{n}", "x".repeat(64))),
            )
        })
        .collect();
    relation_edge_filter(query_relation(&mut bindings, 0)).properties = (64..128)
        .map(|n| {
            eq(
                &["rating"],
                ItemScalar::String(format!("{}-{n}", "e".repeat(64))),
            )
        })
        .collect();
    let mut predicates = vec![bindings.predicate];
    predicates.extend((0..15).map(|index| ItemPredicate::Scope {
        scope: ItemQueryScope::Reachable {
            root: root.clone(),
            relation: format!("budget-{index}"),
            direction: Outgoing,
            depth: ItemQueryDepth::UpTo { hops: 64 },
            include_self: false,
        },
    }));
    bindings.predicate = ItemPredicate::And { predicates };
    assert!(bindings.normalized().is_ok());
    assert_eq!(
        store.item_query(&key, &bindings, "", 1).await,
        Err(ItemError::InvalidPage)
    );

    // No anchor lookup is needed: deleting a returned Item keeps the byte/ID
    // boundary meaningful for the unchanged remainder of this live keyset.
    store
        .item_mutate(
            &key,
            "delete-anchor",
            None,
            &[ItemMutation::Delete {
                item: ItemRef::Id(first.entries[0].item.id.clone()),
            }],
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .item_query(&key, &q, &first.through, 128)
            .await
            .unwrap()
            .entries
            .len(),
        2
    );
}

async fn unindexed_contract(store: &Store) {
    let key = space("unindexed-empty");
    let mut q = query(ItemQueryScope::All);
    query_filter(&mut q).properties = vec![eq(&["missing"], ItemScalar::Integer(1))];
    let expected = Err(ItemError::PropertyNotIndexed {
        property: "missing".into(),
    });
    assert_eq!(store.item_query(&key, &q, "", 1).await, expected);
    assert_eq!(
        store.item_query_explain(&key, &q, "", 1).await,
        Err(ItemError::PropertyNotIndexed {
            property: "missing".into()
        })
    );
    let mut time = query(ItemQueryScope::All);
    time.order = vec![ItemQueryOrder::Time {
        path: vec!["missing".into()],
        direction: ItemSortDirection::Asc,
    }];
    assert_eq!(store.item_query(&key, &time, "", 1).await, expected);
    store
        .item_mutate(&key, "disabled", None, &[definition("missing", false)])
        .await
        .unwrap();
    assert_eq!(store.item_query(&key, &q, "", 1).await, expected);
    query_filter(&mut q).properties.clear();
    q.order = vec![ItemQueryOrder::Time {
        path: vec!["missing".into(), "at".into()],
        direction: ItemSortDirection::Desc,
    }];
    assert_eq!(store.item_query(&key, &q, "", 1).await, expected);
    q.order = vec![];
    query_set_relations(
        &mut q,
        vec![clause(
            "tagged",
            ItemRelationDirection::Outgoing,
            vec![],
            ItemRelationMatch::All,
        )],
    );
    relation_edge_filter(query_relation(&mut q, 0)).properties =
        vec![eq(&["missing"], ItemScalar::Null)];
    for mode in [
        ItemRelationMatch::Any,
        ItemRelationMatch::All,
        ItemRelationMatch::None,
    ] {
        query_relation(&mut q, 0).mode = mode;
        assert_eq!(
            store.item_query(&key, &q, "", 1).await,
            expected,
            "empty targets still check edge-filter index admission for {mode:?}"
        );
        assert_eq!(
            store.item_query_explain(&key, &q, "", 1).await,
            Err(ItemError::PropertyNotIndexed {
                property: "missing".into()
            })
        );
    }
    query_set_relations(&mut q, vec![]);
    q.scope = ItemQueryScope::Children {
        parent: uuid::Uuid::now_v7().to_string(),
        relation: "tagged".into(),
    };
    query_edge_filter(&mut q).properties = vec![eq(&["missing"], ItemScalar::Null)];
    assert_eq!(store.item_query(&key, &q, "", 1).await, expected);
}

fn sqlite_plan_position(plan: &[String], operation: &str, alias: &str, case: &str) -> usize {
    plan.iter()
        .position(|line| {
            let mut words = line.split_whitespace();
            words.next() == Some(operation) && words.next() == Some(alias)
        })
        .unwrap_or_else(|| panic!("{case}: missing {operation} {alias}: {plan:#?}"))
}

fn sqlite_local_key_lookup(line: &str) -> bool {
    line.contains("USING INTEGER PRIMARY KEY (rowid=?)")
        || line.contains(
            "USING COVERING INDEX weft_item_shuffle_owner (space_id=? AND alive=? AND local_id=?)",
        )
}

fn assert_sqlite_type_candidate(plan: &[String], case: &str) {
    let candidate = sqlite_plan_position(plan, "SEARCH", "candidate", case);
    assert!(
        plan[candidate].contains("weft_item_type_lookup"),
        "{case}: {plan:#?}"
    );
    for bound in ["space_id=?", "type_id=?", "owner_kind=?"] {
        assert!(plan[candidate].contains(bound), "{case}: {plan:#?}");
    }
    let item = sqlite_plan_position(plan, "SEARCH", "i", case);
    assert!(candidate < item, "{case}: {plan:#?}");
    assert!(sqlite_local_key_lookup(&plan[item]), "{case}: {plan:#?}");
}

fn assert_sqlite_adjacency(plan: &[String], direction: ItemRelationDirection, case: &str) -> usize {
    let (index, source) = match direction {
        ItemRelationDirection::Outgoing => ("weft_item_children", "parent_key=?"),
        ItemRelationDirection::Incoming => ("weft_item_parents", "child_key=?"),
    };
    let edge = sqlite_plan_position(plan, "SEARCH", "re", case);
    let relation_first = plan[edge]
        .split_whitespace()
        .any(|word| word == "weft_item_relation_children");
    assert!(
        plan[edge].split_whitespace().any(|word| word == index) || relation_first,
        "{case}: expected endpoint or relation adjacency index: {plan:#?}"
    );
    for bound in ["space_id=?", "relation_id=?", "alive=?", source] {
        assert!(
            plan[edge].contains(bound),
            "{case}: missing candidate adjacency bound {bound}: {plan:#?}"
        );
    }
    if relation_first {
        assert!(
            plan[edge].contains("parent_key=?"),
            "{case}: relation-first index must bind its leading endpoint: {plan:#?}"
        );
    }
    edge
}

/// Only callers with a complete, proven small descendant scope use this gate.
fn assert_small_descendants_plan(plan: &[String], backend: sea_orm::DbBackend, case: &str) {
    assert!(
        !plan
            .iter()
            .any(|line| line.contains("ordered_prefix") || line.starts_with("WEFT PLAN:")),
        "{case}: unexpected prefix path: {plan:#?}"
    );
    match backend {
        sea_orm::DbBackend::Sqlite => {
            assert!(
                plan.iter()
                    .any(|line| line == "MATERIALIZE small_descendants"),
                "{case}: {plan:#?}"
            );
            let scope = sqlite_plan_position(plan, "SCAN", "small_descendants", case);
            let item = sqlite_plan_position(plan, "SEARCH", "i", case);
            assert!(scope < item, "{case}: scope must drive Item: {plan:#?}");
            assert!(
                plan[item].contains("rowid=?"),
                "{case}: missing local-key point lookup: {plan:#?}"
            );
            assert!(
                !plan.iter().any(|line| line.starts_with("SCAN i ")
                    || line == "SCAN i"
                    || line.contains("weft_item_title")),
                "{case}: full Item/Title scan: {plan:#?}"
            );
            let step = plan
                .iter()
                .position(|line| line == "RECURSIVE STEP")
                .unwrap_or_else(|| panic!("{case}: missing recursive step: {plan:#?}"));
            let step = &plan[step + 1..scope];
            let frontier = sqlite_plan_position(step, "SCAN", "r", case);
            let edge = assert_sqlite_adjacency(step, ItemRelationDirection::Outgoing, case);
            let target = sqlite_plan_position(step, "SEARCH", "rn", case);
            assert!(
                frontier < edge && edge < target,
                "{case}: frontier -> adjacency -> target: {plan:#?}"
            );
            assert!(
                step[target].contains("rowid=?"),
                "{case}: missing local-key point lookup: {plan:#?}"
            );
            assert!(
                plan.iter()
                    .any(|line| line == "USE TEMP B-TREE FOR ORDER BY"),
                "{case}: sort the complete small set: {plan:#?}"
            );
        }
        sea_orm::DbBackend::Postgres => {
            assert!(
                plan.iter()
                    .any(|line| line.trim() == "CTE small_descendants"),
                "{case}: {plan:#?}"
            );
            assert!(
                plan.iter()
                    .any(|line| line.contains("CTE Scan on small_descendants")),
                "{case}: {plan:#?}"
            );
        }
        _ => unreachable!(),
    }
}

fn assert_sqlite_reverse_candidate(
    plan: &[String],
    direction: ItemRelationDirection,
    expected: bool,
    case: &str,
) {
    if !expected {
        assert!(
            !plan.iter().any(|line| line.contains(" rc ")),
            "{case}: unexpected reverse candidate: {plan:#?}"
        );
        return;
    }
    let (index, endpoint) = match direction {
        ItemRelationDirection::Outgoing => ("weft_item_parents", "child_key=?"),
        ItemRelationDirection::Incoming => ("weft_item_children", "parent_key=?"),
    };
    let edge = sqlite_plan_position(plan, "SEARCH", "rc", case);
    let relation_first = plan[edge]
        .split_whitespace()
        .any(|word| word == "weft_item_relation_children");
    assert!(
        plan[edge].split_whitespace().any(|word| word == index) || relation_first,
        "{case}: expected endpoint or relation reverse index: {plan:#?}"
    );
    if relation_first {
        assert!(
            plan[edge].contains("parent_key=?"),
            "{case}: relation-first reverse index must bind its leading endpoint: {plan:#?}"
        );
    }
    for bound in ["space_id=?", endpoint, "relation_id=?", "alive=?"] {
        assert!(
            plan[edge].contains(bound),
            "{case}: missing reverse bound {bound}: {plan:#?}"
        );
    }
    let target = sqlite_plan_position(plan, "SEARCH", "rct", case);
    let item = sqlite_plan_position(plan, "SEARCH", "i", case);
    assert!(
        edge < target,
        "{case}: reverse adjacency must precede target: {plan:#?}"
    );
    for row in [target, item] {
        assert!(
            plan[row].contains("rowid=?")
                || (plan[row].contains("space_id=?") && plan[row].contains("local_id=?")),
            "{case}: missing local-key point lookup: {plan:#?}"
        );
    }
    assert!(
        plan.iter().any(|line| line.starts_with("LIST SUBQUERY ")),
        "{case}: expected uncorrelated IN: {plan:#?}"
    );
    assert!(
        !plan
            .iter()
            .any(|line| line.contains("CORRELATED LIST SUBQUERY")),
        "{case}: {plan:#?}"
    );
}

async fn report_sqlite_plan_version(store: &Store) {
    let version: String = sqlx::query_scalar("SELECT sqlite_version()")
        .fetch_one(store.connection().get_sqlite_connection_pool())
        .await
        .unwrap();
    assert_eq!(version, libsqlite3_sys::SQLITE_VERSION.to_str().unwrap());
    eprintln!("SQLite runtime version for Store EXPLAIN: {version}");
}

#[tokio::test]
async fn sqlite_recursive_query_plan_uses_frontier_adjacency() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    report_sqlite_plan_version(&store).await;
    let key = space("recursive-plan");
    let mut mutations: Vec<_> = ["n0", "n1", "n2", "n3"]
        .into_iter()
        .map(|name| create(name, name, &["node"], json!({})))
        .collect();
    for index in 1..4 {
        mutations.push(link(
            &format!("e{index}"),
            &format!("n{}", index - 1),
            &format!("n{index}"),
            "contains",
            json!({}),
        ));
    }
    let made = store
        .item_mutate(&key, "seed", None, &mutations)
        .await
        .unwrap();
    let ids = &made.created_items;
    for (direction, root, expected) in [
        (ItemRelationDirection::Outgoing, "n0", ["n1", "n2", "n3"]),
        (ItemRelationDirection::Incoming, "n3", ["n2", "n1", "n0"]),
    ] {
        for (depth, count) in [
            (ItemQueryDepth::UpTo { hops: 2 }, 2),
            (ItemQueryDepth::All, 3),
        ] {
            let mut q = query(ItemQueryScope::Reachable {
                root: ids[root].clone(),
                relation: "contains".into(),
                direction,
                depth,
                include_self: false,
            });
            assert_set(
                &store,
                &key,
                &q,
                expected[..count]
                    .iter()
                    .map(|name| ids[*name].clone())
                    .collect(),
            )
            .await;
            for order in [
                vec![],
                vec![ItemQueryOrder::Title {
                    direction: ItemSortDirection::Asc,
                }],
            ] {
                q.order = order;
                let first = store.item_query(&key, &q, "", 1).await.unwrap();
                assert!(first.has_more && !first.through.is_empty());
                for (phase, after) in [("first", ""), ("resume", first.through.as_str())] {
                    let case = format!("recursive {direction:?} {depth:?} {:?} {phase}", q.order);
                    let plan = store.item_query_explain(&key, &q, after, 1).await.unwrap();
                    // Ignore the seed's rn lookup and inspect only the recursive step.
                    let step = plan
                        .iter()
                        .position(|line| line == "RECURSIVE STEP")
                        .unwrap_or_else(|| panic!("{case}: missing recursive step: {plan:#?}"));
                    let step = &plan[step + 1..];
                    let frontier = sqlite_plan_position(step, "SCAN", "r", &case);
                    // This four-node fixture proves the complete outgoing All
                    // descendant set small. Other depths/directions keep the old gate.
                    let small_scope = direction == ItemRelationDirection::Outgoing
                        && depth == ItemQueryDepth::All
                        && matches!(q.order.as_slice(), [ItemQueryOrder::Title { .. }]);
                    if small_scope {
                        assert_small_descendants_plan(&plan, sea_orm::DbBackend::Sqlite, &case);
                    }
                    let reverse =
                        !small_scope && !q.order.is_empty() && (phase == "first" || count == 3);
                    assert_eq!(
                        plan.iter()
                            .any(|line| line.starts_with("WEFT PLAN: ordered prefix selected")),
                        reverse,
                        "{case}: {plan:#?}"
                    );
                    let traversal = if reverse {
                        match direction {
                            ItemRelationDirection::Outgoing => ItemRelationDirection::Incoming,
                            ItemRelationDirection::Incoming => ItemRelationDirection::Outgoing,
                        }
                    } else {
                        direction
                    };
                    let edge = assert_sqlite_adjacency(step, traversal, &case);
                    let target = sqlite_plan_position(step, "SEARCH", "rn", &case);
                    assert!(
                        frontier < edge && edge < target,
                        "{case}: expected frontier -> adjacency -> target: {plan:#?}"
                    );
                }
            }
        }
    }
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_relation_query_plan_uses_candidate_adjacency() {
    use ItemRelationDirection::{Incoming, Outgoing};
    use ItemRelationMatch::{All, Any, None as NoTargets};
    let store = Store::open("sqlite::memory:").await.unwrap();
    report_sqlite_plan_version(&store).await;
    let key = space("relation-plan");
    let mut mutations = vec![
        definition("role", true),
        definition("confirmed", true),
        definition("published", true),
    ];
    let time = |name: &str| match name {
        "linked0" => 40,
        "linked1" => 10,
        "none0" => 20,
        "none1" => 30,
        _ => unreachable!(),
    };
    for name in ["linked0", "linked1", "none0", "none1"] {
        mutations.push(create(
            name,
            name,
            &["work"],
            json!({"published": time(name)}),
        ));
    }
    for target in ["t1", "t2"] {
        mutations.push(create(target, target, &["target"], json!({})));
        for work in ["linked0", "linked1"] {
            for (parent, child) in [(work, target), (target, work)] {
                mutations.push(link(
                    &format!("{parent}-{child}"),
                    parent,
                    child,
                    "tagged",
                    json!({"role": "main", "confirmed": true}),
                ));
                if work == "linked0" && target == "t1" {
                    // Both directions must count a parallel assertion as the
                    // same target for All, including the single-target case.
                    mutations.push(link(
                        &format!("{parent}-{child}-parallel"),
                        parent,
                        child,
                        "tagged",
                        json!({"role": "main", "confirmed": true}),
                    ));
                }
            }
        }
    }
    let made = store
        .item_mutate(&key, "seed", None, &mutations)
        .await
        .unwrap();
    let ids = &made.created_items;
    let ordered_ids = |names: &[&str], order: &[ItemQueryOrder]| {
        let mut names = names.to_vec();
        names.sort_by(|a, b| {
            let primary = match order.first() {
                None => std::cmp::Ordering::Equal,
                Some(ItemQueryOrder::Title { .. }) => a.as_bytes().cmp(b.as_bytes()),
                Some(ItemQueryOrder::Time { .. }) => time(a).cmp(&time(b)),
                Some(ItemQueryOrder::Shuffle { seed }) => {
                    shuffle::key(*seed, &ids[*a]).cmp(&shuffle::key(*seed, &ids[*b]))
                }
            };
            primary.then_with(|| ids[*a].cmp(&ids[*b]))
        });
        names
            .into_iter()
            .map(|name| ids[name].clone())
            .collect::<Vec<_>>()
    };
    let sorted_orders = [
        ItemQueryOrder::Time {
            path: vec!["published".into()],
            direction: ItemSortDirection::Asc,
        },
        ItemQueryOrder::Shuffle { seed: u64::MAX },
    ];
    // Nonempty targets retain the original two matches/two nonmatches.
    // Empty targets additionally exercise the explicit set identities.
    for direction in [Outgoing, Incoming] {
        for count in [0, 1, 2] {
            for mode in [Any, All, NoTargets] {
                for filtered in [false, true] {
                    let mut q = query(ItemQueryScope::All);
                    query_filter(&mut q).types = vec!["work".into()];
                    let mut evidence = clause(
                        "tagged",
                        direction,
                        ["t1", "t2"][..count]
                            .iter()
                            .map(|name| ids[*name].clone())
                            .collect(),
                        mode,
                    );
                    if filtered {
                        relation_edge_filter(&mut evidence).types = vec!["proof".into()];
                        relation_edge_filter(&mut evidence).properties = vec![
                            eq(&["role"], ItemScalar::String("main".into())),
                            eq(&["confirmed"], ItemScalar::Bool(true)),
                        ];
                    }
                    query_set_relations(&mut q, vec![evidence]);
                    let expected: &[&str] = if count == 0 {
                        if mode == Any {
                            &[]
                        } else {
                            &["linked0", "linked1", "none0", "none1"]
                        }
                    } else if mode == NoTargets {
                        &["none0", "none1"]
                    } else {
                        &["linked0", "linked1"]
                    };
                    assert_set(
                        &store,
                        &key,
                        &q,
                        expected.iter().map(|name| ids[*name].clone()).collect(),
                    )
                    .await;
                    for order in [
                        vec![],
                        vec![ItemQueryOrder::Title {
                            direction: ItemSortDirection::Asc,
                        }],
                        vec![sorted_orders[0].clone()],
                        vec![sorted_orders[1].clone()],
                    ] {
                        q.order = order;
                        assert_eq!(
                            nodes(&store, &key, &q, &[1, 2]).await,
                            ordered_ids(expected, &q.order)
                        );
                        let first = store.item_query(&key, &q, "", 1).await.unwrap();
                        assert_eq!(first.has_more, expected.len() > 1);
                        assert_eq!(!first.through.is_empty(), !expected.is_empty());
                        for (phase, after) in [("first", ""), ("resume", first.through.as_str())] {
                            let case = format!(
                                "relation {direction:?} {mode:?} targets={count} filtered={filtered} {:?} {phase}",
                                q.order
                            );
                            let plan = store.item_query_explain(&key, &q, after, 1).await.unwrap();
                            let reverse = count > 0
                                && mode != NoTargets
                                && matches!(
                                    q.order.first(),
                                    Some(
                                        ItemQueryOrder::Time { .. }
                                            | ItemQueryOrder::Shuffle { .. }
                                    )
                                );
                            assert_sqlite_reverse_candidate(&plan, direction, reverse, &case);
                            if !reverse
                                && matches!(q.order.as_slice(), [ItemQueryOrder::Shuffle { .. }])
                            {
                                assert_sqlite_type_candidate(&plan, &case);
                            }
                            if count > 0 {
                                let edge = assert_sqlite_adjacency(&plan, direction, &case);
                                let target = sqlite_plan_position(&plan, "SEARCH", "rt", &case);
                                assert!(
                                    edge < target,
                                    "{case}: expected edge -> target: {plan:#?}"
                                );
                            }
                        }
                    }
                }
            }
        }
    }
    for direction in [Outgoing, Incoming] {
        let positive =
            ItemPredicate::from(clause("tagged", direction, vec![ids["t1"].clone()], Any));
        let reverse = if direction == Outgoing {
            Incoming
        } else {
            Outgoing
        };
        for order in [
            vec![
                sorted_orders[0].clone(),
                ItemQueryOrder::Title {
                    direction: ItemSortDirection::Asc,
                },
            ],
            vec![
                sorted_orders[1].clone(),
                ItemQueryOrder::Title {
                    direction: ItemSortDirection::Asc,
                },
            ],
            vec![
                ItemQueryOrder::Title {
                    direction: ItemSortDirection::Asc,
                },
                sorted_orders[0].clone(),
            ],
        ] {
            let q = ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemPredicate::And {
                    predicates: vec![
                        ItemFilter {
                            types: vec!["work".into()],
                            properties: vec![],
                        }
                        .into(),
                        positive.clone(),
                    ],
                },
                order,
            };
            assert_eq!(
                nodes(&store, &key, &q, &[1]).await,
                ordered_ids(&["linked0", "linked1"], &q.order)
            );
            let first = store.item_query(&key, &q, "", 1).await.unwrap();
            for after in ["", first.through.as_str()] {
                let plan = store.item_query_explain(&key, &q, after, 1).await.unwrap();
                assert_sqlite_reverse_candidate(
                    &plan,
                    direction,
                    !matches!(q.order.first(), Some(ItemQueryOrder::Title { .. })),
                    "leading sort key policy",
                );
            }
        }
        for order in &sorted_orders {
            for (predicate, expected) in [
                (
                    ItemPredicate::Or {
                        predicates: vec![
                            positive.clone(),
                            ItemPredicate::Ids {
                                ids: vec![ids["none0"].clone()],
                            },
                        ],
                    },
                    vec!["linked0", "linked1", "none0"],
                ),
                (
                    ItemPredicate::Not {
                        predicate: Box::new(positive.clone()),
                    },
                    vec!["none0", "none1"],
                ),
                (
                    ItemPredicate::Exists {
                        relation: "tagged".into(),
                        direction,
                        edge_predicate: ItemEdgePredicate::default(),
                        target_predicate: Box::new(ItemPredicate::from(clause(
                            "tagged",
                            reverse,
                            vec![ids["linked0"].clone()],
                            Any,
                        ))),
                    },
                    vec!["linked0", "linked1"],
                ),
            ] {
                let q = ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemPredicate::And {
                        predicates: vec![
                            ItemFilter {
                                types: vec!["work".into()],
                                properties: vec![],
                            }
                            .into(),
                            predicate,
                        ],
                    },
                    order: vec![order.clone()],
                };
                assert_eq!(
                    nodes(&store, &key, &q, &[1]).await,
                    ordered_ids(&expected, &q.order)
                );
                let plan = store.item_query_explain(&key, &q, "", 1).await.unwrap();
                assert_sqlite_reverse_candidate(
                    &plan,
                    direction,
                    false,
                    "Or/Not/Exists extraction boundary",
                );
            }
            let q = ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemPredicate::And {
                    predicates: vec![
                        positive.clone(),
                        ItemFilter {
                            types: vec!["work".into()],
                            properties: vec![eq(&["published"], ItemScalar::Integer(40))],
                        }
                        .into(),
                    ],
                },
                order: vec![order.clone()],
            };
            assert_eq!(
                nodes(&store, &key, &q, &[1]).await,
                vec![ids["linked0"].clone()]
            );
            let plan = store.item_query_explain(&key, &q, "", 1).await.unwrap();
            assert_sqlite_reverse_candidate(
                &plan,
                direction,
                false,
                "property equality takes precedence",
            );
            sqlite_plan_position(
                &plan,
                "SEARCH",
                "candidate",
                "property equality takes precedence",
            );
        }
    }

    // Reuse the four works for a second relation: one complete proof, one
    // partial proof, split properties, a deleted edge/target and a deleted owner.
    let extra = store
        .item_mutate(
            &key,
            "extra",
            None,
            &[
                create("dead-target", "dead-target", &["target"], json!({})),
                create("dead-work", "dead-work", &["work"], json!({})),
            ],
        )
        .await
        .unwrap();
    let mut extra_edges = vec![];
    for (name, work, target, role, confirmed) in [
        ("full1", &ids["linked0"], &ids["t1"], "main", true),
        ("parallel", &ids["linked0"], &ids["t1"], "main", true),
        ("full2", &ids["linked0"], &ids["t2"], "main", true),
        ("partial", &ids["linked1"], &ids["t1"], "main", true),
        ("split-role", &ids["none0"], &ids["t1"], "main", false),
        ("split-confirmed", &ids["none0"], &ids["t1"], "other", true),
        ("deleted-edge", &ids["none1"], &ids["t1"], "main", true),
        (
            "deleted-target",
            &ids["none1"],
            &extra.created_items["dead-target"],
            "main",
            true,
        ),
        (
            "deleted-work",
            &extra.created_items["dead-work"],
            &ids["t1"],
            "main",
            true,
        ),
    ] {
        for (direction, parent, child) in [("out", work, target), ("in", target, work)] {
            extra_edges.push(ItemMutation::Link {
                temp_id: format!("{name}-{direction}"),
                parent: ItemRef::Id(parent.clone()),
                child: ItemRef::Id(child.clone()),
                relation: "reverse-case".into(),
                types: vec!["proof".into()],
                name: name.into(),
                properties: serde_json::from_value(json!({"role": role, "confirmed": confirmed}))
                    .unwrap(),
                order: ItemOrderTarget::End,
            });
        }
    }
    let edges = store
        .item_mutate(&key, "extra-edges", None, &extra_edges)
        .await
        .unwrap();
    store
        .item_mutate(
            &key,
            "delete",
            None,
            &[
                ItemMutation::Unlink {
                    edge_id: edges.created_edges["deleted-edge-out"].clone(),
                },
                ItemMutation::Unlink {
                    edge_id: edges.created_edges["deleted-edge-in"].clone(),
                },
                ItemMutation::Delete {
                    item: ItemRef::Id(extra.created_items["dead-target"].clone()),
                },
                ItemMutation::Delete {
                    item: ItemRef::Id(extra.created_items["dead-work"].clone()),
                },
            ],
        )
        .await
        .unwrap();
    for direction in [Outgoing, Incoming] {
        for order in &sorted_orders {
            for (mode, targets, expected) in [
                (Any, vec!["t1", "t2"], vec!["linked0", "linked1"]),
                (All, vec!["t1", "t2"], vec!["linked0"]),
                (NoTargets, vec!["t1", "t2"], vec!["none0", "none1"]),
                (Any, vec!["dead-target"], vec![]),
                (All, vec!["t1", "dead-target"], vec![]),
                (Any, vec![], vec![]),
                (All, vec![], vec!["linked0", "linked1", "none0", "none1"]),
                (
                    NoTargets,
                    vec![],
                    vec!["linked0", "linked1", "none0", "none1"],
                ),
            ] {
                let mut evidence = clause(
                    "reverse-case",
                    direction,
                    targets
                        .iter()
                        .map(|name| {
                            if *name == "dead-target" {
                                extra.created_items[*name].clone()
                            } else {
                                ids[*name].clone()
                            }
                        })
                        .collect(),
                    mode,
                );
                evidence.edge_predicate = ItemEdgePredicate::And {
                    predicates: vec![
                        ItemFilter {
                            types: vec!["proof".into()],
                            properties: vec![eq(&["role"], ItemScalar::String("main".into()))],
                        }
                        .into(),
                        ItemEdgePredicate::Or {
                            predicates: vec![
                                ItemFilter {
                                    types: vec![],
                                    properties: vec![eq(&["confirmed"], ItemScalar::Bool(true))],
                                }
                                .into(),
                                ItemEdgePredicate::Or { predicates: vec![] },
                            ],
                        },
                    ],
                };
                let mut q = ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemPredicate::And {
                        predicates: vec![
                            ItemFilter {
                                types: vec!["work".into()],
                                properties: vec![],
                            }
                            .into(),
                            ItemPredicate::And {
                                predicates: vec![evidence.into()],
                            },
                        ],
                    },
                    order: vec![order.clone()],
                };
                assert_eq!(
                    nodes(&store, &key, &q, &[1, 2]).await,
                    ordered_ids(&expected, &q.order)
                );
                let first = store.item_query(&key, &q, "", 1).await.unwrap();
                for after in ["", first.through.as_str()] {
                    let plan = store.item_query_explain(&key, &q, after, 1).await.unwrap();
                    let reverse = !targets.is_empty() && mode != NoTargets;
                    assert_sqlite_reverse_candidate(
                        &plan,
                        direction,
                        reverse,
                        "same-edge/deleted/partial proof",
                    );
                    if !reverse && matches!(order, ItemQueryOrder::Shuffle { .. }) {
                        assert_sqlite_type_candidate(&plan, "same-edge/deleted/partial proof");
                    }
                }
                // Candidate construction cannot bypass admission of edge paths,
                // even for an empty target set or a branch with no results.
                let ItemPredicate::And { predicates } = &mut q.predicate else {
                    unreachable!()
                };
                let ItemPredicate::And { predicates } = &mut predicates[1] else {
                    unreachable!()
                };
                let ItemPredicate::Relation { filter } = &mut predicates[0] else {
                    unreachable!()
                };
                filter.edge_predicate = ItemFilter {
                    types: vec![],
                    properties: vec![eq(&["undeclared-edge-path"], ItemScalar::Bool(true))],
                }
                .into();
                let error = ItemError::PropertyNotIndexed {
                    property: "undeclared-edge-path".into(),
                };
                assert_eq!(store.item_query(&key, &q, "", 1).await, Err(error.clone()));
                assert_eq!(store.item_query_explain(&key, &q, "", 1).await, Err(error));
            }
        }
    }
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_reachable_and_relation_query_contract() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    reachable_contract(&store).await;
    relation_contract(&store).await;
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_total_order_cursor_and_admission_contract() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    ordering_contract(&store).await;
    time_keys::native_signed_retained_contract(&store).await;
    cursor_and_admission_contract(&store).await;
    unindexed_contract(&store).await;
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_composable_predicate_and_multikey_contract() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    composition::heterogeneous_contract(&store).await;
    composition::boolean_missing_contract(&store).await;
    composition::multi_order_contract(&store).await;
    composition::ordered_candidate_plans(&store).await;
    composition::ordered_prefix_contract(&store).await;
    store.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_metadata_query_index_contract() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    Store::migrate(&url).await.unwrap();
    let store = Store::open(&url).await.unwrap();
    reachable_contract(&store).await;
    relation_contract(&store).await;
    ordering_contract(&store).await;
    time_keys::native_signed_retained_contract(&store).await;
    cursor_and_admission_contract(&store).await;
    unindexed_contract(&store).await;
    composition::heterogeneous_contract(&store).await;
    composition::boolean_missing_contract(&store).await;
    composition::multi_order_contract(&store).await;
    composition::ordered_prefix_contract(&store).await;
    bounded_reach::reachability_contract(&store, false).await;
    store.close().await.unwrap();
}

async fn native_range_contract(url: &str) {
    use weft_storage::sea_orm::{ConnectionTrait, DbBackend};
    if url.starts_with("postgres") {
        Store::migrate(url).await.unwrap();
    }
    let store = Store::open(url).await.unwrap();
    let key = space("native-range-plans");
    let prefix = "x".repeat(64);
    let mut items = vec![definition("reading", true)];
    for i in 0..500 {
        items.push(create(
            &format!("regular-{i}"),
            "",
            &[],
            json!({"reading": [i as f64 + 0.5, i, format!("entry-{i}")] }),
        ));
    }
    items.push(create("boundary", "", &[], json!({"reading": [500.25,501.75, i64::MAX, u64::MAX, format!("{prefix}a"), format!("{prefix}z")] })));
    let result = store
        .item_mutate(&key, "values", None, &items)
        .await
        .unwrap();
    for table in [
        "weft_item_eav_int",
        "weft_item_eav_real",
        "weft_item_eav_str",
    ] {
        store
            .connection()
            .execute_unprepared(&format!("ANALYZE {table}"))
            .await
            .unwrap();
    }
    for (value, table, field) in [
        (ItemScalar::Float(500.0), "weft_item_eav_real", "value_real"),
        (
            ItemScalar::Integer(i64::MAX),
            "weft_item_eav_int",
            "value_hi",
        ),
        (
            ItemScalar::String(format!("{prefix}b")),
            "weft_item_eav_str",
            "value_key",
        ),
    ] {
        let q = ItemQuery {
            scope: ItemQueryScope::All,
            predicate: ItemFilter {
                types: vec![],
                properties: vec![ItemPropertyFilter {
                    path: vec!["reading".into()],
                    operator: ItemPropertyOperator::Gt,
                    value,
                }],
            }
            .into(),
            order: vec![],
        };
        assert_set(
            &store,
            &key,
            &q,
            vec![result.created_items["boundary"].clone()],
        )
        .await;
        let plan = store
            .item_query_explain(&key, &q, "", 5)
            .await
            .unwrap()
            .join("\n");
        println!("{table} {plan}");
        match store.connection().get_database_backend() {
            DbBackend::Sqlite => assert!(
                plan.lines().any(|line| line.contains("USING PRIMARY KEY")
                    && line.contains(field)
                    && (line.contains("SEARCH range_value")
                        || line.contains("SEARCH filename_value"))),
                "{plan}"
            ),
            DbBackend::Postgres => assert!(
                plan.contains(&format!("{table}_pkey"))
                    && plan
                        .lines()
                        .any(|line| line.contains("Index Cond:") && line.contains(field)),
                "{plan}"
            ),
            _ => unreachable!(),
        }
    }
    let leaf = ItemQuery {
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::PathLeaf {
            path: vec!["reading".to_owned()],
            value: "entry-492".to_owned(),
            prefix: false,
        },
        order: vec![],
    };
    assert_set(
        &store,
        &key,
        &leaf,
        vec![result.created_items["regular-492"].clone()],
    )
    .await;
    let plan = store.item_query_explain(&key, &leaf, "", 5).await.unwrap();
    let leaf_seeks: Vec<_> = plan
        .iter()
        .filter(|row| row.contains("weft_item_eav_str_path_leaf"))
        .collect();
    eprintln!("path leaf index accesses: {leaf_seeks:#?}");
    assert!(!leaf_seeks.is_empty(), "{plan:#?}");
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_native_typed_range_plans() {
    native_range_contract("sqlite::memory:").await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
async fn postgres_native_typed_range_plans() {
    native_range_contract(&std::env::var("WEFT_TEST_DATABASE_URL").unwrap()).await;
}
