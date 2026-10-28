//! The query/index contract runs unchanged on SQLite and an isolated real PostgreSQL store.
#![cfg(not(target_arch = "wasm32"))]

use md5::{Digest, Md5};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use weft_storage::{Store, items::*};

fn space(name: &str) -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "metadata-query-index".into(),
        workspace_id: format!("{name}-{}", uuid::Uuid::new_v4()),
    }
}

fn query(scope: ItemQueryScope) -> ItemQuery {
    ItemQuery {
        scope,
        filter: ItemFilter::default(),
        edge_filter: ItemFilter::default(),
        relations: vec![],
        order: ItemQueryOrder::ScopeDefault,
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
        edge_filter: ItemFilter::default(),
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
    let missing = reachable(&uuid::Uuid::new_v4().to_string(), ItemQueryDepth::All, true);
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
                    let digest = |id: &str| {
                        Md5::digest(format!("weft-item-shuffle-v1:{seed:016x}:{id}")).to_vec()
                    };
                    digest(a_id).cmp(&digest(b_id))
                }
                _ => unreachable!(),
            };
            primary.then_with(|| a_id.cmp(b_id))
        });
        let mut ordered = scope.clone();
        ordered.order = order;
        assert_eq!(
            nodes(store, &key, &ordered, &[1, 7, 128]).await,
            expected
                .iter()
                .map(|index| made.created_items[&format!("n{index}")].clone())
                .collect::<Vec<_>>()
        );
    }
    scope.filter.types = vec!["leaf".into()];
    scope.filter.properties = vec![eq(&["score"], ItemScalar::Integer(70))];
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
    base.filter.types = vec!["work".into()];
    base.filter.properties = vec![eq(&["rating"], ItemScalar::Integer(1))];
    let all: Vec<_> = works.iter().map(|name| ids[*name].clone()).collect();
    assert_set(store, &key, &base, all.clone()).await;
    let mut combined = base.clone();
    let mut author = clause("authored", Incoming, vec![ids["a1"].clone()], Any);
    author.edge_filter.types = vec!["proof".into()];
    author.edge_filter.properties = vec![
        eq(&["role"], ItemScalar::String("main".into())),
        eq(&["confirmed"], ItemScalar::Bool(true)),
    ];
    combined.relations = vec![
        author,
        clause(
            "tagged",
            Outgoing,
            vec![ids["t2"].clone(), ids["t1"].clone(), ids["t1"].clone()],
            All,
        ),
        clause("tagged", Outgoing, vec![ids["ban"].clone()], NoTargets),
    ];
    assert_set(store, &key, &combined, vec![ids["good"].clone()]).await;
    for mode in [Any, All, NoTargets] {
        let mut q = base.clone();
        q.relations = vec![clause("tagged", Outgoing, vec![], mode)];
        assert_set(
            store,
            &key,
            &q,
            if mode == Any { vec![] } else { all.clone() },
        )
        .await;
        for target in [ids["deleted"].clone(), uuid::Uuid::new_v4().to_string()] {
            q.relations[0].targets = vec![target];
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
    all_authors.relations = vec![clause(
        "authored",
        Incoming,
        vec![ids["a1"].clone(), ids["a2"].clone()],
        All,
    )];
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
    children.order = ItemQueryOrder::Title {
        direction: ItemSortDirection::Asc,
    };
    assert_eq!(
        store.item_query(&key, &children, "", 1).await,
        Err(ItemError::InvalidPage)
    );
    let mut parents = query(ItemQueryScope::Parents {
        child: ids["good"].clone(),
        relation: "authored".into(),
    });
    assert_eq!(pages(store, &key, &parents, &[1]).await.len(), 2);
    parents.order = ItemQueryOrder::Shuffle { seed: 0 };
    assert_eq!(
        store.item_query(&key, &parents, "", 1).await,
        Err(ItemError::InvalidPage)
    );
    base.edge_filter.types.push("proof".into());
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
    base.filter.types = vec!["sort".into(), "common".into()];
    base.filter.properties = vec![eq(&["rating"], ItemScalar::Integer(1))];
    let mut orders = vec![ItemQueryOrder::ScopeDefault];
    for direction in [ItemSortDirection::Asc, ItemSortDirection::Desc] {
        orders.push(ItemQueryOrder::Title { direction });
        orders.push(ItemQueryOrder::Time {
            path: vec!["when".into(), "at".into()],
            direction,
        });
    }
    orders.extend([0, 1, u64::MAX, 100_000_001].map(|seed| ItemQueryOrder::Shuffle { seed }));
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
                ItemQueryOrder::ScopeDefault => std::cmp::Ordering::Equal,
                ItemQueryOrder::Title { direction: sort } => {
                    direction(a.1.as_bytes().cmp(b.1.as_bytes()), *sort)
                }
                ItemQueryOrder::Time {
                    direction: sort, ..
                } => match (a.2, b.2) {
                    (None, None) => std::cmp::Ordering::Equal,
                    (None, Some(_)) => std::cmp::Ordering::Greater,
                    (Some(_), None) => std::cmp::Ordering::Less,
                    (Some(a), Some(b)) => direction(a.cmp(&b), *sort),
                },
                ItemQueryOrder::Shuffle { seed } => {
                    // Independent from the SQL function, query builder and stored projections.
                    let digest = |id: &str| {
                        Md5::digest(format!("weft-item-shuffle-v1:{seed:016x}:{id}")).to_vec()
                    };
                    digest(&a.0).cmp(&digest(&b.0))
                }
            };
            primary.then_with(|| a.0.cmp(&b.0))
        });
        let expected: Vec<_> = expected.into_iter().map(|row| row.0).collect();
        let mut q = base.clone();
        q.order = order;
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
    base.order = ItemQueryOrder::Title {
        direction: ItemSortDirection::Asc,
    };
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
    q.filter.types = vec!["node".into(), "other".into(), "node".into()];
    q.filter.properties = vec![
        eq(&["rating"], ItemScalar::Unsigned(1)),
        eq(&["rating"], ItemScalar::Integer(1)),
    ];
    let target1 = uuid::Uuid::new_v4().to_string();
    let target2 = uuid::Uuid::new_v4().to_string();
    let mut evidence = clause(
        "tagged",
        Outgoing,
        vec![target2.clone(), target1.clone(), target1.clone()],
        NoTargets,
    );
    evidence.edge_filter.properties = vec![eq(&["role"], ItemScalar::String("main".into()))];
    q.relations = vec![
        evidence.clone(),
        clause("another", Incoming, vec![], NoTargets),
        evidence,
    ];
    let first = store.item_query(&key, &q, "", 1).await.unwrap();
    let mut normalized = q.clone();
    normalized.filter.types = vec!["other".into(), "node".into()];
    normalized.filter.properties = vec![eq(&["rating"], ItemScalar::Integer(1))];
    normalized.relations.pop();
    normalized.relations[0].targets = vec![target1, target2];
    normalized.relations.reverse();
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
    value.filter.types = vec!["node".into()];
    changed.push(value);
    let mut value = q.clone();
    value.filter.properties[0].value = ItemScalar::Integer(2);
    changed.push(value);
    let mut value = q.clone();
    value.relations[0].mode = Any;
    changed.push(value);
    let mut value = q.clone();
    value.relations[0].direction = Incoming;
    changed.push(value);
    let mut value = q.clone();
    value.relations[0].relation = "other".into();
    changed.push(value);
    let mut value = q.clone();
    value.relations[0]
        .targets
        .push(uuid::Uuid::new_v4().to_string());
    changed.push(value);
    let mut value = q.clone();
    value.relations[0].edge_filter.properties[0].value = ItemScalar::String("backup".into());
    changed.push(value);
    let mut value = q.clone();
    value.order = ItemQueryOrder::Title {
        direction: ItemSortDirection::Asc,
    };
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
    shuffled.order = ItemQueryOrder::Shuffle { seed: u64::MAX };
    let anchor = store.item_query(&key, &shuffled, "", 1).await.unwrap();
    shuffled.order = ItemQueryOrder::Shuffle { seed: u64::MAX - 1 };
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
        ordered.order = order;
        let anchor = store.item_query(&key, &ordered, "", 1).await.unwrap();
        let mut invalid: Value = serde_json::from_str(&anchor.through).unwrap();
        invalid["key"]["bytes"] = json!("ff");
        assert_eq!(
            store
                .item_query(&key, &ordered, &invalid.to_string(), 1)
                .await,
            Err(ItemError::InvalidPage)
        );
        match &mut ordered.order {
            ItemQueryOrder::Title { direction } | ItemQueryOrder::Time { direction, .. } => {
                *direction = ItemSortDirection::Desc
            }
            _ => unreachable!(),
        }
        assert_eq!(
            store.item_query(&key, &ordered, &anchor.through, 1).await,
            Err(ItemError::InvalidPage)
        );
        if let ItemQueryOrder::Time { path, direction } = &mut ordered.order {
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
    value.relations = vec![q.relations[0].clone(); 17];
    invalid.push(value);
    let mut value = query(ItemQueryScope::All);
    value.relations = vec![clause(
        "tagged",
        Outgoing,
        vec![root.clone(); 129],
        NoTargets,
    )];
    invalid.push(value);
    let mut value = q.clone();
    value.filter.properties = vec![eq(&["rating"], ItemScalar::Integer(1)); 65];
    invalid.push(value);
    let mut value = q.clone();
    value.filter.types = vec!["node".into(); 129];
    invalid.push(value);
    let mut value = q.clone();
    value.relations[0].targets = vec!["not-a-uuid".into()];
    invalid.push(value);
    let mut value = q.clone();
    value.relations[0].relation = "e\u{301}".into();
    invalid.push(value);
    let mut value = q.clone();
    value.filter.properties[0].path = vec![];
    invalid.push(value);
    let mut value = q.clone();
    value.filter.properties[0].path = vec!["x".into(); 33];
    invalid.push(value);
    let mut value = q.clone();
    value.filter.properties[0].value = ItemScalar::Float(f64::NAN);
    invalid.push(value);
    let mut value = q.clone();
    value.filter.properties[0].value = ItemScalar::String("x".repeat(4 * 1024 * 1024));
    invalid.push(value);
    for value in invalid {
        assert_eq!(
            store.item_query(&key, &value, "", 1).await,
            Err(ItemError::InvalidPage)
        );
    }
    // Repetitions count before deduplication, but exactly 128 raw targets are admitted.
    let mut boundary = query(ItemQueryScope::All);
    boundary.filter.types = vec!["node".into()];
    boundary.relations = vec![clause(
        "tagged",
        Outgoing,
        vec![root.clone(); 128],
        NoTargets,
    )];
    assert_eq!(nodes(store, &key, &boundary, &[128]).await.len(), 3);
    boundary.relations = (0..16)
        .map(|index| {
            clause(
                &format!("relation-{index}"),
                Outgoing,
                vec![root.clone(); 8],
                NoTargets,
            )
        })
        .collect();
    assert_eq!(nodes(store, &key, &boundary, &[128]).await.len(), 3);
    boundary.relations[0].targets.push(root.clone());
    assert_eq!(
        store.item_query(&key, &boundary, "", 1).await,
        Err(ItemError::InvalidPage)
    );
    boundary = query(ItemQueryScope::All);
    boundary.filter.properties = vec![eq(&["rating"], ItemScalar::Integer(1)); 64];
    let mut evidence = clause("tagged", Outgoing, vec![root.clone()], NoTargets);
    evidence.edge_filter.properties = vec![eq(&["rating"], ItemScalar::Integer(1)); 64];
    boundary.relations = vec![evidence];
    assert_eq!(nodes(store, &key, &boundary, &[128]).await.len(), 3);
    boundary.relations[0].edge_filter.types.push("proof".into());
    assert_eq!(
        store.item_query(&key, &boundary, "", 1).await,
        Err(ItemError::InvalidPage)
    );
    // 128 distinct predicates pass the semantic count but exceed the final SQL
    // binding budget. Admission must reject rather than truncate either filter.
    let mut bindings = query(ItemQueryScope::All);
    bindings.filter.properties = (0..64)
        .map(|value| eq(&["rating"], ItemScalar::Integer(value)))
        .collect();
    let mut evidence = clause(
        "tagged",
        Outgoing,
        (0..128).map(|_| uuid::Uuid::new_v4().to_string()).collect(),
        ItemRelationMatch::All,
    );
    evidence.edge_filter.properties = (64..128)
        .map(|value| eq(&["rating"], ItemScalar::Integer(value)))
        .collect();
    bindings.relations = vec![evidence];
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
    q.filter.properties = vec![eq(&["missing"], ItemScalar::Integer(1))];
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
    time.order = ItemQueryOrder::Time {
        path: vec!["missing".into()],
        direction: ItemSortDirection::Asc,
    };
    assert_eq!(store.item_query(&key, &time, "", 1).await, expected);
    store
        .item_mutate(&key, "disabled", None, &[definition("missing", false)])
        .await
        .unwrap();
    assert_eq!(store.item_query(&key, &q, "", 1).await, expected);
    q.filter.properties.clear();
    q.order = ItemQueryOrder::Time {
        path: vec!["missing".into(), "at".into()],
        direction: ItemSortDirection::Desc,
    };
    assert_eq!(store.item_query(&key, &q, "", 1).await, expected);
    q.order = ItemQueryOrder::ScopeDefault;
    q.relations = vec![clause(
        "tagged",
        ItemRelationDirection::Outgoing,
        vec![],
        ItemRelationMatch::All,
    )];
    q.relations[0].edge_filter.properties = vec![eq(&["missing"], ItemScalar::Null)];
    for mode in [
        ItemRelationMatch::Any,
        ItemRelationMatch::All,
        ItemRelationMatch::None,
    ] {
        q.relations[0].mode = mode;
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
    q.relations.clear();
    q.scope = ItemQueryScope::Children {
        parent: uuid::Uuid::new_v4().to_string(),
        relation: "tagged".into(),
    };
    q.edge_filter.properties = vec![eq(&["missing"], ItemScalar::Null)];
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

fn assert_sqlite_adjacency(plan: &[String], direction: ItemRelationDirection, case: &str) -> usize {
    let (index, source) = match direction {
        ItemRelationDirection::Outgoing => ("weft_item_children", "parent_id=?"),
        ItemRelationDirection::Incoming => ("weft_item_parents", "child_id=?"),
    };
    let edge = sqlite_plan_position(plan, "SEARCH", "re", case);
    assert!(
        plan[edge].split_whitespace().any(|word| word == index) && plan[edge].contains(source),
        "{case}: expected candidate adjacency via {index} ({source}): {plan:#?}"
    );
    edge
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
                ItemQueryOrder::ScopeDefault,
                ItemQueryOrder::Title {
                    direction: ItemSortDirection::Asc,
                },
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
                    let edge = assert_sqlite_adjacency(step, direction, &case);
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
    let mut mutations = vec![definition("role", true), definition("confirmed", true)];
    for name in ["linked0", "linked1", "none0", "none1"] {
        mutations.push(create(name, name, &["work"], json!({})));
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
    // Two matches and two nonmatches keep every first/resume case nonempty.
    // The shared relation_contract retains the full same-edge/deleted-target semantics.
    for direction in [Outgoing, Incoming] {
        for count in [1, 2] {
            for mode in [Any, All, NoTargets] {
                for filtered in [false, true] {
                    let mut q = query(ItemQueryScope::All);
                    q.filter.types = vec!["work".into()];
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
                        evidence.edge_filter.types = vec!["proof".into()];
                        evidence.edge_filter.properties = vec![
                            eq(&["role"], ItemScalar::String("main".into())),
                            eq(&["confirmed"], ItemScalar::Bool(true)),
                        ];
                    }
                    q.relations = vec![evidence];
                    let expected = if mode == NoTargets {
                        ["none0", "none1"]
                    } else {
                        ["linked0", "linked1"]
                    };
                    assert_set(
                        &store,
                        &key,
                        &q,
                        expected.iter().map(|name| ids[*name].clone()).collect(),
                    )
                    .await;
                    for order in [
                        ItemQueryOrder::ScopeDefault,
                        ItemQueryOrder::Title {
                            direction: ItemSortDirection::Asc,
                        },
                    ] {
                        q.order = order;
                        let first = store.item_query(&key, &q, "", 1).await.unwrap();
                        assert!(first.has_more && !first.through.is_empty());
                        for (phase, after) in [("first", ""), ("resume", first.through.as_str())] {
                            let case = format!(
                                "relation {direction:?} {mode:?} targets={count} filtered={filtered} {:?} {phase}",
                                q.order
                            );
                            let plan = store.item_query_explain(&key, &q, after, 1).await.unwrap();
                            let edge = assert_sqlite_adjacency(&plan, direction, &case);
                            let target = sqlite_plan_position(&plan, "SEARCH", "rt", &case);
                            assert!(edge < target, "{case}: expected edge -> target: {plan:#?}");
                        }
                    }
                }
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
    cursor_and_admission_contract(&store).await;
    unindexed_contract(&store).await;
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
    cursor_and_admission_contract(&store).await;
    unindexed_contract(&store).await;
    store.close().await.unwrap();
}
