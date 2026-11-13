//! Real Store contracts for complete small-scope admission and public pages.
use super::*;
use md5::{Digest, Md5};
use serde_json::json;

fn create(name: &str, kind: &str, title: &str) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.into(),
        kind: ItemContentKind::Metadata,
        types: vec![kind.into()],
        title: title.into(),
        properties: ItemProperties::new(),
        file: None,
    }
}

fn link(name: &str, parent: ItemRef, child: ItemRef, relation: &str) -> ItemMutation {
    ItemMutation::Link {
        temp_id: name.into(),
        parent,
        child,
        relation: relation.into(),
        types: vec![],
        name: name.into(),
        properties: ItemProperties::new(),
        order: ItemOrderTarget::End,
    }
}

fn descendants(root: &str, kind: &str, direction: ItemSortDirection) -> ItemQuery {
    ItemQuery {
        scope: ItemQueryScope::Reachable {
            root: root.into(),
            relation: "contains".into(),
            direction: ItemRelationDirection::Outgoing,
            depth: ItemQueryDepth::All,
            include_self: false,
        },
        predicate: ItemFilter {
            types: vec![kind.into()],
            properties: vec![],
        }
        .into(),
        order: vec![ItemQueryOrder::Title { direction }],
    }
}

async fn admission(
    store: &Store,
    key: &ItemSpaceKey,
    point: &ItemReadPoint,
    query: &ItemQuery,
    after: &str,
    expected: bool,
) {
    let (tx, prepared) = store
        .item_query_prepared(key, point, query, after, 128, QueryMode::Page)
        .await
        .unwrap();
    let sql = tx.get_database_backend().build(&prepared.select).sql;
    assert_eq!(sql.contains("\"small_descendants\""), expected);
    if expected {
        assert_eq!(prepared.prefix_proof, None);
        assert!(!sql.contains("LIMIT 4096"));
        assert!(!sql.contains("LIMIT 4097"));
    }
    tx.commit().await.unwrap();
}

async fn pages(
    store: &Store,
    key: &ItemSpaceKey,
    point: &ItemReadPoint,
    query: &ItemQuery,
    mut expected: Vec<(String, String)>,
) -> String {
    let [ItemQueryOrder::Title { direction }] = query.order.as_slice() else {
        unreachable!()
    };
    expected.sort_by(|a, b| {
        let title = a.0.as_bytes().cmp(b.0.as_bytes());
        let title = if *direction == ItemSortDirection::Desc {
            title.reverse()
        } else {
            title
        };
        title.then_with(|| a.1.cmp(&b.1))
    });
    let mut after = String::new();
    let mut first_cursor = String::new();
    for (index, (title, id)) in expected.iter().enumerate() {
        let page = store
            .item_query_at(key, point, query, &after, 1)
            .await
            .unwrap();
        assert_eq!(page.entries.len(), 1);
        assert_eq!(&page.entries[0].item.id, id);
        assert_eq!(&page.entries[0].item.title, title);
        assert_eq!(page.entries[0].edge, None);
        assert_eq!(page.has_more, index + 1 < expected.len());
        after = page.through;
        if index == 0 {
            first_cursor = after.clone();
        }
    }
    let end = store
        .item_query_at(key, point, query, &after, 1)
        .await
        .unwrap();
    assert!(end.entries.is_empty());
    assert!(!end.has_more);
    first_cursor
}

#[tokio::test]
async fn complete_scope_boundary_is_before_filters_and_cursor() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = ItemSpaceKey {
        app_id: "small-scope-boundary".into(),
        workspace_id: "query".into(),
    };
    let mut definition = create("at-definition", PROPERTY_SCHEMA_TYPE, "at");
    if let ItemMutation::Create { properties, .. } = &mut definition {
        *properties = serde_json::from_value(json!({"definition": ItemPropertyDefinition {
            name: "at".into(), value_index: true,
            value_type: ItemSchemaValueType::Any, cardinality: ItemSchemaCardinality::One,
            ref_types: vec![],
        }}))
        .unwrap();
    }
    let root = store
        .item_mutate(
            &key,
            "root",
            None,
            &[create("root", "folder", "root"), definition],
        )
        .await
        .unwrap()
        .created_items["root"]
        .clone();
    let mut ids = Vec::new();
    let mut edge_ids = Vec::new();
    // Keep the raw edge boundary free of parallel edges and cycles.
    for size in [4096, 4097] {
        for start in (ids.len()..size).step_by(256) {
            let end = (start + 256).min(size);
            let mut mutations = Vec::new();
            for index in start..end {
                let name = format!("work-{index}");
                mutations.push(create(
                    &name,
                    if index < 2 { "selected" } else { "other" },
                    "same",
                ));
            }
            // Keep fixture writes in the mutation API's existing contiguous batches.
            for index in start..end {
                mutations.push(link(
                    &format!("edge-{index}"),
                    ItemRef::Id(root.clone()),
                    ItemRef::Temp(format!("work-{index}")),
                    "contains",
                ));
            }
            let made = store
                .item_mutate(&key, &format!("seed-{start}"), None, &mutations)
                .await
                .unwrap();
            for index in start..end {
                ids.push(made.created_items[&format!("work-{index}")].clone());
                edge_ids.push(made.created_edges[&format!("edge-{index}")].clone());
            }
        }
        let query = descendants(&root, "selected", ItemSortDirection::Asc);
        let expected = ids[..2]
            .iter()
            .map(|id| ("same".into(), id.clone()))
            .collect();
        admission(
            &store,
            &key,
            &ItemReadPoint::Current,
            &query,
            "",
            size == 4096,
        )
        .await;
        let after = pages(&store, &key, &ItemReadPoint::Current, &query, expected).await;
        // A small filtered result or a cursor suffix cannot admit a wide scope.
        admission(
            &store,
            &key,
            &ItemReadPoint::Current,
            &query,
            &after,
            size == 4096,
        )
        .await;
        // Missing Time keys still count the complete scope before filters and
        // resume by UUID; a small result never admits the 4097-member scope.
        let mut expected_ids = ids[..2].to_vec();
        expected_ids.sort();
        for direction in [ItemSortDirection::Asc, ItemSortDirection::Desc] {
            let mut timed = query.clone();
            timed.order = vec![ItemQueryOrder::Time {
                path: vec!["at".into()],
                direction,
            }];
            admission(
                &store,
                &key,
                &ItemReadPoint::Current,
                &timed,
                "",
                size == 4096,
            )
            .await;
            let first = store.item_query(&key, &timed, "", 1).await.unwrap();
            assert_eq!(first.entries[0].item.id, expected_ids[0]);
            assert!(first.has_more);
            let cursor: serde_json::Value = serde_json::from_str(&first.through).unwrap();
            assert_eq!(cursor["keys"], json!([{"kind":"time","value":null}]));
            admission(
                &store,
                &key,
                &ItemReadPoint::Current,
                &timed,
                &first.through,
                size == 4096,
            )
            .await;
            let last = store
                .item_query(&key, &timed, &first.through, 128)
                .await
                .unwrap();
            assert_eq!(
                last.entries
                    .iter()
                    .map(|entry| &entry.item.id)
                    .collect::<Vec<_>>(),
                vec![&expected_ids[1]]
            );
            assert!(!last.has_more);
        }
    }
    // Reuse the wide fixture: 4095 distinct live targets, one dead target and
    // one parallel edge leave 4097 raw alive edges at the root. The sentinel
    // rejects before endpoint checks or dedup: the budget is a conservative
    // upper bound, not the filtered member count. Public results stay complete.
    store
        .item_mutate(
            &key,
            "raw-edge-sentinel",
            None,
            &[
                ItemMutation::Unlink {
                    edge_id: edge_ids[4096].clone(),
                },
                ItemMutation::Delete {
                    item: ItemRef::Id(ids[4095].clone()),
                },
                link(
                    "parallel",
                    ItemRef::Id(root.clone()),
                    ItemRef::Id(ids[0].clone()),
                    "contains",
                ),
            ],
        )
        .await
        .unwrap();
    for direction in [ItemSortDirection::Asc, ItemSortDirection::Desc] {
        let query = descendants(&root, "selected", direction);
        admission(&store, &key, &ItemReadPoint::Current, &query, "", false).await;
        let expected = ids[..2]
            .iter()
            .map(|id| ("same".into(), id.clone()))
            .collect();
        let after = pages(&store, &key, &ItemReadPoint::Current, &query, expected).await;
        admission(&store, &key, &ItemReadPoint::Current, &query, &after, false).await;
    }
    store.close().await.unwrap();
}

#[tokio::test]
async fn small_scope_pages_keep_uuid_ties_same_edge_and_retained_membership() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = ItemSpaceKey {
        app_id: "small-scope-history".into(),
        workspace_id: "query".into(),
    };
    let mut mutations = Vec::new();
    for property in ["left", "right", "rank"] {
        let mut definition = create(
            &format!("{property}-definition"),
            PROPERTY_SCHEMA_TYPE,
            property,
        );
        if let ItemMutation::Create { properties, .. } = &mut definition {
            *properties = serde_json::from_value(json!({"definition": ItemPropertyDefinition {
                name: property.into(), value_index: true,
                value_type: ItemSchemaValueType::Any, cardinality: ItemSchemaCardinality::One,
                ref_types: vec![],
            }}))
            .unwrap();
        }
        mutations.push(definition);
    }
    for (name, kind, title) in [
        ("root", "folder", "root"),
        ("a", "work", "same"),
        ("b", "work", "same"),
        ("c", "work", "0"),
        ("wrong", "work", "wrong"),
        ("dead", "work", "dead"),
        ("target", "target", "target"),
    ] {
        let mut item = create(name, kind, title);
        if let ItemMutation::Create { properties, .. } = &mut item {
            if let Some(rank) = ["a", "b", "c"].iter().position(|value| *value == name) {
                *properties = serde_json::from_value(json!({"rank": rank + 1})).unwrap();
            }
        }
        mutations.push(item);
    }
    // Parallel edges, multiple parents and the cycle fit the raw edge budget;
    // the deleted target below still consumes an edge without becoming a member.
    for (edge, parent, child, relation) in [
        ("a1", "root", "a", "contains"),
        ("a2", "root", "a", "contains"),
        ("b1", "root", "b", "contains"),
        ("c1", "root", "c", "contains"),
        ("c2", "a", "c", "contains"),
        ("cycle", "c", "root", "contains"),
        ("wrong", "root", "wrong", "other"),
        ("dead", "root", "dead", "contains"),
    ] {
        mutations.push(link(
            edge,
            ItemRef::Temp(parent.into()),
            ItemRef::Temp(child.into()),
            relation,
        ));
    }
    for (name, owner, left, right) in [
        ("a-proof", "a", true, true),
        ("b-proof", "b", true, true),
        ("c-left", "c", true, false),
        ("c-right", "c", false, true),
    ] {
        let mut edge = link(
            name,
            ItemRef::Temp(owner.into()),
            ItemRef::Temp("target".into()),
            "tagged",
        );
        if let ItemMutation::Link {
            types, properties, ..
        } = &mut edge
        {
            *types = vec!["assertion".into()];
            *properties = serde_json::from_value(json!({"left": left, "right": right})).unwrap();
        }
        mutations.push(edge);
    }
    mutations.push(ItemMutation::Delete {
        item: ItemRef::Temp("dead".into()),
    });
    let made = store
        .item_mutate(&key, "seed", None, &mutations)
        .await
        .unwrap();
    let root = &made.created_items["root"];
    let selected = |direction, evidence| {
        let mut query = descendants(root, "work", direction);
        if evidence {
            query.predicate = ItemPredicate::And {
                predicates: vec![
                    query.predicate,
                    ItemPredicate::Relation {
                        filter: ItemRelationFilter {
                            relation: "tagged".into(),
                            direction: ItemRelationDirection::Outgoing,
                            targets: vec![made.created_items["target"].clone()],
                            mode: ItemRelationMatch::All,
                            edge_predicate: ItemFilter {
                                types: vec!["assertion".into()],
                                properties: ["left", "right"]
                                    .into_iter()
                                    .map(|key| ItemPropertyFilter {
                                        path: vec![key.into()],
                                        operator: ItemPropertyOperator::Eq,
                                        value: ItemScalar::Bool(true),
                                    })
                                    .collect(),
                            }
                            .into(),
                        },
                    },
                ],
            };
        }
        query
    };
    let old_rows = |evidence: bool| {
        ["a", "b", "c"]
            .into_iter()
            .filter(|name| !evidence || *name != "c")
            .map(|name| {
                (
                    if name == "c" { "0" } else { "same" }.into(),
                    made.created_items[name].clone(),
                )
            })
            .collect::<Vec<_>>()
    };
    for direction in [ItemSortDirection::Asc, ItemSortDirection::Desc] {
        for evidence in [false, true] {
            let query = selected(direction, evidence);
            admission(&store, &key, &ItemReadPoint::Current, &query, "", true).await;
            pages(
                &store,
                &key,
                &ItemReadPoint::Current,
                &query,
                old_rows(evidence),
            )
            .await;
        }
    }
    let retained = store.item_retain_current(&key, "reader").await.unwrap();
    store
        .item_mutate(
            &key,
            "change",
            None,
            &[
                ItemMutation::Delete {
                    item: ItemRef::Id(made.created_items["a"].clone()),
                },
                ItemMutation::SetTitle {
                    item: ItemRef::Id(made.created_items["b"].clone()),
                    title: "changed".into(),
                },
                ItemMutation::SetProperty {
                    item: ItemRef::Id(made.created_items["b"].clone()),
                    key: "rank".into(),
                    value: Some(json!(4)),
                },
                ItemMutation::Unlink {
                    edge_id: made.created_edges["c1"].clone(),
                },
                ItemMutation::RemoveEdgeType {
                    edge_id: made.created_edges["b-proof"].clone(),
                    type_id: "assertion".into(),
                },
            ],
        )
        .await
        .unwrap();
    let point = ItemReadPoint::Retained(retained.clone());
    for direction in [ItemSortDirection::Asc, ItemSortDirection::Desc] {
        for evidence in [false, true] {
            let query = selected(direction, evidence);
            admission(&store, &key, &point, &query, "", true).await;
            let retained_cursor = pages(&store, &key, &point, &query, old_rows(evidence)).await;
            let current = if evidence {
                vec![]
            } else {
                vec![("changed".into(), made.created_items["b"].clone())]
            };
            pages(&store, &key, &ItemReadPoint::Current, &query, current).await;
            assert_eq!(
                store
                    .item_query_at(&key, &ItemReadPoint::Current, &query, &retained_cursor, 1)
                    .await,
                Err(ItemError::InvalidPage)
            );
        }
    }
    // Equality keeps the existing small equality driver; a threshold remains
    // an exact residual on the complete scope, including retained EAV values.
    for operator in [ItemPropertyOperator::Eq, ItemPropertyOperator::Gte] {
        let exact = operator == ItemPropertyOperator::Eq;
        let mut query = selected(ItemSortDirection::Asc, false);
        query.predicate = ItemFilter {
            types: vec!["work".into()],
            properties: vec![ItemPropertyFilter {
                path: vec!["rank".into()],
                operator,
                value: ItemScalar::Unsigned(2),
            }],
        }
        .into();
        for (read_point, expected) in [
            (
                point.clone(),
                if exact {
                    vec![("same".into(), made.created_items["b"].clone())]
                } else {
                    vec![
                        ("same".into(), made.created_items["b"].clone()),
                        ("0".into(), made.created_items["c"].clone()),
                    ]
                },
            ),
            (
                ItemReadPoint::Current,
                if exact {
                    vec![]
                } else {
                    vec![("changed".into(), made.created_items["b"].clone())]
                },
            ),
        ] {
            admission(&store, &key, &read_point, &query, "", !exact).await;
            pages(&store, &key, &read_point, &query, expected).await;
        }
    }
    // Unsupported scopes still use the existing builders, even when empty.
    let mut query = selected(ItemSortDirection::Asc, false);
    for scope in [
        ItemQueryScope::All,
        ItemQueryScope::Children {
            parent: root.clone(),
            relation: "contains".into(),
        },
        ItemQueryScope::Reachable {
            root: root.clone(),
            relation: "contains".into(),
            direction: ItemRelationDirection::Incoming,
            depth: ItemQueryDepth::All,
            include_self: false,
        },
        ItemQueryScope::Reachable {
            root: root.clone(),
            relation: "contains".into(),
            direction: ItemRelationDirection::Outgoing,
            depth: ItemQueryDepth::UpTo { hops: 1 },
            include_self: false,
        },
        ItemQueryScope::Reachable {
            root: root.clone(),
            relation: "contains".into(),
            direction: ItemRelationDirection::Outgoing,
            depth: ItemQueryDepth::All,
            include_self: true,
        },
    ] {
        query.scope = scope;
        query.order = if matches!(query.scope, ItemQueryScope::Children { .. }) {
            vec![]
        } else {
            vec![ItemQueryOrder::Title {
                direction: ItemSortDirection::Asc,
            }]
        };
        admission(&store, &key, &ItemReadPoint::Current, &query, "", false).await;
    }
    // The live target has no outgoing contains edges; a missing root is also
    // an empty complete scope, for both current and retained inputs.
    for empty_root in [
        made.created_items["target"].clone(),
        uuid::Uuid::new_v4().to_string(),
    ] {
        let query = descendants(&empty_root, "work", ItemSortDirection::Asc);
        for read_point in [ItemReadPoint::Current, point.clone()] {
            admission(&store, &key, &read_point, &query, "", true).await;
            pages(&store, &key, &read_point, &query, vec![]).await;
        }
    }
    store
        .item_mutate(
            &key,
            "delete-root",
            None,
            &[ItemMutation::Delete {
                item: ItemRef::Id(root.clone()),
            }],
        )
        .await
        .unwrap();
    let query = selected(ItemSortDirection::Asc, false);
    admission(&store, &key, &ItemReadPoint::Current, &query, "", true).await;
    pages(&store, &key, &ItemReadPoint::Current, &query, vec![]).await;
    pages(&store, &key, &point, &query, old_rows(false)).await;
    store.item_release_retained(&retained).await.unwrap();
    store.close().await.unwrap();
}

async fn shuffle_relation_pages(
    store: &Store,
    key: &ItemSpaceKey,
    point: &ItemReadPoint,
    query: &ItemQuery,
    mut expected: Vec<String>,
    relation_driver: bool,
    range_driver: bool,
) -> String {
    let [ItemQueryOrder::Shuffle { seed }] = query.order.as_slice() else {
        unreachable!()
    };
    expected.sort_by_cached_key(|id| {
        (
            Md5::digest(format!("weft-item-shuffle-v1:{seed:016x}:{id}")),
            id.clone(),
        )
    });
    let mut after = String::new();
    let mut first_cursor = String::new();
    // Inspect the real async planner on first, continuation and exhausted pages.
    for index in 0..=expected.len() {
        let (tx, prepared) = store
            .item_query_prepared(key, point, query, &after, 1, QueryMode::Page)
            .await
            .unwrap();
        let sql = tx.get_database_backend().build(&prepared.select).sql;
        assert_eq!(sql.contains(" AS \"rc\""), relation_driver);
        assert_eq!(sql.contains(" AS \"candidate\""), !relation_driver);
        assert_eq!(
            sql.contains("\"integer_upper_candidates\"")
                || sql.contains("\"integer_lower_candidates\""),
            range_driver
        );
        if matches!(query.scope, ItemQueryScope::Reachable { .. }) {
            assert!(sql.contains("\"re\".\"parent_id\" = \"r\".\"id\""));
            assert!(!sql.contains("\"rn\".\"item_id\" = \"i\".\"item_id\""));
        }
        tx.commit().await.unwrap();
        let page = store
            .item_query_at(key, point, query, &after, 1)
            .await
            .unwrap();
        if let Some(id) = expected.get(index) {
            assert_eq!(page.entries.len(), 1);
            assert_eq!(&page.entries[0].item.id, id);
            assert_eq!(page.entries[0].edge, None);
            assert_eq!(page.has_more, index + 1 < expected.len());
            assert_ne!(page.through, after);
            assert!(page.through.len() <= 4096);
            after = page.through;
            if index == 0 {
                first_cursor = after.clone();
            }
        } else {
            assert!(page.entries.is_empty());
            assert!(!page.has_more);
            assert_eq!(page.through, after);
        }
    }
    first_cursor
}

async fn shuffle_relation_overflow_contract(store: &Store) {
    use ItemPropertyOperator::{Eq, Gt, Gte, Lt};

    let key = ItemSpaceKey {
        app_id: "shuffle-relation-overflow".into(),
        workspace_id: uuid::Uuid::new_v4().to_string(),
    };
    let mut mutations = Vec::new();
    for name in ["left", "right", "rating"] {
        let mut definition = create(&format!("schema-{name}"), PROPERTY_SCHEMA_TYPE, name);
        if let ItemMutation::Create { properties, .. } = &mut definition {
            *properties = serde_json::from_value(json!({"definition": ItemPropertyDefinition {
                name: name.into(), value_index: true,
                value_type: ItemSchemaValueType::Any, cardinality: ItemSchemaCardinality::One,
                ref_types: vec![],
            }}))
            .unwrap();
        }
        mutations.push(definition);
    }
    for name in ["root", "t1", "t2", "dead-target"] {
        mutations.push(create(name, "target", name));
    }
    for (name, rating) in [
        ("a", 20),
        ("b", 80),
        ("c", 95),
        ("outside", 40),
        ("partial", 60),
        ("split", 60),
        ("unlinked", 60),
        ("dead-work", 60),
        ("wrong-kind", 60),
        ("wrong-proof", 60),
    ] {
        let mut item = create(
            name,
            if name == "wrong-kind" {
                "other"
            } else {
                "work"
            },
            name,
        );
        if let ItemMutation::Create { properties, .. } = &mut item {
            // The two range bounds must be allowed to use different values.
            let rating = if name == "a" {
                json!([10, 100])
            } else {
                json!(rating)
            };
            *properties = serde_json::from_value(json!({"rating": rating})).unwrap();
        }
        mutations.push(item);
        if name != "outside" {
            mutations.push(link(
                &format!("scope-{name}"),
                ItemRef::Temp("root".into()),
                ItemRef::Temp(name.into()),
                "contains",
            ));
        }
    }
    let proof = |name: &str, parent: ItemRef, child: ItemRef, left: bool, right: bool| {
        let mut edge = link(name, parent, child, "tagged");
        if let ItemMutation::Link {
            types, properties, ..
        } = &mut edge
        {
            *types = vec!["assertion".into()];
            *properties = serde_json::from_value(json!({"left": left, "right": right})).unwrap();
        }
        edge
    };
    for owner in [
        "a",
        "b",
        "c",
        "outside",
        "unlinked",
        "dead-work",
        "wrong-kind",
        "wrong-proof",
    ] {
        for target in ["t1", "t2"] {
            let mut edge = proof(
                &format!("{owner}-{target}"),
                ItemRef::Temp(owner.into()),
                ItemRef::Temp(target.into()),
                true,
                true,
            );
            if owner == "wrong-proof" {
                if let ItemMutation::Link { types, .. } = &mut edge {
                    types.clear();
                }
            }
            mutations.push(edge);
        }
    }
    for (name, owner, target, left, right) in [
        ("partial", "partial", "t1", true, true),
        ("split-left", "split", "t1", true, false),
        ("split-right", "split", "t1", false, true),
        ("split-t2", "split", "t2", true, true),
        ("dead-target", "a", "dead-target", true, true),
    ] {
        mutations.push(proof(
            name,
            ItemRef::Temp(owner.into()),
            ItemRef::Temp(target.into()),
            left,
            right,
        ));
    }
    for (owner, target) in [("a", "t1"), ("b", "t2")] {
        mutations.push(link(
            &format!("inspect-{owner}"),
            ItemRef::Temp(owner.into()),
            ItemRef::Temp(target.into()),
            "inspects",
        ));
    }
    let made = store
        .item_mutate(&key, "seed", None, &mutations)
        .await
        .unwrap();
    let ids = &made.created_items;
    store
        .item_mutate(
            &key,
            "tombstones",
            None,
            &[
                ItemMutation::Delete {
                    item: ItemRef::Id(ids["dead-work"].clone()),
                },
                ItemMutation::Delete {
                    item: ItemRef::Id(ids["dead-target"].clone()),
                },
                ItemMutation::Unlink {
                    edge_id: made.created_edges["unlinked-t2"].clone(),
                },
            ],
        )
        .await
        .unwrap();
    // Exceed the unchanged raw 4096 budget without adding a distinct Item or
    // target. The incomplete/split/tombstoned witnesses remain independent.
    let mut parallel_edges = 0;
    for start in (0..4097).step_by(256) {
        let mutations: Vec<_> = (start..std::cmp::min(start + 256, 4097))
            .map(|index| {
                proof(
                    &format!("parallel-{index}"),
                    ItemRef::Id(ids["a"].clone()),
                    ItemRef::Id(ids["t1"].clone()),
                    true,
                    true,
                )
            })
            .collect();
        parallel_edges += store
            .item_mutate(&key, &format!("parallel-{start}"), None, &mutations)
            .await
            .unwrap()
            .created_edges
            .len();
    }
    assert_eq!(parallel_edges, 4097);
    let retained = store.item_retain_current(&key, "reader").await.unwrap();
    // Current loses b's complete All proof; Retained keeps that exact edge.
    store
        .item_mutate(
            &key,
            "change-proof",
            None,
            &[ItemMutation::RemoveEdgeType {
                edge_id: made.created_edges["b-t2"].clone(),
                type_id: "assertion".into(),
            }],
        )
        .await
        .unwrap();
    let selected = |reachable: bool, targets: &[&str], property: Option<ItemPropertyOperator>| {
        let mut predicates = vec![
            ItemPredicate::from(ItemFilter {
                types: vec!["work".into()],
                properties: vec![],
            }),
            ItemPredicate::Relation {
                filter: ItemRelationFilter {
                    relation: "tagged".into(),
                    direction: ItemRelationDirection::Outgoing,
                    targets: targets.iter().map(|name| ids[*name].clone()).collect(),
                    mode: ItemRelationMatch::All,
                    edge_predicate: ItemFilter {
                        types: vec!["assertion".into()],
                        properties: ["left", "right"]
                            .into_iter()
                            .map(|name| ItemPropertyFilter {
                                path: vec![name.into()],
                                operator: Eq,
                                value: ItemScalar::Bool(true),
                            })
                            .collect(),
                    }
                    .into(),
                },
            },
        ];
        if let Some(operator) = property {
            let mut filter = ItemFilter {
                types: vec![],
                properties: vec![ItemPropertyFilter {
                    path: vec!["rating".into()],
                    operator,
                    value: ItemScalar::Integer(match operator {
                        Lt => 90,
                        Gt => 50,
                        Eq => 80,
                        _ => unreachable!(),
                    }),
                }],
            };
            if operator == Lt {
                filter.types.push("work".into());
                filter.properties.push(ItemPropertyFilter {
                    path: vec!["rating".into()],
                    operator: Gte,
                    value: ItemScalar::Integer(20),
                });
                let selected: ItemPredicate = filter.into();
                predicates[0] = selected.clone();
                predicates.push(ItemPredicate::Or {
                    predicates: vec![
                        selected.clone(),
                        ItemPredicate::Not {
                            predicate: Box::new(selected),
                        },
                    ],
                });
            } else {
                predicates.push(filter.into());
            }
        }
        ItemQuery {
            scope: if reachable {
                descendants(&ids["root"], "work", ItemSortDirection::Asc).scope
            } else {
                ItemQueryScope::All
            },
            predicate: ItemPredicate::And { predicates },
            order: vec![ItemQueryOrder::Shuffle { seed: 42 }],
        }
    };
    let incoming = |targets: &[&str]| {
        let mut query = selected(false, targets, None);
        let ItemPredicate::And { predicates } = &mut query.predicate else {
            unreachable!()
        };
        predicates[0] = ItemFilter {
            types: vec!["target".into()],
            properties: vec![],
        }
        .into();
        let ItemPredicate::Relation { filter } = &mut predicates[1] else {
            unreachable!()
        };
        filter.direction = ItemRelationDirection::Incoming;
        query
    };
    for point in [
        ItemReadPoint::Current,
        ItemReadPoint::Retained(retained.clone()),
    ] {
        let query = selected(false, &["t1", "t2"], None).normalized().unwrap();
        let tx = store.item_query_snapshot().await.unwrap();
        let input = QuerySource::resolve(&tx, &key, &point).await.unwrap();
        assert!(
            !relations::small_candidate(
                &input,
                &tx,
                &key,
                relations::candidate(&query.predicate).unwrap(),
            )
            .await
            .unwrap()
        );
        tx.commit().await.unwrap();
        for reachable in [false, true] {
            for (property, targets, names) in [
                (None, vec!["t1", "t2"], vec!["a", "b", "c", "outside"]),
                (Some(Lt), vec!["t1", "t2"], vec!["a", "b", "outside"]),
                (Some(Gt), vec!["t1", "t2"], vec!["a", "b", "c"]),
                (Some(Eq), vec!["t1", "t2"], vec!["b"]),
                (
                    None,
                    vec!["t1"],
                    vec!["a", "b", "c", "outside", "partial", "unlinked"],
                ),
                (None, vec!["t1", "dead-target"], vec![]),
            ] {
                // Equality has its existing small reverse-scope policy; this
                // contract checks its precedence in All and overflow in Reachable.
                if reachable && property == Some(Eq) {
                    continue;
                }
                let expected = names
                    .into_iter()
                    .filter(|name| !(reachable && *name == "outside"))
                    .filter(|name| {
                        !(matches!(point, ItemReadPoint::Current)
                            && *name == "b"
                            && targets.contains(&"t2"))
                    })
                    .map(|name| ids[name].clone())
                    .collect();
                let query = selected(reachable, &targets, property);
                let cursor = shuffle_relation_pages(
                    store,
                    &key,
                    &point,
                    &query,
                    expected,
                    !matches!(property, Some(Eq | Lt | Gt)),
                    matches!(property, Some(Lt | Gt)),
                )
                .await;
                if !reachable && property.is_none() && targets == ["t1", "t2"] {
                    let mut changed = query.clone();
                    changed.order = vec![ItemQueryOrder::Shuffle { seed: 43 }];
                    assert_eq!(
                        store
                            .item_query_at(&key, &point, &changed, &cursor, 1)
                            .await,
                        Err(ItemError::InvalidPage)
                    );
                    if matches!(point, ItemReadPoint::Retained(_)) {
                        assert_eq!(
                            store
                                .item_query_at(&key, &ItemReadPoint::Current, &query, &cursor, 1)
                                .await,
                            Err(ItemError::InvalidPage)
                        );
                    }
                }
            }
        }
        // Reverse the existing parallel, split and dead-endpoint witnesses.
        for (target, current, retained) in [
            ("b", vec!["t1"], vec!["t1", "t2"]),
            ("split", vec![], vec![]),
            ("dead-work", vec![], vec![]),
        ] {
            let mut query = incoming(&["a", target]);
            if target == "split" {
                // t2 has a complete split-t2 edge; only t1 has split evidence.
                let ItemPredicate::And { predicates } = &mut query.predicate else {
                    unreachable!()
                };
                predicates.push(ItemPredicate::Ids {
                    ids: vec![ids["t1"].clone()],
                });
            }
            let expected = if matches!(point, ItemReadPoint::Current) {
                current
            } else {
                retained
            };
            shuffle_relation_pages(
                store,
                &key,
                &point,
                &query,
                expected.into_iter().map(|name| ids[name].clone()).collect(),
                true,
                false,
            )
            .await;
        }
        // All inside Exists belongs to the reached target, not the outer work
        // or another target with complete evidence. Only t1 stays complete.
        let nested = ItemQuery {
            scope: ItemQueryScope::All,
            predicate: ItemPredicate::And {
                predicates: vec![
                    ItemFilter {
                        types: vec!["work".into()],
                        properties: vec![],
                    }
                    .into(),
                    ItemPredicate::Exists {
                        relation: "inspects".into(),
                        direction: ItemRelationDirection::Outgoing,
                        edge_predicate: ItemEdgePredicate::default(),
                        target_predicate: Box::new(incoming(&["a", "b"]).predicate),
                    },
                ],
            },
            order: vec![ItemQueryOrder::Shuffle { seed: 42 }],
        };
        let expected = if matches!(point, ItemReadPoint::Current) {
            vec![ids["a"].clone()]
        } else {
            vec![ids["a"].clone(), ids["b"].clone()]
        };
        shuffle_relation_pages(store, &key, &point, &nested, expected, false, false).await;
    }
    store.item_release_retained(&retained).await.unwrap();
}

#[tokio::test]
async fn sqlite_shuffle_relation_overflow_keeps_complete_pages() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    shuffle_relation_overflow_contract(&store).await;
    store.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_shuffle_relation_overflow_keeps_complete_pages() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    Store::migrate(&url).await.unwrap();
    let store = Store::open(&url).await.unwrap();
    shuffle_relation_overflow_contract(&store).await;
    store.close().await.unwrap();
}
