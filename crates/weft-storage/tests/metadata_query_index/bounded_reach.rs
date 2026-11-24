//! Bounded selectivity changes plans, never public matching or cursor identity.
use super::*;
use std::collections::BTreeMap;

fn equal(path: &str, value: i64) -> ItemPredicate {
    ItemFilter {
        types: vec![],
        properties: vec![eq(&[path], ItemScalar::Integer(value))],
    }
    .into()
}

fn title_query(predicate: ItemPredicate) -> ItemQuery {
    ItemQuery {
        scope: ItemQueryScope::All,
        predicate,
        order: vec![ItemQueryOrder::Title {
            direction: ItemSortDirection::Asc,
        }],
    }
}

fn assert_property_driver(plan: &[String], expected: bool) {
    if !expected {
        assert!(
            !plan.iter().any(|line| line.contains(" candidate ")),
            "{plan:#?}"
        );
        return;
    }
    let candidate = sqlite_plan_position(plan, "SEARCH", "candidate", "bounded equality");
    for bound in [
        "space_id=?",
        "owner_kind=?",
        "path_id=?",
        "value_hi=?",
        "value_int=?",
    ] {
        assert!(
            plan[candidate].contains(bound),
            "missing {bound}: {plan:#?}"
        );
    }
    assert!(plan[candidate].contains("USING PRIMARY KEY"), "{plan:#?}");
    let item = sqlite_plan_position(plan, "SEARCH", "i", "bounded equality");
    assert!(candidate < item, "{plan:#?}");
    // The EAV candidate now carries the local INTEGER PRIMARY KEY. The
    // public result/cursor checks below still compare the complete UUID order.
    assert!(
        sqlite_local_key_lookup(&plan[item]),
        "missing Item local-key point lookup: {plan:#?}"
    );
}

fn assert_reverse_walk(
    plan: &[String],
    direction: ItemRelationDirection,
    order: &[ItemQueryOrder],
) {
    assert!(
        plan.iter()
            .any(|line| line.contains("CORRELATED SCALAR SUBQUERY")),
        "{plan:#?}"
    );
    assert!(
        plan.iter()
            .any(|line| line.contains("CO-ROUTINE reachable")),
        "{plan:#?}"
    );
    let start = plan
        .iter()
        .position(|line| line == "RECURSIVE STEP")
        .unwrap();
    let step = &plan[start + 1..];
    let reverse = match direction {
        ItemRelationDirection::Outgoing => ItemRelationDirection::Incoming,
        ItemRelationDirection::Incoming => ItemRelationDirection::Outgoing,
    };
    let frontier = sqlite_plan_position(step, "SCAN", "r", "reverse reachability");
    let edge = assert_sqlite_adjacency(step, reverse, "reverse reachability");
    let target = sqlite_plan_position(step, "SEARCH", "rn", "reverse reachability");
    assert!(frontier < edge && edge < target, "{plan:#?}");
    let lookup = if matches!(order, [ItemQueryOrder::Shuffle { .. }]) {
        // A singleton range on the recursive endpoint keeps rank candidates
        // in the covering index. Only the selected page needs full Item rows.
        "USING COVERING INDEX weft_item_shuffle_owner (space_id=? AND alive=? AND local_id>? AND local_id<?)"
    } else {
        "USING INTEGER PRIMARY KEY (rowid=?)"
    };
    assert!(step[target].contains(lookup), "{plan:#?}");
}

async fn seed(
    store: &Store,
    key: &ItemSpaceKey,
    mutations: Vec<ItemMutation>,
) -> BTreeMap<String, String> {
    let mut ids = BTreeMap::new();
    for (batch, mutations) in mutations.chunks(64).enumerate() {
        let result = store
            .item_mutate(key, &format!("nodes-{batch}"), None, mutations)
            .await
            .unwrap();
        ids.extend(result.created_items);
    }
    ids
}

#[tokio::test]
async fn sqlite_bounded_title_threshold_and_same_selected_equality() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = space("bounded-title");
    let mut mutations = vec![
        definition("a_wide", true),
        definition("a_boundary", true),
        definition("b_unique", true),
    ];
    for index in 0..4097 {
        let name = format!("n{index:04}");
        mutations.push(create(
            &name,
            &name,
            &["work"],
            json!({
                "a_wide": 1, "a_boundary": if index < 4096 { 1 } else { 0 }, "b_unique": index
            }),
        ));
    }
    let ids = seed(&store, &key, mutations).await;
    for (predicate, expected, candidate) in [
        (equal("a_wide", 1), (0..4097).collect::<Vec<_>>(), false),
        (equal("a_boundary", 1), (0..4096).collect(), true),
        (equal("b_unique", 5), vec![5], true),
        (equal("b_unique", 5000), vec![], true),
        // Normalization chooses a_wide before b_unique within this Filter.
        (
            ItemFilter {
                types: vec![],
                properties: vec![
                    eq(&["b_unique"], ItemScalar::Integer(5)),
                    eq(&["a_wide"], ItemScalar::Integer(1)),
                ],
            }
            .into(),
            vec![5],
            false,
        ),
        // The first mandatory Eq is wide; do not probe a later selective Eq.
        (
            ItemPredicate::And {
                predicates: vec![
                    equal("b_unique", 5),
                    ItemPredicate::And {
                        predicates: vec![equal("a_wide", 1)],
                    },
                ],
            },
            vec![5],
            false,
        ),
        // Reversing the tree makes b_unique the first mandatory Eq. Its exact
        // owning Filter must drive, even though another Filter also has Eq.
        (
            ItemPredicate::And {
                predicates: vec![
                    equal("a_wide", 1),
                    ItemPredicate::And {
                        predicates: vec![equal("b_unique", 5)],
                    },
                ],
            },
            vec![5],
            true,
        ),
    ] {
        let q = title_query(predicate);
        let expected: Vec<_> = expected
            .iter()
            .map(|index| ids[&format!("n{index:04}")].clone())
            .collect();
        assert_eq!(nodes(&store, &key, &q, &[128]).await, expected);
        let first = store.item_query(&key, &q, "", 2).await.unwrap();
        assert_eq!(
            first
                .entries
                .iter()
                .map(|e| e.item.id.clone())
                .collect::<Vec<_>>(),
            expected.iter().take(2).cloned().collect::<Vec<_>>()
        );
        let next = store.item_query(&key, &q, &first.through, 3).await.unwrap();
        assert_eq!(
            next.entries
                .iter()
                .map(|e| e.item.id.clone())
                .collect::<Vec<_>>(),
            expected.iter().skip(2).take(3).cloned().collect::<Vec<_>>()
        );
        for after in ["", first.through.as_str()] {
            let plan = store.item_query_explain(&key, &q, after, 2).await.unwrap();
            assert_property_driver(&plan, candidate);
        }
    }
    // Wide Eq retains the forward Reachable strategy too. No edges are needed
    // for this include-self case; the broad index count still must not be small.
    let mut q = title_query(equal("a_wide", 1));
    q.scope = ItemQueryScope::Reachable {
        root: ids["n0000"].clone(),
        relation: "contains".into(),
        direction: ItemRelationDirection::Outgoing,
        depth: ItemQueryDepth::All,
        include_self: true,
    };
    assert_eq!(
        nodes(&store, &key, &q, &[1]).await,
        vec![ids["n0000"].clone()]
    );
    let plan = store.item_query_explain(&key, &q, "", 1).await.unwrap();
    assert_property_driver(&plan, false);
    let step = plan
        .iter()
        .position(|line| line == "RECURSIVE STEP")
        .unwrap();
    assert_sqlite_adjacency(
        &plan[step + 1..],
        ItemRelationDirection::Outgoing,
        "wide forward reachability",
    );
    store.close().await.unwrap();
}

pub(super) async fn reachability_contract(store: &Store, sqlite_plans: bool) {
    use ItemRelationDirection::{Incoming, Outgoing};
    let key = space("bounded-reach");
    let mut mutations = vec![definition("ordinal", true)];
    for index in 0..=70 {
        let name = format!("n{index:02}");
        mutations.push(create(&name, &name, &["work"], json!({"ordinal": index})));
    }
    for (name, ordinal) in [
        ("spare", 100),
        ("dead-mid", 101),
        ("dead-leaf", 102),
        ("unlinked", 103),
        ("outside", 104),
    ] {
        mutations.push(create(name, name, &["work"], json!({"ordinal": ordinal})));
    }
    let ids = seed(store, &key, mutations).await;
    let mut links = (1..=70)
        .map(|index| {
            (
                format!("n{:02}", index - 1),
                format!("n{index:02}"),
                "contains",
            )
        })
        .collect::<Vec<_>>();
    links.extend([
        ("n01".into(), "n02".into(), "contains"), // parallel assertion
        ("n02".into(), "n00".into(), "contains"), // cycle including root
        ("n00".into(), "spare".into(), "contains"),
        ("spare".into(), "n02".into(), "contains"), // same-length second path
        ("n00".into(), "dead-mid".into(), "contains"),
        ("dead-mid".into(), "dead-leaf".into(), "contains"),
        ("n00".into(), "outside".into(), "other"),
    ]);
    let mutations = links
        .iter()
        .enumerate()
        .map(|(index, (parent, child, relation))| ItemMutation::Link {
            temp_id: format!("e{index}"),
            parent: ItemRef::Id(ids[parent].clone()),
            child: ItemRef::Id(ids[child].clone()),
            relation: (*relation).into(),
            types: vec![],
            name: String::new(),
            properties: Default::default(),
            order: ItemOrderTarget::End,
        })
        .collect::<Vec<_>>();
    for (index, batch) in mutations.chunks(64).enumerate() {
        store
            .item_mutate(&key, &format!("links-{index}"), None, batch)
            .await
            .unwrap();
    }
    // Reuse this graph's depth, cycle, multi-parent and deleted-path witnesses
    // for bounded relation candidates as well as property candidates.
    let mut candidates = Vec::new();
    for (name, id) in &ids {
        if name.starts_with("schema-") {
            continue;
        }
        for (direction, parent, child) in
            [("in", &ids["outside"], id), ("out", id, &ids["outside"])]
        {
            candidates.push(ItemMutation::Link {
                temp_id: format!("candidate-{direction}-{name}"),
                parent: ItemRef::Id(parent.clone()),
                child: ItemRef::Id(child.clone()),
                relation: "selected".into(),
                types: vec![],
                name: String::new(),
                properties: Default::default(),
                order: ItemOrderTarget::End,
            });
        }
    }
    for (index, batch) in candidates.chunks(64).enumerate() {
        store
            .item_mutate(&key, &format!("candidates-{index}"), None, batch)
            .await
            .unwrap();
    }
    let removed = store
        .item_mutate(
            &key,
            "removed-edge",
            None,
            &[ItemMutation::Link {
                temp_id: "removed".into(),
                parent: ItemRef::Id(ids["n00"].clone()),
                child: ItemRef::Id(ids["unlinked"].clone()),
                relation: "contains".into(),
                types: vec![],
                name: String::new(),
                properties: Default::default(),
                order: ItemOrderTarget::End,
            }],
        )
        .await
        .unwrap();
    store
        .item_mutate(
            &key,
            "delete-proof",
            None,
            &[
                ItemMutation::Delete {
                    item: ItemRef::Id(ids["dead-mid"].clone()),
                },
                ItemMutation::Unlink {
                    edge_id: removed.created_edges["removed"].clone(),
                },
            ],
        )
        .await
        .unwrap();
    for (direction, root, ordinal, depth, include_self, expected) in [
        (Outgoing, "n00", 70, ItemQueryDepth::All, false, Some("n70")),
        (
            Outgoing,
            "n00",
            64,
            ItemQueryDepth::UpTo { hops: 64 },
            false,
            Some("n64"),
        ),
        (
            Outgoing,
            "n00",
            65,
            ItemQueryDepth::UpTo { hops: 64 },
            false,
            None,
        ),
        (
            Outgoing,
            "n00",
            2,
            ItemQueryDepth::UpTo { hops: 2 },
            false,
            Some("n02"),
        ),
        (
            Outgoing,
            "n00",
            2,
            ItemQueryDepth::UpTo { hops: 1 },
            false,
            None,
        ),
        (
            Outgoing,
            "n00",
            0,
            ItemQueryDepth::UpTo { hops: 0 },
            true,
            Some("n00"),
        ),
        (Outgoing, "n00", 0, ItemQueryDepth::All, false, None),
        (Outgoing, "n00", 101, ItemQueryDepth::All, false, None),
        (Outgoing, "n00", 102, ItemQueryDepth::All, false, None),
        (Outgoing, "n00", 103, ItemQueryDepth::All, false, None),
        (Outgoing, "n00", 104, ItemQueryDepth::All, false, None),
        (Incoming, "n70", 0, ItemQueryDepth::All, false, Some("n00")),
        (
            Incoming,
            "n70",
            6,
            ItemQueryDepth::UpTo { hops: 64 },
            false,
            Some("n06"),
        ),
        (
            Incoming,
            "n70",
            5,
            ItemQueryDepth::UpTo { hops: 64 },
            false,
            None,
        ),
        (
            Incoming,
            "n70",
            70,
            ItemQueryDepth::UpTo { hops: 0 },
            true,
            Some("n70"),
        ),
    ] {
        for order in [
            vec![],
            vec![ItemQueryOrder::Title {
                direction: ItemSortDirection::Asc,
            }],
            vec![ItemQueryOrder::Time {
                path: vec!["ordinal".into()],
                direction: ItemSortDirection::Asc,
            }],
            vec![ItemQueryOrder::Shuffle { seed: u64::MAX }],
        ] {
            let q = ItemQuery {
                scope: ItemQueryScope::Reachable {
                    root: ids[root].clone(),
                    relation: "contains".into(),
                    direction,
                    depth,
                    include_self,
                },
                predicate: ItemPredicate::And {
                    predicates: vec![ItemPredicate::And {
                        predicates: vec![equal("ordinal", ordinal)],
                    }],
                },
                order,
            };
            let expected: Vec<_> = expected.into_iter().map(|name| ids[name].clone()).collect();
            assert_eq!(nodes(store, &key, &q, &[1]).await, expected);
            let first = store.item_query(&key, &q, "", 1).await.unwrap();
            for after in ["", first.through.as_str()] {
                let plan = store.item_query_explain(&key, &q, after, 1).await.unwrap();
                if sqlite_plans {
                    assert_property_driver(&plan, true);
                    assert_reverse_walk(&plan, direction, &q.order);
                }
            }
            if matches!(
                q.order.first(),
                Some(ItemQueryOrder::Time { .. } | ItemQueryOrder::Shuffle { .. })
            ) {
                let name = match ordinal {
                    0..=70 => format!("n{ordinal:02}"),
                    100 => "spare".into(),
                    101 => "dead-mid".into(),
                    102 => "dead-leaf".into(),
                    103 => "unlinked".into(),
                    104 => "outside".into(),
                    _ => unreachable!(),
                };
                let mut q = q.clone();
                q.predicate = ItemPredicate::And {
                    predicates: vec![
                        ItemPredicate::Ids {
                            ids: vec![ids[&name].clone()],
                        },
                        ItemPredicate::And {
                            predicates: vec![
                                clause(
                                    "selected",
                                    direction,
                                    vec![ids["outside"].clone(); 2],
                                    ItemRelationMatch::All,
                                )
                                .into(),
                            ],
                        },
                    ],
                };
                assert_eq!(nodes(store, &key, &q, &[1]).await, expected);
                let first = store.item_query(&key, &q, "", 1).await.unwrap();
                for after in ["", first.through.as_str()] {
                    let plan = store.item_query_explain(&key, &q, after, 1).await.unwrap();
                    if sqlite_plans {
                        // The mandatory ID now drives before relation candidates.
                        // Keep the complete scope proof, but do not enumerate its
                        // descendants or scan a relation-wide candidate stream.
                        let item =
                            sqlite_plan_position(&plan, "SEARCH", "i", "bounded ID reachability");
                        assert!(plan[item].contains("item_id=?"), "{plan:#?}");
                        assert!(
                            !plan
                                .iter()
                                .any(|line| line.contains(" rc ")
                                    || line.contains("small_descendants")),
                            "{plan:#?}"
                        );
                        assert_reverse_walk(&plan, direction, &q.order);
                    }
                }
            }
        }
    }
    // No mandatory equality: OR must retain both matches, and NOT/Exists must
    // not donate a nested Eq to the top-level candidate or reverse traversal.
    for (predicate, expected) in [
        (
            ItemPredicate::Or {
                predicates: vec![
                    equal("ordinal", 70),
                    ItemPredicate::Ids {
                        ids: vec![ids["n01"].clone()],
                    },
                ],
            },
            vec!["n01".to_owned(), "n70".to_owned()],
        ),
        (
            ItemPredicate::Not {
                predicate: Box::new(equal("ordinal", 70)),
            },
            (1..70)
                .map(|i| format!("n{i:02}"))
                .chain(["spare".into()])
                .collect::<Vec<_>>(),
        ),
    ] {
        let mut q = title_query(predicate);
        q.scope = ItemQueryScope::Reachable {
            root: ids["n00"].clone(),
            relation: "contains".into(),
            direction: Outgoing,
            depth: ItemQueryDepth::All,
            include_self: false,
        };
        let expected = expected
            .iter()
            .map(|name| ids[name].clone())
            .collect::<Vec<_>>();
        assert_eq!(nodes(store, &key, &q, &[2, 3]).await, expected);
        if sqlite_plans {
            assert_property_driver(
                &store.item_query_explain(&key, &q, "", 1).await.unwrap(),
                false,
            );
        }
    }
    let q = title_query(ItemPredicate::Exists {
        relation: "contains".into(),
        direction: Outgoing,
        edge_predicate: ItemEdgePredicate::default(),
        target_predicate: Box::new(equal("ordinal", 70)),
    });
    assert_eq!(nodes(store, &key, &q, &[1]).await, vec![ids["n69"].clone()]);
    if sqlite_plans {
        assert_property_driver(
            &store.item_query_explain(&key, &q, "", 1).await.unwrap(),
            false,
        );
    }
    let invalid = title_query(equal("not-indexed", 1));
    assert_eq!(
        store.item_query(&key, &invalid, "", 1).await,
        Err(ItemError::PropertyNotIndexed {
            property: "not-indexed".into()
        })
    );
    assert_eq!(
        store.item_query_explain(&key, &invalid, "", 1).await,
        Err(ItemError::PropertyNotIndexed {
            property: "not-indexed".into()
        })
    );
    store
        .item_mutate(
            &key,
            "delete-root",
            None,
            &[ItemMutation::Delete {
                item: ItemRef::Id(ids["n00"].clone()),
            }],
        )
        .await
        .unwrap();
    let mut q = title_query(equal("ordinal", 70));
    q.scope = ItemQueryScope::Reachable {
        root: ids["n00"].clone(),
        relation: "contains".into(),
        direction: Outgoing,
        depth: ItemQueryDepth::All,
        include_self: true,
    };
    assert!(nodes(store, &key, &q, &[1]).await.is_empty());
}

#[tokio::test]
async fn sqlite_bounded_reverse_reachability_contract() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    reachability_contract(&store, true).await;
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_bounded_relation_keeps_wide_forward_and_cursor_identity() {
    use ItemRelationDirection::{Incoming, Outgoing};
    use ItemRelationMatch::{All, Any, None as NoTargets};
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = space("bounded-relation");
    let mut mutations = vec![
        definition("published", true),
        definition("role", true),
        definition("source", true),
        definition("confirmed", true),
    ];
    for name in ["root", "author", "tag0", "tag1", "exclude"] {
        mutations.push(create(name, name, &["target"], json!({})));
    }
    for name in ["a", "b", "c", "split", "only", "excluded"] {
        mutations.push(create(
            name,
            name,
            &["work"],
            json!({"published": if name == "c" { 10 } else { 30 }}),
        ));
        mutations.push(link(
            &format!("path-{name}"),
            "root",
            name,
            "contains",
            json!({}),
        ));
        for tag in ["tag0", "tag1"] {
            if name == "only" && tag == "tag1" {
                continue;
            }
            mutations.push(link(
                &format!("{name}-{tag}"),
                name,
                tag,
                "tagged",
                json!({"source": "primary", "confirmed": true}),
            ));
        }
    }
    mutations.push(link("cycle", "b", "root", "contains", json!({})));
    mutations.push(link("parallel-path", "root", "a", "contains", json!({})));
    mutations.push(link(
        "excluded-tag",
        "excluded",
        "exclude",
        "tagged",
        json!({"source": "primary", "confirmed": true}),
    ));
    // This seed fits one mutation batch so all temporary references resolve.
    let made = store
        .item_mutate(&key, "nodes", None, &mutations)
        .await
        .unwrap();
    let ids = &made.created_items;
    let mut duplicate = String::new();
    let mut assertions = Vec::new();
    for index in 0..4097 {
        let (work, role, confirmed) = match index {
            1 => ("b", "creator", true),
            2 => ("c", "creator", true),
            3 => ("split", "creator", false),
            4 => ("split", "editor", true),
            5 => ("only", "creator", true),
            6 => ("excluded", "creator", true),
            _ => ("a", "creator", true),
        };
        assertions.push(ItemMutation::Link {
            temp_id: format!("author-{index}"),
            parent: ItemRef::Id(ids["author"].clone()),
            child: ItemRef::Id(ids[work].clone()),
            relation: "authored".into(),
            types: vec!["proof".into()],
            name: String::new(),
            properties: serde_json::from_value(json!({
                "role": role, "source": "primary", "confirmed": confirmed,
            }))
            .unwrap(),
            order: ItemOrderTarget::End,
        });
    }
    for (index, batch) in assertions.chunks(64).enumerate() {
        let result = store
            .item_mutate(&key, &format!("assertions-{index}"), None, batch)
            .await
            .unwrap();
        if let Some(edge) = result.created_edges.get("author-4096") {
            duplicate = edge.clone();
        }
    }
    assert!(!duplicate.is_empty());
    let evidence = |author: bool| {
        let mut properties = vec![
            eq(&["source"], ItemScalar::String("primary".into())),
            eq(&["confirmed"], ItemScalar::Bool(true)),
        ];
        if author {
            properties.push(eq(&["role"], ItemScalar::String("creator".into())));
        }
        ItemEdgePredicate::from(ItemFilter {
            types: vec!["proof".into()],
            properties,
        })
    };
    let mut author = clause("authored", Incoming, vec![ids["author"].clone(); 2], Any);
    author.edge_predicate = evidence(true);
    let mut tags = clause(
        "tagged",
        Outgoing,
        vec![
            ids["tag0"].clone(),
            ids["tag1"].clone(),
            ids["tag1"].clone(),
        ],
        All,
    );
    tags.edge_predicate = evidence(false);
    let mut exclude = clause("tagged", Outgoing, vec![ids["exclude"].clone()], NoTargets);
    exclude.edge_predicate = evidence(false);
    let mut q = ItemQuery {
        scope: ItemQueryScope::Reachable {
            root: ids["root"].clone(),
            relation: "contains".into(),
            direction: Outgoing,
            depth: ItemQueryDepth::All,
            include_self: false,
        },
        predicate: ItemPredicate::And {
            predicates: vec![
                ItemFilter {
                    types: vec!["work".into()],
                    properties: vec![],
                }
                .into(),
                author.clone().into(),
                tags.into(),
                exclude.into(),
            ],
        },
        order: vec![],
    };
    let orders = [
        vec![
            ItemQueryOrder::Time {
                path: vec!["published".into()],
                direction: ItemSortDirection::Desc,
            },
            ItemQueryOrder::Title {
                direction: ItemSortDirection::Asc,
            },
        ],
        vec![
            ItemQueryOrder::Shuffle { seed: u64::MAX },
            ItemQueryOrder::Title {
                direction: ItemSortDirection::Asc,
            },
        ],
    ];
    let mut cursors = Vec::new();
    for (index, order) in orders.iter().enumerate() {
        q.order = order.clone();
        let mut expected = vec![ids["a"].clone(), ids["b"].clone(), ids["c"].clone()];
        if index == 1 {
            expected.sort_by_key(|id| shuffle::key(u64::MAX, id));
        }
        assert_eq!(nodes(&store, &key, &q, &[1, 2]).await, expected);
        let first = store.item_query(&key, &q, "", 1).await.unwrap();
        assert!(first.has_more);
        for after in ["", first.through.as_str()] {
            let plan = store.item_query_explain(&key, &q, after, 1).await.unwrap();
            assert_sqlite_reverse_candidate(&plan, Incoming, false, "wide required relation");
            let step = plan
                .iter()
                .position(|line| line == "RECURSIVE STEP")
                .unwrap();
            assert_sqlite_adjacency(&plan[step + 1..], Outgoing, "wide forward scope");
        }
        cursors.push((first.through, expected));
    }
    // A duplicate assertion changes the conservative bound from 4097 to 4096,
    // without changing any matching Item or public cursor binding.
    store
        .item_mutate(
            &key,
            "remove-duplicate",
            None,
            &[ItemMutation::Unlink { edge_id: duplicate }],
        )
        .await
        .unwrap();
    for (order, (after, expected)) in orders.iter().zip(&cursors) {
        q.order = order.clone();
        assert_eq!(nodes(&store, &key, &q, &[1, 2]).await, *expected);
        let first = store.item_query(&key, &q, "", 1).await.unwrap();
        assert_eq!(&first.through, after);
        let rest = store.item_query(&key, &q, after, 128).await.unwrap();
        assert_eq!(
            rest.entries
                .iter()
                .map(|e| e.item.id.clone())
                .collect::<Vec<_>>(),
            expected[1..]
        );
        for after in ["", after.as_str()] {
            let plan = store.item_query_explain(&key, &q, after, 1).await.unwrap();
            assert_sqlite_reverse_candidate(&plan, Incoming, true, "bounded required relation");
            assert_reverse_walk(&plan, Outgoing, &q.order);
        }
    }
    // Admission includes all same-edge paths before even the cheap raw-edge
    // probe, regardless of whether the candidate would be small or wide.
    author.edge_predicate = ItemFilter {
        types: vec![],
        properties: vec![eq(&["unindexed"], ItemScalar::Null)],
    }
    .into();
    q.predicate = author.into();
    for result in [
        store.item_query(&key, &q, "", 1).await.map(|_| ()),
        store.item_query_explain(&key, &q, "", 1).await.map(|_| ()),
    ] {
        assert_eq!(
            result,
            Err(ItemError::PropertyNotIndexed {
                property: "unindexed".into()
            })
        );
    }
    store.close().await.unwrap();
}
