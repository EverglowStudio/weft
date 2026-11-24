//! Small real-Store fixtures following tests/selection_support conventions.
#![cfg(not(target_arch = "wasm32"))]

use crate::{Store, items::*};
use serde_json::{Value, json};
use std::collections::BTreeSet;

fn create(name: &str, kind: &str, properties: Value) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.into(),
        kind: ItemContentKind::Metadata,
        types: vec![kind.into()],
        title: name.into(),
        properties: serde_json::from_value(properties).unwrap(),
        file: None,
    }
}

fn index(name: &str) -> ItemMutation {
    create(
        &format!("index-{name}"),
        PROPERTY_SCHEMA_TYPE,
        json!({"definition": ItemPropertyDefinition {
            name: name.into(), value_index: true, value_type: ItemSchemaValueType::Any,
            cardinality: ItemSchemaCardinality::One, ref_types: vec![],
        }}),
    )
}

fn link(name: &str, parent: &str, child: &str, relation: &str, role: &str) -> ItemMutation {
    ItemMutation::Link {
        temp_id: name.into(),
        parent: ItemRef::Temp(parent.into()),
        child: ItemRef::Temp(child.into()),
        relation: relation.into(),
        types: vec![],
        name: name.into(),
        properties: serde_json::from_value(json!({"role": role})).unwrap(),
        order: ItemOrderTarget::End,
    }
}

fn step(relation: &str, direction: ItemRelationDirection, target: &str) -> DateRelationStep {
    DateRelationStep {
        relation: relation.into(),
        direction,
        edge_predicate: ItemEdgePredicate::Or {
            predicates: ["primary", "attachment"]
                .into_iter()
                .map(|role| {
                    ItemFilter {
                        types: vec![],
                        properties: vec![ItemPropertyFilter {
                            path: vec!["role".into()],
                            operator: ItemPropertyOperator::Eq,
                            value: ItemScalar::String(role.into()),
                        }],
                    }
                    .into()
                })
                .collect(),
        },
        target_predicate: ItemFilter {
            types: vec![target.into()],
            properties: vec![],
        }
        .into(),
    }
}

fn request(
    ids: Vec<String>,
    expected: ItemReadVersion,
    steps: Vec<DateRelationStep>,
) -> ItemAssertionRequest {
    ItemAssertionRequest {
        selection: ItemAssertionSelection {
            scope: ItemSelectionScope {
                selection: ItemSelection::Query {
                    query: ItemQuery {
                        scope: ItemQueryScope::All,
                        predicate: ItemPredicate::And {
                            predicates: vec![
                                ItemFilter {
                                    types: vec!["work".into()],
                                    properties: vec![ItemPropertyFilter {
                                        path: vec!["rating".into()],
                                        operator: ItemPropertyOperator::Gte,
                                        value: ItemScalar::Integer(60),
                                    }],
                                }
                                .into(),
                                ItemPredicate::Ids { ids },
                            ],
                        },
                        order: vec![],
                    },
                },
                groups: vec![],
                unit_predicate: ItemPredicate::default(),
                generation: "ordered-assertions".into(),
            },
            steps,
            groups: vec![],
            dates: None,
            expected,
        },
        order: vec![ItemAssertionOrder::Title {
            direction: ItemSortDirection::Asc,
        }],
        identity: None,
        after: String::new(),
        limit: 1,
    }
}

async fn endpoint_searches(
    store: &Store,
    key: &ItemSpaceKey,
    point: &ItemReadPoint,
    request: &ItemAssertionRequest,
) {
    let plan = store
        .item_selection_explain_at(
            key,
            point,
            &ItemSelectionExplainRequest::Assertions {
                request: request.clone(),
            },
        )
        .await
        .unwrap();
    for (index, step) in request.selection.steps.iter().enumerate() {
        let alias = format!("assertion_e{index}");
        let endpoint = match step.direction {
            ItemRelationDirection::Outgoing => "parent_key=?",
            ItemRelationDirection::Incoming => "child_key=?",
        };
        // A relation-wide SEARCH is still the regression: the known endpoint
        // must participate in the index lookup, independently of index names.
        assert!(
            plan.iter().any(|row| {
                row.starts_with(&format!("SEARCH {alias} "))
                    && row.contains("space_id=?")
                    && row.contains("relation_id=?")
                    && row.contains(endpoint)
            }),
            "missing endpoint lookup for {alias}: {plan:#?}"
        );
        assert!(
            !plan
                .iter()
                .any(|row| row.starts_with(&format!("SCAN {alias} "))),
            "unexpected traversal scan: {plan:#?}"
        );
    }
}

async fn pages_and_points(
    store: &Store,
    key: &ItemSpaceKey,
    point: &ItemReadPoint,
    request: &ItemAssertionRequest,
    expected: &[(&String, &String)],
) -> Vec<ItemAssertion> {
    let all = store
        .item_selection_assertions_at(
            key,
            point,
            &ItemAssertionRequest {
                limit: 128,
                ..request.clone()
            },
        )
        .await
        .unwrap();
    assert!(!all.has_more);
    assert_eq!(all.version, request.selection.expected);
    assert_eq!(all.entries.len(), expected.len());
    assert_eq!(
        all.entries
            .iter()
            .map(|row| (&row.unit_id, &row.edge.id))
            .collect::<BTreeSet<_>>(),
        expected.iter().copied().collect::<BTreeSet<_>>()
    );
    let mut next = request.clone();
    for (index, row) in all.entries.iter().enumerate() {
        let page = store
            .item_selection_assertions_at(key, point, &next)
            .await
            .unwrap();
        assert_eq!(page.entries, std::slice::from_ref(row));
        assert_eq!(page.version, all.version);
        assert_eq!(page.has_more, index + 1 < all.entries.len());
        assert_ne!(page.through, next.after);
        next.after = page.through;
        let exact = store
            .item_selection_assertions_at(
                key,
                point,
                &ItemAssertionRequest {
                    identity: Some(ItemAssertionIdentity {
                        unit_id: row.unit_id.clone(),
                        edge_id: row.edge.id.clone(),
                    }),
                    ..request.clone()
                },
            )
            .await
            .unwrap();
        assert_eq!(exact.entries, std::slice::from_ref(row));
        assert!(!exact.has_more);
    }
    let done = store
        .item_selection_assertions_at(key, point, &next)
        .await
        .unwrap();
    assert!(done.entries.is_empty());
    assert!(!done.has_more);
    assert_eq!(done.through, next.after);
    all.entries
}

#[tokio::test]
async fn direct_ids_keep_residual_filters_and_endpoint_searches() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = ItemSpaceKey {
        app_id: "ordered-assertions".into(),
        workspace_id: "direct".into(),
    };
    let made = store
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                index("rating"),
                index("role"),
                create("selected", "work", json!({"rating":60})),
                create("low", "work", json!({"rating":59})),
                create("other-type", "other", json!({"rating":90})),
                create("outside", "work", json!({"rating":90})),
                create("image", "image", json!({"caption":"original"})),
                create("document", "document", json!({})),
                link("primary", "selected", "image", "asset", "primary"),
                link("attachment", "selected", "image", "asset", "attachment"),
                link("bad-role", "selected", "image", "asset", "preview"),
                link("bad-target", "selected", "document", "asset", "primary"),
                link("bad-relation", "selected", "image", "other", "primary"),
                link("low-edge", "low", "image", "asset", "primary"),
                link("type-edge", "other-type", "image", "asset", "primary"),
                link("outside-edge", "outside", "image", "asset", "primary"),
            ],
        )
        .await
        .unwrap();
    let items = &made.created_items;
    let edges = &made.created_edges;
    let request = request(
        ["selected", "low", "other-type"]
            .map(|name| items[name].clone())
            .into(),
        ItemReadVersion::from(&made.state),
        vec![step("asset", ItemRelationDirection::Outgoing, "image")],
    );
    let expected = [
        (&items["selected"], &edges["primary"]),
        (&items["selected"], &edges["attachment"]),
    ];
    let retained = store
        .item_retain_current(&key, "ordered-reader")
        .await
        .unwrap();
    let old = ItemReadPoint::Retained(retained.clone());
    let mut before = Vec::new();
    for point in [&ItemReadPoint::Current, &old] {
        endpoint_searches(&store, &key, point, &request).await;
        let rows = pages_and_points(&store, &key, point, &request, &expected).await;
        for row in &rows {
            assert_eq!(row.item.id, items["image"]);
            assert_eq!(row.item.title, "image");
            assert_eq!(row.item.types, ["image"]);
            assert_eq!(row.edge.parent, items["selected"]);
            assert_eq!(row.edge.child, items["image"]);
            assert_eq!(row.edge.relation, "asset");
            assert_eq!(row.field_used, None);
            assert_eq!(row.family, None);
        }
        for (unit, edge) in [
            ("selected", "bad-role"),
            ("selected", "bad-target"),
            ("selected", "bad-relation"),
            ("low", "low-edge"),
            ("other-type", "type-edge"),
            ("outside", "outside-edge"),
        ] {
            let page = store
                .item_selection_assertions_at(
                    &key,
                    point,
                    &ItemAssertionRequest {
                        identity: Some(ItemAssertionIdentity {
                            unit_id: items[unit].clone(),
                            edge_id: edges[edge].clone(),
                        }),
                        ..request.clone()
                    },
                )
                .await
                .unwrap();
            assert!(page.entries.is_empty(), "point lookup bypassed {edge}");
            assert!(!page.has_more);
        }
        if before.is_empty() {
            before = rows;
        } else {
            assert_eq!(rows, before);
        }
    }
    // Advance both Item and Edge history; retained reads must keep full rows,
    // filters and continuation from the original input.
    let changed = store
        .item_mutate(
            &key,
            "change",
            None,
            &[
                ItemMutation::EditProperties {
                    item: ItemRef::Id(items["selected"].clone()),
                    mutations: vec![ItemPropertyMutation::MapSet {
                        path: vec![],
                        key: "rating".into(),
                        value: ItemPropertyValue::Atomic(json!(0)),
                    }],
                },
                ItemMutation::SetTitle {
                    item: ItemRef::Id(items["image"].clone()),
                    title: "changed".into(),
                },
                ItemMutation::Unlink {
                    edge_id: edges["primary"].clone(),
                },
            ],
        )
        .await
        .unwrap();
    assert_eq!(
        pages_and_points(&store, &key, &old, &request, &expected).await,
        before
    );
    let mut current = request;
    current.selection.expected = ItemReadVersion::from(&changed.state);
    assert!(
        store
            .item_selection_assertions(&key, &current)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    store.item_release_retained(&retained).await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn converging_two_hop_witnesses_keep_pairs_and_incoming_endpoint_searches() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = ItemSpaceKey {
        app_id: "ordered-assertions".into(),
        workspace_id: "converging".into(),
    };
    let made = store
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                index("rating"),
                index("role"),
                create("a", "work", json!({"rating":60})),
                create("b", "work", json!({"rating":90})),
                create("shared", "source", json!({})),
                create("image", "image", json!({})),
                link("a-first", "a", "shared", "source", "primary"),
                link("a-parallel", "a", "shared", "source", "attachment"),
                link("b-first", "b", "shared", "source", "primary"),
                link("terminal-one", "image", "shared", "asset", "primary"),
                link("terminal-two", "image", "shared", "asset", "attachment"),
            ],
        )
        .await
        .unwrap();
    let items = &made.created_items;
    let edges = &made.created_edges;
    let request = request(
        vec![items["a"].clone(), items["b"].clone()],
        ItemReadVersion::from(&made.state),
        vec![
            step("source", ItemRelationDirection::Outgoing, "source"),
            step("asset", ItemRelationDirection::Incoming, "image"),
        ],
    );
    let expected = [
        (&items["a"], &edges["terminal-one"]),
        (&items["a"], &edges["terminal-two"]),
        (&items["b"], &edges["terminal-one"]),
        (&items["b"], &edges["terminal-two"]),
    ];
    endpoint_searches(&store, &key, &ItemReadPoint::Current, &request).await;
    let rows = pages_and_points(&store, &key, &ItemReadPoint::Current, &request, &expected).await;
    for row in rows {
        assert_eq!(row.item.id, items["image"]);
        assert_eq!(row.edge.parent, items["image"]);
        assert_eq!(row.edge.child, items["shared"]);
    }
    store.close().await.unwrap();
}
