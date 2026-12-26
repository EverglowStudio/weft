//! Storage-level schema semantics, causal application, and offline conflict convergence.
#![cfg(not(target_arch = "wasm32"))]
#[path = "metadata_schema/additive_index.rs"]
mod additive_index;
#[path = "metadata_schema/endpoint_reconciliation.rs"]
mod endpoint_reconciliation;
#[path = "metadata_schema/independent.rs"]
mod independent;
mod item_support;
use serde_json::{Value, json};
use weft_storage::{Store, items::*};

fn space() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "metadata-schema".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    }
}
fn create(temp: &str, types: &[&str], properties: Value) -> ItemMutation {
    ItemMutation::Create {
        temp_id: temp.into(),
        kind: ItemContentKind::Metadata,
        types: types.iter().map(|v| (*v).into()).collect(),
        title: temp.into(),
        properties: serde_json::from_value(properties).unwrap(),
        file: None,
    }
}
fn schema(temp: &str, schema_type: &str, definition: Value) -> ItemMutation {
    create(temp, &[schema_type], json!({"definition": definition}))
}
fn property(name: &str, kind: &str, value_index: bool) -> Value {
    json!({"name": name, "value_index": value_index, "value_type": kind, "cardinality": "one", "ref_types": []})
}
fn relation(name: &str, cardinality: &str) -> Value {
    json!({"name": name, "source_types": ["person"], "target_types": ["work"], "cardinality": cardinality})
}
fn link(temp: &str, parent: &str, child: &str, relation: &str) -> ItemMutation {
    ItemMutation::Link {
        temp_id: temp.into(),
        parent: ItemRef::Id(parent.into()),
        child: ItemRef::Id(child.into()),
        relation: relation.into(),
        types: vec!["assertion".into()],
        name: String::new(),
        properties: Default::default(),
        order: ItemOrderTarget::End,
    }
}
fn set(item: &str, key: &str, value: Value) -> ItemMutation {
    ItemMutation::SetProperty {
        item: ItemRef::Id(item.into()),
        key: key.into(),
        value: Some(value),
    }
}
async fn mutate(
    store: &Store,
    key: &ItemSpaceKey,
    command: &str,
    mutations: &[ItemMutation],
) -> ItemMutationResult {
    store
        .item_mutate(key, command, None, mutations)
        .await
        .unwrap()
}
async fn issues(store: &Store, key: &ItemSpaceKey) -> Vec<ItemSchemaIssue> {
    issues_with_limit(store, key, 1).await
}
async fn issues_with_limit(store: &Store, key: &ItemSpaceKey, limit: u32) -> Vec<ItemSchemaIssue> {
    let mut cursor = String::new();
    let mut result = vec![];
    loop {
        let page = store.item_schema_issues(key, &cursor, limit).await.unwrap();
        result.extend(page.entries);
        cursor = page.through;
        if !page.has_more {
            break;
        }
    }
    result
}
async fn sync(a: &Store, b: &Store, key: &ItemSpaceKey) {
    item_support::forward(a, b, key).await;
    item_support::forward(b, a, key).await;
    item_support::forward(a, b, key).await;
    assert_eq!(a.item_state(key).await.unwrap().pending, 0);
    assert_eq!(b.item_state(key).await.unwrap().pending, 0);
    assert_eq!(issues(a, key).await, issues(b, key).await);
}

async fn local_contract(store: &Store, key: &ItemSpaceKey) {
    let made = mutate(store, key, "seed", &[
        schema("person_type", TYPE_SCHEMA_TYPE, json!({"name": "person"})),
        schema("score", PROPERTY_SCHEMA_TYPE, property("score", "unsigned", true)),
        schema("authors", RELATION_SCHEMA_TYPE, relation("authors", "one")),
        schema("owner", PROPERTY_SCHEMA_TYPE, json!({"name": "owner", "value_index": false, "value_type": "ref", "cardinality": "many", "ref_types": ["person"]})),
        create("person", &["person"], json!({"score": u64::MAX})),
        create("work", &["work"], json!({})),
    ]).await;
    let person = &made.created_items["person"];
    let work = &made.created_items["work"];
    let score_schema = &made.created_items["score"];
    mutate(
        store,
        key,
        "valid",
        &[
            link("author", person, work, "authors"),
            set(work, "owner", json!([person])),
        ],
    )
    .await;
    assert!(issues(store, key).await.is_empty());
    let before = store.item_state(key).await.unwrap();
    for (command, mutations) in [
        ("bad-type", vec![set(person, "score", json!("oops"))]),
        ("bad-many", vec![set(work, "owner", json!(person))]),
        ("bad-ref-type", vec![set(work, "owner", json!([work]))]),
        (
            "bad-reference",
            vec![set(
                work,
                "owner",
                json!([uuid::Uuid::now_v7().to_string()]),
            )],
        ),
        (
            "bad-endpoint",
            vec![link("reverse", work, person, "authors")],
        ),
        ("bad-one", vec![link("other", person, work, "authors")]),
        (
            "bad-rule-change",
            vec![set(
                score_schema,
                "definition",
                property("score", "string", true),
            )],
        ),
        (
            "bad-rule-delete",
            vec![ItemMutation::Delete {
                item: ItemRef::Id(score_schema.clone()),
            }],
        ),
        (
            "bad-endpoint-types",
            vec![ItemMutation::RemoveType {
                item: ItemRef::Id(person.clone()),
                type_id: "person".into(),
            }],
        ),
        (
            "bad-delete-ref",
            vec![ItemMutation::Delete {
                item: ItemRef::Id(person.clone()),
            }],
        ),
        (
            "bad-type-definition-delete",
            vec![ItemMutation::Delete {
                item: ItemRef::Id(made.created_items["person_type"].clone()),
            }],
        ),
        (
            "duplicate-definition",
            vec![schema(
                "again",
                PROPERTY_SCHEMA_TYPE,
                property("score", "unsigned", true),
            )],
        ),
        (
            "malformed-definition",
            vec![schema(
                "bad",
                PROPERTY_SCHEMA_TYPE,
                json!({"name":"malformed","value_index":false,"value_type":"integer","cardinality":"one","ref_types":[],"unknown":true}),
            )],
        ),
    ] {
        assert_eq!(
            store.item_mutate(key, command, None, &mutations).await,
            Err(ItemError::SchemaViolation),
            "{command}"
        );
        assert_eq!(
            store.item_state(key).await.unwrap(),
            before,
            "{command} must roll back raw, index, and receipt"
        );
    }
    assert!(issues(store, key).await.is_empty());
    let query = ItemQuery {
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::And {
            predicates: vec![ItemPredicate::Filter {
                filter: ItemFilter {
                    types: vec!["person".into()],
                    properties: vec![ItemPropertyFilter {
                        path: vec!["score".into()],
                        operator: ItemPropertyOperator::Eq,
                        value: ItemScalar::Unsigned(u64::MAX),
                    }],
                },
            }],
        },
        order: vec![],
    };
    let first = store.item_query(key, &query, "", 10).await.unwrap();
    assert_eq!(first.entries.len(), 1);
    assert_eq!(first.entries[0].item.id, *person);
    store.item_rebuild(key).await.unwrap();
    assert_eq!(store.item_query(key, &query, "", 10).await.unwrap(), first);
    assert!(issues(store, key).await.is_empty());
}
#[tokio::test]
async fn local_schema_validation_and_raw_rebuild_share_the_same_contract() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    local_contract(&store, &space()).await;
}

async fn assert_paged_schema_rebuild(
    store: &Store,
    key: &ItemSpaceKey,
    query: &ItemQuery,
    expected: &[ItemSchemaIssue],
) {
    let state = store.item_state(key).await.unwrap();
    assert_eq!(state.item_count, u64::from(MAX_ITEM_PAGE) + 3);
    assert_eq!(state.edge_count, u64::from(MAX_ITEM_PAGE) + 1);
    assert_eq!(state.pending, 0);
    assert_eq!(issues_with_limit(store, key, MAX_ITEM_PAGE).await, expected);
    let first = store
        .item_query(key, query, "", MAX_ITEM_PAGE)
        .await
        .unwrap();
    let last = store
        .item_query(key, query, &first.through, MAX_ITEM_PAGE)
        .await
        .unwrap();
    assert_eq!(first.entries.len(), MAX_ITEM_PAGE as usize);
    assert!(first.has_more);
    assert_eq!(last.entries.len(), 1);
    assert!(!last.has_more);

    assert_eq!(store.item_rebuild(key).await.unwrap(), state);
    assert_eq!(issues_with_limit(store, key, MAX_ITEM_PAGE).await, expected);
    assert_eq!(
        store
            .item_query(key, query, "", MAX_ITEM_PAGE)
            .await
            .unwrap(),
        first
    );
    assert_eq!(
        store
            .item_query(key, query, &first.through, MAX_ITEM_PAGE)
            .await
            .unwrap(),
        last
    );
}

async fn paged_raw_rebuild_contract(store: &Store, key: &ItemSpaceKey) {
    let mut seed = vec![
        schema("authors", RELATION_SCHEMA_TYPE, relation("authors", "one")),
        schema(
            "owner",
            PROPERTY_SCHEMA_TYPE,
            json!({"name": "owner", "value_index": false, "value_type": "ref", "cardinality": "many", "ref_types": ["ref-target"]}),
        ),
    ];
    // One more business Item than a page guarantees a later-page endpoint,
    // regardless of where the two schema UUIDs sort.
    seed.extend((0..=MAX_ITEM_PAGE).map(|i| {
        create(
            &format!("node-{i}"),
            &["person", "work", "ref-target"],
            json!({}),
        )
    }));
    let made = mutate(store, key, "seed", &seed).await;
    let mut items: Vec<_> = (0..=MAX_ITEM_PAGE)
        .map(|i| made.created_items[&format!("node-{i}")].clone())
        .collect();
    items.sort();
    let first_item = items.first().unwrap();
    let last_item = items.last().unwrap();
    let links: Vec<_> = items
        .iter()
        .enumerate()
        .map(|(i, parent)| link(&format!("edge-{i}"), parent, last_item, "authors"))
        .collect();
    let linked = mutate(store, key, "link", &links).await;
    let mut edges: Vec<_> = linked.created_edges.into_values().collect();
    edges.sort();

    let remote = Store::open("sqlite::memory:").await.unwrap();
    item_support::forward(store, &remote, key).await;
    // Removing these types is legal before the concurrent Ref properties exist.
    // Relation endpoints retain their person/work types and remain visible.
    mutate(
        &remote,
        key,
        "offline-remove-ref-type",
        &[first_item, last_item].map(|id| ItemMutation::RemoveType {
            item: ItemRef::Id(id.clone()),
            type_id: "ref-target".into(),
        }),
    )
    .await;
    assert!(issues(&remote, key).await.is_empty());
    // A single owner's ~5 KiB Many Ref value also crosses the 128-ID endpoint
    // fetch boundary. Other owners each reference one of the two edited
    // targets, so validation has to visit both target ranges.
    let targets = [first_item, last_item];
    let mut edits = vec![set(first_item, "owner", json!(&items))];
    edits.extend(
        items
            .iter()
            .skip(1)
            .enumerate()
            .map(|(i, id)| set(id, "owner", json!([targets[i % targets.len()]]))),
    );
    for (i, id) in edges.iter().enumerate() {
        edits.push(ItemMutation::EditEdgeProperties {
            edge_id: id.clone(),
            mutations: vec![ItemPropertyMutation::MapSet {
                path: vec![],
                key: "owner".into(),
                value: ItemPropertyValue::Json(json!([targets[i % targets.len()]])),
            }],
        });
    }
    mutate(store, key, "offline-cross-page-refs", &edits).await;
    let query = ItemQuery {
        scope: ItemQueryScope::Parents {
            child: last_item.clone(),
            relation: "authors".into(),
        },
        predicate: ItemPredicate::And {
            predicates: vec![ItemPredicate::Filter {
                filter: ItemFilter::default(),
            }],
        },
        order: vec![],
    };
    assert_paged_schema_rebuild(store, key, &query, &[]).await;

    item_support::forward(&remote, store, key).await;
    // Each kind has more than a page of issue-bearing owners, requiring more
    // than one insert batch. Compare exact subjects, schema UUIDs and codes.
    let expected: Vec<_> = edges
        .iter()
        .cloned()
        .map(ItemGraphRef::Edge)
        .chain(items.iter().cloned().map(ItemGraphRef::Item))
        .map(|subject| ItemSchemaIssue {
            subject,
            schema_id: made.created_items["owner"].clone(),
            code: ItemSchemaIssueCode::ReferenceTypes,
        })
        .collect();
    assert_paged_schema_rebuild(store, key, &query, &expected).await;

    mutate(
        store,
        key,
        "repair-ref-type",
        &targets.map(|id| ItemMutation::AddType {
            item: ItemRef::Id(id.clone()),
            type_id: "ref-target".into(),
        }),
    )
    .await;
    assert_paged_schema_rebuild(store, key, &query, &[]).await;
    remote.close().await.unwrap();
}

#[tokio::test]
async fn paged_raw_rebuild_preserves_clean_and_conflicting_item_and_edge_refs() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    paged_raw_rebuild_contract(&store, &space()).await;
    store.close().await.unwrap();
}

async fn linked_endpoint_lifecycle(store: &Store, key: &ItemSpaceKey) {
    let made = mutate(store, key, "seed", &[
        schema("authors", RELATION_SCHEMA_TYPE, relation("authors", "many")),
        schema("tagged", RELATION_SCHEMA_TYPE, json!({"name": "tagged", "source_types": ["work"], "target_types": ["tag"], "cardinality": "many"})),
        create("person", &["person"], json!({})),
        create("work", &["work"], json!({"title": "retained"})),
        create("tag", &["tag"], json!({})),
    ]).await;
    let person = &made.created_items["person"];
    let work = &made.created_items["work"];
    let tag = &made.created_items["tag"];
    let mut author = link("author", person, work, "authors");
    let mut tagged = link("tagged", work, tag, "tagged");
    for mutation in [&mut author, &mut tagged] {
        if let ItemMutation::Link { properties, .. } = mutation {
            *properties =
                serde_json::from_value(json!({"source": "public", "role": "assertion"})).unwrap();
        }
    }
    mutate(store, key, "link", &[author, tagged]).await;
    let authored = ItemQuery {
        scope: ItemQueryScope::Children {
            parent: person.clone(),
            relation: "authors".into(),
        },
        predicate: ItemPredicate::And {
            predicates: vec![ItemPredicate::Filter {
                filter: ItemFilter::default(),
            }],
        },
        order: vec![],
    };
    let tagged = ItemQuery {
        scope: ItemQueryScope::Parents {
            child: tag.clone(),
            relation: "tagged".into(),
        },
        predicate: ItemPredicate::And {
            predicates: vec![ItemPredicate::Filter {
                filter: ItemFilter::default(),
            }],
        },
        order: vec![],
    };
    let before_author = store.item_query(key, &authored, "", 10).await.unwrap();
    let before_tagged = store.item_query(key, &tagged, "", 10).await.unwrap();
    assert_eq!(before_author.entries.len(), 1);
    assert_eq!(before_tagged.entries.len(), 1);
    for (name, id, hides_author, hides_tagged) in [
        ("work", work, true, true),
        ("person", person, true, false),
        ("tag", tag, false, true),
    ] {
        mutate(
            store,
            key,
            &format!("delete-{name}"),
            &[ItemMutation::Delete {
                item: ItemRef::Id(id.clone()),
            }],
        )
        .await;
        assert!(issues(store, key).await.is_empty());
        assert!(
            !store
                .item_get(key, id)
                .await
                .unwrap()
                .unwrap()
                .summary
                .alive
        );
        let hidden_author = store.item_query(key, &authored, "", 10).await.unwrap();
        let hidden_tagged = store.item_query(key, &tagged, "", 10).await.unwrap();
        assert_eq!(hidden_author.entries.len(), usize::from(!hides_author));
        assert_eq!(hidden_tagged.entries.len(), usize::from(!hides_tagged));
        store.item_rebuild(key).await.unwrap();
        assert!(issues(store, key).await.is_empty());
        assert_eq!(
            store.item_query(key, &authored, "", 10).await.unwrap(),
            hidden_author
        );
        assert_eq!(
            store.item_query(key, &tagged, "", 10).await.unwrap(),
            hidden_tagged
        );
        mutate(
            store,
            key,
            &format!("restore-{name}"),
            &[ItemMutation::Restore {
                item: ItemRef::Id(id.clone()),
            }],
        )
        .await;
        assert!(issues(store, key).await.is_empty());
        // Equality includes the original edge UUID, types and assertion properties.
        assert_eq!(
            store.item_query(key, &authored, "", 10).await.unwrap(),
            before_author
        );
        assert_eq!(
            store.item_query(key, &tagged, "", 10).await.unwrap(),
            before_tagged
        );
    }
}

#[tokio::test]
async fn soft_deleted_relation_endpoints_hide_and_restore_the_same_facts() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    linked_endpoint_lifecycle(&store, &space()).await;
    store.close().await.unwrap();
}

#[tokio::test]
async fn concurrent_one_relations_preserve_both_facts_and_converge_with_issues() {
    let a = Store::open("sqlite::memory:").await.unwrap();
    let b = Store::open("sqlite::memory:").await.unwrap();
    let key = space();
    let made = mutate(
        &a,
        &key,
        "seed",
        &[
            schema("relation", RELATION_SCHEMA_TYPE, relation("authors", "one")),
            create("person", &["person"], json!({})),
            create("w1", &["work"], json!({})),
            create("w2", &["work"], json!({})),
        ],
    )
    .await;
    item_support::forward(&a, &b, &key).await;
    let person = &made.created_items["person"];
    mutate(
        &a,
        &key,
        "offline-a",
        &[link("ea", person, &made.created_items["w1"], "authors")],
    )
    .await;
    mutate(
        &b,
        &key,
        "offline-b",
        &[link("eb", person, &made.created_items["w2"], "authors")],
    )
    .await;
    sync(&a, &b, &key).await;
    let problems = issues(&a, &key).await;
    assert_eq!(problems.len(), 2);
    assert!(
        problems
            .iter()
            .all(|v| v.code == ItemSchemaIssueCode::Cardinality)
    );
    let query = ItemQuery {
        scope: ItemQueryScope::Children {
            parent: person.clone(),
            relation: "authors".into(),
        },
        predicate: ItemPredicate::And {
            predicates: vec![ItemPredicate::Filter {
                filter: ItemFilter::default(),
            }],
        },
        order: vec![],
    };
    let facts = a.item_query(&key, &query, "", 10).await.unwrap();
    assert_eq!(facts.entries.len(), 2);
    assert_eq!(facts, b.item_query(&key, &query, "", 10).await.unwrap());
    a.item_rebuild(&key).await.unwrap();
    b.item_rebuild(&key).await.unwrap();
    assert_eq!(issues(&a, &key).await, problems);
    assert_eq!(issues(&b, &key).await, problems);
    // Hiding one target clears issues on BOTH its incident edge and its sibling.
    let w1 = &made.created_items["w1"];
    let w2 = &made.created_items["w2"];
    let second_edge = facts
        .entries
        .iter()
        .find(|v| &v.item.id == w2)
        .unwrap()
        .edge
        .as_ref()
        .unwrap()
        .id
        .clone();
    mutate(
        &a,
        &key,
        "hide-first",
        &[ItemMutation::Delete {
            item: ItemRef::Id(w1.clone()),
        }],
    )
    .await;
    assert!(issues(&a, &key).await.is_empty());
    sync(&a, &b, &key).await;
    for store in [&a, &b] {
        assert!(issues(store, &key).await.is_empty());
        let visible = store.item_query(&key, &query, "", 10).await.unwrap();
        assert_eq!(visible.entries.len(), 1);
        assert_eq!(&visible.entries[0].item.id, w2);
        store.item_rebuild(&key).await.unwrap();
        assert!(issues(store, &key).await.is_empty());
        assert_eq!(
            store.item_query(&key, &query, "", 10).await.unwrap(),
            visible
        );
    }
    let before = b.item_state(&key).await.unwrap();
    assert_eq!(
        b.item_mutate(
            &key,
            "conflicting-restore",
            None,
            &[ItemMutation::Restore {
                item: ItemRef::Id(w1.clone())
            }]
        )
        .await,
        Err(ItemError::SchemaViolation)
    );
    assert_eq!(b.item_state(&key).await.unwrap(), before);
    assert!(!b.item_get(&key, w1).await.unwrap().unwrap().summary.alive);
    // Both local restorations are legal while the other fact is hidden. Their
    // merged visibility must converge to the same precise Cardinality issues.
    mutate(
        &a,
        &key,
        "hide-second-edge",
        &[ItemMutation::Unlink {
            edge_id: second_edge.clone(),
        }],
    )
    .await;
    sync(&a, &b, &key).await;
    mutate(
        &a,
        &key,
        "restore-first",
        &[ItemMutation::Restore {
            item: ItemRef::Id(w1.clone()),
        }],
    )
    .await;
    mutate(
        &b,
        &key,
        "restore-second-edge",
        &[ItemMutation::RestoreEdge {
            edge_id: second_edge,
        }],
    )
    .await;
    assert!(issues(&a, &key).await.is_empty());
    assert!(issues(&b, &key).await.is_empty());
    sync(&a, &b, &key).await;
    for store in [&a, &b] {
        assert_eq!(issues(store, &key).await, problems);
        assert_eq!(store.item_query(&key, &query, "", 10).await.unwrap(), facts);
        store.item_rebuild(&key).await.unwrap();
        assert_eq!(issues(store, &key).await, problems);
        assert_eq!(store.item_query(&key, &query, "", 10).await.unwrap(), facts);
    }
    // An unrelated edit remains possible while a conflict is visible.
    mutate(
        &a,
        &key,
        "unrelated",
        &[ItemMutation::SetTitle {
            item: ItemRef::Id(person.clone()),
            title: "updated".into(),
        }],
    )
    .await;
    mutate(
        &a,
        &key,
        "repair",
        &[set(
            &made.created_items["relation"],
            "definition",
            relation("authors", "many"),
        )],
    )
    .await;
    sync(&a, &b, &key).await;
    assert!(issues(&a, &key).await.is_empty());
}

#[tokio::test]
async fn concurrent_schema_value_and_endpoint_changes_reopen_with_identical_issues() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("graph.sqlite").display()
    );
    let a = Store::open(&url).await.unwrap();
    let b = Store::open("sqlite::memory:").await.unwrap();
    let key = space();
    let made = mutate(
        &a,
        &key,
        "seed",
        &[
            schema(
                "score",
                PROPERTY_SCHEMA_TYPE,
                property("score", "integer", false),
            ),
            schema(
                "relation",
                RELATION_SCHEMA_TYPE,
                relation("authors", "many"),
            ),
            create("person", &["person"], json!({"score": 1})),
            create("work", &["work"], json!({})),
        ],
    )
    .await;
    item_support::forward(&a, &b, &key).await;
    let person = &made.created_items["person"];
    mutate(
        &a,
        &key,
        "change-rule-and-types",
        &[
            set(
                &made.created_items["score"],
                "definition",
                property("score", "unsigned", false),
            ),
            ItemMutation::RemoveType {
                item: ItemRef::Id(person.clone()),
                type_id: "person".into(),
            },
        ],
    )
    .await;
    mutate(
        &b,
        &key,
        "offline-value-and-edge",
        &[
            set(person, "score", json!(-1)),
            link("edge", person, &made.created_items["work"], "authors"),
        ],
    )
    .await;
    sync(&a, &b, &key).await;
    let expected = issues(&a, &key).await;
    assert!(
        expected
            .iter()
            .any(|v| v.code == ItemSchemaIssueCode::ValueType)
    );
    assert!(
        expected
            .iter()
            .any(|v| v.code == ItemSchemaIssueCode::SourceTypes)
    );
    drop(a);
    let reopened = Store::open(&url).await.unwrap();
    assert_eq!(issues(&reopened, &key).await, expected);
    reopened.item_rebuild(&key).await.unwrap();
    assert_eq!(issues(&reopened, &key).await, expected);
    mutate(
        &reopened,
        &key,
        "repair",
        &[
            set(person, "score", json!(2)),
            ItemMutation::AddType {
                item: ItemRef::Id(person.clone()),
                type_id: "person".into(),
            },
        ],
    )
    .await;
    sync(&reopened, &b, &key).await;
    assert!(issues(&reopened, &key).await.is_empty());
}

#[tokio::test]
async fn concurrent_duplicate_definitions_and_deleted_definitions_are_explicit() {
    let a = Store::open("sqlite::memory:").await.unwrap();
    let b = Store::open("sqlite::memory:").await.unwrap();
    let key = space();
    mutate(&a, &key, "origin", &[create("root", &[], json!({}))]).await;
    item_support::forward(&a, &b, &key).await;
    let registered_a = mutate(
        &a,
        &key,
        "register-a",
        &[
            schema("kind", TYPE_SCHEMA_TYPE, json!({"name":"work"})),
            schema(
                "choice",
                PROPERTY_SCHEMA_TYPE,
                property("choice", "unsigned", false),
            ),
            create("user", &["work"], json!({"choice": 1})),
        ],
    )
    .await;
    let registered_b = mutate(
        &b,
        &key,
        "register-b",
        &[
            schema("kind", TYPE_SCHEMA_TYPE, json!({"name":"work"})),
            schema(
                "choice",
                PROPERTY_SCHEMA_TYPE,
                property("choice", "string", false),
            ),
            create("user", &["work"], json!({"choice": "text"})),
        ],
    )
    .await;
    sync(&a, &b, &key).await;
    let duplicate_issues = issues(&a, &key).await;
    assert_eq!(
        duplicate_issues
            .iter()
            .filter(|v| v.code == ItemSchemaIssueCode::DuplicateDefinition)
            .count(),
        4
    );
    // Incompatible rules make the minimum-UUID winner observable: only the
    // other replica's locally valid value conflicts with the selected rule.
    let (winner, loser) =
        if registered_a.created_items["choice"] < registered_b.created_items["choice"] {
            (&registered_a, &registered_b)
        } else {
            (&registered_b, &registered_a)
        };
    assert_eq!(duplicate_issues.len(), 5);
    assert_eq!(
        duplicate_issues
            .iter()
            .filter(|v| v.code == ItemSchemaIssueCode::ValueType)
            .cloned()
            .collect::<Vec<_>>(),
        vec![ItemSchemaIssue {
            subject: ItemGraphRef::Item(loser.created_items["user"].clone()),
            schema_id: winner.created_items["choice"].clone(),
            code: ItemSchemaIssueCode::ValueType,
        }]
    );
    for store in [&a, &b] {
        store.item_rebuild(&key).await.unwrap();
        assert_eq!(issues(store, &key).await, duplicate_issues);
    }
    let made = mutate(
        &a,
        &key,
        "property-schema",
        &[schema(
            "score",
            PROPERTY_SCHEMA_TYPE,
            property("score", "unsigned", false),
        )],
    )
    .await;
    sync(&a, &b, &key).await;
    mutate(
        &a,
        &key,
        "delete-unused-schema",
        &[ItemMutation::Delete {
            item: ItemRef::Id(made.created_items["score"].clone()),
        }],
    )
    .await;
    mutate(
        &b,
        &key,
        "concurrent-first-use",
        &[create("work", &["work"], json!({"score": 3}))],
    )
    .await;
    sync(&a, &b, &key).await;
    assert!(
        issues(&a, &key)
            .await
            .iter()
            .any(|v| v.code == ItemSchemaIssueCode::MissingDefinition)
    );
    let before = issues(&a, &key).await;
    a.item_rebuild(&key).await.unwrap();
    assert_eq!(issues(&a, &key).await, before);
}

#[tokio::test]
async fn causal_schema_dependency_waits_without_disabling_validation() {
    let source = Store::open("sqlite::memory:").await.unwrap();
    let target = Store::open("sqlite::memory:").await.unwrap();
    let key = space();
    mutate(
        &source,
        &key,
        "schema",
        &[schema(
            "score",
            PROPERTY_SCHEMA_TYPE,
            property("score", "unsigned", false),
        )],
    )
    .await;
    mutate(
        &source,
        &key,
        "use",
        &[create("item", &["work"], json!({"score": 4}))],
    )
    .await;
    let page = source.item_page(&key, None, 0, 10).await.unwrap();
    assert_eq!(page.entries.len(), 2);
    let result = item_support::transfer(&source, &target, &key, &page.entries[1].manifest).await;
    assert!(!result.receipts[0].applied);
    assert!(result.receipts[0].durable);
    assert_eq!(target.item_state(&key).await.unwrap().item_count, 0);
    item_support::transfer(&source, &target, &key, &page.entries[0].manifest).await;
    target.item_recover(&key, 128).await.unwrap();
    assert_eq!(target.item_state(&key).await.unwrap().pending, 0);
    assert_eq!(target.item_state(&key).await.unwrap().item_count, 2);
    assert!(issues(&target, &key).await.is_empty());
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a fresh isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
async fn postgres_schema_validation_and_rebuild() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    Store::migrate(&url).await.unwrap();
    let store = Store::open(&url).await.unwrap();
    local_contract(&store, &space()).await;
    linked_endpoint_lifecycle(&store, &space()).await;
    paged_raw_rebuild_contract(&store, &space()).await;
    endpoint_reconciliation::contract(&store, &space()).await;
    store.close().await.unwrap();
}
