//! Metadata CRDTs through SQLite transactions, graph watches, transport and raw rebuild.
#![cfg(not(target_arch = "wasm32"))]

mod item_support;

mod item_query_support;
use item_query_support::*;
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path};
use weft_storage::{Store, items::*};

const PRIMARY_RELATION: &str = "test:authored";
const SECONDARY_RELATION: &str = "test:mentioned";

struct Fixture {
    key: ItemSpaceKey,
    source: String,
    target: String,
    primary: String,
    secondary: String,
}

#[derive(Debug, PartialEq)]
struct Projection {
    source: Item,
    target: Item,
    primary: ItemEdge,
    secondary: ItemEdge,
}

type RawHistory = BTreeMap<String, (ItemManifest, Vec<ItemFragmentChunk>)>;

fn sqlite_url(directory: &Path, name: &str) -> String {
    format!("sqlite:{}", directory.join(name).display())
}

fn properties(value: Value) -> ItemProperties {
    serde_json::from_value(value).unwrap()
}

fn path(keys: &[&str]) -> ItemPropertyPath {
    keys.iter()
        .map(|key| ItemPropertyPathSegment::Key((*key).to_owned()))
        .collect()
}

fn set(path: &[&str], key: &str, value: ItemPropertyValue) -> ItemPropertyMutation {
    ItemPropertyMutation::MapSet {
        path: self::path(path),
        key: key.into(),
        value,
    }
}

fn last_tag(metadata: &Value) -> String {
    metadata["tags"]
        .as_array()
        .unwrap()
        .last()
        .unwrap()
        .as_str()
        .unwrap()
        .to_owned()
}

fn create(name: &str, types: &[&str], values: Value) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.into(),
        kind: ItemContentKind::Metadata,
        types: types.iter().map(|value| (*value).into()).collect(),
        title: name.into(),
        properties: properties(values),
        file: None,
    }
}

fn link(name: &str, relation: &str, types: &[&str], values: Value) -> ItemMutation {
    ItemMutation::Link {
        temp_id: name.into(),
        parent: ItemRef::Temp("source".into()),
        child: ItemRef::Temp("target".into()),
        relation: relation.into(),
        types: types.iter().map(|value| (*value).into()).collect(),
        name: String::new(),
        properties: properties(values),
        order: ItemOrderTarget::End,
    }
}

async fn mutate(
    store: &Store,
    key: &ItemSpaceKey,
    command: &str,
    mutations: &[ItemMutation],
) -> ItemMutationResult {
    let result = store
        .item_mutate(key, command, None, mutations)
        .await
        .unwrap();
    assert!(result.receipt.durable && result.receipt.applied);
    assert!(!result.receipt.duplicate);
    assert_eq!(result.state.pending, 0);
    result
}

async fn seed(store: &Store, name: &str) -> Fixture {
    let key = ItemSpaceKey {
        app_id: "metadata-properties-test".into(),
        workspace_id: name.into(),
    };
    let nested = json!({
        "left": "base", "right": "base",
        "stats": {"count": u64::MAX}, "rows": [{"score": 1}], "tags": ["base"],
    });
    let created = mutate(
        store,
        &key,
        "seed",
        &[
            item_support::indexed_property("profile"),
            item_support::indexed_property("metadata"),
            create("source", &["test:source"], json!({"label": "source"})),
            create(
                "target",
                &["test:item", "test:obsolete-a", "test:obsolete-b"],
                json!({"profile": nested.clone()}),
            ),
            link(
                "primary",
                PRIMARY_RELATION,
                &["test:edge", "test:obsolete-a", "test:obsolete-b"],
                json!({"metadata": nested}),
            ),
            link(
                "secondary",
                SECONDARY_RELATION,
                &["test:secondary"],
                json!({"label": "secondary"}),
            ),
        ],
    )
    .await;
    let fixture = Fixture {
        key,
        source: created.created_items["source"].clone(),
        target: created.created_items["target"].clone(),
        primary: created.created_edges["primary"].clone(),
        secondary: created.created_edges["secondary"].clone(),
    };
    mutate(
        store,
        &fixture.key,
        "initialize-containers",
        &[
            ItemMutation::EditProperties {
                item: ItemRef::Id(fixture.target.clone()),
                mutations: vec![
                    set(&["profile"], "note", ItemPropertyValue::Text("A🦀".into())),
                    set(
                        &["profile"],
                        "policy",
                        ItemPropertyValue::Atomic(json!({"limit": u64::MAX, "enabled": true})),
                    ),
                ],
            },
            ItemMutation::EditEdgeProperties {
                edge_id: fixture.primary.clone(),
                mutations: vec![
                    set(&["metadata"], "note", ItemPropertyValue::Text("E🦀".into())),
                    set(
                        &["metadata"],
                        "policy",
                        ItemPropertyValue::Atomic(json!({"limit": u64::MAX, "enabled": true})),
                    ),
                ],
            },
        ],
    )
    .await;
    fixture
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

fn equals(path: &[&str], value: ItemScalar) -> ItemPropertyFilter {
    ItemPropertyFilter {
        path: path.iter().map(|key| (*key).into()).collect(),
        operator: ItemPropertyOperator::Eq,
        value,
    }
}

async fn rows(store: &Store, key: &ItemSpaceKey, query: &ItemQuery) -> Vec<ItemEntry> {
    let page = store
        .item_query(key, query, "", MAX_ITEM_PAGE)
        .await
        .unwrap();
    assert!(!page.has_more, "the bounded fixture fits in one query page");
    page.entries
}

async fn edge(store: &Store, fixture: &Fixture, relation: &str, expected_id: &str) -> ItemEdge {
    let mut entries = rows(
        store,
        &fixture.key,
        &query(ItemQueryScope::Children {
            parent: fixture.source.clone(),
            relation: relation.into(),
        }),
    )
    .await;
    assert_eq!(entries.len(), 1);
    let entry = entries.pop().unwrap();
    assert_eq!(entry.item.id, fixture.target);
    let edge = entry.edge.unwrap();
    assert_eq!(edge.id, expected_id);
    assert_eq!(edge.parent, fixture.source);
    assert_eq!(edge.child, fixture.target);
    assert_eq!(edge.relation, relation);
    assert!(edge.name.is_empty());
    assert!(edge.alive && edge.visible);
    edge
}

async fn projection(store: &Store, fixture: &Fixture) -> Projection {
    Projection {
        source: store
            .item_get(&fixture.key, &fixture.source)
            .await
            .unwrap()
            .unwrap(),
        target: store
            .item_get(&fixture.key, &fixture.target)
            .await
            .unwrap()
            .unwrap(),
        primary: edge(store, fixture, PRIMARY_RELATION, &fixture.primary).await,
        secondary: edge(store, fixture, SECONDARY_RELATION, &fixture.secondary).await,
    }
}

async fn assert_indexed_values(store: &Store, fixture: &Fixture, expected: &Projection) {
    let profile = &expected.target.properties["profile"];
    let metadata = &expected.primary.properties["metadata"];
    let mut current = query(ItemQueryScope::Children {
        parent: fixture.source.clone(),
        relation: PRIMARY_RELATION.into(),
    });
    *query_filter(&mut current) = ItemFilter {
        types: expected.target.summary.types.clone(),
        properties: vec![
            equals(
                &["profile", "stats", "count"],
                ItemScalar::Unsigned(profile["stats"]["count"].as_u64().unwrap()),
            ),
            equals(
                &["profile", "left"],
                ItemScalar::String(profile["left"].as_str().unwrap().into()),
            ),
            equals(
                &["profile", "right"],
                ItemScalar::String(profile["right"].as_str().unwrap().into()),
            ),
            equals(
                &["profile", "note"],
                ItemScalar::String(profile["note"].as_str().unwrap().into()),
            ),
            equals(
                &["profile", "policy", "limit"],
                ItemScalar::Unsigned(profile["policy"]["limit"].as_u64().unwrap()),
            ),
            equals(
                &["profile", "rows", "score"],
                ItemScalar::Integer(profile["rows"][0]["score"].as_i64().unwrap()),
            ),
            equals(&["profile", "tags"], ItemScalar::String(last_tag(profile))),
        ],
    };
    *query_edge_filter(&mut current) = ItemFilter {
        types: expected.primary.types.clone(),
        properties: vec![
            equals(
                &["metadata", "stats", "count"],
                ItemScalar::Unsigned(metadata["stats"]["count"].as_u64().unwrap()),
            ),
            equals(
                &["metadata", "left"],
                ItemScalar::String(metadata["left"].as_str().unwrap().into()),
            ),
            equals(
                &["metadata", "right"],
                ItemScalar::String(metadata["right"].as_str().unwrap().into()),
            ),
            equals(
                &["metadata", "note"],
                ItemScalar::String(metadata["note"].as_str().unwrap().into()),
            ),
            equals(
                &["metadata", "policy", "limit"],
                ItemScalar::Unsigned(metadata["policy"]["limit"].as_u64().unwrap()),
            ),
            equals(
                &["metadata", "rows", "score"],
                ItemScalar::Integer(metadata["rows"][0]["score"].as_i64().unwrap()),
            ),
            equals(
                &["metadata", "tags"],
                ItemScalar::String(last_tag(metadata)),
            ),
        ],
    };
    let matching = rows(store, &fixture.key, &current).await;
    assert_eq!(matching.len(), 1);
    assert_eq!(matching[0].item, expected.target.summary);
    assert_eq!(matching[0].edge.as_ref(), Some(&expected.primary));
}

async fn raw_history(store: &Store, key: &ItemSpaceKey) -> RawHistory {
    let mut history = BTreeMap::new();
    let mut after = 0;
    let mut epoch = None;
    for _ in 0..16 {
        let page = store
            .item_page(key, epoch.as_deref(), after, 2)
            .await
            .unwrap();
        for batch in page.entries {
            let mut chunks = Vec::new();
            for part in &batch.manifest.parts {
                for offset in (0..part.bytes).step_by(MAX_ITEM_FRAGMENT_CHUNK_BYTES) {
                    chunks.push(
                        store
                            .item_fragment(key, &batch.batch_id, &part.doc_id, offset)
                            .await
                            .unwrap()
                            .unwrap(),
                    );
                }
            }
            assert!(!chunks.is_empty());
            assert!(
                history
                    .insert(batch.batch_id, (batch.manifest, chunks))
                    .is_none()
            );
        }
        if !page.has_more {
            return history;
        }
        assert!(page.through > after);
        after = page.through;
        epoch = Some(page.state.epoch);
    }
    panic!("bounded fixture exceeded its raw-history page budget");
}

async fn synchronize(left: &Store, right: &Store, fixture: &Fixture) {
    item_support::forward(left, right, &fixture.key).await;
    item_support::forward(right, left, &fixture.key).await;
    let left_state = left.item_state(&fixture.key).await.unwrap();
    let right_state = right.item_state(&fixture.key).await.unwrap();
    assert_eq!(left_state.pending, 0);
    assert_eq!(right_state.pending, 0);
    assert_eq!(left_state.applied_version, right_state.applied_version);
    assert_ne!(left_state.peer_id, right_state.peer_id);
    assert_eq!(
        projection(left, fixture).await,
        projection(right, fixture).await
    );
}

async fn transfer_watched_edit(source: &Store, target: &Store, fixture: &Fixture, batch_id: &str) {
    let before = target.item_state(&fixture.key).await.unwrap();
    assert_eq!(before.pending, 0);
    let expected = projection(source, fixture).await;
    let manifest = source
        .item_manifest(&fixture.key, batch_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(manifest.parts.len(), 1);
    let imported = item_support::transfer(source, target, &fixture.key, &manifest).await;
    assert_eq!(imported.receipts.len(), 1);
    assert_eq!(imported.receipts[0].batch_id, batch_id);
    assert!(imported.receipts[0].durable && imported.receipts[0].applied);
    assert_eq!(imported.state.pending, 0);
    assert_eq!(imported.state.change_head, before.change_head + 1);

    let changes = target
        .item_changes(&fixture.key, Some(&before.epoch), before.change_head, 2)
        .await
        .unwrap();
    assert_eq!(changes.entries.len(), 1);
    assert!(!changes.has_more);
    assert_eq!(changes.entries[0].batch_id, batch_id);
    assert_eq!(
        changes.entries[0].doc_ids,
        vec![manifest.parts[0].doc_id.clone()]
    );
    // Remote recovery projects through Graph Watch, then drops candidates to
    // bound memory instead of publishing them into ItemCacheStats. Verify each
    // isolated edit's committed SQL DTOs and indexes before sending the next.
    assert_eq!(projection(target, fixture).await, expected);
    assert_indexed_values(target, fixture, &expected).await;
}

fn assert_projection_delta(
    before: &ItemCacheStats,
    after: &ItemCacheStats,
    items: u64,
    edges: u64,
) {
    assert_eq!(after.projected_items - before.projected_items, items);
    assert_eq!(after.projected_edges - before.projected_edges, edges);
}

#[tokio::test]
async fn sqlite_nested_item_and_edge_edits_are_watched_projected_and_transported() {
    let directory = tempfile::tempdir().unwrap();
    let left = Store::open(&sqlite_url(directory.path(), "left.db"))
        .await
        .unwrap();
    let right = Store::open(&sqlite_url(directory.path(), "right.db"))
        .await
        .unwrap();
    let fixture = seed(&left, "watch").await;
    synchronize(&left, &right, &fixture).await;
    let initial = projection(&left, &fixture).await;
    assert_eq!(initial.target.summary.kind, ItemContentKind::Metadata);
    assert!(initial.target.body_ref.is_none());
    assert_ne!(initial.primary.id, initial.secondary.id);
    assert_indexed_values(&left, &fixture, &initial).await;
    let state = left.item_state(&fixture.key).await.unwrap();
    let edits = [
        (
            "map",
            vec![set(
                &["profile", "stats"],
                "count",
                ItemPropertyValue::Json(json!(u64::MAX - 1)),
            )],
            vec![set(
                &["metadata", "stats"],
                "count",
                ItemPropertyValue::Json(json!(9_007_199_254_740_993_u64)),
            )],
        ),
        (
            "list",
            vec![ItemPropertyMutation::ListInsert {
                path: path(&["profile", "tags"]),
                index: 1,
                values: vec![ItemPropertyValue::Json(json!("item-added"))],
            }],
            vec![ItemPropertyMutation::ListInsert {
                path: path(&["metadata", "tags"]),
                index: 1,
                values: vec![ItemPropertyValue::Json(json!("edge-added"))],
            }],
        ),
        (
            "text",
            vec![ItemPropertyMutation::TextInsert {
                path: path(&["profile", "note"]),
                index: 2,
                text: "!".into(),
            }],
            vec![
                ItemPropertyMutation::TextDelete {
                    path: path(&["metadata", "note"]),
                    index: 0,
                    len: 1,
                },
                ItemPropertyMutation::TextInsert {
                    path: path(&["metadata", "note"]),
                    index: 1,
                    text: "!".into(),
                },
            ],
        ),
    ];
    let mut batches = Vec::new();
    for (kind, item_mutations, edge_mutations) in edits {
        // Separate commits prevent another container's event from masking a
        // missed List/Text notification. No top-level Graph field is rewritten.
        let before = left.item_cache_stats();
        let result = mutate(
            &left,
            &fixture.key,
            &format!("{kind}-item"),
            &[ItemMutation::EditProperties {
                item: ItemRef::Id(fixture.target.clone()),
                mutations: item_mutations,
            }],
        )
        .await;
        assert_projection_delta(&before, &left.item_cache_stats(), 1, 0);
        transfer_watched_edit(&left, &right, &fixture, &result.receipt.batch_id).await;
        batches.push(result.receipt.batch_id);
        let before = left.item_cache_stats();
        let result = mutate(
            &left,
            &fixture.key,
            &format!("{kind}-edge"),
            &[ItemMutation::EditEdgeProperties {
                edge_id: fixture.primary.clone(),
                mutations: edge_mutations,
            }],
        )
        .await;
        assert_projection_delta(&before, &left.item_cache_stats(), 0, 1);
        transfer_watched_edit(&left, &right, &fixture, &result.receipt.batch_id).await;
        batches.push(result.receipt.batch_id);
    }
    let expected = projection(&left, &fixture).await;
    assert_eq!(expected.source, initial.source);
    assert_eq!(expected.secondary, initial.secondary);
    assert_eq!(
        expected.target.properties["profile"]["stats"]["count"],
        json!(u64::MAX - 1)
    );
    assert_eq!(expected.target.properties["profile"]["note"], json!("A🦀!"));
    assert_eq!(
        expected.target.properties["profile"]["tags"],
        json!(["base", "item-added"])
    );
    assert_eq!(
        expected.primary.properties["metadata"]["stats"]["count"],
        json!(9_007_199_254_740_993_u64)
    );
    assert_eq!(
        expected.primary.properties["metadata"]["note"],
        json!("🦀!")
    );
    assert_eq!(
        expected.primary.properties["metadata"]["tags"],
        json!(["base", "edge-added"])
    );
    assert_eq!(
        expected.target.properties["profile"]["policy"],
        json!({"limit": u64::MAX, "enabled": true})
    );
    assert_eq!(
        expected.primary.properties["metadata"]["policy"],
        json!({"limit": u64::MAX, "enabled": true})
    );
    assert_indexed_values(&left, &fixture, &expected).await;
    let changes = left
        .item_changes(&fixture.key, Some(&state.epoch), state.change_head, 8)
        .await
        .unwrap();
    assert_eq!(
        changes
            .entries
            .iter()
            .map(|change| change.batch_id.clone())
            .collect::<Vec<_>>(),
        batches
    );
    assert!(
        changes
            .entries
            .iter()
            .all(|change| change.doc_ids.len() == 1)
    );
    assert!(!changes.has_more);
    synchronize(&left, &right, &fixture).await;
    assert_eq!(projection(&right, &fixture).await, expected);
    assert_indexed_values(&right, &fixture, &expected).await;
    assert_eq!(
        raw_history(&left, &fixture.key).await,
        raw_history(&right, &fixture.key).await
    );
    let mut stale_item = query(ItemQueryScope::All);
    query_filter(&mut stale_item).properties.push(equals(
        &["profile", "stats", "count"],
        ItemScalar::Unsigned(u64::MAX),
    ));
    let mut stale_edge = query(ItemQueryScope::Children {
        parent: fixture.source.clone(),
        relation: PRIMARY_RELATION.into(),
    });
    query_edge_filter(&mut stale_edge).properties.push(equals(
        &["metadata", "stats", "count"],
        ItemScalar::Unsigned(u64::MAX),
    ));
    for store in [&left, &right] {
        assert!(rows(store, &fixture.key, &stale_item).await.is_empty());
        assert!(rows(store, &fixture.key, &stale_edge).await.is_empty());
    }
    left.close().await.unwrap();
    right.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_concurrent_metadata_and_type_memberships_survive_reopen_and_raw_rebuild() {
    let directory = tempfile::tempdir().unwrap();
    let left_url = sqlite_url(directory.path(), "left.db");
    let right_url = sqlite_url(directory.path(), "right.db");
    let left = Store::open(&left_url).await.unwrap();
    let right = Store::open(&right_url).await.unwrap();
    let fixture = seed(&left, "concurrent").await;
    synchronize(&left, &right, &fixture).await;
    let left_policy = json!({"actor": "left", "limit": u64::MAX, "flags": {"left": true}});
    let right_policy = json!({"actor": "right", "limit": u64::MAX - 1, "flags": {"right": true}});
    // Both peers edit their common base without exchanging either command.
    for (store, name, obsolete, policy) in [
        (&left, "left", "test:obsolete-a", &left_policy),
        (&right, "right", "test:obsolete-b", &right_policy),
    ] {
        let member = format!("test:{name}");
        mutate(
            store,
            &fixture.key,
            &format!("offline-{name}"),
            &[
                ItemMutation::EditProperties {
                    item: ItemRef::Id(fixture.target.clone()),
                    mutations: vec![
                        set(
                            &["profile"],
                            name,
                            ItemPropertyValue::Json(json!(format!("from-{name}"))),
                        ),
                        set(
                            &["profile"],
                            "policy",
                            ItemPropertyValue::Atomic(policy.clone()),
                        ),
                    ],
                },
                ItemMutation::EditEdgeProperties {
                    edge_id: fixture.primary.clone(),
                    mutations: vec![
                        set(
                            &["metadata"],
                            name,
                            ItemPropertyValue::Json(json!(format!("from-{name}"))),
                        ),
                        set(
                            &["metadata"],
                            "policy",
                            ItemPropertyValue::Atomic(policy.clone()),
                        ),
                    ],
                },
                ItemMutation::AddType {
                    item: ItemRef::Id(fixture.target.clone()),
                    type_id: member.clone(),
                },
                ItemMutation::RemoveType {
                    item: ItemRef::Id(fixture.target.clone()),
                    type_id: obsolete.into(),
                },
                ItemMutation::AddEdgeType {
                    edge_id: fixture.primary.clone(),
                    type_id: member,
                },
                ItemMutation::RemoveEdgeType {
                    edge_id: fixture.primary.clone(),
                    type_id: obsolete.into(),
                },
            ],
        )
        .await;
    }
    synchronize(&left, &right, &fixture).await;
    let expected = projection(&left, &fixture).await;
    assert_eq!(
        expected.target.summary.types,
        ["test:item", "test:left", "test:right"]
    );
    assert_eq!(
        expected.primary.types,
        ["test:edge", "test:left", "test:right"]
    );
    for metadata in [
        &expected.target.properties["profile"],
        &expected.primary.properties["metadata"],
    ] {
        assert_eq!(metadata["left"], json!("from-left"));
        assert_eq!(metadata["right"], json!("from-right"));
        assert_eq!(metadata["stats"]["count"], json!(u64::MAX));
        assert!(metadata["policy"] == left_policy || metadata["policy"] == right_policy);
    }
    assert_eq!(expected.target.properties["profile"]["note"], json!("A🦀"));
    assert_eq!(
        expected.primary.properties["metadata"]["note"],
        json!("E🦀")
    );
    for store in [&left, &right] {
        assert_indexed_values(store, &fixture, &expected).await;
        for obsolete in ["test:obsolete-a", "test:obsolete-b"] {
            let mut removed_item = query(ItemQueryScope::All);
            query_filter(&mut removed_item).types.push(obsolete.into());
            assert!(rows(store, &fixture.key, &removed_item).await.is_empty());
            let mut removed_edge = query(ItemQueryScope::Children {
                parent: fixture.source.clone(),
                relation: PRIMARY_RELATION.into(),
            });
            query_edge_filter(&mut removed_edge)
                .types
                .push(obsolete.into());
            assert!(rows(store, &fixture.key, &removed_edge).await.is_empty());
        }
    }
    let history = raw_history(&left, &fixture.key).await;
    assert_eq!(history.len(), 4);
    assert_eq!(raw_history(&right, &fixture.key).await, history);
    let left_state = left.item_state(&fixture.key).await.unwrap();
    let right_state = right.item_state(&fixture.key).await.unwrap();
    left.close().await.unwrap();
    right.close().await.unwrap();

    let left = Store::open_existing(&left_url).await.unwrap();
    let right = Store::open_existing(&right_url).await.unwrap();
    for (store, state) in [(&left, &left_state), (&right, &right_state)] {
        assert_eq!(store.item_cache_stats().resident_docs, 0);
        assert_eq!(store.item_state(&fixture.key).await.unwrap(), *state);
        assert_eq!(projection(store, &fixture).await, expected);
        assert_indexed_values(store, &fixture, &expected).await;
        // SQL reads above do not warm CRDT checkpoints. Rebuild consumes applied raw fragments.
        assert_eq!(store.item_cache_stats().resident_docs, 0);
        assert_eq!(raw_history(store, &fixture.key).await, history);
        assert_eq!(store.item_rebuild(&fixture.key).await.unwrap(), *state);
        assert_eq!(projection(store, &fixture).await, expected);
        assert_indexed_values(store, &fixture, &expected).await;
        assert_eq!(raw_history(store, &fixture.key).await, history);
    }
    // Reopen the rebuilt stores once more, then edit the restored LoroText to
    // prove that rebuilding retained editable containers as well as JSON DTOs.
    left.close().await.unwrap();
    right.close().await.unwrap();
    let left = Store::open_existing(&left_url).await.unwrap();
    let right = Store::open_existing(&right_url).await.unwrap();
    mutate(
        &left,
        &fixture.key,
        "after-rebuild",
        &[
            ItemMutation::EditProperties {
                item: ItemRef::Id(fixture.target.clone()),
                mutations: vec![ItemPropertyMutation::TextInsert {
                    path: path(&["profile", "note"]),
                    index: 2,
                    text: "!".into(),
                }],
            },
            ItemMutation::EditEdgeProperties {
                edge_id: fixture.primary.clone(),
                mutations: vec![ItemPropertyMutation::TextInsert {
                    path: path(&["metadata", "note"]),
                    index: 2,
                    text: "!".into(),
                }],
            },
        ],
    )
    .await;
    synchronize(&left, &right, &fixture).await;
    let final_projection = projection(&left, &fixture).await;
    assert_eq!(
        final_projection.target.properties["profile"]["note"],
        json!("A🦀!")
    );
    assert_eq!(
        final_projection.primary.properties["metadata"]["note"],
        json!("E🦀!")
    );
    assert_indexed_values(&right, &fixture, &final_projection).await;
    assert_eq!(
        raw_history(&left, &fixture.key).await,
        raw_history(&right, &fixture.key).await
    );
    left.close().await.unwrap();
    right.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_failed_edge_edit_rolls_back_earlier_item_projection_and_raw_history() {
    let directory = tempfile::tempdir().unwrap();
    let left = Store::open(&sqlite_url(directory.path(), "left.db"))
        .await
        .unwrap();
    let right = Store::open(&sqlite_url(directory.path(), "right.db"))
        .await
        .unwrap();
    let fixture = seed(&left, "rollback").await;
    synchronize(&left, &right, &fixture).await;
    let expected = projection(&left, &fixture).await;
    let state = left.item_state(&fixture.key).await.unwrap();
    let history = raw_history(&left, &fixture.key).await;
    let stats = left.item_cache_stats();
    let item_edit = ItemMutation::EditProperties {
        item: ItemRef::Id(fixture.target.clone()),
        mutations: vec![set(
            &["profile"],
            "left",
            ItemPropertyValue::Json(json!("accepted")),
        )],
    };
    let edge_edit = set(
        &["metadata"],
        "left",
        ItemPropertyValue::Json(json!("accepted")),
    );
    let invalid = [
        item_edit.clone(),
        ItemMutation::EditEdgeProperties {
            edge_id: fixture.primary.clone(),
            mutations: vec![
                edge_edit.clone(),
                set(
                    &["metadata", "policy"],
                    "forbidden",
                    ItemPropertyValue::Json(json!(true)),
                ),
            ],
        },
    ];
    assert_eq!(
        left.item_mutate(&fixture.key, "retryable", None, &invalid)
            .await,
        Err(ItemError::InvalidMutation)
    );
    assert_eq!(left.item_state(&fixture.key).await.unwrap(), state);
    assert_eq!(projection(&left, &fixture).await, expected);
    assert_eq!(raw_history(&left, &fixture.key).await, history);
    assert_projection_delta(&stats, &left.item_cache_stats(), 0, 0);
    let result = mutate(
        &left,
        &fixture.key,
        "retryable",
        &[
            item_edit,
            ItemMutation::EditEdgeProperties {
                edge_id: fixture.primary.clone(),
                mutations: vec![edge_edit],
            },
        ],
    )
    .await;
    assert_eq!(result.state.head, state.head + 1);
    synchronize(&left, &right, &fixture).await;
    let accepted = projection(&right, &fixture).await;
    assert_eq!(
        accepted.target.properties["profile"]["left"],
        json!("accepted")
    );
    assert_eq!(
        accepted.primary.properties["metadata"]["left"],
        json!("accepted")
    );
    assert_indexed_values(&right, &fixture, &accepted).await;
    assert_eq!(
        raw_history(&left, &fixture.key).await,
        raw_history(&right, &fixture.key).await
    );
    left.close().await.unwrap();
    right.close().await.unwrap();
}

#[tokio::test]
async fn explicit_initial_registers_preserve_editable_neighbors_and_command_identity() {
    let directory = tempfile::tempdir().unwrap();
    let left = Store::open(&sqlite_url(directory.path(), "source.db"))
        .await
        .unwrap();
    let right = Store::open(&sqlite_url(directory.path(), "replica.db"))
        .await
        .unwrap();
    let key = ItemSpaceKey {
        app_id: "properties".into(),
        workspace_id: "registers".into(),
    };
    let value = json!({"snapshot": {"value": [u64::MAX]}, "editable": {"value": 1}});
    let records = [
        ItemMutation::InitialAtomicProperties {
            keys: ["snapshot".to_owned()].into(),
        },
        create("source", &[], value.clone()),
        create("target", &[], json!({})),
        link("edge", PRIMARY_RELATION, &[], value.clone()),
    ];
    let created = mutate(&left, &key, "seed", &records).await;
    assert!(
        left.item_mutate(&key, "seed", None, &records)
            .await
            .unwrap()
            .receipt
            .duplicate
    );
    assert!(matches!(
        left.item_mutate(&key, "seed", None, &records[1..]).await,
        Err(ItemError::Conflict)
    ));
    item_support::forward(&left, &right, &key).await;
    let item_id = &created.created_items["source"];
    let edge_id = &created.created_edges["edge"];
    let edit = |name: &str| set(&[name], "value", ItemPropertyValue::Json(json!(2)));
    for store in [&left, &right] {
        let item = store.item_get(&key, item_id).await.unwrap().unwrap();
        assert_eq!(item.properties, properties(value.clone()));
        for mutation in [
            ItemMutation::EditProperties {
                item: ItemRef::Id(item_id.clone()),
                mutations: vec![edit("snapshot")],
            },
            ItemMutation::EditEdgeProperties {
                edge_id: edge_id.clone(),
                mutations: vec![edit("snapshot")],
            },
        ] {
            assert!(matches!(
                store
                    .item_mutate(&key, "edit-register-child", None, &[mutation])
                    .await,
                Err(ItemError::InvalidMutation)
            ));
        }
    }
    mutate(
        &right,
        &key,
        "nested-edit",
        &[
            ItemMutation::EditProperties {
                item: ItemRef::Id(item_id.clone()),
                mutations: vec![edit("editable")],
            },
            ItemMutation::EditEdgeProperties {
                edge_id: edge_id.clone(),
                mutations: vec![edit("editable")],
            },
        ],
    )
    .await;
    item_support::forward(&right, &left, &key).await;
    let item = left.item_get(&key, item_id).await.unwrap().unwrap();
    assert_eq!(item.properties["snapshot"], value["snapshot"]);
    assert_eq!(item.properties["editable"], json!({"value":2}));
    left.close().await.unwrap();
    right.close().await.unwrap();
}
