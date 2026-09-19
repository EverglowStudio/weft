#![cfg(not(target_arch = "wasm32"))]

use std::collections::BTreeMap;
use weft_storage::{Store, items::*};

fn key() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: "items-test".into(),
    }
}
fn create(temp: &str, kind: ItemKind) -> ItemMutation {
    ItemMutation::Create {
        temp_id: temp.into(),
        kind,
        title: temp.into(),
        properties: BTreeMap::new(),
        body: (kind == ItemKind::Document).then(|| "中心🦀".into()),
        file: (kind == ItemKind::File).then(|| ItemFile {
            hash: "a".repeat(64),
            size: 7,
            media_type: "text/plain".into(),
        }),
    }
}
fn link(temp: &str, parent: ItemRef, child: ItemRef) -> ItemMutation {
    ItemMutation::Link {
        order: ItemOrderTarget::End,
        temp_id: temp.into(),
        parent,
        child,
        properties: BTreeMap::new(),
    }
}
fn temp(id: &str) -> ItemRef {
    ItemRef::Temp(id.into())
}
fn id(id: &str) -> ItemRef {
    ItemRef::Id(id.into())
}
async fn memory() -> Store {
    Store::open("sqlite::memory:").await.unwrap()
}

#[test]
fn property_removal_and_json_null_have_distinct_command_serialization() {
    let remove = ItemMutation::SetProperty {
        item: temp("item"),
        key: "value".into(),
        value: None,
    };
    let set_null = ItemMutation::SetProperty {
        item: temp("item"),
        key: "value".into(),
        value: Some(serde_json::Value::Null),
    };
    let remove_json = serde_json::to_value(&remove).unwrap();
    let null_json = serde_json::to_value(&set_null).unwrap();
    assert_eq!(remove_json["value"], serde_json::Value::Null);
    assert_eq!(null_json["value"], serde_json::json!({"value": null}));
    assert_ne!(
        serde_json::to_vec(&remove).unwrap(),
        serde_json::to_vec(&set_null).unwrap()
    );
    assert_eq!(
        serde_json::from_value::<ItemMutation>(remove_json).unwrap(),
        remove
    );
    assert_eq!(
        serde_json::from_value::<ItemMutation>(null_json).unwrap(),
        set_null
    );
    for value in [
        serde_json::json!(false),
        serde_json::json!(0),
        serde_json::json!([null]),
        serde_json::json!({"value": null}),
    ] {
        let mutation = ItemMutation::SetProperty {
            item: temp("item"),
            key: "value".into(),
            value: Some(value),
        };
        assert_eq!(
            serde_json::from_slice::<ItemMutation>(&serde_json::to_vec(&mutation).unwrap())
                .unwrap(),
            mutation
        );
    }
}

#[tokio::test]
async fn property_removal_and_json_null_conflict_under_the_same_command_id() {
    let store = memory().await;
    let key = key();
    let created = store
        .item_mutate(&key, "seed", None, &[create("item", ItemKind::Folder)])
        .await
        .unwrap();
    let item_id = &created.created_items["item"];
    let set_null = [ItemMutation::SetProperty {
        item: id(item_id),
        key: "value".into(),
        value: Some(serde_json::Value::Null),
    }];
    let remove = [ItemMutation::SetProperty {
        item: id(item_id),
        key: "value".into(),
        value: None,
    }];
    store
        .item_mutate(&key, "set-null", None, &set_null)
        .await
        .unwrap();
    assert!(
        store
            .item_mutate(&key, "set-null", None, &set_null)
            .await
            .unwrap()
            .receipt
            .duplicate
    );
    assert_eq!(
        store.item_mutate(&key, "set-null", None, &remove).await,
        Err(ItemError::Conflict)
    );
    let properties = store
        .item_get(&key, item_id)
        .await
        .unwrap()
        .unwrap()
        .properties;
    assert_eq!(properties.get("value"), Some(&serde_json::Value::Null));

    store
        .item_mutate(&key, "remove", None, &remove)
        .await
        .unwrap();
    assert!(
        store
            .item_mutate(&key, "remove", None, &remove)
            .await
            .unwrap()
            .receipt
            .duplicate
    );
    assert_eq!(
        store.item_mutate(&key, "remove", None, &set_null).await,
        Err(ItemError::Conflict)
    );
    assert!(
        !store
            .item_get(&key, item_id)
            .await
            .unwrap()
            .unwrap()
            .properties
            .contains_key("value")
    );
    store.close().await.unwrap();
}

async fn forward(a: &Store, b: &Store, key: &ItemSpaceKey) {
    let mut after = 0;
    loop {
        let page = a.item_page(key, after, 64).await.unwrap();
        if !page.entries.is_empty() {
            let entries: Vec<_> = page
                .entries
                .into_iter()
                .map(|b| ItemImport {
                    batch_id: b.batch_id,
                    bytes: b.bytes,
                })
                .collect();
            b.item_import_many(key, &entries).await.unwrap();
        }
        after = page.through;
        if after == page.state.head {
            break;
        }
    }
}

#[tokio::test]
async fn batch_directory_identity_multigraph_and_keyset() {
    let s = memory().await;
    let k = key();
    let mutations = vec![
        create("a", ItemKind::Folder),
        create("b", ItemKind::Folder),
        create("doc", ItemKind::Document),
        link("first", temp("a"), temp("doc")),
        link("parallel", temp("a"), temp("doc")),
        link("other-parent", temp("b"), temp("doc")),
        link("cycle", temp("doc"), temp("a")),
    ];
    let result = s
        .item_mutate(&k, "create", Some(&[]), &mutations)
        .await
        .unwrap();
    let a = &result.created_items["a"];
    let document = &result.created_items["doc"];
    assert_eq!(result.created_items.len(), 3);
    assert_eq!(result.state.edge_count, 4);
    let retry = s
        .item_mutate(&k, "create", Some(&[]), &mutations)
        .await
        .unwrap();
    assert!(retry.receipt.duplicate);
    assert_eq!(retry.created_items, result.created_items);
    assert_eq!(retry.state.head, result.state.head);
    let mut seen = Vec::new();
    let mut cursor = String::new();
    loop {
        let page = s.item_children(&k, Some(a), &cursor, 1).await.unwrap();
        for entry in &page.entries {
            assert_eq!(entry.item.id, *document);
            assert!(!serde_json::to_string(entry).unwrap().contains("body"));
            seen.push(entry.edge.as_ref().unwrap().id.clone());
        }
        cursor = page.through;
        if !page.has_more {
            break;
        }
    }
    assert_eq!(seen.len(), 2);
    assert_ne!(seen[0], seen[1]);
    assert_eq!(
        s.item_parents(&k, document, "", 128)
            .await
            .unwrap()
            .entries
            .len(),
        3
    );
    assert!(matches!(
        s.item_parents(&k, document, &cursor, 1).await,
        Err(ItemError::InvalidPage)
    ));
    s.item_mutate(
        &k,
        "unlink",
        None,
        &[ItemMutation::Unlink {
            edge_id: result.created_edges["first"].clone(),
        }],
    )
    .await
    .unwrap();
    assert!(
        s.item_get(&k, document)
            .await
            .unwrap()
            .unwrap()
            .summary
            .alive
    );
    assert_eq!(
        s.item_children(&k, Some(a), "", 128)
            .await
            .unwrap()
            .entries
            .len(),
        1
    );
    s.close().await.unwrap();
}

#[tokio::test]
async fn metadata_body_deletion_restore_and_properties_are_projected() {
    let s = memory().await;
    let k = key();
    let first = s
        .item_mutate(
            &k,
            "create",
            None,
            &[
                create("p", ItemKind::Folder),
                create("d", ItemKind::Document),
                link("e", temp("p"), temp("d")),
            ],
        )
        .await
        .unwrap();
    let p = &first.created_items["p"];
    let d = &first.created_items["d"];
    let updated = s
        .item_mutate(
            &k,
            "edit",
            Some(&first.state.applied_version),
            &[
                ItemMutation::SetBody {
                    item: id(d),
                    body: "左/中心🦀/右".into(),
                },
                ItemMutation::SetProperty {
                    item: id(d),
                    key: "source".into(),
                    value: Some(serde_json::json!("literal JSON string")),
                },
                ItemMutation::SetProperty {
                    item: id(d),
                    key: "large".into(),
                    value: Some(serde_json::json!(u64::MAX)),
                },
            ],
        )
        .await
        .unwrap();
    let projected = s.item_get(&k, d).await.unwrap().unwrap();
    assert_eq!(projected.body.as_deref(), Some("左/中心🦀/右"));
    assert_eq!(
        projected.properties["source"],
        serde_json::json!("literal JSON string")
    );
    assert_eq!(projected.properties["large"], serde_json::json!(u64::MAX));
    assert!(matches!(
        s.item_mutate(
            &k,
            "stale",
            Some(&first.state.applied_version),
            &[ItemMutation::Delete { item: id(d) }]
        )
        .await,
        Err(ItemError::StaleVersion)
    ));
    s.item_mutate(&k, "hide", None, &[ItemMutation::Delete { item: id(d) }])
        .await
        .unwrap();
    assert!(
        s.item_children(&k, Some(p), "", 8)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    s.item_mutate(
        &k,
        "hidden-edit",
        None,
        &[ItemMutation::SetBody {
            item: id(d),
            body: "hidden".into(),
        }],
    )
    .await
    .unwrap();
    assert!(!s.item_get(&k, d).await.unwrap().unwrap().summary.alive);
    s.item_mutate(
        &k,
        "restore",
        None,
        &[ItemMutation::Restore { item: id(d) }],
    )
    .await
    .unwrap();
    assert_eq!(
        s.item_children(&k, Some(p), "", 8)
            .await
            .unwrap()
            .entries
            .len(),
        1
    );
    assert_eq!(
        s.item_get(&k, d).await.unwrap().unwrap().body.as_deref(),
        Some("hidden")
    );
    assert!(updated.receipt.durable && updated.receipt.applied);
    let before = s.item_state(&k).await.unwrap();
    assert_eq!(s.item_rebuild(&k).await.unwrap(), before);
    assert_eq!(
        s.item_get(&k, d).await.unwrap().unwrap().body.as_deref(),
        Some("hidden")
    );
    s.close().await.unwrap();
}

#[tokio::test]
async fn pending_survives_checkpoint_reopen_and_rebuild() {
    let source = memory().await;
    let k = key();
    let first = source
        .item_mutate(&k, "first", None, &[create("d", ItemKind::Document)])
        .await
        .unwrap();
    let d = &first.created_items["d"];
    source
        .item_mutate(
            &k,
            "second",
            None,
            &[ItemMutation::SetBody {
                item: id(d),
                body: "after pending".into(),
            }],
        )
        .await
        .unwrap();
    let source_page = source.item_page(&k, 0, 64).await.unwrap();
    let first = &source_page.entries[0];
    let second = &source_page.entries[1];
    let directory = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", directory.path().join("items.db").display());
    let target = Store::open(&url).await.unwrap();
    let receipt = target
        .item_import_many(
            &k,
            &[ItemImport {
                batch_id: second.batch_id.clone(),
                bytes: second.bytes.clone(),
            }],
        )
        .await
        .unwrap();
    assert_eq!(receipt.state.pending, 1);
    assert!(!receipt.receipts[0].applied);
    let peer = receipt.state.peer_id;
    for n in 0..35 {
        target
            .item_mutate(
                &k,
                &format!("local-{n}"),
                None,
                &[create("local", ItemKind::Folder)],
            )
            .await
            .unwrap();
    }
    target.close().await.unwrap();
    let target = Store::open(&url).await.unwrap();
    assert_eq!(target.item_state(&k).await.unwrap().peer_id, peer);
    assert!(target.item_get(&k, d).await.unwrap().is_none());
    let accepted = target
        .item_import_many(
            &k,
            &[ItemImport {
                batch_id: first.batch_id.clone(),
                bytes: first.bytes.clone(),
            }],
        )
        .await
        .unwrap();
    assert_eq!(accepted.state.pending, 0);
    assert_eq!(
        target
            .item_get(&k, d)
            .await
            .unwrap()
            .unwrap()
            .body
            .as_deref(),
        Some("after pending")
    );
    let duplicate = target
        .item_import_many(
            &k,
            &[ItemImport {
                batch_id: "same-raw-different-id".into(),
                bytes: second.bytes.clone(),
            }],
        )
        .await
        .unwrap();
    assert!(duplicate.receipts[0].duplicate && duplicate.receipts[0].applied);
    assert_eq!(duplicate.state.head, accepted.state.head);
    assert_eq!(target.item_rebuild(&k).await.unwrap(), duplicate.state);
    source.close().await.unwrap();
    target.close().await.unwrap();
}

#[tokio::test]
async fn concurrent_text_and_per_key_properties_converge() {
    let a = memory().await;
    let b = memory().await;
    let k = key();
    let first = a
        .item_mutate(&k, "seed", None, &[create("d", ItemKind::Document)])
        .await
        .unwrap();
    let d = &first.created_items["d"];
    forward(&a, &b, &k).await;
    a.item_mutate(
        &k,
        "a",
        None,
        &[
            ItemMutation::SetBody {
                item: id(d),
                body: "左/中心🦀".into(),
            },
            ItemMutation::SetProperty {
                item: id(d),
                key: "a".into(),
                value: Some(serde_json::json!(1)),
            },
        ],
    )
    .await
    .unwrap();
    b.item_mutate(
        &k,
        "b",
        None,
        &[
            ItemMutation::SetBody {
                item: id(d),
                body: "中心🦀/右".into(),
            },
            ItemMutation::SetProperty {
                item: id(d),
                key: "b".into(),
                value: Some(serde_json::json!(2)),
            },
        ],
    )
    .await
    .unwrap();
    forward(&a, &b, &k).await;
    forward(&b, &a, &k).await;
    let x = a.item_get(&k, d).await.unwrap().unwrap();
    assert_eq!(x, b.item_get(&k, d).await.unwrap().unwrap());
    assert_eq!(x.body.as_deref(), Some("左/中心🦀/右"));
    assert_eq!(x.properties.len(), 2);
    a.close().await.unwrap();
    b.close().await.unwrap();
}

#[tokio::test]
async fn concurrent_delete_hides_all_parents_and_observed_restore_keeps_identity() {
    let a = memory().await;
    let b = memory().await;
    let k = key();
    let seed = a
        .item_mutate(
            &k,
            "seed",
            None,
            &[
                create("a", ItemKind::Folder),
                create("b", ItemKind::Folder),
                create("d", ItemKind::Document),
                link("left", temp("a"), temp("d")),
                link("right", temp("b"), temp("d")),
            ],
        )
        .await
        .unwrap();
    let d = &seed.created_items["d"];
    forward(&a, &b, &k).await;
    a.item_mutate(&k, "delete", None, &[ItemMutation::Delete { item: id(d) }])
        .await
        .unwrap();
    b.item_mutate(
        &k,
        "concurrent-restore",
        None,
        &[ItemMutation::Restore { item: id(d) }],
    )
    .await
    .unwrap();
    forward(&a, &b, &k).await;
    forward(&b, &a, &k).await;
    for s in [&a, &b] {
        assert!(!s.item_get(&k, d).await.unwrap().unwrap().summary.alive);
        assert!(
            s.item_parents(&k, d, "", 128)
                .await
                .unwrap()
                .entries
                .is_empty()
        );
        assert_eq!(s.item_state(&k).await.unwrap().edge_count, 0);
    }
    b.item_mutate(
        &k,
        "observed-restore",
        None,
        &[ItemMutation::Restore { item: id(d) }],
    )
    .await
    .unwrap();
    forward(&b, &a, &k).await;
    let parents = a.item_parents(&k, d, "", 128).await.unwrap();
    assert_eq!(parents.entries.len(), 2);
    let mut restored: Vec<_> = parents
        .entries
        .into_iter()
        .map(|e| e.edge.unwrap().id)
        .collect();
    restored.sort();
    let mut original: Vec<_> = seed.created_edges.into_values().collect();
    original.sort();
    assert_eq!(restored, original);
    a.close().await.unwrap();
    b.close().await.unwrap();
}

#[tokio::test]
async fn failed_sql_and_invalid_batches_do_not_publish_or_poison_cache() {
    use weft_storage::sea_orm::{
        ConnectionTrait, TransactionTrait,
        sea_query::{Alias, Table},
    };
    let s = memory().await;
    let k = key();
    let before = s
        .item_mutate(&k, "seed", None, &[create("p", ItemKind::Folder)])
        .await
        .unwrap();
    let p = &before.created_items["p"];
    s.connection()
        .execute(Table::drop().table(Alias::new("weft_item_edge")))
        .await
        .unwrap();
    let mutations = [create("d", ItemKind::Document), link("e", id(p), temp("d"))];
    assert!(matches!(
        s.item_mutate(&k, "failed", None, &mutations).await,
        Err(ItemError::Database)
    ));
    let tx = s.connection().begin().await.unwrap();
    create_schema(&tx).await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(s.item_state(&k).await.unwrap(), before.state);
    let success = s
        .item_mutate(
            &k,
            "failed",
            Some(&before.state.applied_version),
            &mutations,
        )
        .await
        .unwrap();
    assert_eq!(success.state.item_count, 2);
    assert_eq!(success.state.edge_count, 1);
    let mut different = mutations.to_vec();
    different.push(ItemMutation::Delete { item: id(p) });
    assert!(matches!(
        s.item_mutate(&k, "failed", None, &different).await,
        Err(ItemError::Conflict)
    ));
    let head = success.state.head;
    assert!(
        s.item_import_many(
            &k,
            &[ItemImport {
                batch_id: "bad".into(),
                bytes: vec![0; 12]
            }]
        )
        .await
        .is_err()
    );
    assert_eq!(s.item_state(&k).await.unwrap().head, head);
    s.close().await.unwrap();
}

#[tokio::test]
async fn local_selection_is_per_item_and_never_arrives_from_replication() {
    let a = memory().await;
    let b = memory().await;
    let k = key();
    let result = a
        .item_mutate(
            &k,
            "files",
            None,
            &[create("x", ItemKind::File), create("y", ItemKind::File)],
        )
        .await
        .unwrap();
    let x = &result.created_items["x"];
    let y = &result.created_items["y"];
    let selected = LocalFileState {
        item_id: x.clone(),
        hash: "a".repeat(64),
        source_pairing_id: Some("pair".into()),
        selected: true,
        status: LocalFileStatus::Ready,
        verified_bytes: 7,
    };
    a.item_set_local_file(&k, &selected).await.unwrap();
    assert!(a.item_local_file(&k, y).await.unwrap().is_none());
    assert_eq!(
        a.item_local_files(&k, "", 1).await.unwrap().entries,
        vec![selected]
    );
    forward(&a, &b, &k).await;
    assert!(b.item_local_file(&k, x).await.unwrap().is_none());
    assert!(
        b.item_local_files(&k, "", 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    a.item_mutate(
        &k,
        "replace",
        None,
        &[ItemMutation::SetFile {
            item: id(x),
            file: ItemFile {
                hash: "b".repeat(64),
                size: 3,
                media_type: "text/plain".into(),
            },
        }],
    )
    .await
    .unwrap();
    let state = a.item_local_file(&k, x).await.unwrap().unwrap();
    assert!(state.selected);
    assert_eq!(state.status, LocalFileStatus::Missing);
    assert_eq!(state.verified_bytes, 0);
    assert_eq!(state.hash, "b".repeat(64));
    assert_eq!(state.source_pairing_id.as_deref(), Some("pair"));
    assert!(matches!(
        a.item_set_local_file(
            &k,
            &LocalFileState {
                item_id: x.clone(),
                hash: "a".repeat(64),
                source_pairing_id: Some("old-pair".into()),
                selected: true,
                status: LocalFileStatus::Ready,
                verified_bytes: 7,
            }
        )
        .await,
        Err(ItemError::StaleVersion)
    ));
    assert_eq!(a.item_local_file(&k, x).await.unwrap(), Some(state));
    assert_eq!(a.item_selected_spaces().await.unwrap(), vec![k.clone()]);
    assert!(b.item_selected_spaces().await.unwrap().is_empty());
    a.close().await.unwrap();
    b.close().await.unwrap();
}

#[tokio::test]
async fn local_selections_reopen_by_space_and_keyset() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", directory.path().join("selected.db").display());
    let s = Store::open(&url).await.unwrap();
    let a = key();
    let b = ItemSpaceKey {
        workspace_id: "other".into(),
        ..a.clone()
    };
    let mut peers = Vec::new();
    for k in [&a, &b] {
        let result = s
            .item_mutate(
                k,
                "files",
                None,
                &[create("x", ItemKind::File), create("y", ItemKind::File)],
            )
            .await
            .unwrap();
        peers.push(result.state.peer_id);
        for (n, name) in ["x", "y"].into_iter().enumerate() {
            s.item_set_local_file(
                k,
                &LocalFileState {
                    item_id: result.created_items[name].clone(),
                    hash: "a".repeat(64),
                    source_pairing_id: Some(format!("source-{n}")),
                    selected: n == 0,
                    status: LocalFileStatus::Missing,
                    verified_bytes: 0,
                },
            )
            .await
            .unwrap();
        }
    }
    s.close().await.unwrap();
    let s = Store::open(&url).await.unwrap();
    assert_eq!(
        s.item_selected_spaces().await.unwrap(),
        vec![a.clone(), b.clone()]
    );
    for (n, k) in [&a, &b].into_iter().enumerate() {
        assert_eq!(s.item_state(k).await.unwrap().peer_id, peers[n]);
        let first = s.item_local_files(k, "", 1).await.unwrap();
        assert!(first.has_more);
        let second = s.item_local_files(k, &first.through, 1).await.unwrap();
        assert!(!second.has_more);
        assert_ne!(first.entries[0].item_id, second.entries[0].item_id);
        let selected = first
            .entries
            .iter()
            .chain(&second.entries)
            .find(|f| f.selected)
            .unwrap();
        assert_eq!(selected.source_pairing_id.as_deref(), Some("source-0"));
        if k == &a {
            assert!(matches!(
                s.item_local_files(&b, &first.through, 1).await,
                Err(ItemError::InvalidPage)
            ));
        }
    }
    s.close().await.unwrap();
}

#[tokio::test]
async fn selected_scope_limit_is_explicit_and_does_not_load_items() {
    use weft_storage::sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Query, Table},
    };
    let s = memory().await;
    let mut insert = Query::insert();
    insert
        .into_table(Alias::new("weft_item_local_file"))
        .columns(
            [
                "app_id",
                "workspace_id",
                "item_id",
                "hash",
                "selected",
                "status",
                "verified_bytes",
            ]
            .map(Alias::new),
        );
    for n in 0..=MAX_SELECTED_ITEM_SPACES {
        insert.values_panic([
            "selected".into(),
            format!("{n:04}").into(),
            "0@1".into(),
            "a".repeat(64).into(),
            true.into(),
            "missing".into(),
            0i64.into(),
        ]);
    }
    s.connection().execute(&insert).await.unwrap();
    // Recovery discovery is independent of all content/projection payloads.
    s.connection()
        .execute(Table::drop().table(Alias::new("weft_item")))
        .await
        .unwrap();
    assert_eq!(s.item_selected_spaces().await, Err(ItemError::Capacity));
    s.close().await.unwrap();
}

#[tokio::test]
async fn batch_schema_failure_rolls_back_every_raw_and_allows_retry() {
    let source = memory().await;
    let target = memory().await;
    let k = key();
    source
        .item_mutate(&k, "seed", None, &[create("d", ItemKind::Document)])
        .await
        .unwrap();
    let raw = source.item_page(&k, 0, 1).await.unwrap().entries.remove(0);
    let valid = ItemImport {
        batch_id: raw.batch_id,
        bytes: raw.bytes,
    };
    let invalid_doc = loro::LoroDoc::new();
    invalid_doc
        .get_map("not-items")
        .insert("value", "invalid root")
        .unwrap();
    let invalid = ItemImport {
        batch_id: "wrong-schema".into(),
        bytes: invalid_doc
            .export(loro::ExportMode::updates(&loro::VersionVector::default()))
            .unwrap(),
    };
    let before = target.item_state(&k).await.unwrap();
    assert_eq!(
        target.item_import_many(&k, &[valid.clone(), invalid]).await,
        Err(ItemError::Schema)
    );
    assert_eq!(target.item_state(&k).await.unwrap(), before);
    assert!(
        target
            .item_page(&k, 0, 64)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    let ack = target.item_import_many(&k, &[valid.clone()]).await.unwrap();
    assert_eq!(ack.state.item_count, 1);
    assert!(!ack.receipts[0].duplicate);
    let mut conflicting = valid;
    conflicting.bytes = invalid_doc
        .export(loro::ExportMode::updates(&loro::VersionVector::default()))
        .unwrap();
    assert_eq!(
        target.item_import_many(&k, &[conflicting]).await,
        Err(ItemError::Conflict)
    );
    assert_eq!(target.item_state(&k).await.unwrap(), ack.state);
    source.close().await.unwrap();
    target.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_shared_space_invalidates_other_owner_cache() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    Store::migrate(&url).await.unwrap();
    let a = Store::open(&url).await.unwrap();
    let b = Store::open(&url).await.unwrap();
    let k = ItemSpaceKey {
        app_id: "items-test".into(),
        workspace_id: uuid::Uuid::new_v4().to_string(),
    };
    let seed = a
        .item_mutate(&k, "seed", None, &[create("d", ItemKind::Document)])
        .await
        .unwrap();
    let d = &seed.created_items["d"];
    let remote = b
        .item_mutate(
            &k,
            "b",
            Some(&seed.state.applied_version),
            &[ItemMutation::SetTitle {
                item: id(d),
                title: "from B".into(),
            }],
        )
        .await
        .unwrap();
    assert_eq!(remote.state.peer_id, seed.state.peer_id);
    assert!(matches!(
        a.item_mutate(
            &k,
            "stale",
            Some(&seed.state.applied_version),
            &[ItemMutation::Delete { item: id(d) }]
        )
        .await,
        Err(ItemError::StaleVersion)
    ));
    a.item_mutate(
        &k,
        "a",
        Some(&remote.state.applied_version),
        &[ItemMutation::SetBody {
            item: id(d),
            body: "from A".into(),
        }],
    )
    .await
    .unwrap();
    let got = b.item_get(&k, d).await.unwrap().unwrap();
    assert_eq!(got.summary.title, "from B");
    assert_eq!(got.body.as_deref(), Some("from A"));
    let property = [ItemMutation::SetProperty {
        item: id(d),
        key: "parallel".into(),
        value: Some(serde_json::json!(true)),
    }];
    let title = [ItemMutation::SetTitle {
        item: id(d),
        title: "serialized".into(),
    }];
    let (left, right) = tokio::join!(
        a.item_mutate(&k, "parallel-a", None, &property),
        b.item_mutate(&k, "parallel-b", None, &title),
    );
    let left = left.unwrap();
    let right = right.unwrap();
    assert_eq!(left.state.peer_id, right.state.peer_id);
    assert_ne!(left.state.head, right.state.head);
    let got = a.item_get(&k, d).await.unwrap().unwrap();
    assert_eq!(got.summary.title, "serialized");
    assert_eq!(got.properties["parallel"], serde_json::json!(true));
    a.close().await.unwrap();
    b.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_item_and_local_file_changes_notify_other_owner_after_commit() {
    use std::time::Duration;
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    Store::migrate(&url).await.unwrap();
    let writer = Store::open(&url).await.unwrap();
    let reader = Store::open(&url).await.unwrap();
    let mut changes = reader.changes().await.unwrap();
    let k = ItemSpaceKey {
        app_id: "items-notify".into(),
        workspace_id: uuid::Uuid::new_v4().to_string(),
    };
    let mutation = [create("file", ItemKind::File)];
    let result = writer
        .item_mutate(&k, "file", None, &mutation)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), changes.changed())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reader.item_state(&k).await.unwrap(), result.state);
    writer
        .item_mutate(&k, "file", None, &mutation)
        .await
        .unwrap();
    assert!(matches!(
        writer
            .item_mutate(&k, "file", None, &[create("other", ItemKind::Folder)])
            .await,
        Err(ItemError::Conflict)
    ));
    assert!(
        tokio::time::timeout(Duration::from_millis(100), changes.changed())
            .await
            .is_err()
    );
    let selected = LocalFileState {
        item_id: result.created_items["file"].clone(),
        hash: "a".repeat(64),
        source_pairing_id: Some("pair".into()),
        selected: true,
        status: LocalFileStatus::Missing,
        verified_bytes: 0,
    };
    writer.item_set_local_file(&k, &selected).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), changes.changed())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        reader.item_local_file(&k, &selected.item_id).await.unwrap(),
        Some(selected.clone())
    );
    assert!(reader.item_selected_spaces().await.unwrap().contains(&k));
    let stale = LocalFileState {
        hash: "b".repeat(64),
        ..selected
    };
    assert_eq!(
        writer.item_set_local_file(&k, &stale).await,
        Err(ItemError::StaleVersion)
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(100), changes.changed())
            .await
            .is_err()
    );
    drop(changes);
    writer.close().await.unwrap();
    reader.close().await.unwrap();
}

#[tokio::test]
#[ignore = "10,000-item scale contract; run in the serialized performance workset"]
async fn ten_thousand_items_remain_queryable_with_bounded_pages() {
    let s = memory().await;
    let k = key();
    let root = s
        .item_mutate(&k, "root", None, &[create("root", ItemKind::Folder)])
        .await
        .unwrap()
        .created_items["root"]
        .clone();
    for page in 0..20 {
        let mut batch = Vec::new();
        for n in 0..500 {
            let label = format!("{page}-{n}");
            batch.push(create(&label, ItemKind::File));
            batch.push(link(&label, id(&root), temp(&label)));
        }
        s.item_mutate(&k, &format!("page-{page}"), None, &batch)
            .await
            .unwrap();
    }
    assert_eq!(s.item_state(&k).await.unwrap().item_count, 10_001);
    let mut count = 0;
    let mut after = String::new();
    loop {
        let page = s
            .item_children(&k, Some(&root), &after, MAX_ITEM_PAGE)
            .await
            .unwrap();
        count += page.entries.len();
        after = page.through;
        if !page.has_more {
            break;
        }
    }
    assert_eq!(count, 10_000);
    s.close().await.unwrap();
}
