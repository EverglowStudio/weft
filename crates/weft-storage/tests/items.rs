#![cfg(not(target_arch = "wasm32"))]

mod item_support;

use std::collections::BTreeMap;
use weft_storage::{Store, items::*};

fn key() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: "items-test".into(),
    }
}
fn create(temp: &str, kind: ItemContentKind) -> ItemMutation {
    ItemMutation::Create {
        temp_id: temp.into(),
        kind,
        types: if kind == ItemContentKind::Metadata {
            vec![DIRECTORY_TYPE.into()]
        } else {
            vec![]
        },
        title: temp.into(),
        properties: BTreeMap::new(),
        file: (kind == ItemContentKind::File).then(|| ItemFile {
            hash: "a".repeat(64),
            size: 7,
            media_type: "text/plain".into(),
        }),
    }
}
fn link(temp: &str, parent: ItemRef, child: ItemRef) -> ItemMutation {
    ItemMutation::Link {
        relation: DIRECTORY_RELATION.into(),
        types: vec![],
        name: temp.into(),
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
        .item_mutate(
            &key,
            "seed",
            None,
            &[create("item", ItemContentKind::Metadata)],
        )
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
    item_support::forward(a, b, key).await;
}

#[tokio::test]
async fn batch_directory_identity_multigraph_and_keyset() {
    let s = memory().await;
    let k = key();
    let mutations = vec![
        create("a", ItemContentKind::Metadata),
        create("b", ItemContentKind::Metadata),
        create("doc", ItemContentKind::Text),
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
async fn metadata_deletion_restore_and_properties_are_projected() {
    let s = memory().await;
    let k = key();
    let first = s
        .item_mutate(
            &k,
            "create",
            None,
            &[
                create("p", ItemContentKind::Metadata),
                create("d", ItemContentKind::Text),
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
                ItemMutation::SetTitle {
                    item: id(d),
                    title: "左/中心🦀/右".into(),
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
    assert_eq!(projected.summary.title.as_str(), "左/中心🦀/右");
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
        &[ItemMutation::SetTitle {
            item: id(d),
            title: "hidden".into(),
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
        s.item_get(&k, d)
            .await
            .unwrap()
            .unwrap()
            .summary
            .title
            .as_str(),
        "hidden"
    );
    assert!(updated.receipt.durable && updated.receipt.applied);
    let before = s.item_state(&k).await.unwrap();
    assert_eq!(s.item_rebuild(&k).await.unwrap(), before);
    assert_eq!(
        s.item_get(&k, d)
            .await
            .unwrap()
            .unwrap()
            .summary
            .title
            .as_str(),
        "hidden"
    );
    s.close().await.unwrap();
}

#[tokio::test]
async fn pending_survives_checkpoint_reopen_and_rebuild() {
    let source = memory().await;
    let k = key();
    let first = source
        .item_mutate(&k, "first", None, &[create("d", ItemContentKind::Text)])
        .await
        .unwrap();
    let d = &first.created_items["d"];
    source
        .item_mutate(
            &k,
            "second",
            None,
            &[ItemMutation::SetTitle {
                item: id(d),
                title: "after pending".into(),
            }],
        )
        .await
        .unwrap();
    let source_page = source.item_page(&k, None, 0, 64).await.unwrap();
    let first = &source_page.entries[0];
    let second = &source_page.entries[1];
    let directory = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", directory.path().join("items.db").display());
    let target = Store::open(&url).await.unwrap();
    let receipt = item_support::transfer(&source, &target, &k, &second.manifest).await;
    assert_eq!(receipt.state.pending, 1);
    assert!(!receipt.receipts[0].applied);
    let peer = receipt.state.peer_id;
    for n in 0..35 {
        target
            .item_mutate(
                &k,
                &format!("local-{n}"),
                None,
                &[create("local", ItemContentKind::Metadata)],
            )
            .await
            .unwrap();
    }
    target.close().await.unwrap();
    let target = Store::open(&url).await.unwrap();
    assert_eq!(target.item_state(&k).await.unwrap().peer_id, peer);
    assert!(target.item_get(&k, d).await.unwrap().is_none());
    let accepted = item_support::transfer(&source, &target, &k, &first.manifest).await;
    assert_eq!(accepted.state.pending, 0);
    assert_eq!(
        target
            .item_get(&k, d)
            .await
            .unwrap()
            .unwrap()
            .summary
            .title
            .as_str(),
        "after pending"
    );
    let duplicate = target
        .item_receive_manifest(&k, &second.manifest)
        .await
        .unwrap();
    assert!(duplicate.receipts[0].duplicate && duplicate.receipts[0].applied);
    assert_eq!(duplicate.state.head, accepted.state.head);
    assert_eq!(target.item_rebuild(&k).await.unwrap(), duplicate.state);
    source.close().await.unwrap();
    target.close().await.unwrap();
}

#[tokio::test]
async fn concurrent_per_key_properties_converge() {
    let a = memory().await;
    let b = memory().await;
    let k = key();
    let first = a
        .item_mutate(&k, "seed", None, &[create("d", ItemContentKind::Text)])
        .await
        .unwrap();
    let d = &first.created_items["d"];
    forward(&a, &b, &k).await;
    a.item_mutate(
        &k,
        "a",
        None,
        &[ItemMutation::SetProperty {
            item: id(d),
            key: "a".into(),
            value: Some(serde_json::json!(1)),
        }],
    )
    .await
    .unwrap();
    b.item_mutate(
        &k,
        "b",
        None,
        &[ItemMutation::SetProperty {
            item: id(d),
            key: "b".into(),
            value: Some(serde_json::json!(2)),
        }],
    )
    .await
    .unwrap();
    forward(&a, &b, &k).await;
    forward(&b, &a, &k).await;
    let x = a.item_get(&k, d).await.unwrap().unwrap();
    assert_eq!(x, b.item_get(&k, d).await.unwrap().unwrap());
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
                create("a", ItemContentKind::Metadata),
                create("b", ItemContentKind::Metadata),
                create("d", ItemContentKind::Text),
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
        // Canonical deletion hides both entries without deleting their independent identities.
        assert_eq!(s.item_state(&k).await.unwrap().edge_count, 2);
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
        ConnectionTrait,
        sea_query::{Alias, Table},
    };
    let s = memory().await;
    let k = key();
    let before = s
        .item_mutate(&k, "seed", None, &[create("p", ItemContentKind::Metadata)])
        .await
        .unwrap();
    let p = &before.created_items["p"];
    s.connection()
        .execute(Table::rename().table(Alias::new("weft_item_edge"), Alias::new("held_item_edge")))
        .await
        .unwrap();
    let mutations = [
        create("d", ItemContentKind::Text),
        link("e", id(p), temp("d")),
    ];
    assert!(matches!(
        s.item_mutate(&k, "failed", None, &mutations).await,
        Err(ItemError::Database(_))
    ));
    s.connection()
        .execute(Table::rename().table(Alias::new("held_item_edge"), Alias::new("weft_item_edge")))
        .await
        .unwrap();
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
        s.item_receive_fragment(
            &k,
            &ItemFragmentChunk {
                batch_id: uuid::Uuid::now_v7().to_string(),
                doc_id: uuid::Uuid::now_v7().to_string(),
                offset: 1,
                total_bytes: 12,
                hash: "a".repeat(64),
                bytes: vec![0; 12],
            }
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
            &[
                create("x", ItemContentKind::File),
                create("y", ItemContentKind::File),
            ],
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
                &[
                    create("x", ItemContentKind::File),
                    create("y", ItemContentKind::File),
                ],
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
async fn invalid_manifest_does_not_publish_and_identity_conflicts_remain_exact() {
    let source = memory().await;
    let target = memory().await;
    let k = key();
    source
        .item_mutate(&k, "seed", None, &[create("d", ItemContentKind::Text)])
        .await
        .unwrap();
    let m = source
        .item_page(&k, None, 0, 1)
        .await
        .unwrap()
        .entries
        .remove(0)
        .manifest;
    let before = target.item_state(&k).await.unwrap();
    let mut invalid = m.clone();
    invalid.schema_version += 1;
    assert_eq!(
        target.item_receive_manifest(&k, &invalid).await,
        Err(ItemError::InvalidBatch)
    );
    assert_eq!(target.item_state(&k).await.unwrap(), before);
    let ack = item_support::transfer(&source, &target, &k, &m).await;
    assert_eq!(ack.state.item_count, 1);
    let mut conflict = m;
    conflict.command_digest[0] ^= 1;
    assert_eq!(
        target.item_receive_manifest(&k, &conflict).await,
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
        workspace_id: uuid::Uuid::now_v7().to_string(),
    };
    let seed = a
        .item_mutate(&k, "seed", None, &[create("d", ItemContentKind::Text)])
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
        &[ItemMutation::SetProperty {
            item: id(d),
            key: "writer".into(),
            value: Some(serde_json::json!("from A")),
        }],
    )
    .await
    .unwrap();
    let got = b.item_get(&k, d).await.unwrap().unwrap();
    assert_eq!(got.summary.title, "from B");
    assert_eq!(got.properties["writer"], serde_json::json!("from A"));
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
        workspace_id: uuid::Uuid::now_v7().to_string(),
    };
    let mutation = [create("file", ItemContentKind::File)];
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
            .item_mutate(
                &k,
                "file",
                None,
                &[create("other", ItemContentKind::Metadata)]
            )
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
        .item_mutate(
            &k,
            "root",
            None,
            &[create("root", ItemContentKind::Metadata)],
        )
        .await
        .unwrap()
        .created_items["root"]
        .clone();
    for page in 0..20 {
        let mut batch = Vec::new();
        for n in 0..500 {
            let label = format!("{page}-{n}");
            batch.push(create(&label, ItemContentKind::File));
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

#[tokio::test]
async fn item_has_ready_file_hash_enforces_workspace_live_ready_binding_and_pagination() {
    let s = memory().await;
    let ws_a = ItemSpaceKey {
        app_id: "app".into(),
        workspace_id: "ws-a".into(),
    };
    let ws_b = ItemSpaceKey {
        app_id: "app".into(),
        workspace_id: "ws-b".into(),
    };
    let shared_hash = "a".repeat(64);
    let replacement_hash = "b".repeat(64);

    // Invalid key and malformed hash fail closed.
    assert_eq!(
        s.item_has_ready_file_hash(
            &ItemSpaceKey {
                app_id: String::new(),
                workspace_id: "ws-a".into(),
            },
            &shared_hash,
        )
        .await,
        Err(ItemError::InvalidKey)
    );
    assert_eq!(
        s.item_has_ready_file_hash(&ws_a, "not-a-hash").await,
        Err(ItemError::InvalidMutation)
    );
    // Absent space returns false.
    assert!(
        !s.item_has_ready_file_hash(&ws_a, &shared_hash)
            .await
            .unwrap()
    );

    let create_file = |temp_id: &str, hash: &str, size: u64| ItemMutation::Create {
        temp_id: temp_id.into(),
        kind: ItemContentKind::File,
        types: Vec::new(),
        title: temp_id.into(),
        properties: Default::default(),
        file: Some(ItemFile {
            hash: hash.into(),
            size,
            media_type: "application/octet-stream".into(),
        }),
    };

    // Create 130 alive items in ws_a pointing to shared_hash (exceeding the 128-row batch size)
    // and mark only the last one Ready; also create 1 Ready item in ws_b with the same hash.
    let mut batch_a = Vec::with_capacity(130);
    for idx in 0..130 {
        batch_a.push(create_file(&format!("f-{idx}"), &shared_hash, 42));
    }
    let created_a = s
        .item_mutate(&ws_a, "seed-a", None, &batch_a)
        .await
        .unwrap()
        .created_items;
    let created_b = s
        .item_mutate(
            &ws_b,
            "seed-b",
            None,
            &[create_file("fb", &shared_hash, 42)],
        )
        .await
        .unwrap()
        .created_items;
    let last_a = created_a["f-129"].clone();
    let item_b = created_b["fb"].clone();

    // Unready items must NOT authorize reads.
    assert!(
        !s.item_has_ready_file_hash(&ws_a, &shared_hash)
            .await
            .unwrap()
    );
    assert!(
        !s.item_has_ready_file_hash(&ws_b, &shared_hash)
            .await
            .unwrap()
    );

    let ready_fact = |hash: &str, size: u64, status: LocalFileStatus| LocalFileFact {
        hash: hash.into(),
        size,
        status,
        verified_bytes: if status == LocalFileStatus::Ready {
            size
        } else {
            0
        },
    };
    // A missing binding is metadata only. A failed local read cannot select a peer.
    assert_eq!(
        s.missing_file_binding(&ws_b, &shared_hash)
            .await
            .unwrap()
            .unwrap()
            .0,
        42
    );
    for (status, eligible) in [
        (LocalFileStatus::Failed, false),
        (LocalFileStatus::Missing, true),
    ] {
        s.item_record_file_fact(&ws_b, &item_b, &ready_fact(&shared_hash, 42, status), true)
            .await
            .unwrap();
        assert_eq!(
            s.missing_file_binding(&ws_b, &shared_hash)
                .await
                .unwrap()
                .is_some(),
            eligible
        );
        assert!(
            !s.item_has_ready_file_hash(&ws_b, &shared_hash)
                .await
                .unwrap()
        );
    }
    s.item_record_file_fact(
        &ws_a,
        &last_a,
        &ready_fact(&shared_hash, 42, LocalFileStatus::Ready),
        true,
    )
    .await
    .unwrap();
    s.item_record_file_fact(
        &ws_b,
        &item_b,
        &ready_fact(&shared_hash, 42, LocalFileStatus::Ready),
        true,
    )
    .await
    .unwrap();

    assert!(
        s.missing_file_binding(&ws_b, &shared_hash)
            .await
            .unwrap()
            .is_none()
    );

    // Pagination must reach the 130th item in ws_a; ws_b is also Ready.
    assert!(
        s.item_has_ready_file_hash(&ws_a, &shared_hash)
            .await
            .unwrap()
    );
    assert!(
        s.item_has_ready_file_hash(&ws_b, &shared_hash)
            .await
            .unwrap()
    );

    // Managed hide revokes ws_a live while leaving ws_b authorized.
    let hide_tag = uuid::Uuid::now_v7().to_string();
    {
        use weft_storage::sea_orm::TransactionTrait;
        let tx = s.connection().begin().await.unwrap();
        s.item_mutate_in_transaction(
            &tx,
            &ws_a,
            "hide-a",
            None,
            &[ItemMutation::SetManagedItemHidden {
                item: id(&last_a),
                tag: hide_tag.clone(),
                hidden: true,
            }],
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }
    assert!(
        !s.item_has_ready_file_hash(&ws_a, &shared_hash)
            .await
            .unwrap()
    );
    assert!(
        s.item_has_ready_file_hash(&ws_b, &shared_hash)
            .await
            .unwrap()
    );

    // Unhiding restores authorization.
    {
        use weft_storage::sea_orm::TransactionTrait;
        let tx = s.connection().begin().await.unwrap();
        s.item_mutate_in_transaction(
            &tx,
            &ws_a,
            "unhide-a",
            None,
            &[ItemMutation::SetManagedItemHidden {
                item: id(&last_a),
                tag: hide_tag,
                hidden: false,
            }],
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }
    assert!(
        s.item_has_ready_file_hash(&ws_a, &shared_hash)
            .await
            .unwrap()
    );

    // Delete revokes ws_a live; Restore re-authorizes.
    s.item_mutate(
        &ws_a,
        "del-a",
        None,
        &[ItemMutation::Delete { item: id(&last_a) }],
    )
    .await
    .unwrap();
    assert!(
        !s.item_has_ready_file_hash(&ws_a, &shared_hash)
            .await
            .unwrap()
    );
    assert!(
        s.item_has_ready_file_hash(&ws_b, &shared_hash)
            .await
            .unwrap()
    );

    s.item_mutate(
        &ws_a,
        "restore-a",
        None,
        &[ItemMutation::Restore { item: id(&last_a) }],
    )
    .await
    .unwrap();
    assert!(
        s.item_has_ready_file_hash(&ws_a, &shared_hash)
            .await
            .unwrap()
    );

    // Marking local status Failed revokes even while item stays alive.
    s.item_record_file_fact(
        &ws_a,
        &last_a,
        &ready_fact(&shared_hash, 42, LocalFileStatus::Failed),
        false,
    )
    .await
    .unwrap();
    assert!(
        !s.item_has_ready_file_hash(&ws_a, &shared_hash)
            .await
            .unwrap()
    );

    s.item_record_file_fact(
        &ws_a,
        &last_a,
        &ready_fact(&shared_hash, 42, LocalFileStatus::Ready),
        true,
    )
    .await
    .unwrap();
    assert!(
        s.item_has_ready_file_hash(&ws_a, &shared_hash)
            .await
            .unwrap()
    );

    // Replacing file hash revokes old hash immediately while leaving ws_b unaffected.
    let auth_a_before_replace = s
        .authorize_ready_file_hash(&ws_a, &shared_hash)
        .await
        .unwrap()
        .expect("ws_a authorized before replace");
    let auth_b_before_replace = s
        .authorize_ready_file_hash(&ws_b, &shared_hash)
        .await
        .unwrap()
        .expect("ws_b authorized before replace");
    // Non-revoking metadata edits must NOT invalidate authorization epochs.
    s.item_mutate(
        &ws_a,
        "title-only-edit",
        None,
        &[
            ItemMutation::SetTitle {
                item: id(&last_a),
                title: "renamed".into(),
            },
            ItemMutation::SetProperty {
                item: id(&last_a),
                key: "rating".into(),
                value: Some(5.into()),
            },
        ],
    )
    .await
    .unwrap();
    assert!(
        s.verify_file_hash_authorization(&ws_a, &shared_hash, &auth_a_before_replace)
            .await
            .unwrap()
    );

    s.item_mutate(
        &ws_a,
        "replace-a",
        None,
        &[ItemMutation::SetFile {
            item: id(&last_a),
            file: ItemFile {
                hash: replacement_hash.clone(),
                size: 99,
                media_type: "application/octet-stream".into(),
            },
        }],
    )
    .await
    .unwrap();
    assert!(
        !s.item_has_ready_file_hash(&ws_a, &shared_hash)
            .await
            .unwrap()
    );
    assert!(
        !s.item_has_ready_file_hash(&ws_a, &replacement_hash)
            .await
            .unwrap()
    );
    assert!(
        s.item_has_ready_file_hash(&ws_b, &shared_hash)
            .await
            .unwrap()
    );
    // Workspace B's authorization witness remains valid without any epoch bump.
    assert!(
        s.verify_file_hash_authorization(&ws_b, &shared_hash, &auth_b_before_replace)
            .await
            .unwrap()
    );
    // Re-binding ws_a back to shared_hash must NOT revive auth_a_before_replace!
    s.item_mutate(
        &ws_a,
        "rebind-a",
        None,
        &[ItemMutation::SetFile {
            item: id(&last_a),
            file: ItemFile {
                hash: shared_hash.clone(),
                size: 42,
                media_type: "application/octet-stream".into(),
            },
        }],
    )
    .await
    .unwrap();
    s.item_record_file_fact(
        &ws_a,
        &last_a,
        &ready_fact(&shared_hash, 42, LocalFileStatus::Ready),
        true,
    )
    .await
    .unwrap();
    assert!(
        !s.verify_file_hash_authorization(&ws_a, &shared_hash, &auth_a_before_replace)
            .await
            .unwrap()
    );
    let auth_a_fresh = s
        .authorize_ready_file_hash(&ws_a, &shared_hash)
        .await
        .unwrap()
        .expect("fresh auth after rebind");
    assert!(auth_a_fresh.lineage[0].1 > auth_a_before_replace.lineage[0].1);
    assert!(
        s.verify_file_hash_authorization(&ws_a, &shared_hash, &auth_a_fresh)
            .await
            .unwrap()
    );

    s.close().await.unwrap();
}
