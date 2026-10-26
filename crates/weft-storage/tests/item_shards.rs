#![cfg(not(target_arch = "wasm32"))]
mod item_support;
use weft_storage::{Store, items::*};
fn key() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "p10-shards".into(),
        workspace_id: uuid::Uuid::new_v4().to_string(),
    }
}
fn create(n: &str) -> ItemMutation {
    ItemMutation::Create {
        temp_id: n.into(),
        kind: ItemContentKind::Metadata,
        types: vec![DIRECTORY_TYPE.into()],
        title: n.into(),
        properties: Default::default(),
        file: None,
    }
}
fn link(n: &str, parent: &str, child: &str) -> ItemMutation {
    ItemMutation::Link {
        relation: DIRECTORY_RELATION.into(),
        types: vec![],
        temp_id: n.into(),
        parent: ItemRef::Temp(parent.into()),
        child: ItemRef::Temp(child.into()),
        name: n.into(),
        properties: Default::default(),
        order: ItemOrderTarget::End,
    }
}
#[tokio::test]
async fn canonical_liveness_hides_entries_and_restore_never_undoes_unlink() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = key();
    let made = store
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                create("p"),
                create("c"),
                link("one", "p", "c"),
                link("parallel", "p", "c"),
                link("cycle", "c", "p"),
            ],
        )
        .await
        .unwrap();
    let parent = &made.created_items["p"];
    let child = &made.created_items["c"];
    let kept = &made.created_edges["parallel"];
    for (label, id) in [("parent", parent), ("child", child)] {
        let before = store.item_cache_stats();
        let deleted = store
            .item_mutate(
                &key,
                &format!("delete-{label}"),
                None,
                &[ItemMutation::Delete {
                    item: ItemRef::Id(id.clone()),
                }],
            )
            .await
            .unwrap();
        assert_eq!(deleted.state.edge_count, 3);
        assert_eq!(deleted.state.item_count, 1);
        assert_eq!(
            store.item_cache_stats().projected_edges,
            before.projected_edges
        );
        assert!(
            store
                .item_children(&key, Some(parent), "", 128)
                .await
                .unwrap()
                .entries
                .is_empty()
        );
        assert!(
            store
                .item_parents(&key, child, "", 128)
                .await
                .unwrap()
                .entries
                .is_empty()
        );
        let restored = store
            .item_mutate(
                &key,
                &format!("restore-{label}"),
                None,
                &[ItemMutation::Restore {
                    item: ItemRef::Id(id.clone()),
                }],
            )
            .await
            .unwrap();
        assert_eq!(restored.state.item_count, 2);
        assert_eq!(restored.state.edge_count, 3);
        let page = store
            .item_children(&key, Some(parent), "", 128)
            .await
            .unwrap();
        assert_eq!(page.entries.len(), 2);
        assert!(
            page.entries
                .iter()
                .any(|v| v.edge.as_ref().unwrap().id == *kept)
        );
    }
    store
        .item_mutate(
            &key,
            "unlink-and-hide",
            None,
            &[
                ItemMutation::Unlink {
                    edge_id: made.created_edges["one"].clone(),
                },
                ItemMutation::Delete {
                    item: ItemRef::Id(parent.clone()),
                },
            ],
        )
        .await
        .unwrap();
    let restored = store
        .item_mutate(
            &key,
            "restore-parent-again",
            None,
            &[ItemMutation::Restore {
                item: ItemRef::Id(parent.clone()),
            }],
        )
        .await
        .unwrap();
    assert_eq!(restored.state.edge_count, 2);
    let page = store
        .item_children(&key, Some(parent), "", 128)
        .await
        .unwrap();
    assert_eq!(page.entries.len(), 1);
    assert_eq!(page.entries[0].edge.as_ref().unwrap().id, *kept);
    let other = Store::open("sqlite::memory:").await.unwrap();
    item_support::forward(&store, &other, &key).await;
    assert_eq!(
        other
            .item_children(&key, Some(parent), "", 128)
            .await
            .unwrap(),
        page
    );
    assert_eq!(other.item_state(&key).await.unwrap().edge_count, 2);
    store.close().await.unwrap();
    other.close().await.unwrap();
}
#[tokio::test]
async fn cross_shard_manifest_and_orphan_chunks_are_durable_before_atomic_application() {
    let a = Store::open("sqlite::memory:").await.unwrap();
    let b = Store::open("sqlite::memory:").await.unwrap();
    let relay = Store::open("sqlite::memory:").await.unwrap();
    let key = key();
    let made = a
        .item_mutate(
            &key,
            "seed",
            None,
            &[create("p"), create("c"), link("entry", "p", "c")],
        )
        .await
        .unwrap();
    let m = a
        .item_manifest(&key, &made.receipt.batch_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(m.parts.len(), 2);
    let mut chunks = Vec::new();
    for p in &m.parts {
        for offset in (0..p.bytes).step_by(MAX_ITEM_FRAGMENT_CHUNK_BYTES) {
            chunks.push(
                a.item_fragment(&key, &m.batch_id, &p.doc_id, offset)
                    .await
                    .unwrap()
                    .unwrap(),
            );
        }
    }
    let first = &chunks[0];
    let receipt = relay.item_receive_fragment(&key, first).await.unwrap();
    assert!(receipt.durable);
    assert!(receipt.operation.is_none());
    assert_eq!(receipt.state.head, 0);
    assert_eq!(receipt.state.item_count, 0);
    assert_eq!(
        relay
            .item_fragment(&key, &m.batch_id, &first.doc_id, first.offset)
            .await
            .unwrap(),
        Some(first.clone())
    );
    let staged = b.item_receive_manifest(&key, &m).await.unwrap();
    assert!(!staged.receipts[0].durable);
    assert!(!staged.receipts[0].applied);
    assert_eq!(staged.state.head, 1);
    for chunk in &chunks[..chunks.len() - 1] {
        let ack = b.item_receive_fragment(&key, chunk).await.unwrap();
        assert!(ack.durable);
        assert!(!ack.operation.unwrap().applied);
        assert_eq!(ack.state.item_count, 0);
        assert_eq!(ack.state.edge_count, 0);
    }
    let pending = b.item_pending(&key, "", 128).await.unwrap();
    assert_eq!(pending.entries.len(), 1);
    assert!(!pending.entries[0].missing_fragments.is_empty());
    let final_ack = b
        .item_receive_fragment(&key, chunks.last().unwrap())
        .await
        .unwrap();
    assert!(final_ack.operation.unwrap().applied);
    assert_eq!(final_ack.state.item_count, 2);
    assert_eq!(final_ack.state.edge_count, 1);
    assert_eq!(final_ack.state.applied_version[0].counter, 1);
    let duplicate = b.item_receive_manifest(&key, &m).await.unwrap();
    assert!(duplicate.receipts[0].duplicate);
    assert!(duplicate.receipts[0].durable);
    assert_eq!(duplicate.state.head, 1);
    let mut wrong = key.clone();
    wrong.app_id.push('x');
    assert_eq!(
        b.item_receive_manifest(&wrong, &m).await,
        Err(ItemError::InvalidBatch)
    );
    assert!(
        b.item_get(&wrong, &made.created_items["p"])
            .await
            .unwrap()
            .is_none()
    );
    a.close().await.unwrap();
    b.close().await.unwrap();
    relay.close().await.unwrap();
}
#[tokio::test]
async fn fragments_bind_space_and_created_identity_mapping() {
    let a = Store::open("sqlite::memory:").await.unwrap();
    let b = Store::open("sqlite::memory:").await.unwrap();
    let key = key();
    let made = a
        .item_mutate(&key, "seed", None, &[create("p")])
        .await
        .unwrap();
    let m = a
        .item_manifest(&key, &made.receipt.batch_id)
        .await
        .unwrap()
        .unwrap();
    let mut changed = m.clone();
    changed
        .created_items
        .insert("p".into(), uuid::Uuid::new_v4().to_string());
    b.item_receive_manifest(&key, &changed).await.unwrap();
    let part = &m.parts[0];
    let chunk = a
        .item_fragment(&key, &m.batch_id, &part.doc_id, 0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        b.item_receive_fragment(&key, &chunk).await,
        Err(ItemError::InvalidBatch)
    );
    assert_eq!(b.item_state(&key).await.unwrap().item_count, 0);
    let mut other = key.clone();
    other.workspace_id.push('x');
    let mut relabel = m;
    relabel.space = other.clone();
    b.item_receive_manifest(&other, &relabel).await.unwrap();
    assert_eq!(
        b.item_receive_fragment(&other, &chunk).await,
        Err(ItemError::InvalidBatch)
    );
    assert_eq!(b.item_state(&other).await.unwrap().item_count, 0);
    a.close().await.unwrap();
    b.close().await.unwrap();
}
