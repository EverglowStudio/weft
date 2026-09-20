use super::*;
use crate::{Store, repository::db};
use sea_orm::{ColumnTrait, QueryFilter, QuerySelect};

fn key() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "p10-contract".into(),
        workspace_id: uuid::Uuid::new_v4().to_string(),
    }
}
fn create(n: &str) -> ItemMutation {
    ItemMutation::Create {
        temp_id: n.into(),
        kind: ItemKind::Folder,
        title: n.into(),
        properties: Default::default(),
        file: None,
    }
}
async fn manifest(source: &Store, key: &ItemSpaceKey) -> ItemManifest {
    let made = source
        .item_mutate(key, "seed", None, &[create("one")])
        .await
        .unwrap();
    source
        .item_manifest(key, &made.receipt.batch_id)
        .await
        .unwrap()
        .unwrap()
}
fn blocked(key: &ItemSpaceKey, i: usize) -> ItemManifest {
    ItemManifest {
        schema_version: ITEM_ORGANIZATION_SCHEMA_VERSION,
        space: key.clone(),
        batch_id: format!("00000000-0000-0000-0000-{i:012x}"),
        writer: ItemPeerVersion {
            peer_id: 900_000 + i as u64,
            counter: 1,
        },
        base_version: vec![],
        dependencies: vec![],
        parts: vec![ItemFragmentMeta {
            doc_id: uuid::Uuid::new_v4().to_string(),
            kind: ItemShardKind::Items,
            allocation_owner: 99,
            bytes: 1,
            hash: "a".repeat(64),
        }],
        command_id: format!("pending-{i}"),
        command_digest: vec![1; 32],
        created_items: Default::default(),
        created_edges: Default::default(),
    }
}
#[tokio::test]
async fn recovery_rotates_past_128_blocked_operations_and_resumes_after_reopen() {
    let source = Store::open("sqlite::memory:").await.unwrap();
    let key = key();
    let m = manifest(&source, &key).await;
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}?mode=rwc", dir.path().join("fair.db").display());
    let target = Store::open(&url).await.unwrap();
    let tx = persistence::begin(&target).await.unwrap();
    let mut row = persistence::lock_space(&tx, &key).await.unwrap();
    for i in 0..128 {
        transport::stage_manifest(&tx, &key, &mut row, &blocked(&key, i))
            .await
            .unwrap();
    }
    transport::stage_manifest(&tx, &key, &mut row, &m)
        .await
        .unwrap();
    for p in &m.parts {
        for offset in (0..p.bytes).step_by(MAX_ITEM_FRAGMENT_CHUNK_BYTES) {
            let c = source
                .item_fragment(&key, &m.batch_id, &p.doc_id, offset)
                .await
                .unwrap()
                .unwrap();
            transport::put_chunk(&tx, &key, &mut row, &c).await.unwrap();
        }
    }
    persistence::save(&tx, &row).await.unwrap();
    db!(tx.commit()).unwrap();
    let first = target.item_recover(&key, 128).await.unwrap();
    assert_eq!(first.pending, 129);
    assert_eq!(first.item_count, 0);
    target.close().await.unwrap();
    let target = Store::open(&url).await.unwrap();
    let second = target.item_recover(&key, 1).await.unwrap();
    assert_eq!(second.pending, 128);
    assert_eq!(second.item_count, 1);
    assert_eq!(second.change_head, 1);
    let page = target.item_changes(&key, None, 0, 1).await.unwrap();
    assert_eq!(page.entries[0].batch_id, m.batch_id);
    assert_eq!(
        target.item_page(&key, None, 0, 128).await.unwrap().through,
        128
    );
    target.close().await.unwrap();
    source.close().await.unwrap();
}
#[tokio::test]
async fn pages_use_actual_manifest_json_and_pending_json_budgets() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = key();
    let tx = persistence::begin(&store).await.unwrap();
    let mut row = persistence::lock_space(&tx, &key).await.unwrap();
    for i in 0..128 {
        let mut m = blocked(&key, i);
        m.base_version = (0..1024)
            .map(|p| ItemPeerVersion {
                peer_id: p,
                counter: i32::MAX as u32,
            })
            .collect();
        m.dependencies = (0..512).map(|_| uuid::Uuid::new_v4().to_string()).collect();
        // Large but legal identity maps exercise manifest paging without allocating Loro state.
        if i < 8 {
            for j in 0..1024 {
                m.created_items.insert(
                    format!("{}-{j:04}", "\u{1}".repeat(120)),
                    uuid::Uuid::new_v4().to_string(),
                );
            }
        }
        transport::stage_manifest(&tx, &key, &mut row, &m)
            .await
            .unwrap();
    }
    persistence::save(&tx, &row).await.unwrap();
    db!(tx.commit()).unwrap();
    let page = store.item_page(&key, None, 0, 128).await.unwrap();
    let bytes: usize = page
        .entries
        .iter()
        .map(|e| serde_json::to_vec(&e.manifest).unwrap().len())
        .sum();
    assert!(bytes <= MAX_ITEM_PAGE_BYTES);
    assert!(bytes > MAX_ITEM_PAGE_BYTES - MAX_ITEM_MANIFEST_BYTES);
    assert!(page.has_more);
    assert!(page.entries.len() < 8);
    assert_eq!(page.through, page.entries.last().unwrap().sequence);
    let next = store
        .item_page(&key, Some(&page.state.epoch), page.through, 128)
        .await
        .unwrap();
    assert_eq!(next.entries[0].sequence, page.through + 1);
    let pending = store.item_pending(&key, "", 128).await.unwrap();
    assert!(serde_json::to_vec(&pending).unwrap().len() <= MAX_ITEM_PAGE_BYTES);
    assert!(pending.entries.len() < 128);
    assert!(pending.has_more);
    assert_eq!(pending.through, pending.entries.last().unwrap().batch_id);
    let next = store
        .item_pending(&key, &pending.through, 128)
        .await
        .unwrap();
    assert!(next.entries[0].batch_id > pending.through);
    store.close().await.unwrap();
}
#[tokio::test]
async fn empty_space_epoch_is_persistent_local_and_space_scoped() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("epoch.db").display()
    );
    let key = key();
    let a = Store::open(&url).await.unwrap();
    let first = a.item_page(&key, None, 0, 1).await.unwrap();
    assert!(!first.state.epoch.is_empty());
    a.close().await.unwrap();
    let a = Store::open(&url).await.unwrap();
    assert_eq!(a.item_state(&key).await.unwrap().epoch, first.state.epoch);
    let b = Store::open("sqlite::memory:").await.unwrap();
    assert_ne!(b.item_state(&key).await.unwrap().epoch, first.state.epoch);
    assert_eq!(
        b.item_page(&key, Some(&first.state.epoch), 0, 1).await,
        Err(ItemError::InvalidPage)
    );
    let mut other = key.clone();
    other.workspace_id.push('x');
    assert_ne!(a.item_state(&other).await.unwrap().epoch, first.state.epoch);
    a.close().await.unwrap();
    b.close().await.unwrap();
}
#[tokio::test]
async fn allocation_counts_tombstones_and_local_edits_project_only_changed_identity() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = key();
    let mut first = None;
    for group in 0..4 {
        let mutations: Vec<_> = (0..1024).map(|n| create(&n.to_string())).collect();
        let made = store
            .item_mutate(&key, &format!("seed-{group}"), None, &mutations)
            .await
            .unwrap();
        first.get_or_insert_with(|| made.created_items["0"].clone());
    }
    let id = first.unwrap();
    let before = store.item_cache_stats();
    store
        .item_mutate(
            &key,
            "edit",
            None,
            &[ItemMutation::SetTitle {
                item: ItemRef::Id(id.clone()),
                title: "only one".into(),
            }],
        )
        .await
        .unwrap();
    assert_eq!(
        store.item_cache_stats().projected_items - before.projected_items,
        1
    );
    store
        .item_mutate(
            &key,
            "delete",
            None,
            &[ItemMutation::Delete {
                item: ItemRef::Id(id),
            }],
        )
        .await
        .unwrap();
    store
        .item_mutate(&key, "overflow", None, &[create("next")])
        .await
        .unwrap();
    use entities::shard;
    let rows = db!(persistence::shards(&key)
        .select_only()
        .column(shard::Column::Records)
        .filter(shard::Column::Kind.eq("items"))
        .into_tuple::<i32>()
        .all(store.connection()))
    .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows.iter().sum::<i32>(), 4097);
    assert!(rows.contains(&4096));
    assert_eq!(store.item_state(&key).await.unwrap().item_count, 4096);
    let stats = store.item_cache_stats();
    assert!(stats.peak_docs <= 8);
    assert!(stats.peak_encoded_bytes <= MAX_ITEM_CACHE_BYTES);
    assert!(stats.candidate_peak_docs <= 8);
    assert!(stats.candidate_peak_encoded_bytes <= MAX_ITEM_ASSEMBLY_BYTES);
    store.close().await.unwrap();
}
