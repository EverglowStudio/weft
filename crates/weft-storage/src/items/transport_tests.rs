use super::*;
use crate::{Store, repository::db};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, EntityTrait, IntoActiveModel, QueryFilter, QueryOrder,
    QuerySelect,
};

fn key() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "p10-contract".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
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
            doc_id: uuid::Uuid::now_v7().to_string(),
            kind: ItemShardKind::Items,
            allocation_owner: 99,
            bytes: 1,
            hash: "a".repeat(64),
        }],
        command_id: format!("pending-{i}"),
        command_digest: vec![1; 32],
        command_outcome: vec![],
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
        m.dependencies = (0..512).map(|_| uuid::Uuid::now_v7().to_string()).collect();
        // Large but legal identity maps exercise manifest paging without allocating Loro state.
        if i < 8 {
            for j in 0..1024 {
                m.created_items.insert(
                    format!("{}-{j:04}", "\u{1}".repeat(120)),
                    uuid::Uuid::now_v7().to_string(),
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
    assert!(stats.peak_docs <= MAX_ITEM_CACHE_DOCS);
    assert!(stats.peak_encoded_bytes <= MAX_ITEM_CACHE_BYTES);
    assert!(stats.candidate_peak_docs <= 8);
    assert!(stats.candidate_peak_encoded_bytes <= MAX_ITEM_ASSEMBLY_BYTES);
    store.close().await.unwrap();
}

async fn stage_from(
    source: &Store,
    target: &Store,
    key: &ItemSpaceKey,
    manifest: &ItemManifest,
    source_batch: &str,
) {
    let tx = persistence::begin(target).await.unwrap();
    let mut row = persistence::lock_space(&tx, key).await.unwrap();
    transport::stage_manifest(&tx, key, &mut row, manifest)
        .await
        .unwrap();
    for part in &manifest.parts {
        for offset in (0..part.bytes).step_by(MAX_ITEM_FRAGMENT_CHUNK_BYTES) {
            let mut chunk = source
                .item_fragment(key, source_batch, &part.doc_id, offset)
                .await
                .unwrap()
                .unwrap();
            chunk.batch_id = manifest.batch_id.clone();
            transport::put_chunk(&tx, key, &mut row, &chunk)
                .await
                .unwrap();
        }
    }
    persistence::save(&tx, &row).await.unwrap();
    db!(tx.commit()).unwrap();
}

async fn stage_title_updates(
    target: &Store,
    key: &ItemSpaceKey,
    ids: &[usize],
) -> (String, Vec<ItemManifest>) {
    let source = Store::open("sqlite::memory:").await.unwrap();
    let seed = manifest(&source, key).await;
    let item = seed.created_items["one"].clone();
    stage_from(&source, target, key, &seed, &seed.batch_id).await;
    assert_eq!(target.item_recover(key, 1).await.unwrap().pending, 0);
    let mut previous_source = seed.batch_id.clone();
    let mut previous_target = seed.batch_id.clone();
    let mut updates = Vec::new();
    for (index, id) in ids.iter().enumerate() {
        let title = format!("title-{index}");
        let made = source
            .item_mutate(
                key,
                &title,
                None,
                &[ItemMutation::SetTitle {
                    item: ItemRef::Id(item.clone()),
                    title: title.clone(),
                }],
            )
            .await
            .unwrap();
        let mut update = source
            .item_manifest(key, &made.receipt.batch_id)
            .await
            .unwrap()
            .unwrap();
        assert!(update.created_items.is_empty() && update.created_edges.is_empty());
        assert_eq!(update.dependencies, [previous_source.clone()]);
        assert_eq!(update.parts.len(), 1);
        assert_eq!(update.parts[0].doc_id, seed.parts[0].doc_id);
        // Title-only updates do not embed their batch ID in the Loro bytes.
        // Relabel the transport chain to exercise deterministic selected-key order.
        previous_source = update.batch_id.clone();
        update.batch_id = format!("00000000-0000-0000-0000-{id:012x}");
        update.dependencies = vec![previous_target];
        previous_target = update.batch_id.clone();
        stage_from(&source, target, key, &update, &previous_source).await;
        updates.push(update);
    }
    source.close().await.unwrap();
    (item, updates)
}

async fn stored_space(store: &Store, key: &ItemSpaceKey) -> entities::space::Model {
    db!(
        entities::space::Entity::find_by_id((key.app_id.clone(), key.workspace_id.clone()))
            .one(store.connection())
    )
    .unwrap()
    .unwrap()
}

#[tokio::test]
async fn recovery_prefetch_uses_current_dependencies_and_shard_in_selected_order() {
    let target = Store::open("sqlite::memory:").await.unwrap();
    let key = key();
    let (item, updates) = stage_title_updates(&target, &key, &[4, 1]).await;
    let tx = persistence::begin(&target).await.unwrap();
    let mut row = persistence::lock_space(&tx, &key).await.unwrap();
    row.recover_after = updates[1].batch_id.clone();
    persistence::save(&tx, &row).await.unwrap();
    db!(tx.commit()).unwrap();

    // One prefetch contains [4, 1], crossing wrap; batch 1 depends on batch 4.
    let state = target.item_recover(&key, 2).await.unwrap();
    assert_eq!(state.pending, 0);
    assert_eq!(state.item_count, 1);
    assert_eq!(state.change_head, 3);
    assert_eq!(state.applied_version, [updates[1].writer.clone()]);
    assert_eq!(
        target
            .item_get(&key, &item)
            .await
            .unwrap()
            .unwrap()
            .summary
            .title,
        "title-1"
    );
    let changes = target
        .item_changes(&key, Some(&state.epoch), 1, 2)
        .await
        .unwrap();
    assert_eq!(
        changes
            .entries
            .iter()
            .map(|entry| &entry.batch_id)
            .collect::<Vec<_>>(),
        updates
            .iter()
            .map(|update| &update.batch_id)
            .collect::<Vec<_>>()
    );
    assert_eq!(
        stored_space(&target, &key).await.recover_after,
        updates[1].batch_id
    );
    target.close().await.unwrap();
}

mod offsets_prefetch;

#[tokio::test]
async fn recovery_prefetch_keeps_slot_limit_across_batches_and_wrap() {
    let target = Store::open("sqlite::memory:").await.unwrap();
    let key = key();
    let (item, updates) = stage_title_updates(&target, &key, &[3, 5, 6, 1, 2]).await;
    let tx = persistence::begin(&target).await.unwrap();
    let mut row = persistence::lock_space(&tx, &key).await.unwrap();
    let blocked = blocked(&key, 4);
    transport::stage_manifest(&tx, &key, &mut row, &blocked)
        .await
        .unwrap();
    row.recover_after = updates[4].batch_id.clone();
    persistence::save(&tx, &row).await.unwrap();
    db!(tx.commit()).unwrap();

    // [3, blocked 4, 5, 6] is one prefetch; wrapped 1 is the fifth slot.
    let first = target.item_recover(&key, 5).await.unwrap();
    assert_eq!(first.pending, 2);
    assert_eq!(first.change_head, 5);
    assert_eq!(first.applied_version, [updates[3].writer.clone()]);
    assert_eq!(
        stored_space(&target, &key).await.recover_after,
        updates[3].batch_id
    );
    assert_eq!(
        target
            .item_get(&key, &item)
            .await
            .unwrap()
            .unwrap()
            .summary
            .title,
        "title-3"
    );
    let second = target.item_recover(&key, 1).await.unwrap();
    assert_eq!(second.pending, 1);
    assert_eq!(second.change_head, 6);
    assert_eq!(second.applied_version, [updates[4].writer.clone()]);
    assert_eq!(
        stored_space(&target, &key).await.recover_after,
        updates[4].batch_id
    );
    assert_eq!(
        target
            .item_get(&key, &item)
            .await
            .unwrap()
            .unwrap()
            .summary
            .title,
        "title-4"
    );
    assert_eq!(target.item_recover(&key, 1).await.unwrap(), second);
    assert_eq!(
        stored_space(&target, &key).await.recover_after,
        blocked.batch_id
    );
    target.close().await.unwrap();
}

#[tokio::test]
async fn recovery_prefetch_later_error_rolls_back_the_entire_transaction() {
    use entities::operation;

    let target = Store::open("sqlite::memory:").await.unwrap();
    let key = key();
    let (item, updates) = stage_title_updates(&target, &key, &[1, 2]).await;
    let tx = persistence::begin(&target).await.unwrap();
    let mut row = persistence::lock_space(&tx, &key).await.unwrap();
    row.recover_after.clear();
    persistence::save(&tx, &row).await.unwrap();
    let mut op = db!(persistence::operations(&key)
        .filter(operation::Column::BatchId.eq(&updates[1].batch_id))
        .one(&tx))
    .unwrap()
    .unwrap();
    let mut invalid = persistence::manifest(&op).unwrap();
    // The later operation can reach this identity error only after the earlier
    // operation has satisfied its version/dependency and updated the same shard.
    invalid
        .created_items
        .insert("missing".into(), uuid::Uuid::now_v7().to_string());
    let bytes = transport::bounded_json(&invalid, MAX_ITEM_MANIFEST_BYTES).unwrap();
    op.manifest_bytes = bytes.len() as i32;
    op.manifest = Some(bytes);
    db!(operation::Entity::update(op.into_active_model().reset_all()).exec_without_returning(&tx))
        .unwrap();
    db!(tx.commit()).unwrap();

    let before = stored_space(&target, &key).await;
    let operations = persistence::operations(&key).order_by_asc(operation::Column::BatchId);
    let operations_before = db!(operations.clone().all(target.connection())).unwrap();
    let shards_before = db!(persistence::shards(&key).all(target.connection())).unwrap();
    let item_before = target.item_get(&key, &item).await.unwrap();
    assert_eq!(
        target.item_recover(&key, 2).await,
        Err(ItemError::InvalidBatch)
    );
    assert_eq!(stored_space(&target, &key).await, before);
    assert_eq!(
        db!(operations.all(target.connection())).unwrap(),
        operations_before
    );
    assert_eq!(
        db!(persistence::shards(&key).all(target.connection())).unwrap(),
        shards_before
    );
    assert_eq!(target.item_get(&key, &item).await.unwrap(), item_before);
    assert_eq!(
        target
            .item_changes(&key, None, 0, 3)
            .await
            .unwrap()
            .entries
            .len(),
        1
    );
    target.close().await.unwrap();
}

#[test]
fn organization_writer_budgets_are_independent() {
    let writers = |start, count| {
        (0..count).map(move |n| ItemPeerVersion {
            peer_id: start + n,
            counter: 1,
        })
    };
    let version: Vec<_> = writers(0, 1024)
        .chain(writers(SCHEMA_WRITER_BIT, 1024))
        .collect();
    let encoded = crdt::encode_space_version(&version).unwrap();
    assert_eq!(crdt::decode_space_version(&encoded).unwrap(), version);
    for start in [0, SCHEMA_WRITER_BIT] {
        let overflow: Vec<_> = writers(start, 1025).collect();
        assert_eq!(
            crdt::encode_space_version(&overflow),
            Err(ItemError::InvalidVersion)
        );
    }
    let mut invalid = version;
    invalid.last_mut().unwrap().counter = 2;
    assert_eq!(
        crdt::encode_space_version(&invalid),
        Err(ItemError::InvalidVersion)
    );
    // A body peer uses the entire native ID range and can advance past one.
    assert!(crdt::encode_version(&invalid[2047..]).is_ok());
}

#[tokio::test]
async fn ordinary_manifests_cannot_claim_the_declaration_budget() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = key();
    let mut m = manifest(&store, &key).await;
    m.writer.peer_id |= SCHEMA_WRITER_BIT;
    m.parts[0].allocation_owner = m.writer.peer_id;
    let remote = Store::open("sqlite::memory:").await.unwrap();
    assert_eq!(
        remote.item_receive_manifest(&key, &m).await,
        Err(ItemError::Conflict)
    );
    assert_eq!(remote.item_state(&key).await.unwrap().head, 0);
}

#[tokio::test]
async fn independent_declarations_leave_room_for_both_database_writers() {
    let a = Store::open("sqlite::memory:").await.unwrap();
    let b = Store::open("sqlite::memory:").await.unwrap();
    let key = key();
    for index in 0..1023 {
        let name = format!("type-{index}");
        let definition = serde_json::json!({"name": name});
        let plan = [
            ItemMutation::Create {
                temp_id: "schema-0".into(),
                kind: ItemContentKind::Metadata,
                types: vec![TYPE_SCHEMA_TYPE.into()],
                title: name.clone(),
                properties: [(SCHEMA_DEFINITION_PROPERTY.into(), definition.clone())].into(),
                file: None,
            },
            ItemMutation::EditProperties {
                item: ItemRef::Temp("schema-0".into()),
                mutations: vec![ItemPropertyMutation::MapSet {
                    path: vec![],
                    key: SCHEMA_DEFINITION_PROPERTY.into(),
                    value: ItemPropertyValue::Atomic(definition),
                }],
            },
        ];
        let left = a.item_mutate(&key, &name, None, &plan).await.unwrap();
        let right = b.item_mutate(&key, &name, None, &plan).await.unwrap();
        assert_eq!(left.receipt.batch_id, right.receipt.batch_id);
    }
    let left = a
        .item_mutate(&key, "left", None, &[create("left")])
        .await
        .unwrap();
    let right = b
        .item_mutate(&key, "right", None, &[create("right")])
        .await
        .unwrap();
    for (source, target, batch) in [
        (&a, &b, left.receipt.batch_id),
        (&b, &a, right.receipt.batch_id),
    ] {
        let m = source.item_manifest(&key, &batch).await.unwrap().unwrap();
        assert_eq!(m.base_version.len(), 1023);
        target.item_receive_manifest(&key, &m).await.unwrap();
        for part in m.parts {
            let chunk = source
                .item_fragment(&key, &batch, &part.doc_id, 0)
                .await
                .unwrap()
                .unwrap();
            target.item_receive_fragment(&key, &chunk).await.unwrap();
        }
    }
    let version = a.item_state(&key).await.unwrap().applied_version;
    assert_eq!(version.len(), 1025);
    assert_eq!(version, b.item_state(&key).await.unwrap().applied_version);
    a.item_mutate(&key, "next", Some(&version), &[create("next")])
        .await
        .unwrap();
}
