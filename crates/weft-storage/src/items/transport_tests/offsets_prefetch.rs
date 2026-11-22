use super::*;
use entities::{chunk, operation};

async fn new_chunk_contract(target: &Store, direct: bool) {
    let key = key();
    let (item, updates) = stage_title_updates(target, &key, &[1, 2]).await;
    let tx = persistence::begin(target).await.unwrap();
    let mut row = persistence::lock_space(&tx, &key).await.unwrap();
    row.recover_after.clear();
    let saved = db!(chunk::Entity::find()
        .filter(chunk::Column::AppId.eq(&key.app_id))
        .filter(chunk::Column::WorkspaceId.eq(&key.workspace_id))
        .filter(chunk::Column::BatchId.eq(&updates[0].batch_id))
        .filter(chunk::Column::Offset.eq(0))
        .one(&tx))
    .unwrap()
    .unwrap();
    db!(chunk::Entity::delete(saved.clone().into_active_model()).exec(&tx)).unwrap();
    row.raw_bytes -= saved.raw.len() as i64;
    persistence::save(&tx, &row).await.unwrap();
    db!(tx.commit()).unwrap();
    let missing = target.item_recover(&key, 2).await.unwrap();
    assert_eq!((missing.pending, missing.change_head), (2, 1));
    assert_eq!(
        stored_space(target, &key).await.recover_after,
        updates[1].batch_id
    );
    let fragment = ItemFragmentChunk {
        batch_id: saved.batch_id,
        doc_id: saved.doc_id,
        offset: saved.offset as u32,
        total_bytes: saved.total_bytes as u32,
        hash: saved.hash,
        bytes: saved.raw,
    };
    let state = if direct {
        let receipt = target.item_receive_fragment(&key, &fragment).await.unwrap();
        assert!(receipt.durable && !receipt.duplicate);
        assert!(receipt.operation.as_ref().unwrap().applied);
        receipt.state
    } else {
        let tx = persistence::begin(target).await.unwrap();
        let mut row = persistence::lock_space(&tx, &key).await.unwrap();
        transport::put_chunk(&tx, &key, &mut row, &fragment)
            .await
            .unwrap();
        persistence::save(&tx, &row).await.unwrap();
        db!(tx.commit()).unwrap();
        target.item_recover(&key, 2).await.unwrap()
    };
    assert_eq!((state.pending, state.change_head), (0, 3));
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
    let duplicate = target.item_receive_fragment(&key, &fragment).await.unwrap();
    assert!(duplicate.durable && duplicate.duplicate);
    assert!(duplicate.operation.unwrap().applied);
    assert_eq!(duplicate.state, state);
}

async fn rollback_contract(target: &Store, corrupt_raw: bool) {
    let key = key();
    let (item, updates) = stage_title_updates(target, &key, &[1, 2, 3]).await;
    let tx = persistence::begin(target).await.unwrap();
    let mut row = persistence::lock_space(&tx, &key).await.unwrap();
    row.recover_after.clear();
    persistence::save(&tx, &row).await.unwrap();
    let mut second = db!(persistence::operations(&key)
        .filter(operation::Column::BatchId.eq(&updates[1].batch_id))
        .one(&tx))
    .unwrap()
    .unwrap();
    if corrupt_raw {
        let mut chunk = db!(chunk::Entity::find()
            .filter(chunk::Column::AppId.eq(&key.app_id))
            .filter(chunk::Column::WorkspaceId.eq(&key.workspace_id))
            .filter(chunk::Column::BatchId.eq(&second.batch_id))
            .one(&tx))
        .unwrap()
        .unwrap();
        chunk.raw[0] ^= 1;
        db!(chunk::Entity::update(chunk.into_active_model().reset_all())
            .exec_without_returning(&tx))
        .unwrap();
    } else {
        let mut invalid = persistence::manifest(&second).unwrap();
        invalid
            .created_items
            .insert("missing".into(), uuid::Uuid::now_v7().to_string());
        let payload = transport::bounded_json(&invalid, MAX_ITEM_MANIFEST_BYTES).unwrap();
        second.manifest_bytes = payload.len() as i32;
        second.manifest = Some(payload);
        db!(
            operation::Entity::update(second.into_active_model().reset_all())
                .exec_without_returning(&tx)
        )
        .unwrap();
    }
    let mut third = db!(persistence::operations(&key)
        .filter(operation::Column::BatchId.eq(&updates[2].batch_id))
        .one(&tx))
    .unwrap()
    .unwrap();
    third.manifest = Some(b"{".to_vec());
    third.manifest_bytes = 1;
    db!(
        operation::Entity::update(third.into_active_model().reset_all())
            .exec_without_returning(&tx)
    )
    .unwrap();
    db!(tx.commit()).unwrap();

    let before = stored_space(target, &key).await;
    let operations = persistence::operations(&key).order_by_asc(operation::Column::BatchId);
    let operations_before = db!(operations.clone().all(target.connection())).unwrap();
    let shards = persistence::shards(&key).order_by_asc(entities::shard::Column::DocId);
    let shards_before = db!(shards.clone().all(target.connection())).unwrap();
    let item_before = target.item_get(&key, &item).await.unwrap();
    // The first operation writes successfully inside the transaction; the second
    // fails before the third's malformed manifest. All durable effects roll back.
    assert_eq!(
        target.item_recover(&key, 3).await,
        Err(ItemError::InvalidBatch)
    );
    assert_eq!(stored_space(target, &key).await, before);
    assert_eq!(
        db!(operations.all(target.connection())).unwrap(),
        operations_before
    );
    assert_eq!(db!(shards.all(target.connection())).unwrap(), shards_before);
    assert_eq!(target.item_get(&key, &item).await.unwrap(), item_before);
    assert_eq!(
        target
            .item_changes(&key, None, 0, 4)
            .await
            .unwrap()
            .entries
            .len(),
        1
    );
}

async fn absent_manifest_contract(target: &Store) {
    let key = key();
    let (item, updates) = stage_title_updates(target, &key, &[2]).await;
    let tx = persistence::begin(target).await.unwrap();
    let mut row = persistence::lock_space(&tx, &key).await.unwrap();
    let missing = blocked(&key, 1);
    transport::stage_manifest(&tx, &key, &mut row, &missing)
        .await
        .unwrap();
    let mut op = db!(persistence::operations(&key)
        .filter(operation::Column::BatchId.eq(&missing.batch_id))
        .one(&tx))
    .unwrap()
    .unwrap();
    op.manifest = None;
    db!(operation::Entity::update(op.into_active_model().reset_all()).exec_without_returning(&tx))
        .unwrap();
    row.recover_after.clear();
    persistence::save(&tx, &row).await.unwrap();
    db!(tx.commit()).unwrap();
    let state = target.item_recover(&key, 2).await.unwrap();
    assert_eq!((state.pending, state.change_head), (1, 2));
    assert_eq!(state.applied_version, [updates[0].writer.clone()]);
    assert_eq!(
        stored_space(target, &key).await.recover_after,
        updates[0].batch_id
    );
    assert_eq!(
        target
            .item_get(&key, &item)
            .await
            .unwrap()
            .unwrap()
            .summary
            .title,
        "title-0"
    );
    assert_eq!(target.item_recover(&key, 1).await.unwrap(), state);
}

#[tokio::test]
async fn fresh_batch_observes_new_chunk_and_direct_receipts_stay_applied() {
    let target = Store::open("sqlite::memory:").await.unwrap();
    new_chunk_contract(&target, false).await;
    new_chunk_contract(&target, true).await;
    target.close().await.unwrap();
}

#[tokio::test]
async fn earlier_raw_and_identity_errors_precede_later_bad_manifest_and_roll_back() {
    let target = Store::open("sqlite::memory:").await.unwrap();
    rollback_contract(&target, true).await;
    rollback_contract(&target, false).await;
    target.close().await.unwrap();
}

#[tokio::test]
async fn absent_manifest_keeps_its_slot_without_blocking_later_ready_operation() {
    let target = Store::open("sqlite::memory:").await.unwrap();
    absent_manifest_contract(&target).await;
    target.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an explicitly provisioned isolated PostgreSQL database"]
async fn postgres_new_chunk_receipts_typed_errors_and_real_rollback() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL URL required");
    assert!(url.starts_with("postgres"));
    Store::migrate(&url).await.unwrap();
    let target = Store::open(&url).await.unwrap();
    new_chunk_contract(&target, false).await;
    new_chunk_contract(&target, true).await;
    rollback_contract(&target, true).await;
    rollback_contract(&target, false).await;
    absent_manifest_contract(&target).await;
    target.close().await.unwrap();
}
