//! Round boundaries use real Owner queues, SQLite transactions and native updates.
use super::*;
use crate::{ErrorCode, service::Owner};
use sea_orm::{
    ConnectionTrait, TransactionTrait,
    sea_query::{Alias, Expr, ExprTrait, Query},
};
use std::collections::BTreeMap;

fn key() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "platform".into(),
        workspace_id: uuid::Uuid::new_v4().to_string(),
    }
}

async fn create(owner: &Owner, key: &ItemSpaceKey) -> ItemMutationResult {
    owner
        .item_apply(ApplyItems {
            space: key.clone(),
            command_id: "third-writer".into(),
            expected_version: None,
            mutations: vec![ItemMutation::Create {
                types: vec![weft_storage::items::DIRECTORY_TYPE.into()],
                temp_id: "folder".into(),
                kind: ItemContentKind::Metadata,
                title: "committed folder".into(),
                properties: BTreeMap::new(),
                file: None,
            }],
        })
        .await
        .unwrap()
}

#[tokio::test]
async fn third_writer_after_pull_is_not_lost_when_watch_equals_final_state() {
    let left_owner = Owner::open("sqlite::memory:").await.unwrap();
    let right_owner = Owner::open("sqlite::memory:").await.unwrap();
    let key = key();
    let local = SyncClient::Local(left_owner.item_access());
    let remote = SyncClient::Local(right_owner.item_access());
    let (publish, status) = watch::channel(PeerStatus::default());
    let mut pull = Cursor::default();
    let mut push = Cursor::default();
    let left = local.item_state(key.clone()).await.unwrap();
    let right = remote.item_state(key.clone()).await.unwrap();
    let (pulled, after_pull) = direction(&remote, &local, &right, &left, &mut pull, &publish)
        .await
        .unwrap();
    assert!(!pulled);
    let written = create(&left_owner, &key).await;
    let item = written.created_items["folder"].clone();
    let (pushed, _) = direction(&local, &remote, &after_pull, &right, &mut push, &publish)
        .await
        .unwrap();
    assert!(!pushed);
    assert_eq!(push.through, 0);
    let (left, right, delay) = finish_round(
        &local,
        &remote,
        &key,
        &after_pull,
        (&pull, &push),
        false,
        &publish,
    )
    .await
    .unwrap();
    assert_eq!(left.head, written.state.head);
    assert_eq!(right.head, 0);
    assert_eq!(status.borrow().phase, "Connecting");
    assert_eq!(delay, Duration::from_millis(10));
    // A real watch can already equal the final snapshot. It must not be the
    // only reason to continue after the source head advanced past through.
    let mut observed = left_owner.item_watch(key.clone());
    let snapshot = crate::timeout(Duration::from_secs(30), next(&mut observed))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snapshot, left);
    drop(observed);
    let (progress, imported) = direction(&local, &remote, &left, &right, &mut push, &publish)
        .await
        .unwrap();
    assert!(progress);
    assert_eq!(push.through, left.head);
    assert_eq!(imported.applied_version, left.applied_version);
    assert_eq!(imported.pending, 0);
    assert_eq!(
        right_owner
            .item_get(GetItem {
                space: key,
                item_id: item,
            })
            .await
            .unwrap()
            .summary
            .title,
        "committed folder"
    );
    left_owner.close().await.unwrap();
    right_owner.close().await.unwrap();
}

async fn missing_chunk(
    left: &Owner,
    right: &Owner,
    key: &ItemSpaceKey,
) -> (ItemSpaceState, ItemSpaceState, ItemFragmentChunk) {
    let created = create(right, key).await;
    let manifest = right
        .item_manifest(GetItemManifest {
            space: key.clone(),
            batch_id: created.receipt.batch_id,
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(manifest.parts.len(), 1);
    let chunk = right
        .item_fragment(GetItemFragment {
            space: key.clone(),
            batch_id: manifest.batch_id.clone(),
            doc_id: manifest.parts[0].doc_id.clone(),
            offset: 0,
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(chunk.bytes.len(), chunk.total_bytes as usize);
    let ack = left
        .item_receive_manifest(ReceiveItemManifest {
            space: key.clone(),
            manifest,
        })
        .await
        .unwrap();
    assert!(!ack.receipts[0].durable && !ack.receipts[0].applied);
    let recovered = left
        .item_recover(RecoverItems {
            space: key.clone(),
            limit: MAX_ITEM_RECOVERY_OPERATIONS,
        })
        .await
        .unwrap();
    assert_eq!(
        (recovered.head, recovered.change_head, recovered.pending),
        (1, 0, 1)
    );
    assert_eq!(recovered.head, created.state.head);
    (recovered, created.state, chunk)
}

async fn stage_inbox_chunk(owner: &Owner, key: &ItemSpaceKey, chunk: ItemFragmentChunk) {
    // Fault setup: commit the real missing block without ReceiveFragment's
    // eager recovery. Never fabricate an ACK, projection or applied prefix.
    assert!(
        owner
            .item_fragment(GetItemFragment {
                space: key.clone(),
                batch_id: chunk.batch_id.clone(),
                doc_id: chunk.doc_id.clone(),
                offset: chunk.offset,
            })
            .await
            .unwrap()
            .is_none()
    );
    let key = key.clone();
    owner
        .storage(move |store| {
            Box::pin(async move {
                let tx = store
                    .connection()
                    .begin_with_options(sea_orm::TransactionOptions {
                        sqlite_transaction_mode: Some(sea_orm::SqliteTransactionMode::Immediate),
                        ..Default::default()
                    })
                    .await
                    .unwrap();
                let bytes = chunk.bytes.len() as i64;
                let insert = Query::insert()
                    .into_table(Alias::new("weft_item_fragment_chunk"))
                    .columns(
                        [
                            "app_id",
                            "workspace_id",
                            "batch_id",
                            "doc_id",
                            "offset",
                            "total_bytes",
                            "hash",
                            "raw",
                        ]
                        .map(Alias::new),
                    )
                    .values_panic([
                        key.app_id.clone().into(),
                        key.workspace_id.clone().into(),
                        chunk.batch_id.into(),
                        chunk.doc_id.into(),
                        (chunk.offset as i32).into(),
                        (chunk.total_bytes as i32).into(),
                        chunk.hash.into(),
                        chunk.bytes.into(),
                    ])
                    .to_owned();
                assert_eq!(tx.execute(&insert).await.unwrap().rows_affected(), 1);
                let update = Query::update()
                    .table(Alias::new("weft_item_space"))
                    .value(
                        Alias::new("raw_bytes"),
                        Expr::col(Alias::new("raw_bytes")).add(bytes),
                    )
                    .and_where(Expr::col(Alias::new("app_id")).eq(key.app_id))
                    .and_where(Expr::col(Alias::new("workspace_id")).eq(key.workspace_id))
                    .to_owned();
                assert_eq!(tx.execute(&update).await.unwrap().rows_affected(), 1);
                tx.commit().await.unwrap();
                Ok(())
            })
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn final_state_applies_real_inbox_work_and_keeps_the_short_delay() {
    let left_owner = Owner::open("sqlite::memory:").await.unwrap();
    let right_owner = Owner::open("sqlite::memory:").await.unwrap();
    let key = key();
    let (after_pull, right, chunk) = missing_chunk(&left_owner, &right_owner, &key).await;
    let local = SyncClient::Local(left_owner.item_access());
    let remote = SyncClient::Local(right_owner.item_access());
    // Both stores accepted the same single manifest; neither cursor certifies blocks.
    let mut pull = Cursor::default();
    let mut push = Cursor::default();
    pull.bind(&right, &after_pull).unwrap();
    push.bind(&after_pull, &right).unwrap();
    pull.through = right.head;
    push.through = after_pull.head;
    stage_inbox_chunk(&left_owner, &key, chunk).await;
    let (publish, status) = watch::channel(PeerStatus::default());
    let (left, current_right, delay) = finish_round(
        &local,
        &remote,
        &key,
        &after_pull,
        (&pull, &push),
        false,
        &publish,
    )
    .await
    .unwrap();
    assert_eq!(left.head, after_pull.head);
    assert_eq!(left.change_head, after_pull.change_head + 1);
    assert_eq!(left.applied_version, current_right.applied_version);
    assert_eq!((left.pending, left.item_count), (0, 1));
    assert_eq!(status.borrow().phase, "Ready");
    assert_eq!(delay, Duration::from_millis(10));
    // The next unchanged observation may idle; progress is not a sticky flag.
    let (_, _, delay) = finish_round(
        &local,
        &remote,
        &key,
        &left,
        (&pull, &push),
        false,
        &publish,
    )
    .await
    .unwrap();
    assert_eq!(delay, Duration::from_secs(2));
    left_owner.close().await.unwrap();
    right_owner.close().await.unwrap();
}

#[tokio::test]
async fn final_state_error_is_returned_without_publishing_success() {
    let left_owner = Owner::open("sqlite::memory:").await.unwrap();
    let right_owner = Owner::open("sqlite::memory:").await.unwrap();
    let key = key();
    let (after_pull, _, mut chunk) = missing_chunk(&left_owner, &right_owner, &key).await;
    chunk.bytes[0] ^= 1;
    stage_inbox_chunk(&left_owner, &key, chunk).await;
    let local = SyncClient::Local(left_owner.item_access());
    let remote = SyncClient::Local(right_owner.item_access());
    let prior = PeerStatus {
        phase: "BeforeFinish".into(),
        error: "not-cleared".into(),
        ..Default::default()
    };
    let (publish, status) = watch::channel(prior.clone());
    let error = finish_round(
        &local,
        &remote,
        &key,
        &after_pull,
        (&Cursor::default(), &Cursor::default()),
        false,
        &publish,
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidArgument);
    assert_eq!(status.borrow().phase, prior.phase);
    assert_eq!(status.borrow().error, prior.error);
    let changes = left_owner
        .item_changes(PageItems {
            space: key.clone(),
            epoch: Some(after_pull.epoch),
            after: 0,
            limit: 1,
        })
        .await
        .unwrap();
    assert!(changes.entries.is_empty());
    assert_eq!(
        left_owner
            .item_pending(PendingItems {
                space: key,
                after: String::new(),
                limit: 1,
            })
            .await
            .unwrap()
            .entries
            .len(),
        1
    );
    left_owner.close().await.unwrap();
    right_owner.close().await.unwrap();
}
