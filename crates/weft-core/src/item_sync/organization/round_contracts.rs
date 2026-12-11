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
        workspace_id: uuid::Uuid::now_v7().to_string(),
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
    let (left, right, delay, _) = finish_round(
        &local,
        &remote,
        &key,
        &after_pull,
        (&pull, &push),
        (false, false),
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
    let (left, current_right, delay, _) = finish_round(
        &local,
        &remote,
        &key,
        &after_pull,
        (&pull, &push),
        (false, false),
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
    let (_, _, delay, _) = finish_round(
        &local,
        &remote,
        &key,
        &left,
        (&pull, &push),
        (false, false),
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
        (false, false),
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

#[tokio::test]
async fn pause_remote_item_pull_freezes_incoming_sync_and_resumes_immediately_on_drop() {
    let left_owner = Owner::open("sqlite::memory:").await.unwrap();
    let right_owner = Owner::open("sqlite::memory:").await.unwrap();
    let key = key();
    let remote_client = Client::direct(right_owner.clone());
    let (publish, _status) = watch::channel(PeerStatus::default());
    let stop = CancellationToken::new();

    // 1. Cancel-safety & active-pull draining on PullPauseRegistry directly.
    {
        let active = left_owner
            .item_pull_pause
            .try_begin_pull(&key)
            .expect("unpaused pull begins immediately");
        {
            let paused_fut = left_owner.pause_remote_item_pull(&key);
            tokio::pin!(paused_fut);
            assert!(
                tokio::time::timeout(Duration::from_millis(30), &mut paused_fut)
                    .await
                    .is_err(),
                "pause must wait while an active pull round is in flight"
            );
            assert!(left_owner.is_remote_item_pull_paused(&key));
        }
        // Leaving the block drops the pending pause future before active finishes.
        assert!(!left_owner.is_remote_item_pull_paused(&key));
        drop(active);
        assert!(
            left_owner.item_pull_pause.try_begin_pull(&key).is_some(),
            "subsequent pull must proceed after cancelled pause future dropped"
        );
    }

    // 2. End-to-end cycle_client: remote ops do not advance local change_head while paused,
    //    local->remote push still succeeds, and dropping the guard resumes immediately.
    let task_access = left_owner.item_access();
    let task_remote = remote_client.clone();
    let task_key = key.clone();
    let task_stop = stop.clone();
    let sync_task = tokio::spawn(async move {
        cycle_client(
            task_access,
            &task_remote,
            &task_key,
            &publish,
            &task_stop,
            (
                "peer-pause-test",
                None,
                super::super::SyncPeerOrigin::StoredPairing,
            ),
        )
        .await
    });

    // Wait for initial sync round to settle, then pause remote pulls on left_owner.
    let guard = left_owner.pause_remote_item_pull(&key).await;
    assert!(left_owner.is_remote_item_pull_paused(&key));
    let before = left_owner
        .item_access()
        .item_state_without_recovery(key.clone())
        .await
        .unwrap();

    // Remote commits new operations while left_owner holds the pause guard.
    let _remote_write = create(&right_owner, &key).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let during = left_owner
        .item_access()
        .item_state_without_recovery(key.clone())
        .await
        .unwrap();
    assert_eq!(
        during.change_head, before.change_head,
        "remote commits must not advance local change_head while pull pause guard is held"
    );

    // Local commits still push outward to remote while pulls are paused.
    let _local_write = left_owner
        .item_apply(ApplyItems {
            space: key.clone(),
            command_id: "local-during-pause".into(),
            expected_version: None,
            mutations: vec![ItemMutation::Create {
                types: vec![weft_storage::items::DIRECTORY_TYPE.into()],
                temp_id: "local-folder".into(),
                kind: ItemContentKind::Metadata,
                title: "local during pause".into(),
                properties: BTreeMap::new(),
                file: None,
            }],
        })
        .await
        .unwrap();
    let pushed = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let rs = right_owner.item_state(key.clone()).await.unwrap();
            if rs.item_count >= 2 {
                return rs;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("outbound local->remote push must still succeed while pull is paused");
    assert_eq!(pushed.item_count, 2);

    // Local still has only its own item (1), NOT the remote item.
    assert_eq!(
        left_owner
            .item_access()
            .item_state_without_recovery(key.clone())
            .await
            .unwrap()
            .item_count,
        1
    );

    // Dropping the pause guard wakes cycle_client immediately (well below the 2s idle delay).
    let resumed_at = std::time::Instant::now();
    drop(guard);
    let after = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let ls = left_owner
                .item_access()
                .item_state_without_recovery(key.clone())
                .await
                .unwrap();
            if ls.item_count >= 2 {
                return ls;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("remote ops must pull promptly after pause guard drops");
    assert_eq!(after.item_count, 2);
    assert!(
        resumed_at.elapsed() < Duration::from_millis(1500),
        "pull resume took too long: {:?}",
        resumed_at.elapsed()
    );

    stop.cancel();
    sync_task.await.unwrap().unwrap();
    remote_client.close().await;
    left_owner.close().await.unwrap();
    right_owner.close().await.unwrap();
}

#[tokio::test]
async fn pause_remote_item_pull_blocks_pending_inbox_recovery_and_preserves_connecting_phase() {
    let left_owner = Owner::open("sqlite::memory:").await.unwrap();
    let right_owner = Owner::open("sqlite::memory:").await.unwrap();
    let key = key();
    let (after_pull, right, chunk) = missing_chunk(&left_owner, &right_owner, &key).await;
    let local = SyncClient::Local(left_owner.item_access());
    let remote = SyncClient::Local(right_owner.item_access());
    let mut pull = Cursor::default();
    let mut push = Cursor::default();
    pull.bind(&right, &after_pull).unwrap();
    push.bind(&after_pull, &right).unwrap();
    // Simulate pull behind right.head while paused.
    pull.through = 0;
    push.through = after_pull.head;

    // Pause remote pulls BEFORE staging the completing chunk into the inbox.
    let guard = left_owner.pause_remote_item_pull(&key).await;
    stage_inbox_chunk(&left_owner, &key, chunk).await;

    let (publish, status) = watch::channel(PeerStatus::default());
    let (left, _, delay, round_paused) = finish_round(
        &local,
        &remote,
        &key,
        &after_pull,
        (&pull, &push),
        (false, true),
        &publish,
    )
    .await
    .unwrap();
    assert!(round_paused);
    assert_eq!(
        left.change_head, after_pull.change_head,
        "finish_round must not run item_recover while remote pulls are paused"
    );
    assert_eq!(left.pending, 1);
    assert_eq!(
        status.borrow().phase,
        "Connecting",
        "phase must not falsely report Ready while pull is behind right.head"
    );
    assert_eq!(
        delay,
        Duration::from_secs(2),
        "paused pull-behind must use the idle delay rather than spinning at 10ms"
    );

    // item_watch must also observe state without triggering inbox recovery while paused.
    let mut watched = left_owner.item_watch(key.clone());
    let snap = crate::timeout(Duration::from_secs(5), next(&mut watched))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snap.change_head, after_pull.change_head);
    assert_eq!(snap.pending, 1);
    drop(watched);

    // Dropping the pause guard allows finish_round to recover the staged chunk.
    drop(guard);
    let (recovered, _, _, round_paused_after) = finish_round(
        &local,
        &remote,
        &key,
        &after_pull,
        (&pull, &push),
        (false, false),
        &publish,
    )
    .await
    .unwrap();
    assert!(!round_paused_after);
    assert_eq!(recovered.change_head, after_pull.change_head + 1);
    assert_eq!(recovered.pending, 0);

    left_owner.close().await.unwrap();
    right_owner.close().await.unwrap();
}
