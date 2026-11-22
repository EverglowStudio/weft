#![cfg(not(target_arch = "wasm32"))]
use super::*;
use crate::items::*;
use std::{sync::atomic::AtomicBool, time::Duration};
const WAIT: Duration = Duration::from_secs(3);
const QUIET: Duration = Duration::from_millis(100);

#[tokio::test]
async fn existing_owner_preserves_identity_and_refreshes_an_external_sqlite_commit() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("existing.db");
    let url = format!("sqlite:{}?mode=rwc", path.display());
    assert!(Owner::open_existing(&url).await.is_err());
    assert!(!path.exists());
    let owner = Owner::open(&url).await.unwrap();
    let key = seed(&owner, "existing").await;
    let identity = owner.identity().to_owned();
    owner.close().await.unwrap();
    let owner = Owner::open_existing(&url).await.unwrap();
    assert_eq!(owner.identity(), identity);
    let mut changes = owner.changes();
    changes.borrow_and_update().as_ref().unwrap();
    let external = Store::open_existing(&url).await.unwrap();
    external
        .item_mutate(
            &key.space,
            "external",
            None,
            &[ItemMutation::SetTitle {
                item: ItemRef::Id(key.item_id.clone()),
                title: "Committed elsewhere".into(),
            }],
        )
        .await
        .unwrap();
    quiet(&mut changes).await;
    owner
        .storage_write(|_| Box::pin(async { Ok(()) }))
        .await
        .unwrap();
    changed(&mut changes).await;
    let item = owner
        .item_get(GetItem {
            space: key.space,
            item_id: key.item_id,
        })
        .await
        .unwrap();
    assert_eq!(item.summary.title, "Committed elsewhere");
    external.close().await.unwrap();
    owner.close().await.unwrap();
    owner.close().await.unwrap();
}

async fn seed(owner: &Owner, id: &str) -> ItemBodyKey {
    let space = ItemSpaceKey {
        app_id: "actor-tests".into(),
        workspace_id: id.into(),
    };
    let result = owner
        .item_apply(ApplyItems {
            space: space.clone(),
            command_id: "create".into(),
            expected_version: None,
            mutations: vec![ItemMutation::Create {
                types: vec!["weft:document".into()],
                temp_id: "document".into(),
                kind: ItemContentKind::Text,
                title: "Actor Item".into(),
                properties: Default::default(),
                file: None,
            }],
        })
        .await
        .unwrap();
    ItemBodyKey {
        space,
        item_id: result.created_items["document"].clone(),
    }
}
fn edit(key: &ItemBodyKey, command: &str, text: &str) -> EditItemBody {
    EditItemBody {
        key: key.clone(),
        command_id: command.into(),
        expected_version: None,
        text: text.into(),
    }
}
async fn quiet(changes: &mut watch::Receiver<Result<(), ConnectError>>) {
    assert!(
        tokio::time::timeout(QUIET, changes.changed())
            .await
            .is_err(),
        "reads, failed writes and idle time must not publish changes"
    );
}
async fn changed(changes: &mut watch::Receiver<Result<(), ConnectError>>) {
    tokio::time::timeout(WAIT, changes.changed())
        .await
        .unwrap()
        .unwrap();
    changes.borrow_and_update().as_ref().unwrap();
}
#[tokio::test]
async fn cancelled_queued_storage_and_writes_never_execute() {
    let root = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", root.path().join("queued.db").display());
    let owner = Owner::open(&url).await.unwrap();
    let key = seed(&owner, "queued").await;
    let initial = owner.item_body_get(key.clone()).await.unwrap();
    let identity = owner.identity().to_owned();
    let mut changes = owner.changes();
    changes.borrow_and_update().as_ref().unwrap();
    let (entered, waiting) = oneshot::channel();
    let (release, resumed) = oneshot::channel();
    let blocker_owner = owner.clone();
    let blocker = tokio::spawn(async move {
        blocker_owner
            .storage(move |store| {
                Box::pin(async move {
                    entered.send(()).unwrap();
                    resumed.await.unwrap();
                    store.identity().await.map_err(storage_error)
                })
            })
            .await
    });
    tokio::time::timeout(WAIT, waiting).await.unwrap().unwrap();
    let read_ran = Arc::new(AtomicBool::new(false));
    let mark_read = read_ran.clone();
    let read_key = key.clone();
    let mut read = Box::pin(owner.storage(move |store| {
        Box::pin(async move {
            mark_read.store(true, Ordering::SeqCst);
            store
                .item_body_get(&read_key)
                .await
                .map_err(crate::items::error)
        })
    }));
    assert!(futures::poll!(&mut read).is_pending());
    drop(read);
    let write_ran = Arc::new(AtomicBool::new(false));
    let mark_write = write_ran.clone();
    let write_key = key.clone();
    let mut write = Box::pin(owner.storage_write(move |store| {
        Box::pin(async move {
            mark_write.store(true, Ordering::SeqCst);
            store
                .item_body_edit(&write_key, "queued", None, "must not persist")
                .await
                .map_err(crate::items::error)
        })
    }));
    assert!(futures::poll!(&mut write).is_pending());
    drop(write);
    let mut typed =
        Box::pin(owner.item_body_edit(edit(&key, "typed-queued", "must not persist either")));
    assert!(futures::poll!(&mut typed).is_pending());
    drop(typed);
    release.send(()).unwrap();
    tokio::time::timeout(WAIT, blocker)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let snapshot = tokio::time::timeout(WAIT, owner.item_body_get(key.clone()))
        .await
        .unwrap()
        .unwrap();
    assert!(!read_ran.load(Ordering::SeqCst));
    assert!(!write_ran.load(Ordering::SeqCst));
    assert_eq!(snapshot, initial);
    quiet(&mut changes).await;
    tokio::time::timeout(WAIT, owner.close())
        .await
        .unwrap()
        .unwrap();
    let reopened = Owner::open(&url).await.unwrap();
    assert_eq!(reopened.identity(), identity);
    assert_eq!(reopened.item_body_get(key).await.unwrap(), snapshot);
    reopened.close().await.unwrap();
}
#[tokio::test]
async fn started_write_survives_caller_abort_and_close_waits_for_commit() {
    let root = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", root.path().join("started.db").display());
    let owner = Owner::open(&url).await.unwrap();
    let key = seed(&owner, "started").await;
    let identity = owner.identity().to_owned();
    let mut changes = owner.changes();
    changes.borrow_and_update().as_ref().unwrap();
    let (entered, waiting) = oneshot::channel();
    let (release, resumed) = oneshot::channel();
    let (committed, receipt) = oneshot::channel();
    let writer_owner = owner.clone();
    let write_key = key.clone();
    let writer = tokio::spawn(async move {
        writer_owner
            .storage_write(move |store| {
                Box::pin(async move {
                    entered.send(()).unwrap();
                    resumed.await.unwrap();
                    let result = store
                        .item_body_edit(&write_key, "commit", None, "durable after abort")
                        .await
                        .map_err(crate::items::error)?;
                    committed.send(result.clone()).unwrap();
                    Ok(result)
                })
            })
            .await
    });
    tokio::time::timeout(WAIT, waiting).await.unwrap().unwrap();
    writer.abort();
    assert!(writer.await.unwrap_err().is_cancelled());
    let closing_owner = owner.clone();
    let mut closing = tokio::spawn(async move { closing_owner.close().await });
    tokio::time::timeout(WAIT, owner.lifetime().cancelled())
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(QUIET, &mut closing).await.is_err(),
        "close returned before the started write completed"
    );
    release.send(()).unwrap();
    let receipt = tokio::time::timeout(WAIT, receipt).await.unwrap().unwrap();
    assert!(receipt.receipt.durable && receipt.receipt.applied && !receipt.receipt.duplicate);
    assert_eq!(
        receipt.snapshot.text.as_deref(),
        Some("durable after abort")
    );
    assert!(receipt.snapshot.state.head > 1);
    changed(&mut changes).await;
    tokio::time::timeout(WAIT, closing)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let closed_key = key.clone();
    assert_eq!(
        owner
            .storage(move |store| Box::pin(async move {
                store
                    .item_body_get(&closed_key)
                    .await
                    .map_err(crate::items::error)
            }))
            .await
            .unwrap_err()
            .code,
        crate::ErrorCode::FailedPrecondition
    );
    let closed_key = key.clone();
    assert_eq!(
        owner
            .storage_write(move |store| Box::pin(async move {
                store
                    .item_body_edit(&closed_key, "late", None, "late")
                    .await
                    .map_err(crate::items::error)
            }))
            .await
            .unwrap_err()
            .code,
        crate::ErrorCode::FailedPrecondition
    );
    let reopened = Owner::open(&url).await.unwrap();
    assert_eq!(reopened.identity(), identity);
    let snapshot = reopened.item_body_get(key.clone()).await.unwrap();
    assert_eq!(snapshot, receipt.snapshot);
    let duplicate = reopened
        .item_body_edit(edit(&key, "commit", "durable after abort"))
        .await
        .unwrap();
    assert!(duplicate.receipt.duplicate && duplicate.receipt.durable && duplicate.receipt.applied);
    assert_eq!(duplicate.receipt.sequence, receipt.receipt.sequence);
    assert_eq!(duplicate.snapshot, snapshot);
    reopened.close().await.unwrap();
}
#[tokio::test]
async fn changes_follow_body_mutations_without_a_read_feedback_loop() {
    let root = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", root.path().join("changes.db").display());
    let owner = Owner::open(&url).await.unwrap();
    let key = seed(&owner, "changes").await;
    let mut changes = owner.changes();
    changes.borrow_and_update().as_ref().unwrap();
    quiet(&mut changes).await;
    let ack = owner
        .item_body_edit(edit(&key, "first", "body API"))
        .await
        .unwrap();
    assert!(ack.receipt.durable && ack.receipt.applied);
    changed(&mut changes).await;
    let initial = owner.item_body_get(key.clone()).await.unwrap();
    assert_eq!(initial.text.as_deref(), Some("body API"));
    for _ in 0..8 {
        assert_eq!(owner.item_body_get(key.clone()).await.unwrap(), initial);
        let read_key = key.clone();
        let read = owner
            .storage(move |store| {
                Box::pin(async move {
                    store
                        .item_body_get(&read_key)
                        .await
                        .map_err(crate::items::error)
                })
            })
            .await
            .unwrap();
        assert_eq!(read, initial);
        assert!(!changes.has_changed().unwrap(), "read emitted a wakeup");
    }
    quiet(&mut changes).await;
    let invalid_key = key.clone();
    let failed = owner
        .storage_write(move |store| {
            Box::pin(async move {
                store
                    .item_body_edit(&invalid_key, "", None, "invalid")
                    .await
                    .map_err(crate::items::error)
            })
        })
        .await
        .unwrap_err();
    assert_eq!(failed.code, crate::ErrorCode::InvalidArgument);
    assert_eq!(
        owner
            .item_body_edit(edit(&key, "", "invalid"))
            .await
            .unwrap_err()
            .code,
        crate::ErrorCode::InvalidArgument
    );
    assert_eq!(owner.item_body_get(key.clone()).await.unwrap(), initial);
    quiet(&mut changes).await;
    let write_key = key.clone();
    let receipt = owner
        .storage_write(move |store| {
            Box::pin(async move {
                let current = store
                    .item_body_get(&write_key)
                    .await
                    .map_err(crate::items::error)?;
                store
                    .item_body_edit(
                        &write_key,
                        "second",
                        Some(&current.state.applied_version),
                        "storage API",
                    )
                    .await
                    .map_err(crate::items::error)
            })
        })
        .await
        .unwrap();
    assert!(receipt.receipt.durable && receipt.receipt.applied);
    changed(&mut changes).await;
    let final_snapshot = owner.item_body_get(key.clone()).await.unwrap();
    assert_eq!(final_snapshot.text.as_deref(), Some("storage API"));
    assert!(final_snapshot.state.head > initial.state.head);
    quiet(&mut changes).await;
    owner.close().await.unwrap();
    let reopened = Owner::open(&url).await.unwrap();
    assert_eq!(reopened.item_body_get(key).await.unwrap(), final_snapshot);
    reopened.close().await.unwrap();
}
#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_external_body_commit_wakes_changes() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    Owner::migrate(&url).await.unwrap();
    let owner = Owner::open(&url).await.unwrap();
    let key = seed(&owner, &uuid::Uuid::now_v7().to_string()).await;
    let writer = Store::open(&url).await.unwrap();
    let mut changes = owner.changes();
    changes.borrow_and_update().as_ref().unwrap();
    let receipt = writer
        .item_body_edit(&key, "external", None, "external PG commit")
        .await
        .unwrap();
    assert!(receipt.receipt.durable && receipt.receipt.applied);
    tokio::time::timeout(WAIT, async {
        loop {
            changes.changed().await.unwrap();
            changes.borrow_and_update().as_ref().unwrap();
            let snapshot = owner.item_body_get(key.clone()).await.unwrap();
            if snapshot.text == receipt.snapshot.text {
                assert_eq!(snapshot.state.head, receipt.snapshot.state.head);
                break;
            }
        }
    })
    .await
    .unwrap();
    tokio::time::timeout(WAIT, owner.close())
        .await
        .unwrap()
        .unwrap();
    writer.close().await.unwrap();
}
