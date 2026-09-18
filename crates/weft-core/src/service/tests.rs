#![cfg(not(target_arch = "wasm32"))]

use super::*;
use crate::proto::weft::documents::v1::{DocumentKey, EditRequest};
use std::{sync::atomic::AtomicBool, time::Duration};
use weft_storage::documents as db;

const WAIT: Duration = Duration::from_secs(3);
const QUIET: Duration = Duration::from_millis(100);

fn key(id: &str) -> DocumentKey {
    DocumentKey {
        app_id: "actor-tests".into(),
        workspace_id: "workspace".into(),
        document_id: id.into(),
        ..Default::default()
    }
}

fn stored_key(id: &str) -> db::DocumentKey {
    db::DocumentKey {
        app_id: "actor-tests".into(),
        workspace_id: "workspace".into(),
        document_id: id.into(),
    }
}

fn edit(id: &str, command: &str, text: &str) -> EditRequest {
    EditRequest {
        key: Some(key(id)).into(),
        command_id: command.into(),
        text: text.into(),
        title: "Actor document".into(),
        ..Default::default()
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
                    store
                        .doc_snapshot(&stored_key("barrier"))
                        .await
                        .map_err(crate::documents::error)
                })
            })
            .await
    });
    tokio::time::timeout(WAIT, waiting).await.unwrap().unwrap();

    let read_ran = Arc::new(AtomicBool::new(false));
    let mark_read = read_ran.clone();
    let mut read = Box::pin(owner.storage(move |store| {
        Box::pin(async move {
            mark_read.store(true, Ordering::SeqCst);
            store
                .doc_snapshot(&stored_key("cancelled"))
                .await
                .map_err(crate::documents::error)
        })
    }));
    // One poll enqueues the operation while the actor is known to be blocked.
    assert!(futures::poll!(&mut read).is_pending());
    drop(read);
    let write_ran = Arc::new(AtomicBool::new(false));
    let mark_write = write_ran.clone();
    let mut write = Box::pin(owner.storage_write(move |store| {
        Box::pin(async move {
            mark_write.store(true, Ordering::SeqCst);
            store
                .doc_edit(
                    &stored_key("cancelled"),
                    "queued",
                    &[],
                    "must not persist",
                    "Actor document",
                )
                .await
                .map_err(crate::documents::error)
        })
    }));
    assert!(futures::poll!(&mut write).is_pending());
    drop(write);
    release.send(()).unwrap();
    tokio::time::timeout(WAIT, blocker)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    // This query is behind both cancelled operations, so completion is a queue barrier.
    let snapshot = tokio::time::timeout(WAIT, owner.doc_query(key("cancelled")))
        .await
        .unwrap()
        .unwrap();
    assert!(!read_ran.load(Ordering::SeqCst));
    assert!(!write_ran.load(Ordering::SeqCst));
    assert_eq!(snapshot.head, 0);
    assert_eq!(snapshot.text, "");
    quiet(&mut changes).await;
    tokio::time::timeout(WAIT, owner.close())
        .await
        .unwrap()
        .unwrap();
    let reopened = Owner::open(&url).await.unwrap();
    assert_eq!(reopened.identity(), identity);
    assert_eq!(
        reopened.doc_query(key("cancelled")).await.unwrap(),
        snapshot
    );
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn started_write_survives_caller_abort_and_close_waits_for_commit() {
    let root = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", root.path().join("started.db").display());
    let owner = Owner::open(&url).await.unwrap();
    let identity = owner.identity().to_owned();
    let mut changes = owner.changes();
    changes.borrow_and_update().as_ref().unwrap();
    let (entered, waiting) = oneshot::channel();
    let (release, resumed) = oneshot::channel();
    let (committed, receipt) = oneshot::channel();
    let writer_owner = owner.clone();
    let writer = tokio::spawn(async move {
        writer_owner
            .storage_write(move |store| {
                Box::pin(async move {
                    entered.send(()).unwrap();
                    resumed.await.unwrap();
                    let result = store
                        .doc_edit(
                            &stored_key("started"),
                            "commit",
                            &[],
                            "durable after abort",
                            "Actor document",
                        )
                        .await
                        .map_err(crate::documents::error)?;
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
    assert!(receipt.durable);
    assert!(receipt.applied);
    assert!(!receipt.duplicate);
    assert_eq!(receipt.snapshot.text, "durable after abort");
    assert!(receipt.snapshot.head > 0);
    changed(&mut changes).await;
    tokio::time::timeout(WAIT, closing)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        owner
            .storage(|store| Box::pin(async move {
                store
                    .doc_snapshot(&stored_key("started"))
                    .await
                    .map_err(crate::documents::error)
            }))
            .await
            .unwrap_err()
            .code,
        crate::ErrorCode::FailedPrecondition
    );
    assert_eq!(
        owner
            .storage_write(|store| Box::pin(async move {
                store
                    .doc_edit(
                        &stored_key("started"),
                        "late",
                        &[],
                        "late",
                        "Actor document",
                    )
                    .await
                    .map_err(crate::documents::error)
            }))
            .await
            .unwrap_err()
            .code,
        crate::ErrorCode::FailedPrecondition
    );

    let reopened = Owner::open(&url).await.unwrap();
    assert_eq!(reopened.identity(), identity);
    let snapshot = reopened.doc_query(key("started")).await.unwrap();
    assert_eq!(snapshot.text, receipt.snapshot.text);
    assert_eq!(snapshot.title, receipt.snapshot.title);
    assert_eq!(snapshot.head, receipt.snapshot.head);
    let duplicate = reopened
        .doc_edit(edit("started", "commit", "durable after abort"))
        .await
        .unwrap();
    assert!(duplicate.duplicate);
    assert!(duplicate.durable && duplicate.applied);
    assert_eq!(duplicate.sequence, receipt.sequence);
    assert_eq!(duplicate.snapshot.as_option().unwrap(), &snapshot);
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn changes_follow_document_mutations_without_a_read_feedback_loop() {
    let root = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", root.path().join("changes.db").display());
    let owner = Owner::open(&url).await.unwrap();
    let mut changes = owner.changes();
    changes.borrow_and_update().as_ref().unwrap();
    quiet(&mut changes).await;
    let ack = owner
        .doc_edit(edit("changes", "first", "document API"))
        .await
        .unwrap();
    assert!(ack.durable && ack.applied);
    changed(&mut changes).await;
    let initial = owner.doc_query(key("changes")).await.unwrap();
    assert_eq!(initial.text, "document API");
    for _ in 0..8 {
        assert_eq!(owner.doc_query(key("changes")).await.unwrap(), initial);
        let read = owner
            .storage(|store| {
                Box::pin(async move {
                    store
                        .doc_snapshot(&stored_key("changes"))
                        .await
                        .map_err(crate::documents::error)
                })
            })
            .await
            .unwrap();
        assert_eq!(read.text, initial.text);
        assert_eq!(read.head, initial.head);
        assert!(
            !changes.has_changed().unwrap(),
            "a read emitted a change wakeup"
        );
    }
    quiet(&mut changes).await;
    let failed = owner
        .storage_write(|store| {
            Box::pin(async move {
                store
                    .doc_edit(&stored_key("changes"), "", &[], "invalid", "Actor document")
                    .await
                    .map_err(crate::documents::error)
            })
        })
        .await
        .unwrap_err();
    assert_eq!(failed.code, crate::ErrorCode::InvalidArgument);
    assert_eq!(
        owner
            .doc_edit(edit("changes", "", "invalid"))
            .await
            .unwrap_err()
            .code,
        crate::ErrorCode::InvalidArgument
    );
    assert_eq!(owner.doc_query(key("changes")).await.unwrap(), initial);
    quiet(&mut changes).await;
    let receipt = owner
        .storage_write(|store| {
            Box::pin(async move {
                let current = store
                    .doc_snapshot(&stored_key("changes"))
                    .await
                    .map_err(crate::documents::error)?;
                store
                    .doc_edit(
                        &stored_key("changes"),
                        "second",
                        &current.applied_version,
                        "storage API",
                        "Actor document",
                    )
                    .await
                    .map_err(crate::documents::error)
            })
        })
        .await
        .unwrap();
    assert!(receipt.durable && receipt.applied);
    changed(&mut changes).await;
    let final_snapshot = owner.doc_query(key("changes")).await.unwrap();
    assert_eq!(final_snapshot.text, "storage API");
    assert!(final_snapshot.head > initial.head);
    quiet(&mut changes).await;
    owner.close().await.unwrap();
    let reopened = Owner::open(&url).await.unwrap();
    assert_eq!(
        reopened.doc_query(key("changes")).await.unwrap(),
        final_snapshot
    );
    reopened.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_external_document_commit_wakes_changes() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    Owner::migrate(&url).await.unwrap();
    let owner = Owner::open(&url).await.unwrap();
    let writer = Store::open(&url).await.unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let mut changes = owner.changes();
    changes.borrow_and_update().as_ref().unwrap();
    let receipt = writer
        .doc_edit(
            &stored_key(&id),
            "external",
            &[],
            "external PG commit",
            "Actor document",
        )
        .await
        .unwrap();
    assert!(receipt.durable && receipt.applied);
    tokio::time::timeout(WAIT, async {
        loop {
            changes.changed().await.unwrap();
            changes.borrow_and_update().as_ref().unwrap();
            let snapshot = owner.doc_query(key(&id)).await.unwrap();
            if snapshot.text == receipt.snapshot.text {
                assert_eq!(snapshot.head, receipt.snapshot.head);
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
