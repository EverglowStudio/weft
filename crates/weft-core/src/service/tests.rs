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

async fn seed_ready_file_item(
    owner: &Owner,
    space: &ItemSpaceKey,
    hash: &str,
) -> (String, ItemReadVersion) {
    let made = owner
        .item_apply(ApplyItems {
            space: space.clone(),
            command_id: "seed-file".into(),
            expected_version: None,
            mutations: vec![ItemMutation::Create {
                temp_id: "file-item".into(),
                kind: ItemContentKind::File,
                types: vec!["app:file".into()],
                title: "Ready File".into(),
                properties: Default::default(),
                file: Some(ItemFile {
                    hash: hash.to_owned(),
                    size: 1024,
                    media_type: "application/octet-stream".into(),
                }),
            }],
        })
        .await
        .unwrap();
    let item_id = made.created_items["file-item"].clone();
    let version = ItemReadVersion::from(&made.state);
    let space_clone = space.clone();
    let id_clone = item_id.clone();
    let hash_clone = hash.to_owned();
    owner
        .storage_write(move |store| {
            Box::pin(async move {
                store
                    .item_set_local_file(
                        &space_clone,
                        &LocalFileState {
                            item_id: id_clone,
                            hash: hash_clone,
                            source_pairing_id: None,
                            selected: true,
                            status: LocalFileStatus::Ready,
                            verified_bytes: 1024,
                        },
                    )
                    .await
                    .map_err(crate::items::error)?;
                Ok(())
            })
        })
        .await
        .unwrap();
    (item_id, version)
}

async fn concurrent_read_lane_isolation_contract(
    url: &str,
    expected_auth_permits: u32,
    expected_item_permits: u32,
) {
    let owner = Owner::open(url).await.unwrap();
    assert!(owner.read_handle.concurrent_reads());
    assert_eq!(owner.file_auth_reads.max_permits(), expected_auth_permits);
    assert_eq!(owner.item_reads.max_permits(), expected_item_permits);

    let space = ItemSpaceKey {
        app_id: "lane-isolation".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    };
    let hash = "a".repeat(64);
    let (item_id, version) = seed_ready_file_item(&owner, &space, &hash).await;
    let initial_version = ItemReadVersion {
        epoch: version.epoch.clone(),
        change_head: 0,
    };

    // 1. Block the serialized Owner actor on a deterministic oneshot barrier.
    let (actor_entered_tx, actor_entered_rx) = oneshot::channel();
    let (actor_release_tx, actor_release_rx) = oneshot::channel();
    let blocker_owner = owner.clone();
    let actor_blocker = tokio::spawn(async move {
        blocker_owner
            .storage(move |_| {
                Box::pin(async move {
                    actor_entered_tx.send(()).unwrap();
                    actor_release_rx.await.unwrap();
                    Ok(())
                })
            })
            .await
    });
    tokio::time::timeout(WAIT, actor_entered_rx)
        .await
        .unwrap()
        .unwrap();

    // While the actor is blocked, file auth and item reads complete immediately.
    let auth = tokio::time::timeout(
        WAIT,
        owner.authorize_ready_file_hash(space.clone(), hash.clone()),
    )
    .await
    .expect("authorize_ready_file_hash blocked behind actor")
    .unwrap()
    .expect("file hash must be authorized");
    assert!(
        tokio::time::timeout(
            WAIT,
            owner.verify_file_hash_authorization(space.clone(), hash.clone(), auth.clone()),
        )
        .await
        .expect("verify_file_hash_authorization blocked behind actor")
        .unwrap()
    );
    assert!(
        tokio::time::timeout(
            WAIT,
            owner.item_has_ready_file_hash(space.clone(), hash.clone()),
        )
        .await
        .expect("item_has_ready_file_hash blocked behind actor")
        .unwrap()
    );
    let got = tokio::time::timeout(
        WAIT,
        owner.item_get(GetItem {
            space: space.clone(),
            item_id: item_id.clone(),
        }),
    )
    .await
    .expect("item_get blocked behind actor")
    .unwrap();
    assert_eq!(got.summary.id, item_id);
    let query = ItemQuery {
        scope: ItemQueryScope::All,
        predicate: ItemFilter {
            types: vec!["app:file".into()],
            properties: vec![],
        }
        .into(),
        order: vec![],
    };
    let listed = tokio::time::timeout(
        WAIT,
        owner.item_query(QueryItems {
            space: space.clone(),
            query: query.clone(),
            after: String::new(),
            limit: 16,
        }),
    )
    .await
    .expect("item_query blocked behind actor")
    .unwrap();
    assert_eq!(listed.entries.len(), 1);
    let paged = tokio::time::timeout(
        WAIT,
        owner.item_query_page(QueryItemPage {
            space: space.clone(),
            request: ItemQueryPageRequest {
                query: query.clone(),
                after: String::new(),
                limit: 16,
                paths: vec![],
            },
        }),
    )
    .await
    .expect("item_query_page blocked behind actor")
    .unwrap();
    assert_eq!(paged.total, 1);
    let summary = tokio::time::timeout(
        WAIT,
        owner.item_change_summary_page(ItemChangeSummaryPageRequest {
            space: space.clone(),
            from: initial_version.clone(),
            expected: version.clone(),
            through_change_head: None,
            include_multi: false,
            skip_property_only_commits: false,
        }),
    )
    .await
    .expect("item_change_summary_page blocked behind actor")
    .unwrap();
    assert!(summary.available);
    assert_eq!(summary.through, Some(version.clone()));

    // 2. Saturate ALL permits of `item_reads` while the actor is STILL blocked.
    //    `file_auth_reads` must STILL complete immediately!
    let barrier = Arc::new(tokio::sync::Barrier::new(
        expected_item_permits as usize + 1,
    ));
    let release_reads = Arc::new(tokio::sync::Notify::new());
    let mut read_holders = Vec::new();
    for _ in 0..expected_item_permits {
        let access = owner.item_access();
        let holder_barrier = Arc::clone(&barrier);
        let holder_release = Arc::clone(&release_reads);
        let holder_space = space.clone();
        let holder_id = item_id.clone();
        read_holders.push(tokio::spawn(async move {
            access
                .run_item_read(move |reads| {
                    Box::pin(async move {
                        let _ = reads
                            .item_get(&holder_space, &holder_id)
                            .await
                            .map_err(crate::items::error)?;
                        holder_barrier.wait().await;
                        holder_release.notified().await;
                        Ok(())
                    })
                })
                .await
        }));
    }
    tokio::time::timeout(WAIT, barrier.wait()).await.unwrap();

    // Confirm an extra item_get genuinely waits for an `item_reads` permit.
    let mut queued_get = Box::pin(owner.item_get(GetItem {
        space: space.clone(),
        item_id: item_id.clone(),
    }));
    assert!(futures::poll!(&mut queued_get).is_pending());

    // Even with actor blocked AND `item_reads` 100% saturated, `file_auth_reads` completes immediately.
    let auth_under_saturation = tokio::time::timeout(
        WAIT,
        owner.authorize_ready_file_hash(space.clone(), hash.clone()),
    )
    .await
    .expect("file_auth_reads must remain isolated from saturated item_reads")
    .unwrap()
    .unwrap();
    assert_eq!(auth_under_saturation, auth);
    assert!(
        tokio::time::timeout(
            WAIT,
            owner.verify_file_hash_authorization(space.clone(), hash.clone(), auth.clone()),
        )
        .await
        .expect("verify_file_hash_authorization must remain isolated from saturated item_reads")
        .unwrap()
    );

    release_reads.notify_waiters();
    for holder in read_holders {
        tokio::time::timeout(WAIT, holder)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
    assert_eq!(
        tokio::time::timeout(WAIT, queued_get)
            .await
            .unwrap()
            .unwrap()
            .summary
            .id,
        item_id
    );
    actor_release_tx.send(()).unwrap();
    tokio::time::timeout(WAIT, actor_blocker)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    // 3. Hold an in-flight concurrent read holding a real DB snapshot across Owner::close().
    //    close() must drain it before closing pools and reject new reads immediately.
    let (in_flight_entered_tx, in_flight_entered_rx) = oneshot::channel();
    let (in_flight_release_tx, in_flight_release_rx) = oneshot::channel();
    let inflight_owner = owner.clone();
    let inflight_space = space.clone();
    let inflight_hash = hash.clone();
    let inflight = tokio::spawn(async move {
        inflight_owner
            .run_file_auth_read(move |reads| {
                Box::pin(async move {
                    let tx = reads
                        .item_query_snapshot()
                        .await
                        .map_err(crate::items::error)?;
                    in_flight_entered_tx.send(()).unwrap();
                    in_flight_release_rx.await.unwrap();
                    tx.commit().await.map_err(|_| {
                        ConnectError::unavailable("failed to commit drained snapshot")
                    })?;
                    reads
                        .authorize_ready_file_hash(&inflight_space, &inflight_hash)
                        .await
                        .map_err(crate::items::error)
                })
            })
            .await
    });
    tokio::time::timeout(WAIT, in_flight_entered_rx)
        .await
        .unwrap()
        .unwrap();

    let closing_owner = owner.clone();
    let closing = tokio::spawn(async move { closing_owner.close().await });
    tokio::time::timeout(WAIT, owner.lifetime().cancelled())
        .await
        .unwrap();
    // New concurrent reads are rejected immediately while close is draining.
    assert_eq!(
        owner
            .authorize_ready_file_hash(space.clone(), hash.clone())
            .await
            .unwrap_err()
            .code,
        crate::ErrorCode::FailedPrecondition
    );
    assert_eq!(
        owner
            .item_get(GetItem {
                space: space.clone(),
                item_id: item_id.clone(),
            })
            .await
            .unwrap_err()
            .code,
        crate::ErrorCode::FailedPrecondition
    );
    assert_eq!(
        owner
            .item_query_page(QueryItemPage {
                space: space.clone(),
                request: ItemQueryPageRequest {
                    query,
                    after: String::new(),
                    limit: 16,
                    paths: vec![],
                },
            })
            .await
            .unwrap_err()
            .code,
        crate::ErrorCode::FailedPrecondition
    );
    assert_eq!(
        owner
            .item_change_summary_page(ItemChangeSummaryPageRequest {
                space: space.clone(),
                from: initial_version,
                expected: version,
                through_change_head: None,
                include_multi: false,
                skip_property_only_commits: false,
            })
            .await
            .unwrap_err()
            .code,
        crate::ErrorCode::FailedPrecondition
    );
    assert!(
        !closing.is_finished(),
        "close() must wait for in-flight concurrent reads to drain before closing pools"
    );

    in_flight_release_tx.send(()).unwrap();
    let drained_auth = tokio::time::timeout(WAIT, inflight)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(drained_auth, Some(auth));
    tokio::time::timeout(WAIT, closing)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    // Reopen and verify durable state is completely clean after drain + close.
    let reopened = Owner::open_existing(url).await.unwrap();
    assert_eq!(
        reopened
            .item_get(GetItem { space, item_id })
            .await
            .unwrap()
            .summary
            .title,
        "Ready File"
    );
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_file_read_lanes_isolate_auth_from_actor_and_slow_queries_and_drain_on_close() {
    let root = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", root.path().join("lanes.db").display());
    concurrent_read_lane_isolation_contract(&url, 2, 2).await;
}

#[tokio::test]
async fn unpolled_queued_read_does_not_block_close_and_active_read_drains_before_pool_close() {
    use std::task::{Context, Poll};

    let root = tempfile::tempdir().unwrap();
    let space = ItemSpaceKey {
        app_id: "lane-shutdown".into(),
        workspace_id: "ws-shutdown".into(),
    };
    let hash = "c".repeat(64);

    // Phase 1 (P1-2): a queued read polled once and retained without repolling
    // (even after permits are released into the semaphore queue) must never
    // block Owner::close(), and must fail closed when polled afterward.
    {
        let url = format!("sqlite:{}", root.path().join("stalled-waiter.db").display());
        let owner = Owner::open(&url).await.unwrap();
        let (_item_id, _version) = seed_ready_file_item(&owner, &space, &hash).await;

        let g1 = owner
            .file_auth_reads
            .acquire(&owner.stop, &owner.stats.closed)
            .await
            .unwrap();
        let g2 = owner
            .file_auth_reads
            .acquire(&owner.stop, &owner.stats.closed)
            .await
            .unwrap();

        let mut stalled = Box::pin(owner.authorize_ready_file_hash(space.clone(), hash.clone()));
        let waker = futures::task::noop_waker_ref();
        let mut cx = Context::from_waker(waker);
        assert!(
            matches!(stalled.as_mut().poll(&mut cx), Poll::Pending),
            "third auth read must wait while both lane permits are held"
        );

        // Release both permits so Tokio hands one to `stalled` in its FIFO queue
        // without repolling `stalled`. Shutdown must still complete immediately.
        drop(g1);
        drop(g2);

        tokio::time::timeout(WAIT, owner.close())
            .await
            .unwrap()
            .unwrap();

        let err = stalled.await.unwrap_err();
        assert_eq!(err.code, crate::ErrorCode::FailedPrecondition);
    }

    // Phase 2 (P1-1): even when Owner::close() cancels `stop` and is dropped
    // mid-flight so the actor immediately exits its loop, the actor must drain
    // every admitted concurrent read strictly before calling store.close().
    {
        let url = format!("sqlite:{}", root.path().join("actor-drain.db").display());
        let owner = Owner::open(&url).await.unwrap();
        let (_item_id, _version) = seed_ready_file_item(&owner, &space, &hash).await;
        let expected_auth = owner
            .authorize_ready_file_hash(space.clone(), hash.clone())
            .await
            .unwrap()
            .unwrap();

        let (entered_tx, entered_rx) = oneshot::channel::<()>();
        let (proceed_tx, proceed_rx) = oneshot::channel::<()>();
        let owner_read = owner.clone();
        let space_read = space.clone();
        let hash_read = hash.clone();
        let active_read = tokio::spawn(async move {
            owner_read
                .run_file_auth_read(move |handle| {
                    Box::pin(async move {
                        let _ = entered_tx.send(());
                        let _ = proceed_rx.await;
                        // Execute a real read AFTER stop.cancel() has woken the actor
                        // to exit; this fails if store.close() closed the pool early.
                        handle
                            .authorize_ready_file_hash(&space_read, &hash_read)
                            .await
                            .map_err(crate::items::error)
                    })
                })
                .await
        });

        tokio::time::timeout(WAIT, entered_rx)
            .await
            .unwrap()
            .unwrap();

        // Start close(), drive it until stop.cancel() fires, then DROP the close future
        // mid-flight so ONLY the actor's own drain protects store.close().
        {
            let mut close_fut = Box::pin(owner.close());
            tokio::select! {
                _ = &mut close_fut => panic!("close() finished while an admitted read was active"),
                _ = owner.stop.cancelled() => {}
            }
            drop(close_fut);
        }

        // Yield so the actor observes cancellation, exits its loop, and blocks
        // on its own ReadLane::drain() ahead of store.close().
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        assert!(
            owner.done.completed().is_none(),
            "actor must not finish store.close() while an admitted read is active"
        );

        proceed_tx.send(()).unwrap();
        let observed = tokio::time::timeout(WAIT, active_read)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(observed, Some(expected_auth));

        tokio::time::timeout(WAIT, owner.done.wait())
            .await
            .unwrap()
            .unwrap();
    }
}

#[tokio::test]
async fn sqlite_memory_uses_actor_fallback_without_pool_timeout() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    assert!(!owner.read_handle.concurrent_reads());
    assert_eq!(owner.file_auth_reads.max_permits(), 0);
    assert_eq!(owner.item_reads.max_permits(), 0);
    let space = ItemSpaceKey {
        app_id: "mem-fallback".into(),
        workspace_id: "ws".into(),
    };
    let hash = "b".repeat(64);
    let (item_id, version) = seed_ready_file_item(&owner, &space, &hash).await;
    let auth = owner
        .authorize_ready_file_hash(space.clone(), hash.clone())
        .await
        .unwrap()
        .unwrap();
    assert!(
        owner
            .verify_file_hash_authorization(space.clone(), hash, auth)
            .await
            .unwrap()
    );
    assert_eq!(
        owner
            .item_get(GetItem {
                space: space.clone(),
                item_id
            })
            .await
            .unwrap()
            .summary
            .title,
        "Ready File"
    );
    let summary = owner
        .item_change_summary_page(ItemChangeSummaryPageRequest {
            space,
            from: version.clone(),
            expected: version,
            through_change_head: None,
            include_multi: false,
            skip_property_only_commits: false,
        })
        .await
        .unwrap();
    assert!(summary.available);
    owner.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_read_lanes_isolate_auth_from_actor_and_slow_queries_and_drain_on_close() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    Owner::migrate(&url).await.unwrap();
    concurrent_read_lane_isolation_contract(&url, 6, 4).await;
}
