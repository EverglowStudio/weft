use super::*;

async fn create(
    store: &Store,
    space: &ItemSpaceKey,
    command: &str,
    count: usize,
) -> Vec<ItemBodyKey> {
    let result = store
        .item_mutate(
            space,
            command,
            None,
            &(0..count)
                .map(|i| ItemMutation::Create {
                    temp_id: i.to_string(),
                    kind: if i % 2 == 0 {
                        ItemContentKind::Structured
                    } else {
                        ItemContentKind::Text
                    },
                    types: vec![],
                    title: i.to_string(),
                    properties: Default::default(),
                    file: None,
                })
                .collect::<Vec<_>>(),
        )
        .await
        .unwrap();
    (0..count)
        .map(|i| ItemBodyKey {
            space: space.clone(),
            item_id: result.created_items[&i.to_string()].clone(),
        })
        .collect()
}
fn space() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "platform".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    }
}

#[tokio::test]
async fn committed_heads_coalesce_page_reset_and_reopen_without_projection_or_loro() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("heads.db").display());
    let store = Store::open(&url).await.unwrap();
    let space = space();
    let keys = create(&store, &space, "seed", 140).await;
    let mut first = store.item_body_changes(&space, None, 128).await.unwrap();
    assert_eq!(first.entries.len(), 128);
    assert!(first.has_more);
    assert!(!first.reset);
    let remaining = store
        .item_body_changes(&space, Some(&first.through), 128)
        .await
        .unwrap();
    assert_eq!(remaining.entries.len(), 12);
    assert!(!remaining.has_more);
    let ids = [
        keys[1].item_id.clone(),
        uuid::Uuid::now_v7().to_string(),
        keys[0].item_id.clone(),
    ];
    let states = store.item_body_states(&space, &ids).await.unwrap();
    assert_eq!(
        states.entries[1].availability,
        ItemBodyAvailability::NotLoaded
    );
    assert!(
        store
            .item_body_states(&space, &[ids[0].clone(), ids[0].clone()])
            .await
            .is_err()
    );
    let initial = store.item_body_state(&keys[0]).await.unwrap();
    let mutations = [ItemBodyMutation::MapSet {
        path: vec![],
        key: "entry".into(),
        value: ItemBodyValue::Text("消息🦀".into()),
    }];
    for i in 0..4 {
        store
            .item_body_mutate(&keys[0], &format!("edit-{i}"), None, &mutations)
            .await
            .unwrap();
    }
    let changed = store
        .item_body_changes(&space, Some(&remaining.through), 128)
        .await
        .unwrap();
    assert_eq!(changed.entries.len(), 1);
    assert_eq!(changed.entries[0].head, initial.head + 4);
    // Replayed command/selection and aborted mutations do not manufacture changes.
    store
        .item_body_mutate(&keys[0], "edit-3", None, &mutations)
        .await
        .unwrap();
    store.item_body_select(&keys[0], true).await.unwrap();
    assert!(
        store
            .item_body_mutate(&keys[0], "edit-3", None, &[])
            .await
            .is_err()
    );
    assert!(
        store
            .item_body_changes(&space, Some(&changed.through), 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    store.item_body_select(&keys[1], true).await.unwrap();
    let selection = store
        .item_body_changes(&space, Some(&changed.through), 1)
        .await
        .unwrap();
    assert_eq!(selection.entries[0].key, keys[1]);
    // Advance an already paged body beyond the reader's position: it is seen again.
    store
        .item_body_mutate(&keys[0], "move-forward", None, &mutations)
        .await
        .unwrap();
    let mut seen = Vec::new();
    while first.has_more {
        first = store
            .item_body_changes(&space, Some(&first.through), 1)
            .await
            .unwrap();
        seen.extend(first.entries.iter().map(|s| s.key.clone()));
    }
    assert!(seen.contains(&keys[0]));
    let saved = first.through;
    store.close().await.unwrap();
    let store = Store::open(&url).await.unwrap();
    let steady = store
        .item_body_changes(&space, Some(&saved), 128)
        .await
        .unwrap();
    assert!(!steady.reset);
    assert!(steady.entries.is_empty());
    let wrong = ItemBodyChangeCursor {
        epoch: "replaced".into(),
        position: saved.position,
    };
    let reset = store
        .item_body_changes(&space, Some(&wrong), 1)
        .await
        .unwrap();
    assert!(reset.reset && reset.has_more);
    assert_eq!(reset.entries.len(), 1);
    let ahead = ItemBodyChangeCursor {
        position: saved.position + 1,
        ..saved.clone()
    };
    assert!(
        store
            .item_body_changes(&space, Some(&ahead), 1)
            .await
            .unwrap()
            .reset
    );
    assert!(store.item_body_changes(&space, None, 129).await.is_err());
    // Poison large payload columns: header queries still work, do not restore a
    // candidate, and never deserialize the structured projection/checkpoint.
    store.body_cache_guard().invalidate(&keys[0]);
    let metrics = store.body_cache_guard().metrics();
    let mut row: body_state::ActiveModel = body_state::Entity::find_by_id(pk(&keys[0]))
        .one(&store.connection)
        .await
        .unwrap()
        .unwrap()
        .into();
    row.structured = Set(Some("not-json".repeat(1024 * 1024)));
    row.checkpoint = Set(vec![255; 1024 * 1024]);
    row.update(&store.connection).await.unwrap();
    assert_eq!(
        store.item_body_state(&keys[0]).await.unwrap().availability,
        ItemBodyAvailability::Ready
    );
    store.item_body_states(&space, &ids).await.unwrap();
    store.item_body_changes(&space, None, 128).await.unwrap();
    assert_eq!(store.body_cache_guard().metrics(), metrics);
    assert!(store.item_body_get(&keys[0]).await.is_err());
    store.close().await.unwrap();
}

#[tokio::test]
async fn rollback_does_not_publish_and_latest_position_is_atomic_with_raw_and_receipt() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let space = space();
    let keys = create(&store, &space, "seed", 2).await;
    let before = store.item_body_changes(&space, None, 128).await.unwrap();
    let snapshot = store.item_body_get(&keys[1]).await.unwrap();
    let tx = persistence::begin_transaction(&store).await.unwrap();
    let mut row = lock_body(&tx, &keys[1], false).await.unwrap().unwrap();
    row.selected = true;
    save(&tx, &row).await.unwrap();
    discovery::publish(&tx, &space, &[&keys[1].item_id])
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(store.item_body_get(&keys[1]).await.unwrap(), snapshot);
    let after = store
        .item_body_changes(&space, Some(&before.through), 128)
        .await
        .unwrap();
    assert_eq!(after.through, before.through);
    assert!(after.entries.is_empty());
    let result = store
        .item_body_edit(&keys[1], "real", None, "hello 多字节")
        .await
        .unwrap();
    let page = store
        .item_body_changes(&space, Some(&after.through), 128)
        .await
        .unwrap();
    assert_eq!(page.entries, vec![result.snapshot.state]);
    assert!(result.receipt.durable);
    store.close().await.unwrap();
}

#[cfg(feature = "postgres")]
async fn staged_edit(store: &Store, key: &ItemBodyKey, text: &str) -> DatabaseTransaction {
    let tx = persistence::begin_transaction(store).await.unwrap();
    lock_item(&tx, key).await.unwrap();
    let mut row = lock_body(&tx, key, false).await.unwrap().unwrap();
    let journal = Journal::load(&tx, &row).await.unwrap();
    let doc = store
        .body_candidate(&tx, &row, &journal, false)
        .await
        .unwrap();
    doc.set_peer_id(row.peer_id.parse().unwrap()).unwrap();
    let before = doc.oplog_vv();
    BodyCommand::Text(text).apply(&doc, key).unwrap();
    doc.commit();
    append_command(
        &tx,
        &mut row,
        &doc,
        &before,
        &journal,
        text,
        &command_digest(key, text, None, text),
    )
    .await
    .unwrap();
    finalize(&tx, &mut row, &doc, false).await.unwrap();
    tx
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_publication_clock_follows_commits_without_locking_loro_preparation() {
    use std::time::Duration;
    let url = std::env::var("WEFT_TEST_DATABASE_URL").unwrap();
    Store::migrate(&url).await.unwrap();
    let a = Store::open(&url).await.unwrap();
    let b = Store::open(&url).await.unwrap();
    let space = space();
    let keys = create(&a, &space, "seed", 4).await;
    let baseline = a
        .item_body_changes(&space, None, 128)
        .await
        .unwrap()
        .through;
    let slow = staged_edit(&a, &keys[1], "slow").await;
    // A started first and retains its Item/body lock. B commits while A has not
    // entered publication; a SQL sequence allocated at transaction start fails here.
    tokio::time::timeout(
        Duration::from_secs(5),
        b.item_body_edit(&keys[3], "fast", None, "fast"),
    )
    .await
    .unwrap()
    .unwrap();
    let fast = b
        .item_body_changes(&space, Some(&baseline), 128)
        .await
        .unwrap();
    assert_eq!(fast.entries.len(), 1);
    assert_eq!(fast.entries[0].key, keys[3]);
    discovery::publish(&slow, &space, &[&keys[1].item_id])
        .await
        .unwrap();
    slow.commit().await.unwrap();
    let late = b
        .item_body_changes(&space, Some(&fast.through), 128)
        .await
        .unwrap();
    assert_eq!(late.entries.len(), 1);
    assert_eq!(late.entries[0].key, keys[1]);
    let held = staged_edit(&a, &keys[1], "held").await;
    discovery::publish(&held, &space, &[&keys[1].item_id])
        .await
        .unwrap();
    {
        let next = b.item_body_edit(&keys[3], "next", None, "next");
        tokio::pin!(next);
        assert!(
            tokio::time::timeout(Duration::from_millis(150), &mut next)
                .await
                .is_err()
        );
        let invisible = b
            .item_body_changes(&space, Some(&late.through), 128)
            .await
            .unwrap();
        assert!(invisible.entries.is_empty());
        assert_eq!(invisible.through, late.through);
        held.commit().await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), &mut next)
            .await
            .unwrap()
            .unwrap();
        let first = a
            .item_body_changes(&space, Some(&late.through), 1)
            .await
            .unwrap();
        assert_eq!(first.entries[0].key, keys[1]);
        assert!(first.has_more);
        let second = a
            .item_body_changes(&space, Some(&first.through), 1)
            .await
            .unwrap();
        assert_eq!(second.entries[0].key, keys[3]);
        assert!(!second.has_more);
    }
    a.close().await.unwrap();
    b.close().await.unwrap();
}

#[tokio::test]
async fn empty_index_epoch_survives_reopen_and_detects_replacement_before_next_poll() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("empty.db").display());
    let store = Store::open(&url).await.unwrap();
    let space = space();
    let empty = store.item_body_changes(&space, None, 128).await.unwrap();
    assert!(!empty.through.epoch.is_empty());
    assert_eq!(empty.through.position, 0);
    assert!(empty.entries.is_empty());
    store.close().await.unwrap();
    let store = Store::open(&url).await.unwrap();
    let reopened = store
        .item_body_changes(&space, Some(&empty.through), 128)
        .await
        .unwrap();
    assert_eq!(reopened.through, empty.through);
    assert!(!reopened.reset);
    // A write creates the clock, but the reader has not polled that new epoch.
    create(&store, &space, "unobserved-write", 1).await;
    let replacement = Store::open("sqlite::memory:").await.unwrap();
    let replaced = replacement
        .item_body_changes(&space, Some(&empty.through), 128)
        .await
        .unwrap();
    assert!(replaced.reset);
    assert!(replaced.entries.is_empty());
    assert_eq!(replaced.through.position, 0);
    assert_ne!(replaced.through.epoch, empty.through.epoch);
    let written = store
        .item_body_changes(&space, Some(&empty.through), 128)
        .await
        .unwrap();
    assert!(written.reset);
    assert_eq!(written.entries.len(), 1);
    let other = ItemSpaceKey {
        workspace_id: "another-empty-space".into(),
        ..space.clone()
    };
    let scoped = replacement
        .item_body_changes(&other, Some(&replaced.through), 128)
        .await
        .unwrap();
    assert!(scoped.reset);
    replacement.close().await.unwrap();
    store.close().await.unwrap();
}

#[test]
fn discovery_selects_only_small_prefix_columns_before_sqlite_overflow_payloads() {
    use sea_orm::{QueryTrait, Schema, sea_query::SqliteQueryBuilder};
    let query = super::queries::body_headers().build(DbBackend::Sqlite).sql;
    let ddl = Schema::new(DbBackend::Sqlite)
        .create_table_from_entity(body_state::Entity)
        .to_string(SqliteQueryBuilder);
    let first_payload = ddl.find("\"text\"").unwrap();
    for column in [
        "app_id",
        "workspace_id",
        "item_id",
        "schema_version",
        "peer_id",
        "head",
        "applied_version",
        "pending",
        "selected",
        "initialized",
        "change_position",
    ] {
        let quoted = format!("\"{column}\"");
        assert!(query.contains(&quoted), "missing head column: {column}");
        assert!(
            ddl.find(&quoted).unwrap() < first_payload,
            "head must precede payload: {column}"
        );
    }
    // This protects the SQLite physical-I/O boundary in addition to the poisoned
    // projection test: even a trailing 32-byte digest requires locating its data.
    for column in [
        "text",
        "structured",
        "checkpoint",
        "checkpoint_hash",
        "checkpoint_head",
        "raw_bytes",
        "operations",
        "peers",
        "receipt_count",
    ] {
        assert!(
            !query.contains(&format!("\"{column}\"")),
            "unexpected head read: {column}"
        );
    }
}
