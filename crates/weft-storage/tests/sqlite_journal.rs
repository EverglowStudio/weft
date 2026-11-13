#![cfg(not(target_arch = "wasm32"))]

use sqlx::{
    Connection, SqliteConnection,
    sqlite::{SqliteConnectOptions, SqliteJournalMode},
};
use weft_storage::{
    Store,
    items::{
        DIRECTORY_RELATION, DIRECTORY_TYPE, ItemContentKind, ItemMutation, ItemOrderTarget,
        ItemRef, ItemSpaceKey,
    },
    sea_orm::{SqliteTransactionMode, TransactionOptions, TransactionTrait},
};

async fn journal_mode(store: &Store) -> String {
    sqlx::query_scalar("PRAGMA journal_mode")
        .fetch_one(store.connection().get_sqlite_connection_pool())
        .await
        .unwrap()
}

fn directory(name: &str) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.into(),
        kind: ItemContentKind::Metadata,
        types: vec![DIRECTORY_TYPE.into()],
        title: name.into(),
        properties: Default::default(),
        file: None,
    }
}

#[tokio::test]
async fn new_file_defaults_to_wal_and_memory_keeps_independent_identities() {
    let temporary = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", temporary.path().join("new.db").display());
    let file = Store::open(&url).await.unwrap();
    assert_eq!(journal_mode(&file).await, "wal");
    file.close().await.unwrap();

    let first = Store::open("sqlite::memory:").await.unwrap();
    let second = Store::open("sqlite::memory:").await.unwrap();
    let first_id = first.identity().await.unwrap();
    let second_id = second.identity().await.unwrap();
    assert_ne!(first_id, second_id);
    assert_eq!(journal_mode(&first).await, "memory");
    assert_eq!(journal_mode(&second).await, "memory");
    assert_eq!(first.identity().await.unwrap(), first_id);
    first.close().await.unwrap();
    assert_eq!(second.identity().await.unwrap(), second_id);
    second.close().await.unwrap();
}

#[tokio::test]
async fn existing_delete_file_allows_directory_commit_with_live_read_snapshot() {
    let temporary = tempfile::tempdir().unwrap();
    let path = temporary.path().join("existing.db");
    let url = format!("sqlite:{}", path.display());
    let key = ItemSpaceKey {
        app_id: "sqlite-journal".into(),
        workspace_id: "reader-writer".into(),
    };
    let seed = Store::open(&url).await.unwrap();
    let identity = seed.identity().await.unwrap();
    let initial = seed
        .item_mutate(&key, "seed", None, &[directory("root")])
        .await
        .unwrap();
    let root = &initial.created_items["root"];
    seed.close().await.unwrap();

    // Reset only this closed, valid synthetic database through SQLx's options.
    let options = SqliteConnectOptions::new()
        .filename(&path)
        .create_if_missing(false)
        .journal_mode(SqliteJournalMode::Delete);
    let mut fixture = SqliteConnection::connect_with(&options).await.unwrap();
    let mode: String = sqlx::query_scalar("PRAGMA journal_mode")
        .fetch_one(&mut fixture)
        .await
        .unwrap();
    assert_eq!(mode, "delete");
    fixture.close().await.unwrap();

    let reader = Store::open_existing(&url).await.unwrap();
    let writer = Store::open_existing(&url).await.unwrap();
    assert_eq!(reader.identity().await.unwrap(), identity);
    assert_eq!(writer.identity().await.unwrap(), identity);
    for store in [&reader, &writer] {
        assert_eq!(
            store
                .connection()
                .get_sqlite_connection_pool()
                .options()
                .get_max_connections(),
            1
        );
    }

    // item_query_snapshot (used by source_path_queries) is private. Match its
    // SQLite deferred transaction, with an actual SELECT to establish the read
    // snapshot. This tests storage locking, not a particular Catalog writer.
    let snapshot = reader
        .connection()
        .begin_with_options(TransactionOptions {
            sqlite_transaction_mode: Some(SqliteTransactionMode::Deferred),
            ..Default::default()
        })
        .await
        .unwrap();
    let before = Store::item_state_in_transaction(&snapshot, &key)
        .await
        .unwrap();
    assert_eq!(before, initial.state);

    // Keep the reader open until the independent Store's real commit returns.
    // With the former DELETE default this commit fails with SQLITE_BUSY.
    let committed = writer
        .item_mutate(
            &key,
            "add-child",
            None,
            &[
                directory("child"),
                ItemMutation::Link {
                    temp_id: "entry".into(),
                    parent: ItemRef::Id(root.clone()),
                    child: ItemRef::Temp("child".into()),
                    relation: DIRECTORY_RELATION.into(),
                    types: vec![],
                    name: "child".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .expect("directory commit must succeed while the independent reader retains its snapshot");
    assert!(committed.receipt.durable && committed.receipt.applied);
    assert_eq!(committed.state.item_count, 2);
    assert_eq!(committed.state.edge_count, 1);
    assert_ne!(committed.state, before);
    assert_eq!(
        Store::item_state_in_transaction(&snapshot, &key)
            .await
            .unwrap(),
        before
    );
    snapshot.commit().await.unwrap();

    assert_eq!(reader.item_state(&key).await.unwrap(), committed.state);
    let children = reader
        .item_children(&key, Some(root), "", 16)
        .await
        .unwrap();
    assert_eq!(children.entries.len(), 1);
    assert!(!children.has_more);
    assert_eq!(
        children.entries[0].item.id,
        committed.created_items["child"]
    );
    assert_eq!(children.entries[0].item.title, "child");
    assert_eq!(
        children.entries[0].edge.as_ref().unwrap().id,
        committed.created_edges["entry"]
    );
    assert_eq!(journal_mode(&reader).await, "wal");
    assert_eq!(journal_mode(&writer).await, "wal");
    reader.close().await.unwrap();
    writer.close().await.unwrap();

    let reopened = Store::open_existing(&url).await.unwrap();
    assert_eq!(journal_mode(&reopened).await, "wal");
    assert_eq!(reopened.identity().await.unwrap(), identity);
    assert_eq!(reopened.item_state(&key).await.unwrap(), committed.state);
    assert_eq!(
        reopened
            .item_children(&key, Some(root), "", 16)
            .await
            .unwrap(),
        children
    );
    reopened.close().await.unwrap();
}
