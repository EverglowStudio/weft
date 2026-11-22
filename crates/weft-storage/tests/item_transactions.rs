#![cfg(not(target_arch = "wasm32"))]
use weft_storage::{
    Store,
    items::*,
    sea_orm::{SqliteTransactionMode, TransactionOptions, TransactionTrait},
};
fn key() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "p10-transaction".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    }
}
fn create() -> ItemMutation {
    ItemMutation::Create {
        temp_id: "file".into(),
        kind: ItemContentKind::File,
        types: vec![],
        title: "durable".into(),
        properties: Default::default(),
        file: Some(ItemFile {
            hash: "b".repeat(64),
            size: 17,
            media_type: "application/octet-stream".into(),
        }),
    }
}
#[tokio::test]
async fn caller_transaction_rolls_back_body_receipts_facts_and_cache_then_retries() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("outer.db").display()
    );
    let store = Store::open(&url).await.unwrap();
    let other = Store::open(&url).await.unwrap();
    let key = key();
    let seed = store
        .item_mutate(
            &key,
            "seed",
            None,
            &[ItemMutation::Create {
                temp_id: "p".into(),
                kind: ItemContentKind::Metadata,
                types: vec![DIRECTORY_TYPE.into()],
                title: "parent".into(),
                properties: Default::default(),
                file: None,
            }],
        )
        .await
        .unwrap();
    let parent = seed.created_items["p"].clone();
    let mutations = [
        create(),
        ItemMutation::Link {
            relation: DIRECTORY_RELATION.into(),
            types: vec![],
            temp_id: "entry".into(),
            parent: ItemRef::Id(parent.clone()),
            child: ItemRef::Temp("file".into()),
            name: "file.bin".into(),
            properties: Default::default(),
            order: ItemOrderTarget::End,
        },
        ItemMutation::Create {
            temp_id: "body".into(),
            kind: ItemContentKind::Structured,
            types: vec![],
            title: "message".into(),
            properties: Default::default(),
            file: None,
        },
    ];
    let before = store.item_cache_stats();
    let tx = store
        .connection()
        .begin_with_options(TransactionOptions {
            sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
            ..Default::default()
        })
        .await
        .unwrap();
    let prepared = store
        .item_mutate_in_transaction(&tx, &key, "publish", None, &mutations)
        .await
        .unwrap();
    let file = &prepared.created_items["file"];
    let body = &prepared.created_items["body"];
    let fact = LocalFileFact {
        hash: "b".repeat(64),
        size: 17,
        status: LocalFileStatus::Ready,
        verified_bytes: 17,
    };
    assert!(
        store
            .item_record_file_fact_in_transaction(&tx, &key, file, &fact, true)
            .await
            .unwrap()
            .1
    );
    assert_eq!(store.item_cache_stats().resident_docs, before.resident_docs);
    assert!(other.item_get(&key, file).await.unwrap().is_none());
    tx.rollback().await.unwrap();
    assert_eq!(store.item_state(&key).await.unwrap(), seed.state);
    assert_eq!(
        store
            .item_body_state(&ItemBodyKey {
                space: key.clone(),
                item_id: body.clone()
            })
            .await
            .unwrap()
            .availability,
        ItemBodyAvailability::NotLoaded
    );
    assert!(store.item_local_file(&key, file).await.unwrap().is_none());
    let tx = store
        .connection()
        .begin_with_options(TransactionOptions {
            sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
            ..Default::default()
        })
        .await
        .unwrap();
    let committed = store
        .item_mutate_in_transaction(&tx, &key, "publish", None, &mutations)
        .await
        .unwrap();
    store
        .item_record_file_fact_in_transaction(
            &tx,
            &key,
            &committed.created_items["file"],
            &fact,
            true,
        )
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let retry = store
        .item_mutate(&key, "publish", None, &mutations)
        .await
        .unwrap();
    assert!(retry.receipt.duplicate);
    assert_eq!(retry.created_items, committed.created_items);
    assert_eq!(retry.created_edges, committed.created_edges);
    // This warm Store must read the committed revision before using its earlier cached shard.
    let edit = store
        .item_mutate(
            &key,
            "next",
            None,
            &[ItemMutation::SetTitle {
                item: ItemRef::Id(parent),
                title: "next".into(),
            }],
        )
        .await
        .unwrap();
    assert_eq!(edit.state.item_count, 3);
    assert_eq!(edit.state.edge_count, 1);
    assert_eq!(
        other
            .item_local_file(&key, &retry.created_items["file"])
            .await
            .unwrap()
            .unwrap()
            .status,
        LocalFileStatus::Ready
    );
    assert_eq!(
        store
            .item_body_get(&ItemBodyKey {
                space: key.clone(),
                item_id: retry.created_items["body"].clone()
            })
            .await
            .unwrap()
            .structured,
        Some(ItemBodyValue::Map(Default::default()))
    );
    store.close().await.unwrap();
    other.close().await.unwrap();
}
#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_independent_pools_serialize_logical_writer_dedupe_and_rollback() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").unwrap();
    Store::migrate(&url).await.unwrap();
    let a = Store::open(&url).await.unwrap();
    let b = Store::open(&url).await.unwrap();
    let key = key();
    let command = [create()];
    let (left, right) = tokio::join!(
        a.item_mutate(&key, "same", None, &command),
        b.item_mutate(&key, "same", None, &command)
    );
    let left = left.unwrap();
    let right = right.unwrap();
    assert_eq!(left.created_items, right.created_items);
    assert_ne!(left.receipt.duplicate, right.receipt.duplicate);
    assert_eq!(a.item_state(&key).await.unwrap().head, 1);
    let tx = a
        .connection()
        .begin_with_options(TransactionOptions {
            isolation_level: Some(weft_storage::sea_orm::IsolationLevel::ReadCommitted),
            ..Default::default()
        })
        .await
        .unwrap();
    a.item_mutate_in_transaction(&tx, &key, "rolled-back", None, &command)
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(b.item_state(&key).await.unwrap().item_count, 1);
    let second = b
        .item_mutate(&key, "rolled-back", None, &command)
        .await
        .unwrap();
    assert_eq!(second.state.item_count, 2);
    assert_eq!(second.state.applied_version[0].counter, 2);
    a.close().await.unwrap();
    b.close().await.unwrap();
}
