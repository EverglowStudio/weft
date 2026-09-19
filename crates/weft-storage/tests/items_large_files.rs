#![cfg(not(target_arch = "wasm32"))]

use weft_storage::{Store, items::*};

fn key() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: "large-descriptors".into(),
    }
}

fn create(size: u64) -> ItemMutation {
    ItemMutation::Create {
        temp_id: size.to_string(),
        kind: ItemKind::File,
        title: "metadata only".into(),
        properties: Default::default(),
        body: None,
        file: Some(ItemFile {
            hash: "a".repeat(64),
            size,
            media_type: "application/octet-stream".into(),
        }),
    }
}

#[tokio::test]
async fn large_descriptors_survive_sql_crdt_sync_rebuild_and_reopen_without_local_ready() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("items.db").display()
    );
    let source = Store::open(&url).await.unwrap();
    let target = Store::open("sqlite::memory:").await.unwrap();
    let key = key();
    let sizes = [
        32 * 1024 * 1024 + 7,
        9_007_199_254_741_009,
        MAX_ITEM_FILE_BYTES,
    ];
    let result = source
        .item_mutate(&key, "large", None, &sizes.map(create))
        .await
        .unwrap();
    let page = source.item_page(&key, 0, 64).await.unwrap();
    assert_eq!(page.entries.len(), 1);
    let batches: Vec<_> = page
        .entries
        .into_iter()
        .map(|entry| ItemImport {
            batch_id: entry.batch_id,
            bytes: entry.bytes,
        })
        .collect();
    let applied = target.item_import_many(&key, &batches).await.unwrap();
    assert!(
        applied
            .receipts
            .iter()
            .all(|receipt| receipt.durable && receipt.applied)
    );
    source.close().await.unwrap();
    let source = Store::open(&url).await.unwrap();
    for store in [&source, &target] {
        store.item_rebuild(&key).await.unwrap();
        for size in sizes {
            let id = &result.created_items[&size.to_string()];
            let item = store.item_get(&key, id).await.unwrap().unwrap();
            assert_eq!(item.summary.file.unwrap().size, size);
            assert_eq!(store.item_local_file(&key, id).await.unwrap(), None);
        }
    }
    let id = &result.created_items[&MAX_ITEM_FILE_BYTES.to_string()];
    source
        .item_set_file_choice(&key, id, Some("metadata-source"), true)
        .await
        .unwrap();
    // A synthetic trusted fact exercises SQL integer encoding, not physical file capacity.
    let fact = LocalFileFact {
        hash: "a".repeat(64),
        size: MAX_ITEM_FILE_BYTES,
        status: LocalFileStatus::Downloading,
        verified_bytes: MAX_ITEM_FILE_BYTES - 1,
    };
    let (state, changed) = source
        .item_record_file_fact(&key, id, &fact, false)
        .await
        .unwrap();
    assert!(changed);
    assert_eq!(state.unwrap().verified_bytes, MAX_ITEM_FILE_BYTES - 1);
    let mut invalid = fact;
    invalid.size += 1;
    assert_eq!(
        source
            .item_record_file_fact(&key, id, &invalid, false)
            .await,
        Err(ItemError::InvalidMutation)
    );
    source.close().await.unwrap();
    target.close().await.unwrap();
}

#[tokio::test]
async fn unrepresentable_file_size_rejects_the_whole_command() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = key();
    let initial = store.item_state(&key).await.unwrap();
    for size in [MAX_ITEM_FILE_BYTES + 1, u64::MAX] {
        assert_eq!(
            store
                .item_mutate(
                    &key,
                    &size.to_string(),
                    None,
                    &[create(9 * 1024 * 1024), create(size)]
                )
                .await,
            Err(ItemError::Capacity)
        );
        assert_eq!(store.item_state(&key).await.unwrap(), initial);
    }
    store.close().await.unwrap();
}
