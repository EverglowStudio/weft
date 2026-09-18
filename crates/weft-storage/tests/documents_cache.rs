#![cfg(not(target_arch = "wasm32"))]

#[cfg(feature = "postgres")]
use weft_storage::documents::DocumentError;
use weft_storage::{Store, documents::DocumentKey};

fn key() -> DocumentKey {
    DocumentKey {
        app_id: "aster".into(),
        workspace_id: "document-cache".into(),
        document_id: uuid::Uuid::new_v4().to_string(),
    }
}

async fn external_writer_contract(a: &Store, b: &Store, key: &DocumentKey) {
    let first = a.doc_edit(key, "seed", &[], "seed", "title").await.unwrap();
    let raw = a
        .doc_page(key, 0, 64)
        .await
        .unwrap()
        .entries
        .remove(0)
        .bytes;
    let alias = b.doc_import(key, "same-ops-new-id", &raw).await.unwrap();
    assert_eq!(
        alias.snapshot.applied_version,
        first.snapshot.applied_version
    );
    assert_eq!(alias.snapshot.head, first.snapshot.head + 1);
    // Equal VV does not imply an equal durable journal or capacity accounting.
    let edited = a
        .doc_edit(
            key,
            "a",
            &alias.snapshot.applied_version,
            "edited by a",
            "title",
        )
        .await
        .unwrap();
    assert_eq!(edited.snapshot.head, alias.snapshot.head + 1);
    let external = b
        .doc_edit(
            key,
            "b",
            &edited.snapshot.applied_version,
            "edited by b",
            "title",
        )
        .await
        .unwrap();
    // Neither Store listens for notifications. A row-lock-protected durable
    // version check must invalidate the other Store's already populated cache.
    let after = a
        .doc_edit(
            key,
            "after-b",
            &external.snapshot.applied_version,
            "after b",
            "title",
        )
        .await
        .unwrap();
    assert_eq!(after.snapshot.head, 5);
    assert_eq!(after.snapshot.peer_id, first.snapshot.peer_id);
    assert_eq!(b.doc_rebuild(key).await.unwrap(), after.snapshot);
    let duplicate = a.doc_edit(key, "seed", &[], "seed", "title").await.unwrap();
    assert!(duplicate.duplicate && duplicate.applied && duplicate.durable);
    assert_eq!(duplicate.batch_id, first.batch_id);
    assert_eq!(duplicate.snapshot, after.snapshot);
}

#[tokio::test]
async fn sqlite_document_cache_revalidates_external_store_without_notifications() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", directory.path().join("external.db").display());
    let a = Store::open(&url).await.unwrap();
    let b = Store::open(&url).await.unwrap();
    external_writer_contract(&a, &b, &key()).await;
    a.close().await.unwrap();
    b.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_document_cache_revalidates_shared_row_and_concurrent_writers() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    Store::migrate(&url).await.unwrap();
    let a = Store::open(&url).await.unwrap();
    let b = Store::open(&url).await.unwrap();
    let k = key();
    external_writer_contract(&a, &b, &k).await;
    let before = a.doc_snapshot(&k).await.unwrap();
    let (one, two) = tokio::join!(
        a.doc_edit(
            &k,
            "concurrent-a",
            &before.applied_version,
            "winner a",
            "title"
        ),
        b.doc_edit(
            &k,
            "concurrent-b",
            &before.applied_version,
            "winner b",
            "title"
        ),
    );
    assert!(matches!(
        (&one, &two),
        (Ok(_), Err(DocumentError::StaleVersion)) | (Err(DocumentError::StaleVersion), Ok(_))
    ));
    let winner = one.ok().or(two.ok()).unwrap();
    assert_eq!(winner.snapshot.head, before.head + 1);
    let (one, two) = tokio::join!(
        a.doc_edit(
            &k,
            "shared-retry",
            &winner.snapshot.applied_version,
            "shared",
            "title"
        ),
        b.doc_edit(
            &k,
            "shared-retry",
            &winner.snapshot.applied_version,
            "shared",
            "title"
        ),
    );
    let one = one.unwrap();
    let two = two.unwrap();
    assert_ne!(one.duplicate, two.duplicate);
    assert_eq!(one.batch_id, two.batch_id);
    assert_eq!(one.snapshot, two.snapshot);
    assert_eq!(one.snapshot.head, winner.snapshot.head + 1);
    assert_eq!(b.doc_rebuild(&k).await.unwrap(), one.snapshot);
    a.close().await.unwrap();
    b.close().await.unwrap();
}
