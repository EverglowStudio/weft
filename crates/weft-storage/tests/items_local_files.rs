#![cfg(not(target_arch = "wasm32"))]
//! Independent connections share one database; file observations cannot replace newer choices.

use tokio::sync::oneshot;
use weft_storage::{Store, items::*};

async fn stores(url: &str) -> (Store, Store, ItemSpaceKey, String, ItemFile) {
    let observer = Store::open(url).await.unwrap();
    let chooser = Store::open(url).await.unwrap();
    let key = ItemSpaceKey {
        app_id: "file-facts-test".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    };
    let file = ItemFile {
        hash: "a".repeat(64),
        size: 9,
        media_type: "application/octet-stream".into(),
    };
    let created = observer
        .item_mutate(
            &key,
            "seed",
            None,
            &[ItemMutation::Create {
                temp_id: "file".into(),
                kind: ItemContentKind::File,
                types: vec![],
                title: "file".into(),
                properties: Default::default(),

                file: Some(file.clone()),
            }],
        )
        .await
        .unwrap();
    let id = created.created_items["file"].clone();
    observer
        .item_set_file_choice(&key, &id, Some("source-a"), true)
        .await
        .unwrap();
    (observer, chooser, key, id, file)
}

fn fact(file: &ItemFile, status: LocalFileStatus, verified_bytes: u64) -> LocalFileFact {
    LocalFileFact {
        hash: file.hash.clone(),
        size: file.size,
        status,
        verified_bytes,
    }
}

async fn facts_merge_latest_choice(url: &str) {
    let (observer, chooser, key, id, file) = stores(url).await;
    let head = observer.item_state(&key).await.unwrap();
    let (read, stale_read) = oneshot::channel();
    let (committed, resume) = oneshot::channel();
    let observing = async {
        // Hold the old state while filesystem work would be in flight, using connection A.
        let old = observer.item_local_file(&key, &id).await.unwrap().unwrap();
        let observation = fact(&file, LocalFileStatus::Downloading, 3);
        read.send(old).unwrap();
        resume.await.unwrap();
        observer
            .item_record_file_fact(&key, &id, &observation, false)
            .await
            .unwrap()
    };
    let choosing = async {
        let old = stale_read.await.unwrap();
        assert!(old.selected);
        assert_eq!(old.source_pairing_id.as_deref(), Some("source-a"));
        // Connection B commits both a deselection and a source change before A writes its fact.
        let latest = chooser
            .item_set_file_choice(&key, &id, Some("source-b"), false)
            .await
            .unwrap();
        committed.send(()).unwrap();
        latest
    };
    let ((state, changed), latest) = tokio::join!(observing, choosing);
    let state = state.unwrap();
    assert!(changed);
    assert_eq!(state.selected, latest.selected);
    assert_eq!(state.source_pairing_id, latest.source_pairing_id);
    assert_eq!(state.status, LocalFileStatus::Failed);
    assert_eq!(state.verified_bytes, 3);
    assert_eq!(
        chooser.item_local_file(&key, &id).await.unwrap(),
        Some(state.clone())
    );
    assert_eq!(
        observer
            .item_record_file_fact(
                &key,
                &id,
                &fact(&file, LocalFileStatus::Downloading, 3),
                false
            )
            .await
            .unwrap(),
        (Some(state), false)
    );

    // A completion also retains an enabled choice and replacement source committed by B.
    chooser
        .item_set_file_choice(&key, &id, Some("source-c"), true)
        .await
        .unwrap();
    let completed = observer
        .item_record_file_fact(
            &key,
            &id,
            &fact(&file, LocalFileStatus::Ready, file.size),
            false,
        )
        .await
        .unwrap()
        .0
        .unwrap();
    assert!(completed.selected);
    assert_eq!(completed.source_pairing_id.as_deref(), Some("source-c"));
    assert_eq!(completed.status, LocalFileStatus::Ready);
    assert_eq!(observer.item_state(&key).await.unwrap(), head);
    observer.close().await.unwrap();
    chooser.close().await.unwrap();
}

async fn choice_preserves_latest_fact(url: &str) {
    let (chooser, observer, key, id, file) = stores(url).await;
    let (read, stale_read) = oneshot::channel();
    let (committed, resume) = oneshot::channel();
    let choosing = async {
        let old = chooser.item_local_file(&key, &id).await.unwrap().unwrap();
        read.send(old).unwrap();
        resume.await.unwrap();
        // None must retain the current source, not source-a from the stale caller snapshot.
        chooser
            .item_set_file_choice(&key, &id, None, false)
            .await
            .unwrap()
    };
    let observing = async {
        let old = stale_read.await.unwrap();
        assert_eq!(old.status, LocalFileStatus::Missing);
        observer
            .item_set_file_choice(&key, &id, Some("source-b"), true)
            .await
            .unwrap();
        let latest = observer
            .item_record_file_fact(
                &key,
                &id,
                &fact(&file, LocalFileStatus::Ready, file.size),
                false,
            )
            .await
            .unwrap()
            .0
            .unwrap();
        committed.send(()).unwrap();
        latest
    };
    let (choice, latest) = tokio::join!(choosing, observing);
    assert!(!choice.selected);
    assert_eq!(choice.source_pairing_id, latest.source_pairing_id);
    assert_eq!(choice.status, LocalFileStatus::Ready);
    assert_eq!(choice.verified_bytes, file.size);
    assert_eq!(
        observer.item_local_file(&key, &id).await.unwrap(),
        Some(choice)
    );

    // Exercise concurrent transactions as well: either lock order must produce both effects.
    let ready = fact(&file, LocalFileStatus::Ready, file.size);
    let failed = fact(&file, LocalFileStatus::Failed, 3);
    observer
        .item_record_file_fact(&key, &id, &failed, false)
        .await
        .unwrap();
    let (observed, selected) = tokio::join!(
        observer.item_record_file_fact(&key, &id, &ready, false),
        chooser.item_set_file_choice(&key, &id, Some("source-c"), true),
    );
    observed.unwrap();
    selected.unwrap();
    let state = observer.item_local_file(&key, &id).await.unwrap().unwrap();
    assert!(state.selected);
    assert_eq!(state.source_pairing_id.as_deref(), Some("source-c"));
    assert_eq!(state.status, LocalFileStatus::Ready);
    assert_eq!(state.verified_bytes, file.size);
    observer.close().await.unwrap();
    chooser.close().await.unwrap();
}

async fn facts_guard_content_and_ready(url: &str) {
    let (observer, editor, key, id, file) = stores(url).await;
    let old = fact(&file, LocalFileStatus::Ready, file.size);
    let replacement = ItemFile {
        hash: "b".repeat(64),
        size: 13,
        media_type: file.media_type,
    };
    editor
        .item_mutate(
            &key,
            "replace",
            None,
            &[ItemMutation::SetFile {
                item: ItemRef::Id(id.clone()),
                file: replacement.clone(),
            }],
        )
        .await
        .unwrap();
    let before = editor.item_local_file(&key, &id).await.unwrap();
    assert_eq!(
        observer
            .item_record_file_fact(&key, &id, &old, false)
            .await
            .unwrap(),
        (None, false)
    );
    let mut wrong_size = fact(&replacement, LocalFileStatus::Ready, replacement.size + 1);
    wrong_size.size += 1;
    assert_eq!(
        observer
            .item_record_file_fact(&key, &id, &wrong_size, false)
            .await
            .unwrap(),
        (None, false)
    );
    assert_eq!(editor.item_local_file(&key, &id).await.unwrap(), before);

    let ready = fact(&replacement, LocalFileStatus::Ready, replacement.size);
    let current = editor
        .item_record_file_fact(&key, &id, &ready, false)
        .await
        .unwrap()
        .0
        .unwrap();
    let delayed = fact(&replacement, LocalFileStatus::Downloading, 4);
    assert_eq!(
        observer
            .item_record_file_fact(&key, &id, &delayed, true)
            .await
            .unwrap(),
        (Some(current.clone()), false)
    );
    assert_eq!(
        observer
            .item_record_file_fact(&key, &id, &ready, false)
            .await
            .unwrap(),
        (Some(current.clone()), false)
    );
    let invalid = fact(&replacement, LocalFileStatus::Ready, 4);
    assert_eq!(
        observer
            .item_record_file_fact(&key, &id, &invalid, false)
            .await,
        Err(ItemError::InvalidMutation)
    );
    assert_eq!(
        editor.item_local_file(&key, &id).await.unwrap(),
        Some(current)
    );

    editor
        .item_mutate(
            &key,
            "delete",
            None,
            &[ItemMutation::Delete {
                item: ItemRef::Id(id.clone()),
            }],
        )
        .await
        .unwrap();
    let deleted = editor.item_local_file(&key, &id).await.unwrap();
    assert_eq!(
        observer
            .item_record_file_fact(&key, &id, &ready, false)
            .await
            .unwrap(),
        (None, false)
    );
    assert_eq!(editor.item_local_file(&key, &id).await.unwrap(), deleted);
    observer.close().await.unwrap();
    editor.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_local_file_facts_merge_latest_choice_across_stores() {
    let directory = tempfile::tempdir().unwrap();
    facts_merge_latest_choice(&format!(
        "sqlite:{}",
        directory.path().join("facts.db").display()
    ))
    .await;
}

#[tokio::test]
async fn sqlite_local_file_choice_preserves_ready_across_stores() {
    let directory = tempfile::tempdir().unwrap();
    choice_preserves_latest_fact(&format!(
        "sqlite:{}",
        directory.path().join("choice.db").display()
    ))
    .await;
}

#[tokio::test]
async fn sqlite_local_file_facts_guard_content_and_preserve_ready() {
    let directory = tempfile::tempdir().unwrap();
    facts_guard_content_and_ready(&format!(
        "sqlite:{}",
        directory.path().join("guard.db").display()
    ))
    .await;
}

#[cfg(feature = "postgres")]
async fn postgres_url() -> String {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    Store::migrate(&url).await.unwrap();
    url
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_local_file_facts_merge_latest_choice_across_stores() {
    facts_merge_latest_choice(&postgres_url().await).await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_local_file_choice_preserves_ready_across_stores() {
    choice_preserves_latest_fact(&postgres_url().await).await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_local_file_facts_guard_content_and_preserve_ready() {
    facts_guard_content_and_ready(&postgres_url().await).await;
}
