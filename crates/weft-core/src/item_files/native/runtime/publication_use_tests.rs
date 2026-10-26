//! Real CAS and SQLite contracts for guard handoff into the existing Ready operation.

use super::*;
use crate::{
    files::{ExactReleaseGuard, FileResult, FileStore},
    items::{ApplyItems, ItemMutation, ItemRef},
};
use futures::poll;
use sea_orm::{Database, SqliteTransactionMode, TransactionOptions, TransactionTrait};
use std::fs;

const WAIT: Duration = Duration::from_secs(5);

struct Fixture {
    _root: tempfile::TempDir,
    owner: Arc<Owner>,
    store: FileStore,
    manifest: Manifest,
    file: ItemFile,
    request: GetItem,
    url: String,
}

async fn fixture() -> Fixture {
    let (root, store, manifest) = tokio::task::spawn_blocking(|| {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("input");
        fs::write(&source, b"real bytes across Ready publication").unwrap();
        let store = FileStore::open(root.path().join("cas")).unwrap();
        let manifest = store.import_file(source).unwrap();
        (root, store, manifest)
    })
    .await
    .unwrap();
    let url = format!("sqlite:{}", root.path().join("state.db").display());
    let owner = Owner::open(&url).await.unwrap();
    owner.attach_files(store.clone()).unwrap();
    let space = ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: "ready-use".into(),
    };
    let file = ItemFile {
        hash: manifest.hash.clone(),
        size: manifest.size,
        media_type: "application/octet-stream".into(),
    };
    let applied = owner
        .item_apply(ApplyItems {
            space: space.clone(),
            command_id: uuid::Uuid::new_v4().to_string(),
            expected_version: None,
            mutations: vec![ItemMutation::Create {
                types: vec!["weft:file".into()],
                temp_id: "file".into(),
                kind: ItemContentKind::File,
                title: "file".into(),
                properties: Default::default(),
                file: Some(file.clone()),
            }],
        })
        .await
        .unwrap();
    Fixture {
        _root: root,
        owner,
        store,
        manifest,
        file,
        request: GetItem {
            space,
            item_id: applied.created_items["file"].clone(),
        },
        url,
    }
}

async fn release(f: &Fixture) -> FileResult<ExactReleaseGuard> {
    let path = f._root.path().join("cas");
    let expected = f.manifest.clone();
    tokio::task::spawn_blocking(move || FileStore::open(path).unwrap().try_release_exact(&expected))
        .await
        .unwrap()
}

async fn busy(f: &Fixture) {
    assert!(matches!(release(f).await, Err(FileError::Busy)));
}

async fn intact(f: &Fixture) {
    drop(release(f).await.unwrap());
    let store = f.store.clone();
    let expected = f.manifest.clone();
    tokio::task::spawn_blocking(move || {
        let mut reader = store.open_reader(&expected.hash).unwrap();
        assert_eq!(
            reader.read_at(0, expected.size).unwrap().as_ref(),
            b"real bytes across Ready publication"
        );
        assert!(
            reader
                .read_at(expected.size, expected.size)
                .unwrap()
                .is_empty()
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn checked_path_hands_use_to_ready_sql_and_returned_bare_path_is_not_a_lease() {
    let f = fixture().await;
    let files = f.owner.files().unwrap();
    let checked = checked_path(&files, &f.file).await.unwrap();
    busy(&f).await;
    let (_, state) = f
        .owner
        .publish_verified_file(f.request.clone(), f.file.clone(), checked)
        .await
        .unwrap();
    assert_eq!(state.status, LocalFileStatus::Ready);
    assert_eq!(state.verified_bytes, f.file.size);
    intact(&f).await;
    let path = f
        .owner
        .item_file_path(f.request.space.clone(), f.request.item_id.clone())
        .await
        .unwrap();
    intact(&f).await;
    tokio::task::spawn_blocking(move || {
        assert_eq!(
            fs::read(path).unwrap(),
            b"real bytes across Ready publication"
        )
    })
    .await
    .unwrap();
    f.owner.close().await.unwrap();
    intact(&f).await;
}

#[tokio::test]
async fn dropped_ready_observer_leaves_queued_guard_until_actor_skips_the_command() {
    let f = fixture().await;
    let files = f.owner.files().unwrap();
    let checked = checked_path(&files, &f.file).await.unwrap();
    let (entered, observed) = oneshot::channel();
    let (resume, continued) = oneshot::channel();
    let owner = f.owner.clone();
    let barrier = tokio::spawn(async move {
        owner
            .storage(move |_| {
                Box::pin(async move {
                    entered.send(()).unwrap();
                    continued.await.unwrap();
                    Ok(())
                })
            })
            .await
            .unwrap();
    });
    tokio::time::timeout(WAIT, observed).await.unwrap().unwrap();
    let mut publish = Box::pin(f.owner.publish_verified_file(
        f.request.clone(),
        f.file.clone(),
        checked,
    ));
    assert!(poll!(publish.as_mut()).is_pending());
    drop(publish);
    busy(&f).await;
    resume.send(()).unwrap();
    barrier.await.unwrap();
    // A subsequent actor read is a real FIFO barrier, not a lock counter.
    let state = f
        .owner
        .item_file_state(f.request.space.clone(), f.request.item_id.clone())
        .await
        .unwrap();
    assert_eq!(state.status, LocalFileStatus::Missing);
    intact(&f).await;
    f.owner.close().await.unwrap();
}

#[tokio::test]
async fn started_worker_ready_command_retains_use_after_fact_observer_drop() {
    let f = fixture().await;
    let files = f.owner.files().unwrap();
    let (_, file_use) = checked_path(&files, &f.file).await.unwrap();
    // Capture the real Worker::fact operation, then execute it in the real Owner/Store.
    // The test controls delivery only; neither filesystem nor SQL is mocked.
    let (tx, mut rx) = mpsc::channel(1);
    let worker = Worker {
        access: f.owner.item_access(),
        tx,
        stats: f.owner.stats.clone(),
        files,
        stop: CancellationToken::new(),
        verified: BTreeMap::new(),
        retries: BTreeMap::new(),
    };
    let mut fact = Box::pin(worker.fact(
        &f.request,
        &f.file,
        LocalFileStatus::Ready,
        f.file.size,
        false,
        Some(file_use),
    ));
    assert!(poll!(fact.as_mut()).is_pending());
    let Operation::Storage(operation) = rx.recv().await.unwrap() else {
        panic!("expected existing Storage command")
    };
    let blocker = Database::connect(&f.url).await.unwrap();
    let transaction = blocker
        .begin_with_options(TransactionOptions {
            sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
            ..Default::default()
        })
        .await
        .unwrap();
    let (entered, observed) = oneshot::channel();
    let (resume, continued) = oneshot::channel();
    let owner = f.owner.clone();
    let executing = tokio::spawn(async move {
        owner
            .storage_write(move |store| {
                Box::pin(async move {
                    let mut operation = operation(store);
                    // First poll passes reply.is_closed() and enters the actual locked SQL operation.
                    assert!(poll!(operation.as_mut()).is_pending());
                    entered.send(()).unwrap();
                    continued.await.unwrap();
                    Ok(operation.await)
                })
            })
            .await
            .unwrap()
    });
    tokio::time::timeout(WAIT, observed).await.unwrap().unwrap();
    drop(fact);
    busy(&f).await;
    transaction.rollback().await.unwrap();
    resume.send(()).unwrap();
    assert!(
        tokio::time::timeout(WAIT, executing)
            .await
            .unwrap()
            .unwrap()
    );
    let state = f
        .owner
        .item_file_state(f.request.space.clone(), f.request.item_id.clone())
        .await
        .unwrap();
    assert_eq!(state.status, LocalFileStatus::Ready);
    assert_eq!(state.verified_bytes, f.file.size);
    intact(&f).await;
    blocker.close().await.unwrap();
    f.owner.close().await.unwrap();
}

#[tokio::test]
async fn replacement_and_verification_failure_never_publish_stale_ready_or_leak_use() {
    let f = fixture().await;
    let files = f.owner.files().unwrap();
    let checked = checked_path(&files, &f.file).await.unwrap();
    let replacement = ItemFile {
        hash: "a".repeat(64),
        ..f.file.clone()
    };
    f.owner
        .item_apply(ApplyItems {
            space: f.request.space.clone(),
            command_id: uuid::Uuid::new_v4().to_string(),
            expected_version: None,
            mutations: vec![ItemMutation::SetFile {
                item: ItemRef::Id(f.request.item_id.clone()),
                file: replacement.clone(),
            }],
        })
        .await
        .unwrap();
    assert_eq!(
        f.owner
            .publish_verified_file(f.request.clone(), f.file.clone(), checked)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    intact(&f).await;
    assert!(
        f.owner
            .item_mark_local_ready(f.request.space.clone(), f.request.item_id.clone())
            .await
            .is_err()
    );
    let state = f
        .owner
        .item_file_state(f.request.space.clone(), f.request.item_id.clone())
        .await
        .unwrap();
    assert_eq!(state.hash, replacement.hash);
    assert_ne!(state.status, LocalFileStatus::Ready);
    let wrong_size = ItemFile {
        size: f.file.size + 1,
        ..f.file.clone()
    };
    assert_eq!(
        checked_path(&files, &wrong_size).await.unwrap_err().code,
        ErrorCode::DataLoss
    );
    intact(&f).await;
    f.owner.close().await.unwrap();
}
