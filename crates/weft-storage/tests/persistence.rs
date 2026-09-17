#[cfg(feature = "postgres")]
use std::collections::HashMap;
use std::sync::Arc;
use weft_storage::{Store, StoreError};

#[tokio::test]
async fn sqlite_restart_preserves_identity_receipts_and_atomic_failure() {
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("counter.db");
    let url = format!("sqlite:{}", file.display());
    let store = Store::open(&url).await.unwrap();
    let initial = store.query().await.unwrap();
    let first = store
        .add("durable".into(), 9_007_199_254_740_993, 3)
        .await
        .unwrap();
    let second = store
        .add("maximum".into(), i64::MAX - first.value, 3)
        .await
        .unwrap();
    assert!(matches!(
        store.add("overflow".into(), 1, 3).await,
        Err(StoreError::Overflow)
    ));
    assert_eq!(store.query().await.unwrap(), second);
    store.close().await.unwrap();
    assert!(file.metadata().unwrap().len() > 0);

    let store = Store::open(&url).await.unwrap();
    assert_eq!(store.query().await.unwrap(), second);
    assert_eq!(first.owner_id, initial.owner_id);
    assert_eq!(
        store.add("durable".into(), first.value, 3).await.unwrap(),
        first
    );
    assert!(matches!(
        store.add("durable".into(), 4, 3).await,
        Err(StoreError::Conflict)
    ));
    // A failed command leaves no receipt; correcting its arguments allows the same ID to commit.
    let third = store.add("overflow".into(), -1, 3).await.unwrap();
    assert_eq!(third.revision, 3);
    assert!(matches!(
        store.add("full".into(), 0, 3).await,
        Err(StoreError::Capacity)
    ));
    assert_eq!(store.query().await.unwrap(), third);
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_concurrent_callers_share_one_pool_without_lost_updates() {
    let store = Arc::new(Store::open("sqlite::memory:").await.unwrap());
    let mut tasks = Vec::new();
    for id in 0..32 {
        let store = store.clone();
        tasks.push(tokio::spawn(async move {
            store.add(id.to_string(), 1, 100).await.unwrap()
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    let snapshot = store.query().await.unwrap();
    assert_eq!((snapshot.value, snapshot.revision), (32, 32));
    Arc::try_unwrap(store).ok().unwrap().close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_two_pools_lock_and_deduplicate_the_same_commands() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture URL");
    Store::migrate(&url).await.unwrap();
    // Repeated migration does not reset the database identity or counter.
    Store::migrate(&url).await.unwrap();
    let one = Arc::new(Store::open(&url).await.unwrap());
    let two = Arc::new(Store::open(&url).await.unwrap());
    let initial = one.query().await.unwrap();
    assert_eq!(initial, two.query().await.unwrap());
    let prefix = uuid::Uuid::new_v4().to_string();
    let mut tasks = Vec::new();
    for id in 0..32 {
        for store in [one.clone(), two.clone()] {
            let command = format!("{prefix}-{id}");
            tasks.push(tokio::spawn(async move {
                (command.clone(), store.add(command, 1, 1024).await.unwrap())
            }));
        }
    }
    let mut receipts = HashMap::new();
    for task in tasks {
        let (id, value) = task.await.unwrap();
        if let Some(previous) = receipts.insert(id, value.clone()) {
            assert_eq!(previous, value);
        }
    }
    let final_value = one.query().await.unwrap();
    assert_eq!(final_value.value, initial.value + 32);
    assert_eq!(final_value.revision, initial.revision + 32);
    assert_eq!(final_value, two.query().await.unwrap());
    Arc::try_unwrap(one).ok().unwrap().close().await.unwrap();
    Arc::try_unwrap(two).ok().unwrap().close().await.unwrap();
}
