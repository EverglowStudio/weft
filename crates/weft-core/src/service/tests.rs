use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize};

// Test hooks are local to each Owner and do not affect parallel tests or the production public API.
#[derive(Clone, Default)]
pub(super) struct Hooks {
    pub changes: Option<Arc<tokio::sync::Mutex<mpsc::Receiver<Resync>>>>,
    pub fail_read: Arc<AtomicBool>,
    pub reads: Arc<AtomicUsize>,
}

#[derive(Debug)]
pub(super) struct Resync {
    pub entered: oneshot::Sender<()>,
    pub resume: oneshot::Receiver<()>,
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test]
async fn query_read_failure_recovers_without_notifications() {
    use std::time::Duration;

    let hooks = Hooks::default();
    let owner = Owner::open_inner("sqlite::memory:", hooks.clone())
        .await
        .unwrap();
    let mut updates = owner.watch(0);
    let initial = updates.next().await.unwrap().unwrap();
    hooks.fail_read.store(true, Ordering::SeqCst);
    assert_eq!(
        owner.query(0).await.unwrap_err().code,
        crate::ErrorCode::Unavailable
    );
    assert_eq!(
        updates.next().await.unwrap().unwrap_err().code,
        crate::ErrorCode::Unavailable
    );
    assert!(updates.next().await.is_none());

    // SQLite has no external notifications; only resubscribe to read the cache, with no further Query/Add calls.
    let recovered = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let mut retry = owner.watch(0);
            if let Ok(snapshot) = retry.next().await.unwrap() {
                break snapshot;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(recovered, initial);
    assert_eq!(hooks.reads.load(Ordering::SeqCst), 2);
    tokio::time::sleep(REFRESH_RETRY * 3).await;
    assert_eq!(
        hooks.reads.load(Ordering::SeqCst),
        2,
        "successful refresh must stop retries"
    );
    tokio::time::timeout(Duration::from_secs(3), owner.close())
        .await
        .unwrap()
        .unwrap();
}

#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
mod postgres {
    use super::*;
    use std::time::Duration;

    const TIMEOUT: Duration = Duration::from_secs(3);

    async fn fixture(hooks: Hooks) -> (Arc<Owner>, Store) {
        let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
        Owner::migrate(&url).await.unwrap();
        let owner = Owner::open_inner(&url, hooks).await.unwrap();
        let writer = Store::open(&url).await.unwrap();
        (owner, writer)
    }

    #[tokio::test]
    #[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
    async fn query_during_resync_preserves_final_snapshot() {
        let (events, receiver) = mpsc::channel(1);
        let hooks = Hooks {
            changes: Some(Arc::new(tokio::sync::Mutex::new(receiver))),
            ..Default::default()
        };
        let reads = hooks.reads.clone();
        let (owner, writer) = fixture(hooks).await;
        let mut updates = owner.watch(0);
        let initial = updates.next().await.unwrap().unwrap();

        // Simulate the suspension point after SQLx consumes the disconnect but before LISTEN is reestablished.
        // This recovery signal is delivered once; if Query cancels the future, later receives will not redeliver it.
        let (entered, waiting) = oneshot::channel();
        let (resume, resumed) = oneshot::channel();
        events
            .send(Resync {
                entered,
                resume: resumed,
            })
            .await
            .unwrap();
        tokio::time::timeout(TIMEOUT, waiting)
            .await
            .unwrap()
            .unwrap();
        for _ in 0..8 {
            assert_eq!(owner.query(0).await.unwrap(), initial);
        }
        let query_reads = reads.load(Ordering::SeqCst);
        assert_eq!(query_reads, 8);
        // Commit after the Query snapshot but before LISTEN is reestablished; only the recovery signal refreshes the final snapshot.
        let missed = writer
            .add(uuid::Uuid::new_v4().to_string(), 3, MAX_RECEIPTS)
            .await
            .unwrap();
        assert!(
            resume.send(()).is_ok(),
            "business requests cancelled the resync future"
        );
        let seen = tokio::time::timeout(TIMEOUT, updates.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(seen, convert(missed));
        assert_eq!(reads.load(Ordering::SeqCst), query_reads + 1);

        // No refresh occurs without a new notification; shutdown must drop the waiting future and return the borrowed listener connection.
        tokio::time::sleep(REFRESH_RETRY * 2).await;
        assert_eq!(reads.load(Ordering::SeqCst), query_reads + 1);
        tokio::time::timeout(TIMEOUT, owner.close())
            .await
            .unwrap()
            .unwrap();
        writer.close().await.unwrap();
    }

    #[tokio::test]
    #[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
    async fn notified_read_failure_recovers_without_another_commit() {
        let hooks = Hooks::default();
        let (owner, writer) = fixture(hooks.clone()).await;
        let mut updates = owner.watch(0);
        updates.next().await.unwrap().unwrap();
        hooks.fail_read.store(true, Ordering::SeqCst);
        let committed = writer
            .add(uuid::Uuid::new_v4().to_string(), 5, MAX_RECEIPTS)
            .await
            .unwrap();
        // Use a real PG commit notification and fail only the first subsequent snapshot read.
        let error = tokio::time::timeout(TIMEOUT, updates.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert_eq!(error.code, crate::ErrorCode::Unavailable);
        assert!(updates.next().await.is_none());

        // Resubscribe as the UI would, without explicitly querying or writing again. The cached Err must eventually recover.
        let recovered = tokio::time::timeout(TIMEOUT, async {
            loop {
                let mut retry = owner.watch(0);
                if let Ok(snapshot) = retry.next().await.unwrap() {
                    break snapshot;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(recovered, convert(committed));
        assert_eq!(hooks.reads.load(Ordering::SeqCst), 2);
        tokio::time::sleep(REFRESH_RETRY * 3).await;
        assert_eq!(
            hooks.reads.load(Ordering::SeqCst),
            2,
            "successful refresh must stop retries"
        );
        tokio::time::timeout(TIMEOUT, owner.close())
            .await
            .unwrap()
            .unwrap();
        writer.close().await.unwrap();
    }
}
