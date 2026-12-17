use super::*;
use crate::DataCallPolicy;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tokio::sync::mpsc;

struct Policy {
    blocked: AtomicBool,
    sent: AtomicUsize,
    failures: mpsc::UnboundedSender<ConnectError>,
}

impl Policy {
    fn new() -> (Arc<Self>, mpsc::UnboundedReceiver<ConnectError>) {
        let (failures, receiver) = mpsc::unbounded_channel();
        (
            Arc::new(Self {
                blocked: AtomicBool::new(false),
                sent: AtomicUsize::new(0),
                failures,
            }),
            receiver,
        )
    }
}

impl DataCallPolicy for Policy {
    fn admit(&self) -> Result<(), ConnectError> {
        if self.blocked.load(Ordering::Acquire) {
            return Err(ConnectError::resource_exhausted("local cooldown"));
        }
        Ok(())
    }

    fn dispatched(&self) {
        self.sent.fetch_add(1, Ordering::Relaxed);
    }

    fn failed(&self, error: &ConnectError) {
        self.blocked.store(true, Ordering::Release);
        self.failures.send(error.clone()).unwrap();
    }
}

#[tokio::test]
async fn read_failure_blocks_queued_data_before_cleanup_releases_the_slot() {
    let dir = tempfile::tempdir().unwrap();
    let gate = dir.path().join("gate");
    let listener = UnixListener::bind(&gate).unwrap();
    let host = Host::with_capacity(ProviderCapacity::new(1, 1).unwrap());
    let plugin = host.register(registration("p", "v1", &gate)).await.unwrap();
    let (policy, mut failures) = Policy::new();
    let first = Attempt::new("failed-read", 1).unwrap();
    first.bind_data_policy(policy.clone()).unwrap();
    let mut stream = plugin.read(&first, read_request(), WAIT).unwrap();
    let operation = held(&listener).await;

    let next = Attempt::new("hold", 1).unwrap();
    let child = next.child(&"b".repeat(64)).unwrap();
    next.clone().bind_data_policy(policy.clone()).unwrap();
    assert!(matches!(
        child.bind_data_policy(Policy::new().0),
        Err(Error::Invalid(_))
    ));
    let mut queued = plugin
        .read_when_ready(&child, read_request(), WAIT)
        .await
        .unwrap();
    let mut status = host.file_slot_status();
    timeout(WAIT, status.wait_for(|s| s.active == 1 && s.queued == 1))
        .await
        .unwrap()
        .unwrap();
    drop(operation);
    let cleanup = held(&listener).await;
    let failure = timeout(WAIT, failures.recv()).await.unwrap().unwrap();
    assert_eq!(failure.code, sdk::ErrorCode::Unavailable);
    assert_eq!(failure.message.as_deref(), Some("read failed"));
    assert_eq!(
        *status.borrow(),
        FileSlotStatus {
            active: 1,
            queued: 1
        }
    );
    drop(cleanup);
    assert!(matches!(stream.message().await, Err(Error::Rpc(e)) if e.code == failure.code));
    assert!(!stream.read_skipped());
    // The queued provider would connect to the gate if its Read were started.
    let refusal = tokio::select! {
        _ = held(&listener) => panic!("blocked Read reached the provider"),
        result = queued.message() => result.unwrap_err(),
    };
    assert!(queued.read_skipped());
    assert!(!refusal.requires_quarantine());
    assert!(matches!(refusal, Error::Rpc(e) if e.message.as_deref() == Some("local cooldown")));
    assert!(child.progress.subscribe().latest().finished);
    assert_eq!(*status.borrow(), FileSlotStatus::default());
    let replacement = next.supersede(2).unwrap();
    assert!(matches!(
        replacement.bind_data_policy(Policy::new().0),
        Err(Error::Invalid(_))
    ));
    assert!(
        matches!(plugin.read(&replacement.child(&"c".repeat(64)).unwrap(), read_request(), WAIT),
        Err(Error::Rpc(e)) if e.code == sdk::ErrorCode::ResourceExhausted)
    );
    assert_eq!(policy.sent.load(Ordering::Relaxed), 1);
    assert!(matches!(
        failures.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    check_read(read(&plugin, "unbound"), "v1").await;
    host.close().await.unwrap();
}

fn discovery(target: &str) -> DiscoverRequest {
    DiscoverRequest {
        target: target.into(),
        page_size: 1,
        ..Default::default()
    }
}

#[tokio::test]
async fn discovery_deadline_still_allows_release_and_action() {
    let dir = tempfile::tempdir().unwrap();
    let gate = dir.path().join("gate");
    let listener = UnixListener::bind(&gate).unwrap();
    let host = Host::new();
    let plugin = host.register(registration("p", "v1", &gate)).await.unwrap();
    let (policy, mut failures) = Policy::new();
    let attempt = Attempt::new("retained", 1).unwrap();
    attempt.bind_account_ref(Some(SCOPE)).unwrap();
    attempt.bind_data_policy(policy.clone()).unwrap();
    let target = plugin
        .describe(
            &attempt,
            DiscoverRequest {
                context: vec![0xff],
                ..discovery("retained")
            },
            WAIT,
        )
        .await
        .unwrap();
    let mut stream = plugin
        .discover_stream_when_ready(&attempt, discovery("deadline"), WAIT)
        .await
        .unwrap();
    assert!(matches!(
        stream.message().await,
        Err(Error::RemoteTimeout(_))
    ));
    assert!(matches!(
        stream.cancel_and_wait().await,
        Err(Error::RemoteTimeout(_))
    ));
    assert_eq!(
        failures.try_recv().unwrap().code,
        sdk::ErrorCode::DeadlineExceeded
    );
    assert!(
        matches!(plugin.describe_when_ready(&attempt, discovery("hold"), WAIT).await,
        Err(Error::Rpc(e)) if e.code == sdk::ErrorCode::ResourceExhausted)
    );
    let release = plugin.release_when_ready(
        &attempt,
        sdk::ReleaseRequest {
            target: Some(target).into(),
            context: vec![0xff],
            ..Default::default()
        },
        WAIT,
    );
    let (result, ()) = tokio::join!(release, async { drop(held(&listener).await) });
    result.unwrap();
    plugin
        .action(
            &attempt,
            sdk::ActionRequest {
                action: "test".into(),
                ..Default::default()
            },
            WAIT,
        )
        .await
        .unwrap();
    assert_eq!(policy.sent.load(Ordering::Relaxed), 2);
    assert!(matches!(
        failures.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    host.close().await.unwrap();
}

#[tokio::test]
async fn describe_reports_only_the_original_deadline_when_cleanup_also_fails() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::new();
    let plugin = host
        .register(registration("p", "v1", dir.path()))
        .await
        .unwrap();
    let (policy, mut failures) = Policy::new();
    let attempt = Attempt::new("failed-cleanup", 1).unwrap();
    attempt.bind_data_policy(policy).unwrap();
    let error = plugin
        .describe(&attempt, discovery("deadline"), WAIT)
        .await
        .unwrap_err();
    let Error::CallCleanup { cause, cleanup } = error else {
        panic!("expected the original failure and cleanup error, got {error:?}");
    };
    assert!(matches!(&*cause, Error::RemoteTimeout(_)));
    assert!(matches!(&*cleanup, Error::Rpc(e) if e.code == sdk::ErrorCode::Unavailable));
    assert_eq!(
        failures.try_recv().unwrap().code,
        sdk::ErrorCode::DeadlineExceeded
    );
    assert!(matches!(
        failures.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    assert!(host.close().await.unwrap_err().has_cleanup());
}

#[tokio::test]
async fn local_validation_duplicate_open_and_cancellation_do_not_report_data_failures() {
    let dir = tempfile::tempdir().unwrap();
    let gate = dir.path().join("gate");
    let listener = UnixListener::bind(&gate).unwrap();
    let host = Host::new();
    let plugin = host.register(registration("p", "v1", &gate)).await.unwrap();
    let (policy, mut failures) = Policy::new();
    let attempt = Attempt::new("hold", 1).unwrap();
    attempt.bind_data_policy(policy.clone()).unwrap();
    assert!(
        matches!(plugin.read(&attempt, ReadRequest::default(), WAIT),
        Err(Error::Rpc(e)) if e.code == sdk::ErrorCode::InvalidArgument)
    );
    let mut stream = plugin.read(&attempt, read_request(), WAIT).unwrap();
    let mut operation = held(&listener).await;
    let mut duplicate = plugin.read(&attempt, read_request(), WAIT).unwrap();
    assert!(matches!(duplicate.message().await,
        Err(Error::Rpc(e)) if e.code == sdk::ErrorCode::Aborted));

    policy.blocked.store(true, Ordering::Release);
    stream.cancel_and_wait().await.unwrap();
    assert_eq!(
        timeout(WAIT, operation.read(&mut [0]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    assert!(attempt.progress.subscribe().latest().finished);
    assert_eq!(*host.file_slot_status().borrow(), FileSlotStatus::default());
    assert!(matches!(
        failures.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    host.close().await.unwrap();
}
