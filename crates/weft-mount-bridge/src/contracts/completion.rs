//! Actual Connect and retained NativeReply-future completion boundaries. These
//! fixtures do not prove catalog rollback, a publisher step or an FSKit mount.
use super::*;

fn negative() -> MountError {
    MountError::new(FailureCode::Conflict, "injected logical rejection")
}

fn failed_fixture() -> Arc<Fixture> {
    Fixture::new(CallbackDelivery::Failed { error: negative() })
}

fn queue_retain(bridge: &MountBridge, fixture: &Fixture) -> Snapshot {
    let incoming = fixture.pin(snapshot(80, 81, 10));
    bridge.select_snapshot(0, incoming.clone()).unwrap();
    incoming
}

fn only_outcome(fixture: &Fixture) -> NativeReplyOutcome {
    let slots = fixture.slots.lock().unwrap();
    assert_eq!(slots.len(), 1);
    slots.values().next().unwrap().outcome.clone().unwrap()
}

#[tokio::test]
async fn delivered_negative_reply_and_retains_finish_after_observer_drop_before_complete() {
    let fixture = failed_fixture();
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client(), fixture.info.clone());
    let incoming = queue_retain(&bridge, &fixture);
    let (reclaim_seen, reclaim_exit) = fixture.hold_reclaim();
    let begin = request(fixture.info.session.clone());
    let (native, seen, native_exit) = NativeGate::new();
    let observer = bridge
        .callback(begin.ticket, begin.actual, native.clone())
        .unwrap();
    assert_eq!(seen.await.unwrap(), fixture.delivery);
    assert!(!native.completed.load(Ordering::SeqCst));
    assert_eq!(fixture.completes.load(Ordering::SeqCst), 0);
    let mut waiting = Box::pin(observer.wait());
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut waiting)
            .await
            .is_err()
    );
    drop(waiting);
    drop(observer);
    native_exit.send(Ok(())).unwrap();
    let releasing = reclaim_seen.await.unwrap();
    assert_eq!(Some(&releasing.retain_id), incoming.retain_id.as_ref());
    assert!(native.completed.load(Ordering::SeqCst));
    assert_eq!(fixture.completes.load(Ordering::SeqCst), 0);
    // Exact Begin replay while cleanup is still owned cannot invoke the foreign
    // reply again or bypass its pending token release.
    let exact = fixture
        .slots
        .lock()
        .unwrap()
        .values()
        .next()
        .unwrap()
        .payload
        .clone();
    let replay = server.client();
    assert_eq!(
        replay.begin_callback(exact.clone()).await.unwrap(),
        fixture.delivery
    );
    assert_eq!(fixture.begins.load(Ordering::SeqCst), 1);
    assert_eq!(native.calls.load(Ordering::SeqCst), 1);
    reclaim_exit.send(Ok(())).unwrap();
    fixture.await_drained(1).await;
    bridge.detach().await.unwrap();
    assert_eq!(only_outcome(&fixture), NativeReplyOutcome::Replied);
    assert!(
        !fixture
            .native_pins
            .lock()
            .unwrap()
            .contains_key(incoming.retain_id.as_ref().unwrap())
    );
    replay
        .complete_callback(CompleteCallbackRequest {
            begin: exact,
            outcome: NativeReplyOutcome::Replied,
        })
        .await
        .unwrap();
    assert_eq!(fixture.completes.load(Ordering::SeqCst), 1);
    assert_eq!(native.calls.load(Ordering::SeqCst), 1);
    replay.close_transport().await;
    server.close().await;
}

#[tokio::test]
async fn delivered_sql_error_is_still_fatal_when_host_task_fails_complete() {
    let fixture = failed_fixture();
    let sql = MountError::new(FailureCode::Io, "injected final SQL task error");
    *fixture.complete_error.lock().unwrap() = Some(sql.clone());
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client(), fixture.info.clone());
    let begin = request(fixture.info.session.clone());
    let (native, seen, exit) = NativeGate::new();
    let task = bridge
        .callback(begin.ticket, begin.actual, native.clone())
        .unwrap();
    assert_eq!(seen.await.unwrap(), fixture.delivery);
    exit.send(Ok(())).unwrap();
    assert_eq!(task.wait().await, Err(sql.clone()));
    fixture.await_drained(1).await;
    // Replied only says the native error block/cleanup finished. The host's
    // result still decides whether the owned callback is an accepted rejection.
    assert_eq!(only_outcome(&fixture), NativeReplyOutcome::Replied);
    assert_eq!(native.calls.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.detach().await, Err(sql));
    server.close().await;
}

#[tokio::test]
async fn true_native_failure_equal_to_sql_dto_is_never_normalized_to_replied() {
    let fixture = failed_fixture();
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client(), fixture.info.clone());
    let begin = request(fixture.info.session.clone());
    let (native, seen, exit) = NativeGate::new();
    let task = bridge
        .callback(begin.ticket, begin.actual, native.clone())
        .unwrap();
    assert_eq!(seen.await.unwrap(), fixture.delivery);
    exit.send(Err(negative())).unwrap();
    assert_eq!(task.wait().await, Err(negative()));
    fixture.await_drained(1).await;
    assert_eq!(
        only_outcome(&fixture),
        NativeReplyOutcome::Failed { error: negative() }
    );
    assert_eq!(native.calls.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.detach().await, Err(negative()));
    server.close().await;
}

#[tokio::test]
async fn retain_failure_equal_to_sql_dto_stays_failed_after_negative_block_completed() {
    let fixture = failed_fixture();
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client(), fixture.info.clone());
    let incoming = queue_retain(&bridge, &fixture);
    let (reclaim_seen, reclaim_exit) = fixture.hold_reclaim();
    let begin = request(fixture.info.session.clone());
    let (native, seen, exit) = NativeGate::new();
    let task = bridge
        .callback(begin.ticket, begin.actual, native.clone())
        .unwrap();
    assert_eq!(seen.await.unwrap(), fixture.delivery);
    exit.send(Ok(())).unwrap();
    assert_eq!(
        Some(reclaim_seen.await.unwrap().retain_id),
        incoming.retain_id
    );
    assert_eq!(fixture.completes.load(Ordering::SeqCst), 0);
    reclaim_exit.send(Err(negative())).unwrap();
    assert_eq!(task.wait().await, Err(negative()));
    fixture.await_drained(1).await;
    assert_eq!(
        only_outcome(&fixture),
        NativeReplyOutcome::Failed { error: negative() }
    );
    assert_eq!(native.calls.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.detach().await, Err(negative()));
    server.close().await;
}

#[tokio::test]
async fn native_retain_and_complete_failures_keep_first_code_and_every_stage_cause() {
    let fixture = failed_fixture();
    let terminal = MountError::new(FailureCode::Internal, "host terminal failure");
    *fixture.complete_error.lock().unwrap() = Some(terminal);
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client(), fixture.info.clone());
    queue_retain(&bridge, &fixture);
    let (reclaim_seen, reclaim_exit) = fixture.hold_reclaim();
    let begin = request(fixture.info.session.clone());
    let (native, seen, exit) = NativeGate::new();
    let task = bridge
        .callback(begin.ticket, begin.actual, native.clone())
        .unwrap();
    assert_eq!(seen.await.unwrap(), fixture.delivery);
    exit.send(Err(MountError::new(
        FailureCode::ReplyLost,
        "SDK delivery failure",
    )))
    .unwrap();
    reclaim_seen.await.unwrap();
    assert_eq!(fixture.completes.load(Ordering::SeqCst), 0);
    reclaim_exit
        .send(Err(MountError::new(
            FailureCode::Unavailable,
            "retain release failure",
        )))
        .unwrap();
    let error = task.wait().await.unwrap_err();
    let MountError::Failure { code, message, .. } = &error;
    assert_eq!(*code, FailureCode::ReplyLost);
    for cause in [
        "native reply: ReplyLost: SDK delivery failure",
        "retain drain: Unavailable: retain release failure",
        "Complete: Internal: host terminal failure",
    ] {
        assert!(
            message.contains(cause),
            "missing real stage cause: {message}"
        );
    }
    assert!(!message.contains("logical rejection"));
    fixture.await_drained(1).await;
    let NativeReplyOutcome::Failed {
        error: MountError::Failure { code, message, .. },
    } = only_outcome(&fixture)
    else {
        panic!("real native/drain failure must remain Failed")
    };
    assert_eq!(code, FailureCode::ReplyLost);
    assert!(message.contains("SDK delivery failure"));
    assert!(message.contains("retain drain: Unavailable: retain release failure"));
    assert!(!message.contains("host terminal failure"));
    assert_eq!(native.calls.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.detach().await, Err(error));
    server.close().await;
}

#[tokio::test]
async fn later_delivered_negative_reply_does_not_clear_existing_session_failure() {
    let fixture = failed_fixture();
    let first = MountError::new(FailureCode::ReplyLost, "earlier native failure");
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client(), fixture.info.clone());
    for (index, result) in [Err(first.clone()), Ok(())].into_iter().enumerate() {
        let begin = request(fixture.info.session.clone());
        let (native, seen, exit) = NativeGate::new();
        let task = bridge
            .callback(begin.ticket, begin.actual, native.clone())
            .unwrap();
        assert_eq!(seen.await.unwrap(), fixture.delivery);
        exit.send(result.clone()).unwrap();
        assert_eq!(task.wait().await, result);
        assert_eq!(task.wait().await, result);
        assert_eq!(native.calls.load(Ordering::SeqCst), 1);
        fixture.await_drained(index + 1).await;
    }
    assert_eq!(fixture.completes.load(Ordering::SeqCst), 2);
    assert_eq!(bridge.detach().await, Err(first));
    server.close().await;
}

#[tokio::test]
async fn failed_begin_transport_is_not_forgiven_by_a_completed_negative_native_reply() {
    let fixture = failed_fixture();
    let server = Server::start(fixture.clone()).await;
    let client =
        MountClient::authenticated_loopback(&server.url, "wrong-mount-token-0123456789abcdef")
            .unwrap();
    let bridge = MountBridge::new(client.clone(), fixture.info.clone());
    let begin = request(fixture.info.session.clone());
    let (native, seen, exit) = NativeGate::new();
    let task = bridge
        .callback(begin.ticket, begin.actual, native.clone())
        .unwrap();
    assert!(matches!(
        seen.await.unwrap(),
        CallbackDelivery::Failed {
            error: MountError::Failure {
                code: FailureCode::PermissionDenied,
                ..
            }
        }
    ));
    exit.send(Ok(())).unwrap();
    let error = task.wait().await.unwrap_err();
    let MountError::Failure { code, message, .. } = &error;
    assert_eq!(*code, FailureCode::PermissionDenied);
    assert!(message.contains("Begin: PermissionDenied"));
    assert!(message.contains("Complete: PermissionDenied"));
    assert_eq!(fixture.begins.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.completes.load(Ordering::SeqCst), 0);
    assert_eq!(native.calls.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.detach().await, Err(error));
    client.close_transport().await;
    server.close().await;
}

struct PanickingReply {
    calls: AtomicUsize,
}
impl NativeReply for PanickingReply {
    fn deliver(&self, _: CallbackDelivery) -> BoxFuture<'_, Result<()>> {
        async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            panic!("injected foreign delivery panic");
        }
        .boxed()
    }
}

#[tokio::test]
async fn native_future_panic_still_joins_retains_and_sends_failed_complete() {
    let fixture = failed_fixture();
    let server = Server::start(fixture.clone()).await;
    let bridge = MountBridge::new(server.client(), fixture.info.clone());
    queue_retain(&bridge, &fixture);
    let (seen, exit) = fixture.hold_reclaim();
    let begin = request(fixture.info.session.clone());
    let native = Arc::new(PanickingReply {
        calls: AtomicUsize::new(0),
    });
    let task = bridge
        .callback(begin.ticket, begin.actual, native.clone())
        .unwrap();
    seen.await.unwrap();
    assert_eq!(fixture.completes.load(Ordering::SeqCst), 0);
    exit.send(Ok(())).unwrap();
    let error = task.wait().await.unwrap_err();
    assert!(matches!(
        error,
        MountError::Failure {
            code: FailureCode::ReplyLost,
            ..
        }
    ));
    fixture.await_drained(1).await;
    assert_eq!(
        only_outcome(&fixture),
        NativeReplyOutcome::Failed {
            error: error.clone()
        }
    );
    assert_eq!(native.calls.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.detach().await, Err(error));
    server.close().await;
}
