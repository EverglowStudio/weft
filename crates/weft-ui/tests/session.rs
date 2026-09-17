#![cfg(not(target_arch = "wasm32"))]

use futures::{StreamExt, future::join_all};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::Notify;
use uniffi_core::async_runtime::{self as rt, BoxStream};
use weft_core::{client::Client, port::Endpoint, service::Owner};
use weft_ui::{UiOutcome, UiPhase, UiSession, UiState};

async fn until(
    stream: &mut BoxStream<'static, UiState>,
    predicate: impl Fn(&UiState) -> bool,
) -> UiState {
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let state = stream
                .next()
                .await
                .expect("UI stream ended before expected state");
            if predicate(&state) {
                return state;
            }
        }
    })
    .await
    .expect("state deadline")
}

async fn ready(session: &UiSession, owner: &Arc<Owner>) -> UiState {
    let mut states = session.states();
    let request = until(&mut states, |s| s.needs_connection).await;
    assert!(
        session
            .attach(request.connection_request, Client::direct(owner.clone()))
            .await
            .unwrap()
    );
    until(&mut states, |s| s.phase == UiPhase::Ready).await
}

#[tokio::test]
async fn multiple_readers_coalesce_without_losing_command_futures() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let session = UiSession::create("local".into()).await.unwrap();
    let initial = session.states().next().await.unwrap();
    assert_eq!(initial.phase, UiPhase::Connecting);
    assert_eq!(initial.connection_request, 1);
    ready(&session, &owner).await;
    let mut fast = session.states();
    let mut slow = session.states();
    let old_sequence = slow.next().await.unwrap().sequence;
    let observer = tokio::spawn(async move {
        until(&mut fast, |s| {
            s.snapshot.as_ref().is_some_and(|v| v.revision == 24)
        })
        .await
    });
    for batch in 0..4 {
        let replies = join_all((0..6).map(|i| session.add(format!("{batch}-{i}"), 1))).await;
        assert_eq!(replies.len(), 6);
        assert!(replies.iter().all(Result::is_ok));
    }
    observer.await.unwrap();
    let latest = slow.next().await.unwrap();
    assert_eq!(latest.snapshot.unwrap().revision, 24);
    assert_eq!(latest.pending, 0);
    assert!(latest.sequence > old_sequence + 24);
    drop(slow);
    assert_eq!(owner.stats.watches.load(Ordering::Relaxed), 1);
    session.close().await.unwrap();
    assert_eq!(owner.stats.watches.load(Ordering::Relaxed), 0);
    assert_eq!(owner.query(0).await.unwrap().value, 24);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn old_receipt_deadline_and_invalid_target_only_change_state_in_actor() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let session = UiSession::create("local".into()).await.unwrap();
    ready(&session, &owner).await;
    let first = session.add("first".into(), 4).await.unwrap();
    session.add("second".into(), 8).await.unwrap();
    assert_eq!(session.add("first".into(), 4).await.unwrap(), first);
    let state = session.states().next().await.unwrap();
    assert_eq!(state.snapshot.unwrap().value, 12);
    assert_eq!(
        session.query_with_delay(200, 20).await.unwrap_err().code,
        "DeadlineExceeded"
    );
    let state = session.states().next().await.unwrap();
    assert_eq!(state.pending, 0);
    assert_eq!(state.last_outcome, UiOutcome::Failure);
    assert_eq!(state.error.unwrap().code, "DeadlineExceeded");
    let request = state.connection_request;
    assert_eq!(
        session
            .select_target("invalid".into())
            .await
            .unwrap_err()
            .code,
        "InvalidArgument"
    );
    let state = session.states().next().await.unwrap();
    assert_eq!(state.target, "local");
    assert_eq!(state.connection_request, request);
    assert_eq!(state.error.unwrap().code, "InvalidArgument");
    let echo: Vec<u8> = (0..=255).collect();
    assert_eq!(session.echo(echo.clone()).await.unwrap(), echo);
    assert_eq!(session.states().next().await.unwrap().echo, echo);
    session.close().await.unwrap();
    owner.close().await.unwrap();
}

#[tokio::test]
async fn target_epoch_rejects_late_attach_and_old_command_without_closing_current() {
    let old_owner = Owner::open("sqlite::memory:").await.unwrap();
    let new_owner = Owner::open("sqlite::memory:").await.unwrap();
    new_owner.add("new".into(), 42).await.unwrap();
    let session = UiSession::create("local".into()).await.unwrap();
    let initial = ready(&session, &old_owner).await;
    let old_client = session.client().unwrap();
    let query_session = session.clone();
    let delayed = tokio::spawn(async move { query_session.query_with_delay(5000, 10000).await });
    until(&mut session.states(), |s| s.pending == 1).await;
    // Even the same target gets a new connection generation; simulate the host supplying a new database owner.
    session.select_target("local".into()).await.unwrap();
    let request = session.states().next().await.unwrap().connection_request;
    let current = Client::direct(new_owner.clone());
    assert!(session.attach(request, current.clone()).await.unwrap());
    until(&mut session.states(), |s| {
        s.phase == UiPhase::Ready && s.snapshot.as_ref().is_some_and(|v| v.value == 42)
    })
    .await;
    let stale = Client::direct(old_owner.clone());
    assert!(
        !session
            .attach(initial.connection_request, stale.clone())
            .await
            .unwrap()
    );
    assert!(stale.stats.closed.load(Ordering::Relaxed));
    // Defensively reject the current client instance if supplied by mistake; a stale attach must never close the current connection.
    assert!(
        !session
            .attach(initial.connection_request, current.clone())
            .await
            .unwrap()
    );
    assert!(!current.stats.closed.load(Ordering::Relaxed));
    assert!(delayed.await.unwrap().is_err());
    session
        .transport_lost(initial.connection_request)
        .await
        .unwrap();
    session
        .attach_failed(initial.connection_request, "late".into())
        .await
        .unwrap();
    let state = session.states().next().await.unwrap();
    assert_eq!(state.connection_request, request);
    assert_eq!(state.snapshot.unwrap().value, 42);
    assert_eq!(state.pending, 0);
    assert!(state.error.is_none());
    session.close().await.unwrap();
    assert!(old_client.stats.closed.load(Ordering::Relaxed));
    assert!(current.stats.closed.load(Ordering::Relaxed));
    old_owner.close().await.unwrap();
    new_owner.close().await.unwrap();
}

#[tokio::test]
async fn reader_and_command_cancellation_do_not_close_session() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let session = UiSession::create("local".into()).await.unwrap();
    ready(&session, &owner).await;
    let mut reader = session.states();
    reader.next().await.unwrap();
    drop(reader);
    let pending_session = session.clone();
    let pending = tokio::spawn(async move { pending_session.query_with_delay(5000, 10000).await });
    until(&mut session.states(), |s| s.pending == 1).await;
    pending.abort();
    assert!(pending.await.unwrap_err().is_cancelled());
    let state = until(&mut session.states(), |s| s.pending == 0).await;
    assert_eq!(state.phase, UiPhase::Ready);
    assert_eq!(state.error.unwrap().code, "Cancelled");
    assert_eq!(owner.stats.watches.load(Ordering::Relaxed), 1);
    assert_eq!(
        session.add("after-cancel".into(), 1).await.unwrap().value,
        1
    );
    let client = session.client().unwrap();
    let mut final_reader = session.states();
    let (a, b) = tokio::join!(session.close(), session.close());
    a.unwrap();
    b.unwrap();
    assert_eq!(final_reader.next().await.unwrap().phase, UiPhase::Closed);
    assert!(final_reader.next().await.is_none());
    assert_eq!(client.stats.calls.load(Ordering::Relaxed), 0);
    assert_eq!(client.stats.watches.load(Ordering::Relaxed), 0);
    assert!(client.stats.closed.load(Ordering::Relaxed));
    assert_eq!(session.query().await.unwrap_err().code, "Closed");
    let reopened = UiSession::create("local".into()).await.unwrap();
    assert_eq!(ready(&reopened, &owner).await.snapshot.unwrap().value, 1);
    reopened.close().await.unwrap();
    owner.close().await.unwrap();
}

#[tokio::test]
async fn sustained_watch_failures_retry_in_rust_without_ending_ui_stream() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let session = UiSession::create("local".into()).await.unwrap();
    ready(&session, &owner).await;
    let mut states = session.states();
    owner.close().await.unwrap();
    let mut previous = 1;
    for _ in 0..3 {
        let state = until(&mut states, |s| {
            s.phase == UiPhase::Reconnecting && s.needs_connection
        })
        .await;
        assert!(state.connection_request > previous);
        previous = state.connection_request;
        assert!(
            session
                .attach(previous, Client::direct(owner.clone()))
                .await
                .unwrap()
        );
    }
    until(&mut states, |s| s.phase == UiPhase::Reconnecting).await;
    session.disconnect().await.unwrap();
    let disconnected = session.states().next().await.unwrap();
    assert_eq!(disconnected.phase, UiPhase::Disconnected);
    assert!(!disconnected.needs_connection);
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(
        session.states().next().await.unwrap().connection_request,
        disconnected.connection_request
    );
    session.close().await.unwrap();
    until(&mut states, |s| s.phase == UiPhase::Closed).await;
    assert!(states.next().await.is_none());
}

struct Pair {
    caller: Arc<Endpoint>,
    server: Arc<Endpoint>,
    client: Client,
    paused: Arc<AtomicBool>,
    resume: Arc<Notify>,
    pumps: Vec<rt::TaskHandle<()>>,
}

impl Pair {
    fn new(owner: Arc<Owner>) -> Self {
        let (caller, mut requests) = Endpoint::new(None, 77).unwrap();
        let (server, mut responses) = Endpoint::new(Some(owner), 77).unwrap();
        let weak_server = Arc::downgrade(&server);
        let weak_caller = Arc::downgrade(&caller);
        let paused = Arc::new(AtomicBool::new(false));
        let resume = Arc::new(Notify::new());
        let pause = paused.clone();
        let notification = resume.clone();
        let request_pump = rt::spawn(async move {
            while let Some(bytes) = requests.recv().await {
                let Some(server) = weak_server.upgrade() else {
                    break;
                };
                if server.receive(bytes).is_err() {
                    break;
                }
            }
        });
        let response_pump = rt::spawn(async move {
            while let Some(bytes) = responses.recv().await {
                loop {
                    let resumed = notification.notified();
                    if !pause.load(Ordering::SeqCst) {
                        break;
                    }
                    resumed.await;
                }
                let Some(caller) = weak_caller.upgrade() else {
                    break;
                };
                if caller.receive(bytes).is_err() {
                    break;
                }
            }
        });
        let client = Client::port(caller.clone());
        Self {
            caller,
            server,
            client,
            paused,
            resume,
            pumps: vec![request_pump, response_pump],
        }
    }
    fn unpause(&self) {
        self.paused.store(false, Ordering::SeqCst);
        self.resume.notify_waiters();
    }
    async fn close(self) {
        self.caller.peer_lost();
        self.server.peer_lost();
        self.unpause();
        for pump in self.pumps {
            let _ = pump.cancel_and_wait().await;
        }
    }
}

#[tokio::test]
async fn committed_write_with_lost_receipt_is_unknown_and_never_automatically_resent() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let pair = Pair::new(owner.clone());
    let session = UiSession::create("local".into()).await.unwrap();
    assert!(session.attach(1, pair.client.clone()).await.unwrap());
    until(&mut session.states(), |s| s.phase == UiPhase::Ready).await;
    pair.paused.store(true, Ordering::SeqCst);
    let writer = session.clone();
    let result = tokio::spawn(async move { writer.add("uncertain".into(), 9).await });
    tokio::time::timeout(Duration::from_secs(3), async {
        while owner.query(0).await.unwrap().revision == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    pair.caller.peer_lost();
    pair.server.peer_lost();
    assert_eq!(result.await.unwrap().unwrap_err().code, "OutcomeUnknown");
    let reconnect = until(&mut session.states(), |s| {
        s.needs_connection && s.connection_request > 1
    })
    .await;
    assert_eq!(reconnect.last_outcome, UiOutcome::OutcomeUnknown);
    assert_eq!(reconnect.last_command_id, "uncertain");
    assert!(
        session
            .attach(reconnect.connection_request, Client::direct(owner.clone()))
            .await
            .unwrap()
    );
    let state = until(&mut session.states(), |s| s.phase == UiPhase::Ready).await;
    assert_eq!(state.last_outcome, UiOutcome::OutcomeUnknown);
    assert_eq!(state.snapshot.unwrap().value, 9);
    session.query().await.unwrap();
    assert_eq!(
        session.states().next().await.unwrap().last_outcome,
        UiOutcome::OutcomeUnknown
    );
    assert_eq!(owner.query(0).await.unwrap().revision, 1);
    // Only an explicit retry with the original ID calls Add again; persistent deduplication returns the original receipt.
    assert_eq!(
        session.add("uncertain".into(), 9).await.unwrap().revision,
        1
    );
    assert_eq!(
        session.states().next().await.unwrap().last_outcome,
        UiOutcome::Success
    );
    session.close().await.unwrap();
    pair.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn close_waits_for_watch_cancel_cleanup_and_all_inflight_commands() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let pair = Pair::new(owner.clone());
    let session = UiSession::create("local".into()).await.unwrap();
    session.attach(1, pair.client.clone()).await.unwrap();
    until(&mut session.states(), |s| s.phase == UiPhase::Ready).await;
    let pending_session = session.clone();
    let query = tokio::spawn(async move { pending_session.query_with_delay(5000, 10000).await });
    until(&mut session.states(), |s| s.pending == 1).await;
    pair.paused.store(true, Ordering::SeqCst);
    let closing_session = session.clone();
    let closing = tokio::spawn(async move { closing_session.close().await });
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert!(
        !closing.is_finished(),
        "close must wait for the held Rust cancellation ACK"
    );
    pair.unpause();
    tokio::time::timeout(Duration::from_secs(3), closing)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(query.await.unwrap().is_err());
    assert_eq!(pair.client.stats.calls.load(Ordering::Relaxed), 0);
    assert_eq!(pair.client.stats.watches.load(Ordering::Relaxed), 0);
    assert_eq!(owner.stats.watches.load(Ordering::Relaxed), 0);
    assert_eq!(
        session.states().next().await.unwrap().phase,
        UiPhase::Closed
    );
    pair.close().await;
    owner.close().await.unwrap();
}
