#![cfg(not(target_arch = "wasm32"))]

use futures::StreamExt;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::Notify;
use weft_core::{
    client::Client,
    port::Endpoint,
    proto::weft::documents::v1::{DocumentKey, EditRequest, ImportRequest, PageRequest},
    service::Owner,
};
use weft_ui::{
    UiPhase,
    documents::{DocumentUiOutcome, DocumentUiSession, DocumentUiState},
};

fn key(app: &str) -> DocumentKey {
    DocumentKey {
        app_id: app.into(),
        workspace_id: "shared-space".into(),
        document_id: "共享文档.md".into(),
        ..Default::default()
    }
}
async fn until(
    session: &DocumentUiSession,
    predicate: impl Fn(&DocumentUiState) -> bool,
) -> DocumentUiState {
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut states = session.states();
        loop {
            let state = states.next().await.expect("状态流提前结束");
            if predicate(&state) {
                return state;
            }
        }
    })
    .await
    .expect("等待文档状态超时")
}
async fn ready(session: &DocumentUiSession) -> DocumentUiState {
    until(session, |state| state.phase == UiPhase::Ready).await
}
async fn current(session: &DocumentUiSession) -> DocumentUiState {
    session.states().next().await.unwrap()
}

#[tokio::test]
async fn same_client_two_sessions_observe_edits_and_close_independently() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(owner.clone());
    let first = DocumentUiSession::create(client.clone(), key("aster"))
        .await
        .unwrap();
    let second = DocumentUiSession::create(client.clone(), key("aster"))
        .await
        .unwrap();
    ready(&first).await;
    ready(&second).await;
    let independent = DocumentUiSession::create(client.clone(), key("trove"))
        .await
        .unwrap();
    let untouched = ready(&independent).await.snapshot.unwrap();
    let mut dropped_reader = first.states();
    dropped_reader.next().await.unwrap();
    drop(dropped_reader);
    first
        .edit("first".into(), "标题".into(), "正文 🦀".into())
        .await
        .unwrap();
    let observed = until(&second, |s| {
        s.snapshot.as_ref().is_some_and(|v| v.text == "正文 🦀")
    })
    .await;
    assert_eq!(observed.pending, 0);
    assert_eq!(observed.outcome, DocumentUiOutcome::Idle);
    assert!(
        observed.last_ack.is_none(),
        "其他会话观察到文本不代表自己收到 ACK"
    );
    let own = current(&first).await;
    assert_eq!(own.outcome, DocumentUiOutcome::Acknowledged);
    assert!(own.last_ack.as_ref().unwrap().durable);
    assert!(own.last_ack.as_ref().unwrap().applied);
    let (a, b) = tokio::join!(first.close(), first.close());
    a.unwrap();
    b.unwrap();
    assert_eq!(current(&first).await.phase, UiPhase::Closed);
    assert!(!client.stats.closed.load(Ordering::Relaxed));
    second
        .edit("second".into(), "标题 2".into(), "继续编辑".into())
        .await
        .unwrap();
    assert_eq!(
        client.doc_query(key("aster")).await.unwrap().text,
        "继续编辑"
    );
    let unchanged = client.doc_query(key("trove")).await.unwrap();
    assert_eq!(unchanged.head, untouched.head);
    assert_eq!(unchanged.version, untouched.version);
    assert_eq!(unchanged.text, untouched.text);
    assert_eq!(current(&independent).await.phase, UiPhase::Ready);
    let mut final_reader = first.states();
    assert_eq!(final_reader.next().await.unwrap().phase, UiPhase::Closed);
    assert!(final_reader.next().await.is_none());
    second.close().await.unwrap();
    independent.close().await.unwrap();
    assert_eq!(client.stats.watches.load(Ordering::Relaxed), 0);
    assert_eq!(owner.stats.watches.load(Ordering::Relaxed), 0);
    assert_eq!(client.stats.calls.load(Ordering::Relaxed), 0);
    client.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn explicit_draft_version_conflicts_even_after_new_snapshot_arrives() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(owner.clone());
    let first = DocumentUiSession::create(client.clone(), key("aster"))
        .await
        .unwrap();
    let second = DocumentUiSession::create(client.clone(), key("aster"))
        .await
        .unwrap();
    let draft_version = ready(&first).await.snapshot.unwrap().version;
    ready(&second).await;
    second
        .edit("winner".into(), "另一标题".into(), "另一编辑".into())
        .await
        .unwrap();
    until(&first, |s| {
        s.snapshot.as_ref().is_some_and(|v| v.text == "另一编辑")
    })
    .await;
    let err = first
        .edit_expected(
            "stale-draft".into(),
            draft_version,
            "旧标题".into(),
            "旧草稿".into(),
        )
        .await
        .unwrap_err();
    assert_eq!(err.code, "Conflict");
    let state = current(&first).await;
    assert_eq!(state.outcome, DocumentUiOutcome::Conflict);
    assert_eq!(state.last_command_id, "stale-draft");
    assert_eq!(state.snapshot.unwrap().text, "另一编辑");
    assert_eq!(
        client.doc_query(key("aster")).await.unwrap().text,
        "另一编辑"
    );
    assert!(state.last_ack.is_none());
    assert_eq!(state.pending, 0);
    first.close().await.unwrap();
    second.close().await.unwrap();
    client.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn duplicate_reuses_original_version_and_changed_payload_conflicts() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(owner.clone());
    let session = DocumentUiSession::create(client.clone(), key("aster"))
        .await
        .unwrap();
    let base = ready(&session).await.snapshot.unwrap().version;
    session
        .edit("same-id".into(), "title".into(), "one".into())
        .await
        .unwrap();
    let head = current(&session).await.snapshot.unwrap().head;
    session
        .edit("same-id".into(), "title".into(), "one".into())
        .await
        .unwrap();
    let repeated = current(&session).await;
    assert!(repeated.last_ack.unwrap().duplicate);
    assert_eq!(repeated.snapshot.unwrap().head, head);
    assert_eq!(repeated.last_expected_version.unwrap().len(), base.len());
    assert_eq!(
        session
            .edit("same-id".into(), "title".into(), "different".into())
            .await
            .unwrap_err()
            .code,
        "Conflict"
    );
    assert_eq!(current(&session).await.outcome, DocumentUiOutcome::Conflict);
    assert_eq!(client.doc_query(key("aster")).await.unwrap().text, "one");
    session.close().await.unwrap();
    client.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn application_namespaces_isolate_same_document_and_command_ids() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(owner.clone());
    let trove = DocumentUiSession::create(client.clone(), key("trove"))
        .await
        .unwrap();
    let aster = DocumentUiSession::create(client.clone(), key("aster"))
        .await
        .unwrap();
    ready(&trove).await;
    ready(&aster).await;
    trove
        .edit("same-id".into(), "文件".into(), "Trove".into())
        .await
        .unwrap();
    aster
        .edit("same-id".into(), "文档".into(), "Aster".into())
        .await
        .unwrap();
    assert_eq!(client.doc_query(key("trove")).await.unwrap().text, "Trove");
    assert_eq!(client.doc_query(key("aster")).await.unwrap().text, "Aster");
    trove.close().await.unwrap();
    aster
        .edit("next".into(), "文档".into(), "Aster 2".into())
        .await
        .unwrap();
    aster.close().await.unwrap();
    client.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn durable_missing_cause_is_not_reported_as_applied_or_local_command_success() {
    let source = Owner::open("sqlite::memory:").await.unwrap();
    let target = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(target.clone());
    let session = DocumentUiSession::create(client.clone(), key("aster"))
        .await
        .unwrap();
    ready(&session).await;
    let mut version = source.doc_query(key("aster")).await.unwrap().version;
    for (command_id, text) in [("cause", "a"), ("child", "ab")] {
        let ack = source
            .doc_edit(EditRequest {
                key: Some(key("aster")).into(),
                command_id: command_id.into(),
                expected_version: version,
                title: "title".into(),
                text: text.into(),
                ..Default::default()
            })
            .await
            .unwrap();
        version = ack.snapshot.as_option().unwrap().version.clone();
    }
    let page = source
        .doc_page(PageRequest {
            key: Some(key("aster")).into(),
            after: 0,
            limit: 64,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(page.updates.len(), 2);
    let import = |index: usize| ImportRequest {
        key: Some(key("aster")).into(),
        batch_id: page.updates[index].batch_id.clone(),
        update: page.updates[index].update.clone(),
        schema_version: 1,
        ..Default::default()
    };
    let pending = client.doc_import(import(1)).await.unwrap();
    assert!(pending.durable);
    assert!(!pending.applied);
    let state = until(&session, |s| {
        s.snapshot.as_ref().is_some_and(|v| v.pending > 0)
    })
    .await;
    assert_eq!(state.pending, 0, "UI 命令 pending 与缺因果 pending 不同");
    assert_eq!(state.outcome, DocumentUiOutcome::Idle);
    assert!(state.last_ack.is_none());
    let cause = client.doc_import(import(0)).await.unwrap();
    assert!(cause.durable && cause.applied);
    until(&session, |s| {
        s.snapshot
            .as_ref()
            .is_some_and(|v| v.text == "ab" && v.pending == 0)
    })
    .await;
    session.close().await.unwrap();
    client.close().await;
    source.close().await.unwrap();
    target.close().await.unwrap();
}

/// A real Connect/Port byte bridge; pause only responses to create a committed write with an unknown receipt outcome.
struct Bridge {
    caller: Arc<Endpoint>,
    server: Arc<Endpoint>,
    paused: Arc<AtomicBool>,
    resume: Arc<Notify>,
    pumps: Vec<uniffi_core::async_runtime::TaskHandle<()>>,
}
impl Bridge {
    fn new(owner: Arc<Owner>, generation: u32) -> Self {
        let (caller, mut requests) = Endpoint::new(None, generation).unwrap();
        let (server, mut responses) = Endpoint::new(Some(owner), generation).unwrap();
        let weak_server = Arc::downgrade(&server);
        let request_pump = weft_core::spawn(async move {
            while let Some(bytes) = requests.recv().await {
                let Some(server) = weak_server.upgrade() else {
                    break;
                };
                if server.receive(bytes).is_err() {
                    break;
                }
            }
        });
        let paused = Arc::new(AtomicBool::new(false));
        let resume = Arc::new(Notify::new());
        let pause = paused.clone();
        let resumed = resume.clone();
        let weak_caller = Arc::downgrade(&caller);
        let response_pump = weft_core::spawn(async move {
            while let Some(bytes) = responses.recv().await {
                loop {
                    let notified = resumed.notified();
                    if !pause.load(Ordering::SeqCst) {
                        break;
                    }
                    notified.await;
                }
                let Some(caller) = weak_caller.upgrade() else {
                    break;
                };
                if caller.receive(bytes).is_err() {
                    break;
                }
            }
        });
        Self {
            caller,
            server,
            paused,
            resume,
            pumps: vec![request_pump, response_pump],
        }
    }
    fn unblock(&self) {
        self.paused.store(false, Ordering::SeqCst);
        self.resume.notify_waiters();
    }
    async fn close(self) {
        self.unblock();
        self.caller.peer_lost();
        self.server.peer_lost();
        for pump in self.pumps {
            let _ = pump.cancel_and_wait().await;
        }
    }
}
async fn wait_committed(owner: &Owner, text: &str) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while owner.doc_query(key("aster")).await.unwrap().text != text {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cancelled_ack_keeps_original_request_and_only_explicit_identical_retry_resolves() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let peer = Owner::open("sqlite::memory:").await.unwrap();
    for (node, command_id) in [(&owner, "local-seed"), (&peer, "peer-seed")] {
        node.doc_edit(EditRequest {
            key: Some(key("aster")).into(),
            command_id: command_id.into(),
            title: "seed".into(),
            text: command_id.into(),
            ..Default::default()
        })
        .await
        .unwrap();
    }
    let page = peer
        .doc_page(PageRequest {
            key: Some(key("aster")).into(),
            limit: 64,
            ..Default::default()
        })
        .await
        .unwrap();
    for update in page.updates {
        owner
            .doc_import(ImportRequest {
                key: Some(key("aster")).into(),
                batch_id: update.batch_id,
                update: update.update,
                schema_version: 1,
                ..Default::default()
            })
            .await
            .unwrap();
    }
    peer.close().await.unwrap();
    let bridge = Bridge::new(owner.clone(), 82);
    let client = Client::port(bridge.caller.clone());
    let session = DocumentUiSession::create(client.clone(), key("aster"))
        .await
        .unwrap();
    ready(&session).await;
    bridge.paused.store(true, Ordering::SeqCst);
    let writer = session.clone();
    let pending = tokio::spawn(async move {
        writer
            .edit("uncertain".into(), "title".into(), "committed".into())
            .await
    });
    until(&session, |s| s.pending == 1).await;
    wait_committed(&owner, "committed").await;
    assert_eq!(
        session
            .edit("busy".into(), "title".into(), "other".into())
            .await
            .unwrap_err()
            .code,
        "ResourceExhausted"
    );
    pending.abort();
    assert!(pending.await.unwrap_err().is_cancelled());
    // Wait for the outer Future to finish aborting so CancelOnDrop has cancelled the token;
    // then resume responses so the actor's prioritized cancellation branch can finish protocol cleanup.
    bridge.unblock();
    let unknown = until(&session, |s| {
        s.pending == 0 && s.outcome == DocumentUiOutcome::OutcomeUnknown
    })
    .await;
    assert_eq!(unknown.last_command_id, "uncertain");
    assert!(unknown.last_ack.is_none());
    let mut reversed = unknown.last_expected_version.clone().unwrap();
    assert_eq!(reversed.len(), 2);
    reversed.reverse();
    assert_eq!(
        session
            .edit_expected(
                "uncertain".into(),
                reversed,
                "title".into(),
                "committed".into()
            )
            .await
            .unwrap_err()
            .code,
        "OutcomeUnknown"
    );
    // After rejecting a reordered version, a normal edit must still retry the original version and receive a duplicate ACK.
    until(&session, |s| {
        s.snapshot.as_ref().is_some_and(|v| v.text == "committed")
    })
    .await;
    assert_eq!(
        current(&session).await.outcome,
        DocumentUiOutcome::OutcomeUnknown
    );
    for (id, text) in [("new-id", "committed"), ("uncertain", "changed")] {
        assert_eq!(
            session
                .edit(id.into(), "title".into(), text.into())
                .await
                .unwrap_err()
                .code,
            "OutcomeUnknown"
        );
    }
    let head = owner.doc_query(key("aster")).await.unwrap().head;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(owner.doc_query(key("aster")).await.unwrap().head, head);
    assert_eq!(current(&session).await.last_command_id, "uncertain");
    session
        .edit("uncertain".into(), "title".into(), "committed".into())
        .await
        .unwrap();
    let resolved = current(&session).await;
    assert_eq!(resolved.outcome, DocumentUiOutcome::Acknowledged);
    assert!(resolved.last_ack.unwrap().duplicate);
    assert_eq!(owner.doc_query(key("aster")).await.unwrap().head, head);
    session.close().await.unwrap();
    assert_eq!(bridge.caller.active_calls(), 0);
    assert_eq!(bridge.caller.active_watches(), 0);
    client.close().await;
    bridge.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn parent_client_close_drains_pending_edit_and_stops_automatic_recovery() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let bridge = Bridge::new(owner.clone(), 83);
    let client = Client::port(bridge.caller.clone());
    let session = DocumentUiSession::create(client.clone(), key("aster"))
        .await
        .unwrap();
    ready(&session).await;
    bridge.paused.store(true, Ordering::SeqCst);
    let writer = session.clone();
    let pending = tokio::spawn(async move {
        writer
            .edit("parent-close".into(), "title".into(), "saved".into())
            .await
    });
    until(&session, |s| s.pending == 1).await;
    wait_committed(&owner, "saved").await;
    let lifetime = client.lifetime();
    let closing_client = client.clone();
    let closing = tokio::spawn(async move { closing_client.close().await });
    lifetime.cancelled().await;
    bridge.unblock();
    assert!(
        tokio::time::timeout(Duration::from_secs(5), closing)
            .await
            .unwrap()
            .unwrap()
    );
    let closed = until(&session, |s| s.phase == UiPhase::Closed).await;
    assert_eq!(pending.await.unwrap().unwrap_err().code, "OutcomeUnknown");
    assert_eq!(closed.pending, 0);
    assert_eq!(closed.last_command_id, "parent-close");
    assert_eq!(closed.outcome, DocumentUiOutcome::OutcomeUnknown);
    assert_eq!(client.stats.calls.load(Ordering::Relaxed), 0);
    assert_eq!(client.stats.watches.load(Ordering::Relaxed), 0);
    assert_eq!(owner.stats.watches.load(Ordering::Relaxed), 0);
    assert_eq!(bridge.caller.active_calls(), 0);
    assert_eq!(bridge.caller.active_watches(), 0);
    let sent = bridge.caller.stats.sent.load(Ordering::Relaxed);
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(current(&session).await.sequence, closed.sequence);
    assert_eq!(bridge.caller.stats.sent.load(Ordering::Relaxed), sent);
    assert_eq!(
        session
            .edit("late".into(), "".into(), "".into())
            .await
            .unwrap_err()
            .code,
        "Closed"
    );
    assert_eq!(owner.doc_query(key("aster")).await.unwrap().text, "saved");
    session.close().await.unwrap();
    bridge.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn nul_key_is_rejected_before_creating_watches() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(owner.clone());
    let mut invalid = key("aster");
    invalid.document_id = "bad\0key".into();
    assert!(
        DocumentUiSession::create(client.clone(), invalid)
            .await
            .is_err()
    );
    assert_eq!(client.stats.watches.load(Ordering::Relaxed), 0);
    client.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn silent_port_watch_times_out_cleans_up_and_recovers_without_replaying_edit() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let bridge = Bridge::new(owner.clone(), 84);
    let client = Client::port(bridge.caller.clone());
    let session = DocumentUiSession::create(client.clone(), key("aster"))
        .await
        .unwrap();
    // sequence=3 means both the Query result and first Watch item have arrived, avoiding a test of only the initial Query.
    until(&session, |state| {
        state.phase == UiPhase::Ready && state.sequence >= 3
    })
    .await;
    session
        .edit("watch-seed".into(), "title".into(), "seed".into())
        .await
        .unwrap();
    let before = current(&session).await;
    assert_eq!(bridge.server.active_watches(), 1);
    assert_eq!(before.outcome, DocumentUiOutcome::Acknowledged);

    // Block only server responses, without sending EOF/RST/peer_lost. Requests still carry Cancel normally.
    bridge.paused.store(true, Ordering::SeqCst);
    let version = owner.doc_query(key("aster")).await.unwrap().version;
    let edited = owner
        .doc_edit(EditRequest {
            key: Some(key("aster")).into(),
            command_id: "other-editor".into(),
            expected_version: version,
            title: "title".into(),
            text: "changed-during-blackhole".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let committed_head = edited.snapshot.as_option().unwrap().head;

    let server = bridge.server.clone();
    let caller = bridge.caller.clone();
    let stats = client.stats.clone();
    let paused = bridge.paused.clone();
    let resume = bridge.resume.clone();
    let restore_transport = tokio::spawn(async move {
        // Resume responses only after the UI removes the old watch; the baseline without a deadline never does so.
        tokio::time::timeout(Duration::from_secs(10), async {
            while server.active_watches() != 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("静默 watch 应因空闲超时被取消");
        assert_eq!(stats.watches.load(Ordering::Relaxed), 0);
        assert_eq!(caller.active_watches(), 1, "旧订阅仍在等待协议取消确认");
        assert_eq!(
            server.active_calls(),
            0,
            "旧订阅清理前不能开始新 Query/Watch"
        );
        // Resume responses, including Cancelled, so the old CallContext can confirm cleanup before resubscribing.
        paused.store(false, Ordering::SeqCst);
        resume.notify_waiters();
    });

    let reconnecting = tokio::time::timeout(Duration::from_secs(12), async {
        let mut states = session.states();
        while let Some(state) = states.next().await {
            if state.phase == UiPhase::Reconnecting {
                return state;
            }
        }
        panic!("恢复前状态流不能结束");
    })
    .await
    .expect("静默断流不能一直显示 Ready");
    assert_eq!(reconnecting.error.as_ref().unwrap().code, "Unavailable");
    assert_eq!(reconnecting.outcome, before.outcome);
    assert_eq!(reconnecting.last_command_id, "watch-seed");
    restore_transport.await.unwrap();

    let recovered = until(&session, |state| {
        state.phase == UiPhase::Ready
            && state
                .snapshot
                .as_ref()
                .is_some_and(|value| value.text == "changed-during-blackhole")
    })
    .await;
    assert!(recovered.error.is_none());
    assert_eq!(recovered.last_command_id, "watch-seed");
    assert_eq!(recovered.outcome, DocumentUiOutcome::Acknowledged);
    assert_eq!(
        recovered.last_ack.as_ref().unwrap().batch_id,
        before.last_ack.as_ref().unwrap().batch_id
    );
    assert!(
        !recovered.last_ack.as_ref().unwrap().duplicate,
        "恢复只补读，不重发已提交编辑"
    );
    assert_eq!(
        owner.doc_query(key("aster")).await.unwrap().head,
        committed_head
    );
    // Query may publish the recovered snapshot first; wait for Watch to register again before checking resource ownership.
    tokio::time::timeout(Duration::from_secs(3), async {
        while bridge.server.active_watches() != 1
            || owner.stats.watches.load(Ordering::Relaxed) != 1
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(bridge.caller.active_watches(), 1);
    assert_eq!(owner.stats.watches.load(Ordering::Relaxed), 1);
    session.close().await.unwrap();
    assert_eq!(bridge.caller.active_calls(), 0);
    assert_eq!(bridge.server.active_calls(), 0);
    assert_eq!(owner.stats.watches.load(Ordering::Relaxed), 0);
    client.close().await;
    bridge.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn unchanged_head_heartbeats_keep_port_session_ready_past_idle_deadline() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let bridge = Bridge::new(owner.clone(), 85);
    let client = Client::port(bridge.caller.clone());
    let session = DocumentUiSession::create(client.clone(), key("aster"))
        .await
        .unwrap();
    until(&session, |state| {
        state.phase == UiPhase::Ready && state.sequence >= 3
    })
    .await;
    let mut states = session.states();
    let initial = states.next().await.unwrap();
    let snapshot = initial.snapshot.unwrap();
    let mut sequence = initial.sequence;
    // With no application writes, four real two-second heartbeats span the six-second deadline; an unchanged head must still reset it.
    for _ in 0..4 {
        let state = tokio::time::timeout(Duration::from_secs(4), states.next())
            .await
            .expect("服务端应持续发送心跳")
            .expect("心跳期间状态流不能结束");
        assert!(state.sequence > sequence);
        sequence = state.sequence;
        assert_eq!(state.phase, UiPhase::Ready);
        assert!(state.error.is_none());
        let value = state.snapshot.unwrap();
        assert_eq!(value.head, snapshot.head);
        assert_eq!(value.replica_id, snapshot.replica_id);
        assert_eq!(value.text, snapshot.text);
        assert!(value.version.is_empty());
    }
    // Closing must not wait for the next heartbeat or the full idle timeout.
    tokio::time::timeout(Duration::from_secs(2), session.close())
        .await
        .expect("取消应优先于心跳等待")
        .unwrap();
    assert_eq!(states.next().await.unwrap().phase, UiPhase::Closed);
    assert!(states.next().await.is_none());
    assert_eq!(bridge.caller.active_calls(), 0);
    assert_eq!(bridge.server.active_calls(), 0);
    assert_eq!(client.stats.watches.load(Ordering::Relaxed), 0);
    client.close().await;
    bridge.close().await;
    owner.close().await.unwrap();
}
