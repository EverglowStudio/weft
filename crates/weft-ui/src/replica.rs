//! Shared UI actor for the independent sync experiment; borrows a client and owns only its commands and subscriptions.
use crate::{CancelOnDrop, UiError, UiPhase};
use futures::{StreamExt, stream::FuturesUnordered};
use std::{sync::Arc, time::Duration};
use tokio::sync::{mpsc, oneshot, watch};
use uniffi_core::async_runtime::{self as rt, BoxFuture, BoxStream, CancellationToken};
use weft_core::{
    client::Client,
    proto::weft::v1::{ReplicaSnapshot, SyncConfigRequest, SyncStatus},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplicaUiOutcome {
    Idle,
    LocalPersisted,
    PeerConfigured,
    Failure,
    OutcomeUnknown,
}

#[derive(Clone, Debug)]
pub struct ReplicaUiState {
    pub sequence: u64,
    pub workspace_id: String,
    pub phase: UiPhase,
    pub snapshot: Option<ReplicaSnapshot>,
    pub pending: u32,
    pub sync_status: Option<SyncStatus>,
    pub error: Option<UiError>,
    pub last_operation_id: String,
    pub outcome: ReplicaUiOutcome,
}

pub struct ReplicaUiSession {
    inbox: mpsc::Sender<Input>,
    state: watch::Receiver<ReplicaUiState>,
    stop: CancellationToken,
    done: watch::Receiver<Option<Result<(), UiError>>>,
}

enum Command {
    Add(String, i64),
    Configure(SyncConfigRequest),
}
struct Input {
    command: Command,
    cancel: CancellationToken,
    reply: oneshot::Sender<Result<(), UiError>>,
}
enum Value {
    Snapshot(ReplicaSnapshot),
    Sync(SyncStatus),
}
struct Update {
    kind: usize,
    result: Result<Value, UiError>,
    exhausted: bool,
}
struct Completion {
    result: Result<Value, UiError>,
    reply: oneshot::Sender<Result<(), UiError>>,
    write: bool,
}

impl ReplicaUiSession {
    pub async fn create(client: Client, workspace_id: String) -> Result<Arc<Self>, UiError> {
        if workspace_id.trim().is_empty() {
            return Err(UiError::new("InvalidArgument", "工作区不能为空"));
        }
        let state = ReplicaUiState {
            sequence: 1,
            workspace_id,
            phase: UiPhase::Connecting,
            snapshot: None,
            pending: 0,
            sync_status: None,
            error: None,
            last_operation_id: String::new(),
            outcome: ReplicaUiOutcome::Idle,
        };
        let (publish, state_rx) = watch::channel(state.clone());
        let (inbox, receive) = mpsc::channel(8);
        let (done_tx, done) = watch::channel(None);
        let stop = CancellationToken::new();
        let actor = Actor {
            client,
            state,
            publish,
            inbox: receive,
            stop: stop.clone(),
            jobs: FuturesUnordered::new(),
            healthy: [false; 2],
            exhausted: [false; 2],
            watch_errors: [None, None],
            command_error: None,
            last_delta: None,
        };
        let task = weft_core::spawn(actor.run());
        weft_core::spawn(async move {
            let result = task
                .wait()
                .await
                .map_err(task_error)
                .and_then(|value| value);
            done_tx.send_replace(Some(result));
        });
        Ok(Arc::new(Self {
            inbox,
            state: state_rx,
            stop,
            done,
        }))
    }

    /// Each generated reader is independent; slow readers coalesce snapshots, and cancellation does not affect the actor.
    pub fn states(&self) -> BoxStream<'static, ReplicaUiState> {
        let mut state = self.state.clone();
        Box::pin(async_stream::stream! {
            loop {
                let value = state.borrow_and_update().clone();
                let closed = value.phase == UiPhase::Closed;
                yield value;
                if closed || state.changed().await.is_err() { break; }
            }
        })
    }
    pub async fn add(&self, operation_id: String, delta: i64) -> Result<(), UiError> {
        self.command(Command::Add(operation_id, delta)).await
    }
    pub async fn configure_peer(
        &self,
        base_url: String,
        trusted_cert_pem: String,
        bearer_token: String,
        enabled: bool,
    ) -> Result<(), UiError> {
        let workspace_id = self.state.borrow().workspace_id.clone();
        self.command(Command::Configure(SyncConfigRequest {
            workspace_id,
            base_url,
            trusted_cert_pem,
            bearer_token,
            enabled,
            ..Default::default()
        }))
        .await
    }
    async fn command(&self, command: Command) -> Result<(), UiError> {
        let cancel = CancelOnDrop(CancellationToken::new());
        let (reply, receive) = oneshot::channel();
        tokio::select! {
            biased;
            _ = self.stop.cancelled() => return Err(UiError::closed()),
            result = self.inbox.send(Input { command, cancel: cancel.0.clone(), reply }) => result.map_err(|_| UiError::closed())?,
        }
        receive.await.unwrap_or_else(|_| Err(UiError::closed()))
    }
    /// Concurrent/repeated close calls all wait for this session's CallContext cleanup without closing the borrowed client.
    pub async fn close(&self) -> Result<(), UiError> {
        self.stop.cancel();
        let mut done = self.done.clone();
        loop {
            if let Some(result) = done.borrow_and_update().clone() {
                return result;
            }
            done.changed()
                .await
                .map_err(|_| UiError::new("Internal", "同步 UI 任务意外退出"))?;
        }
    }
}
impl Drop for ReplicaUiSession {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

struct Actor {
    client: Client,
    state: ReplicaUiState,
    publish: watch::Sender<ReplicaUiState>,
    inbox: mpsc::Receiver<Input>,
    stop: CancellationToken,
    jobs: FuturesUnordered<BoxFuture<'static, Completion>>,
    healthy: [bool; 2],
    exhausted: [bool; 2],
    watch_errors: [Option<UiError>; 2],
    command_error: Option<UiError>,
    last_delta: Option<i64>,
}
impl Actor {
    async fn run(mut self) -> Result<(), UiError> {
        let client_lifetime = self.client.lifetime();
        let (tx, mut updates) = mpsc::channel(8);
        let mut observers = Vec::new();
        for kind in 0..2 {
            observers.push(weft_core::spawn(observe(
                self.client.clone(),
                self.state.workspace_id.clone(),
                kind,
                tx.clone(),
                self.stop.clone(),
            )));
        }
        drop(tx);
        loop {
            tokio::select! {
                biased;
                _ = self.stop.cancelled() => break,
                // The shared client's cancellation signal announces parent connection retirement; no UI child-session registry is needed.
                _ = client_lifetime.cancelled() => break,
                Some(done) = self.jobs.next(), if !self.jobs.is_empty() => self.complete(done),
                Some(update) = updates.recv() => self.update(update),
                input = self.inbox.recv() => match input { Some(input) => self.start(input), None => break },
            }
        }
        self.stop.cancel();
        self.inbox.close();
        while let Some(input) = self.inbox.recv().await {
            let _ = input.reply.send(Err(UiError::closed()));
        }
        // Wait for the observer to exit its own CallContext, including protocol cancellation registered by drop(stream).
        let mut cleanup_error = None;
        for task in observers {
            if let Err(error) = task.wait().await {
                cleanup_error.get_or_insert_with(|| task_error(error));
            }
        }
        while let Some(done) = self.jobs.next().await {
            self.complete(done);
        }
        self.state.phase = UiPhase::Closed;
        self.emit();
        cleanup_error.map_or(Ok(()), Err)
    }
    fn emit(&mut self) {
        self.state.sequence += 1;
        self.state.error = self
            .command_error
            .clone()
            .or_else(|| self.watch_errors.iter().find_map(Clone::clone));
        self.publish.send_replace(self.state.clone());
    }
    fn merge(&mut self, value: ReplicaSnapshot, authoritative: bool) {
        if let Some(old) = &self.state.snapshot {
            if old.replica_id == value.replica_id {
                if value.head < old.head {
                    return;
                }
            } else if !authoritative {
                return;
            }
        }
        self.state.snapshot = Some(value);
    }
    fn update(&mut self, update: Update) {
        self.exhausted[update.kind] = update.exhausted;
        match update.result {
            Ok(value) => {
                self.healthy[update.kind] = true;
                self.watch_errors[update.kind] = None;
                match value {
                    Value::Snapshot(value) => self.merge(value, true),
                    Value::Sync(value) => self.state.sync_status = Some(value),
                }
            }
            Err(error) => {
                self.healthy[update.kind] = false;
                self.watch_errors[update.kind] = Some(error);
            }
        }
        self.state.phase = if self.exhausted.iter().any(|value| *value) {
            UiPhase::Disconnected
        } else if self.healthy.iter().all(|value| *value) {
            UiPhase::Ready
        } else if self.watch_errors.iter().any(Option::is_some) {
            UiPhase::Reconnecting
        } else {
            UiPhase::Connecting
        };
        self.emit();
    }
    fn start(&mut self, input: Input) {
        let rejection = if input.cancel.is_cancelled() {
            Some(UiError::cancelled())
        } else if self.state.pending != 0 {
            Some(UiError::new(
                "ResourceExhausted",
                "上一条同步实验命令尚未结束",
            ))
        } else if let Command::Add(id, delta) = &input.command {
            if self.state.outcome == ReplicaUiOutcome::OutcomeUnknown
                && (id != &self.state.last_operation_id || Some(*delta) != self.last_delta)
            {
                Some(UiError::unknown(
                    "上一条写入结果不确定；请显式使用原 operation ID 与原 delta 重试",
                ))
            } else {
                None
            }
        } else {
            None
        };
        if let Some(error) = rejection {
            if self.state.outcome != ReplicaUiOutcome::OutcomeUnknown {
                self.command_error = Some(error.clone());
            }
            self.emit();
            let _ = input.reply.send(Err(error));
            return;
        }
        let write = matches!(&input.command, Command::Add(..));
        if let Command::Add(id, delta) = &input.command {
            self.state.last_operation_id = id.clone();
            self.last_delta = Some(*delta);
        }
        if write || self.state.outcome != ReplicaUiOutcome::OutcomeUnknown {
            self.command_error = None;
            self.state.outcome = ReplicaUiOutcome::Idle;
        }
        self.state.pending = 1;
        self.emit();
        let client = self.client.clone();
        let workspace = self.state.workspace_id.clone();
        let stop = self.stop.clone();
        let task = weft_core::spawn(async move {
            let interrupted = || {
                if write {
                    UiError::unknown("写入中断；请保留原 operation ID，仅显式重试")
                } else {
                    UiError::cancelled()
                }
            };
            tokio::select! {
                biased;
                _ = stop.cancelled() => Err(interrupted()),
                _ = input.cancel.cancelled() => Err(interrupted()),
                result = async {
                    match input.command {
                        Command::Add(id, delta) => client.replica_add(&workspace, id, delta).await.map(Value::Snapshot).map_err(UiError::write),
                        // Configuration errors may contain addresses or credentials; publish only a stable error code and fixed guidance.
                        Command::Configure(config) => client.sync_configure(config).await.map(Value::Sync).map_err(|error| {
                            let mut error = UiError::from(error);
                            error.message = "节点同步配置失败；请检查本地权限、HTTPS 地址、证书和令牌".into(); error
                        }),
                    }
                } => result,
            }
        });
        self.jobs.push(Box::pin(async move {
            let result = task
                .wait()
                .await
                .map_err(|error| {
                    if write {
                        UiError::unknown(error.to_string())
                    } else {
                        task_error(error)
                    }
                })
                .and_then(|value| value);
            Completion {
                result,
                reply: input.reply,
                write,
            }
        }));
    }
    fn complete(&mut self, done: Completion) {
        self.state.pending = 0;
        let preserve_unknown =
            !done.write && self.state.outcome == ReplicaUiOutcome::OutcomeUnknown;
        match &done.result {
            Ok(value) => {
                match value {
                    Value::Snapshot(value) => self.merge(value.clone(), false),
                    // Configuration receipts have no version and must not overwrite Live state that may have arrived first.
                    // Only the observer's ordered state stream updates sync progress.
                    Value::Sync(_) => {}
                }
                if !preserve_unknown {
                    self.state.outcome = if done.write {
                        ReplicaUiOutcome::LocalPersisted
                    } else {
                        ReplicaUiOutcome::PeerConfigured
                    };
                    self.command_error = None;
                }
            }
            Err(error) if !preserve_unknown => {
                self.state.outcome = if error.code == "OutcomeUnknown" {
                    ReplicaUiOutcome::OutcomeUnknown
                } else {
                    ReplicaUiOutcome::Failure
                };
                self.command_error = Some(error.clone());
            }
            Err(_) => {}
        }
        self.emit();
        let _ = done.reply.send(done.result.map(|_| ()));
    }
}

async fn observe(
    client: Client,
    workspace: String,
    kind: usize,
    tx: mpsc::Sender<Update>,
    stop: CancellationToken,
) {
    let mut failures: u32 = 0;
    loop {
        if stop.is_cancelled() {
            return;
        }
        // Each attempt must finish its CallContext cleanup before the next subscription can be created.
        let task = weft_core::spawn(observe_once(
            client.clone(),
            workspace.clone(),
            kind,
            tx.clone(),
            stop.clone(),
        ));
        let (error, items) = match task.wait().await {
            Ok(Some(result)) => result,
            Ok(None) => return,
            Err(error) => (task_error(error), 0),
        };
        // The first item/initial query does not reset the failure count, avoiding endless rapid reconnects that immediately fail.
        if items > (if kind == 0 { 2 } else { 1 }) {
            failures = 0;
        }
        failures += 1;
        let exhausted = failures > 6;
        tokio::select! { biased; _ = stop.cancelled() => return,
            result = tx.send(Update { kind, result: Err(error), exhausted }) => if result.is_err() { return; }
        }
        if exhausted {
            return;
        }
        tokio::select! { biased; _ = stop.cancelled() => return,
            _ = rt::sleep(Duration::from_millis(250 * (1_u64 << (failures - 1).min(4)))) => {}
        }
    }
}

async fn observe_once(
    client: Client,
    workspace: String,
    kind: usize,
    tx: mpsc::Sender<Update>,
    stop: CancellationToken,
) -> Option<(UiError, u64)> {
    let source: BoxStream<'static, Result<Value, UiError>> = if kind == 0 {
        Box::pin(async_stream::stream! {
            match client.replica_query(&workspace).await {
                Ok(value) => yield Ok(Value::Snapshot(value)),
                Err(error) => { yield Err(error.into()); return; }
            }
            let mut stream = client.replica_watch(&workspace);
            while let Some(item) = stream.next().await { yield item.map(Value::Snapshot).map_err(Into::into); }
        })
    } else {
        Box::pin(
            client
                .sync_watch(&workspace)
                .map(|item| item.map(Value::Sync).map_err(Into::into)),
        )
    };
    let mut source = source;
    let mut items = 0_u64;
    loop {
        let next = tokio::select! { biased; _ = stop.cancelled() => return None, value = source.next() => value };
        match next {
            Some(Ok(value)) => {
                items = items.saturating_add(1);
                let update = Update {
                    kind,
                    result: Ok(value),
                    exhausted: false,
                };
                tokio::select! { biased; _ = stop.cancelled() => return None,
                    result = tx.send(update) => if result.is_err() { return None; }
                }
            }
            Some(Err(error)) => return Some((error, items)),
            None => return Some((UiError::new("Unavailable", "节点状态订阅结束"), items)),
        }
    }
}
fn task_error(error: rt::TaskError) -> UiError {
    UiError::new("Internal", error.to_string())
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use weft_core::service::Owner;

    async fn until(
        session: &ReplicaUiSession,
        predicate: impl Fn(&ReplicaUiState) -> bool,
    ) -> ReplicaUiState {
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut states = session.states();
            loop {
                let state = states.next().await.expect("状态流不能提前结束");
                if predicate(&state) {
                    return state;
                }
            }
        })
        .await
        .expect("等待状态超时")
    }

    #[tokio::test]
    async fn close_releases_only_own_subscriptions_and_counter_stays_independent() {
        let owner = Owner::open("sqlite::memory:").await.unwrap();
        let client = Client::direct(owner.clone());
        let mut counter = client.watch(0, 0);
        assert_eq!(counter.next().await.unwrap().unwrap().value, 0);
        let first = ReplicaUiSession::create(client.clone(), "lan-demo".into())
            .await
            .unwrap();
        let second = ReplicaUiSession::create(client.clone(), "lan-demo".into())
            .await
            .unwrap();
        until(&first, |state| state.phase == UiPhase::Ready).await;
        until(&second, |state| state.phase == UiPhase::Ready).await;
        let mut cancelled_reader = first.states();
        cancelled_reader.next().await.unwrap();
        drop(cancelled_reader);
        first
            .add("large".into(), 9_007_199_254_740_993)
            .await
            .unwrap();
        until(&second, |state| {
            state
                .snapshot
                .as_ref()
                .is_some_and(|snapshot| snapshot.total == "9007199254740993")
        })
        .await;
        let (a, b) = tokio::join!(first.close(), first.close());
        a.unwrap();
        b.unwrap();
        assert_eq!(first.state.borrow().phase, UiPhase::Closed);
        assert!(
            !client
                .stats
                .closed
                .load(std::sync::atomic::Ordering::Relaxed)
        );
        second.add("after-close".into(), -1).await.unwrap();
        assert_eq!(
            client.replica_query("lan-demo").await.unwrap().total,
            "9007199254740992"
        );
        assert_eq!(client.query(0, 0).await.unwrap().value, 0);
        client.add("counter-only".into(), 3).await.unwrap();
        assert_eq!(counter.next().await.unwrap().unwrap().value, 3);
        second.close().await.unwrap();
        drop(counter);
        assert_eq!(
            client
                .stats
                .calls
                .load(std::sync::atomic::Ordering::Relaxed),
            0
        );
        assert_eq!(
            owner
                .stats
                .watches
                .load(std::sync::atomic::Ordering::Relaxed),
            0
        );
        client.close().await;
        owner.close().await.unwrap();
    }

    #[tokio::test]
    async fn duplicate_and_conflicting_operations_are_reported_by_rust_state() {
        let owner = Owner::open("sqlite::memory:").await.unwrap();
        let client = Client::direct(owner.clone());
        let session = ReplicaUiSession::create(client.clone(), "lan-demo".into())
            .await
            .unwrap();
        until(&session, |state| state.phase == UiPhase::Ready).await;
        session.add("same-id".into(), 5).await.unwrap();
        session.add("same-id".into(), 5).await.unwrap();
        let state = session.state.borrow().clone();
        assert_eq!(state.snapshot.unwrap().total, "5");
        assert_eq!(state.outcome, ReplicaUiOutcome::LocalPersisted);
        assert_eq!(state.pending, 0);
        assert!(session.add("same-id".into(), 6).await.is_err());
        let state = session.state.borrow().clone();
        assert_eq!(state.outcome, ReplicaUiOutcome::Failure);
        assert_eq!(state.last_operation_id, "same-id");
        assert_eq!(state.snapshot.unwrap().total, "5");
        session.close().await.unwrap();
        client.close().await;
        owner.close().await.unwrap();
    }

    #[tokio::test]
    async fn borrowed_client_close_drains_pending_write_and_never_restarts_observers() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use tokio::sync::Notify;
        use weft_core::port::Endpoint;

        let owner = Owner::open("sqlite::memory:").await.unwrap();
        let (caller, mut requests) = Endpoint::new(None, 81).unwrap();
        let (server, mut responses) = Endpoint::new(Some(owner.clone()), 81).unwrap();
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
        let client = Client::port(caller.clone());
        let session = ReplicaUiSession::create(client.clone(), "lan-demo".into())
            .await
            .unwrap();
        until(&session, |state| state.phase == UiPhase::Ready).await;
        // Allow a real server commit but withhold the receipt, ensuring Add is still in flight when the parent connection closes.
        paused.store(true, Ordering::SeqCst);
        let writer = session.clone();
        let pending = tokio::spawn(async move { writer.add("parent-close".into(), 9).await });
        until(&session, |state| state.pending == 1).await;
        tokio::time::timeout(Duration::from_secs(5), async {
            while owner.replica_query("lan-demo").await.unwrap().total != "9" {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let lifetime = client.lifetime();
        let closing_client = client.clone();
        let closing = tokio::spawn(async move { closing_client.close().await });
        lifetime.cancelled().await;
        // Release the old receipt and protocol cancellation acknowledgement to verify that close waits for normal cleanup rather than escaping via timeout.
        paused.store(false, Ordering::SeqCst);
        resume.notify_waiters();
        assert!(
            tokio::time::timeout(Duration::from_secs(5), closing)
                .await
                .unwrap()
                .unwrap()
        );
        let closed = until(&session, |state| state.phase == UiPhase::Closed).await;
        assert_eq!(pending.await.unwrap().unwrap_err().code, "OutcomeUnknown");
        assert_eq!(closed.pending, 0);
        assert_eq!(closed.last_operation_id, "parent-close");
        assert_eq!(closed.outcome, ReplicaUiOutcome::OutcomeUnknown);
        assert_eq!(client.stats.calls.load(Ordering::Relaxed), 0);
        assert_eq!(client.stats.watches.load(Ordering::Relaxed), 0);
        assert_eq!(owner.stats.watches.load(Ordering::Relaxed), 0);
        assert_eq!(caller.active_calls(), 0);
        assert_eq!(caller.active_watches(), 0);
        let mut states = session.states();
        assert_eq!(states.next().await.unwrap().phase, UiPhase::Closed);
        assert!(states.next().await.is_none());
        let sent = caller.stats.sent.load(Ordering::Relaxed);
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert_eq!(session.state.borrow().sequence, closed.sequence);
        assert_eq!(caller.stats.sent.load(Ordering::Relaxed), sent);
        assert_eq!(client.stats.watches.load(Ordering::Relaxed), 0);
        assert!(client.replica_watch("lan-demo").next().await.is_none());
        assert_eq!(caller.stats.sent.load(Ordering::Relaxed), sent);
        assert_eq!(
            session.add("after-close".into(), 1).await.unwrap_err().code,
            "Closed"
        );
        assert_eq!(owner.replica_query("lan-demo").await.unwrap().total, "9");
        session.close().await.unwrap();
        caller.peer_lost();
        server.peer_lost();
        let _ = request_pump.cancel_and_wait().await;
        let _ = response_pump.cancel_and_wait().await;
        owner.close().await.unwrap();
    }
}
