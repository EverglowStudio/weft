//! Document editing sessions borrow a Client and independently own bounded commands and a document watch.
use crate::{CancelOnDrop, UiError, UiPhase};
use futures::{StreamExt, stream::FuturesUnordered};
use std::{sync::Arc, time::Duration};
use tokio::sync::{mpsc, oneshot, watch};
use uniffi_core::async_runtime::{self as rt, BoxFuture, BoxStream, CancellationToken};
pub use weft_core::proto::weft::documents::v1::{
    DocumentAck, DocumentKey, DocumentSnapshot, PeerVersion as DocumentPeerVersion,
};
use weft_core::{client::Client, proto::weft::documents::v1::EditRequest};

// The server sends a heartbeat with the same head/version every two seconds; an item must arrive within three heartbeat intervals.
const WATCH_IDLE_TIMEOUT: Duration = Duration::from_secs(6);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DocumentUiOutcome {
    Idle,
    Acknowledged,
    Conflict,
    Failure,
    OutcomeUnknown,
}

#[derive(Clone, Debug)]
pub struct DocumentUiState {
    pub sequence: u64,
    pub key: DocumentKey,
    pub phase: UiPhase,
    pub snapshot: Option<DocumentSnapshot>,
    /// Commands in flight in this session; snapshot.pending counts persisted inbox batches awaiting causal dependencies.
    pub pending: u32,
    pub last_command_id: String,
    pub last_expected_version: Option<Vec<DocumentPeerVersion>>,
    pub outcome: DocumentUiOutcome,
    /// Only the original ACK proves durable/applied; watch updates do not imply a command commit outcome.
    pub last_ack: Option<DocumentAck>,
    pub error: Option<UiError>,
}

pub struct DocumentUiSession {
    inbox: mpsc::Sender<Input>,
    state: watch::Receiver<DocumentUiState>,
    stop: CancellationToken,
    done: watch::Receiver<Option<Result<(), UiError>>>,
}
#[derive(Clone)]
struct Edit {
    command_id: String,
    expected_version: Option<Vec<DocumentPeerVersion>>,
    title: String,
    text: String,
}
impl Edit {
    fn same_request(&self, other: &Self) -> bool {
        self.command_id == other.command_id
            && self.title == other.title
            && self.text == other.text
            && self.expected_version.as_ref().map(|v| version_key(v))
                == other.expected_version.as_ref().map(|v| version_key(v))
    }
}
fn version_key(version: &[DocumentPeerVersion]) -> Vec<(u64, u32)> {
    // Core requires strictly increasing order; retry comparisons must preserve it rather than accept invalid requests that become equal when sorted.
    version.iter().map(|v| (v.peer_id, v.counter)).collect()
}
struct Input {
    edit: Edit,
    cancel: CancellationToken,
    reply: oneshot::Sender<Result<(), UiError>>,
}
struct Update {
    result: Result<DocumentSnapshot, UiError>,
    exhausted: bool,
}
struct Completion {
    result: Result<DocumentAck, UiError>,
    reply: oneshot::Sender<Result<(), UiError>>,
    retry_unknown: bool,
}

impl DocumentUiSession {
    pub async fn create(client: Client, key: DocumentKey) -> Result<Arc<Self>, UiError> {
        if [&key.app_id, &key.workspace_id, &key.document_id]
            .iter()
            .any(|part| part.is_empty() || part.len() > 128 || part.contains('\0'))
        {
            return Err(UiError::new(
                "InvalidArgument",
                "文档应用、工作区和 ID 须为 1..128 UTF-8 字节且不包含 NUL",
            ));
        }
        let state = DocumentUiState {
            sequence: 1,
            key,
            phase: UiPhase::Connecting,
            snapshot: None,
            pending: 0,
            last_command_id: String::new(),
            last_expected_version: None,
            outcome: DocumentUiOutcome::Idle,
            last_ack: None,
            error: None,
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
            watch_error: None,
            command_error: None,
            last_edit: None,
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

    /// Complete snapshots and independent readers, with coalescing for slow consumers; cancelling a reader does not close the session.
    pub fn states(&self) -> BoxStream<'static, DocumentUiState> {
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

    /// Capture this session's version at call time. Retries with the same ID retain the original version, never rebase onto a new snapshot.
    /// If a draft spans watch updates, pass the draft's starting version to edit_expected.
    pub async fn edit(
        &self,
        command_id: String,
        title: String,
        text: String,
    ) -> Result<(), UiError> {
        let expected_version = {
            let state = self.state.borrow();
            if state.last_command_id == command_id {
                state.last_expected_version.clone()
            } else {
                state
                    .snapshot
                    .as_ref()
                    .map(|snapshot| snapshot.version.clone())
            }
        };
        self.submit(Edit {
            command_id,
            expected_version,
            title,
            text,
        })
        .await
    }

    pub async fn edit_expected(
        &self,
        command_id: String,
        expected_version: Vec<DocumentPeerVersion>,
        title: String,
        text: String,
    ) -> Result<(), UiError> {
        self.submit(Edit {
            command_id,
            expected_version: Some(expected_version),
            title,
            text,
        })
        .await
    }

    async fn submit(&self, edit: Edit) -> Result<(), UiError> {
        if self.stop.is_cancelled() {
            return Err(UiError::closed());
        }
        let cancel = CancelOnDrop(CancellationToken::new());
        let (reply, receive) = oneshot::channel();
        // Reject a full queue immediately to avoid accumulating unbounded waiting senders carrying text outside the queue.
        self.inbox
            .try_send(Input {
                edit,
                cancel: cancel.0.clone(),
                reply,
            })
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => busy(),
                mpsc::error::TrySendError::Closed(_) => UiError::closed(),
            })?;
        receive.await.unwrap_or_else(|_| Err(UiError::closed()))
    }

    /// Idempotent; waits for CallContext cleanup of this session's commands/watch without closing the borrowed Client/Owner.
    pub async fn close(&self) -> Result<(), UiError> {
        self.stop.cancel();
        let mut done = self.done.clone();
        loop {
            if let Some(result) = done.borrow_and_update().clone() {
                return result;
            }
            done.changed()
                .await
                .map_err(|_| UiError::new("Internal", "文档 UI 任务意外退出"))?;
        }
    }
}
impl Drop for DocumentUiSession {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

struct Actor {
    client: Client,
    state: DocumentUiState,
    publish: watch::Sender<DocumentUiState>,
    inbox: mpsc::Receiver<Input>,
    stop: CancellationToken,
    jobs: FuturesUnordered<BoxFuture<'static, Completion>>,
    watch_error: Option<UiError>,
    command_error: Option<UiError>,
    last_edit: Option<Edit>,
}
impl Actor {
    async fn run(mut self) -> Result<(), UiError> {
        let client_lifetime = self.client.lifetime();
        let (tx, mut updates) = mpsc::channel(8);
        let observer = weft_core::spawn(observe(
            self.client.clone(),
            self.state.key.clone(),
            tx,
            self.stop.clone(),
        ));
        loop {
            tokio::select! { biased;
                _ = self.stop.cancelled() => break,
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
        let cleanup = observer.wait().await.map_err(task_error);
        while let Some(done) = self.jobs.next().await {
            self.complete(done);
        }
        self.state.phase = UiPhase::Closed;
        self.emit();
        cleanup
    }
    fn emit(&mut self) {
        self.state.sequence += 1;
        self.state.error = self
            .command_error
            .clone()
            .or_else(|| self.watch_error.clone());
        self.publish.send_replace(self.state.clone());
    }
    fn merge(&mut self, value: DocumentSnapshot, authoritative: bool) {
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
        match update.result {
            Ok(value) => {
                self.merge(value, true);
                self.watch_error = None;
                self.state.phase = UiPhase::Ready;
            }
            Err(error) => {
                self.watch_error = Some(error);
                self.state.phase = if update.exhausted {
                    UiPhase::Disconnected
                } else {
                    UiPhase::Reconnecting
                };
            }
        }
        self.emit();
    }
    fn start(&mut self, input: Input) {
        let retry_unknown = self.state.outcome == DocumentUiOutcome::OutcomeUnknown;
        let rejection = if input.cancel.is_cancelled() {
            Some(UiError::cancelled())
        } else if self.state.pending != 0 {
            Some(busy())
        } else if retry_unknown
            && !self
                .last_edit
                .as_ref()
                .is_some_and(|old| old.same_request(&input.edit))
        {
            Some(UiError::unknown(
                "上一条提交结果不确定；仅可显式重试原 ID、版本和内容",
            ))
        } else if input.edit.expected_version.is_none() {
            Some(UiError::new("Unavailable", "尚未观察到文档版本"))
        } else if input.edit.command_id.is_empty()
            || input.edit.command_id.len() > 128
            || input.edit.command_id.contains('\0')
        {
            Some(UiError::new(
                "InvalidArgument",
                "命令 ID 须为 1..128 UTF-8 字节且不包含 NUL",
            ))
        } else {
            None
        };
        if let Some(error) = rejection {
            // An in-flight or uncertain command remains the sole last command; rejecting a request must not erase it.
            if self.state.pending == 0 && !retry_unknown {
                self.command_error = Some(error.clone());
                self.state.outcome = DocumentUiOutcome::Failure;
            }
            self.emit();
            let _ = input.reply.send(Err(error));
            return;
        }
        self.state.last_command_id = input.edit.command_id.clone();
        self.state.last_expected_version = input.edit.expected_version.clone();
        self.last_edit = Some(input.edit.clone());
        self.state.last_ack = None;
        if !retry_unknown {
            self.command_error = None;
            self.state.outcome = DocumentUiOutcome::Idle;
        }
        self.state.pending = 1;
        self.emit();
        let client = self.client.clone();
        let key = self.state.key.clone();
        let stop = self.stop.clone();
        let task = weft_core::spawn(async move {
            let edit = input.edit;
            tokio::select! { biased;
                _ = stop.cancelled() => Err(interrupted()),
                _ = input.cancel.cancelled() => Err(interrupted()),
                result = client.doc_edit(EditRequest {
                    key: Some(key).into(), command_id: edit.command_id,
                    expected_version: edit.expected_version.unwrap_or_default(),
                    title: edit.title, text: edit.text, ..Default::default()
                }) => result.map_err(UiError::write),
            }
        });
        self.jobs.push(Box::pin(async move {
            let result = task.wait().await.map_err(|_| interrupted()).and_then(|v| v);
            Completion {
                result,
                reply: input.reply,
                retry_unknown,
            }
        }));
    }
    fn complete(&mut self, done: Completion) {
        self.state.pending = 0;
        match &done.result {
            Ok(ack) => {
                if let Some(snapshot) = ack.snapshot.as_option() {
                    self.merge(snapshot.clone(), false);
                }
                self.state.last_ack = Some(ack.clone());
                self.state.outcome = DocumentUiOutcome::Acknowledged;
                self.command_error = None;
            }
            Err(error) => {
                self.state.outcome = if done.retry_unknown || error.code == "OutcomeUnknown" {
                    DocumentUiOutcome::OutcomeUnknown
                } else if error.code == "Conflict" {
                    DocumentUiOutcome::Conflict
                } else {
                    DocumentUiOutcome::Failure
                };
                self.command_error = Some(if done.retry_unknown {
                    interrupted()
                } else {
                    error.clone()
                });
            }
        }
        self.emit();
        let _ = done.reply.send(done.result.map(|_| ()));
    }
}

async fn observe(
    client: Client,
    key: DocumentKey,
    tx: mpsc::Sender<Update>,
    stop: CancellationToken,
) {
    let mut failures: u32 = 0;
    loop {
        if stop.is_cancelled() {
            return;
        }
        // Each attempt must finish its own CallContext cleanup before the watch can be recreated.
        let task = weft_core::spawn(observe_once(
            client.clone(),
            key.clone(),
            tx.clone(),
            stop.clone(),
        ));
        let (error, items) = match task.wait().await {
            Ok(Some(value)) => value,
            Ok(None) => return,
            Err(error) => (task_error(error), 0),
        };
        // The initial Query and watch values do not establish a stable connection; avoid endless reconnects that immediately fail.
        if items > 2 {
            failures = 0;
        }
        failures += 1;
        let exhausted = failures > 6;
        tokio::select! { biased; _ = stop.cancelled() => return,
            result = tx.send(Update { result: Err(error), exhausted }) => if result.is_err() { return; }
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
    key: DocumentKey,
    tx: mpsc::Sender<Update>,
    stop: CancellationToken,
) -> Option<(UiError, u64)> {
    let source: BoxStream<'static, Result<DocumentSnapshot, UiError>> =
        Box::pin(async_stream::stream! {
            match client.doc_query(key.clone()).await {
                Ok(value) => yield Ok(value),
                Err(error) => { yield Err(error.into()); return; }
            }
            let mut stream = client.doc_watch(key);
            while let Some(item) = stream.next().await { yield item.map_err(Into::into); }
        });
    let mut source = source;
    let mut items = 0_u64;
    loop {
        // The first Query uses the Client's call timeout; each subsequent item, including repeated-snapshot heartbeats, resets the timer.
        // When simultaneously ready, prioritize cancellation/received data so a valid heartbeat at the deadline is not mistaken for a stalled stream.
        let next = tokio::select! { biased;
            _ = stop.cancelled() => return None,
            value = source.next() => value,
            _ = rt::sleep(WATCH_IDLE_TIMEOUT), if items > 0 => {
                // Returning drops source; observe waits for this CallContext cleanup before publishing the error and resubscribing.
                return Some((UiError::new("Unavailable", "文档状态订阅心跳超时"), items));
            }
        };
        match next {
            Some(Ok(value)) => {
                items = items.saturating_add(1);
                tokio::select! { biased; _ = stop.cancelled() => return None,
                    result = tx.send(Update { result: Ok(value), exhausted: false }) => if result.is_err() { return None; }
                }
            }
            Some(Err(error)) => return Some((error, items)),
            None => return Some((UiError::new("Unavailable", "文档状态订阅结束"), items)),
        }
    }
}
fn task_error(error: rt::TaskError) -> UiError {
    UiError::new("Internal", error.to_string())
}
fn busy() -> UiError {
    UiError::new("ResourceExhausted", "文档命令容量已满")
}
fn interrupted() -> UiError {
    UiError::unknown("提交结果不确定；保留原 ID、版本与内容，不自动重发")
}
