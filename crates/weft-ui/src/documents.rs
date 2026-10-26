//! Editing sessions for existing document Items, with independent metadata and body commands.
mod commands;
mod observe;

use crate::{CancelOnDrop, UiError, UiPhase};
use commands::{Edit, Input, SaveCompletion};
use futures::{StreamExt, stream::FuturesUnordered};
use observe::{Channel, Observation, Update};
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot, watch};
use uniffi_core::async_runtime::{BoxFuture, BoxStream, CancellationToken};
pub use weft_core::items::{
    ItemBatchReceipt, ItemBodyAvailability, ItemBodyKey, ItemBodyMutationResult, ItemBodySnapshot,
    ItemBodyState, ItemMutationResult, ItemPeerVersion, ItemSnapshot, ItemSpaceKey, ItemVersion,
};
use weft_core::{
    client::Client,
    items::{
        ApplyItems, EditItemBody, GetItem, ItemContentKind, ItemMutation, ItemRef, SelectItemBody,
    },
};

const COMMAND_CAPACITY: usize = 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ItemDocumentUiOutcome {
    Idle,
    Acknowledged,
    Conflict,
    Failure,
    OutcomeUnknown,
}

#[derive(Clone, Debug)]
pub struct ItemDocumentSaveState {
    /// Commands in flight in this channel, independent of persisted causal pending batches.
    pub pending: u32,
    pub last_command_id: String,
    pub last_expected_version: Option<ItemVersion>,
    pub outcome: ItemDocumentUiOutcome,
    /// Only the original receipt proves a command's durable/applied outcome.
    pub last_ack: Option<ItemBatchReceipt>,
    pub error: Option<UiError>,
}
impl Default for ItemDocumentSaveState {
    fn default() -> Self {
        Self {
            pending: 0,
            last_command_id: String::new(),
            last_expected_version: None,
            outcome: ItemDocumentUiOutcome::Idle,
            last_ack: None,
            error: None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct ItemDocumentUiState {
    pub sequence: u64,
    pub key: ItemBodyKey,
    /// Connection state; Ready does not imply that the body has been initialized.
    pub phase: UiPhase,
    /// Item metadata and organization version always come from one SQL snapshot.
    pub metadata: Option<ItemSnapshot>,
    pub body: Option<ItemBodySnapshot>,
    pub title_save: ItemDocumentSaveState,
    pub body_save: ItemDocumentSaveState,
    pub error: Option<UiError>,
}

pub struct ItemDocumentSession {
    title_inbox: mpsc::Sender<Input<ItemMutationResult>>,
    body_inbox: mpsc::Sender<Input<ItemBodyMutationResult>>,
    state: watch::Receiver<ItemDocumentUiState>,
    stop: CancellationToken,
    done: watch::Receiver<Option<Result<(), UiError>>>,
}

impl ItemDocumentSession {
    /// Observe an existing, live document Item without changing body selection or initialization.
    /// This also supports remote and routed Clients; an unavailable body remains unavailable.
    pub async fn open(client: Client, key: ItemBodyKey) -> Result<Arc<Self>, UiError> {
        Self::open_with_selection(client, key, false).await
    }

    /// Explicitly select an existing document's body on the addressed local Owner, then observe it.
    /// Remote endpoints reject selection, including through a Port bridge; errors are propagated.
    /// Selection persists after close and never initializes a missing body.
    pub async fn open_selected(client: Client, key: ItemBodyKey) -> Result<Arc<Self>, UiError> {
        Self::open_with_selection(client, key, true).await
    }

    async fn open_with_selection(
        client: Client,
        key: ItemBodyKey,
        select_body: bool,
    ) -> Result<Arc<Self>, UiError> {
        let metadata = client.item_snapshot(item_key(&key)).await?;
        validate_document(&metadata, &key)?;
        if select_body {
            client
                .item_body_select(SelectItemBody {
                    key: key.clone(),
                    selected: true,
                })
                .await?;
        }
        let state = ItemDocumentUiState {
            sequence: 1,
            key,
            phase: UiPhase::Connecting,
            metadata: Some(metadata),
            body: None,
            title_save: ItemDocumentSaveState::default(),
            body_save: ItemDocumentSaveState::default(),
            error: None,
        };
        let (publish, state_rx) = watch::channel(state.clone());
        let (title_inbox, titles) = mpsc::channel(COMMAND_CAPACITY);
        let (body_inbox, bodies) = mpsc::channel(COMMAND_CAPACITY);
        let (done_tx, done) = watch::channel(None);
        let stop = CancellationToken::new();
        let actor = Actor {
            client,
            state,
            publish,
            titles,
            bodies,
            stop: stop.clone(),
            jobs: FuturesUnordered::new(),
            metadata_watch: Observation::default(),
            body_watch: Observation::default(),
            last_title: None,
            last_body: None,
        };
        let task = weft_core::spawn(actor.run());
        weft_core::spawn(async move {
            let result = task.wait().await.map_err(task_error).and_then(|v| v);
            done_tx.send_replace(Some(result));
        });
        Ok(Arc::new(Self {
            title_inbox,
            body_inbox,
            state: state_rx,
            stop,
            done,
        }))
    }

    /// Independent, coalescing readers own only a receiver and never keep the session alive.
    pub fn states(&self) -> BoxStream<'static, ItemDocumentUiState> {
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

    /// Capture the observed organization version; an identical retry keeps its original version.
    pub async fn save_title(
        &self,
        command_id: String,
        title: String,
    ) -> Result<ItemMutationResult, UiError> {
        let version = {
            let state = self.state.borrow();
            if state.title_save.last_command_id == command_id {
                state.title_save.last_expected_version.clone()
            } else {
                state
                    .metadata
                    .as_ref()
                    .map(|v| v.state.applied_version.clone())
            }
        };
        self.submit(&self.title_inbox, Edit::new(command_id, version, title))
            .await
    }

    /// Use a title draft's starting organization version without rebasing it on watch updates.
    pub async fn save_title_expected(
        &self,
        command_id: String,
        expected_version: ItemVersion,
        title: String,
    ) -> Result<ItemMutationResult, UiError> {
        self.submit(
            &self.title_inbox,
            Edit::new(command_id, Some(expected_version), title),
        )
        .await
    }

    /// Capture only the observed body version, never the organization version.
    pub async fn save_body(
        &self,
        command_id: String,
        text: String,
    ) -> Result<ItemBodyMutationResult, UiError> {
        let version = {
            let state = self.state.borrow();
            if state.body_save.last_command_id == command_id {
                state.body_save.last_expected_version.clone()
            } else {
                state.body.as_ref().map(|v| v.state.applied_version.clone())
            }
        };
        self.submit(&self.body_inbox, Edit::new(command_id, version, text))
            .await
    }

    /// Use a body's draft version; even an empty vector is an explicit precondition.
    pub async fn save_body_expected(
        &self,
        command_id: String,
        expected_version: ItemVersion,
        text: String,
    ) -> Result<ItemBodyMutationResult, UiError> {
        self.submit(
            &self.body_inbox,
            Edit::new(command_id, Some(expected_version), text),
        )
        .await
    }

    async fn submit<R>(&self, inbox: &mpsc::Sender<Input<R>>, edit: Edit) -> Result<R, UiError> {
        if self.stop.is_cancelled() {
            return Err(UiError::closed());
        }
        let cancel = CancelOnDrop(CancellationToken::new());
        let (reply, receive) = oneshot::channel();
        // A full queue rejects immediately, without unbounded waiting senders holding draft text.
        inbox
            .try_send(Input {
                edit,
                cancel: cancel.0.clone(),
                reply,
            })
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => commands::busy(),
                mpsc::error::TrySendError::Closed(_) => UiError::closed(),
            })?;
        receive.await.unwrap_or_else(|_| Err(UiError::closed()))
    }

    /// Cancel and drain this session's calls and watches without closing the borrowed Client/Owner.
    pub async fn close(&self) -> Result<(), UiError> {
        self.stop.cancel();
        let mut done = self.done.clone();
        loop {
            if let Some(result) = done.borrow_and_update().clone() {
                return result;
            }
            done.changed()
                .await
                .map_err(|_| UiError::new("Internal", "Item 文档 UI 任务意外退出"))?;
        }
    }
}
impl Drop for ItemDocumentSession {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

enum Completion {
    Title(SaveCompletion<ItemMutationResult>),
    Body(SaveCompletion<ItemBodyMutationResult>),
}
struct Actor {
    client: Client,
    state: ItemDocumentUiState,
    publish: watch::Sender<ItemDocumentUiState>,
    titles: mpsc::Receiver<Input<ItemMutationResult>>,
    bodies: mpsc::Receiver<Input<ItemBodyMutationResult>>,
    stop: CancellationToken,
    jobs: FuturesUnordered<BoxFuture<'static, Completion>>,
    metadata_watch: Observation,
    body_watch: Observation,
    last_title: Option<Edit>,
    last_body: Option<Edit>,
}
impl Actor {
    async fn run(mut self) -> Result<(), UiError> {
        let client_lifetime = self.client.lifetime();
        let (tx, mut updates) = mpsc::channel(8);
        let observers = [Channel::Metadata, Channel::Body].map(|channel| {
            weft_core::spawn(observe::run(
                self.client.clone(),
                self.state.key.clone(),
                channel,
                tx.clone(),
                self.stop.clone(),
            ))
        });
        drop(tx);
        loop {
            tokio::select! { biased;
                _ = self.stop.cancelled() => break,
                _ = client_lifetime.cancelled() => break,
                Some(done) = self.jobs.next(), if !self.jobs.is_empty() => self.complete(done),
                Some(update) = updates.recv() => self.update(update),
                input = self.titles.recv() => match input { Some(input) => self.start_title(input), None => break },
                input = self.bodies.recv() => match input { Some(input) => self.start_body(input), None => break },
            }
        }
        self.stop.cancel();
        self.titles.close();
        self.bodies.close();
        while let Some(input) = self.titles.recv().await {
            let _ = input.reply.send(Err(UiError::closed()));
        }
        while let Some(input) = self.bodies.recv().await {
            let _ = input.reply.send(Err(UiError::closed()));
        }
        let mut cleanup = Ok(());
        for observer in observers {
            if let Err(error) = observer.wait().await {
                cleanup = cleanup.and(Err(task_error(error)));
            }
        }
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
            .state
            .title_save
            .error
            .clone()
            .or_else(|| self.state.body_save.error.clone())
            .or_else(|| self.metadata_watch.error.clone())
            .or_else(|| self.body_watch.error.clone());
        self.publish.send_replace(self.state.clone());
    }

    fn merge_body(&mut self, value: ItemBodySnapshot, authoritative: bool) {
        if let Some(old) = &self.state.body {
            if old.state.peer_id == value.state.peer_id {
                if value.state.head < old.state.head {
                    return;
                }
            } else if !authoritative {
                return;
            }
        }
        self.state.body = Some(value);
    }

    fn update(&mut self, update: Update) {
        match update {
            Update::Metadata(value) => {
                let stale = self.state.metadata.as_ref().is_some_and(|old| {
                    old.state.peer_id == value.state.peer_id && value.state.head < old.state.head
                });
                if !stale {
                    self.state.metadata = Some(value);
                }
                self.metadata_watch.ready();
            }
            Update::Body(value) => {
                self.merge_body(value, true);
                self.body_watch.ready();
            }
            Update::Failed {
                channel,
                error,
                exhausted,
            } => match channel {
                Channel::Metadata => self.metadata_watch.failed(error, exhausted),
                Channel::Body => self.body_watch.failed(error, exhausted),
            },
        }
        self.state.phase = self.metadata_watch.combined_phase(&self.body_watch);
        self.emit();
    }

    fn restriction(&self, body: bool) -> Option<UiError> {
        let Some(metadata) = &self.state.metadata else {
            return Some(UiError::new("Unavailable", "尚未观察到 Item 元数据"));
        };
        if let Err(error) = validate_document(metadata, &self.state.key) {
            return Some(error);
        }
        if body
            && !self.state.body.as_ref().is_some_and(|v| {
                v.state.availability == ItemBodyAvailability::Ready && v.text.is_some()
            })
        {
            return Some(UiError::new("FailedPrecondition", "Item 正文尚未初始化"));
        }
        None
    }

    fn start_title(&mut self, input: Input<ItemMutationResult>) {
        let restriction = self.restriction(false);
        let retry = match commands::prepare(
            &input,
            &mut self.state.title_save,
            &mut self.last_title,
            restriction,
        ) {
            Ok(retry) => retry,
            Err(error) => {
                self.emit();
                let _ = input.reply.send(Err(error));
                return;
            }
        };
        self.emit();
        let client = self.client.clone();
        let key = self.state.key.clone();
        let edit = input.edit.clone();
        let write = Box::pin(async move {
            client
                .item_apply(ApplyItems {
                    space: key.space,
                    command_id: edit.command_id,
                    expected_version: edit.expected_version,
                    mutations: vec![ItemMutation::SetTitle {
                        item: ItemRef::Id(key.item_id),
                        title: edit.value,
                    }],
                })
                .await
        });
        let completion = commands::dispatch(input, self.stop.clone(), retry, write);
        self.jobs
            .push(Box::pin(async move { Completion::Title(completion.await) }));
    }

    fn start_body(&mut self, input: Input<ItemBodyMutationResult>) {
        let restriction = self.restriction(true);
        let retry = match commands::prepare(
            &input,
            &mut self.state.body_save,
            &mut self.last_body,
            restriction,
        ) {
            Ok(retry) => retry,
            Err(error) => {
                self.emit();
                let _ = input.reply.send(Err(error));
                return;
            }
        };
        self.emit();
        let client = self.client.clone();
        let key = self.state.key.clone();
        let edit = input.edit.clone();
        let write = Box::pin(async move {
            client
                .item_body_edit(EditItemBody {
                    key,
                    command_id: edit.command_id,
                    expected_version: edit.expected_version,
                    text: edit.value,
                })
                .await
        });
        let completion = commands::dispatch(input, self.stop.clone(), retry, write);
        self.jobs
            .push(Box::pin(async move { Completion::Body(completion.await) }));
    }

    fn complete(&mut self, completion: Completion) {
        match completion {
            Completion::Title(done) => {
                // An organization ACK contains no Item snapshot. Only the observer's JOIN can
                // replace metadata; never combine its old title with the ACK's newer version.
                commands::finish(&mut self.state.title_save, &done, |v| &v.receipt);
                self.emit();
                let _ = done.reply.send(done.result);
            }
            Completion::Body(done) => {
                if let Ok(value) = &done.result {
                    self.merge_body(value.snapshot.clone(), false);
                }
                commands::finish(&mut self.state.body_save, &done, |v| &v.receipt);
                self.emit();
                let _ = done.reply.send(done.result);
            }
        }
    }
}

fn item_key(key: &ItemBodyKey) -> GetItem {
    GetItem {
        space: key.space.clone(),
        item_id: key.item_id.clone(),
    }
}
fn validate_document(snapshot: &ItemSnapshot, key: &ItemBodyKey) -> Result<(), UiError> {
    if !snapshot.item.summary.alive {
        return Err(UiError::new("NotFound", "Item 已删除"));
    }
    if snapshot.item.summary.kind != ItemContentKind::Text
        || snapshot.item.body_ref.as_deref() != Some(key.item_id.as_str())
    {
        return Err(UiError::new(
            "InvalidArgument",
            "Item 不是具有正文引用的文档",
        ));
    }
    Ok(())
}
fn task_error(error: uniffi_core::async_runtime::TaskError) -> UiError {
    UiError::new("Internal", error.to_string())
}
