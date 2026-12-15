//! Editing sessions for existing document Items, with independent metadata and body commands.
mod commands;
mod observe;
mod saves;
mod workspace;
pub use saves::{DocumentField, DocumentSaveMetric};
pub use workspace::ItemDocumentWorkspace;

use crate::{UiError, UiPhase};
use commands::{Input, SaveCompletion};
use futures::{StreamExt, stream::FuturesUnordered};
use observe::{Channel, Observation, Update, Watches};
use rust_runtime::{BoxFuture, BoxStream, CancellationToken};
use rust_state::{Batch, Feature, Store, TaskId};
use saves::{Command, Edit, Fact, Intent, Write, busy, interrupted};
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot, watch};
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
use workspace::{Editor, Sink};

const COMMAND_CAPACITY: usize = 8;

#[cfg_attr(test, derive(serde::Serialize, serde::Deserialize))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ItemDocumentUiOutcome {
    Idle,
    Acknowledged,
    Conflict,
    Failure,
    OutcomeUnknown,
}

#[cfg_attr(test, derive(serde::Serialize, serde::Deserialize))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ItemDocumentSaveState {
    pub can_edit: bool,
    pub can_retry: bool,
    /// Commands in flight in this channel, independent of persisted causal pending batches.
    pub pending: u32,
    pub last_command_id: String,
    /// Opaque input tag; only its originating control can use it to retire a draft.
    pub last_draft_id: Option<String>,
    pub last_expected_version: Option<ItemVersion>,
    pub outcome: ItemDocumentUiOutcome,
    /// Only the original receipt proves a command's durable/applied outcome.
    pub last_ack: Option<ItemBatchReceipt>,
    pub error: Option<UiError>,
}
impl Default for ItemDocumentSaveState {
    fn default() -> Self {
        Self {
            can_edit: false,
            can_retry: false,
            pending: 0,
            last_command_id: String::new(),
            last_draft_id: None,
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
    done: weft_core::task::Owned<Result<(), UiError>>,
    metrics: Sink,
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
        let guard = client.child_guard()?;
        let metadata = client.item_snapshot(item_key(&key)).await?;
        let recovery_only = !metadata.item.summary.alive;
        if !recovery_only {
            validate_document(&metadata, &key)?;
        }
        if select_body && !recovery_only {
            client
                .item_body_select(SelectItemBody {
                    key: key.clone(),
                    selected: true,
                })
                .await?;
        }
        let watches = Store::new(Watches::default());
        let (editor, views) = Editor::join(&client, key.clone(), &metadata)?;
        let metrics = editor.metrics.clone();
        let [title_save, body_save] = views
            .borrow()
            .each_ref()
            .map(|v| v.for_child(editor.id, recovery_only, false));
        let state = ItemDocumentUiState {
            sequence: 1,
            key,
            phase: if recovery_only {
                UiPhase::Ready
            } else {
                watches.state().view()
            },
            metadata: Some(metadata),
            body: None,
            title_save,
            body_save,
            error: None,
        };
        let (publish, state_rx) = watch::channel(state.clone());
        let (title_inbox, titles) = mpsc::channel(COMMAND_CAPACITY);
        let (body_inbox, bodies) = mpsc::channel(COMMAND_CAPACITY);
        let stop = CancellationToken::new();
        let actor = Actor {
            client,
            state,
            publish,
            titles,
            bodies,
            stop: stop.clone(),
            jobs: FuturesUnordered::new(),
            cleanup: Ok(()),
            watches,
            editor,
            views,
        };
        let done = weft_core::task::Owned::observe(
            async move {
                let _guard = guard;
                actor.run(recovery_only).await
            },
            || Err(UiError::new("Internal", "Item 文档 UI 任务意外退出")),
        );
        Ok(Arc::new(Self {
            title_inbox,
            body_inbox,
            state: state_rx,
            stop,
            done,
            metrics,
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
        self.submit(
            &self.title_inbox,
            Command::Save(Edit::new(command_id, None, title)),
        )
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
            Command::Save(Edit::new(command_id, Some(expected_version), title)),
        )
        .await
    }

    /// Capture only the observed body version, never the organization version.
    pub async fn save_body(
        &self,
        command_id: String,
        text: String,
    ) -> Result<ItemBodyMutationResult, UiError> {
        self.submit(
            &self.body_inbox,
            Command::Save(Edit::new(command_id, None, text)),
        )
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
            Command::Save(Edit::new(command_id, Some(expected_version), text)),
        )
        .await
    }

    /// Submit a UI draft. The driver supplies a fresh command ID and the store reuses
    /// the previous ID for a duplicate click on exactly the same draft.
    pub async fn save_draft(
        &self,
        field: DocumentField,
        expected_version: ItemVersion,
        value: String,
        draft_id: String,
    ) -> Result<(), UiError> {
        if draft_id.is_empty() || draft_id.len() > 128 || draft_id.contains('\0') {
            return Err(UiError::new(
                "InvalidArgument",
                "草稿 ID 须为 1..128 UTF-8 字节且不包含 NUL",
            ));
        }
        let mut edit = Edit::new(
            uuid::Uuid::now_v7().to_string(),
            Some(expected_version),
            value,
        );
        edit.draft_id = Some(draft_id);
        let command = Command::Draft(edit);
        match field {
            DocumentField::Title => self.submit(&self.title_inbox, command).await.map(drop),
            DocumentField::Body => self.submit(&self.body_inbox, command).await.map(drop),
        }
    }

    /// Explicitly replay the unresolved title command as originally submitted.
    pub async fn retry_title(&self) -> Result<ItemMutationResult, UiError> {
        self.submit(&self.title_inbox, Command::Retry).await
    }

    /// Explicitly replay the unresolved body command without consulting the current draft.
    pub async fn retry_body(&self) -> Result<ItemBodyMutationResult, UiError> {
        self.submit(&self.body_inbox, Command::Retry).await
    }

    /// The default is off. Revocation clears unexported events and loss counters.
    pub fn set_metrics_enabled(&self, enabled: bool) {
        self.metrics
            .lock()
            .unwrap()
            .set_enabled(enabled && !self.stop.is_cancelled());
    }

    /// Single-consumer, destructive read of the bounded, identifier-free buffer.
    pub fn drain_metrics(&self) -> Batch<DocumentSaveMetric> {
        self.metrics.lock().unwrap().drain()
    }

    async fn submit<R>(
        &self,
        inbox: &mpsc::Sender<Input<R>>,
        command: Command,
    ) -> Result<R, UiError> {
        if self.stop.is_cancelled() {
            return Err(UiError::closed());
        }
        let cancel = CancellationToken::new().drop_guard();
        let (reply, receive) = oneshot::channel();
        // A full queue rejects immediately, without unbounded waiting senders holding draft text.
        inbox
            .try_send(Input {
                command,
                cancel: cancel.token().clone(),
                reply,
            })
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => busy(),
                mpsc::error::TrySendError::Closed(_) => UiError::closed(),
            })?;
        receive.await.unwrap_or_else(|_| Err(UiError::closed()))
    }

    /// Cancel and drain this session's calls and watches without closing the borrowed Client/Owner.
    pub async fn close(&self) -> Result<(), UiError> {
        self.stop.cancel();
        let outcome = self.done.wait_outcome().await;
        outcome
            .business
            .map_err(task_error)?
            .and(outcome.cleanup.map_err(cleanup_error))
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
    cleanup: Result<(), UiError>,
    watches: Store<Watches>,
    editor: Arc<Editor>,
    views: watch::Receiver<saves::Views>,
}
impl Actor {
    async fn run(mut self, recovery_only: bool) -> Result<(), UiError> {
        let client_lifetime = self.client.lifetime();
        let (tx, mut updates) = mpsc::channel(8);
        let observers = [Channel::Metadata, Channel::Body].map(|channel| {
            (!recovery_only).then(|| {
                weft_core::spawn(observe::run(
                    self.client.clone(),
                    self.state.key.clone(),
                    channel,
                    tx.clone(),
                    self.stop.clone(),
                ))
            })
        });
        drop(tx);
        loop {
            tokio::select! { biased;
                _ = self.stop.cancelled() => break,
                _ = client_lifetime.cancelled() => break,
                Some(done) = self.jobs.next(), if !self.jobs.is_empty() => self.complete(done),
                _ = self.views.changed() => self.emit(),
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
        for observer in observers.into_iter().flatten() {
            let outcome = observer.wait_outcome().await;
            self.cleanup = self
                .cleanup
                .and(outcome.business.map_err(task_error).and_then(|r| r))
                .and(outcome.cleanup.map_err(cleanup_error));
        }
        while let Some(done) = self.jobs.next().await {
            self.complete(done);
        }
        self.editor.metrics.lock().unwrap().set_enabled(false);
        self.state.phase = UiPhase::Closed;
        self.emit();
        self.cleanup
    }

    fn emit(&mut self) {
        let ready = self.state.phase == UiPhase::Ready;
        let can_title = self.restriction(false).is_none();
        let can_body = self.restriction(true).is_none();
        let views = self.views.borrow_and_update();
        self.state.title_save =
            views[DocumentField::Title as usize].for_child(self.editor.id, ready, can_title);
        self.state.body_save =
            views[DocumentField::Body as usize].for_child(self.editor.id, ready, can_body);
        self.state.sequence += 1;
        self.state.error = self
            .state
            .title_save
            .error
            .clone()
            .or_else(|| self.state.body_save.error.clone())
            .or_else(|| self.watches.state().error().cloned());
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
        let signal = match update {
            Update::Metadata(value) => {
                if !self.editor.matches(&value) {
                    self.stop.cancel();
                    return;
                }
                let stale = self.state.metadata.as_ref().is_some_and(|old| {
                    old.state.peer_id == value.state.peer_id && value.state.head < old.state.head
                });
                if !stale {
                    self.state.metadata = Some(value);
                }
                (Channel::Metadata, Observation::Ready)
            }
            Update::Body(value) => {
                self.merge_body(value, true);
                (Channel::Body, Observation::Ready)
            }
            Update::Failed {
                channel,
                error,
                exhausted,
            } => (channel, Observation::Failed { error, exhausted }),
        };
        self.state.phase = self.watches.send(signal).view;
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

    fn start<R>(
        &mut self,
        field: DocumentField,
        input: Input<R>,
    ) -> Option<(Input<R>, TaskId, Write)> {
        let version = match field {
            DocumentField::Title => self
                .state
                .metadata
                .as_ref()
                .map(|v| v.state.applied_version.clone()),
            DocumentField::Body => self
                .state
                .body
                .as_ref()
                .map(|v| v.state.applied_version.clone()),
        };
        let result = self.editor.start(Intent::Submit {
            child: self.editor.id,
            field,
            command: input.command.clone(),
            version,
            restriction: self.restriction(field == DocumentField::Body),
            cancelled: input.cancel.is_cancelled(),
        });
        self.emit();
        match result {
            Ok((id, work)) => Some((input, id, work)),
            Err(error) => {
                let _ = input.reply.send(Err(error));
                None
            }
        }
    }

    fn start_title(&mut self, input: Input<ItemMutationResult>) {
        let Some((input, id, work)) = self.start(DocumentField::Title, input) else {
            return;
        };
        let client = self.client.clone();
        let key = self.state.key.clone();
        let edit = work.edit.clone();
        let write = Box::pin(async move {
            client
                .item_apply(ApplyItems {
                    space: key.space,
                    command_id: edit.command_id,
                    expected_version: edit.expected_version,
                    mutations: vec![ItemMutation::SetTitle {
                        item: ItemRef::Id(key.item_id),
                        title: edit.value.to_string(),
                    }],
                })
                .await
        });
        let completion = commands::dispatch(
            input,
            self.stop.clone(),
            self.editor.clone(),
            id,
            work,
            write,
            |v| &v.receipt,
        );
        self.jobs
            .push(Box::pin(async move { Completion::Title(completion.await) }));
    }

    fn start_body(&mut self, input: Input<ItemBodyMutationResult>) {
        let Some((input, id, work)) = self.start(DocumentField::Body, input) else {
            return;
        };
        let client = self.client.clone();
        let key = self.state.key.clone();
        let edit = work.edit.clone();
        let write = Box::pin(async move {
            client
                .item_body_edit(EditItemBody {
                    key,
                    command_id: edit.command_id,
                    expected_version: edit.expected_version,
                    text: edit.value.to_string(),
                })
                .await
        });
        let completion = commands::dispatch(
            input,
            self.stop.clone(),
            self.editor.clone(),
            id,
            work,
            write,
            |v| &v.receipt,
        );
        self.jobs
            .push(Box::pin(async move { Completion::Body(completion.await) }));
    }

    fn complete(&mut self, completion: Completion) {
        match completion {
            // Only the observer's JOIN can pair a title with a new organization version.
            Completion::Title(done) => self.settle(done, |_, _| {}),
            Completion::Body(done) => self.settle(done, |actor, value| {
                actor.merge_body(value.snapshot.clone(), false);
            }),
        }
    }

    fn settle<R>(&mut self, done: SaveCompletion<R>, apply: impl FnOnce(&mut Self, &R)) {
        if self.cleanup.is_ok() {
            self.cleanup = done.cleanup;
        }
        let step = self.editor.dispatch(done.event);
        let result = match step.facts.as_slice() {
            [Fact::Finished(event)] if event.outcome == ItemDocumentUiOutcome::Acknowledged => {
                if let Ok(value) = &done.result {
                    apply(self, value);
                }
                done.result
            }
            [Fact::Finished(event)] if event.outcome != ItemDocumentUiOutcome::OutcomeUnknown => {
                done.result
            }
            _ => Err(interrupted()),
        };
        self.emit();
        let _ = done.reply.send(result);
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
fn cleanup_error(error: rust_runtime::CleanupFailure) -> UiError {
    if let rust_runtime::CleanupFailure::Reported(cause) = &error
        && let Some(e) = cause.downcast_ref::<weft_core::ConnectError>()
    {
        return UiError::from(e.clone());
    }
    UiError::new("Internal", error.to_string())
}
fn task_error(error: rust_runtime::TaskError) -> UiError {
    UiError::new("Internal", error.to_string())
}
