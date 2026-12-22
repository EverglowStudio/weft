//! Editing sessions for existing document Items, with independent metadata and body commands.
mod commands;
mod observe;
mod projection;
mod saves;
mod workspace;
pub use saves::{DocumentField, DocumentSaveMetric};
pub use workspace::ItemDocumentWorkspace;

use crate::{UiError, UiPhase};
use commands::{Input, SaveCompletion};
use futures::{StreamExt, stream::FuturesUnordered};
use observe::{Channel, Update};
use projection::Watches;
use rust_runtime::{BoxFuture, BoxStream, CancellationToken};
use rust_state::{Batch, ExclusiveSubscriptions, Hub, TaskId};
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

#[derive(Clone, Debug, PartialEq)]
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

// Content and liveness share one atomic publication point. A slow display
// only needs the newest content revision, even after several heartbeats.
struct Frame {
    content_revision: u64,
    state: ItemDocumentUiState,
}

pub struct ItemDocumentSession {
    title_inbox: mpsc::Sender<Input<ItemMutationResult>>,
    body_inbox: mpsc::Sender<Input<ItemBodyMutationResult>>,
    state: watch::Receiver<Frame>,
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
        let watches = Hub::new(Watches::opened(metadata.state.head));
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
                *watches.view()
            },
            metadata: Some(metadata),
            body: None,
            title_save,
            body_save,
            error: None,
        };
        let (publish, state_rx) = watch::channel(Frame {
            content_revision: 1,
            state,
        });
        let (title_inbox, titles) = mpsc::channel(COMMAND_CAPACITY);
        let (body_inbox, bodies) = mpsc::channel(COMMAND_CAPACITY);
        let stop = CancellationToken::new();
        let actor = Actor {
            client,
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
        self.subscribe(true)
    }

    /// A display gets the latest frame on attachment, then content, readiness,
    /// error, save and close changes. Unchanged heartbeats never clone the body.
    pub fn changes(&self) -> BoxStream<'static, ItemDocumentUiState> {
        self.subscribe(false)
    }

    fn subscribe(&self, heartbeats: bool) -> BoxStream<'static, ItemDocumentUiState> {
        let mut stream = self.state.clone();
        Box::pin(async_stream::stream! {
            let mut seen = None;
            loop {
                let next = {
                    let frame = stream.borrow_and_update();
                    if heartbeats || seen != Some(frame.content_revision) {
                        seen = Some(frame.content_revision);
                        Some(frame.state.clone())
                    } else {
                        None
                    }
                };
                if let Some(value) = next {
                    let closed = value.phase == UiPhase::Closed;
                    yield value;
                    if closed { break; }
                }
                if stream.changed().await.is_err() { break; }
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
            .set_enabled(enabled && !self.stop.is_cancelled());
    }

    /// Single-consumer, destructive read of the bounded, identifier-free buffer.
    pub fn drain_metrics(&self) -> Batch<DocumentSaveMetric> {
        self.metrics.drain()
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
    publish: watch::Sender<Frame>,
    titles: mpsc::Receiver<Input<ItemMutationResult>>,
    bodies: mpsc::Receiver<Input<ItemBodyMutationResult>>,
    stop: CancellationToken,
    jobs: FuturesUnordered<BoxFuture<'static, Completion>>,
    cleanup: Result<(), UiError>,
    watches: Hub<Watches>,
    editor: Arc<Editor>,
    views: watch::Receiver<saves::Views>,
}
impl Actor {
    async fn run(mut self, recovery_only: bool) -> Result<(), UiError> {
        let client_lifetime = self.client.lifetime();
        let (tx, mut updates) = mpsc::channel(8);
        let mut subscriptions = ExclusiveSubscriptions::default();
        let key = self.publish.borrow().state.key.clone();
        let requested = [Channel::Metadata, Channel::Body]
            .into_iter()
            .filter(|_| !recovery_only)
            .map(|channel| (channel, key.clone()))
            .collect();
        let mut observers = std::collections::BTreeMap::new();
        for sub in subscriptions.reconcile(requested).start {
            let (channel, key) = sub.key;
            let handle = weft_core::spawn(observe::run(
                self.client.clone(),
                key,
                channel,
                tx.clone(),
                self.stop.clone(),
            ));
            observers.insert(channel, handle);
        }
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
        for sub in subscriptions.reconcile(Default::default()).stop {
            let Some(observer) = observers.remove(&sub.key.0) else {
                self.cleanup = self
                    .cleanup
                    .and(Err(UiError::new("Internal", "文档观察任务缺失")));
                continue;
            };
            let outcome = observer.wait_outcome().await;
            if outcome.cleanup.is_ok() && !matches!(subscriptions.drained(&sub), Ok(None)) {
                self.cleanup = self
                    .cleanup
                    .and(Err(UiError::new("Internal", "文档观察任务代次错误")));
            }
            self.cleanup = self
                .cleanup
                .and(outcome.business.map_err(task_error).and_then(|r| r))
                .and(outcome.cleanup.map_err(cleanup_error));
        }
        while let Some(done) = self.jobs.next().await {
            self.complete(done);
        }
        self.editor.metrics.set_enabled(false);
        self.change(|state, _| {
            state.phase = UiPhase::Closed;
            true
        });
        self.cleanup
    }

    fn emit(&mut self) {
        self.change(|_, _| false);
    }

    // Only subscribers needing a snapshot pay to copy the document body.
    fn change(&mut self, apply: impl FnOnce(&mut ItemDocumentUiState, &mut Hub<Watches>) -> bool) {
        let views = self.views.borrow_and_update();
        self.publish.send_modify(|frame| {
            let changed = apply(&mut frame.state, &mut self.watches);
            if frame
                .state
                .project(self.editor.id, &views, self.watches.state())
                || changed
            {
                frame.content_revision = frame.state.sequence;
            }
        });
    }

    fn update(&mut self, update: Update) {
        if let Update::Metadata(value) = &update
            && !self.editor.matches(value)
        {
            self.stop.cancel();
            return;
        }
        self.change(|state, watches| state.observe(watches, update));
    }

    fn start<R>(
        &mut self,
        field: DocumentField,
        input: Input<R>,
    ) -> Option<(Input<R>, TaskId, Write)> {
        let intent = self.publish.borrow().state.submission(
            self.editor.id,
            field,
            input.command.clone(),
            input.cancel.is_cancelled(),
        );
        let result = self.editor.start(intent);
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
        let key = self.publish.borrow().state.key.clone();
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
        let key = self.publish.borrow().state.key.clone();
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
            Completion::Title(done) => self.settle(done, |_| None),
            Completion::Body(done) => self.settle(done, |value| Some(&value.snapshot)),
        }
    }

    fn settle<R>(
        &mut self,
        done: SaveCompletion<R>,
        body: impl FnOnce(&R) -> Option<&ItemBodySnapshot>,
    ) {
        if self.cleanup.is_ok() {
            self.cleanup = done.cleanup;
        }
        let step = self.editor.dispatch(done.event);
        let result = match step.facts.as_slice() {
            [Fact::Finished(event)] if event.outcome != ItemDocumentUiOutcome::OutcomeUnknown => {
                self.change(|state, watches| {
                    if event.outcome == ItemDocumentUiOutcome::Acknowledged
                        && let Some(snapshot) = done.result.as_ref().ok().and_then(body)
                    {
                        state.acknowledge(watches, snapshot)
                    } else {
                        false
                    }
                });
                done.result
            }
            _ => {
                self.emit();
                Err(interrupted())
            }
        };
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
