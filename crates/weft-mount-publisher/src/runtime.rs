use crate::{
    CallbackTicket, Direction, Error, Inspector, LiveChangeOutcome, MountedSession, Progress,
    Result, Task,
    executor::{Executor, is_generation_switch},
    gate::{Gate, obsolete, rejected},
    native::{self, Native},
    planner::{Planner, Tick},
    publication::{Publication, TickResult},
    queue::Completion as CallbackCompletion,
    repository::Repository,
    worker::Worker,
};
use futures::{FutureExt, future::BoxFuture};
use std::{
    collections::VecDeque,
    future::Future,
    path::PathBuf,
    sync::{Arc, Mutex},
};
use uuid::Uuid;
use weft_core::service::Owner;
use weft_core::task::Owned;
use weft_mount_catalog::{
    CatalogCursor, CatalogError, EntryKind, LiveChange, MAX_PAGE, MountConfig, OccurrenceId,
    PendingPublication, PublicationCallback, PublicationCallbackResult, PublicationIntent,
    PublicationStagePhase, StagedPublication,
};

const MAX_WORK_PER_ROUND: u32 = 64;
const MAX_PUBLICATIONS_PER_ROUND: u32 = 16;
type Completion = Owned<Result<()>>;

struct Binding {
    native: Native,
}

#[derive(Default)]
struct Pending {
    after: String,
    rows: VecDeque<PendingPublication>,
    done: bool,
}

#[derive(Default)]
struct State {
    binding: Option<Binding>,
    planner: Option<Planner>,
    publication: Option<Publication>,
    pending: Pending,
}

impl State {
    fn restart(&mut self) {
        self.planner = None;
        self.publication = None;
        self.pending = Pending::default();
    }

    fn executor(&self, repository: &Repository, gate: &Gate) -> Result<Executor> {
        Ok(Executor {
            repository: repository.clone(),
            native: self
                .binding
                .as_ref()
                .ok_or(Error::Unmounted)?
                .native
                .clone(),
            gate: gate.clone(),
            inspector: None,
        })
    }
}

struct Inner {
    repository: Repository,
    worker: Worker,
    gate: Gate,
    // The syscall queue takes exclusive ownership of State for one operation.
    // The mutex is released before any SQL, filesystem call, or callback await.
    state: Mutex<Option<State>>,
    closing: Mutex<Option<Completion>>,
}

#[derive(Clone)]
pub struct Publisher(Arc<Inner>);

impl Publisher {
    /// The host initializes the schema explicitly. Open validates `weft-mount-catalog` and binds
    /// the existing root; no filesystem is mounted and no business Item is made.
    /// Initialization remains owned if its caller drops the awaiting future.
    pub async fn open(owner: Arc<Owner>, mount: MountConfig) -> Result<Self> {
        tokio::spawn(async move {
            let repository = Repository::open(owner, mount).await?;
            Ok(Self(Arc::new(Inner {
                repository,
                worker: Worker::new(),
                gate: Gate::new(),
                state: Mutex::new(Some(State::default())),
                closing: Mutex::new(None),
            })))
        })
        .await?
    }

    fn submit<T, F>(&self, work: F) -> Result<Task<T>>
    where
        T: Send + 'static,
        F: for<'a> FnOnce(&'a mut State, &'a Repository, &'a Gate) -> BoxFuture<'a, Result<T>>
            + Send
            + 'static,
    {
        self.submit_owned(move |state, repository, gate| {
            async move { CallbackCompletion::ordinary(work(state, repository, gate).await) }.boxed()
        })
    }

    fn submit_owned<T, F>(&self, work: F) -> Result<Task<T>>
    where
        T: Send + 'static,
        F: for<'a> FnOnce(
                &'a mut State,
                &'a Repository,
                &'a Gate,
            ) -> BoxFuture<'a, CallbackCompletion<T>>
            + Send
            + 'static,
    {
        let inner = self.0.clone();
        self.0.worker.submit_owned(move || {
            async move {
                let state = inner.state.lock().unwrap_or_else(|p| p.into_inner()).take();
                let Some(mut state) = state else {
                    return CallbackCompletion::ordinary(Err(Error::ReplyLost));
                };
                let result = work(&mut state, &inner.repository, &inner.gate).await;
                *inner.state.lock().unwrap_or_else(|p| p.into_inner()) = Some(state);
                result
            }
            .boxed()
        })
    }

    /// Call after the host has really mounted this catalog. Register the returned
    /// session with its authenticated native callback bridge before reconcile.
    /// Inode verification does not replace that host mount/bridge handshake.
    pub fn attach(&self, path: PathBuf) -> Result<Task<MountedSession>> {
        self.submit(move |state, repository, gate| {
            async move {
                if state.binding.is_some() {
                    return Err(Error::Invalid("detach the previous mounted session first"));
                }
                let root = repository.entry(OccurrenceId::ROOT).await?;
                let native = native::blocking(move || Native::open(&path, root.file_id)).await?;
                let session = MountedSession {
                    mount_id: repository.config.mount_id.clone(),
                    session_id: Uuid::now_v7().to_string(),
                };
                gate.session(Some(session.session_id.clone()))?;
                state.restart();
                state.binding = Some(Binding { native });
                Ok(session)
            }
            .boxed()
        })
    }

    /// Publish one prepared immutable group through the existing syscall owner.
    /// A dropped observer never cancels mkdir, rename, cleanup or settlement.
    pub fn publish_generation(
        &self,
        request: weft_mount_catalog::GenerationSwitch,
    ) -> Result<Task<weft_mount_catalog::GenerationPublication>> {
        self.submit_owned(move |state, repository, gate| {
            async move {
                let executor = match state.executor(repository, gate) {
                    Ok(executor) => executor,
                    Err(error) => return CallbackCompletion::ordinary(Err(error)),
                };
                let publication = match repository
                    .catalog(move |catalog, _| {
                        async move { catalog.prepare_generation_switch(&request).await }.boxed()
                    })
                    .await
                {
                    Ok(publication) => publication,
                    Err(error @ Error::Catalog(CatalogError::Conflict)) => {
                        // This request has not issued a syscall. Its rejected
                        // preparation must not poison normal publisher close.
                        // Existing intents still belong to ordinary recovery.
                        return CallbackCompletion {
                            logical: Err(error),
                            fatal: Ok(()),
                        };
                    }
                    Err(error) => return CallbackCompletion::ordinary(Err(error)),
                };
                CallbackCompletion::ordinary(
                    async {
                        let result = executor.finish_generation(publication).await?;
                        state.restart();
                        Ok(result)
                    }
                    .await,
                )
            }
            .boxed()
        })
    }

    /// Run after the native bridge stops new work and drains its actual handlers.
    /// Accepted publisher calls precede this queued operation and are joined.
    /// No durable intent is discarded when the mounted session goes away.
    pub fn detach(&self) -> Result<Task<()>> {
        self.submit(move |state, _, gate| {
            async move {
                gate.session(None)?;
                state.binding = None;
                state.restart();
                Ok(())
            }
            .boxed()
        })
    }

    /// Perform one bounded round. Continue while `more && mounted`, and wake
    /// again after Owner changes or an actual directory enumeration. A wakeup is
    /// not a cursor or receipt; reopen always rediscovers from durable `weft-mount-catalog` facts.
    pub fn reconcile(&self) -> Result<Task<Progress>> {
        self.submit(move |state, repository, gate| round(state, repository, gate).boxed())
    }

    /// Inspect exact native identities against coherent catalog/writeback
    /// snapshots, including active File Put. Changed samples yield bounded
    /// work; obsolete intents must really reverse before being superseded.
    pub fn reconcile_with_inspector(&self, inspector: Inspector) -> Result<Task<Progress>> {
        self.submit(move |state, repository, gate| {
            async move { round_with_inspector(state, repository, gate, Some(&inspector)).await }
                .boxed()
        })
    }

    /// Capture at native callback entry using the operation parsed from its
    /// reserved name, never by finding an active operation with the same inode.
    pub fn callback_ticket(&self, session: &str, operation: &str) -> Result<CallbackTicket> {
        self.0.gate.ticket(session, operation)
    }

    /// Apply a compiled live member change through the attached volume.
    pub fn apply_live_change(
        &self,
        operation: String,
        change: LiveChange,
    ) -> Result<Task<LiveChangeOutcome>> {
        self.submit(move |state, repository, gate| {
            async move {
                state
                    .executor(repository, gate)?
                    .apply_live_change(&operation, change)
                    .await
            }
            .boxed()
        })
    }

    /// `reply` delivers this exact result to the native handler and joins its
    /// actual reply/error cleanup. SQL completion alone does not release the
    /// callback ticket. Dropping the returned observer cancels neither stage.
    pub fn callback<F, Fut>(
        &self,
        ticket: CallbackTicket,
        actual: PublicationCallback,
        reply: F,
    ) -> Result<Task<PublicationCallbackResult>>
    where
        F: FnOnce(Result<PublicationCallbackResult>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        let repository = self.0.repository.clone();
        self.callback_with(
            ticket,
            actual,
            move |operation, actual| async move { repository.callback(operation, actual).await },
            reply,
        )
    }

    /// Live views seal their ready catalog generation in the same callback
    /// lane as graph publication without fabricating a graph staging receipt.
    pub fn live_callback<T, F, Fut, R, Reply>(
        &self,
        ticket: CallbackTicket,
        actual: PublicationCallback,
        apply: F,
        reply: R,
    ) -> Result<Task<T>>
    where
        T: Clone + Send + 'static,
        F: FnOnce(String, PublicationCallback) -> Fut + Send + 'static,
        Fut: Future<Output = Result<T>> + Send + 'static,
        R: FnOnce(Result<T>) -> Reply + Send + 'static,
        Reply: Future<Output = Result<()>> + Send + 'static,
    {
        self.callback_with(ticket, actual, apply, reply)
    }

    fn callback_with<T, F, Fut, R, Reply>(
        &self,
        ticket: CallbackTicket,
        actual: PublicationCallback,
        apply: F,
        reply: R,
    ) -> Result<Task<T>>
    where
        T: Clone + Send + 'static,
        F: FnOnce(String, PublicationCallback) -> Fut + Send + 'static,
        Fut: Future<Output = Result<T>> + Send + 'static,
        R: FnOnce(Result<T>) -> Reply + Send + 'static,
        Reply: Future<Output = Result<()>> + Send + 'static,
    {
        let actual = classify(&ticket, actual)?;
        let lease = self.0.gate.admit(&ticket, &actual)?;
        self.0.worker.callback_owned(move || {
            async move {
                let result = match lease.rejection() {
                    Ok(Some(reason)) => Err(rejected(reason)),
                    Ok(None) => apply(ticket.operation_id, actual).await,
                    Err(error) => Err(error),
                };
                let result = lease.record(result);
                let replied = reply(result.clone()).await;
                if let (Err(error), Ok(())) = (&result, &replied)
                    && let Some(reason) = obsolete(error)
                {
                    return match lease.finish_rejected(reason) {
                        Ok(()) => CallbackCompletion {
                            logical: result,
                            fatal: Ok(()),
                        },
                        Err(fatal) => CallbackCompletion::ordinary(Err(fatal)),
                    };
                }
                CallbackCompletion::ordinary(lease.finish(Error::combine(result, replied)))
            }
            .boxed()
        })
    }

    /// Explicit replacement uses the same physical drain/revert checks as
    /// recovery. It cannot mark an operation applied or bypass a temporary entry.
    pub fn supersede(
        &self,
        operation: String,
        replacement: PublicationIntent,
    ) -> Result<Task<StagedPublication>> {
        self.submit(move |state, repository, gate| {
            async move {
                let executor = state.executor(repository, gate)?;
                let mut old = repository.staging(operation).await?;
                if is_generation_switch(&old) {
                    return Err(CatalogError::Conflict.into());
                }
                if matches!(
                    old.phase,
                    PublicationStagePhase::Materialized | PublicationStagePhase::Parked
                ) {
                    old = executor.revert(old).await?;
                }
                if !matches!(
                    old.phase,
                    PublicationStagePhase::Reserved | PublicationStagePhase::Reverted
                ) {
                    return Err(Error::ReconciliationRequired);
                }
                executor.verify_unmaterialized(&old).await?;
                let next = repository
                    .supersede(old.publication.intent, replacement)
                    .await?;
                state.restart();
                Ok(next)
            }
            .boxed()
        })
    }

    pub fn begin_close(&self) {
        let mut closing = self.0.closing.lock().unwrap_or_else(|p| p.into_inner());
        if closing.is_some() {
            return;
        }
        self.0.worker.begin_close();
        let inner = self.0.clone();
        let task = tokio::spawn(async move {
            let drained = inner.worker.close().await;
            let callbacks = inner.gate.session(None);
            if let Some(state) = inner
                .state
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .as_mut()
            {
                state.binding = None;
            }
            Error::combine(drained, callbacks)
        });
        *closing = Some(Owned::observe(async move { task.await? }, || {
            Err(Error::Closed)
        }));
    }

    /// Drain before Owner::close. Repeated calls return the retained result, and
    /// dropping this observer does not stop the owned two-queue cleanup.
    pub async fn close(&self) -> Result<()> {
        self.begin_close();
        let done = self
            .0
            .closing
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .expect("begin_close starts owned cleanup")
            .clone();
        done.await
    }
}

async fn round(state: &mut State, repository: &Repository, gate: &Gate) -> Result<Progress> {
    round_with_inspector(state, repository, gate, None).await
}

async fn round_with_inspector(
    state: &mut State,
    repository: &Repository,
    gate: &Gate,
    inspector: Option<&Inspector>,
) -> Result<Progress> {
    let result = round_inner(state, repository, gate, inspector).await;
    if result.is_err() && state.publication.is_none() {
        // Discovery consumes page rows before later SQL/Inspect can fail. With
        // no active publication there is no issued step left to resume: replay
        // discovery and pending pages from durable facts, retaining the error.
        state.restart();
    }
    result
}

async fn round_inner(
    state: &mut State,
    repository: &Repository,
    gate: &Gate,
    inspector: Option<&Inspector>,
) -> Result<Progress> {
    let cursor = repository.cursor().await?;
    let graph = repository.state().await?;
    let target = CatalogCursor {
        epoch: graph.epoch,
        through: graph.change_head,
    };
    if target.epoch != cursor.epoch || target.through < cursor.through {
        return Err(Error::ReconciliationRequired);
    }
    let mut progress = Progress {
        cursor: cursor.clone(),
        target: target.clone(),
        scanned: 0,
        published: 0,
        more: true,
        mounted: state.binding.is_some(),
    };
    let generations = repository
        .catalog(|catalog, mount| async move { catalog.pending_generations(&mount).await }.boxed())
        .await?;
    if state.binding.is_none() {
        progress.more = target.through > cursor.through
            || !generations.is_empty()
            || !repository.pending(String::new()).await?.is_empty();
        return Ok(progress);
    }
    if state.planner.is_none() {
        state.planner = Some(Planner::new(target));
        state.pending = Pending::default();
    }
    let mut executor = state.executor(repository, gate)?;
    executor.inspector = inspector.cloned();
    if let Some(generation) = generations.into_iter().next() {
        executor.finish_generation(generation).await?;
        state.restart();
        progress.published += 1;
        return Ok(progress);
    }
    while progress.scanned < MAX_WORK_PER_ROUND && progress.published < MAX_PUBLICATIONS_PER_ROUND {
        progress.scanned += 1;
        if let Some(publication) = state.publication.as_mut() {
            match publication.tick(&executor).await? {
                TickResult::Published => progress.published += 1,
                TickResult::Yield => return Ok(progress),
                TickResult::Continue => {}
            }
            if publication.done() {
                state.publication = None;
            }
            continue;
        }
        if let Some(pending) = state.pending.rows.pop_front() {
            let stage = repository.prepare(pending.intent).await?;
            if stage.publication.receipt.is_none()
                && stage.publication.abandonment.is_none()
                && stage.publication.superseded.is_none()
            {
                state.publication = Some(Publication::resume(stage));
            }
            continue;
        }
        if !state.pending.done {
            let page = repository.pending(state.pending.after.clone()).await?;
            state.pending.done = page.len() < MAX_PAGE as usize;
            if let Some(last) = page.last() {
                state.pending.after = last.intent.operation_id.clone();
            }
            state.pending.rows = page.into();
            continue;
        }
        let planner = state.planner.as_mut().expect("round initializes planner");
        progress.target = planner.target.clone();
        match planner.tick(repository).await? {
            Tick::Continue => {}
            Tick::Inspect(entry) => {
                if entry.kind == EntryKind::File
                    && entry.present
                    && let Some(inspector) = inspector
                {
                    if !executor.inspect_file(entry, inspector).await? {
                        // No publication has been issued. The host writer or
                        // catalog changed across stat; rediscover from current
                        // SQL instead of accepting an obsolete expected size.
                        state.restart();
                        return Ok(progress);
                    }
                } else if !executor.inspect_namespace(entry).await? {
                    // A local namespace callback changed this unissued sample.
                    // No cursor advance or publication acknowledges the old row.
                    state.restart();
                    return Ok(progress);
                }
            }
            Tick::Publish(intent) => match repository.prepare(intent).await {
                Ok(stage) => state.publication = Some(Publication::new(stage)),
                Err(Error::Catalog(CatalogError::Conflict)) => {
                    // A graph/local catalog writer won the precondition race.
                    // Nothing was issued; rediscover instead of skipping this row.
                    state.restart();
                    return Ok(progress);
                }
                Err(error) => return Err(error),
            },
            Tick::Complete => {
                let current = repository.state().await?;
                if current.epoch != planner.target.epoch
                    || current.change_head < planner.target.through
                {
                    return Err(Error::ReconciliationRequired);
                }
                if current.change_head != planner.target.through {
                    state.restart();
                    return Ok(progress);
                }
                let next = planner.target.clone();
                repository.advance(cursor, next.clone()).await?;
                state.restart();
                progress.cursor = next;
                progress.more = false;
                return Ok(progress);
            }
        }
    }
    Ok(progress)
}

fn classify(ticket: &CallbackTicket, actual: PublicationCallback) -> Result<PublicationCallback> {
    match (ticket.direction, actual) {
        (
            Direction::Forward,
            actual @ (PublicationCallback::Create { .. }
            | PublicationCallback::Rename { .. }
            | PublicationCallback::Remove { .. }),
        ) => Ok(actual),
        (
            Direction::Revert,
            PublicationCallback::Rename {
                file_id,
                native_incarnation,
                source_parent,
                source_name,
                destination_parent,
                destination_name,
                over_file_id,
                over_native_incarnation,
            },
        ) => Ok(PublicationCallback::RevertRename {
            file_id,
            native_incarnation,
            source_parent,
            source_name,
            destination_parent,
            destination_name,
            over_file_id,
            over_native_incarnation,
        }),
        (
            Direction::Revert,
            PublicationCallback::Remove {
                file_id,
                native_incarnation,
                parent,
                name,
            },
        ) => Ok(PublicationCallback::RevertRemove {
            file_id,
            native_incarnation,
            parent,
            name,
        }),
        _ => Err(Error::CallbackMismatch),
    }
}

#[cfg(test)]
#[path = "runtime_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "inspection_tests.rs"]
mod inspection_tests;

#[cfg(test)]
#[path = "rejection_tests.rs"]
mod rejection_tests;
