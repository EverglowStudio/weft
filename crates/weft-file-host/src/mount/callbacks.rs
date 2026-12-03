use super::{Inner, snapshot};
use crate::{Error, Result};
use futures::FutureExt;
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Instant,
};
use tokio::sync::{Semaphore, oneshot, watch};
use tokio_util::task::TaskTracker;
use weft_core::files::FileUse;
use weft_core::task::{Completion, Owned};
use weft_mount_bridge as wire;
use weft_mount_catalog as catalog;
use weft_mount_publisher as publisher;

const MAX_ACTIVE: usize = 64;
const MAX_COMPLETED: usize = super::MAX_REPLIES;

type NativeReplyCompletion = oneshot::Receiver<publisher::Result<()>>;

struct CallbackWork {
    receive: NativeReplyCompletion,
    completion: Completion<Result<()>>,
}

struct Reply {
    outcome: Option<wire::NativeReplyOutcome>,
    sender: Option<oneshot::Sender<publisher::Result<()>>>,
}

struct Slot {
    begin: wire::BeginCallbackRequest,
    delivery: watch::Sender<Option<wire::CallbackDelivery>>,
    // Only the original, top-level SQL result can establish this proof. It is
    // fixed before delivery and belongs to this exact immutable Begin payload.
    obsolete: OnceLock<catalog::CallbackObsoleteReason>,
    reply: Mutex<Reply>,
    drained: AtomicBool,
    done: Owned<Result<()>>,
}

impl Slot {
    fn completion_result(&self, result: publisher::Result<()>) -> Result<()> {
        // Called only after the owned publisher Task has actually returned.
        // Replied confirms both positive and negative native reply delivery,
        // including retain cleanup; it never implies SQL/namespace success.
        if let Err(publisher::Error::Catalog(catalog::CatalogError::ObsoleteRejected { reason })) =
            &result
            && self.obsolete.get() == Some(reason)
            && matches!(
                self.reply.lock().expect("native reply").outcome,
                Some(wire::NativeReplyOutcome::Replied)
            )
        {
            return Ok(());
        }
        // In particular, do not peel Cleanup/Rollback or compare wire errors.
        // `weft-mount-publisher` separately proves all attempts rejected, EAGAIN and no install
        // before it can reverse/reconcile this logical rejection.
        result.map_err(Error::from)
    }
}

struct State {
    slots: BTreeMap<String, Arc<Slot>>,
    retired_step_floor: u64,
}

pub(super) struct Registry {
    state: Mutex<State>,
    tasks: TaskTracker,
    // Mirror the publisher's single callback queue before taking the mutation
    // gate. A queued retry must not hold that gate behind a prior native reply.
    turn: tokio::sync::Mutex<()>,
    observers: Arc<Semaphore>,
    completions: Arc<Semaphore>,
    sealed: AtomicBool,
    changed: watch::Sender<u64>,
}

impl Registry {
    pub(super) fn new() -> Self {
        Self {
            state: Mutex::new(State {
                slots: BTreeMap::new(),
                retired_step_floor: 0,
            }),
            tasks: TaskTracker::new(),
            turn: tokio::sync::Mutex::new(()),
            observers: Arc::new(Semaphore::new(MAX_ACTIVE)),
            completions: Arc::new(Semaphore::new(MAX_ACTIVE)),
            sealed: AtomicBool::new(false),
            changed: watch::channel(0).0,
        }
    }

    fn register(
        &self,
        begin: wire::BeginCallbackRequest,
        publisher: &publisher::Publisher,
    ) -> Result<(Arc<Slot>, Option<CallbackWork>)> {
        snapshot::uuid(&begin.reply_id)?;
        let mut state = self.state.lock().expect("callback registry");
        if let Some(slot) = state.slots.get(&begin.reply_id) {
            if slot.begin != begin {
                return Err(Error::Conflict);
            }
            return Ok((slot.clone(), None));
        }
        if self.sealed.load(Ordering::Acquire) {
            return Err(Error::Closed);
        }
        if begin.ticket.step <= state.retired_step_floor {
            return Err(publisher::Error::CallbackMismatch.into());
        }
        let active = state
            .slots
            .values()
            .filter(|slot| {
                !slot.drained.load(Ordering::Acquire)
                    || slot.reply.lock().expect("native reply").outcome.is_none()
            })
            .count();
        if active >= MAX_ACTIVE {
            return Err(super::capacity("host_active_callbacks", active, MAX_ACTIVE));
        }
        // Only a genuinely finished, retired syscall ticket can leave the replay
        // cache. A dropped HTTP waiter, time passage or native disconnect cannot.
        if state.slots.len() - active >= MAX_COMPLETED {
            let retired = state
                .slots
                .iter()
                .filter(|(_, slot)| {
                    slot.drained.load(Ordering::Acquire)
                        && slot.reply.lock().expect("native reply").outcome.is_some()
                        && publisher
                            .callback_ticket(
                                &slot.begin.ticket.session_id,
                                &slot.begin.ticket.operation_id,
                            )
                            .map_or(true, |ticket| ticket != ticket_in(&slot.begin.ticket))
                })
                .min_by_key(|(_, slot)| slot.begin.ticket.step)
                .map(|(id, slot)| (id.clone(), slot.begin.ticket.step));
            let Some((id, step)) = retired else {
                return Err(super::capacity(
                    "host_callback_replays",
                    state.slots.len() - active,
                    MAX_COMPLETED,
                ));
            };
            state.slots.remove(&id);
            state.retired_step_floor = state.retired_step_floor.max(step);
        }
        let (sender, receive) = oneshot::channel();
        let (completion, done) = Owned::channel(weft_core::CancellationToken::new(), || {
            Err(Error::Publisher(publisher::Error::ReplyLost))
        });
        let slot = Arc::new(Slot {
            begin,
            delivery: watch::channel(None).0,
            obsolete: OnceLock::new(),
            reply: Mutex::new(Reply {
                outcome: None,
                sender: Some(sender),
            }),
            drained: AtomicBool::new(false),
            done,
        });
        state
            .slots
            .insert(slot.begin.reply_id.clone(), slot.clone());
        Ok((
            slot,
            Some(CallbackWork {
                receive,
                completion,
            }),
        ))
    }

    pub(super) fn seal(&self) {
        self.sealed.store(true, Ordering::Release);
    }

    pub(super) async fn drain(&self) {
        self.seal();
        self.tasks.close();
        self.tasks.wait().await;
        let mut changed = self.changed.subscribe();
        while self.pending() {
            // Even a `weft-mount-publisher` admission rejection has a delivered native error
            // block to finish. Task completion alone is not native drain.
            if changed.changed().await.is_err() {
                break;
            }
        }
    }

    pub(super) fn pending(&self) -> bool {
        self.state
            .lock()
            .expect("callback registry")
            .slots
            .values()
            .any(|slot| slot.reply.lock().expect("native reply").outcome.is_none())
    }

    pub(super) fn process_exited(&self, session: &wire::MountSession) {
        for slot in self.state.lock().expect("callback registry").slots.values() {
            if slot.begin.session != *session {
                continue;
            }
            let mut reply = slot.reply.lock().expect("native reply");
            if reply.outcome.is_none() {
                reply.outcome = Some(wire::NativeReplyOutcome::Failed {
                    error: wire::MountError::new(
                        wire::FailureCode::ReplyLost,
                        "native process exited",
                    ),
                });
                if let Some(sender) = reply.sender.take() {
                    let _ = sender.send(Err(publisher::Error::ReplyLost));
                }
            }
        }
        self.changed
            .send_modify(|revision| *revision = revision.wrapping_add(1));
    }
}

impl Inner {
    fn signal_callback(&self, request: wire::CompleteCallbackRequest) -> Result<Arc<Slot>> {
        let slot = self
            .callbacks
            .state
            .lock()
            .expect("callback registry")
            .slots
            .get(&request.begin.reply_id)
            .cloned()
            .ok_or(Error::Conflict)?;
        if slot.begin != request.begin || slot.delivery.borrow().is_none() {
            return Err(Error::Conflict);
        }
        let sender = {
            let mut reply = slot.reply.lock().expect("native reply");
            if let Some(old) = &reply.outcome {
                if *old != request.outcome {
                    return Err(Error::Conflict);
                }
                None
            } else {
                reply.outcome = Some(request.outcome.clone());
                reply.sender.take()
            }
        };
        // Retain a validated native failure before waking the owned publisher
        // task, whose cleanup error must not win the first-failure race. Release
        // registry/reply locks first: fail takes the admission lock.
        let outcome = match request.outcome {
            wire::NativeReplyOutcome::Replied => Ok(()),
            wire::NativeReplyOutcome::Failed { error } => {
                self.fail(Error::Native(error));
                Err(publisher::Error::ReplyLost)
            }
        };
        if let Some(sender) = sender {
            let _ = sender.send(outcome);
        }
        self.callbacks
            .changed
            .send_modify(|revision| *revision = revision.wrapping_add(1));
        Ok(slot)
    }

    pub(super) async fn begin_callback(
        self: &Arc<Self>,
        begin: wire::BeginCallbackRequest,
    ) -> Result<wire::CallbackDelivery> {
        let _observer = self
            .callbacks
            .observers
            .clone()
            .try_acquire_owned()
            .map_err(|_| super::capacity("host_callback_observers", MAX_ACTIVE, MAX_ACTIVE))?;
        let slot = {
            // Serialized with bootstrap/exit; close leaves this path admitted
            // while a real native process still owns issued handlers.
            let gate = self.admission.lock().expect("mount admission");
            let native = gate.session.as_ref().ok_or(Error::Conflict)?;
            if native.session != begin.session
                || native.drained
                || native
                    .attached
                    .as_ref()
                    .is_none_or(|session| session.session_id != begin.ticket.session_id)
            {
                return Err(publisher::Error::CallbackMismatch.into());
            }
            let (slot, receive) = self.callbacks.register(begin, &self.publisher)?;
            if let Some(receive) = receive {
                self.start_callback(slot.clone(), receive);
            }
            slot
        };
        let mut delivery = slot.delivery.subscribe();
        loop {
            if let Some(dto) = delivery.borrow_and_update().clone() {
                return Ok(dto);
            }
            delivery
                .changed()
                .await
                .map_err(|_| Error::Publisher(publisher::Error::ReplyLost))?;
        }
    }

    fn start_callback(self: &Arc<Self>, slot: Arc<Slot>, work: CallbackWork) {
        let CallbackWork {
            receive,
            completion,
        } = work;
        let ticket = ticket_in(&slot.begin.ticket);
        let actual = actual_in(&slot.begin.actual);
        let inner = self.clone();
        // Registration installs this owned waiter immediately. Dropping Begin
        // cannot abandon a callback waiting for accepted `weft-writeback` work to complete.
        self.callbacks.tasks.spawn(async move {
            // Acquisition precedes both callback turn and snapshot ordering.
            // This original owned waiter retains one reference through done/drained;
            // the publisher reply and every `weft-writeback` Job clone that same Arc.
            let file_use = inner.acquire_writeback_use().await;
            let completed = slot.clone();
            let result = match &file_use {
                Ok(file_use) => {
                    let _turn = inner.callbacks.turn.lock().await;
                    let order = inner.snapshots.clone().write_owned().await;
                    let delivery = slot.clone();
                    let replying = inner.clone();
                    let reply_use = file_use.clone();
                    let result = if inner.live_publications.contains(&ticket.operation_id) {
                        inner
                            .publisher
                            .live_callback(
                                ticket,
                                actual,
                                move |operation, actual| async move {
                                    replying
                                        .live_publication_callback(
                                            &operation, actual, &order, &reply_use,
                                        )
                                        .await
                                        .map_err(|error| {
                                            publisher::Error::Inspection(Arc::new(error))
                                        })
                                },
                                move |result| async move {
                                    let dto = result.unwrap_or_else(|error| {
                                        wire::CallbackDelivery::Failed {
                                            error: snapshot::error(error.into()),
                                        }
                                    });
                                    delivery.delivery.send_replace(Some(dto));
                                    receive.await.unwrap_or(Err(publisher::Error::ReplyLost))
                                },
                            )
                            .map(|task| task.wait().map(|result| result.map(|_| ())).boxed())
                    } else {
                        inner
                            .publisher
                            .callback(ticket, actual, move |result| async move {
                                replying
                                    .reply_callback(delivery, receive, order, result, reply_use)
                                    .await
                            })
                            .map(|task| task.wait().map(|result| result.map(|_| ())).boxed())
                    };
                    match result {
                        Ok(task) => completed.completion_result(task.await),
                        Err(error) => {
                            // No callback was admitted. There is no native SQL result
                            // to wait for; make rejection replayable without a second lane.
                            completed
                                .delivery
                                .send_replace(Some(wire::CallbackDelivery::Failed {
                                    error: snapshot::error(error.clone().into()),
                                }));
                            Err(error.into())
                        }
                    }
                }
                // No publisher or `weft-writeback` Job was admitted. Keep the original
                // replayable failed delivery; Registry::drain still requires
                // actual Complete (or proven exit), as for admission rejection.
                Err(error) => Err(error.clone()),
            };
            if completed.delivery.borrow().is_none() {
                let error = result
                    .clone()
                    .err()
                    .unwrap_or(Error::Publisher(publisher::Error::ReplyLost));
                completed
                    .delivery
                    .send_replace(Some(wire::CallbackDelivery::Failed {
                        error: snapshot::error(error),
                    }));
            }
            if let Err(error) = &result {
                inner.retain_if_fatal(error);
            }
            completed.drained.store(true, Ordering::Release);
            completion.finish(result);
        });
    }

    async fn reply_callback(
        self: &Arc<Self>,
        delivery: Arc<Slot>,
        receive: NativeReplyCompletion,
        order: tokio::sync::OwnedRwLockWriteGuard<()>,
        result: publisher::Result<catalog::PublicationCallbackResult>,
        file_use: Arc<FileUse>,
    ) -> publisher::Result<()> {
        if let Err(publisher::Error::Catalog(catalog::CatalogError::ObsoleteRejected { reason })) =
            &result
        {
            delivery.obsolete.get_or_init(|| *reason);
        }
        let (dto, conversion) = match result {
            Ok(result) => {
                let started = Instant::now();
                match self
                    .callback_delivery(&delivery.begin.actual, result, &order, &file_use)
                    .await
                {
                    Ok(dto) => (dto, Ok(())),
                    Err(error) => {
                        // Record conversion work before delivery/Complete can wait.
                        super::database_failure(
                            "native_callback",
                            "callback_delivery",
                            "delivery_work",
                            started.elapsed(),
                            &error,
                        );
                        (
                            wire::CallbackDelivery::Failed {
                                error: snapshot::error(error.clone()),
                            },
                            Err(error),
                        )
                    }
                }
            }
            Err(error) => (
                wire::CallbackDelivery::Failed {
                    error: snapshot::error(error.into()),
                },
                Ok(()),
            ),
        };
        // Never hold the mutation gate across the native block or its
        // independent Complete. SQL and the complete DTO precede release.
        drop(order);
        delivery.delivery.send_replace(Some(dto));
        // SQL errors are delivered too. Only actual Complete (or proven
        // process exit) discharges the Gate's native-reply lease.
        let replied = receive.await.unwrap_or(Err(publisher::Error::ReplyLost));
        if let Err(error) = conversion {
            self.fail(error);
            return Err(publisher::Error::ReplyLost);
        }
        replied
    }

    pub(super) async fn complete_callback(
        &self,
        request: wire::CompleteCallbackRequest,
    ) -> Result<()> {
        let _completion = self
            .callbacks
            .completions
            .clone()
            .try_acquire_owned()
            .map_err(|_| super::capacity("host_callback_completions", MAX_ACTIVE, MAX_ACTIVE))?;
        let slot = self.signal_callback(request)?;
        slot.done.wait().await
    }

    pub(super) fn capture(
        &self,
        request: wire::CaptureCallbackRequest,
    ) -> Result<Option<wire::CallbackTicket>> {
        self.check_session(&request.session, false)?;
        let names = match &request.actual {
            wire::ActualCallback::Create { name, .. }
            | wire::ActualCallback::Remove { name, .. } => vec![name],
            wire::ActualCallback::Rename {
                source_name,
                destination_name,
                ..
            } => vec![source_name, destination_name],
        };
        let mut operation = None;
        for name in names {
            if let Some((id, _)) = catalog::temporary_operation(name) {
                if operation.as_ref().is_some_and(|old| old != &id) {
                    return Err(publisher::Error::CallbackMismatch.into());
                }
                operation = Some(id);
            } else if name.starts_with(".weft-publish-") {
                return Err(publisher::Error::CallbackMismatch.into());
            }
        }
        operation
            .map(|operation_id| {
                self.ticket(wire::CallbackTicketRequest {
                    session: request.session,
                    operation_id,
                })
            })
            .transpose()
    }

    pub(super) fn ticket(
        &self,
        request: wire::CallbackTicketRequest,
    ) -> Result<wire::CallbackTicket> {
        let gate = self.admission.lock().expect("mount admission");
        let native = gate.session.as_ref().ok_or(Error::Conflict)?;
        if native.session != request.session || native.drained {
            return Err(Error::Conflict);
        }
        let session = native.attached.as_ref().ok_or(Error::Conflict)?;
        Ok(ticket_out(self.publisher.callback_ticket(
            &session.session_id,
            &request.operation_id,
        )?))
    }

    async fn callback_delivery(
        &self,
        actual: &wire::ActualCallback,
        result: catalog::PublicationCallbackResult,
        barrier: &impl snapshot::SnapshotBarrier,
        file_use: &Arc<FileUse>,
    ) -> Result<wire::CallbackDelivery> {
        // The publication receipt can name a different inode: reproject retire
        // returns the new installed entry while the actual remove targets old.
        // Bind the native result to the exact issued operands, never FileId alone.
        let refresh_source = generation_refresh_source(actual, &result)?;
        let candidates =
            std::iter::once(refresh_source.as_ref().unwrap_or(&result.staging.temporary))
                .chain(result.staging.old_temporary.iter())
                .chain(result.staging.source.iter());
        let mut identity = None;
        for candidate in candidates {
            let matches = match actual {
                wire::ActualCallback::Create {
                    parent,
                    name,
                    kind,
                    link_target,
                } => {
                    candidate.parent.0 == *parent
                        && candidate.name == *name
                        && candidate.kind == snapshot::kind(kind)
                        && candidate.link_target == *link_target
                }
                wire::ActualCallback::Rename {
                    file_id,
                    native_incarnation,
                    source_parent,
                    source_name,
                    ..
                } => {
                    candidate.file_id.0 == *file_id
                        && candidate.native_incarnation == *native_incarnation
                        && candidate.parent.0 == *source_parent
                        && candidate.name == *source_name
                }
                wire::ActualCallback::Remove {
                    file_id,
                    native_incarnation,
                    parent,
                    name,
                } => {
                    candidate.file_id.0 == *file_id
                        && candidate.native_incarnation == *native_incarnation
                        && candidate.parent.0 == *parent
                        && candidate.name == *name
                }
            };
            if matches {
                if identity.as_ref().is_some_and(|old: &catalog::Entry| {
                    old.occurrence_id != candidate.occurrence_id
                        || old.native_incarnation != candidate.native_incarnation
                }) {
                    return Err(Error::Conflict);
                }
                identity = Some(candidate.clone());
            }
        }
        let identity = identity.ok_or(Error::Conflict)?;
        let (source, destination, over_identity) = match actual {
            wire::ActualCallback::Create { parent, .. }
            | wire::ActualCallback::Remove { parent, .. } => (*parent, None, None),
            wire::ActualCallback::Rename {
                source_parent,
                destination_parent,
                over_file_id,
                over_native_incarnation,
                ..
            } => {
                let over = match (*over_file_id, *over_native_incarnation) {
                    (Some(file), Some(incarnation)) => Some((file, incarnation)),
                    (None, None) => None,
                    _ => return Err(Error::Conflict),
                };
                (*source_parent, Some(*destination_parent), over)
            }
        };
        let over = over_identity
            .map(|(id, incarnation)| {
                result
                    .staging
                    .destination
                    .as_ref()
                    .filter(|entry| {
                        entry.file_id.0 == id && entry.native_incarnation == incarnation
                    })
                    .map(|entry| (entry.occurrence_id.0, entry.native_incarnation))
                    .ok_or(Error::Conflict)
            })
            .transpose()?;
        // An already-applied v8 rename (temp -> old/public) can still be
        // replayed. Its actual overItem is the deleted old directory.
        if let Some((occurrence, incarnation)) = over
            && matches!(&result.staging.publication.intent.change, catalog::PublicationChange::Put { desired, .. }
                if desired.kind == catalog::EntryKind::GenerationLink)
        {
            let removed = self
                .catalog
                .attributes_native(
                    &self.options.catalog.mount_id,
                    catalog::OccurrenceId(occurrence),
                    incarnation,
                )
                .await?;
            if removed.entry.present || removed.attributes.link_count != 0 {
                return Err(Error::Conflict);
            }
        }
        let observed = self
            .catalog
            .attributes_native(
                &self.options.catalog.mount_id,
                identity.occurrence_id,
                identity.native_incarnation,
            )
            .await?;
        let exact = observed.entry;
        if exact.file_id != identity.file_id
            || exact.native_incarnation != identity.native_incarnation
            || exact.canonical_item_id != identity.canonical_item_id
        {
            return Err(Error::Conflict);
        }
        if refresh_source.is_some()
            && (exact.parent != result.staging.temporary.parent
                || exact.name != result.staging.temporary.name
                || exact.present != matches!(actual, wire::ActualCallback::Rename { .. })
                || observed.attributes.link_count != u64::from(exact.present))
        {
            return Err(Error::Conflict);
        }
        if matches!(actual, wire::ActualCallback::Remove { .. })
            && exact.present
            && result.entry.as_ref().is_none_or(|entry| entry != &exact)
        {
            return Err(Error::Conflict);
        }
        let mut entry = match result.entry {
            Some(expected) => {
                let observed = self
                    .catalog
                    .attributes_native(
                        &self.options.catalog.mount_id,
                        expected.occurrence_id,
                        expected.native_incarnation,
                    )
                    .await?;
                if observed.entry != expected {
                    return Err(Error::Conflict);
                }
                Some(self.convert_snapshot(observed, barrier, file_use).await?)
            }
            None => None,
        };
        let mutation = self
            .mutation(exact, source, destination, over, barrier, file_use)
            .await?;
        if let Some(entry) = entry.as_mut()
            && entry.entry.identity() == mutation.item.entry.identity()
            && entry.native_incarnation == mutation.item.native_incarnation
        {
            *entry = mutation.item.clone();
        }
        Ok(wire::CallbackDelivery::Applied {
            entry: entry.map(Box::new),
            mutation: Box::new(mutation),
            receipt: result.receipt.map(|value| wire::PublicationReceipt {
                operation_id: value.operation_id,
                occurrence_id: value.occurrence_id.0,
                file_id: value.file_id.0,
                catalog_revision: value.catalog_revision,
            }),
        })
    }
}

// A refresh renames old/public to an absent private name, then removes that
// old subject. The receipt belongs to the distinct new/public. A pre-upgrade
// temp has its own earlier removal, with no publication receipt.
fn generation_refresh_source(
    actual: &wire::ActualCallback,
    result: &catalog::PublicationCallbackResult,
) -> Result<Option<catalog::Entry>> {
    let stage = &result.staging;
    let catalog::PublicationChange::Put {
        expected: None,
        desired,
        replace: Some(stamp),
    } = &stage.publication.intent.change
    else {
        return Ok(None);
    };
    if desired.kind != catalog::EntryKind::GenerationLink {
        return Ok(None);
    }
    let old = stage.destination.as_ref().ok_or(Error::Conflict)?;
    let new = &stage.temporary;
    if stage.source.is_some()
        || stage.old_temporary.is_some()
        || old.stamp() != *stamp
        || old.kind != catalog::EntryKind::Directory
        || new.kind != catalog::EntryKind::Directory
        || old.file_id == new.file_id
        || old.parent != desired.parent
        || old.name != desired.name
        || new.parent != desired.parent
        || new.canonical_item_id != desired.canonical_item_id
    {
        return Err(Error::Conflict);
    }
    let mut subject = old.clone();
    match (stage.phase, actual) {
        (catalog::PublicationStagePhase::Reserved, wire::ActualCallback::Remove { .. }) => {
            let removed = result.entry.as_ref().ok_or(Error::Conflict)?;
            if result.receipt.is_some()
                || removed.present
                || removed.kind != catalog::EntryKind::Directory
                || removed.parent != new.parent
                || removed.name != new.name
                || removed.canonical_item_id != new.canonical_item_id
                || removed.file_id == new.file_id
                || removed.file_id == old.file_id
            {
                return Err(Error::Conflict);
            }
            return Ok(Some(removed.clone()));
        }
        (
            catalog::PublicationStagePhase::Installed,
            wire::ActualCallback::Rename {
                destination_parent,
                destination_name,
                over_file_id,
                over_native_incarnation,
                ..
            },
        ) => {
            if *destination_parent != new.parent.0
                || *destination_name != new.name
                || over_file_id.is_some()
                || over_native_incarnation.is_some()
            {
                return Err(Error::Conflict);
            }
        }
        (catalog::PublicationStagePhase::Applied, wire::ActualCallback::Remove { .. }) => {
            subject.parent = new.parent;
            subject.name.clone_from(&new.name);
        }
        _ => return Ok(None),
    }
    let installed = result.entry.as_ref().ok_or(Error::Conflict)?;
    let receipt = result.receipt.as_ref().ok_or(Error::Conflict)?;
    if receipt.operation_id != stage.publication.intent.operation_id
        || Some(receipt) != stage.publication.receipt.as_ref()
        || receipt.occurrence_id != new.occurrence_id
        || receipt.file_id != new.file_id
        || receipt.native_incarnation != new.native_incarnation
        || installed.occurrence_id != receipt.occurrence_id
        || installed.file_id != receipt.file_id
        || installed.native_incarnation != receipt.native_incarnation
        || installed.revision != receipt.catalog_revision
        || installed.canonical_item_id != new.canonical_item_id
        || installed.parent != desired.parent
        || installed.name != desired.name
        || !installed.present
    {
        return Err(Error::Conflict);
    }
    Ok(Some(subject))
}

pub(super) fn ticket_in(value: &wire::CallbackTicket) -> publisher::CallbackTicket {
    publisher::CallbackTicket {
        session_id: value.session_id.clone(),
        operation_id: value.operation_id.clone(),
        step: value.step,
        direction: match value.direction {
            wire::CallbackDirection::Forward => publisher::Direction::Forward,
            wire::CallbackDirection::Revert => publisher::Direction::Revert,
        },
    }
}
fn ticket_out(value: publisher::CallbackTicket) -> wire::CallbackTicket {
    wire::CallbackTicket {
        session_id: value.session_id,
        operation_id: value.operation_id,
        step: value.step,
        direction: match value.direction {
            publisher::Direction::Forward => wire::CallbackDirection::Forward,
            publisher::Direction::Revert => wire::CallbackDirection::Revert,
        },
    }
}
fn actual_in(value: &wire::ActualCallback) -> catalog::PublicationCallback {
    match value.clone() {
        wire::ActualCallback::Create {
            parent,
            name,
            kind,
            link_target,
        } => catalog::PublicationCallback::Create {
            parent: catalog::OccurrenceId(parent),
            name,
            kind: snapshot::kind(&kind),
            link_target,
        },
        wire::ActualCallback::Rename {
            file_id,
            native_incarnation,
            source_parent,
            source_name,
            destination_parent,
            destination_name,
            over_file_id,
            over_native_incarnation,
        } => catalog::PublicationCallback::Rename {
            file_id: catalog::FileId(file_id),
            native_incarnation,
            source_parent: catalog::OccurrenceId(source_parent),
            source_name,
            destination_parent: catalog::OccurrenceId(destination_parent),
            destination_name,
            over_file_id: over_file_id.map(catalog::FileId),
            over_native_incarnation,
        },
        wire::ActualCallback::Remove {
            file_id,
            native_incarnation,
            parent,
            name,
        } => catalog::PublicationCallback::Remove {
            file_id: catalog::FileId(file_id),
            native_incarnation,
            parent: catalog::OccurrenceId(parent),
            name,
        },
    }
}

#[cfg(test)]
#[path = "callback_tests.rs"]
mod tests;
