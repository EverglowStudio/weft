use crate::{
    rules::{Control, Intent, Reply, Work},
    *,
};
use futures::FutureExt;
use rust_state::{Admission, Clock, Effect, Hub, Input, MonotonicClock, TaskId};
use std::{
    collections::BTreeMap,
    panic::AssertUnwindSafe,
    sync::{Arc, Mutex, MutexGuard},
};
use tokio::sync::watch;

pub struct MediaSession {
    pub(crate) shared: Arc<Shared>,
}

pub(crate) struct Shared {
    owner: Mutex<Owner>,
    states: watch::Sender<Arc<MediaState>>,
    pub(crate) requests: watch::Sender<BackendRequest>,
    pub(crate) source: Arc<dyn MediaSource>,
}

pub(crate) struct Owner {
    pub hub: Hub<Control>,
    clock: MonotonicClock,
    processing: BTreeMap<TaskId, CancellationToken>,
}

#[derive(Default)]
struct Delivery {
    command: Option<BackendRequest>,
    reserved: Option<(TaskId, CancellationToken)>,
}

impl MediaSession {
    /// Take exclusive session ownership of a pinned source. Sharing the source
    /// with another session is unsupported: close releases its handles.
    pub fn open(source: Arc<dyn MediaSource>) -> MediaResult<Arc<Self>> {
        let descriptor = source.descriptor();
        descriptor.validate()?;
        let hub = Hub::new(Control::new(descriptor));
        let (states, _) = watch::channel(hub.view().clone());
        let (requests, _) = watch::channel(hub.state().request.clone());
        Ok(Arc::new(Self {
            shared: Arc::new(Shared {
                source,
                owner: Mutex::new(Owner {
                    hub,
                    clock: MonotonicClock::default(),
                    processing: BTreeMap::new(),
                }),
                states,
                requests,
            }),
        }))
    }

    pub fn snapshot(&self) -> MediaState {
        self.shared.states.borrow().as_ref().clone()
    }

    pub fn reuse_decoder_blocks(&self) -> bool {
        self.shared.source.reuse_decoder_blocks()
    }

    pub fn fragment_starts(&self) -> Vec<u64> {
        self.shared.source.fragment_starts()
    }

    /// Independent coalescing state consumers do not retain the session.
    pub fn states(&self) -> BoxStream<'static, MediaState> {
        let mut receiver = self.shared.states.subscribe();
        Box::pin(async_stream::stream! {
            loop {
                let state = receiver.borrow_and_update().as_ref().clone();
                let closed = state.phase == MediaPhase::Closed;
                yield state;
                if closed || receiver.changed().await.is_err() { break; }
            }
        })
    }

    pub fn command(&self, command: MediaCommand) -> MediaResult<BackendRequest> {
        self.shared
            .dispatch(|_| Input::Send(Intent::Command(command)))?
            .command
            .ok_or(MediaError::Worker)
    }

    /// Cancel and drain; calling this again returns the same retained close result.
    /// Dropping this wait does not abandon cleanup or refund outstanding resources.
    /// Ok delivers the report, including media and cleanup failures. Err only
    /// means this observer could not receive the retained report.
    pub async fn close(&self) -> MediaResult<MediaCloseResult> {
        self.start_close();
        let mut states = self.shared.states.subscribe();
        loop {
            if let Some(result) = states.borrow_and_update().close_result.clone() {
                return Ok(result);
            }
            states.changed().await.map_err(|_| MediaError::Worker)?;
        }
    }

    fn start_close(&self) {
        let _ = self.shared.send(Intent::Command(MediaCommand::Close));
    }
}

impl Drop for MediaSession {
    fn drop(&mut self) {
        self.start_close();
    }
}

impl Shared {
    pub(crate) fn lock(&self) -> MutexGuard<'_, Owner> {
        self.owner.lock().unwrap_or_else(|error| error.into_inner())
    }

    pub(crate) fn ensure_current(&self, generation: Generation) -> MediaResult<()> {
        self.lock().hub.state().ensure_current(generation)
    }

    pub(crate) fn send(self: &Arc<Self>, intent: Intent) -> MediaResult<()> {
        self.dispatch(|_| Input::Send(intent)).map(drop)
    }

    pub(crate) fn fail_operation(self: &Arc<Self>, generation: Generation, error: MediaError) {
        let _ = self.send(Intent::Failed(generation, error));
    }

    pub(crate) fn reserve(
        self: &Arc<Self>,
        generation: Generation,
        kind: ResourceKind,
        bytes: u64,
        priority: WorkPriority,
    ) -> MediaResult<ResourceLease> {
        let (id, cancel) = self
            .dispatch(|_| Input::Send(Intent::Reserve(generation, kind, bytes, priority)))?
            .reserved
            .ok_or(MediaError::Worker)?;
        Ok(ResourceLease {
            shared: self.clone(),
            id,
            generation,
            bytes,
            cancel,
        })
    }

    pub(crate) fn finish(
        self: &Arc<Self>,
        resource: &ResourceLease,
        release: bool,
    ) -> MediaResult<()> {
        // Generation replacement may race the future's last poll. Select the
        // completion path while holding the same owner as withdrawal.
        let id = resource.id;
        let mut status = Ok(());
        let _ = self.dispatch(|hub| {
            status = hub.state().ensure_current(resource.generation);
            if status.is_ok() && (hub.draining().contains(&id) || resource.cancel.is_cancelled()) {
                status = Err(MediaError::Cancelled);
            }
            if hub.draining().contains(&id) {
                Input::Send(Intent::Drained { id, release })
            } else if hub.pending().contains(&id) || !release {
                Input::Receive {
                    id,
                    reply: Reply::Finished {
                        generation: resource.generation,
                        release,
                    },
                }
            } else {
                Input::Send(Intent::Release(id))
            }
        });
        status
    }

    // The release owner has one concrete type. Keeping it outside the
    // generic input closure also keeps its completion callback non-recursive.
    fn close_source(self: &Arc<Self>, id: TaskId, generation: Generation) {
        let shared = self.clone();
        // This task owns the session through source completion. Observers
        // may go away; later close calls read the retained terminal state.
        drop(weft_core::spawn(async move {
            let result = AssertUnwindSafe(async { shared.source.close().await })
                .catch_unwind()
                .await
                .unwrap_or(Err(MediaError::Worker));
            let _ = shared.dispatch(|_| Input::Receive {
                id,
                reply: Reply::Closed(generation, result),
            });
        }));
    }

    fn dispatch(
        self: &Arc<Self>,
        input: impl FnOnce(&Hub<Control>) -> Input<Intent, Reply>,
    ) -> MediaResult<Delivery> {
        let mut owner = self.lock();
        let input = input(&owner.hub);
        let sequence = owner.hub.state().request.sequence;
        let now = owner.clock.now_ms();
        let batch = owner.hub.apply(input, now);
        if batch.step.admission != Admission::Applied {
            return Err(MediaError::Stale);
        }
        if let Input::Receive { id, .. } | Input::Send(Intent::Drained { id, .. }) = &batch.input {
            owner.processing.remove(id);
        }
        let mut delivery = Delivery::default();
        let mut cancel = Vec::new();
        let mut close = None;
        for effect in batch.step.effects {
            match effect {
                Effect::Run {
                    id,
                    work: Work::Process(_),
                } => {
                    let token = CancellationToken::new();
                    owner.processing.insert(id, token.clone());
                    delivery.reserved = Some((id, token));
                }
                Effect::Run {
                    id,
                    work: Work::CloseSource(generation),
                } => close = Some((id, generation)),
                Effect::Cancel { id } => {
                    if let Some(token) = owner.processing.get(&id) {
                        cancel.push(token.clone());
                    }
                }
                Effect::Notify { .. } => unreachable!("media work requires completion"),
            }
        }
        let request = &owner.hub.state().request;
        if matches!(batch.input, Input::Send(Intent::Command(_))) {
            delivery.command = Some(request.clone());
        }
        if sequence != request.sequence {
            self.requests.send_replace(request.clone());
        }
        if batch.changed {
            self.states.send_replace(batch.view);
        }
        drop(owner);
        // Cancellation can wake an I/O future which immediately reenters us.
        for token in cancel {
            token.cancel();
        }
        if let Some((id, generation)) = close {
            self.close_source(id, generation);
        }
        match batch.step.facts.into_iter().next() {
            Some(error) => Err(error),
            None => Ok(delivery),
        }
    }
}
