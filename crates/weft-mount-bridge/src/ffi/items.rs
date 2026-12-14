use super::*;
use weft_core::diagnostics::{
    Observation, Operation, Outcome,
    file_io::{Phase, Task, TaskKind, WaitReason},
};

const MAX_RELEASED_RETAINS: usize = 128;
const MAX_IDLE_ATTRIBUTES: usize = 4096;

struct LookupHandoff {
    inner: Arc<Inner>,
    snapshot: Option<Snapshot>,
}

impl LookupHandoff {
    fn take(&mut self) -> Snapshot {
        self.snapshot.take().expect("lookup snapshot")
    }
}

impl Drop for LookupHandoff {
    fn drop(&mut self) {
        if let Some(snapshot) = self.snapshot.take() {
            self.inner.release_snapshot(&snapshot);
            self.inner.spawn_retain_drain();
        }
    }
}

pub(super) struct RetainReservation {
    inner: Arc<Inner>,
    held: bool,
}
impl Drop for RetainReservation {
    fn drop(&mut self) {
        if self.held {
            lock(&self.inner.state).retain_reservations -= 1;
        }
    }
}
impl RetainReservation {
    pub(super) fn receive(mut self, snapshot: &Snapshot) -> Result<()> {
        let mut state = lock(&self.inner.state);
        state.retain_reservations -= 1;
        self.held = false;
        let token = snapshot.retain_id.as_ref().ok_or_else(stale)?;
        track_retain(
            &mut state,
            token,
            snapshot.entry.identity(),
            snapshot.native_incarnation,
        )
    }
}

impl State {
    fn check_retain_capacity(&self, site: ResourceSite) -> Result<()> {
        let used = self.unadopted + self.retain_reservations;
        if used < MAX_METADATA_OPERATIONS {
            return Ok(());
        }
        Err(
            MountError::new(FailureCode::Capacity, "native retain limit reached").with_resource(
                ResourceDiagnostic {
                    site,
                    used: used as u64,
                    limit: MAX_METADATA_OPERATIONS as u64,
                    reserved: self.retain_reservations as u64,
                },
            ),
        )
    }
}

fn track_retain(
    state: &mut State,
    token: &str,
    item: ItemIdentity,
    native_incarnation: u64,
) -> Result<()> {
    if let Some(retained) = state.retains.get(token) {
        return if retained.item == item && retained.native_incarnation == native_incarnation {
            Ok(())
        } else {
            Err(stale())
        };
    }
    if state.released_retains.iter().any(|old| old == token) {
        return Err(stale());
    }
    // Production responses reserve this slot before their RPC. Keep the same
    // bound for direct Rust callers of synchronous retain/select.
    if let Err(error) = state.check_retain_capacity(ResourceSite::BridgeRetainTrack) {
        state
            .reply_failure
            .record(FailureStage::RetainDrain, error.clone());
        return Err(error);
    }
    state.unadopted += 1;
    state.retains.insert(
        token.to_owned(),
        NativeRetain {
            item,
            native_incarnation,
            native_id: None,
        },
    );
    Ok(())
}

fn release_snapshot(state: &mut State, snapshot: &Snapshot) -> Result<()> {
    if let Some(token) = &snapshot.retain_id {
        if state.released_retains.contains(token) {
            return Ok(());
        }
        track_retain(
            state,
            token,
            snapshot.entry.identity(),
            snapshot.native_incarnation,
        )?;
        if state.retains[token].native_id.is_none() {
            state.releases.insert(token.clone());
        }
    }
    Ok(())
}

impl Inner {
    pub(super) fn reserve_retain(self: &Arc<Self>) -> Result<RetainReservation> {
        let mut state = lock(&self.state);
        if state.detached {
            return Err(closed());
        }
        state.check_retain_capacity(ResourceSite::BridgeRetainReserve)?;
        state.retain_reservations += 1;
        Ok(RetainReservation {
            inner: self.clone(),
            held: true,
        })
    }

    pub(super) fn release_snapshot(&self, snapshot: &Snapshot) {
        let mut state = lock(&self.state);
        if let Err(error) = release_snapshot(&mut state, snapshot) {
            state.reply_failure.record(FailureStage::RetainDrain, error);
        }
    }

    pub(super) fn release_unclaimed_retains(&self) {
        let mut state = lock(&self.state);
        let State {
            retains, releases, ..
        } = &mut *state;
        releases.extend(
            retains
                .iter()
                .filter(|(_, value)| value.native_id.is_none())
                .map(|(token, _)| token.clone()),
        );
    }

    /// Joins only retained-token cleanup, never the callback/ordinary tracker
    /// containing the caller. The stored owned completion survives cancellation.
    pub(super) async fn drain_retains(self: &Arc<Self>) -> Result<()> {
        loop {
            let done = {
                let mut state = lock(&self.state);
                if state.detached {
                    return Ok(());
                }
                if let Some(done) = &state.retain_release {
                    done.clone()
                } else if state.releases.is_empty() {
                    return Ok(());
                } else {
                    let inner = self.clone();
                    let task = weft_core::spawn(async move {
                        let result = AssertUnwindSafe(inner.release_retains())
                            .catch_unwind()
                            .await
                            .unwrap_or_else(|_| Err(task_error()));
                        let mut state = lock(&inner.state);
                        if let Err(error) = &result {
                            state
                                .reply_failure
                                .record(FailureStage::RetainDrain, error.clone());
                        }
                        result
                    });
                    let done = Owned::observe(
                        async move { task.wait().await.map_err(|_| task_error())? },
                        || Err(task_error()),
                    );
                    state.retain_release = Some(done.clone());
                    done
                }
            };
            if let Err(error) = done.await {
                self.record_failure(FailureStage::RetainDrain, &error);
                return Err(error);
            }
            let mut state = lock(&self.state);
            // Only a joined completion may leave the active slot. Another
            // drainer may already have started the next batch; keep it owned.
            if state
                .retain_release
                .as_ref()
                .is_some_and(|value| value.completed().is_some_and(|result| result.is_ok()))
            {
                state.retain_release = None;
            }
        }
    }

    async fn release_retains(&self) -> Result<()> {
        loop {
            let pending = {
                let state = lock(&self.state);
                state.releases.first().map(|token| {
                    let value = &state.retains[token];
                    (token.clone(), value.item.clone(), value.native_incarnation)
                })
            };
            let Some((retain_id, item, native_incarnation)) = pending else {
                return Ok(());
            };
            self.client
                .reclaim(ReclaimRequest {
                    target: ItemRequest {
                        session: self.session(),
                        item,
                        native_incarnation,
                    },
                    retain_id: retain_id.clone(),
                })
                .await?;
            let mut state = lock(&self.state);
            state.releases.remove(&retain_id);
            if state
                .retains
                .remove(&retain_id)
                .is_some_and(|v| v.native_id.is_none())
            {
                state.unadopted -= 1;
            }
            if state.released_retains.len() == MAX_RELEASED_RETAINS {
                state.released_retains.pop_front();
            }
            state.released_retains.push_back(retain_id);
        }
    }

    async fn open_handle(
        &self,
        item: &NativeItem,
        io: &mut ItemIo,
        mode: OpenMode,
    ) -> Result<OpenedHandle> {
        if io.reclaimed || io.reclaiming {
            return Err(stale());
        }
        item.paging_epoch.store(0, Ordering::Release);
        io.paging_file = None;
        let read_only = mode == OpenMode::Read && io.write.is_none();
        let slot = if mode == OpenMode::Write {
            &mut io.write
        } else {
            &mut io.read
        };
        // Allocate before the RPC. A lost reply retries the identical host handle,
        // while keeping the slot pending until the host confirms open.
        let handle_id = slot
            .get_or_insert_with(|| HandleSlot {
                id: uuid(),
                opened: false,
            })
            .id
            .clone();
        let opened = self
            .client
            .open(OpenRequest {
                target: item.target(self.session()),
                handle_id: handle_id.clone(),
                mode,
            })
            .await?;
        if opened.handle_id != handle_id {
            return Err(stale());
        }
        item.check(&opened.snapshot)?;
        if let Some(slot) = slot.as_mut() {
            slot.opened = true;
        }
        if read_only && opened.immutable_reader {
            io.paging_file = opened.snapshot.entry.file.clone();
        }
        Ok(opened)
    }

    fn start_lazy_read_open(
        self: &Arc<Self>,
        item: &Arc<NativeItem>,
        io: &mut ItemIo,
        start_close_epoch: u64,
    ) -> Owned<Result<String>> {
        if let Some(pending) = &io.pending_read_open {
            return pending.clone();
        }
        let handle_id = io
            .read
            .get_or_insert_with(|| HandleSlot {
                id: uuid(),
                opened: false,
            })
            .id
            .clone();
        let cleanup_guard = self.admit_cleanup_work();
        let inner = self.clone();
        let item = item.clone();
        let target = item.target(self.session());
        let task = weft_core::spawn(async move {
            let _guard = cleanup_guard;
            let work_inner = inner.clone();
            let work_item = item.clone();
            let work_handle_id = handle_id.clone();
            let outcome = AssertUnwindSafe(async move {
                let opened = work_inner
                    .client
                    .open(OpenRequest {
                        target,
                        handle_id: work_handle_id.clone(),
                        mode: OpenMode::Read,
                    })
                    .await;
                let reconcile = {
                    let mut io = work_item.io.lock().await;
                    let invalidated = io.closed
                        || io.reclaiming
                        || io.reclaimed
                        || work_item.close_epoch.load(Ordering::Acquire) != start_close_epoch;
                    match &opened {
                        Ok(opened)
                            if !invalidated
                                && opened.handle_id == work_handle_id
                                && work_item.check(&opened.snapshot).is_ok()
                                && io
                                    .read
                                    .as_ref()
                                    .is_some_and(|slot| slot.id == work_handle_id) =>
                        {
                            if let Some(slot) = io.read.as_mut() {
                                slot.opened = true;
                            }
                            io.pending_read_open = None;
                            return Ok(work_handle_id);
                        }
                        Ok(_) => true,
                        Err(_) => invalidated,
                    }
                };
                if reconcile {
                    match work_inner.close_reader(work_handle_id.clone()).await {
                        Ok(()) => {
                            let mut io = work_item.io.lock().await;
                            if io
                                .read
                                .as_ref()
                                .is_some_and(|slot| slot.id == work_handle_id)
                            {
                                io.read = None;
                            }
                            io.pending_read_open = None;
                        }
                        Err(error) => {
                            work_inner.record_failure(FailureStage::BridgeCleanup, &error);
                            work_item.io.lock().await.pending_read_open = None;
                        }
                    }
                    return match opened {
                        Ok(opened) if opened.handle_id != work_handle_id => Err(stale()),
                        Ok(opened) => {
                            work_item.check(&opened.snapshot)?;
                            Err(handle_closed())
                        }
                        Err(error) => Err(error),
                    };
                }
                work_item.io.lock().await.pending_read_open = None;
                Err(opened.expect_err("non-reconciled lazy open failed"))
            })
            .catch_unwind()
            .await;
            match outcome {
                Ok(result) => result,
                Err(_) => {
                    item.io.lock().await.pending_read_open = None;
                    let error = task_error();
                    inner.record_failure(FailureStage::BridgeCleanup, &error);
                    Err(error)
                }
            }
        });
        let owned = Owned::observe(
            async move { task.wait().await.map_err(|_| task_error())? },
            || Err(task_error()),
        );
        io.pending_read_open = Some(owned.clone());
        owned
    }

    async fn lock_io_after_pending_read_open(
        item: &NativeItem,
    ) -> tokio::sync::MutexGuard<'_, ItemIo> {
        loop {
            let io = item.io.lock().await;
            if let Some(pending) = io.pending_read_open.clone() {
                drop(io);
                let _ = pending.wait().await;
                continue;
            }
            return io;
        }
    }

    // Explicit close, reclaim and invalidated lazy opens all own this RPC
    // through completion. Failure retains the slot for the next cleanup attempt.
    async fn close_reader(&self, id: String) -> Result<()> {
        let task = Task::begin(TaskKind::Close, None);
        let result = task
            .context()
            .phase(Phase::RpcDrain, WaitReason::OwnedDrain)
            .observe(self.client.close(self.handle(id)))
            .await;
        task.finish(
            if result.is_ok() {
                Outcome::Succeeded
            } else {
                Outcome::Failed
            },
            result.is_ok(),
        );
        result
    }

    async fn close_handles(&self, io: &mut ItemIo) -> Result<()> {
        let mut failure = None;
        if let Some(id) = &io.pending_page_close {
            match self.close_reader(id.clone()).await {
                Ok(()) => io.pending_page_close = None,
                Err(error) => failure = Some(error),
            }
        }
        for (slot, read) in [(&mut io.read, true), (&mut io.write, false)] {
            if let Some(handle) = slot.as_ref() {
                let result = if read {
                    self.close_reader(handle.id.clone()).await
                } else {
                    self.client.close(self.handle(handle.id.clone())).await
                };
                match result {
                    Ok(()) => *slot = None,
                    Err(error) => {
                        failure.get_or_insert(error);
                    }
                }
            }
        }
        failure.map_or(Ok(()), Err)
    }
}

impl State {
    // Bound reusable cache entries, independently of keys pinned by live FSItems.
    fn make_idle_room(&mut self) {
        if self.idle_high.len() == MAX_IDLE_ATTRIBUTES {
            let (_, key) = self.idle_high.pop_first().expect("full attribute cache");
            self.high.remove(&key);
        }
    }

    fn release_native_item(&mut self, native_id: u64) {
        let Some(item) = self.items.remove(&native_id) else {
            return;
        };
        let key = item.key();
        let version = self.high.get_mut(&key).expect("native attributes");
        version.owners -= 1;
        if version.owners == 0 {
            let sequence = version.sequence;
            self.make_idle_room();
            self.idle_high.insert((sequence, key));
        }
        self.forget_directory(native_id);
    }
}

impl MountBridge {
    fn select(state: &mut State, native_id: u64, mut snapshot: Snapshot) -> Result<Snapshot> {
        snapshot.validate()?;
        if native_id != 0 {
            let item = state.items.get(&native_id).ok_or_else(stale)?;
            item.check(&snapshot)?;
        }
        let key = native_key(&snapshot);
        if let Some(high) = state.high.get_mut(&key) {
            if high.sequence > snapshot.sequence {
                snapshot.sequence = high.sequence;
                snapshot.attributes = high.attributes.clone();
            } else if high.sequence == snapshot.sequence {
                if high.attributes != snapshot.attributes {
                    return Err(stale());
                }
            } else {
                if high.owners == 0 {
                    state.idle_high.remove(&(high.sequence, key));
                    state.idle_high.insert((snapshot.sequence, key));
                }
                high.sequence = snapshot.sequence;
                high.attributes = snapshot.attributes.clone();
            }
        } else {
            // A sequence is ordered for a given physical identity. Eviction of
            // a different identity cannot invalidate this snapshot or its cookie.
            state.make_idle_room();
            state.idle_high.insert((snapshot.sequence, key));
            state.high.insert(
                key,
                AttributesVersion {
                    owners: 0,
                    sequence: snapshot.sequence,
                    attributes: snapshot.attributes.clone(),
                },
            );
        }
        Ok(snapshot)
    }
}

#[uniffi::export]
impl MountBridge {
    /// Call under the native Items lock, together with FSItem creation/delivery.
    pub fn retain_item(&self, snapshot: Snapshot) -> Result<u64> {
        let mut state = lock(&self.inner.state);
        // A captured publisher Create may still need to deliver its FSItem
        // during detach. This synchronous step performs no ordinary host work.
        if state.detached {
            return Err(closed());
        }
        // Queue before every fallible selection/admission step. Successful
        // adoption below removes only this token from the release set.
        let token = snapshot.retain_id.as_ref().ok_or_else(stale)?.clone();
        if state.released_retains.contains(&token) || state.releases.contains(&token) {
            return Err(stale());
        }
        release_snapshot(&mut state, &snapshot)?;
        let key = native_key(&snapshot);
        if let Some(native_id) = state.retains.get(&token).and_then(|v| v.native_id) {
            if state.current_items.get(&key) != Some(&native_id) {
                return Err(stale());
            }
            Self::select(&mut state, native_id, snapshot)?;
            return Ok(native_id);
        }
        if let Some(native_id) = state.current_items.get(&key).copied() {
            Self::select(&mut state, native_id, snapshot)?;
            // The existing native keeps its original exact token. The fresh
            // alias token remains queued for owned release outside the Items lock.
            return Ok(native_id);
        }
        let snapshot = Self::select(&mut state, 0, snapshot)?;
        let native_id = state.next_native.checked_add(1).ok_or_else(capacity)?;
        state.next_native = native_id;
        let retained = state.retains.get_mut(&token).ok_or_else(stale)?;
        retained.native_id = Some(native_id);
        state.releases.remove(&token);
        state.unadopted -= 1;
        let high = state
            .high
            .get_mut(&key)
            .expect("selected native attributes");
        high.owners += 1;
        let sequence = high.sequence;
        state.idle_high.remove(&(sequence, key));
        state.items.insert(
            native_id,
            Arc::new(NativeItem {
                identity: snapshot.entry.identity(),
                native_incarnation: snapshot.native_incarnation,
                retain_id: token,
                kind: snapshot.entry.kind,
                close_epoch: AtomicU64::new(0),
                paging_epoch: AtomicU64::new(0),
                io: AsyncMutex::new(ItemIo::default()),
            }),
        );
        state.current_items.insert(key, native_id);
        Ok(native_id)
    }

    /// Call inside the successful FSItem.tryReclaim block, under the same Items
    /// lock as retain/delivery. Disconnect deduplication before asynchronous
    /// cleanup starts; a subsequent lookup must receive a fresh native ID.
    /// Repeated retirement, including after exact cleanup, is an idempotent no-op.
    pub fn retire_item(&self, native_id: u64) -> Result<()> {
        let mut state = lock(&self.inner.state);
        if let Some(key) = state.items.get(&native_id).map(|item| item.key())
            && state.current_items.get(&key) == Some(&native_id)
        {
            state.current_items.remove(&key);
        }
        Ok(())
    }

    /// Synchronous and I/O-free. Construct FSItem.Attributes only after this
    /// function while holding the same native delivery/reclaim lock.
    pub fn select_snapshot(&self, native_id: u64, snapshot: Snapshot) -> Result<Snapshot> {
        let mut state = lock(&self.inner.state);
        if !state.detached {
            release_snapshot(&mut state, &snapshot)?;
        }
        Self::select(&mut state, native_id, snapshot)
    }

    /// The bootstrap root has a separate host session pin. Native activation
    /// obtains a fresh token only when the root is actually delivered to FSKit.
    pub async fn root_item(&self) -> Result<Snapshot> {
        let inner = self.inner.clone();
        self.owned(async move {
            let reservation = inner.reserve_retain()?;
            let snapshot = inner.client.get_root(inner.session().mount_id).await?;
            reservation.receive(&snapshot)?;
            Ok(snapshot)
        })
        .await
    }

    /// Call outside the native Items lock after real reply/rollback cleanup.
    /// Duplicate observers share the same owned release, including its failure.
    pub async fn drain_native_retains(&self) -> Result<()> {
        self.inner.drain_retains().await
    }

    pub async fn lookup_item(&self, parent_native_id: u64, name: String) -> Result<Snapshot> {
        let inner = self.inner.clone();
        let target = inner.item(parent_native_id)?.target(inner.session());
        // Declare `_meta_guard` before `rx` so dropping this future drops `rx`
        // first (arming retain drain if a handoff is already buffered) before
        // releasing the metadata lane slot.
        let _meta_guard = inner.admit(Lane::Metadata, false)?;
        let reservation = inner.reserve_retain()?;
        let cleanup_guard = inner.admit_cleanup_work();
        let (tx, rx) = tokio::sync::oneshot::channel::<Result<LookupHandoff>>();
        let handoff_inner = inner.clone();
        let _ = weft_core::spawn(async move {
            let _guard = cleanup_guard;
            let result = AssertUnwindSafe(async move {
                let snapshot = handoff_inner
                    .client
                    .lookup(LookupRequest { target, name })
                    .await?;
                reservation.receive(&snapshot)?;
                Ok(LookupHandoff {
                    inner: handoff_inner.clone(),
                    snapshot: Some(snapshot),
                })
            })
            .catch_unwind()
            .await
            .unwrap_or_else(|_| Err(task_error()));
            match result {
                Ok(handoff) => {
                    if let Err(Ok(mut returned)) = tx.send(Ok(handoff))
                        && let Some(snapshot) = returned.snapshot.take()
                    {
                        inner.release_snapshot(&snapshot);
                        let _ = inner.drain_retains().await;
                    }
                }
                Err(error) => {
                    let _ = tx.send(Err(error));
                }
            }
        });
        let mut handoff = rx.await.map_err(|_| task_error())??;
        Ok(handoff.take())
    }
    pub async fn get_item(&self, native_id: u64) -> Result<Snapshot> {
        let inner = self.inner.clone();
        let item = inner.item(native_id)?;
        self.owned_cancellable(Lane::Metadata, move |cancel| {
            async move {
                let snapshot = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return Err(cancelled()),
                    result = inner.client.get(item.target(inner.session())) => result?,
                };
                item.check(&snapshot)?;
                Ok(snapshot)
            }
            .boxed()
        })
        .await
    }
    pub async fn readlink_item(&self, native_id: u64) -> Result<String> {
        let inner = self.inner.clone();
        let target = inner.target(native_id)?;
        self.owned_cancellable(Lane::Metadata, move |cancel| {
            async move {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => Err(cancelled()),
                    result = inner.client.readlink(target) => result,
                }
            }
            .boxed()
        })
        .await
    }
    pub async fn set_attributes(
        &self,
        native_id: u64,
        update: AttributeUpdate,
    ) -> Result<Snapshot> {
        let inner = self.inner.clone();
        let item = inner.item(native_id)?;
        self.owned(async move {
            let snapshot = inner
                .client
                .set_attributes(SetAttributesRequest {
                    target: item.target(inner.session()),
                    operation_id: uuid(),
                    update,
                })
                .await?;
            item.check(&snapshot)?;
            Ok(snapshot)
        })
        .await
    }
    pub async fn get_xattr(&self, native_id: u64, name: String) -> Result<Vec<u8>> {
        let inner = self.inner.clone();
        let target = inner.target(native_id)?;
        self.owned_cancellable(Lane::Metadata, move |cancel| {
            async move {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => Err(cancelled()),
                    result = inner.client.get_xattr(XattrRequest { target, name }) => result,
                }
            }
            .boxed()
        })
        .await
    }
    pub async fn list_xattrs(&self, native_id: u64) -> Result<Vec<String>> {
        let inner = self.inner.clone();
        let target = inner.target(native_id)?;
        self.owned_cancellable(Lane::Metadata, move |cancel| {
            async move {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => Err(cancelled()),
                    result = inner.client.list_xattrs(target) => result,
                }
            }
            .boxed()
        })
        .await
    }
    pub async fn set_xattr(
        &self,
        native_id: u64,
        name: String,
        value: Vec<u8>,
        policy: XattrPolicy,
    ) -> Result<Snapshot> {
        let inner = self.inner.clone();
        let item = inner.item(native_id)?;
        self.owned(async move {
            let snapshot = inner
                .client
                .set_xattr(SetXattrRequest {
                    target: item.target(inner.session()),
                    operation_id: uuid(),
                    name,
                    value,
                    policy,
                })
                .await?;
            item.check(&snapshot)?;
            Ok(snapshot)
        })
        .await
    }
    pub async fn open_item(&self, native_id: u64, mode: OpenMode) -> Result<Snapshot> {
        let inner = self.inner.clone();
        let item = inner.item(native_id)?;
        self.owned(async move {
            let mut io = Inner::lock_io_after_pending_read_open(&item).await;
            let snapshot = inner.open_handle(&item, &mut io, mode).await?.snapshot;
            io.closed = false;
            Ok(snapshot)
        })
        .await
    }
    /// Capture once per native callback. A later block of a page read cannot
    /// fall back to an ordinary reader following a concurrent reopen.
    pub fn kernel_paging_epoch(&self, native_id: u64) -> Result<u64> {
        Ok(self
            .inner
            .item(native_id)?
            .paging_epoch
            .load(Ordering::Acquire))
    }

    /// FSKit can request a mapped page after its final descriptor close. Such
    /// reads have no matching future close and must never revive the old handle.
    pub async fn read_kernel_item(
        &self,
        native_id: u64,
        epoch: u64,
        offset: u64,
        length: u32,
    ) -> Result<ReadResult> {
        if epoch == 0 {
            return self.read_item(native_id, offset, length).await;
        }
        bound(length as usize <= MAX_BLOCK_BYTES)?;
        let inner = self.inner.clone();
        let item = inner.item(native_id)?;
        // Cancellation frees the observer's read permit immediately. Detach
        // still waits for the worker to reconcile its temporary UUID.
        let _permit = inner.admit(Lane::Read, false)?;
        let transfer = Observation::begin(Operation::FileTransfer);
        let result = self
            .inner
            .tracked_cancellable(inner.admit_cleanup_work(), move |cancel| {
                async move {
                    let mut io = tokio::select! {
                        biased;
                        _ = cancel.cancelled() => return Err(cancelled()),
                        guard = item.io.lock() => guard,
                    };
                    if io.reclaimed
                        || io.reclaiming
                        || lock(&inner.state).current_items.get(&item.key()) != Some(&native_id)
                    {
                        return Err(stale());
                    }
                    if !io.closed
                        || io.read.is_some()
                        || io.write.is_some()
                        || io.pending_page_close.is_some()
                        || item.paging_epoch.load(Ordering::Acquire) != epoch
                        || item.close_epoch.load(Ordering::Acquire) != epoch
                    {
                        return Err(handle_closed());
                    }
                    let expected = io.paging_file.clone().ok_or_else(handle_closed)?;
                    let handle_id = uuid();
                    io.pending_page_close = Some(handle_id.clone());
                    // Await Open even on observer cancellation. An uncertain Open
                    // and its Close must always use the same fresh UUID.
                    let read = async {
                        let opened = inner
                            .client
                            .open(OpenRequest {
                                target: item.target(inner.session()),
                                handle_id: handle_id.clone(),
                                mode: OpenMode::Read,
                            })
                            .await?;
                        item.check(&opened.snapshot)?;
                        if opened.handle_id != handle_id
                            || !opened.immutable_reader
                            || opened.snapshot.entry.file.as_ref() != Some(&expected)
                        {
                            return Err(stale());
                        }
                        let result = tokio::select! {
                            biased;
                            _ = cancel.cancelled() => return Err(cancelled()),
                            result = inner.client.read(ReadRequest {
                                handle: inner.handle(handle_id.clone()), offset, length
                            }) => result?,
                        };
                        bound(result.data.len() <= length as usize)?;
                        item.check(&result.snapshot)?;
                        if result.snapshot.entry.file.as_ref() != Some(&expected) {
                            return Err(stale());
                        }
                        Ok(result)
                    }
                    .await;
                    let close = inner.close_reader(handle_id).await;
                    if let Err(error) = &close {
                        inner.record_failure(FailureStage::BridgeCleanup, error);
                    } else {
                        io.pending_page_close = None;
                    }
                    let result = read?;
                    close?;
                    if item.close_epoch.load(Ordering::Acquire) != epoch
                        || lock(&inner.state).current_items.get(&item.key()) != Some(&native_id)
                    {
                        return Err(stale());
                    }
                    Ok(result)
                }
                .boxed()
            })
            .await;
        transfer.finish(if result.is_ok() {
            Outcome::Succeeded
        } else {
            Outcome::Failed
        });
        result
    }
    pub async fn read_item(&self, native_id: u64, offset: u64, length: u32) -> Result<ReadResult> {
        bound(length as usize <= MAX_BLOCK_BYTES)?;
        let inner = self.inner.clone();
        let item = inner.item(native_id)?;
        let entry_close_epoch = item.close_epoch.load(Ordering::Acquire);
        // Stop at the checked UniFFI reply boundary. A dropped observer is
        // interrupted even if the independent worker is still draining.
        let transfer = Observation::begin(Operation::FileTransfer);
        let read = self.owned_cancellable(Lane::Read, move |cancel| {
            async move {
                let (handle_id, write_guard) = {
                    let mut io = tokio::select! {
                        biased;
                        _ = cancel.cancelled() => return Err(cancelled()),
                        guard = item.io.lock() => guard,
                    };
                    if io.reclaimed || io.reclaiming {
                        return Err(stale());
                    }
                    if io.closed || item.close_epoch.load(Ordering::Acquire) != entry_close_epoch {
                        return Err(handle_closed());
                    }
                    if let Some(write) = io.write.as_ref().and_then(HandleSlot::open_id) {
                        // Keep item.io held for writer-backed reads so same-file dirty
                        // reads stay serialized per item and cannot starve write sealing.
                        (write.to_owned(), Some(io))
                    } else if let Some(read) = io.read.as_ref().and_then(HandleSlot::open_id) {
                        // Release item.io before read-only I/O so concurrent reads on an
                        // immutable file run in parallel and close_item never blocks.
                        let id = read.to_owned();
                        drop(io);
                        (id, None)
                    } else {
                        if cancel.is_cancelled() {
                            return Err(cancelled());
                        }
                        // Run lazy read Open in an owned task and release item.io immediately
                        // so caller cancellation frees item.io and the read lane right away
                        // while the owned task reconciles the pending UUID.
                        let pending = inner.start_lazy_read_open(&item, &mut io, entry_close_epoch);
                        drop(io);
                        let handle_id = tokio::select! {
                            biased;
                            _ = cancel.cancelled() => return Err(cancelled()),
                            result = pending.wait() => result?,
                        };
                        if item.close_epoch.load(Ordering::Acquire) != entry_close_epoch {
                            return Err(handle_closed());
                        }
                        (handle_id, None)
                    }
                };
                let _write_guard = write_guard;
                let result = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return Err(cancelled()),
                    result = inner.client.read(ReadRequest {
                        handle: inner.handle(handle_id),
                        offset,
                        length,
                    }) => result?,
                };
                bound(result.data.len() <= length as usize)?;
                item.check(&result.snapshot)?;
                Ok(result)
            }
            .boxed()
        });
        let result = read.await;
        transfer.finish(if result.is_ok() {
            Outcome::Succeeded
        } else {
            Outcome::Failed
        });
        result
    }
    pub async fn write_item(
        &self,
        native_id: u64,
        offset: u64,
        data: Vec<u8>,
    ) -> Result<WriteResult> {
        bound(data.len() <= MAX_BLOCK_BYTES)?;
        let inner = self.inner.clone();
        let item = inner.item(native_id)?;
        self.owned(async move {
            let mut io = Inner::lock_io_after_pending_read_open(&item).await;
            let handle = inner.open_handle(&item, &mut io, OpenMode::Write).await?;
            io.closed = false;
            let length = data.len();
            let result = inner
                .client
                .write(WriteRequest {
                    handle: inner.handle(handle.handle_id),
                    operation_id: uuid(),
                    offset,
                    data,
                })
                .await?;
            bound(result.written as usize <= length)?;
            item.check(&result.snapshot)?;
            Ok(result)
        })
        .await
    }
    pub async fn truncate_item(&self, native_id: u64, size: u64) -> Result<Snapshot> {
        let inner = self.inner.clone();
        let item = inner.item(native_id)?;
        self.owned(async move {
            let mut io = Inner::lock_io_after_pending_read_open(&item).await;
            let handle = inner.open_handle(&item, &mut io, OpenMode::Write).await?;
            io.closed = false;
            let snapshot = inner
                .client
                .truncate(TruncateRequest {
                    handle: inner.handle(handle.handle_id),
                    operation_id: uuid(),
                    size,
                })
                .await?;
            item.check(&snapshot)?;
            Ok(snapshot)
        })
        .await
    }
    pub async fn flush_item(&self, native_id: u64) -> Result<Snapshot> {
        let inner = self.inner.clone();
        let item = inner.item(native_id)?;
        self.owned(async move {
            let io = item.io.lock().await;
            if io.reclaimed || io.reclaiming {
                return Err(stale());
            }
            let snapshot = if let Some(id) = io
                .write
                .as_ref()
                .and_then(HandleSlot::open_id)
                .or_else(|| io.read.as_ref().and_then(HandleSlot::open_id))
            {
                inner.client.flush(inner.handle(id.to_owned())).await?
            } else {
                inner.client.get(item.target(inner.session())).await?
            };
            item.check(&snapshot)?;
            Ok(snapshot)
        })
        .await
    }
    /// FSKit closes all kernel references to the item in one callback, without
    /// an FD or mode. Close every Rust-owned mode on the dedicated cleanup lane,
    /// retaining any failed handle and invalidating racing reads.
    pub async fn close_item(&self, native_id: u64) -> Result<()> {
        if self.after_detach().await? {
            let item = self.inner.item(native_id)?;
            let io = item.io.lock().await;
            return bound(io.read.is_none() && io.write.is_none());
        }
        let inner = self.inner.clone();
        let item = inner.item(native_id)?;
        let epoch = item.close_epoch.fetch_add(1, Ordering::AcqRel) + 1;
        self.inner
            .owned_cleanup(CleanupLane::Close, async move {
                let mut io = loop {
                    let mut io = item.io.lock().await;
                    io.closed = true;
                    if let Some(pending) = io.pending_read_open.clone() {
                        drop(io);
                        let _ = pending.wait().await;
                        continue;
                    }
                    break io;
                };
                let allow_pages = io.paging_file.is_some()
                    && io.write.is_none()
                    && io.read.as_ref().and_then(HandleSlot::open_id).is_some();
                inner.close_handles(&mut io).await?;
                if allow_pages {
                    item.paging_epoch.store(epoch, Ordering::Release);
                }
                Ok(())
            })
            .await
    }
    pub async fn reclaim_item(&self, native_id: u64) -> Result<()> {
        // Native callers already retired under their Items lock. Keep direct
        // Rust cleanup safe as well; this cannot reconnect a retired identity.
        self.retire_item(native_id)?;
        // Rollback of an escaped publisher reply can happen while detach is
        // waiting for that very reply. Never wait for detach from this path.
        if lock(&self.inner.state).detached {
            let mut state = lock(&self.inner.state);
            state.release_native_item(native_id);
            return Ok(());
        }
        let inner = self.inner.clone();
        let item = match inner.item(native_id) {
            Ok(item) => item,
            // Native IDs never recycle; an already completed reclaim is safe.
            Err(_) => return Ok(()),
        };
        item.close_epoch.fetch_add(1, Ordering::AcqRel);
        self.inner
            .owned_cleanup(CleanupLane::Reclaim, async move {
                let mut io = loop {
                    let mut io = item.io.lock().await;
                    if io.reclaimed {
                        return Ok(());
                    }
                    io.reclaiming = true;
                    io.closed = true;
                    if let Some(pending) = io.pending_read_open.clone() {
                        drop(io);
                        let _ = pending.wait().await;
                        continue;
                    }
                    break io;
                };
                inner.close_handles(&mut io).await?;
                {
                    let mut state = lock(&inner.state);
                    if !state.detached {
                        if !state.retains.contains_key(&item.retain_id) {
                            return Err(stale());
                        }
                        state.releases.insert(item.retain_id.clone());
                    }
                }
                inner.drain_retains().await?;
                io.reclaimed = true;
                let mut state = lock(&inner.state);
                state.release_native_item(native_id);
                // Keep the bounded attribute watermark for aliases/new native owners.
                Ok(())
            })
            .await
    }

    pub fn create_actual(
        &self,
        parent_native_id: u64,
        name: String,
        kind: EntryKind,
        link_target: Option<String>,
    ) -> Result<ActualCallback> {
        // Classification only: host ticket + catalog prepared-root validation
        // authorize this target. Ordinary symlink creation remains unsupported.
        let kind = if kind == EntryKind::CycleLink
            && link_target
                .as_deref()
                .and_then(|target| target.strip_prefix(".weft-publish-generation-"))
                .is_some_and(|id| {
                    uuid::Uuid::parse_str(id).is_ok_and(|parsed| parsed.to_string() == id)
                }) {
            EntryKind::GenerationLink
        } else {
            kind
        };
        let actual = ActualCallback::Create {
            parent: self.inner.item(parent_native_id)?.identity.occurrence_id,
            name,
            kind,
            link_target,
        };
        actual.validate()?;
        Ok(actual)
    }
    #[allow(clippy::too_many_arguments)]
    pub fn rename_actual(
        &self,
        native_id: u64,
        source_parent_native_id: u64,
        source_name: String,
        destination_parent_native_id: u64,
        destination_name: String,
        over_native_id: Option<u64>,
    ) -> Result<ActualCallback> {
        let item = self.inner.item(native_id)?;
        let over = over_native_id.map(|id| self.inner.item(id)).transpose()?;
        let actual = ActualCallback::Rename {
            file_id: item.identity.file_id,
            native_incarnation: item.native_incarnation,
            source_parent: self
                .inner
                .item(source_parent_native_id)?
                .identity
                .occurrence_id,
            source_name,
            destination_parent: self
                .inner
                .item(destination_parent_native_id)?
                .identity
                .occurrence_id,
            destination_name,
            over_file_id: over.as_ref().map(|item| item.identity.file_id),
            over_native_incarnation: over.as_ref().map(|item| item.native_incarnation),
        };
        actual.validate()?;
        Ok(actual)
    }
    pub fn remove_actual(
        &self,
        native_id: u64,
        parent_native_id: u64,
        name: String,
    ) -> Result<ActualCallback> {
        let item = self.inner.item(native_id)?;
        let actual = ActualCallback::Remove {
            file_id: item.identity.file_id,
            native_incarnation: item.native_incarnation,
            parent: self.inner.item(parent_native_id)?.identity.occurrence_id,
            name,
        };
        actual.validate()?;
        Ok(actual)
    }

    pub async fn create_item(
        &self,
        parent_native_id: u64,
        name: String,
        kind: EntryKind,
        attributes: AttributeUpdate,
    ) -> Result<MutationResult> {
        let inner = self.inner.clone();
        let parent = inner.item(parent_native_id)?.identity.occurrence_id;
        if matches!(kind, EntryKind::CycleLink | EntryKind::GenerationLink) {
            return Err(MountError::new(
                FailureCode::Unsupported,
                "ordinary symlink creation is unsupported",
            ));
        }
        self.owned(async move {
            let reservation = inner.reserve_retain()?;
            let mutation = inner
                .client
                .create(CreateRequest {
                    session: inner.session(),
                    operation_id: uuid(),
                    parent,
                    name,
                    kind,
                    attributes,
                })
                .await?;
            reservation.receive(&mutation.item)?;
            Ok(mutation)
        })
        .await
    }
    #[allow(clippy::too_many_arguments)]
    pub async fn rename_item(
        &self,
        native_id: u64,
        source_parent_native_id: u64,
        source_name: String,
        destination_parent_native_id: u64,
        destination_name: String,
        over_native_id: Option<u64>,
    ) -> Result<MutationResult> {
        let actual = self.rename_actual(
            native_id,
            source_parent_native_id,
            source_name,
            destination_parent_native_id,
            destination_name,
            over_native_id,
        )?;
        let inner = self.inner.clone();
        let source_target = inner.item(source_parent_native_id)?.target(inner.session());
        let destination_target = inner
            .item(destination_parent_native_id)?
            .target(inner.session());
        self.owned(async move {
            let ActualCallback::Rename {
                file_id,
                native_incarnation,
                source_parent: _,
                source_name,
                destination_parent,
                destination_name,
                over_file_id,
                over_native_incarnation,
            } = actual
            else {
                unreachable!()
            };
            // Resolve only this explicit namespace mutation. Open/read/reclaim
            // never re-resolve a path or switch the immutable native identity.
            let source_retain = inner.reserve_retain()?;
            let source = inner
                .client
                .lookup(LookupRequest {
                    target: source_target,
                    name: source_name,
                })
                .await?;
            source_retain.receive(&source)?;
            inner.release_snapshot(&source);
            inner.drain_retains().await?;
            if native_key(&source) != (file_id, native_incarnation) {
                return Err(stale());
            }
            let replace = if let Some(over) = over_file_id {
                let over_retain = inner.reserve_retain()?;
                let entry = inner
                    .client
                    .lookup(LookupRequest {
                        target: destination_target,
                        name: destination_name.clone(),
                    })
                    .await?;
                over_retain.receive(&entry)?;
                inner.release_snapshot(&entry);
                inner.drain_retains().await?;
                if entry.entry.file_id != over
                    || Some(entry.native_incarnation) != over_native_incarnation
                {
                    return Err(stale());
                }
                Some(EntryStamp {
                    occurrence_id: entry.entry.occurrence_id,
                    revision: entry.entry.revision,
                })
            } else {
                None
            };
            let reservation = inner.reserve_retain()?;
            let mutation = inner
                .client
                .rename(RenameRequest {
                    session: inner.session(),
                    operation_id: uuid(),
                    source: EntryStamp {
                        occurrence_id: source.entry.occurrence_id,
                        revision: source.entry.revision,
                    },
                    destination_parent,
                    name: destination_name,
                    replace,
                })
                .await?;
            reservation.receive(&mutation.item)?;
            if native_key(&mutation.item) != (file_id, native_incarnation)
                || mutation.over_item.as_ref().map(native_key)
                    != over_file_id.zip(over_native_incarnation)
            {
                inner.release_snapshot(&mutation.item);
                return Err(stale());
            }
            Ok(mutation)
        })
        .await
    }
    pub async fn remove_item(
        &self,
        native_id: u64,
        parent_native_id: u64,
        name: String,
    ) -> Result<MutationResult> {
        let actual = self.remove_actual(native_id, parent_native_id, name)?;
        let inner = self.inner.clone();
        let target = inner.item(parent_native_id)?.target(inner.session());
        self.owned(async move {
            let ActualCallback::Remove {
                file_id,
                native_incarnation,
                parent: _,
                name,
            } = actual
            else {
                unreachable!()
            };
            let lookup_retain = inner.reserve_retain()?;
            let entry = inner.client.lookup(LookupRequest { target, name }).await?;
            lookup_retain.receive(&entry)?;
            inner.release_snapshot(&entry);
            inner.drain_retains().await?;
            if native_key(&entry) != (file_id, native_incarnation) {
                return Err(stale());
            }
            let reservation = inner.reserve_retain()?;
            let mutation = inner
                .client
                .remove(RemoveRequest {
                    session: inner.session(),
                    operation_id: uuid(),
                    expected: EntryStamp {
                        occurrence_id: entry.entry.occurrence_id,
                        revision: entry.entry.revision,
                    },
                })
                .await?;
            reservation.receive(&mutation.item)?;
            if native_key(&mutation.item) != (file_id, native_incarnation) {
                inner.release_snapshot(&mutation.item);
                return Err(stale());
            }
            Ok(mutation)
        })
        .await
    }
}
